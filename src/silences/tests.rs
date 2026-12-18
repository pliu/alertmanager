use async_trait::async_trait;
use chrono::TimeDelta;
use tokio::sync::Notify;
use uuid::Version;

use super::*;
use crate::diagnostics::test_support::capture_logs;
use crate::store::{StateStore, Store};
use crate::time::TokioClock;

const RETENTION: Duration = Duration::from_secs(3600);

fn start() -> DateTime<Utc> {
    DateTime::from_timestamp(1_700_000_000, 123_456_789).unwrap()
}

fn at(seconds: i64) -> DateTime<Utc> {
    truncate_to_millis(start()) + TimeDelta::seconds(seconds)
}

fn setup() -> (Arc<Store>, Arc<TokioClock>, Silences) {
    let store = Arc::new(Store::in_memory());
    let clock = Arc::new(TokioClock::new(start()));
    let silences = Silences::new(store.clone(), clock.clone(), RETENTION);
    (store, clock, silences)
}

fn input() -> SilenceInput {
    SilenceInput {
        id: None,
        selector: r#"labels.env == "prod""#.into(),
        starts_at: None,
        ends_at: at(120),
        created_by: "operator".into(),
        comment: "maintenance".into(),
    }
}

fn labels(env: &str) -> LabelSet {
    LabelSet::new([("env".into(), env.into())].into()).unwrap()
}

#[tokio::test(start_paused = true)]
async fn silences_can_match_any_nonempty_label_set() {
    let (_, _, silences) = setup();
    for selector in [
        r#"labels.exists(k, k.startsWith("env"))"#,
        r#"labels.alertname != """#,
        "size(labels) > 0",
        "labels.exists(k, true)",
        r#"size(labels) >= 1 || labels.a == "b""#,
    ] {
        silences
            .set(SilenceInput {
                selector: selector.into(),
                ..input()
            })
            .await
            .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn validates_every_input_rule() {
    let (store, clock, silences) = setup();
    for selector in ["labels.", "true", r#"labels.env != "prod""#] {
        let result = silences
            .set(SilenceInput {
                selector: selector.into(),
                ..input()
            })
            .await;
        let Err(SilenceError::Invalid(message)) = result else {
            panic!("unexpected result for {selector:?}: {result:?}");
        };
        if selector != "labels." {
            assert!(message.contains("at least one condition must require a label"));
        }
    }
    for invalid in [
        SilenceInput {
            starts_at: Some(at(120)),
            ..input()
        },
        SilenceInput {
            starts_at: Some(at(121)),
            ..input()
        },
        SilenceInput {
            ends_at: at(0),
            ..input()
        },
        SilenceInput {
            ends_at: at(-1),
            ..input()
        },
        SilenceInput {
            created_by: " \t".into(),
            ..input()
        },
        SilenceInput {
            comment: "\n ".into(),
            ..input()
        },
    ] {
        assert!(matches!(
            silences.set(invalid).await,
            Err(SilenceError::Invalid(_))
        ));
    }
    assert_eq!(store.silence_revision(), 0);
    let id = silences
        .set(SilenceInput {
            selector: "int(labels.port) > 80".into(),
            starts_at: Some(at(-10)),
            ..input()
        })
        .await
        .unwrap();
    assert_eq!(id.get_version(), Some(Version::Random));
    let record = silences.get(id).unwrap();
    assert_eq!(record.starts_at, at(0));
    assert_eq!(record.updated_at, at(0));
    assert_eq!(record.expires_at, at(3720));
    assert_eq!(silences.list(), vec![record]);

    tokio::time::advance(Duration::from_secs(1)).await;
    let expired_end = SilenceInput {
        id: Some(id),
        selector: "int(labels.port) > 80".into(),
        ends_at: clock.now(),
        ..input()
    };
    assert!(matches!(
        silences.set(expired_end).await,
        Err(SilenceError::Invalid(_))
    ));
    assert_eq!(store.silence_revision(), 1);
}

#[tokio::test(start_paused = true)]
async fn rejects_end_times_and_retention_expirations_outside_the_store_range() {
    let (store, _, silences) = setup();
    let max = "9999-12-31T23:59:59.999Z".parse::<DateTime<Utc>>().unwrap();
    let ends_at = max - TimeDelta::hours(1);
    let id = silences
        .set(SilenceInput { ends_at, ..input() })
        .await
        .unwrap();
    assert_eq!(silences.get(id).unwrap().expires_at, max);

    for (ends_at, field) in [
        (ends_at + TimeDelta::milliseconds(1), "expires_at"),
        (max + TimeDelta::milliseconds(1), "ends_at"),
    ] {
        let result = silences
            .set(SilenceInput {
                id: Some(id),
                ends_at,
                ..input()
            })
            .await;
        assert!(
            matches!(result, Err(SilenceError::Invalid(ref message))
            if message.contains(field) && message.contains("9999")),
            "{result:?}"
        );
        assert_eq!(store.silence_revision(), 1);
        assert_eq!(silences.get(id).unwrap().expires_at, max);
    }
}

#[tokio::test(start_paused = true)]
async fn edits_and_replacements_follow_the_state_table() {
    use SilenceState::{Active, Expired, Pending};

    let cases = [
        (Active, true, None, true, 0),
        (Active, true, Some(start()), true, 0),
        (Active, true, Some(at(20)), false, 20),
        (Active, false, None, false, 10),
        (Pending, true, None, true, 30),
        (Pending, true, Some(at(10)), true, 10),
        (Pending, true, Some(at(25)), true, 25),
        (Pending, true, Some(at(5)), false, 10),
        (Pending, false, None, false, 10),
        (Expired, true, None, false, 10),
    ];

    for (old_state, same_selector, starts_at, same_id, expected_start) in cases {
        let (store, _, silences) = setup();
        let old_id = silences
            .set(SilenceInput {
                starts_at: (old_state == Pending).then(|| at(30)),
                ends_at: if old_state == Expired { at(5) } else { at(120) },
                ..input()
            })
            .await
            .unwrap();
        let old = silences.get(old_id).unwrap();
        tokio::time::advance(Duration::from_secs(10)).await;
        assert_eq!(state(&old, at(10)), old_state);

        let selector = if same_selector {
            input().selector
        } else {
            r#"labels.env == "dev""#.into()
        };
        let id = silences
            .set(SilenceInput {
                id: Some(old_id),
                starts_at,
                selector: selector.clone(),
                ends_at: at(90),
                created_by: "another operator".into(),
                comment: "extended".into(),
            })
            .await
            .unwrap();

        assert_eq!(id == old_id, same_id, "{old_state:?}, {starts_at:?}");
        assert_eq!(id.get_version(), Some(Version::Random));
        let changed = silences.get(id).unwrap();
        assert_eq!(changed.starts_at, at(expected_start));
        assert_eq!(changed.ends_at, at(90));
        assert_eq!(changed.selector, selector);
        assert_eq!(changed.created_by, "another operator");
        assert_eq!(changed.comment, "extended");
        assert_eq!(changed.updated_at, at(10));
        assert_eq!(changed.expires_at, at(3690));
        let history = silences.get(old_id).unwrap();
        if same_id {
            assert_eq!(silences.list().len(), 1);
            assert_eq!(store.silence_revision(), 2);
        } else {
            assert_eq!(silences.list().len(), 2);
            assert_eq!(state(&history, at(10)), Expired);
            if old_state == Expired {
                assert_eq!(history, old);
                assert_eq!(store.silence_revision(), 2);
            } else {
                assert_eq!(history.selector, old.selector);
                if old_state == Pending {
                    assert_eq!(history.starts_at, at(10));
                } else {
                    assert_eq!(history.starts_at, old.starts_at);
                }
                assert_eq!(history.ends_at, at(10));
                assert_eq!(history.updated_at, at(10));
                assert_eq!(history.expires_at, at(3610));
                assert_eq!(store.silence_revision(), 3);
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn expiration_updates_pending_and_active_records_and_is_idempotent() {
    let (store, _, silences) = setup();
    let missing = Uuid::new_v4();
    assert_eq!(silences.expire(missing).await, Err(SilenceError::NotFound));
    assert_eq!(
        silences
            .set(SilenceInput {
                id: Some(missing),
                ..input()
            })
            .await,
        Err(SilenceError::NotFound)
    );
    for starts_at in [None, Some(at(30))] {
        let id = silences
            .set(SilenceInput {
                starts_at,
                ..input()
            })
            .await
            .unwrap();
        let before = silences.get(id).unwrap();
        tokio::time::advance(Duration::from_secs(1)).await;
        let expected_end = before.updated_at + TimeDelta::seconds(1);
        silences.expire(id).await.unwrap();
        let ended = silences.get(id).unwrap();
        assert_eq!(
            ended.starts_at,
            starts_at.map_or(before.starts_at, |_| expected_end)
        );
        assert_eq!(ended.ends_at, expected_end);
        assert_eq!(ended.updated_at, expected_end);
        assert_eq!(ended.expires_at, expected_end + TimeDelta::hours(1));
        assert_eq!(state(&ended, expected_end), SilenceState::Expired);
        let revision = store.silence_revision();
        silences.expire(id).await.unwrap();
        assert_eq!(store.silence_revision(), revision);
    }
}

#[tokio::test(start_paused = true)]
async fn writes_advance_updated_at_even_when_the_clock_is_behind() {
    let (store, _, silences) = setup();
    let id = silences.set(input()).await.unwrap();
    let mut record = (*silences.get(id).unwrap()).clone();
    record.updated_at = at(60);
    assert!(
        store
            .commit_silence(None, None, record, at(0))
            .await
            .unwrap()
    );

    assert_eq!(
        silences
            .set(SilenceInput {
                id: Some(id),
                ..input()
            })
            .await
            .unwrap(),
        id
    );
    let updated = at(60) + TimeDelta::milliseconds(1);
    assert_eq!(silences.get(id).unwrap().updated_at, updated);
    silences.expire(id).await.unwrap();
    assert_eq!(
        silences.get(id).unwrap().updated_at,
        updated + TimeDelta::milliseconds(1)
    );
}

#[tokio::test(start_paused = true)]
async fn pending_active_and_expired_boundaries_apply_to_cached_matches() {
    let (_, clock, silences) = setup();
    let id = silences
        .set(SilenceInput {
            starts_at: Some(at(2)),
            ends_at: at(3),
            ..input()
        })
        .await
        .unwrap();
    let record = silences.get(id).unwrap();
    let prod = labels("prod");

    tokio::time::advance(Duration::from_micros(1_999_543)).await;
    assert_eq!(state(&record, clock.now()), SilenceState::Pending);
    assert!(
        silences
            .snapshot(clock.now())
            .await
            .matches(&prod)
            .is_empty()
    );
    tokio::time::advance(Duration::from_nanos(211)).await;
    assert_eq!(clock.now(), at(2));
    assert_eq!(state(&record, clock.now()), SilenceState::Active);
    assert_eq!(silences.snapshot(clock.now()).await.matches(&prod), [id]);
    tokio::time::advance(Duration::from_nanos(999_999_999)).await;
    assert_eq!(silences.snapshot(clock.now()).await.matches(&prod), [id]);
    tokio::time::advance(Duration::from_nanos(1)).await;
    assert_eq!(clock.now(), at(3));
    assert_eq!(state(&record, clock.now()), SilenceState::Expired);
    assert!(
        silences
            .snapshot(clock.now())
            .await
            .matches(&prod)
            .is_empty()
    );
}

#[tokio::test(start_paused = true)]
async fn cached_alerts_pick_up_store_edits_and_retain_only_existing_alerts() {
    let (store, _, silences) = setup();
    let prod = labels("prod");
    let dev = labels("dev");
    let first = silences.set(input()).await.unwrap();
    assert_eq!(silences.snapshot(at(0)).await.matches(&prod), [first]);
    assert!(silences.snapshot(at(0)).await.matches(&dev).is_empty());

    let second = silences.set(input()).await.unwrap();
    let third = Uuid::new_v4();
    let mut committed = (*silences.get(first).unwrap()).clone();
    committed.id = third;
    assert!(
        store
            .commit_silence(None, None, committed, at(0))
            .await
            .unwrap()
    );
    let mut expected = [first, second, third];
    expected.sort_unstable();
    assert_eq!(silences.snapshot(at(0)).await.matches(&prod), expected);

    silences.retain_cache(&HashSet::from([prod.fingerprint()]));
    {
        let cache = silences.inner.cache.read().unwrap();
        let alerts = silences.inner.alerts.lock().unwrap();
        assert_eq!(alerts.len(), 1);
        let saved = alerts[&prod.fingerprint()].lock().unwrap();
        assert_eq!(saved.matching.len(), 3);
        assert_eq!(saved.checked_through, cache.latest_sequence);
    }

    silences.expire(second).await.unwrap();
    let remaining: Vec<_> = expected.into_iter().filter(|id| *id != second).collect();
    assert_eq!(silences.snapshot(at(0)).await.matches(&prod), remaining);
    assert_eq!(store.purge(at(3720)).await.unwrap(), 3);
    assert!(silences.snapshot(at(3720)).await.matches(&prod).is_empty());
    let cache = silences.inner.cache.read().unwrap();
    let alerts = silences.inner.alerts.lock().unwrap();
    assert!(cache.silences.is_empty());
    assert!(
        alerts[&prod.fingerprint()]
            .lock()
            .unwrap()
            .matching
            .is_empty()
    );
}

#[tokio::test(start_paused = true)]
async fn direct_extension_applies_to_an_alert_first_checked_after_the_old_end() {
    let (store, _, silences) = setup();
    let id = silences
        .set(SilenceInput {
            ends_at: at(10),
            ..input()
        })
        .await
        .unwrap();
    let prod = labels("prod");
    assert!(silences.snapshot(at(10)).await.matches(&prod).is_empty());

    let mut extended = (*silences.get(id).unwrap()).clone();
    extended.ends_at = at(20);
    extended.expires_at = at(3620);
    extended.updated_at = at(9);
    assert!(
        store
            .commit_silence(None, None, extended, at(11))
            .await
            .unwrap()
    );
    assert_eq!(silences.snapshot(at(11)).await.matches(&prod), [id]);
    assert_eq!(silences.snapshot(at(12)).await.matches(&prod), [id]);
}

#[tokio::test(start_paused = true)]
async fn invalid_stored_selectors_and_runtime_errors_never_match_and_are_reported_once() {
    let (store, clock, silences) = setup();
    let (log, _guard) = capture_logs();

    let runtime_error = silences
        .set(SilenceInput {
            selector: "int(labels.port) > 80".into(),
            ..input()
        })
        .await
        .unwrap();
    let mut broken = (*silences.get(runtime_error).unwrap()).clone();
    broken.id = Uuid::new_v4();
    broken.selector = "labels.".into();
    assert!(
        store
            .commit_silence(None, None, broken.clone(), at(0))
            .await
            .unwrap()
    );
    let prod = labels("prod");
    assert!(
        silences
            .snapshot(clock.now())
            .await
            .matches(&prod)
            .is_empty()
    );

    tokio::time::advance(Duration::from_secs(61)).await;
    let mut extended = (*silences.get(runtime_error).unwrap()).clone();
    extended.updated_at = at(61);
    extended.ends_at = at(180);
    extended.expires_at = at(3780);
    assert!(
        store
            .commit_silence(None, None, extended, at(61))
            .await
            .unwrap()
    );
    broken.updated_at = at(61);
    broken.comment = "metadata changed".into();
    assert!(
        store
            .commit_silence(None, None, broken.clone(), at(61))
            .await
            .unwrap()
    );
    assert!(
        silences
            .snapshot(clock.now())
            .await
            .matches(&prod)
            .is_empty()
    );
    assert_eq!(silences.list().len(), 2);
    let captured = log.text();
    assert_eq!(captured.lines().count(), 2, "{captured}");
    assert!(
        captured
            .lines()
            .any(|line| { line.contains("ERROR") && line.contains(&broken.id.to_string()) })
    );
    assert!(captured.lines().any(|line| {
        line.contains("WARN")
            && line.contains(&runtime_error.to_string())
            && line.contains(r#"kind="silence""#)
    }));
}

#[derive(Default)]
struct PausedCommitStore {
    memory: Store,
    fail_end: bool,
    pause_extensions: bool,
    committing: Notify,
    resume: Notify,
    committed: Notify,
}

#[async_trait]
impl SilenceStore for PausedCommitStore {
    fn silence(&self, id: Uuid) -> Option<Arc<Silence>> {
        self.memory.silence(id)
    }

    fn silences(&self) -> Vec<Arc<Silence>> {
        self.memory.silences()
    }

    fn silence_revision(&self) -> u64 {
        self.memory.silence_revision()
    }

    async fn expire_silence(
        &self,
        id: Uuid,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<bool, StoreError> {
        self.memory.expire_silence(id, now, expires_at).await
    }

    async fn commit_silence(
        &self,
        previous: Option<Arc<Silence>>,
        ended: Option<Silence>,
        new: Silence,
        now: DateTime<Utc>,
    ) -> Result<bool, StoreError> {
        let pause = ended.is_some()
            || if self.pause_extensions {
                self.memory
                    .silence(new.id)
                    .is_some_and(|old| new.ends_at > old.ends_at)
            } else {
                new.ends_at <= now
            };
        if pause {
            self.committing.notify_one();
            self.resume.notified().await;
            if self.fail_end {
                return Err(StoreError::Io("simulated end failure".into()));
            }
        }
        let result = self.memory.commit_silence(previous, ended, new, now).await;
        if pause {
            self.committed.notify_one();
        }
        result
    }
}

#[tokio::test(start_paused = true)]
async fn cancelled_replacement_still_ends_the_old_silence() {
    let store = Arc::new(PausedCommitStore::default());
    let clock = Arc::new(TokioClock::new(start()));
    let silences = Arc::new(Silences::new(store.clone(), clock, RETENTION));
    let first = silences.set(input()).await.unwrap();
    let updating = silences.clone();
    let caller = tokio::spawn(async move {
        updating
            .set(SilenceInput {
                id: Some(first),
                selector: "has(labels.env)".into(),
                ..input()
            })
            .await
    });

    tokio::time::timeout(Duration::from_secs(1), store.committing.notified())
        .await
        .unwrap();
    let prod = labels("prod");
    assert_eq!(silences.snapshot(at(0)).await.matches(&prod), [first]);
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    store.resume.notify_one();
    tokio::time::timeout(Duration::from_secs(1), store.committed.notified())
        .await
        .unwrap();
    let remaining = silences.snapshot(at(0)).await.matches(&prod);
    assert_eq!(remaining.len(), 1);
    assert_ne!(remaining[0], first);
    assert_eq!(silences.get(first).unwrap().ends_at, at(0));
}

#[tokio::test(start_paused = true)]
async fn replacement_returns_the_end_error_and_keeps_only_original() {
    let store = Arc::new(PausedCommitStore {
        fail_end: true,
        ..Default::default()
    });
    let clock = Arc::new(TokioClock::new(start()));
    let silences = Silences::new(store.clone(), clock, RETENTION);
    let first = silences.set(input()).await.unwrap();
    store.resume.notify_one();

    let result = silences
        .set(SilenceInput {
            id: Some(first),
            selector: "has(labels.env)".into(),
            ..input()
        })
        .await;
    assert_eq!(
        result,
        Err(StoreError::Io("simulated end failure".into()).into())
    );
    assert_eq!(
        silences.snapshot(at(0)).await.matches(&labels("prod")),
        [first]
    );
    assert_eq!(silences.get(first).unwrap().ends_at, at(120));
}

#[tokio::test(start_paused = true)]
async fn in_place_extension_applies_to_an_alert_checked_while_the_write_is_pending() {
    let store = Arc::new(PausedCommitStore {
        pause_extensions: true,
        ..Default::default()
    });
    let clock = Arc::new(TokioClock::new(start()));
    let silences = Arc::new(Silences::new(store.clone(), clock.clone(), RETENTION));
    let id = silences
        .set(SilenceInput {
            ends_at: at(10),
            ..input()
        })
        .await
        .unwrap();
    tokio::time::advance(Duration::from_millis(9_995)).await;
    let updating = silences.clone();
    let caller = tokio::spawn(async move {
        updating
            .set(SilenceInput {
                id: Some(id),
                ends_at: at(20),
                ..input()
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), store.committing.notified())
        .await
        .unwrap();
    tokio::time::advance(Duration::from_millis(10)).await;
    let prod = labels("prod");
    assert!(
        silences
            .snapshot(clock.now())
            .await
            .matches(&prod)
            .is_empty()
    );
    store.resume.notify_one();
    assert_eq!(caller.await.unwrap().unwrap(), id);
    assert_eq!(silences.snapshot(clock.now()).await.matches(&prod), [id]);
}

#[tokio::test(start_paused = true)]
async fn expired_history_does_not_accumulate_per_alert() {
    let (_, _, silences) = setup();
    for _ in 0..32 {
        silences.set(input()).await.unwrap();
    }
    let prod = labels("prod");
    assert_eq!(silences.snapshot(at(0)).await.matches(&prod).len(), 32);
    assert!(silences.snapshot(at(120)).await.matches(&prod).is_empty());
    assert!(silences.inner.cache.read().unwrap().silences.is_empty());
    assert_eq!(silences.list().len(), 32);
    assert_eq!(silences.snapshot(at(119)).await.matches(&prod).len(), 32);
}

#[tokio::test(start_paused = true)]
async fn previous_snapshot_cannot_erase_newer_matches() {
    let (_, _, silences) = setup();
    let prod = labels("prod");
    let old = silences.snapshot(at(0)).await;
    let id = silences.set(input()).await.unwrap();
    let current = silences.snapshot(at(0)).await;
    assert_eq!(current.matches(&prod), [id]);
    assert!(old.matches(&prod).is_empty());
    assert_eq!(current.matches(&prod), [id]);
    tokio::time::advance(Duration::from_secs(120)).await;
    let expected = silences.get(id).unwrap().updated_at;
    let draft = SilenceInput {
        id: Some(id),
        ends_at: at(240),
        ..input()
    };
    assert_eq!(
        silences.set_if_current(draft, Some(expected)).await,
        Err(SilenceError::Conflict)
    );
}
