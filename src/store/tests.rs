use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Waker};

use chrono::TimeDelta;
use redb::backends::FileBackend;
use redb::{BackendError, Database, ReadableDatabase, ReadableTable, StorageBackend};

use super::*;

const NOW: DateTime<Utc> = DateTime::UNIX_EPOCH;

fn silence(id: u128, comment: &str, updated_at: DateTime<Utc>) -> Silence {
    Silence {
        team: crate::team::Scope::Shared,
        id: Uuid::from_u128(id),
        selector: "true".into(),
        starts_at: NOW,
        ends_at: NOW + TimeDelta::hours(1),
        created_by: "operator".into(),
        comment: comment.into(),
        updated_at,
        expires_at: NOW + TimeDelta::hours(2),
    }
}

fn notification(group_key: &str, notified_at: DateTime<Utc>) -> NotificationEntry {
    NotificationEntry {
        group_key: group_key.into(),
        firing: [Fingerprint(u64::MAX), Fingerprint(1)]
            .into_iter()
            .map(|fp| {
                (
                    fp,
                    FiringMember {
                        starts_at_ms: NOW.timestamp_millis(),
                        expires_at_ms: (NOW + TimeDelta::hours(2)).timestamp_millis(),
                        needs_announcement: false,
                    },
                )
            })
            .collect(),
        notified_at,
        updated_at: NOW,
        expires_at: NOW + TimeDelta::hours(2),
    }
}

impl State {
    pub(super) fn is_empty(&self) -> bool {
        self.silences.is_empty() && self.notifications.is_empty()
    }
}

#[tokio::test]
async fn stale_and_cross_team_silence_writes_do_not_change_revision() {
    let store = Store::in_memory();
    let latest = silence(1, "current", NOW + TimeDelta::milliseconds(1));
    assert!(
        store
            .commit_silence(None, latest.clone(), NOW)
            .await
            .unwrap()
    );
    let mut reassigned = silence(1, "current", NOW + TimeDelta::seconds(1));
    reassigned.team = "payments".parse().unwrap();
    for update in [silence(1, "old", NOW), latest.clone(), reassigned] {
        assert!(
            !store
                .commit_silence(store.silence(latest.id), update, NOW)
                .await
                .unwrap()
        );
    }
    assert_eq!(store.silence_revision(), 1);
    assert_eq!(store.silence(latest.id).as_deref(), Some(&latest));
}

#[tokio::test]
async fn expiration_and_purge_use_the_same_boundary_in_both_stores() {
    let dir = tempfile::tempdir().unwrap();
    let memory = Store::in_memory();
    let disk = Store::open(dir.path()).unwrap();
    let cutoff = NOW + TimeDelta::minutes(1);
    let mut first = silence(1, "expires at cutoff", NOW);
    first.expires_at = cutoff;
    let mut second = silence(2, "expires before cutoff", NOW);
    second.expires_at = cutoff - TimeDelta::milliseconds(1);
    let active = silence(3, "remains active", NOW);
    let mut entry = notification("expired", NOW);
    entry.expires_at = cutoff;
    let mut ignored_update = active.clone();
    ignored_update.updated_at = cutoff;
    ignored_update.expires_at = cutoff;

    for store in [&memory, &disk] {
        for record in [&first, &second, &active] {
            assert!(
                store
                    .commit_silence(None, record.clone(), NOW)
                    .await
                    .unwrap()
            );
        }
        store
            .commit_notification(None, entry.clone(), None)
            .await
            .unwrap();
        assert_eq!(store.silence_revision(), 3);
        assert_eq!(store.purge(NOW).await.unwrap(), 0);
        assert_eq!(store.silences().len(), 3);
        assert_eq!(store.silence(first.id).as_deref(), Some(&first));
        assert!(
            !store
                .commit_silence(None, ignored_update.clone(), cutoff)
                .await
                .unwrap()
        );
        assert_eq!(store.purge(cutoff).await.unwrap(), 3);
        assert_eq!(store.silence_revision(), 5);
        assert_eq!(store.silence(active.id).as_deref(), Some(&active));
        assert_eq!(store.notification(&entry.group_key), None);
        assert!(
            !store
                .commit_silence(None, first.clone(), cutoff)
                .await
                .unwrap()
        );
        assert_eq!(store.purge(cutoff).await.unwrap(), 0);
        assert_eq!(store.silence_revision(), 5);
    }
    let expected = disk.silences();
    drop(disk);
    let reopened = Store::open(dir.path()).unwrap();
    assert_eq!(reopened.silences(), expected);
    assert!(reopened.notification(&entry.group_key).is_none());
}

#[tokio::test]
async fn reopens_records_with_the_same_timestamp_precision_and_keys() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nested").join("data");
    let store = Store::open(&path).unwrap();
    let mut record = silence(1, "new silence", NOW);
    record.updated_at += TimeDelta::microseconds(1_234);
    store
        .commit_silence(None, record.clone(), NOW)
        .await
        .unwrap();
    let entry = notification("group\n\"\\", NOW);
    store
        .commit_notification(None, entry.clone(), None)
        .await
        .unwrap();
    assert_eq!(
        store.silence(record.id).unwrap().updated_at,
        NOW + TimeDelta::milliseconds(1)
    );

    let expected = store.silences();
    drop(store);
    let reopened = Store::open(&path).unwrap();
    assert_eq!(reopened.silences(), expected);
    assert_eq!(
        reopened.notification(&entry.group_key).as_deref(),
        Some(&entry)
    );
    assert!(!reopened.commit_silence(None, record, NOW).await.unwrap());
}

#[test]
fn refuses_a_locked_file() {
    let dir = tempfile::tempdir().unwrap();
    let first = Store::open(dir.path()).unwrap();
    assert!(matches!(Store::open(dir.path()), Err(StoreError::Locked)));
    drop(first);
    assert!(Store::open(dir.path()).is_ok());
}

#[test]
fn rejects_an_unknown_version_without_reinitializing() {
    let dir = tempfile::tempdir().unwrap();
    drop(Store::open(dir.path()).unwrap());
    let path = dir.path().join("state.redb");
    let database = Database::open(&path).unwrap();
    let tx = database.begin_write().unwrap();
    tx.open_table(disk::META)
        .unwrap()
        .insert("version", 42)
        .unwrap();
    tx.commit().unwrap();
    drop(database);

    assert!(matches!(
        Store::open(dir.path()),
        Err(StoreError::UnsupportedVersion(42))
    ));
    let database = Database::open(path).unwrap();
    let tx = database.begin_read().unwrap();
    assert_eq!(
        tx.open_table(disk::META)
            .unwrap()
            .get("version")
            .unwrap()
            .unwrap()
            .value(),
        42
    );
}

#[test]
fn rejects_a_corrupt_record_without_discarding_it() {
    let dir = tempfile::tempdir().unwrap();
    drop(Store::open(dir.path()).unwrap());
    let path = dir.path().join("state.redb");
    let database = Database::open(&path).unwrap();
    let tx = database.begin_write().unwrap();
    let key = Uuid::from_u128(1).to_string();
    let invalid_json: &[u8] = &[0xff];
    tx.open_table(disk::SILENCES)
        .unwrap()
        .insert(key.as_str(), invalid_json)
        .unwrap();
    tx.commit().unwrap();
    drop(database);

    assert!(matches!(
        Store::open(dir.path()),
        Err(StoreError::Corrupt(_))
    ));
    let database = Database::open(path).unwrap();
    let tx = database.begin_read().unwrap();
    let table = tx.open_table(disk::SILENCES).unwrap();
    assert_eq!(
        table.get(key.as_str()).unwrap().unwrap().value(),
        invalid_json
    );
}

#[test]
fn rejects_existing_non_database_files_without_overwriting_them() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.redb");
    for bytes in [b"".as_slice(), b"not a database"] {
        std::fs::write(&path, bytes).unwrap();
        assert!(matches!(
            Store::open(dir.path()),
            Err(StoreError::Corrupt(_))
        ));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
}

#[test]
fn interrupted_initialization_leaves_the_final_path_available() {
    let dir = tempfile::tempdir().unwrap();
    let staged = tempfile::Builder::new()
        .prefix(disk::INIT_PREFIX)
        .tempfile_in(dir.path())
        .unwrap();
    Database::create(staged.path()).unwrap().close().unwrap();
    let (_, leftover) = staged.keep().unwrap();
    assert!(!dir.path().join("state.redb").exists());

    let store = Store::open(dir.path()).unwrap();
    assert!(store.silences().is_empty());
    assert!(leftover.exists());
    drop(store);
    assert!(Store::open(dir.path()).unwrap().silences().is_empty());
}

#[tokio::test]
async fn cancelling_callers_keeps_disk_and_memory_in_sync() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let record = silence(1, "submitted", NOW);
    let skipped = silence(2, "cancelled while queued", NOW);
    // Hold a redb writer so the blocking worker cannot complete its transaction
    // before the submitted edit future is dropped.
    let tx = pause_disk_writes(&store).await;
    cancel_pending(store.commit_silence(None, record.clone(), NOW));
    cancel_pending(store.commit_silence(None, skipped, NOW));
    assert!(store.silences().is_empty());
    tx.abort().unwrap();
    close_disk(&store).await;

    let expected = vec![Arc::new(record.clone())];
    assert_eq!(store.silences(), expected);
    let store = Store::open(dir.path()).unwrap();
    assert_eq!(store.silences(), expected);

    let tx = pause_disk_writes(&store).await;
    cancel_pending(store.purge(record.expires_at));
    assert_eq!(store.silences(), expected);
    tx.abort().unwrap();
    close_disk(&store).await;
    assert!(store.silences().is_empty());
    assert!(Store::open(dir.path()).unwrap().silences().is_empty());
}

async fn close_disk(store: &Store) {
    let _guard = store.inner.writer.lock().await;
    let mut disk = store.inner.disk.as_ref().unwrap().write().unwrap();
    disk.database.take().unwrap().close().unwrap();
}

pub(crate) async fn pause_disk_writes(store: &Store) -> redb::WriteTransaction {
    let _guard = store.inner.writer.lock().await;
    store
        .inner
        .disk
        .as_ref()
        .unwrap()
        .read()
        .unwrap()
        .database
        .as_ref()
        .unwrap()
        .begin_write()
        .unwrap()
}

fn cancel_pending(future: impl Future) {
    let mut future = std::pin::pin!(future);
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
}

#[derive(Debug)]
struct FailOnSync {
    data: FileBackend,
    grew: AtomicBool,
    fail_on_sync: Arc<AtomicUsize>,
}

impl StorageBackend for FailOnSync {
    fn len(&self) -> Result<u64, BackendError> {
        self.data.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.data.read(offset, out)
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        let grew = len > self.data.len()?;
        self.data.set_len(len)?;
        self.grew.store(grew, Ordering::Relaxed);
        Ok(())
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        // redb syncs file growth before writing either commit slot. Let that
        // sync finish so fault injection targets the two commit phases.
        if self.grew.swap(false, Ordering::Relaxed) {
            return self.data.sync_data();
        }
        let countdown =
            self.fail_on_sync
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(1)
                });
        if countdown == Ok(1) {
            return Err(io::Error::other("injected sync failure").into());
        }
        self.data.sync_data()
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.data.write(offset, data)
    }
}

fn store_with_sync_fault(data_dir: &Path) -> (Store, Arc<AtomicUsize>) {
    let path = data_dir.join("state.redb");
    drop(Store::open(data_dir).unwrap());
    let file = std::fs::File::options()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let fail_on_sync = Arc::new(AtomicUsize::new(0));
    let database = Database::builder()
        .create_with_backend(FailOnSync {
            data: FileBackend::new(file),
            grew: AtomicBool::new(false),
            fail_on_sync: fail_on_sync.clone(),
        })
        .unwrap();
    let store = Store {
        inner: Arc::new(StoreInner {
            state: RwLock::new(disk::load(&database).unwrap()),
            disk: Some(RwLock::new(disk::Disk::new(path, database))),
            ..StoreInner::default()
        }),
    };
    (store, fail_on_sync)
}

#[tokio::test]
async fn http_expiration_recovers_a_create_missing_from_memory() {
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use tower::ServiceExt;
    let dir = tempfile::tempdir().unwrap();
    let (store, fault) = store_with_sync_fault(dir.path());
    let record = silence(1, "ambiguous", NOW);
    fault.store(2, Ordering::Relaxed);
    assert!(matches!(
        store.commit_silence(None, record.clone(), NOW).await,
        Err(StoreError::Io(_))
    ));
    assert!(store.silence(record.id).is_none());
    let store = Arc::new(store);
    let path = Path::new("examples/alertmanager.yml");
    let (queue, _) = crate::queue::in_memory(1.try_into().unwrap());
    let app = Arc::new(crate::pipeline::App::new(
        path.into(),
        crate::config::load(path).unwrap(),
        store.clone(),
        Arc::new(crate::time::TokioClock::new(NOW)),
        "http://localhost/".parse().unwrap(),
        std::time::Duration::from_secs(3600),
        queue,
    ));
    let req = Request::delete(format!("/api/v2/silence/{}", record.id))
        .body(Body::empty())
        .unwrap();
    let response = crate::api::router(app.clone()).oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(store.silence(record.id).unwrap().ends_at < record.ends_at);
    app.shutdown().await;
}

#[tokio::test]
async fn failed_commit_leaves_cached_value_and_revision_unchanged() {
    // Fail before and after redb publishes the new primary commit slot.
    for fail_at in [1, 2] {
        let dir = tempfile::tempdir().unwrap();
        let (store, fail_on_sync) = store_with_sync_fault(dir.path());
        let record = silence(1, "original", NOW);
        let replacement = silence(1, "newer", NOW + TimeDelta::milliseconds(1));
        store
            .commit_silence(None, record.clone(), NOW)
            .await
            .unwrap();
        fail_on_sync.store(fail_at, Ordering::Relaxed);
        let result = store
            .commit_silence(store.silence(record.id), replacement.clone(), NOW)
            .await;
        assert!(
            matches!(result, Err(StoreError::Io(message)) if message.contains("injected sync failure"))
        );
        assert_eq!(store.silence(record.id).as_deref(), Some(&record));
        assert_eq!(store.silence_revision(), 1);

        let entry = notification("after recovery", NOW);
        store
            .commit_notification(None, entry.clone(), None)
            .await
            .unwrap();
        let persisted = if fail_at == 1 { &record } else { &replacement };
        assert_eq!(store.silence(record.id).as_deref(), Some(persisted));
        assert_eq!(store.silence_revision(), fail_at as u64);
        let expected = store.silences();
        drop(store);
        let reopened = Store::open(dir.path()).unwrap();
        assert_eq!(reopened.silences(), expected);
        assert_eq!(
            reopened.notification(&entry.group_key).as_deref(),
            Some(&entry)
        );
    }
}

#[tokio::test]
async fn purge_can_retry_after_a_failed_commit() {
    let dir = tempfile::tempdir().unwrap();
    let (store, fail_on_sync) = store_with_sync_fault(dir.path());
    let record = silence(1, "to purge", NOW);
    store
        .commit_silence(None, record.clone(), NOW)
        .await
        .unwrap();
    fail_on_sync.store(1, Ordering::Relaxed);
    assert!(matches!(
        store.purge(record.expires_at).await,
        Err(StoreError::Io(_))
    ));
    assert_eq!(store.silence(record.id).as_deref(), Some(&record));
    assert_eq!(store.silence_revision(), 1);
    assert_eq!(store.purge(record.expires_at).await.unwrap(), 1);
    assert_eq!(store.silence_revision(), 2);
    assert!(store.silences().is_empty());
    drop(store);
    assert!(Store::open(dir.path()).unwrap().silences().is_empty());
}

#[tokio::test(start_paused = true)]
async fn edits_after_ambiguous_expiry_reject_the_stale_silence() {
    use crate::silences::{SilenceError, SilenceInput, Silences};
    use crate::time::TokioClock;
    use std::time::Duration;
    for guarded in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (store, fault) = store_with_sync_fault(dir.path());
        let store = Arc::new(store);
        let silences = Silences::new(
            store.clone(),
            Arc::new(TokioClock::new(NOW)),
            Duration::from_secs(3600),
        );
        let mut draft = SilenceInput {
            team: crate::team::Scope::Shared,
            id: None,
            selector: "labels.env == 'prod'".into(),
            starts_at: Some(NOW),
            ends_at: NOW + TimeDelta::minutes(10),
            created_by: "operator".into(),
            comment: "original".into(),
        };
        let id = silences.set(draft.clone()).await.unwrap();
        let expected = silences.get(id).unwrap().updated_at;
        tokio::time::advance(Duration::from_secs(1)).await;
        fault.store(2, Ordering::Relaxed);
        let result = silences.expire(id).await;
        assert!(matches!(
            result,
            Err(SilenceError::Store(StoreError::Io(_)))
        ));
        tokio::time::advance(Duration::from_secs(1)).await;
        draft.id = Some(id);
        draft.comment = "stale draft".into();
        let result = silences
            .set_if_current(draft, guarded.then_some(expected))
            .await;
        assert_eq!(result, Err(SilenceError::Conflict));
    }
}

#[tokio::test(start_paused = true)]
async fn edits_and_expiry_recover_ambiguous_extensions_before_checking_the_end_time() {
    for edit in [false, true] {
        use crate::silences::{SilenceError, SilenceInput, Silences};
        use crate::time::TokioClock;
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let (store, fault) = store_with_sync_fault(dir.path());
        let store = Arc::new(store);
        let silences = Silences::new(
            store.clone(),
            Arc::new(TokioClock::new(NOW)),
            Duration::from_secs(7200),
        );
        let mut draft = SilenceInput {
            team: crate::team::Scope::Shared,
            id: None,
            selector: "labels.env == 'prod'".into(),
            starts_at: Some(NOW),
            ends_at: NOW + TimeDelta::minutes(10),
            created_by: "operator".into(),
            comment: "original".into(),
        };
        let id = silences.set(draft.clone()).await.unwrap();
        tokio::time::advance(Duration::from_secs(1)).await;
        draft.id = Some(id);
        draft.ends_at = NOW + TimeDelta::minutes(60);
        fault.store(2, Ordering::Relaxed);
        assert!(matches!(
            silences.set(draft.clone()).await,
            Err(SilenceError::Store(StoreError::Io(_)))
        ));
        tokio::time::advance(Duration::from_secs(900)).await;
        if edit {
            draft.comment = "updated".into();
            assert_eq!(silences.set(draft).await.unwrap(), id);
            assert_eq!(silences.get(id).unwrap().comment, "updated");
            continue;
        }
        silences.expire(id).await.unwrap();
        let now = NOW + TimeDelta::seconds(901);
        assert!(silences.get(id).unwrap().ends_at <= now);
        store
            .commit_notification(None, notification("unrelated", now), None)
            .await
            .unwrap();
        assert!(
            silences.get(id).unwrap().ends_at <= now,
            "silence became active after successful expire. end={} now={}",
            silences.get(id).unwrap().ends_at,
            now
        );
    }
}

fn stamped(store: &Store, mut draft: Notification, sequence: u64) -> Notification {
    draft.id = NotificationId {
        epoch: store.inner.state.read().unwrap().producer.epoch,
        sequence,
    };
    draft
}

fn decision() -> (NotificationEntry, Notification) {
    let history = notification("group", NOW);
    let event = Notification {
        version: Notification::VERSION,
        firing_count: 0,
        resolved_count: 0,
        truncated_alerts: 0,
        id: NotificationId::UNASSIGNED,
        created_at: NOW,
        team: Some("ops".into()),
        node: "page".into(),
        group_key: "group".into(),
        group_labels: Default::default(),
        receivers: [("slack".into(), "#ops".into())].into(),
        status: crate::notification_event::Status::Firing,
        common_labels: Default::default(),
        common_annotations: Default::default(),
        external_url: String::new(),
        alerts: vec![],
    };
    (history, event)
}

#[tokio::test]
async fn notification_versions_must_advance_at_disk_precision() {
    let store = Store::in_memory();
    let (history, event) = decision();
    store
        .commit_notification(None, history.clone(), None)
        .await
        .unwrap();
    let mut equal = history.clone();
    equal.updated_at += TimeDelta::microseconds(999);
    equal.notified_at += TimeDelta::seconds(1);
    assert_eq!(
        store
            .commit_notification(Some(Arc::new(history.clone())), equal, Some(event))
            .await,
        Err(StoreError::StaleNotification)
    );
    assert_eq!(
        store.notification(&history.group_key).as_deref(),
        Some(&history)
    );
    assert_eq!(store.stats().pending, 0);
}

#[tokio::test]
async fn sync_failure_cannot_split_history_from_its_outbox_event() {
    for fail_at in [1, 2] {
        let dir = tempfile::tempdir().unwrap();
        let (store, fault) = store_with_sync_fault(dir.path());
        let (history, event) = decision();
        fault.store(fail_at, Ordering::Relaxed);
        let result = store
            .commit_notification(None, history.clone(), Some(event.clone()))
            .await;
        assert!(matches!(result, Err(StoreError::Io(_))));
        let expected = stamped(&store, event.clone(), 1);
        // Reading the outbox also recovers ambiguous writes, even if no
        // later alert ever causes another transaction.
        let events = store.heads(&Default::default(), 10).await.unwrap().0;
        if fail_at == 1 {
            assert!(events.is_empty());
            assert!(store.notification(&history.group_key).is_none());
            store
                .commit_notification(None, history.clone(), Some(event.clone()))
                .await
                .unwrap();
        } else {
            assert_eq!(*events[0], expected);
            assert_eq!(
                store.notification(&history.group_key).as_deref(),
                Some(&history)
            );
        }
        let (mut stale, other) = decision();
        stale.updated_at += TimeDelta::seconds(1);
        assert_eq!(
            store.commit_notification(None, stale, Some(other)).await,
            Err(StoreError::StaleNotification)
        );
        drop(store);
        let store = Store::open(dir.path()).unwrap();
        assert_eq!(store.stats().pending, 1);
        assert_eq!(
            *store.heads(&Default::default(), 1).await.unwrap().0[0],
            expected
        );
    }
}

#[tokio::test]
async fn an_old_ack_cannot_remove_a_newer_event_even_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (history, first) = decision();
    let store = Store::open(dir.path()).unwrap();
    store
        .commit_notification(None, history.clone(), Some(first.clone()))
        .await
        .unwrap();
    let first = stamped(&store, first, 1);
    store.acknowledge(&first).await.unwrap();
    assert!(store.is_empty());
    drop(store);
    let store = Store::open(dir.path()).unwrap();
    assert_eq!(
        store.inner.state.read().unwrap().producer.epoch,
        first.id.epoch
    );
    let (mut next, second) = decision();
    next.updated_at += TimeDelta::seconds(1);
    store
        .commit_notification(Some(Arc::new(history)), next, Some(second.clone()))
        .await
        .unwrap();
    store.acknowledge(&first).await.unwrap();
    assert_eq!(
        *store.heads(&Default::default(), 1).await.unwrap().0[0],
        stamped(&store, second, 2)
    );
}

#[tokio::test]
async fn delete_sync_failure_retries_only_the_acknowledged_event() {
    for fail_at in [1, 2] {
        let dir = tempfile::tempdir().unwrap();
        let (store, fault) = store_with_sync_fault(dir.path());
        let (history, first) = decision();
        store
            .commit_notification(None, history.clone(), Some(first.clone()))
            .await
            .unwrap();
        let (mut next, second) = decision();
        next.updated_at += TimeDelta::seconds(1);
        store
            .commit_notification(Some(Arc::new(history)), next, Some(second.clone()))
            .await
            .unwrap();
        let first = stamped(&store, first, 1);
        fault.store(fail_at, Ordering::Relaxed);
        assert!(matches!(
            store.acknowledge(&first).await,
            Err(StoreError::Io(_))
        ));
        store.acknowledge(&first).await.unwrap();
        drop(store);
        let store = Store::open(dir.path()).unwrap();
        assert_eq!(store.stats().pending, 1);
        assert_eq!(
            *store.heads(&Default::default(), 1).await.unwrap().0[0],
            stamped(&store, second, 2)
        );
    }
}

fn decision_for(key: &str) -> (NotificationEntry, Notification) {
    let (mut entry, mut event) = decision();
    event.group_key = key.into();
    entry.group_key = key.into();
    (entry, event)
}

#[tokio::test]
async fn concurrent_outbox_updates_share_syncs_and_reject_only_stale_decisions() {
    let dir = tempfile::tempdir().unwrap();
    let (store, countdown) = store_with_sync_fault(dir.path());
    let (first, event) = decision();
    let (other, other_event) = decision_for("other");
    let (mut next, next_event) = decision();
    next.updated_at += TimeDelta::seconds(1);

    // Queue all requests before releasing the writer. One two-phase
    // transaction uses two syncs regardless of the number of events.
    let guard = store.inner.writer.lock().await;
    countdown.store(100, Ordering::Relaxed);
    let mut group = store.commit_notification(None, first.clone(), Some(event.clone()));
    let mut stale = store.commit_notification(None, first.clone(), Some(decision().1));
    let mut follow = store.commit_notification(
        Some(Arc::new(first)),
        next.clone(),
        Some(next_event.clone()),
    );
    let mut independent = store.commit_notification(None, other.clone(), Some(other_event.clone()));
    for request in [&mut group, &mut stale, &mut follow, &mut independent] {
        assert!(futures_util::poll!(request).is_pending());
    }
    drop(guard);
    let results = tokio::join!(group, stale, follow, independent);
    assert_eq!(
        results,
        (Ok(()), Err(StoreError::StaleNotification), Ok(()), Ok(()))
    );
    assert_eq!(countdown.load(Ordering::Relaxed), 98);
    assert_eq!(store.stats().pending, 3);
    assert_eq!(store.notification(&next.group_key).as_deref(), Some(&next));
    assert_eq!(
        store.notification(&other.group_key).as_deref(),
        Some(&other)
    );
    let event = stamped(&store, event, 1);
    let next_event = stamped(&store, next_event, 2);
    let other_event = stamped(&store, other_event, 3);
    let heads = store.heads(&Default::default(), 10).await.unwrap().0;
    assert_eq!(
        heads,
        [Arc::new(event.clone()), Arc::new(other_event.clone())]
    );

    let guard = store.inner.writer.lock().await;
    let mut ack = store.acknowledge(&event);
    let mut duplicate = store.acknowledge(&event);
    let mut independent = store.acknowledge(&other_event);
    for request in [&mut ack, &mut duplicate, &mut independent] {
        assert!(futures_util::poll!(request).is_pending());
    }
    drop(guard);
    tokio::try_join!(ack, duplicate, independent).unwrap();
    assert_eq!(countdown.load(Ordering::Relaxed), 96);
    drop(store);
    let store = Store::open(dir.path()).unwrap();
    assert_eq!(store.stats().pending, 1);
    assert_eq!(
        store.heads(&Default::default(), 10).await.unwrap().0,
        [Arc::new(next_event)]
    );
    assert_eq!(store.notification(&next.group_key).as_deref(), Some(&next));
}

#[tokio::test]
async fn ambiguous_mixed_batch_recovers_all_changes_or_none() {
    for fail_at in [1, 2] {
        let dir = tempfile::tempdir().unwrap();
        let (store, fault) = store_with_sync_fault(dir.path());
        let (prior, old) = decision();
        store
            .commit_notification(None, prior, Some(old.clone()))
            .await
            .unwrap();
        let (entry, new) = decision_for("new");
        let (retired, _) = decision_for("retired");
        let guard = store.inner.writer.lock().await;
        fault.store(fail_at, Ordering::Relaxed);
        let old = stamped(&store, old, 1);
        let mut ack = store.acknowledge(&old);
        let mut append = store.commit_notification(None, entry.clone(), Some(new.clone()));
        let mut history = store.commit_notification(None, retired.clone(), None);
        for request in [&mut ack, &mut append, &mut history] {
            assert!(futures_util::poll!(request).is_pending());
        }
        drop(guard);
        let (a, b, c) = tokio::join!(ack, append, history);
        assert!(matches!(a, Err(StoreError::Io(_))));
        assert_eq!(a, b);
        assert_eq!(a, c);
        let heads = store.heads(&Default::default(), 10).await.unwrap().0;
        let committed = fail_at == 2;
        let expected = if committed {
            stamped(&store, new, 2)
        } else {
            old
        };
        assert_eq!(heads, [Arc::new(expected)]);
        assert_eq!(
            store.inner.state.read().unwrap().producer.last,
            if committed { 2 } else { 1 }
        );
        for change in [entry, retired] {
            assert_eq!(
                store.notification(&change.group_key).as_deref(),
                committed.then_some(&change)
            );
        }
    }
}

#[tokio::test]
async fn cancelling_batch_waiters_and_the_writer_preserves_selected_work() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let tx = pause_disk_writes(&store).await;
    let guard = store.inner.writer.lock().await;
    let (skipped, _) = decision_for("cancelled");
    cancel_pending(store.commit_notification(None, skipped, None));
    let (first, event) = decision();
    let (second, other) = decision_for("other");
    let mut leader = store.commit_notification(None, first, Some(event));
    let mut follower = store.commit_notification(None, second, Some(other));
    assert!(futures_util::poll!(&mut leader).is_pending());
    assert!(futures_util::poll!(&mut follower).is_pending());
    drop(guard);
    cancel_pending(leader);
    assert!(store.inner.state.read().unwrap().is_empty());
    tx.abort().unwrap();
    follower.await.unwrap();
    close_disk(&store).await;
    assert_eq!(store.inner.state.read().unwrap().notifications.len(), 2);
    drop(store);
    let store = Store::open(dir.path()).unwrap();
    assert_eq!(store.inner.state.read().unwrap().notifications.len(), 2);
    assert_eq!(store.stats().pending, 2);
}

#[tokio::test]
async fn a_burst_larger_than_the_batch_limit_drains_in_multiple_transactions() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let guard = store.inner.writer.lock().await;
    let mut requests = Vec::new();
    for i in 0..=batch::MAX_BATCH {
        let (entry, event) = decision_for(&i.to_string());
        let mut request = store.commit_notification(None, entry, Some(event));
        assert!(futures_util::poll!(&mut request).is_pending());
        requests.push(request);
    }
    drop(guard);
    // Only drive the first caller. The final request must still be waiting.
    requests.remove(0).await.unwrap();
    assert_eq!(store.stats().pending, batch::MAX_BATCH);
    futures_util::future::try_join_all(requests).await.unwrap();
    assert_eq!(store.stats().pending, batch::MAX_BATCH + 1);
    drop(store);
    let store = Store::open(dir.path()).unwrap();
    assert_eq!(store.stats().pending, batch::MAX_BATCH + 1);
    assert_eq!(
        store.inner.state.read().unwrap().notifications.len(),
        batch::MAX_BATCH + 1
    );
}

#[tokio::test]
async fn recovery_preserves_backoff_for_the_same_head_only() {
    let dir = tempfile::tempdir().unwrap();
    let (store, fault) = store_with_sync_fault(dir.path());
    let (history, first) = decision();
    store
        .commit_notification(None, history.clone(), Some(first.clone()))
        .await
        .unwrap();
    let (mut next, second) = decision();
    next.updated_at += TimeDelta::seconds(1);
    store
        .commit_notification(Some(Arc::new(history)), next, Some(second.clone()))
        .await
        .unwrap();
    let until = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let first = stamped(&store, first, 1);
    store.defer(&first, until);
    fault.store(1, Ordering::Relaxed);
    assert!(store.acknowledge(&first).await.is_err());
    let (events, wake) = store.heads(&Default::default(), 5).await.unwrap();
    assert!(events.is_empty());
    assert_eq!(wake, Some(until));

    // A committed removal followed by a reopen before the cache catches
    // up must not transfer the old head's deadline to its successor.
    {
        let _guard = store.inner.writer.lock().await;
        let mut disk = store.inner.disk.as_ref().unwrap().write().unwrap();
        disk::write(disk.database.as_ref().unwrap(), &[], &[], [1].into_iter()).unwrap();
        disk.needs_reopen = true;
    }
    let (events, wake) = store.heads(&Default::default(), 5).await.unwrap();
    assert_eq!(*events[0], stamped(&store, second, 2));
    assert_eq!(wake, None);
}

#[tokio::test]
async fn failed_reopen_reports_the_original_error_to_every_batch_member() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let guard = store.inner.writer.lock().await;
    {
        let mut disk = store.inner.disk.as_ref().unwrap().write().unwrap();
        let tx = disk.database.as_ref().unwrap().begin_write().unwrap();
        tx.open_table(disk::META)
            .unwrap()
            .insert("version", 99)
            .unwrap();
        tx.commit().unwrap();
        disk.needs_reopen = true;
    }
    let (entry, event) = decision();
    let mut leader = store.commit_notification(None, entry, None);
    let mut peer = store.acknowledge(&event);
    assert!(futures_util::poll!(&mut leader).is_pending());
    assert!(futures_util::poll!(&mut peer).is_pending());
    drop(guard);
    let expected = Err(StoreError::UnsupportedVersion(99));
    assert_eq!(tokio::join!(leader, peer), (expected.clone(), expected));
}

#[tokio::test]
async fn committed_heads_are_readable_while_a_writer_is_busy() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let (entry, event) = decision();
    store
        .commit_notification(None, entry, Some(event.clone()))
        .await
        .unwrap();
    let _guard = store.inner.writer.lock().await;
    let heads = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        store.heads(&Default::default(), 1),
    )
    .await
    .unwrap()
    .unwrap()
    .0;
    assert_eq!(*heads[0], stamped(&store, event, 1));
}

#[tokio::test]
async fn new_database_starts_a_distinct_epoch_and_ignores_old_acknowledgements() {
    let dir = tempfile::tempdir().unwrap();
    let commit_first = |store: Store| async move {
        let (history, draft) = decision();
        store
            .commit_notification(None, history, Some(draft))
            .await
            .unwrap();
        let event = store
            .heads(&Default::default(), 1)
            .await
            .unwrap()
            .0
            .pop()
            .unwrap();
        assert!(!event.id.epoch.is_nil());
        assert_eq!(event.id.sequence, 1);
        event
    };
    let first = commit_first(Store::open(dir.path()).unwrap()).await;
    std::fs::rename(
        dir.path().join("state.redb"),
        dir.path().join("previous.redb"),
    )
    .unwrap();
    let store = Store::open(dir.path()).unwrap();
    let fresh = commit_first(store.clone()).await;
    assert_ne!(first.id.epoch, fresh.id.epoch);
    store.acknowledge(&first).await.unwrap();
    assert_eq!(
        store.heads(&Default::default(), 1).await.unwrap().0,
        [fresh]
    );
}

#[tokio::test]
async fn restart_does_not_reuse_a_drained_groups_higher_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    for key in ["pending", "delivered"] {
        let (history, draft) = decision_for(key);
        store
            .commit_notification(None, history, Some(draft))
            .await
            .unwrap();
    }
    let events = store.heads(&Default::default(), 2).await.unwrap().0;
    let last = events.iter().find(|e| e.id.sequence == 2).unwrap();
    store.acknowledge(last).await.unwrap();
    store.purge(NOW + TimeDelta::days(1)).await.unwrap();
    drop(store);
    let store = Store::open(dir.path()).unwrap();
    let (history, draft) = decision_for("delivered");
    store
        .commit_notification(None, history, Some(draft))
        .await
        .unwrap();
    let mut events = store.heads(&Default::default(), 2).await.unwrap().0;
    events.sort_by_key(|e| e.id.sequence);
    assert_eq!(
        events.iter().map(|e| e.id.sequence).collect::<Vec<_>>(),
        [1, 3]
    );
    assert!(events.iter().all(|event| event.id.epoch == last.id.epoch));
}
