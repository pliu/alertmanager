use super::*;
use crate::{
    dispatch::Flusher,
    inhibition::Inhibitor,
    metrics::Metrics,
    notify::Notifier,
    queue::{self, Status},
    silences::Silences,
    store::{NotificationLog, Outbox, StateStore, Store},
    time::TokioClock,
};

fn notifier(store: Arc<Store>) -> Notifier {
    let clock = Arc::new(TokioClock::new(at(0)));
    Notifier::build(
        Arc::new(Silences::new(store.clone(), clock.clone(), REPEAT)),
        store,
        clock,
        URL.parse().unwrap(),
        REPEAT,
        Metrics::new().flushes,
        crate::notify::Budget {
            value: 15_000_000,
            record: None,
        },
    )
}

#[tokio::test]
async fn queue_budget_counts_key_bytes_before_committing() {
    let store = Arc::new(Store::in_memory());
    let mut publisher = notifier(store.clone());
    let group = || {
        let mut g = flush(vec![alert("n", 0, 100)], at(1));
        g.group_key = "界".repeat(100);
        g.group_labels.insert("big".into(), "x".repeat(1000));
        g
    };
    let key = group().group_key;
    publisher.budget.record = Some(200);
    assert!(publisher.flush(group()).await.is_err());
    assert!(store.notification(&key).is_none());
    assert_eq!(store.stats().pending, 0);
    publisher.budget.record = Some(1100);
    publisher.flush(group()).await.unwrap();
    let (events, _) = store.heads(&Default::default(), 1).await.unwrap();
    let event = &events[0];
    assert_eq!(event.truncated_alerts, 1);
    assert!(serde_json::to_vec(event.as_ref()).unwrap().len() + key.len() <= 1100);
}

#[tokio::test]
async fn outbox_survives_restart_and_history_expiry_without_an_alert_replay() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let notifier = notifier(store.clone());
    let firing = || flush(vec![alert("n", -1, 1)], at(0));
    let resolved = || flush(vec![alert("n", -1, 1)], at(2));
    notifier.flush(firing()).await.unwrap();
    notifier.flush(firing()).await.unwrap();
    notifier.flush(resolved()).await.unwrap();
    notifier.flush(resolved()).await.unwrap();
    for (outcome, count) in [("firing", 1), ("resolved", 1), ("skipped", 2)] {
        assert_eq!(notifier.flushes.count(outcome), count);
    }
    assert_eq!(store.stats().pending, 2);
    let heads = store.heads(&Default::default(), 10).await.unwrap().0;
    assert_eq!(heads.len(), 1);
    assert_eq!(heads[0].status, Status::Firing);
    assert_eq!(store.purge(at(1_000_000)).await.unwrap(), 1);
    assert!(store.notification(&heads[0].group_key).is_none());
    drop(notifier);
    drop(store);

    let reopened = Arc::new(Store::open(dir.path()).unwrap());
    assert_eq!(reopened.stats().pending, 2);
    let (queue, mut events) = queue::in_memory(2.try_into().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(crate::publisher::run(
        reopened.clone(),
        queue,
        Metrics::new().publications,
        stopped,
        Duration::from_secs(1),
    ));
    let first = events.recv().await.unwrap();
    assert_eq!(first, heads[0]);
    let second = events.recv().await.unwrap();
    assert_eq!(second.status, Status::Resolved);
    assert_eq!(first.group_key, second.group_key);
    assert_eq!(first.id.epoch, second.id.epoch);
    assert_eq!((first.id.sequence, second.id.sequence), (1, 2));
    stop.send(()).unwrap();
    task.await.unwrap();
    drop(reopened);
    assert_eq!(Store::open(dir.path()).unwrap().stats().pending, 0);
}

#[tokio::test]
async fn memory_queue_preserves_fifo_and_reports_full_and_closed() {
    use crate::queue::PublishError;
    let (queue, mut events) = queue::in_memory(2.try_into().unwrap());
    let event = |time| {
        let group = flush(vec![alert("n", -1, 1)], at(time));
        Arc::new(snapshot(&group, &group.alerts, URL, None, usize::MAX).unwrap())
    };
    let first = event(0);
    let second = event(2);
    queue.publish(first.clone()).await.unwrap();
    queue.publish(second.clone()).await.unwrap();
    assert_eq!(queue.publish(event(3)).await, Err(PublishError::Full));
    assert!(Arc::ptr_eq(&first, &events.try_recv().unwrap()));
    assert!(Arc::ptr_eq(&second, &events.try_recv().unwrap()));
    assert!(events.try_recv().is_err());
    drop(events);
    assert_eq!(
        queue.publish(event(4)).await,
        Err(PublishError::Unavailable)
    );
}

struct FailOnce {
    backing: Arc<dyn StateStore>,
    fail: std::sync::atomic::AtomicBool,
}
#[async_trait::async_trait]
impl crate::store::NotificationLog for FailOnce {
    async fn settle_notifications(&self) -> Result<(), crate::store::StoreError> {
        self.backing.settle_notifications().await
    }
    fn notification(&self, key: &str) -> Option<Arc<crate::store::NotificationEntry>> {
        self.backing.notification(key)
    }

    async fn commit_notification(
        &self,
        previous: Option<Arc<NotificationEntry>>,
        entry: NotificationEntry,
        event: Option<Notification>,
    ) -> Result<(), crate::store::StoreError> {
        if entry.firing.is_empty() && self.fail.swap(false, std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::store::StoreError::Io(
                "injected resolution commit failure".into(),
            ));
        }
        self.backing
            .commit_notification(previous, entry, event)
            .await
    }
}

#[tokio::test]
async fn failed_commit_does_not_retire_the_firing_before_resolution_retry() {
    let store = Arc::new(Store::in_memory());
    let mut publisher = notifier(store.clone());
    publisher.store = Arc::new(FailOnce {
        backing: store.clone(),
        fail: true.into(),
    });
    publisher
        .flush(flush(vec![alert("n", -1, 1)], at(0)))
        .await
        .unwrap();
    publisher
        .flush(flush(vec![alert("n", -1, 1)], at(2)))
        .await
        .unwrap_err();
    assert_eq!(store.stats().pending, 1);
    publisher
        .flush(flush(vec![alert("n", -1, 1)], at(3)))
        .await
        .unwrap();
    publisher
        .flush(flush(vec![alert("n", -1, 60)], at(4)))
        .await
        .unwrap();
    assert_eq!(publisher.flushes.count("failed"), 1);
    assert_eq!(publisher.flushes.count("resolved"), 1);
    for expected in [Status::Firing, Status::Resolved, Status::Firing] {
        let head = store
            .heads(&Default::default(), 1)
            .await
            .unwrap()
            .0
            .pop()
            .unwrap();
        assert_eq!(head.status, expected);
        store.acknowledge(&head).await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn ambiguous_publications_retry_the_same_snapshot_before_the_resolution() {
    use crate::queue::{NotificationQueue, PublishError};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::mpsc;

    struct Uncertain {
        observed: mpsc::UnboundedSender<Arc<Notification>>,
        attempts: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl NotificationQueue for Uncertain {
        async fn publish(&self, event: Arc<Notification>) -> Result<(), PublishError> {
            self.observed.send(event).unwrap();
            match self.attempts.fetch_add(1, Ordering::Relaxed) {
                0 => Err(PublishError::Unknown),
                1 => std::future::pending().await,
                _ => Ok(()),
            }
        }
    }
    let (observed, mut received) = mpsc::unbounded_channel();
    let store = Arc::new(Store::in_memory());
    let notifier = notifier(store.clone());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(crate::publisher::run(
        store.clone(),
        Arc::new(Uncertain {
            observed,
            attempts: AtomicUsize::new(0),
        }),
        Metrics::new().publications,
        stopped,
        Duration::from_secs(1),
    ));
    notifier
        .flush(flush(vec![alert("n", -1, 1)], at(0)))
        .await
        .unwrap();
    let first = received.recv().await.unwrap();
    notifier
        .flush(flush(vec![alert("n", -1, 1)], at(2)))
        .await
        .unwrap();
    assert_eq!(store.stats().pending, 2);
    let next = || Duration::from_secs(35);
    for _ in 0..2 {
        let retry = tokio::time::timeout(next(), received.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first, retry);
    }
    let resolution = tokio::time::timeout(next(), received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resolution.status, Status::Resolved);
    assert_eq!(resolution.id.epoch, first.id.epoch);
    assert_eq!(resolution.id.sequence, first.id.sequence + 1);
    stop.send(()).unwrap();
    task.await.unwrap();
    assert_eq!(store.stats().pending, 0);
}

#[tokio::test]
async fn resolution_waits_for_cancelled_firing_commit() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let n = notifier(store.clone());
    n.silences.snapshot(at(0)).await;
    let tx = crate::store::tests::pause_disk_writes(&store).await;
    let member = alert("n", -1, 1);
    let mut firing = n.flush(flush(vec![member.clone()], at(0)));
    assert!(futures_util::poll!(&mut firing).is_pending());
    drop(firing);
    assert_eq!(n.flushes.count("interrupted"), 1);
    assert_eq!(n.flushes.count("firing"), 0);
    let mut resolution = n.flush(flush(vec![member], at(12)));
    assert!(futures_util::poll!(&mut resolution).is_pending());
    tx.abort().unwrap();
    resolution.await.unwrap();
    assert_eq!(store.stats().pending, 2);
    for expected in [Status::Firing, Status::Resolved] {
        let event = store
            .heads(&Default::default(), 1)
            .await
            .unwrap()
            .0
            .pop()
            .unwrap();
        assert_eq!(event.status, expected);
        store.acknowledge(&event).await.unwrap();
    }
}

#[tokio::test]
async fn flush_uses_the_sources_pinned_with_its_members() {
    let store = Arc::new(Store::in_memory());
    let n = notifier(store.clone());
    let index = Inhibitor::new(vec![crate::config::InhibitRule {
        name: "critical".into(),
        selector: crate::selector::PairSelector::compile(
            r#"source.labels.node == "critical" && target.labels.node == "warning""#,
        )
        .unwrap(),
    }]);
    let pair = vec![alert("critical", -1, 100), alert("warning", -1, 100)];
    index.publish(pair.iter(), at(0));
    let mut old_group = flush(pair, at(0));
    old_group.sources = index.snapshot();
    let resolved = [alert("critical", -1, 1), alert("warning", -1, 1)];
    index.publish(resolved.iter(), at(1));
    n.flush(old_group).await.unwrap();
    let events = store.heads(&Default::default(), 10).await.unwrap().0;
    assert_eq!(events[0].alerts.len(), 1);
    assert_eq!(events[0].common_labels["node"], "critical");
}

#[tokio::test]
async fn refire_waits_for_cancelled_resolution_commit() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let n = notifier(store.clone());
    let member = alert("n", -1, 1);
    n.flush(flush(vec![member.clone()], at(0))).await.unwrap();
    let tx = crate::store::tests::pause_disk_writes(&store).await;
    let mut resolution = n.flush(flush(vec![member], at(2)));
    assert!(futures_util::poll!(&mut resolution).is_pending());
    drop(resolution);
    let mut refire = n.flush(flush(vec![alert("n", 3, 60)], at(14)));
    assert!(futures_util::poll!(&mut refire).is_pending());
    tx.abort().unwrap();
    refire.await.unwrap();
    let mut events = Vec::new();
    while let Some(event) = store.heads(&Default::default(), 1).await.unwrap().0.pop() {
        events.push(event.status);
        store.acknowledge(&event).await.unwrap();
    }
    assert_eq!(events, [Status::Firing, Status::Resolved, Status::Firing]);
}

#[tokio::test(start_paused = true)]
async fn acknowledgement_panic_retries_only_the_delete() {
    use crate::queue::NotificationId;
    use crate::store::{OutboxStats, StoreError};
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::time::Instant;
    struct BrokenAck(Arc<Store>, AtomicBool);
    #[async_trait::async_trait]
    impl Outbox for BrokenAck {
        fn stats(&self) -> OutboxStats {
            self.0.stats()
        }
        fn changed(&self) -> &tokio::sync::Notify {
            self.0.changed()
        }
        fn defer(&self, event: &Notification, until: Instant) {
            self.0.defer(event, until);
        }
        async fn heads(
            &self,
            skip: &HashSet<NotificationId>,
            limit: usize,
        ) -> Result<(Vec<Arc<Notification>>, Option<Instant>), StoreError> {
            self.0.heads(skip, limit).await
        }
        async fn acknowledge(&self, event: &Notification) -> Result<(), StoreError> {
            assert!(!self.1.swap(false, Ordering::Relaxed), "injected failure");
            self.0.acknowledge(event).await
        }
    }
    let store = Arc::new(Store::in_memory());
    let notifier = notifier(store.clone());
    notifier
        .flush(flush(vec![alert("n", -1, 1)], at(0)))
        .await
        .unwrap();
    let (queue, mut rx) = queue::in_memory(2.try_into().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let metrics = Metrics::new();
    let task = tokio::spawn(crate::publisher::run(
        Arc::new(BrokenAck(store.clone(), AtomicBool::new(true))),
        queue,
        metrics.publications.clone(),
        stopped,
        Duration::from_secs(1),
    ));
    rx.recv().await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(metrics.publications.storage_failed.get(), 1);
    assert_eq!(store.stats().pending, 0);
    assert!(rx.try_recv().is_err());
    stop.send(()).unwrap();
    task.await.unwrap();
}

#[test]
fn retired_routes_do_not_reappear_on_completion_or_retry() {
    use crate::metrics::Publication;
    let metrics = Metrics::new();
    let load = |node| {
        let yaml = format!("route: {{name: {node}, receivers: {{}}}}");
        metrics.config_loaded(&config::general_fixture(&yaml).unwrap(), at(0));
    };
    let scrape = || {
        String::from_utf8(
            metrics
                .encode(crate::metrics::MetricsSnapshot {
                    now: at(0),
                    ..Default::default()
                })
                .unwrap(),
        )
        .unwrap()
    };
    load("fallback");
    let group = flush(vec![alert("a", -1, 1)], at(0));
    let event = snapshot(&group, &group.alerts, URL, None, usize::MAX).unwrap();
    let pending = Publication::start(&metrics.publications, &event);
    assert!(
        scrape().contains(r#"alertmanager_notifications_total{node="fallback",team="shared"} 1"#)
    );
    load("renamed");
    pending.finish(Ok(()));
    drop(Publication::start(&metrics.publications, &event));
    let after = scrape();
    assert!(!after.contains(r#"node="fallback""#));
    assert!(after.contains(
        r#"alertmanager_notifications_too_large_total{node="_retired",team="_retired"} 0"#
    ));
    for counter in [
        "notifications_total",
        "notifications_acknowledged_total",
        "notifications_failed_total",
    ] {
        assert!(after.contains(&format!(
            r#"alertmanager_{counter}{{node="_retired",team="_retired"}} 1"#
        )));
        assert!(after.contains(&format!(
            r#"alertmanager_{counter}{{node="renamed",team="shared"}} 0"#
        )));
    }
}

#[tokio::test]
async fn muted_retirement_counts_one_history_update_without_an_event() {
    let store = Arc::new(Store::in_memory());
    let n = notifier(store.clone());
    let member = alert("a", -1, 1);
    n.flush(flush(vec![member.clone()], at(0))).await.unwrap();
    n.silences
        .set(crate::silences::SilenceInput {
            team: crate::team::Scope::Shared,
            id: None,
            selector: r#"labels.node == "a""#.into(),
            starts_at: Some(at(0)),
            ends_at: at(100),
            created_by: "test".into(),
            comment: "mute retirement".into(),
        })
        .await
        .unwrap();
    n.flush(flush(vec![member], at(2))).await.unwrap();
    assert_eq!(n.flushes.count("history_only"), 1);
    assert_eq!(n.flushes.count("resolved"), 0);
    assert_eq!(store.stats().pending, 1);
}

#[tokio::test]
async fn changed_members_retry_against_a_cancelled_commit() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let n = notifier(store.clone());
    n.silences.snapshot(at(0)).await;
    let tx = crate::store::tests::pause_disk_writes(&store).await;
    let member = alert("n", -1, 100);
    let mut firing = n.flush(flush(vec![member.clone()], at(0)));
    assert!(futures_util::poll!(&mut firing).is_pending());
    drop(firing);
    let mut second = n.flush(flush(vec![member, alert("new", 2, 100)], at(12)));
    assert!(futures_util::poll!(&mut second).is_pending());
    tx.abort().unwrap();
    second.await.unwrap();
    assert_eq!(store.stats().pending, 2);
}

#[tokio::test(start_paused = true)]
async fn a_flush_deadline_is_distinct_from_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let n = notifier(store.clone());
    let tx = crate::store::tests::pause_disk_writes(&store).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut attempt = n.flush_until(flush(vec![alert("n", -1, 100)], at(0)), Some(deadline));
    assert!(futures_util::poll!(&mut attempt).is_pending());
    tokio::time::advance(Duration::from_secs(11)).await;
    let result = attempt.await;
    tx.abort().unwrap();
    store.settle_notifications().await.unwrap();
    assert!(result.is_err());
    assert_eq!(n.flushes.count("timeout"), 1);
    assert_eq!(n.flushes.count("interrupted"), 0);
    assert_eq!(n.flushes.count("failed"), 0);
}

#[tokio::test]
async fn truncated_summary_tracks_every_firing_and_resolves_the_whole_group() {
    let store = Arc::new(Store::in_memory());
    let mut publisher = notifier(store.clone());
    let metrics = Metrics::new();
    metrics.config_loaded(
        &config::general_fixture("route: {name: fallback}").unwrap(),
        at(0),
    );
    publisher.flushes = metrics.flushes.clone();
    let members: Vec<_> = ["one", "two"]
        .map(|node| {
            let mut member = alert(node, -1, 1);
            Arc::make_mut(&mut member)
                .annotations
                .insert("large".into(), "x".repeat(4096));
            member
        })
        .into();
    let group = || flush(members.clone(), at(0));
    let key = group().group_key;
    publisher.budget.value = 1;
    let error = publisher.flush(group()).await.unwrap_err();
    assert!(error.to_string().contains("max_notification_bytes"));
    assert_eq!(store.stats().pending, 0);
    assert!(store.notification(&key).is_none());

    publisher.budget.value = 600;
    publisher.flush(group()).await.unwrap();
    assert_eq!(
        store
            .notification(&key)
            .unwrap()
            .firing
            .keys()
            .copied()
            .collect::<BTreeSet<_>>(),
        fingerprints(&members)
    );
    publisher.flush(group()).await.unwrap();
    publisher.flush(flush(members, at(2))).await.unwrap();
    assert_eq!(store.stats().pending, 2);
    for (status, firing, resolved) in [(Status::Firing, 2, 0), (Status::Resolved, 0, 2)] {
        let event = store
            .heads(&Default::default(), 1)
            .await
            .unwrap()
            .0
            .pop()
            .unwrap();
        assert_eq!(event.group_key, key);
        assert_eq!(event.receivers["slack"], "db");
        assert_eq!(event.status, status);
        assert_eq!(
            (
                event.firing_count,
                event.resolved_count,
                event.truncated_alerts
            ),
            (firing, resolved, 2)
        );
        assert!(event.alerts.is_empty() && event.common_annotations.is_empty());
        assert!(serde_json::to_vec(&event).unwrap().len() <= 600);
        store.acknowledge(&event).await.unwrap();
    }
    let scrape = String::from_utf8(
        metrics
            .encode(crate::metrics::MetricsSnapshot {
                now: at(2),
                ..Default::default()
            })
            .unwrap(),
    )
    .unwrap();
    assert!(scrape.contains(
        r#"alertmanager_notifications_truncated_total{node="fallback",team="shared"} 2"#
    ));
    assert!(scrape.contains(
        r#"alertmanager_notification_alerts_truncated_total{node="fallback",team="shared"} 4"#
    ));
}
