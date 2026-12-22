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

#[tokio::test(start_paused = true)]
async fn failed_resolution_survives_expiry_and_purge_until_the_next_group_tick() {
    let store = Arc::new(Store::in_memory());
    let mut publisher = notifier(store.clone());
    publisher.retention = Duration::from_secs(1);
    publisher.store = Arc::new(FailOnce {
        backing: store.clone(),
        fail: true.into(),
    });
    let tick = |seconds| {
        let mut f = flush(vec![alert("n", -1, 1)], at(seconds));
        let r = Arc::make_mut(&mut f.route);
        r.options.group_interval = Duration::from_secs(10);
        r.options.repeat_interval = Duration::from_secs(10);
        f
    };
    publisher.flush(tick(0)).await.unwrap();
    tokio::time::advance(Duration::from_secs(10)).await;
    publisher.flush(tick(10)).await.unwrap_err();
    let replacement = notifier(store.clone());
    replacement.inherit_retries(&publisher, |key| key == tick(0).group_key);
    drop(publisher);
    let publisher = replacement;
    tokio::time::advance(Duration::from_secs(10)).await;
    assert_eq!(store.purge(at(20)).await.unwrap(), 0);
    publisher.flush(tick(20)).await.unwrap();
    publisher.flush(tick(30)).await.unwrap();
    assert_eq!(publisher.flushes.count("resolved"), 1);
    assert_eq!(
        store.stats().pending,
        2,
        "expect one firing and one resolved"
    );
}
