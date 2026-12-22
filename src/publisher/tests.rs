use crate::{
    metrics::Metrics,
    queue::{self, Notification, Status},
    store::{NotificationLog, Outbox, Store},
};
use std::{sync::Arc, time::Duration};

// Seed the real FIFO directly so publication tests need no routing pipeline.
async fn enqueue(store: &Store, status: Status) {
    let (mut history, mut event) = crate::store::tests::decision();
    let old = store.notification(&history.group_key);
    if let Some(previous) = &old {
        history.updated_at = previous.updated_at + chrono::TimeDelta::milliseconds(1);
    }
    event.status = status;
    store
        .commit_notification(old, history, Some(event))
        .await
        .unwrap();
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
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(super::run(
        store.clone(),
        Arc::new(Uncertain {
            observed,
            attempts: AtomicUsize::new(0),
        }),
        Metrics::new().publications,
        stopped,
        Duration::from_secs(1),
    ));
    enqueue(&store, Status::Firing).await;
    let first = received.recv().await.unwrap();
    enqueue(&store, Status::Resolved).await;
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
    enqueue(&store, Status::Firing).await;
    let (queue, mut rx) = queue::in_memory(2.try_into().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let metrics = Metrics::new();
    let task = tokio::spawn(super::run(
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

#[tokio::test]
async fn shutdown_waits_for_the_last_acknowledgement_to_return() {
    use crate::queue::NotificationId;
    use crate::store::{OutboxStats, StoreError};
    use std::collections::HashSet;
    use tokio::sync::Notify;
    use tokio::time::Instant;

    struct DelayedAck {
        store: Store,
        committed: Notify,
        release: Notify,
    }

    #[async_trait::async_trait]
    impl Outbox for DelayedAck {
        fn stats(&self) -> OutboxStats {
            self.store.stats()
        }
        fn changed(&self) -> &Notify {
            self.store.changed()
        }
        fn defer(&self, event: &Notification, until: Instant) {
            self.store.defer(event, until);
        }
        async fn heads(
            &self,
            skip: &HashSet<NotificationId>,
            limit: usize,
        ) -> Result<(Vec<Arc<Notification>>, Option<Instant>), StoreError> {
            self.store.heads(skip, limit).await
        }
        async fn acknowledge(&self, event: &Notification) -> Result<(), StoreError> {
            self.store.acknowledge(event).await?;
            // The index is empty while this task still owns the store.
            self.committed.notify_one();
            self.release.notified().await;
            Ok(())
        }
    }

    let outbox = Arc::new(DelayedAck {
        store: Store::in_memory(),
        committed: Notify::new(),
        release: Notify::new(),
    });
    enqueue(&outbox.store, Status::Firing).await;
    let (queue, _rx) = queue::in_memory(1.try_into().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let publisher = super::run(
        outbox.clone(),
        queue,
        Metrics::new().publications,
        stopped,
        Duration::from_secs(5),
    );
    tokio::pin!(publisher);
    tokio::select! {
        _ = &mut publisher => panic!("publisher exited before shutdown"),
        _ = outbox.committed.notified() => {}
    }
    assert!(outbox.is_empty());
    stop.send(()).unwrap();
    assert!(futures_util::poll!(&mut publisher).is_pending());
    outbox.release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), publisher)
        .await
        .unwrap();
    assert_eq!(Arc::strong_count(&outbox), 1);
}

#[tokio::test(start_paused = true)]
async fn shutdown_stops_at_grace_and_keeps_unpublished_events_for_retry() {
    let store = Arc::new(Store::in_memory());
    enqueue(&store, Status::Firing).await;
    let (queue, rx) = queue::in_memory(1.try_into().unwrap());
    drop(rx);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let grace = Duration::from_secs(1);
    let publisher = super::run(
        store.clone(),
        queue,
        Metrics::new().publications,
        stopped,
        grace,
    );
    stop.send(()).unwrap();
    let started = tokio::time::Instant::now();
    tokio::time::timeout(grace * 2, publisher).await.unwrap();
    assert!(started.elapsed() >= grace);
    assert_eq!(store.stats().pending, 1);
}
