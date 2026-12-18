use super::*;
use crate::{
    dispatch::Flusher,
    inhibition::Inhibitor,
    metrics::Metrics,
    notify::{Notifier, Runtime},
    queue::{InMemoryQueue, Status},
    silences::Silences,
    store::{StateStore, Store},
    suppression::Suppression,
    time::TokioClock,
};

fn notifier(queue: Arc<InMemoryQueue>, store: Arc<Store>) -> Notifier {
    let clock = Arc::new(TokioClock::new(at(0)));
    Notifier::build(
        queue,
        Suppression {
            silences: Arc::new(Silences::new(store.clone(), clock.clone(), REPEAT)),
            inhibitor: Arc::new(Inhibitor::new(vec![])),
        },
        store,
        clock,
        URL.parse().unwrap(),
        REPEAT,
        Runtime {
            pending: Default::default(),
            metrics: Metrics::new().publications,
        },
    )
}

#[tokio::test]
async fn only_acknowledged_publications_advance_history() {
    let queue = Arc::new(InMemoryQueue::new(1.try_into().unwrap()));
    let store = Arc::new(Store::in_memory());
    let publisher = notifier(queue.clone(), store.clone());
    let firing = || flush(vec![alert("n", -1, 1)], at(0));
    let resolved = || flush(vec![alert("n", -1, 1)], at(2));

    publisher.flush(firing()).await.unwrap_err();
    assert!(store.snapshot().is_empty());
    let mut events = queue.subscribe();
    publisher.flush(firing()).await.unwrap();
    // An unchanged group skips even when the subscriber is full.
    publisher.flush(firing()).await.unwrap();
    publisher.flush(resolved()).await.unwrap_err();
    let first = events.try_recv().unwrap();
    assert_eq!(first.status, Status::Firing);
    publisher.flush(resolved()).await.unwrap();
    publisher.flush(resolved()).await.unwrap();
    let second = events.try_recv().unwrap();
    assert_eq!(second.status, Status::Resolved);
    assert_eq!(first.group_key, second.group_key);
    assert_ne!(first.id, second.id);
    assert!(events.try_recv().is_err());
}

#[tokio::test]
async fn subscribers_observe_the_same_fifo_without_partial_publication() {
    use crate::queue::{NotificationQueue, PublishError};
    let queue = InMemoryQueue::new(1.try_into().unwrap());
    let mut fast = queue.subscribe();
    let mut slow = queue.subscribe();
    let event = |time| {
        let group = flush(vec![alert("n", -1, 1)], at(time));
        Arc::new(Notification::snapshot(&group, &group.alerts, URL))
    };
    let first = event(0);
    let second = event(2);
    queue.publish(first.clone()).await.unwrap();
    assert!(Arc::ptr_eq(&first, &fast.try_recv().unwrap()));
    assert_eq!(queue.publish(second.clone()).await, Err(PublishError::Full));
    assert!(fast.try_recv().is_err());
    assert!(Arc::ptr_eq(&first, &slow.try_recv().unwrap()));
    queue.publish(second.clone()).await.unwrap();
    assert!(Arc::ptr_eq(&second, &fast.try_recv().unwrap()));
    assert!(Arc::ptr_eq(&second, &slow.try_recv().unwrap()));
    drop(slow);
    queue.publish(event(3)).await.unwrap();
    drop(fast);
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
    fn notification(&self, key: &NotificationKey) -> Option<Arc<crate::store::NotificationEntry>> {
        self.backing.notification(key)
    }
    async fn write_notification(
        &self,
        entry: crate::store::NotificationEntry,
        now: DateTime<Utc>,
    ) -> Result<bool, crate::store::StoreError> {
        if entry.firing.is_empty() && self.fail.swap(false, std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::store::StoreError::Io(
                "injected resolution commit failure".into(),
            ));
        }
        self.backing.write_notification(entry, now).await
    }
}

#[tokio::test]
async fn accepted_resolution_then_log_failure_then_refire() {
    let queue = Arc::new(InMemoryQueue::new(3.try_into().unwrap()));
    let mut events = queue.subscribe();
    let store = Arc::new(Store::in_memory());
    let mut publisher = notifier(queue, store.clone());
    publisher.store = Arc::new(FailOnce {
        backing: store,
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
    publisher
        .flush(flush(vec![alert("n", -1, 60)], at(4)))
        .await
        .unwrap();
    for expected in [Status::Firing, Status::Resolved, Status::Firing] {
        assert_eq!(events.try_recv().unwrap().status, expected);
    }
}
