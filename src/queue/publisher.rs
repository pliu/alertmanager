//! A single publisher owns dispatch across all configuration generations.
use futures_util::FutureExt;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, sleep_until, timeout};

use super::{Notification, NotificationQueue, PublishError};
use crate::metrics::{Publication, PublishMetrics};
use crate::store::{Outbox, StateStore};

const CONCURRENCY: usize = 16;
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);
const FIRST_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(60);

pub(crate) async fn run(
    store: Arc<dyn StateStore>,
    queue: Arc<dyn NotificationQueue>,
    metrics: PublishMetrics,
    stop: oneshot::Receiver<()>,
    grace: Duration,
) {
    let outbox = store.outbox();
    let mut draining = false;
    let worker = async {
        // Acknowledgements and reads both acquire the store writer lock.
        // Poll each attempt independently so a queued writer cannot stall
        // behind a read awaiting the same lock.
        let mut active = JoinSet::new();
        let mut busy = HashSet::new();
        let mut retries = HashMap::new();
        loop {
            let mut wake = None;
            if active.len() < CONCURRENCY {
                match outbox.heads(&busy, CONCURRENCY - active.len()).await {
                    Ok((events, next_retry)) => {
                        wake = next_retry;
                        for event in events {
                            let previous = retries.remove(&event.id);
                            if previous.is_some() {
                                metrics.retries.inc();
                            }
                            busy.insert(event.id);
                            let store = store.clone();
                            let queue = queue.clone();
                            let metrics = metrics.clone();
                            active.spawn(async move {
                                send(store.outbox(), queue.as_ref(), &metrics, event, previous)
                                    .await
                            });
                        }
                    }
                    Err(err) => {
                        metrics.storage_failed.inc();
                        tracing::error!(%err, "outbox read failed");
                        sleep(FIRST_RETRY).await;
                        continue;
                    }
                }
            }
            tokio::select! {
                Some(result) = active.join_next(), if !active.is_empty() => {
                    // One durable commit can finish many acknowledgements.
                    // Refill all available slots in the next outbox read.
                    for result in std::iter::once(result).chain(std::iter::from_fn(|| active.try_join_next())) {
                        let (id, retry) = result.expect("outbox publish task failed");
                        busy.remove(&id);
                        if let Some(delay) = retry {
                            retries.insert(id, delay);
                        }
                    }
                }
                _ = outbox.changed().notified(), if active.len() < CONCURRENCY => {}
                _ = async { sleep_until(wake.unwrap()).await }, if wake.is_some() && active.len() < CONCURRENCY => {}
            }
        }
    };
    tokio::pin!(worker);
    tokio::select! {
        _ = &mut worker => {}
        result = stop => { draining = result.is_ok(); }
    }
    if draining && outbox.stats().pending != 0 {
        // Any incomplete attempts remain on disk. A broker outage cannot
        // hold shutdown open indefinitely.
        let wait = async {
            while outbox.stats().pending != 0 {
                sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            _ = worker => {}
            _ = timeout(grace, wait) => {}
        }
    }
}

async fn send(
    outbox: &dyn Outbox,
    queue: &dyn NotificationQueue,
    metrics: &PublishMetrics,
    event: Arc<Notification>,
    previous: Option<Duration>,
) -> (uuid::Uuid, Option<Duration>) {
    let publication = Publication::start(metrics, &event);
    // A backend panic or timeout is ambiguous. Keep this UUID pending.
    let result =
        std::panic::AssertUnwindSafe(timeout(ATTEMPT_TIMEOUT, queue.publish(event.clone())))
            .catch_unwind()
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or(Err(PublishError::Unknown));
    if let Err(err) = result {
        let delay = previous.map_or(FIRST_RETRY, |prev| (prev * 2).min(MAX_RETRY));
        tracing::warn!(%err, event_id = %event.id, ?delay, "queue publish failed, retaining event");
        outbox.defer(&event, Instant::now() + delay);
        return (event.id, Some(delay));
    }
    publication.succeed();
    // Retry a failed local delete without resending an acknowledged record.
    while let Err(err) = outbox.acknowledge(&event).await {
        metrics.storage_failed.inc();
        tracing::error!(%err, event_id = %event.id, "outbox acknowledgement write failed");
        sleep(FIRST_RETRY).await;
    }
    (event.id, None)
}
