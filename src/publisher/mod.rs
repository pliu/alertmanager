//! A single publisher owns dispatch across all configuration generations.
use futures_util::FutureExt;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, sleep_until, timeout};

use crate::metrics::{Publication, PublishMetrics};
use crate::notification_event::{Notification, NotificationId};
use crate::queue::{NotificationQueue, PublishError};
use crate::store::Outbox;

const CONCURRENCY: usize = 16;
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);
const FIRST_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(60);

pub(crate) async fn run(
    outbox: Arc<dyn Outbox>,
    queue: Arc<dyn NotificationQueue>,
    metrics: PublishMetrics,
    stop: oneshot::Receiver<()>,
    grace: Duration,
) {
    let (drain, mut draining) = watch::channel(false);
    let worker = async {
        loop {
            // A failed worker drops its outstanding tasks. The durable
            // outbox supplies any unacknowledged events on restart.
            let result = std::panic::AssertUnwindSafe(publish_ready(
                &outbox,
                &queue,
                &metrics,
                &mut draining,
            ))
            .catch_unwind()
            .await;
            match result {
                Ok(Err(err)) => {
                    tracing::error!(%err, "publication task failed, restarting publisher")
                }
                Err(_) => tracing::error!("outbox worker panicked, restarting publisher"),
                Ok(Ok(())) => return,
            }
            metrics.storage_failed.inc();
            sleep(FIRST_RETRY).await;
        }
    };
    tokio::pin!(worker);
    tokio::select! {
        _ = &mut worker => return,
        result = stop => if result.is_err() { return; },
    }
    // Let the worker finish any in-flight storage calls. If the broker stays
    // unavailable, unacknowledged records remain on disk for the next startup.
    drain.send_replace(true);
    let _ = timeout(grace, worker).await;
}

async fn publish_ready(
    outbox: &Arc<dyn Outbox>,
    queue: &Arc<dyn NotificationQueue>,
    metrics: &PublishMetrics,
    draining: &mut watch::Receiver<bool>,
) -> Result<(), tokio::task::JoinError> {
    // Independent groups can publish and acknowledge concurrently.
    let mut active = JoinSet::new();
    let mut busy = HashSet::new();
    let mut retries = HashMap::new();
    loop {
        // The index can reach zero before the last acknowledgement returns.
        // Join the send tasks as well before releasing the database.
        if *draining.borrow_and_update() && active.is_empty() && outbox.is_empty() {
            return Ok(());
        }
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
                        let outbox = outbox.clone();
                        let queue = queue.clone();
                        let metrics = metrics.clone();
                        active.spawn(async move {
                            send(outbox.as_ref(), queue.as_ref(), &metrics, event, previous).await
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
                    let (id, retry) = result?;
                    busy.remove(&id);
                    if let Some(delay) = retry {
                        retries.insert(id, delay);
                    }
                }
            }
            _ = draining.changed() => {}
            _ = outbox.changed().notified(), if active.len() < CONCURRENCY => {}
            _ = async { sleep_until(wake.unwrap()).await }, if wake.is_some() && active.len() < CONCURRENCY => {}
        }
    }
}

async fn send(
    outbox: &dyn Outbox,
    queue: &dyn NotificationQueue,
    metrics: &PublishMetrics,
    event: Arc<Notification>,
    previous: Option<Duration>,
) -> (NotificationId, Option<Duration>) {
    let publication = Publication::start(metrics, &event);
    // A backend panic or timeout is ambiguous. Keep this event pending.
    let result =
        std::panic::AssertUnwindSafe(timeout(ATTEMPT_TIMEOUT, queue.publish(event.clone())))
            .catch_unwind()
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or(Err(PublishError::Unknown));
    publication.finish(result);
    if let Err(err) = result {
        let delay = previous.map_or(FIRST_RETRY, |prev| (prev * 2).min(MAX_RETRY));
        tracing::warn!(%err, epoch = %event.id.epoch, sequence = event.id.sequence, ?delay, "queue publish failed, retaining event");
        outbox.defer(&event, Instant::now() + delay);
        return (event.id, Some(delay));
    }
    // Retry a failed local delete without resending an acknowledged record.
    loop {
        let ack = std::panic::AssertUnwindSafe(async { outbox.acknowledge(&event).await });
        match ack.catch_unwind().await {
            Ok(Ok(())) => break,
            Ok(Err(err)) => {
                tracing::error!(%err, epoch = %event.id.epoch, sequence = event.id.sequence, "outbox acknowledgement write failed")
            }
            Err(_) => {
                tracing::error!(epoch = %event.id.epoch, sequence = event.id.sequence, "outbox acknowledgement panicked")
            }
        }
        metrics.storage_failed.inc();
        sleep(FIRST_RETRY).await;
    }
    (event.id, None)
}

#[cfg(test)]
mod tests;
