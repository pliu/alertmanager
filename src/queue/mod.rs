//! Notification publishing boundary. Success transfers responsibility to the queue.
mod kafka;
pub use crate::notification_event::{Notification, NotificationAlert, NotificationId, Status};
pub use kafka::KafkaQueue;

use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio::sync::mpsc;

use async_trait::async_trait;

/// A publisher must acknowledge only after accepting the complete snapshot.
/// Backend retries within this call must reuse the event ID and payload.
/// Errors and cancellation leave the immutable outbox record pending.
/// Every retry, including after a restart, uses the same ID and payload.
#[async_trait]
pub trait NotificationQueue: Send + Sync {
    /// Combined key and value budget after transport framing, if bounded.
    fn record_budget(&self) -> Option<usize> {
        None
    }

    async fn publish(&self, event: Arc<Notification>) -> Result<(), PublishError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PublishError {
    #[error("notification queue full")]
    Full,
    #[error("notification queue unavailable")]
    Unavailable,
    #[error("notification exceeds the queue size limit")]
    TooLarge,
    #[error("notification rejected by queue")]
    Rejected,
    #[error("queue acknowledgement unknown")]
    Unknown,
}

/// A bounded development queue with one FIFO reader.
///
/// # Panics
/// Panics if capacity exceeds Tokio's channel limit.
pub fn in_memory(
    capacity: NonZeroUsize,
) -> (
    Arc<dyn NotificationQueue>,
    mpsc::Receiver<Arc<Notification>>,
) {
    let (tx, rx) = mpsc::channel(capacity.get());
    (Arc::new(tx), rx)
}

#[async_trait]
impl NotificationQueue for mpsc::Sender<Arc<Notification>> {
    async fn publish(&self, event: Arc<Notification>) -> Result<(), PublishError> {
        self.try_send(event).map_err(|err| match err {
            mpsc::error::TrySendError::Full(_) => PublishError::Full,
            mpsc::error::TrySendError::Closed(_) => PublishError::Unavailable,
        })
    }
}

#[cfg(test)]
mod tests;
