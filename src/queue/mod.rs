//! Notification publishing boundary. Success transfers responsibility to the queue.
mod memory;
pub use crate::notification::{Notification, NotificationAlert, Status};
pub use memory::InMemoryQueue;

use std::sync::Arc;

use async_trait::async_trait;

/// A publisher must acknowledge only after accepting the complete snapshot.
/// Backend retries within this call must reuse the event ID and payload.
/// Errors and cancellation leave the immutable outbox record pending.
/// Every retry, including after a restart, uses the same ID and payload.
#[async_trait]
pub trait NotificationQueue: Send + Sync {
    async fn publish(&self, event: Arc<Notification>) -> Result<(), PublishError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PublishError {
    #[error("notification queue full")]
    Full,
    #[error("notification queue unavailable")]
    Unavailable,
    #[error("notification rejected by queue")]
    Rejected,
    #[error("queue acknowledgement unknown")]
    Unknown,
}
