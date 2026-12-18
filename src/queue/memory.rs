use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::sync::mpsc::{self, Receiver, Sender};

use super::{Notification, NotificationQueue, PublishError};

/// Bounded, process-local development queue. Each subscription gets every
/// subsequent publication. Dropping a subscription discards its unread items.
pub struct InMemoryQueue {
    capacity: NonZeroUsize,
    subscribers: Mutex<Vec<Sender<Arc<Notification>>>>,
}

impl InMemoryQueue {
    /// # Panics
    /// Panics if capacity exceeds Tokio's channel limit.
    pub fn new(capacity: NonZeroUsize) -> Self {
        assert!(capacity.get() <= tokio::sync::Semaphore::MAX_PERMITS);
        Self {
            capacity,
            subscribers: Mutex::default(),
        }
    }

    pub fn subscribe(&self) -> Receiver<Arc<Notification>> {
        let (tx, rx) = mpsc::channel(self.capacity.get());
        let mut subscribers = self.subscribers.lock().unwrap();
        subscribers.retain(|s| !s.is_closed());
        subscribers.push(tx);
        rx
    }
}

#[async_trait]
impl NotificationQueue for InMemoryQueue {
    async fn publish(&self, event: Arc<Notification>) -> Result<(), PublishError> {
        // Serialize producers and reserve every slot before sending anything.
        // A full subscriber must not cause duplicates for faster subscribers.
        let mut subscribers = self.subscribers.lock().unwrap();
        subscribers.retain(|s| !s.is_closed());
        if subscribers.is_empty() {
            return Err(PublishError::Unavailable);
        }
        let permits = subscribers
            .iter()
            .map(|s| {
                s.try_reserve().map_err(|err| match err {
                    mpsc::error::TrySendError::Full(_) => PublishError::Full,
                    mpsc::error::TrySendError::Closed(_) => PublishError::Unavailable,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        for permit in permits {
            permit.send(event.clone());
        }
        Ok(())
    }
}
