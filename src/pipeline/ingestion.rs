//! Plan concurrently within one generation, then admit batches in registration order.
use chrono::{DateTime, Utc};
use tokio::sync::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::time::Clock;

pub(super) struct Ingestion {
    registration: Mutex<()>,
    generation: RwLock<()>,
    admission: Mutex<()>,
}

pub(super) struct Turn<'a> {
    pub now: DateTime<Utc>,
    _admission: MutexGuard<'a, ()>,
    _generation: RwLockReadGuard<'a, ()>,
}

impl Ingestion {
    pub fn new() -> Self {
        Self {
            registration: Mutex::new(()),
            // Bound memory retained by batches waiting for publication.
            generation: RwLock::with_max_readers((), 8),
            admission: Mutex::new(()),
        }
    }

    pub async fn exclusive(&self) -> RwLockWriteGuard<'_, ()> {
        self.generation.write().await
    }

    pub async fn plan<F: Future>(
        &self,
        clock: &dyn Clock,
        plan: impl FnOnce(DateTime<Utc>) -> F,
    ) -> (Turn<'_>, F::Output) {
        // Only one reader can wait for a slot. Otherwise a reload could
        // wake multiple readers and let a later update register first.
        let registration = self.registration.lock().await;
        let generation = self.generation.read().await;
        let now = clock.now();

        // Enqueue before releasing registration, even at the end of a
        // Tokio task budget. Cancellation drops the FIFO waiter or guard.
        let (admission, output) = tokio::join!(
            biased;
            tokio::task::unconstrained(self.admission.lock()),
            async {
                drop(registration);
                plan(now).await
            },
        );
        (
            Turn {
                now,
                _admission: admission,
                _generation: generation,
            },
            output,
        )
    }

    #[cfg(test)]
    pub async fn pause_publication(&self) -> MutexGuard<'_, ()> {
        self.admission.lock().await
    }
}
