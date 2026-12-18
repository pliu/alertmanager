//! Plan concurrently within one generation, then publish batches in registration order.
use super::{App, IngestError, IngestError::ShuttingDown};
use crate::{alerts::Alert, config::Config};
use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use tokio::sync::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::time::Clock;

pub(super) struct Ingestion {
    registration: Mutex<()>,
    generation: RwLock<()>,
    publication: Mutex<()>,
}

struct Turn<'a> {
    pub now: DateTime<Utc>,
    _publication: MutexGuard<'a, ()>,
    _generation: RwLockReadGuard<'a, ()>,
}

impl Ingestion {
    pub fn new() -> Self {
        Self {
            registration: Mutex::new(()),
            // Bound memory retained by batches waiting for publication.
            generation: RwLock::with_max_readers((), 8),
            publication: Mutex::new(()),
        }
    }

    pub async fn exclusive(&self) -> RwLockWriteGuard<'_, ()> {
        self.generation.write().await
    }

    async fn plan<F: Future>(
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
        let (publication, output) = tokio::join!(
            biased;
            tokio::task::unconstrained(self.publication.lock()),
            async {
                drop(registration);
                plan(now).await
            },
        );
        (
            Turn {
                now,
                _publication: publication,
                _generation: generation,
            },
            output,
        )
    }

    #[cfg(test)]
    pub async fn pause_publication(&self) -> MutexGuard<'_, ()> {
        self.publication.lock().await
    }
}

impl App {
    pub async fn ingest(&self, alerts: Vec<Alert>) -> Result<(), IngestError> {
        self.ingest_with(|_, _| alerts).await
    }

    pub(crate) async fn ingest_with(
        &self,
        prepare: impl FnOnce(&Config, DateTime<Utc>) -> Vec<Alert>,
    ) -> Result<(), IngestError> {
        if !self.is_ready() {
            return Err(ShuttingDown);
        }
        let (turn, plan) = self
            .runtime
            .ingestion
            .plan(self.runtime.resources.clock.as_ref(), |now| async move {
                if !self.is_ready() {
                    return Err(ShuttingDown);
                }
                let pipeline = self.with_incoming_pipeline(Arc::clone).await;
                let alerts = prepare(&pipeline.config, now);
                pipeline.dispatcher.plan(alerts).await.map_err(|error| {
                    tracing::error!(%error, "route evaluation failed");
                    IngestError::Routing
                })
            })
            .await;
        let batch = plan?;
        // Turn pins the generation and publication order through the last write.
        self.runtime
            .update_incoming(|pipeline| {
                if pipeline.is_draining() {
                    return Err(ShuttingDown);
                }
                // Apply every update in input order. Only the final revision of
                // each fingerprint should reach the dispatcher and inhibitor.
                let mut latest = BTreeMap::new();
                for (alert, routes) in batch {
                    let stored = self.alerts().put(alert, turn.now);
                    latest.insert(stored.labels.fingerprint(), (stored, routes));
                }
                pipeline
                    .dispatcher
                    .publish_at(latest.into_values().collect(), turn.now);
                Ok(())
            })
            .await
            .ok_or(ShuttingDown)?
    }
}
