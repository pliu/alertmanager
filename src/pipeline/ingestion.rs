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

use super::{App, IngestError, IngestError::ShuttingDown};
use crate::{alerts::Alert, config::Config};
use std::sync::Arc;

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
                let pipeline = self.read_pipeline(Arc::clone).await;
                let alerts = prepare(&pipeline.config, now);
                let batch = pipeline.dispatcher.plan(alerts).await.map_err(|error| {
                    tracing::error!(%error, "route evaluation failed");
                    IngestError::Routing
                })?;
                Ok((pipeline, batch))
            })
            .await;
        let (pipeline, batch) = plan?;
        let now = turn.now;
        let admitted = pipeline
            .dispatcher
            .admit(
                batch,
                pipeline.config.global.max_groups,
                now,
                |fp| self.alerts().known_resolution(fp, now),
                self.store(),
            )
            .await
            .map_err(|err| {
                tracing::error!(%err, "cannot check pending resolutions");
                IngestError::History
            })?
            .ok_or(IngestError::GroupLimit)?;
        // API snapshots see either side of publication, never a partially seeded batch.
        let _publication = self.runtime.pipelines.write().await;
        if !self.is_ready() {
            return Err(ShuttingDown);
        }
        admitted.publish(|alert| self.alerts().put(alert, now));
        Ok(())
    }
}
