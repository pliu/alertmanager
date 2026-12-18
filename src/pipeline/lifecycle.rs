//! Single owner of configuration transitions and orderly shutdown.
use super::{
    App, IngestError, Pipeline, PipelineResources, ReloadError, SHUTDOWN_GRACE,
    ingestion::{Ingestion, Turn},
    log_config_error, log_config_warnings,
};
use crate::alerts::Alert;
use crate::config::{self, Config};
use crate::dispatch::Batch;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock, watch};

// Take lifecycle (reload/shutdown), then ingestion, then pipelines.
// Only lifecycle spans the old dispatcher's reload drain.
pub(super) struct PipelineRuntime {
    pub(super) config_file: PathBuf,
    pub(super) resources: Arc<PipelineResources>,
    pipelines: RwLock<Pipelines>,
    lifecycle: Mutex<()>,
    pub(super) ingestion: Ingestion,
    stopping: watch::Sender<bool>,
}

// During reload, submissions and their API snapshots use the validated
// replacement. Only the active dispatcher may start group flushes.
struct Pipelines {
    active: Arc<Pipeline>,
    staged: Option<Arc<Pipeline>>,
    rejected_reload: Option<Arc<[String]>>,
}

impl Pipelines {
    fn new(active: Arc<Pipeline>) -> Self {
        Self {
            active,
            staged: None,
            rejected_reload: None,
        }
    }
    fn active(&self) -> Arc<Pipeline> {
        self.active.clone()
    }
    fn incoming(&self) -> &Arc<Pipeline> {
        self.staged.as_ref().unwrap_or(&self.active)
    }
}

impl App {
    /// The active publishing pipeline until its in-flight work has drained.
    pub async fn active_pipeline(&self) -> Arc<Pipeline> {
        self.runtime.pipelines.read().await.active()
    }

    pub(crate) async fn with_incoming_pipeline<T>(
        &self,
        read: impl FnOnce(&Arc<Pipeline>) -> T,
    ) -> T {
        let pipelines = self.runtime.pipelines.read().await;
        read(pipelines.incoming())
    }

    // Holding Turn pins the generation until the entire batch is visible.
    pub(super) async fn publish_batch(
        &self,
        turn: Turn<'_>,
        batch: Batch<Alert>,
    ) -> Result<(), IngestError> {
        let pipelines = self.runtime.pipelines.write().await;
        if !self.is_ready() {
            return Err(IngestError::ShuttingDown);
        }
        // Apply every update in input order. Only the final revision of
        // each fingerprint should reach the dispatcher and inhibitor.
        let mut latest = BTreeMap::new();
        for (alert, routes) in batch {
            let stored = self.alerts().put(alert, turn.now);
            latest.insert(stored.labels.fingerprint(), (stored, routes));
        }
        pipelines
            .incoming()
            .dispatcher
            .publish_at(latest.into_values().collect(), turn.now);
        Ok(())
    }

    pub(crate) async fn config_status(&self) -> (Arc<Config>, Option<Arc<[String]>>) {
        let pipelines = self.runtime.pipelines.read().await;
        match &pipelines.staged {
            Some(staged) => (staged.config.clone(), None),
            None => (
                pipelines.active.config.clone(),
                pipelines.rejected_reload.clone(),
            ),
        }
    }

    pub async fn reload(&self) -> Result<config::ReloadReport, ReloadError> {
        let runtime = self.runtime.clone();
        // A disconnected caller can drop its join handle without stopping the swap.
        tokio::spawn(async move { runtime.reload().await })
            .await
            .expect("configuration reload task panicked")
    }

    pub fn is_ready(&self) -> bool {
        !*self.runtime.stopping.borrow()
    }

    pub fn begin_shutdown(&self) {
        self.runtime.stopping.send_replace(true);
    }

    pub async fn wait_for_shutdown(&self) {
        wait_for_shutdown(&mut self.runtime.shutdown_signal()).await;
    }

    pub async fn shutdown(&self) {
        self.begin_shutdown();
        let _lifecycle = self.runtime.lifecycle.lock().await;
        let mut maintenance = self.maintenance.lock().await;
        if let Some(task) = maintenance.as_mut() {
            // Serialize with in-flight ingestion and any reload that already started.
            {
                let _generation = self.runtime.ingestion.exclusive().await;
                self.active_pipeline()
                    .await
                    .dispatcher
                    .stop(SHUTDOWN_GRACE)
                    .await;
            }
            if let Err(error) = task.await {
                tracing::error!(%error, "maintenance task failed");
            }
            maintenance.take();
        }
        if let Some((stop, task)) = self.publisher.lock().await.take() {
            let _ = stop.send(());
            if let Err(error) = task.await {
                tracing::error!(%error, "publisher task failed");
            }
        }
    }
}

impl PipelineRuntime {
    pub(super) fn new(
        config_file: PathBuf,
        resources: Arc<PipelineResources>,
        pipeline: Arc<Pipeline>,
    ) -> Self {
        Self {
            config_file,
            resources,
            pipelines: RwLock::new(Pipelines::new(pipeline)),
            lifecycle: Mutex::new(()),
            ingestion: Ingestion::new(),
            stopping: watch::Sender::new(false),
        }
    }

    pub(super) fn shutdown_signal(&self) -> watch::Receiver<bool> {
        self.stopping.subscribe()
    }

    #[cfg(test)]
    pub(super) async fn pause_changes(&self) -> impl Drop + '_ {
        self.pipelines.read().await
    }

    pub(super) async fn collect_expired(&self) {
        let _generation = self.ingestion.exclusive().await;
        let existing = {
            let pipelines = self.pipelines.write().await;
            if *self.stopping.borrow() {
                return;
            }
            let resources = &self.resources;
            let removed = resources.alerts.collect_garbage(resources.clock.now());
            let existing = resources.alerts.fingerprints();
            pipelines.incoming().dispatcher.collect(&removed, &existing);
            existing
        };
        self.resources.silences.retain_cache(&existing);
    }

    fn ensure_running(&self) -> Result<watch::Ref<'_, bool>, ReloadError> {
        let stopping = self.stopping.borrow();
        if *stopping {
            return Err(ReloadError::ShuttingDown);
        }
        Ok(stopping)
    }

    pub(super) async fn reload(&self) -> Result<config::ReloadReport, ReloadError> {
        let _lifecycle = self.lifecycle.lock().await;
        let result = self.try_reload().await;
        if matches!(result, Err(ReloadError::Routing)) {
            self.resources.metrics.config_load_failed();
        }
        if let Err(ReloadError::Invalid(error)) = &result {
            let mut pipelines = self.pipelines.write().await;
            let _running = self.ensure_running()?;
            self.resources.metrics.config_load_failed();
            log_config_error("configuration reload failed", error);
            pipelines.rejected_reload =
                Some(error.problems.iter().map(ToString::to_string).collect());
        }
        result
    }

    async fn try_reload(&self) -> Result<config::ReloadReport, ReloadError> {
        self.ensure_running()?;
        let path = self.config_file.clone();
        let resources = self.resources.clone();
        let previous = self.pipelines.read().await.active.config.clone();
        let replacement = tokio::task::spawn_blocking(move || {
            config::reload(&path, &previous).map(|config| resources.build(config))
        })
        .await
        .expect("configuration loader panicked")?;

        let current = self.begin_handoff(replacement.clone()).await?;
        // Wait for local decisions only. Queue publication spans generations.
        let deadlines = current.dispatcher.finish_drain().await;
        {
            let _generation = self.ingestion.exclusive().await;
            let mut pipelines = self.pipelines.write().await;
            pipelines.staged = None;
            let _running = self.ensure_running()?;
            self.resources
                .metrics
                .config_loaded(&replacement.config, self.resources.clock.now());
            replacement.dispatcher.activate(&deadlines);
            pipelines.active = replacement.clone();
            pipelines.rejected_reload = None;
        }
        log_config_warnings(&replacement.config);
        let report = &replacement.config.report;
        if report.is_partial() {
            tracing::warn!(?report, "configuration partially reloaded");
        } else {
            tracing::info!(?report, "configuration reloaded");
        }
        Ok(report.clone())
    }

    pub(super) async fn begin_handoff(
        &self,
        replacement: Arc<Pipeline>,
    ) -> Result<Arc<Pipeline>, ReloadError> {
        let _generation = self.ingestion.exclusive().await;
        self.ensure_running()?;
        let _preflight = self.resources.metrics.preflight.start_timer();
        let current = self.pipelines.read().await.active();
        let now = self.resources.clock.now();
        replacement
            .dispatcher
            .stage_from(&current.dispatcher, self.resources.alerts.firing(now), now)
            .await
            .map_err(|error| {
                tracing::error!(%error, "reload routing worker failed");
                ReloadError::Routing
            })?;
        let mut pipelines = self.pipelines.write().await;
        let _running = self.ensure_running()?;
        current.dispatcher.begin_drain(SHUTDOWN_GRACE);
        pipelines.staged = Some(replacement);
        Ok(current)
    }
}

pub(super) async fn wait_for_shutdown(stopping: &mut watch::Receiver<bool>) {
    let _ = stopping.wait_for(|stopping| *stopping).await;
}
