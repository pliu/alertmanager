//! Single owner of configuration transitions and orderly shutdown.
use super::{
    App, Pipeline, PipelineResources, ReloadError, SHUTDOWN_GRACE, ingestion::Ingestion,
    log_config_error, log_config_warnings,
};
use crate::config::{self, Config};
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

// Only a completed drain can supply the schedules used to activate a replacement.
pub(super) struct Handoff {
    previous: Arc<Pipeline>,
    replacement: Arc<Pipeline>,
}

struct Drained {
    replacement: Arc<Pipeline>,
    deadlines: crate::dispatch::Deadlines,
}

impl Handoff {
    async fn drain(self) -> Drained {
        Drained {
            deadlines: self.previous.dispatcher.finish_drain().await,
            replacement: self.replacement,
        }
    }
}

impl Drained {
    fn activate(self, pipelines: &mut Pipelines) -> Arc<Pipeline> {
        self.replacement
            .notifier
            .inherit_retries(&pipelines.active.notifier, |key| {
                self.replacement.dispatcher.has_group(key)
            });
        self.replacement.dispatcher.activate(&self.deadlines);
        pipelines.active = self.replacement.clone();
        pipelines.rejected_reload = None;
        self.replacement
    }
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

    pub(super) async fn with_incoming_pipeline<T>(
        &self,
        read: impl FnOnce(&Arc<Pipeline>) -> T,
    ) -> T {
        let pipelines = self.runtime.pipelines.read().await;
        read(pipelines.incoming())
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
        self.apply_change(None).await
    }

    pub async fn watch_config(&self, mut watcher: config::Watcher) {
        loop {
            let change;
            (watcher, change) = watcher.next_change().await;
            match self.apply_change(Some(change)).await {
                Err(ReloadError::ShuttingDown) => return,
                Err(ReloadError::Routing) => watcher.retry(),
                Ok(_) | Err(ReloadError::Invalid(_)) => {}
            }
        }
    }

    async fn apply_change(
        &self,
        snapshot: Option<config::Snapshot>,
    ) -> Result<config::ReloadReport, ReloadError> {
        let runtime = self.runtime.clone();
        // Cancelling the watch during shutdown must not interrupt the handoff.
        tokio::spawn(async move { runtime.reload(snapshot).await })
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

    // Callers hold an ingestion turn or exclusive generation guard. Keep the
    // write lock private and never suspend while changing the incoming indexes.
    pub(super) async fn update_incoming<T>(
        &self,
        update: impl FnOnce(&Pipeline) -> T,
    ) -> Option<T> {
        let pipelines = self.pipelines.write().await;
        if *self.stopping.borrow() {
            return None;
        }
        Some(update(pipelines.incoming()))
    }

    fn ensure_running(&self) -> Result<watch::Ref<'_, bool>, ReloadError> {
        let stopping = self.stopping.borrow();
        if *stopping {
            return Err(ReloadError::ShuttingDown);
        }
        Ok(stopping)
    }

    pub(super) async fn reload(
        &self,
        snapshot: Option<config::Snapshot>,
    ) -> Result<config::ReloadReport, ReloadError> {
        let _lifecycle = self.lifecycle.lock().await;
        let result = self.try_reload(snapshot).await;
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

    async fn try_reload(
        &self,
        snapshot: Option<config::Snapshot>,
    ) -> Result<config::ReloadReport, ReloadError> {
        self.ensure_running()?;
        let path = self.config_file.clone();
        let resources = self.resources.clone();
        let previous = self.pipelines.read().await.active.config.clone();
        let replacement = tokio::task::spawn_blocking(move || {
            match snapshot {
                Some(source) => source.select(Some(&previous)),
                None => config::reload(&path, &previous),
            }
            .map(|config| resources.build(config))
        })
        .await
        .expect("configuration loader panicked")?;

        let handoff = self.begin_handoff(replacement).await?;
        // Wait for local decisions only. Queue publication spans generations.
        let drained = handoff.drain().await;
        let replacement = {
            let _generation = self.ingestion.exclusive().await;
            let mut pipelines = self.pipelines.write().await;
            pipelines.staged = None;
            let _running = self.ensure_running()?;
            self.resources
                .metrics
                .config_loaded(&drained.replacement.config, self.resources.clock.now());
            drained.activate(&mut pipelines)
        };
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
    ) -> Result<Handoff, ReloadError> {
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
        pipelines.staged = Some(replacement.clone());
        Ok(Handoff {
            previous: current,
            replacement,
        })
    }
}

pub(super) async fn wait_for_shutdown(stopping: &mut watch::Receiver<bool>) {
    let _ = stopping.wait_for(|stopping| *stopping).await;
}
