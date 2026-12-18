//! Single owner of configuration transitions and orderly shutdown.
use super::{
    App, Pipeline, PipelineRuntime, ReloadError, SHUTDOWN_GRACE, log_config_error,
    log_config_warnings,
};
use crate::config::{self, Config, ConfigError, Problem};
use std::sync::Arc;
use tokio::sync::watch;

// During reload, submissions and their API snapshots use the validated
// replacement. Only the active dispatcher may start group flushes.
pub(super) struct Pipelines {
    active: Arc<Pipeline>,
    staged: Option<Arc<Pipeline>>,
    rejected_reload: Option<Arc<[String]>>,
}

impl Pipelines {
    pub(super) fn new(active: Arc<Pipeline>) -> Self {
        Self {
            active,
            staged: None,
            rejected_reload: None,
        }
    }
    pub(super) fn active(&self) -> Arc<Pipeline> {
        self.active.clone()
    }
    pub(super) fn incoming(&self) -> &Arc<Pipeline> {
        self.staged.as_ref().unwrap_or(&self.active)
    }
}

impl App {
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
        wait_for_shutdown(&mut self.runtime.stopping.subscribe()).await;
    }

    pub async fn shutdown(&self) {
        self.begin_shutdown();
        let _lifecycle = self.runtime.lifecycle.lock().await;
        let mut maintenance = self.maintenance.lock().await;
        if let Some(task) = maintenance.as_mut() {
            // Serialize with in-flight ingestion and any reload that already started.
            {
                let _generation = self.runtime.ingestion.exclusive().await;
                self.pipeline().await.dispatcher.stop(SHUTDOWN_GRACE).await;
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
            replacement.dispatcher.activate(&deadlines);
            pipelines.active = replacement.clone();
            pipelines.rejected_reload = None;
        }
        log_config_warnings(&replacement.config);
        self.resources
            .metrics
            .config_loaded(&replacement.config, self.resources.clock.now());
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
        let current = self.pipelines.read().await.active();
        let now = self.resources.clock.now();
        if !replacement.dispatcher.stage_from(
            &current.dispatcher,
            self.resources.alerts.firing(now),
            now,
            replacement.config.global.max_groups,
        ) {
            return Err(ConfigError::from(Problem {
                path: "global.max_groups".into(),
                message: "limit is too small for existing alerts".into(),
            })
            .into());
        }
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
