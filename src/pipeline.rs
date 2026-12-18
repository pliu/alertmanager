//! Owns the live pipeline and serializes changes to its indexes and timers.
mod ingestion;
mod lifecycle;
mod maintenance;
use ingestion::Ingestion;
use lifecycle::Pipelines;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::{Mutex, RwLock, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use url::Url;

use crate::alerts::{Alert, AlertStore, Fingerprint, LabelSet};
use crate::config::{Config, ConfigError};
use crate::dispatch::{Dispatcher, GroupView, Prediction, Route, Router};
use crate::inhibition::Inhibitor;
use crate::metrics;
use crate::notify::Notifier;
use crate::silences::Silences;
use crate::store::StateStore;
use crate::suppression::Evaluation;
use crate::time::Clock;

pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

pub struct App {
    pub(crate) filters: Arc<crate::selector::SelectorCache>,
    pub started_at: DateTime<Utc>,
    runtime: Arc<PipelineRuntime>,
    maintenance: Mutex<Option<JoinHandle<()>>>,
    publisher: Mutex<Option<(tokio::sync::oneshot::Sender<()>, JoinHandle<()>)>>,
}

pub struct Pipeline {
    #[cfg(test)]
    notifier: Arc<Notifier>,
    pub config: Arc<Config>,
    dispatcher: Dispatcher,
}

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error("server is shutting down")]
    ShuttingDown,
    #[error("global.max_groups exceeded")]
    GroupLimit,
    #[error("route evaluation failed")]
    Routing,
    #[error("notification history unavailable")]
    History,
}

#[derive(Debug, thiserror::Error)]
pub enum ReloadError {
    #[error("server is shutting down")]
    ShuttingDown,
    #[error(transparent)]
    Invalid(#[from] ConfigError),
}

struct PipelineResources {
    alerts: AlertStore,
    metrics: Arc<metrics::Metrics>,
    silences: Arc<Silences>,
    store: Arc<dyn StateStore>,
    clock: Arc<dyn Clock>,
    external_url: Url,
    retention: Duration,
}

// Take lifecycle (reload/shutdown), then ingestion, then pipelines.
// Only lifecycle spans the old dispatcher's reload drain.
struct PipelineRuntime {
    config_file: PathBuf,
    resources: Arc<PipelineResources>,
    pipelines: RwLock<Pipelines>,
    lifecycle: Mutex<()>,
    ingestion: Ingestion,
    stopping: watch::Sender<bool>,
}

impl App {
    /// Builds the initial pipeline from the already validated configuration
    /// and starts maintenance on the current Tokio runtime.
    pub fn new(
        config_file: PathBuf,
        config: Config,
        store: Arc<dyn StateStore>,
        clock: Arc<dyn Clock>,
        external_url: Url,
        retention: Duration,
        queue: Arc<dyn crate::queue::NotificationQueue>,
    ) -> Result<Self, ConfigError> {
        let started_at = clock.now();
        let metrics = Arc::new(metrics::Metrics::new());
        let silences = Arc::new(Silences::with_reporter(
            store.clone(),
            clock.clone(),
            retention,
            metrics.reporter.clone(),
        ));
        let (stop_publisher, stop) = tokio::sync::oneshot::channel();
        let publisher = tokio::spawn(crate::queue::publisher::run(
            store.clone(),
            queue,
            metrics.publications.clone(),
            stop,
            SHUTDOWN_GRACE,
        ));
        let resources = Arc::new(PipelineResources {
            alerts: AlertStore::new(),
            metrics,
            silences,
            store,
            clock,
            external_url,
            retention,
        });
        let pipeline = resources.build(config);
        resources
            .metrics
            .config_loaded(&pipeline.config, started_at);
        let runtime = Arc::new(PipelineRuntime {
            config_file,
            resources,
            pipelines: RwLock::new(Pipelines::new(pipeline)),
            lifecycle: Mutex::new(()),
            ingestion: Ingestion::new(),
            stopping: watch::Sender::new(false),
        });
        let maintenance = tokio::spawn(maintenance::maintain(
            Arc::downgrade(&runtime),
            runtime.stopping.subscribe(),
            Instant::now(),
        ));
        Ok(Self {
            filters: Default::default(),
            started_at,
            runtime,
            maintenance: Mutex::new(Some(maintenance)),
            publisher: Mutex::new(Some((stop_publisher, publisher))),
        })
    }

    pub fn alerts(&self) -> &AlertStore {
        &self.runtime.resources.alerts
    }

    pub fn silences(&self) -> &Silences {
        &self.runtime.resources.silences
    }
    pub fn store(&self) -> &dyn StateStore {
        self.runtime.resources.store.as_ref()
    }
    pub fn now(&self) -> DateTime<Utc> {
        self.runtime.resources.clock.now()
    }
    pub(crate) fn metrics(&self) -> &metrics::Metrics {
        &self.runtime.resources.metrics
    }

    /// The active publishing pipeline until its in-flight work has drained.
    pub async fn pipeline(&self) -> Arc<Pipeline> {
        self.runtime.pipelines.read().await.active()
    }

    pub(crate) async fn read_pipeline<T>(&self, read: impl FnOnce(&Arc<Pipeline>) -> T) -> T {
        let pipelines = self.runtime.pipelines.read().await;
        read(pipelines.incoming())
    }

    /// Capture data, evaluation time and inhibition under one publication
    /// boundary. Refresh silences only after releasing the pipeline lock.
    pub(crate) async fn snapshot<T>(
        &self,
        read: impl FnOnce(&Pipeline, DateTime<Utc>) -> T,
    ) -> (T, Evaluation<'_>) {
        let (data, now, sources) = self
            .read_pipeline(|pipeline| {
                let now = self.now();
                (read(pipeline, now), now, pipeline.dispatcher.sources())
            })
            .await;
        (data, Evaluation::new(self.silences(), now, sources).await)
    }
}

impl Pipeline {
    pub fn groups(&self) -> Vec<GroupView> {
        self.dispatcher.groups()
    }
    /// Evaluate the pinned routing tree without consulting or populating the
    /// live route cache, reserving capacity, or publishing the alert.
    pub(crate) fn preview_routes(&self, labels: &LabelSet) -> Prediction {
        self.dispatcher.preview(labels)
    }

    pub(crate) fn groups_matching(&self, matches: impl Fn(&Route) -> bool) -> Vec<GroupView> {
        self.dispatcher.groups_matching(matches)
    }
    pub fn group_count(&self) -> usize {
        self.dispatcher.group_count()
    }
    pub fn is_draining(&self) -> bool {
        self.dispatcher.is_draining()
    }

    // Capture receiver handles alongside the alerts. A later GC may remove
    // these fingerprints while a reader waits for its silence snapshot.
    pub(crate) fn receivers<'a>(
        &self,
        alerts: impl Iterator<Item = &'a Arc<Alert>>,
    ) -> HashMap<Fingerprint, Arc<[String]>> {
        self.dispatcher.receivers(alerts)
    }
}

impl PipelineResources {
    fn build(&self, config: Config) -> Arc<Pipeline> {
        let config = Arc::new(config);
        let router = Arc::new(Router::configured(&config, self.metrics.reporter.clone()));
        let inhibitor =
            Inhibitor::with_reporter(config.inhibit_rules.clone(), self.metrics.reporter.clone());
        let notifier = Notifier::build(
            self.silences.clone(),
            self.store.clone(),
            self.clock.clone(),
            self.external_url.clone(),
            self.retention,
            self.metrics.publications.clone(),
        );
        let notifier = Arc::new(notifier);
        let dispatcher =
            Dispatcher::with_inhibitor(router, notifier.clone(), self.clock.clone(), inhibitor);
        Arc::new(Pipeline {
            config,
            dispatcher,
            #[cfg(test)]
            notifier,
        })
    }
}

pub fn log_config_error(message: &str, error: &ConfigError) {
    for problem in &error.problems {
        tracing::error!(path = %problem.path, problem = %problem.message, "{message}");
    }
}

pub fn log_config_warnings(config: &Config) {
    for warning in &config.warnings {
        tracing::warn!("{warning}");
    }
}

#[cfg(test)]
mod tests;
