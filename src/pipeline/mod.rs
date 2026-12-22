//! Owns the live pipeline and serializes changes to its indexes and timers.
mod ingestion;
mod lifecycle;
mod maintenance;
mod snapshot;
use lifecycle::PipelineRuntime;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use url::Url;

use crate::alerts::{AlertStore, LabelSet};
use crate::config::{Config, ConfigError};
use crate::dispatch::{Dispatcher, GroupView, Prediction, Router};
use crate::inhibition::Inhibitor;
use crate::metrics;
use crate::notify::Notifier;
use crate::silences::{SilenceError, SilenceInput, Silences};
use crate::store::StateStore;
use crate::time::Clock;

pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

pub struct App {
    pub started_at: DateTime<Utc>,
    runtime: Arc<PipelineRuntime>,
    maintenance: Mutex<Option<JoinHandle<()>>>,
    publisher: Mutex<Option<(tokio::sync::oneshot::Sender<()>, JoinHandle<()>)>>,
}

pub struct Pipeline {
    pub config: Arc<Config>,
    dispatcher: Dispatcher,
    notifier: Arc<Notifier>,
}

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error("server is shutting down")]
    ShuttingDown,
    #[error("route evaluation failed")]
    Routing,
}

#[derive(Debug, thiserror::Error)]
pub enum ReloadError {
    #[error("reload route evaluation failed")]
    Routing,
    #[error("server is shutting down")]
    ShuttingDown,
    #[error(transparent)]
    Invalid(#[from] ConfigError),
}

struct PipelineResources {
    alerts: AlertStore,
    metrics: metrics::Metrics,
    silences: Arc<Silences>,
    store: Arc<dyn StateStore>,
    clock: Arc<dyn Clock>,
    external_url: Url,
    retention: Duration,
    record_budget: Option<usize>,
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
    ) -> Self {
        let started_at = clock.now();
        let metrics = metrics::Metrics::new();
        metrics.config_loaded(&config, started_at);
        let silences = Arc::new(Silences::with_reporter(
            store.clone(),
            clock.clone(),
            retention,
            metrics.reporter.clone(),
        ));
        let (stop_publisher, stop) = tokio::sync::oneshot::channel();
        let record_budget = queue.record_budget();
        let publisher = tokio::spawn(crate::publisher::run(
            store.outbox(),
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
            record_budget,
        });
        let pipeline = resources.build(config);
        pipeline.dispatcher.activate(&Default::default());
        let runtime = Arc::new(PipelineRuntime::new(config_file, resources, pipeline));
        let maintenance = tokio::spawn(maintenance::maintain(
            Arc::downgrade(&runtime),
            runtime.shutdown_signal(),
            Instant::now(),
        ));
        Self {
            started_at,
            runtime,
            maintenance: Mutex::new(Some(maintenance)),
            publisher: Mutex::new(Some((stop_publisher, publisher))),
        }
    }

    pub fn alerts(&self) -> &AlertStore {
        &self.runtime.resources.alerts
    }

    pub async fn set_silence(
        &self,
        input: SilenceInput,
        expected: Option<DateTime<Utc>>,
    ) -> Result<uuid::Uuid, SilenceError> {
        let config = self.incoming_config().await;
        self.write_silence(&config, input, expected, |_| true).await
    }

    pub(crate) async fn write_silence<T: Into<crate::silences::SilenceEnd> + Send + 'static>(
        &self,
        config: &Config,
        input: SilenceInput<T>,
        expected: Option<DateTime<Utc>>,
        owns: impl FnOnce(&crate::team::Scope) -> bool,
    ) -> Result<uuid::Uuid, SilenceError> {
        // Removed teams keep their silences until expiry. Only creation needs a live owner.
        if input.id.is_none()
            && let crate::team::Scope::Team(id) = &input.team
            && !config.teams.contains_key(id)
        {
            return Err(SilenceError::Invalid(format!("team: unknown team {id}")));
        }
        if !owns(&input.team) {
            return Err(SilenceError::Forbidden);
        }
        self.silences().set_if_current(input, expected).await
    }

    pub(crate) fn silences(&self) -> &Silences {
        &self.runtime.resources.silences
    }
    pub fn outbox_stats(&self) -> crate::store::OutboxStats {
        self.runtime.resources.store.outbox().stats()
    }
    pub fn now(&self) -> DateTime<Utc> {
        self.runtime.resources.clock.now()
    }
    pub(crate) fn metrics(&self) -> &metrics::Metrics {
        &self.runtime.resources.metrics
    }
}

impl Pipeline {
    pub fn groups(&self) -> Vec<GroupView> {
        self.dispatcher.groups()
    }
    /// Evaluate the pinned routing tree without consulting or populating the
    /// live route cache or publishing the alert.
    pub(crate) fn preview_routes(&self, labels: &LabelSet) -> Prediction {
        self.dispatcher.preview(labels)
    }

    pub fn group_count(&self) -> usize {
        self.dispatcher.group_count()
    }
    pub fn is_draining(&self) -> bool {
        self.dispatcher.is_draining()
    }
}

impl PipelineResources {
    fn notifier(&self, config: &Config) -> Notifier {
        Notifier::build(
            self.silences.clone(),
            self.store.clone(),
            self.clock.clone(),
            self.external_url.clone(),
            self.retention,
            self.metrics.flushes.clone(),
            crate::notify::Budget {
                value: config.global.max_notification_bytes,
                record: self.record_budget,
            },
        )
    }

    fn build(&self, config: Config) -> Arc<Pipeline> {
        let config = Arc::new(config);
        let router = Arc::new(Router::configured(&config, self.metrics.reporter.clone()));
        let inhibitor =
            Inhibitor::with_reporter(config.inhibit_rules.clone(), self.metrics.reporter.clone());
        let notifier = Arc::new(self.notifier(&config));
        let dispatcher =
            Dispatcher::staged(router, notifier.clone(), self.clock.clone(), inhibitor);
        Arc::new(Pipeline {
            config,
            dispatcher,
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
