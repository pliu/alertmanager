use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::Duration;

use axum::Router as HttpRouter;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use chrono::{DateTime, Utc};
use tokio::sync::{Mutex, RwLock, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval_at};
use url::Url;

use crate::alerts::{Alert, AlertStore};
use crate::config::{self, Config, ConfigError, Problem};
use crate::dispatch::{Deadlines, Dispatcher, Router, keep_latest};
use crate::inhibition::Inhibitor;
use crate::metrics;
use crate::notify::{Notifier, NotifyError};
use crate::silences::Silences;
use crate::store::StateStore;
use crate::time::Clock;

pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
const CLEANUP_INTERVAL: Duration = Duration::from_secs(60);
const PURGE_INTERVAL: Duration = Duration::from_secs(15 * 60);

pub struct App {
    pub(crate) metrics: Arc<metrics::Metrics>,
    pub alerts: Arc<AlertStore>,
    pub store: Arc<dyn StateStore>,
    pub silences: Arc<Silences>,
    pub clock: Arc<dyn Clock>,
    pub started_at: DateTime<Utc>,
    runtime: Arc<PipelineRuntime>,
    ingestion: Mutex<()>,
    maintenance: Mutex<Option<JoinHandle<()>>>,
}

pub struct Pipeline {
    pub notifier: Arc<Notifier>,
    pub config: Arc<Config>,
    pub router: Arc<Router>,
    pub inhibitor: Arc<Inhibitor>,
    pub dispatcher: Arc<Dispatcher>,
}

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error("server is shutting down")]
    ShuttingDown,
    #[error("global.max_groups exceeded")]
    GroupLimit,
}
use IngestError::ShuttingDown;

struct PipelineResources {
    metrics: Arc<metrics::Metrics>,
    silences: Arc<Silences>,
    store: Arc<dyn StateStore>,
    clock: Arc<dyn Clock>,
    external_url: Url,
    retention: Duration,
}

struct PipelineRuntime {
    config_file: PathBuf,
    resources: Arc<PipelineResources>,
    pipeline: RwLock<Arc<Pipeline>>,
    lifecycle: Mutex<()>,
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
    ) -> Result<Self, ConfigError> {
        let started_at = clock.now();
        let alerts = Arc::new(AlertStore::new());
        let metrics = Arc::new(metrics::Metrics::new());
        let mut silences = Silences::new(store.clone(), clock.clone(), retention);
        silences.reporter = metrics.reporter.clone();
        let silences = Arc::new(silences);
        let resources = Arc::new(PipelineResources {
            metrics: metrics.clone(),
            silences: silences.clone(),
            store: store.clone(),
            clock: clock.clone(),
            external_url,
            retention,
        });
        let pipeline = resources.build(config)?;
        metrics.config_loaded(&pipeline.config, started_at);
        let runtime = Arc::new(PipelineRuntime {
            config_file,
            resources,
            pipeline: RwLock::new(pipeline),
            lifecycle: Mutex::new(()),
            stopping: watch::Sender::new(false),
        });
        let maintenance = tokio::spawn(maintain(
            alerts.clone(),
            Arc::downgrade(&runtime),
            runtime.stopping.subscribe(),
            Instant::now(),
        ));
        Ok(Self {
            alerts,
            metrics,
            store,
            silences,
            clock,
            started_at,
            runtime,
            ingestion: Mutex::new(()),
            maintenance: Mutex::new(Some(maintenance)),
        })
    }

    pub async fn pipeline(&self) -> Arc<Pipeline> {
        self.runtime.pipeline.read().await.clone()
    }

    pub(crate) async fn read_pipeline<T>(&self, read: impl FnOnce(&Arc<Pipeline>) -> T) -> T {
        let pipeline = self.runtime.pipeline.read().await;
        read(&pipeline)
    }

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
        // Serialize publication through all three indexes. A group can forget a
        // resolved revision as soon as it flushes, so per-group checks alone
        // cannot reject a delayed writer holding an older firing alert.
        let _ingestion = self.ingestion.lock().await;
        let pipeline = self.runtime.pipeline.read().await;
        if !self.is_ready() {
            return Err(ShuttingDown);
        }

        let now = self.clock.now();
        let alerts = prepare(&pipeline.config, now);
        if !pipeline.dispatcher.fits(
            alerts.iter().map(|a| a.labels.as_ref()),
            pipeline.config.max_groups,
        ) {
            return Err(IngestError::GroupLimit);
        }
        let mut stored = BTreeMap::new();
        for alert in alerts {
            keep_latest(&mut stored, self.alerts.put(alert, now));
        }
        pipeline.seed(stored.into_values().collect(), &Deadlines::new());
        Ok(())
    }

    pub async fn reload(&self) -> Result<(), ConfigError> {
        let runtime = self.runtime.clone();
        let alerts = self.alerts.clone();
        // A disconnected caller can drop its join handle without stopping the swap.
        tokio::spawn(async move { runtime.reload(&alerts).await })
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
            let pipeline = self.runtime.pipeline.write().await.clone();
            pipeline.dispatcher.stop(SHUTDOWN_GRACE).await;
            if let Err(error) = task.await {
                tracing::error!(%error, "maintenance task failed");
            }
            maintenance.take();
        }
    }
}

impl Pipeline {
    fn seed(&self, alerts: Vec<Arc<Alert>>, deadlines: &Deadlines) {
        for alert in &alerts {
            self.inhibitor.observe(alert);
        }
        for alert in alerts {
            self.dispatcher.insert_with_deadlines(alert, deadlines);
        }
    }
}

impl PipelineResources {
    fn build(&self, config: Config) -> Result<Arc<Pipeline>, ConfigError> {
        let config = Arc::new(config);
        let mut router = Router::new(&config.route);
        router.reporter = self.metrics.reporter.clone();
        let router = Arc::new(router);
        let inhibitor = Arc::new(Inhibitor::with_reporter(
            config.inhibit_rules.clone(),
            self.metrics.reporter.clone(),
        ));
        let mut notifier = Notifier::new(
            config.clone(),
            self.silences.clone(),
            inhibitor.clone(),
            self.store.clone(),
            self.clock.clone(),
            self.external_url.clone(),
            self.retention,
        )
        .map_err(webhook_problem)?;
        notifier.metrics = Some(self.metrics.clone());
        let notifier = Arc::new(notifier);
        let dispatcher = Arc::new(Dispatcher::new(
            router.clone(),
            notifier.clone(),
            self.clock.clone(),
        ));
        Ok(Arc::new(Pipeline {
            config,
            router,
            inhibitor,
            dispatcher,
            notifier,
        }))
    }
}

impl PipelineRuntime {
    async fn reload(&self, alerts: &AlertStore) -> Result<(), ConfigError> {
        let _lifecycle = self.lifecycle.lock().await;
        if *self.stopping.borrow() {
            self.resources.metrics.config_load_failed();
            return Err(Problem {
                path: String::new(),
                message: ShuttingDown.to_string(),
            }
            .into());
        }

        let path = self.config_file.clone();
        let resources = self.resources.clone();
        let replacement =
            tokio::task::spawn_blocking(move || resources.build(config::load(&path)?))
                .await
                .expect("configuration loader panicked");
        let replacement = match replacement {
            Ok(pipeline) => pipeline,
            Err(error) => {
                self.resources.metrics.config_load_failed();
                log_config_error("configuration reload failed", &error);
                return Err(error);
            }
        };

        let mut pipeline = self.pipeline.write().await;
        let limit = replacement.config.max_groups;
        if limit > 0 {
            let held = pipeline.dispatcher.groups();
            let firing = alerts.firing(self.resources.clock.now());
            let labels = firing
                .iter()
                .chain(held.iter().flat_map(|g| &g.alerts))
                .map(|alert| alert.labels.as_ref());
            if !replacement.dispatcher.fits(labels, limit) {
                self.resources.metrics.config_load_failed();
                let error = ConfigError::from(Problem {
                    path: "global.max_groups".into(),
                    message: "limit is too small for existing alerts".into(),
                });
                log_config_error("configuration reload failed", &error);
                return Err(error);
            }
        }
        let (pending, deadlines) = pipeline.dispatcher.drain(SHUTDOWN_GRACE).await;
        let mut latest = BTreeMap::new();
        for alert in alerts
            .firing(self.resources.clock.now())
            .into_iter()
            .chain(pending)
        {
            keep_latest(&mut latest, alert);
        }
        replacement.seed(latest.into_values().collect(), &deadlines);
        log_config_warnings(&replacement.config);
        *pipeline = replacement;
        self.resources
            .metrics
            .config_loaded(&pipeline.config, self.resources.clock.now());
        tracing::info!("configuration reloaded");
        Ok(())
    }
}

pub fn webhook_problem(error: NotifyError) -> ConfigError {
    Problem {
        path: format!(
            "receivers[{:?}].webhook_configs[{}]",
            error.receiver, error.index
        ),
        message: error.reason,
    }
    .into()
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

async fn maintain(
    alerts: Arc<AlertStore>,
    runtime: Weak<PipelineRuntime>,
    mut stopping: watch::Receiver<bool>,
    started: Instant,
) {
    let mut cleanup = interval_at(started + CLEANUP_INTERVAL, CLEANUP_INTERVAL);
    let mut purge = interval_at(started + PURGE_INTERVAL, PURGE_INTERVAL);
    cleanup.set_missed_tick_behavior(MissedTickBehavior::Skip);
    purge.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        let purge_due = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut stopping) => break,
            _ = purge.tick() => true,
            _ = cleanup.tick() => false,
        };
        let Some(runtime) = runtime.upgrade() else {
            break;
        };
        let resources = &runtime.resources;
        if purge_due {
            if let Err(error) = resources.store.purge(resources.clock.now()).await {
                tracing::error!(%error, "failed to purge state store");
            }
        } else {
            // Keep garbage collection from removing an alert between put and observe.
            let pipeline = runtime.pipeline.write().await;
            if *stopping.borrow() {
                break;
            }
            let removed = alerts.collect_garbage(resources.clock.now());
            pipeline.inhibitor.remove(&removed);
            resources.silences.retain_cache(&alerts.fingerprints());
        }
    }
}

async fn wait_for_shutdown(stopping: &mut watch::Receiver<bool>) {
    let _ = stopping.wait_for(|stopping| *stopping).await;
}

pub fn routes(app: Arc<App>) -> HttpRouter {
    HttpRouter::new()
        .route("/-/healthy", get(|| async { StatusCode::OK }))
        .route("/-/ready", get(ready))
        .route("/-/reload", post(reload))
        .route("/metrics", get(metrics::scrape))
        .with_state(app.clone())
        .merge(crate::api::router(app))
        .merge(crate::ui::router())
}

async fn ready(State(app): State<Arc<App>>) -> StatusCode {
    if app.is_ready() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn reload(State(app): State<Arc<App>>) -> impl IntoResponse {
    match app.reload().await {
        Ok(()) => (StatusCode::OK, String::new()),
        Err(error) => {
            let body = error
                .problems
                .iter()
                .map(|problem| single_line(&problem.to_string()))
                .collect::<Vec<_>>()
                .join("\n");
            (StatusCode::BAD_REQUEST, body)
        }
    }
}

fn single_line(text: &str) -> String {
    text.replace('\r', "\\r").replace('\n', "\\n")
}
