//! Owns the live pipeline and serializes changes to its indexes and timers.
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::{Mutex, RwLock, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval_at};
use url::Url;

use crate::alerts::{Alert, AlertStore, Fingerprint, LabelSet};
use crate::config::{self, Config, ConfigError, Problem};
use crate::dispatch::{Deadlines, Dispatcher, GroupView, Plan, Router, keep_latest};
use crate::inhibition::Inhibitor;
use crate::metrics;
use crate::notify::Notifier;
use crate::silences::Silences;
use crate::store::StateStore;
use crate::suppression::Suppression;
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
    maintenance: Mutex<Option<JoinHandle<()>>>,
}

pub struct Pipeline {
    pub notifier: Arc<Notifier>,
    pub config: Arc<Config>,
    pub(crate) suppression: Suppression,
    dispatcher: Dispatcher,
    routes: std::sync::RwLock<Plan>,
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
    mutation: Mutex<()>,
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
        let silences = Arc::new(Silences::with_reporter(
            store.clone(),
            clock.clone(),
            retention,
            metrics.reporter.clone(),
        ));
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
            mutation: Mutex::new(()),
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
        let _mutation = self.runtime.mutation.lock().await;
        let pipeline = self.pipeline().await;
        if !self.is_ready() {
            return Err(ShuttingDown);
        }

        let now = self.clock.now();
        let alerts = prepare(&pipeline.config, now);
        let plan = pipeline
            .plan(alerts.iter().map(|a| a.labels.as_ref()))
            .ok_or(IngestError::GroupLimit)?;
        pipeline.cache(&plan);
        let mut stored = BTreeMap::new();
        for alert in alerts {
            keep_latest(&mut stored, self.alerts.put(alert, now));
        }
        pipeline.seed(stored.into_values().collect(), &plan, &Deadlines::new());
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
            {
                let _mutation = self.runtime.mutation.lock().await;
                self.pipeline().await.dispatcher.stop(SHUTDOWN_GRACE).await;
            }
            if let Err(error) = task.await {
                tracing::error!(%error, "maintenance task failed");
            }
            maintenance.take();
        }
    }
}

impl Pipeline {
    pub fn groups(&self) -> Vec<GroupView> {
        self.dispatcher.groups()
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
        let routes = self.routes.read().unwrap();
        alerts
            .filter_map(|alert| {
                let fp = alert.labels.fingerprint();
                routes.get(&fp).map(|m| (fp, m.receivers.clone()))
            })
            .collect()
    }

    fn plan<'a>(&self, labels: impl Iterator<Item = &'a LabelSet>) -> Option<Plan> {
        self.dispatcher.plan(
            labels,
            &self.routes.read().unwrap(),
            self.config.global.max_groups,
        )
    }

    fn cache(&self, plan: &Plan) {
        self.routes
            .write()
            .unwrap()
            .extend(plan.iter().map(|(fp, targets)| (*fp, targets.clone())));
    }

    fn seed(&self, alerts: Vec<Arc<Alert>>, plan: &Plan, deadlines: &Deadlines) {
        for alert in &alerts {
            self.suppression.inhibitor.observe(alert);
        }
        self.dispatcher.publish(alerts, plan, deadlines);
    }
}

impl PipelineResources {
    fn build(&self, config: Config) -> Result<Arc<Pipeline>, ConfigError> {
        let config = Arc::new(config);
        let router = Arc::new(Router::with_reporter(
            &config.route,
            self.metrics.reporter.clone(),
        ));
        let inhibitor = Arc::new(Inhibitor::with_reporter(
            config.inhibit_rules.clone(),
            self.metrics.reporter.clone(),
        ));
        let suppression = Suppression {
            silences: self.silences.clone(),
            inhibitor,
        };
        let notifier = Arc::new(Notifier::build(
            config.clone(),
            suppression.clone(),
            self.store.clone(),
            self.clock.clone(),
            self.external_url.clone(),
            self.retention,
            Some(self.metrics.deliveries.clone()),
        )?);
        let dispatcher = Dispatcher::new(router, notifier.clone(), self.clock.clone());
        Ok(Arc::new(Pipeline {
            config,
            suppression,
            dispatcher,
            notifier,
            routes: Default::default(),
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

        let _mutation = self.mutation.lock().await;
        let current = self.pipeline.read().await.clone();
        let held = current.groups();
        let firing = alerts.firing(self.resources.clock.now());
        let labels = firing
            .iter()
            .chain(held.iter().flat_map(|g| &g.alerts))
            .map(|a| a.labels.as_ref());
        let Some(plan) = replacement.plan(labels) else {
            self.resources.metrics.config_load_failed();
            let error = ConfigError::from(Problem {
                path: "global.max_groups".into(),
                message: "limit is too small for existing alerts".into(),
            });
            log_config_error("configuration reload failed", &error);
            return Err(error);
        };
        drop(held);
        // No publication lock is held while old HTTP attempts finish.
        let (pending, deadlines) = current.dispatcher.drain(SHUTDOWN_GRACE).await;
        let now = self.resources.clock.now();
        let mut latest = BTreeMap::new();
        for alert in firing
            .into_iter()
            .filter(|a| a.is_firing(now))
            .chain(pending)
        {
            keep_latest(&mut latest, alert);
        }
        replacement.cache(&plan);
        replacement.seed(latest.into_values().collect(), &plan, &deadlines);
        log_config_warnings(&replacement.config);
        *self.pipeline.write().await = replacement.clone();
        self.resources
            .metrics
            .config_loaded(&replacement.config, self.resources.clock.now());
        tracing::info!("configuration reloaded");
        Ok(())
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
        let _mutation = runtime.mutation.lock().await;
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
            pipeline.suppression.inhibitor.remove(&removed);
            let existing = alerts.fingerprints();
            let mut routes = pipeline.routes.write().unwrap();
            routes.retain(|fp, _| existing.contains(fp));
            drop(routes);
            drop(pipeline);
            resources.silences.retain_cache(&existing);
        }
    }
}

async fn wait_for_shutdown(stopping: &mut watch::Receiver<bool>) {
    let _ = stopping.wait_for(|stopping| *stopping).await;
}
