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

use crate::alerts::{Alert, AlertStore, Fingerprint};
use crate::config::{self, Config, ConfigError, Problem};
use crate::dispatch::{Batch, Deadlines, Dispatcher, GroupView, Router, keep_latest};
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
    pub(crate) filters: Arc<crate::selector::SelectorCache>,
    pub started_at: DateTime<Utc>,
    runtime: Arc<PipelineRuntime>,
    maintenance: Mutex<Option<JoinHandle<()>>>,
}

pub struct Pipeline {
    notifier: Arc<Notifier>,
    pub config: Arc<Config>,
    pub(crate) suppression: Suppression,
    dispatcher: Dispatcher,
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
    alerts: AlertStore,
    pending: crate::notify::PendingWrites,
    metrics: Arc<metrics::Metrics>,
    silences: Arc<Silences>,
    store: Arc<dyn StateStore>,
    clock: Arc<dyn Clock>,
    external_url: Url,
    retention: Duration,
}

// Acquire lifecycle (reload/shutdown), then mutation (live indexes), then
// pipeline (snapshot/swap). Never hold the publication lock over I/O or drain.
// A stopping read guard serializes the final synchronous swap with shutdown.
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
        let metrics = Arc::new(metrics::Metrics::new());
        let silences = Arc::new(Silences::with_reporter(
            store.clone(),
            clock.clone(),
            retention,
            metrics.reporter.clone(),
        ));
        let resources = Arc::new(PipelineResources {
            pending: Default::default(),
            alerts: AlertStore::new(),
            metrics,
            silences,
            store,
            clock,
            external_url,
            retention,
        });
        let pipeline = resources.build(config)?;
        resources
            .metrics
            .config_loaded(&pipeline.config, started_at);
        let runtime = Arc::new(PipelineRuntime {
            config_file,
            resources,
            pipeline: RwLock::new(pipeline),
            lifecycle: Mutex::new(()),
            mutation: Mutex::new(()),
            stopping: watch::Sender::new(false),
        });
        let maintenance = tokio::spawn(maintain(
            Arc::downgrade(&runtime),
            runtime.stopping.subscribe(),
            Instant::now(),
        ));
        Ok(Self {
            filters: Default::default(),
            started_at,
            runtime,
            maintenance: Mutex::new(Some(maintenance)),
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

        let now = self.now();
        let dispatcher = &pipeline.dispatcher;
        let mut batch = dispatcher.route(prepare(&pipeline.config, now));
        let limit = pipeline.config.global.max_groups;
        if !dispatcher.admit(&batch, limit, None) {
            // Preserve unknown resolutions after restart and any transition in
            // this batch. A settled replay needs no new group.
            let (held, _) = dispatcher.snapshot();
            let held: std::collections::HashSet<_> =
                held.iter().map(|a| a.labels.fingerprint()).collect();
            batch.discard_replays(now, |fp| {
                !held.contains(&fp) && self.alerts().get(fp).is_some_and(|old| !old.is_firing(now))
            });
            if !dispatcher.admit(&batch, limit, None) {
                return Err(IngestError::GroupLimit);
            }
        }
        // API snapshots see either side of publication, never a partially seeded batch.
        let _publication = self.runtime.pipeline.write().await;
        if !self.is_ready() {
            return Err(ShuttingDown);
        }
        let batch = batch.store(|alert| self.alerts().put(alert, now));
        pipeline.seed(batch, None, now);
        Ok(())
    }

    pub async fn reload(&self) -> Result<(), ConfigError> {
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
        self.dispatcher.receivers(alerts)
    }

    fn seed(&self, batch: Batch<Arc<Alert>>, deadlines: Option<&Deadlines>, now: DateTime<Utc>) {
        for alert in batch.alerts() {
            if alert.is_firing(now) {
                self.suppression.inhibitor.observe(alert);
            } else if deadlines.is_none() {
                self.suppression
                    .inhibitor
                    .remove(std::slice::from_ref(alert));
            }
        }
        self.dispatcher.publish(batch, deadlines);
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
        let mut notifier = Notifier::build(
            config.clone(),
            suppression.clone(),
            self.store.clone(),
            self.clock.clone(),
            self.external_url.clone(),
            self.retention,
            Some(self.metrics.deliveries.clone()),
        )?;
        notifier.pending = self.pending.clone();
        let notifier = Arc::new(notifier);
        let dispatcher = Dispatcher::new(router, notifier.clone(), self.clock.clone());
        Ok(Arc::new(Pipeline {
            config,
            suppression,
            dispatcher,
            notifier,
        }))
    }
}

impl PipelineRuntime {
    fn ensure_running(&self) -> Result<(), ConfigError> {
        if *self.stopping.borrow() {
            self.resources.metrics.config_load_failed();
            return Err(Problem {
                path: String::new(),
                message: ShuttingDown.to_string(),
            }
            .into());
        }
        Ok(())
    }

    async fn reload(&self) -> Result<(), ConfigError> {
        let _lifecycle = self.lifecycle.lock().await;
        self.ensure_running()?;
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
        self.ensure_running()?;
        let current = self.pipeline.read().await.clone();
        let alerts = &self.resources.alerts;
        let (held, before) = current.dispatcher.snapshot();
        let mut latest = BTreeMap::new();
        for alert in alerts
            .firing(self.resources.clock.now())
            .into_iter()
            .chain(held)
        {
            keep_latest(&mut latest, alert);
        }
        let batch = replacement.dispatcher.route(latest.into_values());
        if !replacement.dispatcher.admit(
            &batch,
            replacement.config.global.max_groups,
            Some(&before),
        ) {
            self.resources.metrics.config_load_failed();
            let error = ConfigError::from(Problem {
                path: "global.max_groups".into(),
                message: "limit is too small for existing alerts".into(),
            });
            log_config_error("configuration reload failed", &error);
            return Err(error);
        };
        drop(before);
        self.ensure_running()?;
        // No publication lock is held while old HTTP attempts finish.
        let (_, mut deadlines) = current.dispatcher.drain(SHUTDOWN_GRACE).await;
        self.ensure_running()?;
        for schedule in deadlines.values_mut() {
            schedule.expedite_new_targets(|receiver| {
                replacement
                    .notifier
                    .has_new_targets(&current.notifier, receiver)
            });
        }
        let now = self.resources.clock.now();
        // No writers can add revisions during drain. Per-group membership in
        // the final snapshot filters out resolutions finished during grace.
        {
            let mut live = self.pipeline.write().await;
            let stopping = self.stopping.borrow();
            if *stopping {
                return Err(Problem {
                    path: String::new(),
                    message: ShuttingDown.to_string(),
                }
                .into());
            }
            replacement.seed(batch, Some(&deadlines), now);
            *live = replacement.clone();
        }
        log_config_warnings(&replacement.config);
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
        if *stopping.borrow() {
            break;
        }
        let resources = &runtime.resources;
        if purge_due {
            resources.pending.purge(resources.clock.now());
            if let Err(error) = resources.store.purge(resources.clock.now()).await {
                tracing::error!(%error, "failed to purge state store");
            }
        } else {
            // Keep garbage collection from removing an alert between put and observe.
            let _mutation = runtime.mutation.lock().await;
            let pipeline = runtime.pipeline.write().await;
            if *stopping.borrow() {
                break;
            }
            let removed = resources.alerts.collect_garbage(resources.clock.now());
            pipeline.suppression.inhibitor.remove(&removed);
            let existing = resources.alerts.fingerprints();
            pipeline.dispatcher.retain_routes(&existing);
            drop(pipeline);
            resources.silences.retain_cache(&existing);
        }
    }
}

async fn wait_for_shutdown(stopping: &mut watch::Receiver<bool>) {
    let _ = stopping.wait_for(|stopping| *stopping).await;
}

#[cfg(test)]
mod tests;
