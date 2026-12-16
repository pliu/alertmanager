//! Owns the live pipeline and serializes changes to its indexes and timers.
use std::collections::{BTreeMap, HashMap, HashSet};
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
use crate::dispatch::{Batch, Dispatcher, GroupView, Router, keep_latest};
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
    #[error("global.max_reload_buffer_alerts exceeded")]
    ReloadBufferLimit,
    #[error("route evaluation failed")]
    Routing,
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

// During reload, submissions and their API snapshots use the validated
// replacement. Only the active dispatcher may have deliveries in flight.
struct Pipelines {
    active: Arc<Pipeline>,
    staged: Option<StagedPipeline>,
    rejected_reload: Option<Arc<[String]>>,
}

struct StagedPipeline {
    pipeline: Arc<Pipeline>,
    buffered: HashSet<Fingerprint>,
}

impl StagedPipeline {
    // Count each submitted fingerprint once per drain, even across routes.
    // Inherited alerts alone do not use the incoming buffer budget.
    fn reserve(&mut self, batch: &Batch<Alert>) -> Result<(), IngestError> {
        let limit = self.pipeline.config.global.max_reload_buffer_alerts;
        if limit == 0 {
            return Ok(());
        }
        let available = limit - self.buffered.len();
        let mut added = HashSet::new();
        for fp in batch.fingerprints() {
            if self.buffered.contains(&fp) {
                continue;
            }
            added.insert(fp);
            if added.len() > available {
                return Err(IngestError::ReloadBufferLimit);
            }
        }
        self.buffered.extend(added);
        Ok(())
    }
}

impl Pipelines {
    fn incoming(&self) -> &Arc<Pipeline> {
        self.staged.as_ref().map_or(&self.active, |s| &s.pipeline)
    }
}

// Writers enter via lifecycle (reload/shutdown) or registration (ingestion),
// then generation, admission (ingestion only), and pipelines (snapshot/swap).
// Only lifecycle spans the old dispatcher's reload drain.
// A stopping read guard serializes the final synchronous swap with shutdown.
struct PipelineRuntime {
    config_file: PathBuf,
    resources: Arc<PipelineResources>,
    pipelines: RwLock<Pipelines>,
    lifecycle: Mutex<()>,
    registration: Mutex<()>,
    generation: RwLock<()>,
    admission: Mutex<()>,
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
        let pipeline = resources.build(config);
        resources
            .metrics
            .config_loaded(&pipeline.config, started_at);
        let runtime = Arc::new(PipelineRuntime {
            config_file,
            resources,
            pipelines: RwLock::new(Pipelines {
                active: pipeline,
                staged: None,
                rejected_reload: None,
            }),
            lifecycle: Mutex::new(()),
            registration: Mutex::new(()),
            // Bound the number of batches retaining plans while awaiting publication.
            generation: RwLock::with_max_readers((), 8),
            admission: Mutex::new(()),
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

    /// The active delivery pipeline until its in-flight work has drained.
    pub async fn pipeline(&self) -> Arc<Pipeline> {
        self.runtime.pipelines.read().await.active.clone()
    }

    pub(crate) async fn read_pipeline<T>(&self, read: impl FnOnce(&Arc<Pipeline>) -> T) -> T {
        let pipelines = self.runtime.pipelines.read().await;
        read(pipelines.incoming())
    }

    pub(crate) async fn config_status(&self) -> (Arc<Config>, Option<Arc<[String]>>) {
        let pipelines = self.runtime.pipelines.read().await;
        (
            pipelines.incoming().config.clone(),
            pipelines.rejected_reload.clone(),
        )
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
        // Let one request at a time queue for a planning slot. Otherwise
        // readers woken together after a reload could register out of order.
        let registration = self.runtime.registration.lock().await;
        // Pin the configuration, including resolve_timeout, through publication.
        let _generation = self.runtime.generation.read().await;
        if !self.is_ready() {
            return Err(ShuttingDown);
        }

        // Poll the FIFO lock before releasing registration, even at the end
        // of a Tokio task budget. Planning can then run while admission waits.
        // Cancellation drops the lock future or guard and frees the next writer.
        let (_admission, (pipeline, batch)) = tokio::join!(
            biased;
            tokio::task::unconstrained(self.runtime.admission.lock()),
            async {
                drop(registration);
                let pipeline = self.read_pipeline(Arc::clone).await;
                let alerts = prepare(&pipeline.config, self.now());
                let batch = pipeline.dispatcher.plan(alerts).await;
                (pipeline, batch)
            },
        );
        let mut batch = batch.map_err(|error| {
            tracing::error!(%error, "route evaluation failed");
            IngestError::Routing
        })?;
        if !self.is_ready() {
            return Err(ShuttingDown);
        }
        let now = self.now();
        let dispatcher = &pipeline.dispatcher;
        let limit = pipeline.config.global.max_groups;
        if !dispatcher.fits_group_limit(&batch, limit) {
            dispatcher.filter_replays(&mut batch, now, |fp| {
                self.alerts().known_resolution(fp, now)
            });
            if !dispatcher.fits_group_limit(&batch, limit) {
                return Err(IngestError::GroupLimit);
            }
        }
        // API snapshots see either side of publication, never a partially seeded batch.
        let mut publication = self.runtime.pipelines.write().await;
        if !self.is_ready() {
            return Err(ShuttingDown);
        }
        if let Some(staged) = &mut publication.staged {
            staged.reserve(&batch)?;
        }
        let batch = batch.store(|alert| self.alerts().put(alert, now));
        pipeline.seed(batch, false, now);
        Ok(())
    }

    pub async fn reload(&self) -> Result<config::ReloadReport, ConfigError> {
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
                let _generation = self.runtime.generation.write().await;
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
    pub(crate) fn groups_matching(
        &self,
        matches: impl Fn(&crate::dispatch::Route) -> bool,
    ) -> Vec<GroupView> {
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

    fn seed(&self, batch: Batch<Arc<Alert>>, staging: bool, now: DateTime<Utc>) {
        self.dispatcher.cache_routes(&batch, now);
        for alert in batch.alerts() {
            if alert.is_firing(now) {
                self.suppression.inhibitor.observe(alert);
            } else if !staging {
                self.suppression
                    .inhibitor
                    .remove(std::slice::from_ref(alert));
            }
        }
        if staging {
            self.dispatcher.stage(batch)
        } else {
            self.dispatcher.publish(batch)
        }
    }
}

impl PipelineResources {
    fn build(&self, config: Config) -> Arc<Pipeline> {
        let config = Arc::new(config);
        let router = Arc::new(Router::configured(&config, self.metrics.reporter.clone()));
        let inhibitor = Arc::new(Inhibitor::with_reporter(
            config.inhibit_rules.clone(),
            self.metrics.reporter.clone(),
        ));
        let suppression = Suppression {
            silences: self.silences.clone(),
            inhibitor,
        };
        let notifier = Notifier::build(
            config.clone(),
            suppression.clone(),
            self.store.clone(),
            self.clock.clone(),
            self.external_url.clone(),
            self.retention,
            crate::notify::Runtime {
                metrics: Some(self.metrics.deliveries.clone()),
                pending: self.pending.clone(),
            },
        );
        let notifier = Arc::new(notifier);
        let dispatcher = Dispatcher::new(router, notifier.clone(), self.clock.clone());
        Arc::new(Pipeline {
            config,
            suppression,
            dispatcher,
            notifier,
        })
    }
}

impl PipelineRuntime {
    fn ensure_running(&self) -> Result<watch::Ref<'_, bool>, ConfigError> {
        let stopping = self.stopping.borrow();
        if *stopping {
            return Err(Problem {
                path: String::new(),
                message: ShuttingDown.to_string(),
            }
            .into());
        }
        Ok(stopping)
    }

    async fn reload(&self) -> Result<config::ReloadReport, ConfigError> {
        let _lifecycle = self.lifecycle.lock().await;
        let result = self.try_reload().await;
        if let Err(error) = &result {
            self.resources.metrics.config_load_failed();
            log_config_error("configuration reload failed", error);
            self.pipelines.write().await.rejected_reload =
                Some(error.problems.iter().map(ToString::to_string).collect());
        }
        result
    }

    async fn try_reload(&self) -> Result<config::ReloadReport, ConfigError> {
        self.ensure_running()?;
        let path = self.config_file.clone();
        let resources = self.resources.clone();
        let previous = self.pipelines.read().await.active.config.clone();
        let replacement = tokio::task::spawn_blocking(move || {
            config::reload(&path, &previous).map(|config| resources.build(config))
        })
        .await
        .expect("configuration loader panicked")?;

        let current = {
            let _generation = self.generation.write().await;
            self.ensure_running()?;
            let current = self.pipelines.read().await.active.clone();
            self.stage(&current, &replacement)?;
            let mut pipelines = self.pipelines.write().await;
            let _running = self.ensure_running()?;
            current.dispatcher.begin_drain(SHUTDOWN_GRACE);
            pipelines.rejected_reload = None;
            pipelines.staged = Some(StagedPipeline {
                pipeline: replacement.clone(),
                buffered: HashSet::new(),
            });
            current
        };

        // No ingestion or publication lock is held over old HTTP attempts.
        let (_, mut deadlines) = current.dispatcher.finish_drain().await;
        for schedule in deadlines.values_mut() {
            schedule.expedite_new_targets(|receiver| {
                replacement
                    .notifier
                    .has_new_targets(&current.notifier, receiver)
            });
        }
        {
            let _generation = self.generation.write().await;
            let mut pipelines = self.pipelines.write().await;
            pipelines.staged = None;
            let _running = self.ensure_running()?;
            replacement.dispatcher.activate(&deadlines);
            pipelines.active = replacement.clone();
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

    fn stage(&self, current: &Pipeline, replacement: &Pipeline) -> Result<(), ConfigError> {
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
        let now = self.resources.clock.now();
        let batch = replacement.dispatcher.inherited(latest, &before, now);
        if !replacement
            .dispatcher
            .fits_group_limit(&batch, replacement.config.global.max_groups)
        {
            return Err(ConfigError::from(Problem {
                path: "global.max_groups".into(),
                message: "limit is too small for existing alerts".into(),
            }));
        };
        replacement.seed(batch, true, now);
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
            let _generation = runtime.generation.write().await;
            let pipelines = runtime.pipelines.write().await;
            let pipeline = pipelines.incoming();
            if *stopping.borrow() {
                break;
            }
            let removed = resources.alerts.collect_garbage(resources.clock.now());
            pipeline.suppression.inhibitor.remove(&removed);
            let existing = resources.alerts.fingerprints();
            pipeline.dispatcher.retain_routes(&existing);
            drop(pipelines);
            resources.silences.retain_cache(&existing);
        }
    }
}

async fn wait_for_shutdown(stopping: &mut watch::Receiver<bool>) {
    let _ = stopping.wait_for(|stopping| *stopping).await;
}

#[cfg(test)]
mod tests;
