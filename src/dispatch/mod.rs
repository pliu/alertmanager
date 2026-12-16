mod admission;
mod router;

pub(crate) use admission::Batch;
use admission::Matches;

use std::collections::{BTreeMap, HashMap, HashSet, btree_map::Entry};
use std::future::pending;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::{Notify, watch};
use tokio::time::{Instant, sleep_until};

use crate::alerts::{Alert, Fingerprint};
use crate::time::Clock;

pub use router::{Route, Router};

pub struct Dispatcher {
    router: Arc<Router>,
    routes: std::sync::RwLock<HashMap<Fingerprint, Arc<Matches>>>,
    state: Arc<DispatchState>,
    mode: watch::Sender<DispatchMode>,
}

pub struct GroupView {
    pub key: String,
    pub labels: BTreeMap<String, String>,
    pub route: Arc<Route>,
    pub alerts: Vec<Arc<Alert>>,
}

#[async_trait]
pub trait Flusher: Send + Sync {
    async fn flush(&self, flush: Flush) -> Result<(), FlushError>;

    async fn flush_tracked(&self, flush: Flush, _queue: &QueueWait) -> Result<(), FlushError> {
        self.flush(flush).await
    }
}

/// Track initial contention separately from the HTTP retry budget. Parallel
/// integrations share one allowance. Retries cannot keep extending the flush.
#[derive(Default)]
pub struct QueueWait(Mutex<Option<(Instant, Option<Duration>)>>);

impl QueueWait {
    pub async fn measure<T>(&self, wait: impl Future<Output = T>) -> T {
        let start = Instant::now();
        let first = {
            let mut state = self.0.lock().unwrap();
            if state.is_none() {
                *state = Some((start, None));
                true
            } else {
                false
            }
        };
        let result = wait.await;
        if first {
            *self.0.lock().unwrap() = Some((start, Some(start.elapsed())));
        }
        result
    }

    fn allowance(&self) -> Duration {
        self.0
            .lock()
            .unwrap()
            .map_or(Duration::ZERO, |(start, finished)| {
                finished
                    .unwrap_or_else(|| start.elapsed())
                    .min(Duration::from_secs(10))
            })
    }
}

pub struct Flush {
    pub group_key: String,
    pub group_labels: BTreeMap<String, String>,
    pub route: Arc<Route>,
    /// Ordered by start time, then fingerprint.
    pub alerts: Vec<Arc<Alert>>,
    /// Determines which alerts are firing for this flush.
    pub now: DateTime<Utc>,
}

/// Returned if any webhook of the receiver failed.
#[derive(Debug)]
pub struct FlushError {
    /// Integration name and reason for each failure.
    pub failures: Vec<(String, String)>,
}

#[derive(Clone, Copy)]
enum DispatchMode {
    Buffering { inherited_through: u64 },
    Running,
    Stopping { deadline: Option<Instant> },
}

type Alerts = BTreeMap<Fingerprint, Arc<Alert>>;

pub(crate) type Deadlines = BTreeMap<String, Schedule>;

pub(crate) struct Schedule {
    next: Option<Instant>,
    first: bool,
    interval: Duration,
    receiver: String,
    route_id: String,
    members: HashSet<Fingerprint>,
    expedite: bool,
}

impl Schedule {
    pub(crate) fn expedite_new_targets(&mut self, added: impl FnOnce(&str) -> bool) {
        self.expedite = !self.first && added(&self.receiver);
    }
}

enum FlushResult {
    Delivered,
    Failed,
    Interrupted,
}

struct Group {
    wake: Arc<Notify>,
    first: bool,
    next_flush: Option<Instant>,
    labels: BTreeMap<String, String>,
    route: Arc<Route>,
    alerts: Alerts,
}

impl Group {
    fn overdue(&self, alert: &Alert, now: DateTime<Utc>) -> bool {
        alert.is_firing(now)
            && (now - alert.starts_at)
                .to_std()
                .is_ok_and(|age| age > self.route.group_wait)
    }
}

struct DispatchState {
    groups: Mutex<BTreeMap<String, Group>>,
    notifier: Arc<dyn Flusher>,
    clock: Arc<dyn Clock>,
}

impl Dispatcher {
    pub fn new(router: Arc<Router>, notifier: Arc<dyn Flusher>, clock: Arc<dyn Clock>) -> Self {
        Self {
            router,
            routes: Default::default(),
            state: Arc::new(DispatchState {
                groups: Mutex::default(),
                notifier,
                clock,
            }),
            mode: watch::Sender::new(DispatchMode::Running),
        }
    }

    pub fn insert(&self, alert: Arc<Alert>) {
        self.publish(self.route([alert]));
    }

    /// Before the replacement is exposed to writers, populate its groups
    /// without starting timers. New submissions use these same groups.
    pub(crate) fn stage(&self, batch: Batch<Arc<Alert>>) {
        // AlertStore assigns strictly increasing revisions. Record the latest
        // revision this replacement could have inherited from the old pipeline.
        let inherited_through = batch
            .alerts()
            .map(|alert| alert.revision)
            .max()
            .unwrap_or(0);
        self.mode
            .send_replace(DispatchMode::Buffering { inherited_through });
        self.publish(batch);
    }

    pub(crate) fn publish(&self, batch: Batch<Arc<Alert>>) {
        let now = self.state.clock.now();
        let mut groups = self.state.groups();
        let running = match *self.mode.borrow() {
            DispatchMode::Stopping { .. } => return,
            DispatchMode::Buffering { .. } => false,
            DispatchMode::Running => true,
        };
        for (alert, matches) in batch.0 {
            for target in &matches.targets {
                let group = groups.entry(target.key.clone()).or_insert_with(|| {
                    let group = Group {
                        wake: Arc::new(Notify::new()),
                        first: true,
                        next_flush: Instant::now().checked_add(target.route.group_wait),
                        labels: target.labels.clone(),
                        route: target.route.clone(),
                        alerts: BTreeMap::new(),
                    };
                    if running {
                        self.start_group(&target.key, &group);
                    }
                    group
                });
                keep_latest(&mut group.alerts, alert.clone());
                if running && group.first && group.overdue(&alert, now) {
                    group.wake.notify_one();
                }
            }
        }
    }

    fn start_group(&self, key: &str, group: &Group) {
        tokio::spawn(Arc::clone(&self.state).run_group(
            self.mode.subscribe(),
            key.to_owned(),
            group.next_flush,
            group.wake.clone(),
        ));
    }

    /// Reconcile only inherited revisions with the old dispatcher's final
    /// snapshot. It never saw submissions accepted after preflight.
    pub(crate) fn activate(&self, deadlines: &Deadlines) {
        let mut groups = self.state.groups();
        let now = self.state.clock.now();
        let DispatchMode::Buffering { inherited_through } =
            self.mode.send_replace(DispatchMode::Running)
        else {
            unreachable!("only staged dispatchers can be activated");
        };
        groups.retain(|key, group| {
            let saved = deadlines
                .get(key)
                .filter(|d| d.receiver == group.route.receiver);
            group.alerts.retain(|fp, alert| {
                alert.revision > inherited_through
                    || alert.is_firing(now)
                    || saved.is_some_and(|d| d.members.contains(fp))
            });
            if group.alerts.is_empty() {
                return false;
            }
            if let Some(d) = saved {
                if !d.first && d.interval == group.route.group_interval {
                    group.first = false;
                    group.next_flush = d.next;
                } else {
                    group.next_flush = group.next_flush.into_iter().chain(d.next).min();
                }
            }
            if saved.is_some_and(|d| d.expedite)
                || (group.first && group.alerts.values().any(|a| group.overdue(a, now)))
            {
                group.wake.notify_one();
            }
            self.start_group(key, group);
            true
        });
    }

    pub(crate) fn is_draining(&self) -> bool {
        matches!(*self.mode.borrow(), DispatchMode::Stopping { .. })
    }

    pub fn groups(&self) -> Vec<GroupView> {
        self.groups_matching(|_| true)
    }

    pub(crate) fn groups_matching(&self, matches: impl Fn(&Route) -> bool) -> Vec<GroupView> {
        self.state
            .groups()
            .iter()
            .filter(|(_, group)| matches(&group.route))
            .map(|(key, group)| GroupView {
                key: key.clone(),
                labels: group.labels.clone(),
                route: Arc::clone(&group.route),
                alerts: group.alerts.values().cloned().collect(),
            })
            .collect()
    }

    pub(crate) fn group_count(&self) -> usize {
        self.state.groups().len()
    }

    /// Stops all timers, gives running flushes up to `grace` to finish, and
    /// returns the remaining alerts once per fingerprint.
    pub async fn stop(&self, grace: Duration) -> Vec<Arc<Alert>> {
        let (alerts, _) = self.drain(grace).await;
        self.state.groups().clear();
        alerts
    }

    pub(crate) async fn drain(&self, grace: Duration) -> (Vec<Arc<Alert>>, Deadlines) {
        self.begin_drain(grace);
        self.finish_drain().await
    }

    pub(crate) fn begin_drain(&self, grace: Duration) {
        let _groups = self.state.groups();
        if !self.is_draining() {
            self.mode.send_replace(DispatchMode::Stopping {
                deadline: Instant::now().checked_add(grace),
            });
        }
    }

    pub(crate) async fn finish_drain(&self) -> (Vec<Arc<Alert>>, Deadlines) {
        // Each group task holds a receiver until it ends.
        self.mode.closed().await;
        self.snapshot()
    }

    pub(crate) fn snapshot(&self) -> (Vec<Arc<Alert>>, Deadlines) {
        let mut alerts = BTreeMap::new();
        let mut deadlines = Deadlines::new();
        // Keep the old generation readable until its last reader releases it.
        for (key, group) in self.state.groups().iter() {
            deadlines.insert(
                key.clone(),
                Schedule {
                    first: group.first,
                    next: group.next_flush,
                    interval: group.route.group_interval,
                    receiver: group.route.receiver.clone(),
                    route_id: group.route.id.clone(),
                    members: group.alerts.keys().copied().collect(),
                    expedite: false,
                },
            );
            for alert in group.alerts.values() {
                keep_latest(&mut alerts, alert.clone());
            }
        }
        (alerts.into_values().collect(), deadlines)
    }
}

impl DispatchState {
    fn groups(&self) -> MutexGuard<'_, BTreeMap<String, Group>> {
        self.groups.lock().expect("dispatch group lock poisoned")
    }

    async fn run_group(
        self: Arc<Self>,
        mut shutdown: watch::Receiver<DispatchMode>,
        key: String,
        mut next_flush: Option<Instant>,
        wake: Arc<Notify>,
    ) {
        let mut waiting = true;
        loop {
            let early = tokio::select! {
                biased;
                _ = stopping(&mut shutdown) => return,
                _ = wait_until(next_flush) => false,
                _ = wake.notified(), if waiting => true,
            };

            let (started_at, mut flush, first) = {
                let mut groups = self.groups();
                // Share the lock with stop so a flush can only start while running.
                if !matches!(*shutdown.borrow(), DispatchMode::Running) {
                    return;
                }
                let group = groups.get_mut(&key).expect("active group");
                let first = std::mem::take(&mut group.first);
                waiting = false;
                let started_at = Instant::now();
                let flush = Flush {
                    group_key: key.clone(),
                    group_labels: group.labels.clone(),
                    route: Arc::clone(&group.route),
                    alerts: group.alerts.values().cloned().collect(),
                    now: self.clock.now(),
                };
                (started_at, flush, first)
            };
            flush
                .alerts
                .sort_unstable_by_key(|alert| (alert.starts_at, alert.labels.fingerprint()));
            let resolved = flush
                .alerts
                .iter()
                .filter(|alert| !alert.is_firing(flush.now))
                .map(|alert| (alert.labels.fingerprint(), alert.revision))
                .collect::<Vec<_>>();
            let interval = flush.route.group_interval;
            if !early || first {
                next_flush = started_at.checked_add(interval);
            }
            let deadline = started_at.checked_add(interval.max(Duration::from_secs(10)));
            let result = self.flush(flush, deadline, &mut shutdown).await;
            let mut groups = self.groups();
            let group = groups.get_mut(&key).expect("group has a running timer");
            if matches!(result, FlushResult::Interrupted) {
                group.next_flush = Some(Instant::now());
                return;
            }
            group.next_flush = next_flush;
            if matches!(result, FlushResult::Delivered) {
                for (fingerprint, revision) in resolved {
                    if let Entry::Occupied(entry) = group.alerts.entry(fingerprint)
                        && entry.get().revision == revision
                    {
                        entry.remove();
                    }
                }
                if group.alerts.is_empty() {
                    groups.remove(&key);
                    return;
                }
            }
        }
    }

    async fn flush(
        &self,
        flush: Flush,
        deadline: Option<Instant>,
        shutdown: &mut watch::Receiver<DispatchMode>,
    ) -> FlushResult {
        let key = flush.group_key.clone();
        let notifier = Arc::clone(&self.notifier);
        let queue = Arc::new(QueueWait::default());
        let tracked = queue.clone();
        let mut task = tokio::spawn(async move {
            match notifier.flush_tracked(flush, &tracked).await {
                Ok(()) => true,
                Err(error) => {
                    for (integration, reason) in error.failures {
                        tracing::warn!(%integration, %reason, "notification flush failed");
                    }
                    false
                }
            }
        });
        let grace_over = async {
            if let Some(DispatchMode::Stopping { deadline }) = stopping(shutdown).await {
                wait_until(deadline).await;
            }
        };
        let result = tokio::select! {
            biased;
            result = &mut task => Ok(result),
            _ = grace_over => Err(FlushResult::Interrupted),
            _ = async {
                wait_until(deadline).await;
                if let Some(end) = deadline.and_then(|t| t.checked_add(queue.allowance())) {
                    wait_until(Some(end)).await;
                }
            } => Err(FlushResult::Failed),
        };
        let result = match result {
            Ok(result) => result,
            Err(cancelled) => {
                task.abort();
                match task.await {
                    Err(e) if e.is_cancelled() => return cancelled,
                    result => result,
                }
            }
        };
        match result {
            Ok(true) => FlushResult::Delivered,
            Ok(false) => FlushResult::Failed,
            Err(panic) => {
                if panic.is_panic() {
                    tracing::error!(group_key = %key, error = %panic, "flusher panicked");
                }
                FlushResult::Failed
            }
        }
    }
}

async fn stopping(shutdown: &mut watch::Receiver<DispatchMode>) -> Option<DispatchMode> {
    shutdown
        .wait_for(|state| matches!(state, DispatchMode::Stopping { .. }))
        .await
        .ok()
        .map(|state| *state)
}

async fn wait_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => pending().await,
    }
}

pub(crate) fn keep_latest(alerts: &mut Alerts, alert: Arc<Alert>) {
    let latest = alerts
        .entry(alert.labels.fingerprint())
        .or_insert_with(|| Arc::clone(&alert));
    if latest.revision < alert.revision {
        *latest = alert;
    }
}

#[cfg(test)]
mod tests;
