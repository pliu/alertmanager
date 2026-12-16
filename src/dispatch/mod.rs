mod admission;
mod handoff;
mod planning;
mod prediction;
mod router;
mod scheduler;

#[cfg(test)]
use handoff::Deadlines;
pub(crate) use planning::Batch;
pub use prediction::{Prediction, RouteError, Target};

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

use crate::alerts::{Alert, Fingerprint};
use crate::time::Clock;

pub use router::{Route, Router};

pub struct Dispatcher {
    pub(crate) planner: planning::Planner,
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
            planner: planning::Planner::new(router),
            state: Arc::new(DispatchState {
                groups: Mutex::default(),
                notifier,
                clock,
            }),
            mode: watch::Sender::new(DispatchMode::Running),
        }
    }

    pub fn insert(&self, alert: Arc<Alert>) {
        self.publish(self.planner.route([alert]));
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
        self.begin_drain(grace);
        self.mode.closed().await;
        let groups = std::mem::take(&mut *self.state.groups());
        let mut alerts = Alerts::new();
        for group in groups.into_values() {
            for alert in group.alerts.into_values() {
                keep_latest(&mut alerts, alert);
            }
        }
        alerts.into_values().collect()
    }
}

impl DispatchState {
    fn groups(&self) -> MutexGuard<'_, BTreeMap<String, Group>> {
        self.groups.lock().expect("dispatch group lock poisoned")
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
