mod router;

use std::collections::{BTreeMap, HashMap, HashSet, btree_map::Entry};
use std::future::pending;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};

use crate::alerts::{Alert, Fingerprint, LabelSet};
use crate::time::Clock;

pub use router::{Route, Router};

pub struct Dispatcher {
    router: Arc<Router>,
    state: Arc<DispatchState>,
    shutdown: watch::Sender<Shutdown>,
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
enum Shutdown {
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
}

struct Target {
    key: String,
    labels: BTreeMap<String, String>,
    route: Arc<Route>,
}

pub(crate) struct Matches {
    targets: Vec<Target>,
    pub receivers: Arc<[String]>,
}

impl Matches {
    fn new(router: &Router, labels: &LabelSet) -> Self {
        let routes = router.find(labels);
        let mut seen = HashSet::new();
        let receivers = routes
            .iter()
            .filter(|route| seen.insert(route.receiver.as_str()))
            .map(|route| route.receiver.clone())
            .collect();
        let targets = routes
            .into_iter()
            .map(|route| {
                let labels = route.group_labels(labels);
                Target {
                    key: route.group_key(&labels),
                    labels,
                    route,
                }
            })
            .collect();
        Self { targets, receivers }
    }
}

pub(crate) type Plan = HashMap<Fingerprint, Arc<Matches>>;

struct Group {
    first: bool,
    next_flush: Option<Instant>,
    labels: BTreeMap<String, String>,
    route: Arc<Route>,
    alerts: Alerts,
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
            state: Arc::new(DispatchState {
                groups: Mutex::default(),
                notifier,
                clock,
            }),
            shutdown: watch::Sender::new(Shutdown::Running),
        }
    }

    pub fn insert(&self, alert: Arc<Alert>) {
        let plan = self
            .plan(std::iter::once(alert.labels.as_ref()), &Plan::new(), 0)
            .unwrap();
        self.publish(vec![alert], &plan, &Deadlines::new());
    }

    // Writers are serialized by the pipeline. Timers can only remove groups
    // between admission and publication, so the projection is an upper bound.
    pub(crate) fn plan<'a>(
        &self,
        labels: impl Iterator<Item = &'a LabelSet>,
        cached: &Plan,
        limit: usize,
    ) -> Option<Plan> {
        let mut plan = Plan::new();
        let mut keys = HashSet::new();
        for set in labels {
            let fp = set.fingerprint();
            if plan.contains_key(&fp) {
                continue;
            }
            let matches = cached
                .get(&fp)
                .cloned()
                .unwrap_or_else(|| Arc::new(Matches::new(&self.router, set)));
            if limit != 0 {
                for target in &matches.targets {
                    keys.insert(target.key.clone());
                    if keys.len() > limit {
                        return None;
                    }
                }
            }
            plan.insert(fp, matches);
        }
        if limit != 0 {
            let groups = self.state.groups();
            if groups.len() + keys.iter().filter(|key| !groups.contains_key(*key)).count() > limit {
                return None;
            }
        }
        Some(plan)
    }

    pub(crate) fn publish(&self, mut alerts: Vec<Arc<Alert>>, plan: &Plan, deadlines: &Deadlines) {
        // The oldest firing member determines whether a new group has waited
        // long enough. Publish the entire batch before a timer can read it.
        let now = self.state.clock.now();
        alerts.sort_unstable_by_key(|a| (!a.is_firing(now), a.starts_at));
        let mut groups = self.state.groups();
        if self.is_draining() {
            return;
        }
        for alert in alerts {
            for target in &plan[&alert.labels.fingerprint()].targets {
                let route = &target.route;
                let group = groups.entry(target.key.clone()).or_insert_with(|| {
                    let saved = deadlines
                        .get(&target.key)
                        .filter(|d| d.receiver == route.receiver);
                    let (first, next_flush) = match saved {
                        Some(d) if !d.first && d.interval == route.group_interval => {
                            (false, d.next)
                        }
                        _ => {
                            let aged = alert.is_firing(now)
                                && (now - alert.starts_at)
                                    .to_std()
                                    .is_ok_and(|age| age > route.group_wait);
                            let wait = if aged {
                                Duration::ZERO
                            } else {
                                route.group_wait
                            };
                            let fresh = Instant::now().checked_add(wait);
                            (
                                true,
                                fresh.into_iter().chain(saved.and_then(|d| d.next)).min(),
                            )
                        }
                    };
                    tokio::spawn(Arc::clone(&self.state).run_group(
                        self.shutdown.subscribe(),
                        target.key.clone(),
                        next_flush,
                    ));
                    Group {
                        first,
                        next_flush,
                        labels: target.labels.clone(),
                        route: route.clone(),
                        alerts: BTreeMap::new(),
                    }
                });
                keep_latest(&mut group.alerts, alert.clone());
            }
        }
    }

    pub(crate) fn is_draining(&self) -> bool {
        !matches!(*self.shutdown.borrow(), Shutdown::Running)
    }

    pub fn groups(&self) -> Vec<GroupView> {
        self.state
            .groups()
            .iter()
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
        {
            let _groups = self.state.groups();
            if !self.is_draining() {
                self.shutdown.send_replace(Shutdown::Stopping {
                    deadline: Instant::now().checked_add(grace),
                });
            }
        }
        // Each group task holds a receiver until it ends.
        self.shutdown.closed().await;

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
        mut shutdown: watch::Receiver<Shutdown>,
        key: String,
        mut next_flush: Option<Instant>,
    ) {
        loop {
            tokio::select! {
                biased;
                _ = stopping(&mut shutdown) => return,
                _ = wait_until(next_flush) => {}
            }

            let (started_at, mut flush) = {
                let groups = self.groups();
                // Share the lock with stop so a flush can only start while running.
                if !matches!(*shutdown.borrow(), Shutdown::Running) {
                    return;
                }
                let group = &groups[&key];
                let started_at = Instant::now();
                let flush = Flush {
                    group_key: key.clone(),
                    group_labels: group.labels.clone(),
                    route: Arc::clone(&group.route),
                    alerts: group.alerts.values().cloned().collect(),
                    now: self.clock.now(),
                };
                (started_at, flush)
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
            next_flush = started_at.checked_add(interval);
            let deadline = started_at.checked_add(interval.max(Duration::from_secs(10)));
            let success = self.flush(flush, deadline, &mut shutdown).await;
            let mut groups = self.groups();
            let group = groups.get_mut(&key).expect("group has a running timer");
            group.first = false;
            group.next_flush = next_flush;
            if success {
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
        shutdown: &mut watch::Receiver<Shutdown>,
    ) -> bool {
        let key = flush.group_key.clone();
        let notifier = Arc::clone(&self.notifier);
        let mut task = tokio::spawn(async move {
            match notifier.flush(flush).await {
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
            if let Some(Shutdown::Stopping { deadline }) = stopping(shutdown).await {
                wait_until(deadline).await;
            }
        };
        let result = tokio::select! {
            biased;
            _ = grace_over => None,
            _ = wait_until(deadline) => None,
            result = &mut task => Some(result),
        };
        let result = match result {
            Some(result) => result,
            None => {
                task.abort();
                task.await.map(|_| false)
            }
        };
        match result {
            Ok(success) => success,
            Err(panic) => {
                if panic.is_panic() {
                    tracing::error!(group_key = %key, error = %panic, "flusher panicked");
                }
                false
            }
        }
    }
}

async fn stopping(shutdown: &mut watch::Receiver<Shutdown>) -> Option<Shutdown> {
    shutdown
        .wait_for(|state| matches!(state, Shutdown::Stopping { .. }))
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
