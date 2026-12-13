mod router;

use std::collections::{BTreeMap, btree_map::Entry};
use std::future::pending;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};

use crate::alerts::{Alert, Fingerprint};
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

pub(crate) type Deadlines = BTreeMap<String, Instant>;

struct Group {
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
        self.insert_with_deadlines(alert, &Deadlines::new());
    }

    pub(crate) fn insert_with_deadlines(&self, alert: Arc<Alert>, deadlines: &Deadlines) {
        let routes = self.router.find(&alert.labels);
        let mut groups = self.state.groups();
        if !matches!(*self.shutdown.borrow(), Shutdown::Running) {
            return;
        }
        for route in routes {
            let labels = route.group_labels(&alert.labels);
            let key = route.group_key(&labels);
            let group = groups.entry(key.clone()).or_insert_with(|| {
                // A reload may accelerate a group, but cannot postpone it indefinitely.
                let first_flush = Instant::now()
                    .checked_add(route.group_wait)
                    .into_iter()
                    .chain(deadlines.get(&key).copied())
                    .min();
                tokio::spawn(Arc::clone(&self.state).run_group(
                    self.shutdown.subscribe(),
                    key,
                    first_flush,
                ));
                Group {
                    next_flush: first_flush,
                    labels,
                    route,
                    alerts: BTreeMap::new(),
                }
            });
            keep_latest(&mut group.alerts, Arc::clone(&alert));
        }
    }

    // Ingestion serializes producers. During admission, timers can only
    // remove groups, so the projected size is an upper bound.
    pub(crate) fn fits<'a>(
        &self,
        labels: impl Iterator<Item = &'a crate::alerts::LabelSet>,
        limit: usize,
    ) -> bool {
        if limit == 0 {
            return true;
        }
        let mut keys = std::collections::HashSet::new();
        for set in labels {
            for route in self.router.find(set) {
                keys.insert(route.group_key(&route.group_labels(set)));
                if keys.len() > limit {
                    return false;
                }
            }
        }
        let groups = self.state.groups();
        groups.len() + keys.iter().filter(|key| !groups.contains_key(*key)).count() <= limit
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
        self.drain(grace).await.0
    }

    pub(crate) async fn drain(&self, grace: Duration) -> (Vec<Arc<Alert>>, Deadlines) {
        {
            let _groups = self.state.groups();
            if !matches!(*self.shutdown.borrow(), Shutdown::Running) {
                return Default::default();
            }
            self.shutdown.send_replace(Shutdown::Stopping {
                deadline: Instant::now().checked_add(grace),
            });
        }
        // Each group task holds a receiver until it ends.
        self.shutdown.closed().await;

        let mut alerts = BTreeMap::new();
        let mut deadlines = Deadlines::new();
        for (key, group) in std::mem::take(&mut *self.state.groups()) {
            if let Some(deadline) = group.next_flush {
                deadlines.insert(key, deadline);
            }
            for alert in group.alerts.into_values() {
                keep_latest(&mut alerts, alert);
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
        let mut task = tokio::spawn(async move { notifier.flush(flush).await.is_ok() });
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
