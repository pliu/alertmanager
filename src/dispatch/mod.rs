mod handoff;
mod planning;
mod prediction;
mod router;
mod scheduler;

pub(crate) use handoff::Deadlines;
pub(crate) use planning::{Batch, MatchMap, Matches};
pub use prediction::{Prediction, RouteError};

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

use crate::alerts::{Alert, Fingerprint};
use crate::inhibition::{Inhibitor, Snapshot};
use crate::time::Clock;

pub use router::{Route, Router, Target};

pub(crate) struct Dispatcher {
    planner: planning::Planner,
    state: Arc<DispatchState>,
    mode: watch::Sender<DispatchMode>,
}

pub struct GroupView {
    pub key: String,
    pub labels: BTreeMap<String, String>,
    pub route: Arc<Route>,
    pub alerts: Vec<Arc<Alert>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FlushOutcome {
    Firing,
    Resolved,
    HistoryOnly,
    Suppressed,
    Skipped,
    Failed,
    Timeout,
    Interrupted,
}

// A cancelled future may still have a store transaction in progress. Only
// report success if the caller actually observed the commit.
struct Observation<'a, F: Flusher + ?Sized> {
    flusher: &'a F,
    outcome: FlushOutcome,
}

impl<F: Flusher + ?Sized> Drop for Observation<'_, F> {
    fn drop(&mut self) {
        self.flusher.finished(self.outcome);
    }
}

#[async_trait]
pub(crate) trait Flusher: Send + Sync {
    async fn try_flush(&self, flush: Flush) -> Result<FlushOutcome, FlushError>;

    fn started(&self, _members: usize) {}
    fn finished(&self, _outcome: FlushOutcome) {}

    async fn flush_until(&self, flush: Flush, deadline: Option<Instant>) -> Result<(), FlushError> {
        self.started(flush.alerts.len());
        let mut observation = Observation {
            flusher: self,
            outcome: FlushOutcome::Interrupted,
        };
        let result = tokio::select! {
            biased;
            result = self.try_flush(flush) => result,
            _ = scheduler::wait_until(deadline) => {
                observation.outcome = FlushOutcome::Timeout;
                return Err(FlushError("notification deadline exceeded".into()));
            }
        };
        observation.outcome = result.as_ref().copied().unwrap_or(FlushOutcome::Failed);
        result.map(|_| ())
    }

    #[cfg(test)]
    async fn flush(&self, flush: Flush) -> Result<(), FlushError> {
        self.flush_until(flush, None).await
    }
}

pub(crate) struct Flush {
    /// Inhibition sources from the same publication as the group members.
    pub sources: Snapshot,
    pub group_key: String,
    pub group_labels: BTreeMap<String, String>,
    pub route: Arc<Route>,
    /// Snapshot in fingerprint order. Only outgoing events need time ordering.
    pub alerts: Vec<Arc<Alert>>,
    /// Determines which alerts are firing for this flush.
    pub now: DateTime<Utc>,
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct FlushError(pub String);

#[derive(Clone, Copy)]
enum DispatchMode {
    Staged,
    Running,
    Stopping { deadline: Option<Instant> },
}

type Alerts = BTreeMap<Fingerprint, Arc<Alert>>;

struct Member {
    alert: Arc<Alert>,
    // Only ended members restored to their original branch can be retired by its drain.
    inherited_resolution: bool,
}

struct Group {
    /// Only the initial group_wait can be shortened by an overdue alert.
    initial_wake: Option<Arc<Notify>>,
    next_flush: Option<Instant>,
    labels: BTreeMap<String, String>,
    route: Arc<Route>,
    members: BTreeMap<Fingerprint, Member>,
}

impl Group {
    fn insert(&mut self, alert: Arc<Alert>, inherited_resolution: bool) {
        let fp = alert.labels.fingerprint();
        if self
            .members
            .get(&fp)
            .is_none_or(|old| old.alert.revision < alert.revision)
        {
            self.members.insert(
                fp,
                Member {
                    alert,
                    inherited_resolution,
                },
            );
        }
    }

    fn alerts(&self) -> impl Iterator<Item = &Arc<Alert>> {
        self.members.values().map(|member| &member.alert)
    }

    fn overdue(&self, alert: &Alert, now: DateTime<Utc>) -> bool {
        alert.is_firing(now)
            && (now - alert.starts_at)
                .to_std()
                .is_ok_and(|age| age > self.route.group_wait)
    }
}

struct DispatchState {
    inhibitor: Inhibitor,
    groups: Mutex<BTreeMap<String, Group>>,
    notifier: Arc<dyn Flusher>,
    clock: Arc<dyn Clock>,
}

impl Dispatcher {
    #[cfg(test)]
    fn new(router: Arc<Router>, notifier: Arc<dyn Flusher>, clock: Arc<dyn Clock>) -> Self {
        let dispatcher = Self::staged(router, notifier, clock, Inhibitor::new(vec![]));
        dispatcher.activate(&Deadlines::new());
        dispatcher
    }

    pub(crate) fn staged(
        router: Arc<Router>,
        notifier: Arc<dyn Flusher>,
        clock: Arc<dyn Clock>,
        inhibitor: Inhibitor,
    ) -> Self {
        Self {
            planner: planning::Planner::new(router, inhibitor.matcher()),
            state: Arc::new(DispatchState {
                inhibitor,
                groups: Mutex::default(),
                notifier,
                clock,
            }),
            mode: watch::Sender::new(DispatchMode::Staged),
        }
    }

    #[cfg(test)]
    fn insert(&self, alert: Arc<Alert>) {
        self.publish(self.planner.route([alert]));
    }

    pub(crate) async fn plan(
        &self,
        alerts: Vec<Alert>,
    ) -> Result<Batch<Alert>, tokio::task::JoinError> {
        self.planner.plan(alerts).await
    }

    pub(crate) fn sources(&self) -> Snapshot {
        self.state.inhibitor.snapshot()
    }

    pub(crate) fn preview(&self, labels: &crate::alerts::LabelSet) -> Prediction {
        self.planner.router.predict(labels)
    }
    pub(crate) fn matches_for<'a>(&self, alerts: impl Iterator<Item = &'a Arc<Alert>>) -> MatchMap {
        self.planner.matches_for(alerts)
    }

    pub(crate) fn collect(
        &self,
        removed: &[Arc<Alert>],
        existing: &std::collections::HashSet<Fingerprint>,
    ) {
        // Every indexed source was cached when its firing was published.
        let plans = self.planner.matches_for(removed.iter());
        self.state
            .inhibitor
            .apply(removed.iter().filter_map(|alert| {
                let plan = plans.get(&alert.labels.fingerprint())?;
                Some((alert, &plan.sources, false))
            }));
        // Release expired matches before the target pool checks for live references.
        drop(plans);
        self.planner.retain_routes(existing);
    }

    #[cfg(test)]
    fn publish(&self, batch: Batch<Arc<Alert>>) {
        self.publish_at(batch, self.state.clock.now());
    }

    pub(crate) fn publish_at(&self, batch: Batch<Arc<Alert>>, now: DateTime<Utc>) {
        self.planner.cache_routes(&batch, now);
        let mut groups = self.state.groups();
        let running = match *self.mode.borrow() {
            DispatchMode::Stopping { .. } => return,
            DispatchMode::Staged => false,
            DispatchMode::Running => true,
        };
        // Timer snapshots take this same lock. CEL evaluation stays outside it.
        self.state.inhibitor.apply(
            batch
                .iter()
                .map(|(alert, matches)| (alert, &matches.sources, alert.is_firing(now))),
        );
        for (alert, matches) in batch {
            for target in &matches.targets {
                let group = self.group_for(&mut groups, target, running);
                // A slow branch can still hold a pending resolution after
                // AlertStore garbage collection forgot its revision.
                let mut member = alert.clone();
                if let Some(old) = group.members.get(&member.labels.fingerprint()) {
                    if !member.refired && member.follows_resolution(&old.alert, now) {
                        Arc::make_mut(&mut member).refired = true;
                    }
                    if member.repeats_resolution(&old.alert, now) {
                        continue;
                    }
                    let start = member.merged_start(&old.alert, now);
                    if !member.is_firing(now) && start != member.starts_at {
                        Arc::make_mut(&mut member).starts_at = start;
                    }
                }
                group.insert(member, false);
                if running
                    && let Some(wake) = &group.initial_wake
                    && group.overdue(&alert, now)
                {
                    wake.notify_one();
                }
            }
        }
    }

    fn group_for<'a>(
        &self,
        groups: &'a mut BTreeMap<String, Group>,
        target: &Target,
        running: bool,
    ) -> &'a mut Group {
        groups.entry(target.key.clone()).or_insert_with(|| {
            let group = Group {
                initial_wake: Some(Arc::new(Notify::new())),
                next_flush: Instant::now().checked_add(target.route.group_wait),
                labels: target.labels.clone(),
                route: target.route.clone(),
                members: BTreeMap::new(),
            };
            if running {
                self.start_group(&target.key, &group);
            }
            group
        })
    }

    pub(crate) fn is_draining(&self) -> bool {
        matches!(*self.mode.borrow(), DispatchMode::Stopping { .. })
    }

    pub fn groups(&self) -> Vec<GroupView> {
        self.groups_matching(None, |_| true)
    }

    pub(crate) fn groups_matching(
        &self,
        key: Option<&str>,
        matches: impl Fn(&Route) -> bool,
    ) -> Vec<GroupView> {
        let groups = self.state.groups();
        let capture = |(key, group): (&String, &Group)| {
            matches(&group.route).then(|| GroupView {
                key: key.clone(),
                labels: group.labels.clone(),
                route: Arc::clone(&group.route),
                alerts: group.alerts().cloned().collect(),
            })
        };
        match key {
            Some(key) => groups
                .get_key_value(key)
                .and_then(capture)
                .into_iter()
                .collect(),
            None => groups.iter().filter_map(capture).collect(),
        }
    }

    pub(crate) fn has_group(&self, key: &str) -> bool {
        self.state.groups().contains_key(key)
    }

    pub(crate) fn group_count(&self) -> usize {
        self.state.groups().len()
    }

    pub(crate) async fn stop(&self, grace: Duration) {
        self.begin_drain(grace);
        self.mode.closed().await;
        self.state.groups().clear();
    }
}

impl DispatchState {
    fn groups(&self) -> MutexGuard<'_, BTreeMap<String, Group>> {
        self.groups.lock().expect("dispatch group lock poisoned")
    }
}

fn keep_latest(alerts: &mut Alerts, alert: Arc<Alert>) {
    let latest = alerts
        .entry(alert.labels.fingerprint())
        .or_insert_with(|| Arc::clone(&alert));
    if latest.revision < alert.revision {
        *latest = alert;
    }
}

#[cfg(test)]
mod tests;
