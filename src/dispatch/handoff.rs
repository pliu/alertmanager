//! Preserve membership and scheduling across a configuration change.
use super::{
    Alerts, Batch, DispatchMode, Dispatcher, Group, keep_latest,
    planning::{Matches, Target},
};
use crate::alerts::{Alert, Fingerprint};
use chrono::{DateTime, Utc};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use tokio::time::Instant;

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

impl Group {
    fn schedule(&self) -> Schedule {
        Schedule {
            first: self.first,
            next: self.next_flush,
            interval: self.route.group_interval,
            receiver: self.route.receiver.clone(),
            route_id: self.route.id.clone(),
            members: self.alerts.keys().copied().collect(),
            expedite: false,
        }
    }

    fn reconcile(
        &mut self,
        saved: Option<&Schedule>,
        inherited_through: u64,
        now: DateTime<Utc>,
    ) -> bool {
        self.alerts.retain(|fp, alert| {
            alert.revision > inherited_through
                || alert.is_firing(now)
                || saved.is_some_and(|d| d.members.contains(fp))
        });
        if self.alerts.is_empty() {
            return false;
        }
        if let Some(d) = saved {
            if !d.first && d.interval == self.route.group_interval {
                self.first = false;
                self.next_flush = d.next;
            } else {
                self.next_flush = self.next_flush.into_iter().chain(d.next).min();
            }
        }
        if saved.is_some_and(|d| d.expedite)
            || (self.first && self.alerts.values().any(|a| self.overdue(a, now)))
        {
            self.wake.notify_one();
        }
        true
    }
}

impl Dispatcher {
    /// The preflight snapshot needs both alerts and schedules from the same instant.
    pub(crate) fn snapshot(&self) -> (Alerts, Deadlines) {
        let mut alerts = Alerts::new();
        let mut deadlines = Deadlines::new();
        for (key, group) in self.state.groups().iter() {
            deadlines.insert(key.clone(), group.schedule());
            for alert in group.alerts.values() {
                keep_latest(&mut alerts, alert.clone());
            }
        }
        (alerts, deadlines)
    }

    /// Route live alerts normally. For ended alerts, retain only the exact
    /// routes with an outstanding delivery, even if a changed sibling now
    /// prevents the selector from being visited. Removed routes stay removed.
    pub(crate) fn inherited(
        &self,
        alerts: BTreeMap<Fingerprint, Arc<Alert>>,
        pending: &Deadlines,
        now: DateTime<Utc>,
    ) -> Batch<Arc<Alert>> {
        let mut ended = BTreeMap::new();
        let mut batch = self
            .planner
            .route(alerts.into_iter().filter_map(|(fp, alert)| {
                if alert.is_firing(now) {
                    Some(alert)
                } else {
                    ended.insert(fp, alert);
                    None
                }
            }));
        if ended.is_empty() {
            return batch;
        }
        let routes = self.planner.router.routes_by_id();
        let mut owed = HashMap::<_, Vec<_>>::new();
        for (key, schedule) in pending {
            let Some(route) = routes.get(schedule.route_id.as_str()) else {
                continue;
            };
            if route.receiver != schedule.receiver {
                continue;
            }
            for fp in &schedule.members {
                let Some(alert) = ended.get(fp) else { continue };
                let labels = route.group_labels(&alert.labels);
                if route.group_key(&labels) == *key {
                    owed.entry(*fp).or_default().push(Target {
                        key: key.clone(),
                        labels,
                        route: Arc::clone(route),
                    });
                }
            }
        }
        for (fp, targets) in owed {
            batch.0.push((
                ended[&fp].clone(),
                Arc::new(Matches {
                    targets,
                    receivers: Arc::default(),
                }),
            ));
        }
        batch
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

    pub(crate) fn begin_drain(&self, grace: Duration) {
        let _groups = self.state.groups();
        if !self.is_draining() {
            self.mode.send_replace(DispatchMode::Stopping {
                deadline: Instant::now().checked_add(grace),
            });
        }
    }

    /// Final reconciliation only needs schedules. Avoid rebuilding the alert map.
    pub(crate) async fn finish_drain(&self, new_targets: impl Fn(&str) -> bool) -> Deadlines {
        self.mode.closed().await;
        let mut deadlines: Deadlines = self
            .state
            .groups()
            .iter()
            .map(|(key, group)| (key.clone(), group.schedule()))
            .collect();
        for schedule in deadlines.values_mut() {
            schedule.expedite = !schedule.first && new_targets(&schedule.receiver);
        }
        deadlines
    }

    #[cfg(test)]
    pub(super) async fn drain(&self, grace: Duration) -> (Vec<Arc<Alert>>, Deadlines) {
        self.begin_drain(grace);
        self.mode.closed().await;
        let (held, deadlines) = self.snapshot();
        (held.into_values().collect(), deadlines)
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
            if !group.reconcile(saved, inherited_through, now) {
                return false;
            }
            self.start_group(key, group);
            true
        });
    }
}

#[test]
fn reconciliation_retains_only_pending_live_and_new_members_without_starting_timers() {
    use super::{
        Router,
        tests::{alert, at, route},
    };
    let router = Router::from_roots(&route(5, 8), std::iter::empty(), Default::default());
    let pending = alert("pending", 1, 0, 2);
    let delivered = alert("delivered", 2, 0, 2);
    let live = alert("live", 3, 0, 50);
    let new = alert("new", 4, 0, 2);
    let mut group = Group {
        first: true,
        next_flush: None,
        labels: BTreeMap::new(),
        wake: Arc::default(),
        route: router.find(&pending.labels).pop().unwrap(),
        alerts: Alerts::new(),
    };
    keep_latest(&mut group.alerts, pending.clone());
    let mut saved = group.schedule();
    for member in [&delivered, &live, &new] {
        keep_latest(&mut group.alerts, member.clone());
    }
    saved.first = false;
    saved.next = Some(Instant::now() + Duration::from_secs(20));
    assert!(group.reconcile(Some(&saved), 3, at(3)));
    assert_eq!(group.next_flush, saved.next);
    assert!(!group.first);
    assert!(!group.alerts.contains_key(&delivered.labels.fingerprint()));
    for kept in [pending, live, new] {
        assert!(group.alerts.contains_key(&kept.labels.fingerprint()));
    }
}
