//! Preserve membership and scheduling across a configuration change.
use super::{
    Alerts, Batch, DispatchMode, Dispatcher, Group, Target, keep_latest, planning::Matches,
};
use crate::alerts::{Alert, Fingerprint};
use chrono::{DateTime, Utc};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::time::Instant;

pub(crate) type Deadlines = BTreeMap<String, Schedule>;

pub(crate) struct Schedule {
    next: Option<Instant>,
    first: bool,
    interval: Duration,
    route_id: String,
    members: Alerts,
}

impl Group {
    fn schedule(&self) -> Schedule {
        Schedule {
            first: self.initial_wake.is_some(),
            next: self.next_flush,
            interval: self.route.group_interval,
            route_id: self.route.id.clone(),
            members: self.alerts.clone(),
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
                || saved.is_some_and(|d| d.members.contains_key(fp))
        });
        if self.alerts.is_empty() {
            return false;
        }
        if let Some(d) = saved {
            if !d.first {
                self.initial_wake = None;
            }
            self.next_flush = if d.first {
                self.next_flush.into_iter().chain(d.next).min()
            } else if d.interval == self.route.group_interval {
                d.next
            } else {
                // An edit can bring a scheduled check forward, but cannot
                // restart group_wait or postpone an interrupted flush.
                Instant::now()
                    .checked_add(self.route.group_interval)
                    .into_iter()
                    .chain(d.next)
                    .min()
            };
        }
        if let Some(wake) = &self.initial_wake
            && self.alerts.values().any(|a| self.overdue(a, now))
        {
            wake.notify_one();
        }
        true
    }
}

impl Dispatcher {
    /// Preflight without starting timers or publishing partial state.
    pub(crate) fn stage_from(
        &self,
        current: &Self,
        firing: Vec<Arc<Alert>>,
        now: DateTime<Utc>,
        limit: usize,
    ) -> bool {
        let (mut latest, schedules) = current.snapshot();
        for alert in firing {
            keep_latest(&mut latest, alert);
        }
        let batch = self.inherited(latest, &schedules, now);
        if !self.fits_group_limit(&batch, limit) {
            return false;
        }
        self.stage(batch, now);
        true
    }

    /// The preflight snapshot needs both alerts and schedules from the same instant.
    pub(super) fn snapshot(&self) -> (Alerts, Deadlines) {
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
    /// routes with an outstanding publication, even if a changed sibling now
    /// prevents the selector from being visited. Removed routes stay removed.
    fn inherited(
        &self,
        alerts: BTreeMap<Fingerprint, Arc<Alert>>,
        pending: &Deadlines,
        now: DateTime<Utc>,
    ) -> Batch<Arc<Alert>> {
        let mut batch = self
            .planner
            .route(alerts.into_values().filter(|a| a.is_firing(now)));
        let routes = self.planner.router.routes_by_id();
        // A newer firing on a different branch cannot supersede a pending
        // resolution. Compare revisions only within the same target group.
        for (key, schedule) in pending {
            let Some(route) = routes.get(schedule.route_id.as_str()) else {
                continue;
            };
            for alert in schedule.members.values().filter(|a| !a.is_firing(now)) {
                let target = Target::new(Arc::clone(route), &alert.labels);
                if target.key == *key {
                    batch.0.push((
                        alert.clone(),
                        Arc::new(Matches {
                            targets: vec![target],
                            receivers: Arc::default(),
                        }),
                    ));
                }
            }
        }
        batch
    }

    /// Before the replacement is exposed to writers, populate its groups
    /// without starting timers. New submissions use these same groups.
    pub(super) fn stage(&self, batch: Batch<Arc<Alert>>, now: DateTime<Utc>) {
        // AlertStore assigns strictly increasing revisions. Record the latest
        // revision this replacement could have inherited from the old pipeline.
        let inherited_through = batch
            .alerts()
            .map(|alert| alert.revision)
            .max()
            .unwrap_or(0);
        self.mode
            .send_replace(DispatchMode::Staged { inherited_through });
        self.publish_at(batch, now);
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
    pub(crate) async fn finish_drain(&self) -> Deadlines {
        self.mode.closed().await;
        self.state
            .groups()
            .iter()
            .map(|(key, group)| (key.clone(), group.schedule()))
            .collect()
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
        let DispatchMode::Staged { inherited_through } =
            self.mode.send_replace(DispatchMode::Running)
        else {
            unreachable!("only staged dispatchers can be activated");
        };
        groups.retain(|key, group| {
            let saved = deadlines.get(key);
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
        next_flush: None,
        labels: BTreeMap::new(),
        initial_wake: Some(Arc::default()),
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
    assert!(group.initial_wake.is_none());
    assert!(!group.alerts.contains_key(&delivered.labels.fingerprint()));
    for kept in [pending, live, new] {
        assert!(group.alerts.contains_key(&kept.labels.fingerprint()));
    }
}
