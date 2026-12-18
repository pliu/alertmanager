//! Preserve membership and scheduling across a configuration change.
use super::{Alerts, DispatchMode, Dispatcher, Group, Target, keep_latest};
use crate::alerts::{Alert, Fingerprint};
use chrono::{DateTime, Utc};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::time::Instant;

pub(crate) type Deadlines = BTreeMap<String, Schedule>;

pub(crate) struct Schedule {
    next: Option<Instant>,
    first: bool,
    interval: Duration,
    // BTreeMap keys are already sorted. Activation only needs membership.
    members: Vec<Fingerprint>,
}

struct Pending {
    key: String,
    route_id: String,
    ended: Vec<Arc<Alert>>,
}

impl Group {
    fn schedule(&self) -> Schedule {
        Schedule {
            first: self.initial_wake.is_some(),
            next: self.next_flush,
            interval: self.route.group_interval,
            members: self.alerts.keys().copied().collect(),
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
                || saved.is_some_and(|d| d.members.binary_search(fp).is_ok())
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
    pub(crate) async fn stage_from(
        &self,
        current: &Self,
        firing: Vec<Arc<Alert>>,
        now: DateTime<Utc>,
    ) -> Result<(), tokio::task::JoinError> {
        let (mut latest, pending) = current.preflight(now);
        for alert in firing {
            keep_latest(&mut latest, alert);
        }
        // Preflight has its own empty route cache. Reuse the bounded planner
        // without holding the old dispatcher's group lock across worker tasks.
        // Include ended revisions so activation can distinguish inherited
        // resolutions from updates accepted during the drain.
        let inherited_through = latest.values().map(|a| a.revision).max().unwrap_or(0);
        let live = latest.into_values().filter(|a| a.is_firing(now)).collect();
        let batch = self.planner.plan(live).await?;
        self.mode
            .send_replace(DispatchMode::Staged { inherited_through });
        self.publish_at(batch, now);
        self.restore_pending(pending);
        Ok(())
    }

    // Keep the latest revision per fingerprint. Only pending resolutions
    // need their original group and branch during rerouting.
    fn preflight(&self, now: DateTime<Utc>) -> (Alerts, Vec<Pending>) {
        let mut latest = Alerts::new();
        let mut pending = Vec::new();
        for (key, group) in self.state.groups().iter() {
            let mut ended = Vec::new();
            for alert in group.alerts.values() {
                keep_latest(&mut latest, alert.clone());
                if !alert.is_firing(now) {
                    ended.push(alert.clone());
                }
            }
            if !ended.is_empty() {
                pending.push(Pending {
                    key: key.clone(),
                    route_id: group.route.id.clone(),
                    ended,
                });
            }
        }
        (latest, pending)
    }

    /// Ended members bypass current sibling matching. Their original
    /// branch and exact group key must still exist.
    fn restore_pending(&self, pending: Vec<Pending>) {
        if pending.is_empty() {
            return;
        }
        let routes = self.planner.router.routes_by_id();
        let mut groups = self.state.groups();
        // A newer firing on a different branch cannot supersede a pending
        // resolution. Compare revisions only within the same target group.
        for Pending {
            key,
            route_id,
            ended,
        } in pending
        {
            let Some(route) = routes.get(route_id.as_str()) else {
                continue;
            };
            for alert in ended {
                let target = Target::new(Arc::clone(route), &alert.labels);
                if target.key == key {
                    let group = self.group_for(&mut groups, &target, false);
                    keep_latest(&mut group.alerts, alert);
                }
            }
        }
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
    pub(super) async fn stop_and_collect(&self, grace: Duration) -> Vec<Arc<Alert>> {
        self.begin_drain(grace);
        self.mode.closed().await;
        let (held, _) = self.preflight(self.state.clock.now());
        self.state.groups().clear();
        held.into_values().collect()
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
