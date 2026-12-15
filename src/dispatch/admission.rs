//! Route each fingerprint once. Check capacity before publishing to live indexes.
use super::{Deadlines, Dispatcher, Route, Router};
use crate::alerts::{Alert, Fingerprint, LabelSet};
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

pub(super) struct Target {
    pub(super) key: String,
    pub(super) labels: BTreeMap<String, String>,
    pub(super) route: Arc<Route>,
}

pub(super) struct Matches {
    pub(super) targets: Vec<Target>,
    receivers: Arc<[String]>,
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

/// Keep the matched routes attached to the exact alerts admitted for publication.
pub(crate) struct Batch<T>(pub(super) Vec<(T, Arc<Matches>)>);

impl Batch<Alert> {
    pub(crate) fn fingerprints(&self) -> impl Iterator<Item = Fingerprint> + '_ {
        self.0.iter().map(|(alert, _)| alert.labels.fingerprint())
    }

    pub(crate) fn discard_replays(
        &mut self,
        now: DateTime<Utc>,
        settled: impl Fn(Fingerprint) -> bool,
    ) {
        let live: HashSet<_> = self
            .0
            .iter()
            .filter(|(a, _)| a.is_firing(now))
            .map(|(a, _)| a.labels.fingerprint())
            .collect();
        self.0.retain(|(a, _)| {
            let fp = a.labels.fingerprint();
            live.contains(&fp) || !settled(fp)
        });
    }

    pub(crate) fn store(self, mut put: impl FnMut(Alert) -> Arc<Alert>) -> Batch<Arc<Alert>> {
        let mut latest = BTreeMap::new();
        for (alert, matches) in self.0 {
            let alert = put(alert);
            latest.insert(alert.labels.fingerprint(), (alert, matches));
        }
        Batch(latest.into_values().collect())
    }
}

impl Batch<Arc<Alert>> {
    pub(crate) fn alerts(&self) -> impl Iterator<Item = &Arc<Alert>> {
        self.0.iter().map(|(alert, _)| alert)
    }
}

impl Dispatcher {
    pub(crate) fn receivers<'a>(
        &self,
        alerts: impl Iterator<Item = &'a Arc<Alert>>,
    ) -> HashMap<Fingerprint, Arc<[String]>> {
        let routes = self.routes.read().unwrap();
        alerts
            .filter_map(|alert| {
                let fp = alert.labels.fingerprint();
                routes.get(&fp).map(|m| (fp, m.receivers.clone()))
            })
            .collect()
    }

    pub(crate) fn retain_routes(&self, existing: &HashSet<Fingerprint>) {
        self.routes
            .write()
            .unwrap()
            .retain(|fp, _| existing.contains(fp));
    }

    // An ended alert only belongs to groups that still owe work for it.
    // Live alerts must also be routed to any newly configured targets.
    pub(super) fn eligible(
        target: &Target,
        alert: &Alert,
        now: DateTime<Utc>,
        pending: Option<&Deadlines>,
    ) -> bool {
        alert.is_firing(now)
            || pending.is_none_or(|groups| {
                groups.get(&target.key).is_some_and(|g| {
                    g.receiver == target.route.receiver
                        && g.members.contains(&alert.labels.fingerprint())
                })
            })
    }

    pub(crate) fn route<T: std::borrow::Borrow<Alert>>(
        &self,
        alerts: impl IntoIterator<Item = T>,
    ) -> Batch<T> {
        let cached = self.routes.read().unwrap();
        let mut fresh = HashMap::new();
        Batch(
            alerts
                .into_iter()
                .map(|alert| {
                    let labels = &alert.borrow().labels;
                    let fp = labels.fingerprint();
                    let routes = cached
                        .get(&fp)
                        .unwrap_or_else(|| {
                            fresh
                                .entry(fp)
                                .or_insert_with(|| Arc::new(Matches::new(&self.router, labels)))
                        })
                        .clone();
                    (alert, routes)
                })
                .collect(),
        )
    }

    // Writers are serialized by the pipeline. Timers can only remove groups
    // between admission and publication, so the projection is an upper bound.
    pub(crate) fn fits_group_limit<T: std::borrow::Borrow<Alert>>(
        &self,
        batch: &Batch<T>,
        limit: usize,
        pending: Option<&Deadlines>,
    ) -> bool {
        if limit == 0 {
            return true;
        }
        let now = self.state.clock.now();
        let mut keys = HashSet::new();
        for (alert, matches) in &batch.0 {
            for target in &matches.targets {
                if Self::eligible(target, alert.borrow(), now, pending) {
                    keys.insert(&target.key);
                    if keys.len() > limit {
                        return false;
                    }
                }
            }
        }
        let groups = self.state.groups();
        groups.len()
            + keys
                .into_iter()
                .filter(|key| !groups.contains_key(*key))
                .count()
            <= limit
    }

    // Cache only after all capacity checks have succeeded.
    pub(crate) fn cache_routes(&self, batch: &Batch<Arc<Alert>>) {
        let mut routes = self.routes.write().unwrap();
        for (alert, matches) in &batch.0 {
            routes
                .entry(alert.labels.fingerprint())
                .or_insert_with(|| matches.clone());
        }
    }
}
