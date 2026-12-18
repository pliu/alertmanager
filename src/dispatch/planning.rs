//! Plan each fingerprint once per batch and cache firing routes.
use super::{Router, Target};
use crate::alerts::{Alert, Fingerprint, LabelSet};
use crate::config::{Scope, TeamFilter};
use chrono::{DateTime, Utc};
use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

// Amortize thread handoff across many team evaluations. Cached alerts do no CEL work.
const TEAM_CHECKS_PER_JOB: usize = 2048;
static MAX_JOBS: LazyLock<usize> = LazyLock::new(|| {
    std::thread::available_parallelism()
        .map_or(1, usize::from)
        .min(8)
});

/// One distinct receiver map key, in route traversal order.
#[derive(serde::Deserialize, serde::Serialize)]
pub struct Receiver {
    pub name: String,
}

pub(crate) type MatchMap = HashMap<Fingerprint, Arc<Matches>>;

pub(crate) struct Matches {
    pub(super) targets: Vec<Target>,
    receivers: Arc<[Receiver]>,
}

impl Matches {
    fn new(router: &Router, labels: &LabelSet) -> Self {
        let routes = router.find(labels);
        let receivers = receiver_names(routes.iter().map(Arc::as_ref));
        let targets = routes
            .into_iter()
            .map(|route| Target::new(route, labels))
            .collect();
        Self { targets, receivers }
    }

    // The router visits each team tree once, so its targets are contiguous.
    pub(crate) fn teams(&self) -> impl Iterator<Item = (Scope, &[Target])> {
        self.targets
            .chunk_by(|a, b| a.route.team == b.route.team)
            .map(|targets| (targets[0].route.scope(), targets))
    }

    pub(crate) fn receivers(&self, filter: &TeamFilter) -> Arc<[Receiver]> {
        if matches!(filter, TeamFilter::All) {
            return self.receivers.clone();
        }
        receiver_names(
            self.targets
                .iter()
                .map(|t| t.route.as_ref())
                .filter(|route| filter.matches(route.team.as_ref())),
        )
    }
}

fn receiver_names<'a>(routes: impl Iterator<Item = &'a super::Route>) -> Arc<[Receiver]> {
    let mut seen = HashSet::new();
    routes
        .flat_map(|route| route.receivers.keys())
        .filter(|name| seen.insert(name.as_str()))
        .map(|name| Receiver { name: name.clone() })
        .collect()
}

/// Keep the matched routes attached to the alerts in input order.
pub(crate) type Batch<T> = Vec<(T, Arc<Matches>)>;

// Preserve input order, including multiple updates for one fingerprint.
struct Lookups<T>(Vec<(T, Option<Arc<Matches>>)>);

impl<T: Borrow<Alert>> Lookups<T> {
    fn finish(self, router: &Router, mut fresh: HashMap<Fingerprint, Arc<Matches>>) -> Batch<T> {
        self.0
            .into_iter()
            .map(|(alert, cached)| {
                let matches = cached.unwrap_or_else(|| {
                    let labels = &alert.borrow().labels;
                    fresh
                        .entry(labels.fingerprint())
                        .or_insert_with(|| Arc::new(Matches::new(router, labels)))
                        .clone()
                });
                (alert, matches)
            })
            .collect()
    }
}

pub(super) struct Planner {
    pub(super) router: Arc<Router>,
    routes: std::sync::RwLock<HashMap<Fingerprint, Arc<Matches>>>,
}

impl Planner {
    pub(super) fn new(router: Arc<Router>) -> Self {
        Self {
            router,
            routes: Default::default(),
        }
    }

    #[cfg(test)]
    pub(super) fn cached_count(&self) -> usize {
        self.routes.read().unwrap().len()
    }

    pub(super) fn matches_for<'a>(&self, alerts: impl Iterator<Item = &'a Arc<Alert>>) -> MatchMap {
        let routes = self.routes.read().unwrap();
        let mut result = MatchMap::new();
        for alert in alerts {
            let fp = alert.labels.fingerprint();
            if let std::collections::hash_map::Entry::Vacant(entry) = result.entry(fp)
                && let Some(matches) = routes.get(&fp)
            {
                entry.insert(matches.clone());
            }
        }
        result
    }

    pub(super) fn retain_routes(&self, existing: &HashSet<Fingerprint>) {
        self.routes
            .write()
            .unwrap()
            .retain(|fp, _| existing.contains(fp));
    }

    // Only snapshot cache hits under the lock. Never hold it across CEL work.
    fn lookups<T: Borrow<Alert>>(&self, alerts: impl IntoIterator<Item = T>) -> Lookups<T> {
        let cached = self.routes.read().unwrap();
        Lookups(
            alerts
                .into_iter()
                .map(|alert| {
                    let hit = cached.get(&alert.borrow().labels.fingerprint()).cloned();
                    (alert, hit)
                })
                .collect(),
        )
    }

    pub(super) fn route<T: Borrow<Alert>>(&self, alerts: impl IntoIterator<Item = T>) -> Batch<T> {
        self.lookups(alerts).finish(&self.router, HashMap::new())
    }

    pub(super) async fn plan<T: Borrow<Alert>>(
        &self,
        alerts: Vec<T>,
    ) -> Result<Batch<T>, tokio::task::JoinError> {
        let teams = self.router.team_count();
        if alerts.len().saturating_mul(teams) < 2 * TEAM_CHECKS_PER_JOB {
            return Ok(self.route(alerts));
        }
        let lookups = self.lookups(alerts);
        let mut seen = HashSet::new();
        let missing: Vec<_> = lookups
            .0
            .iter()
            .filter(|(alert, hit)| {
                hit.is_none() && seen.insert(alert.borrow().labels.fingerprint())
            })
            .map(|(alert, _)| alert.borrow().labels.clone())
            .collect();
        let work = missing.len().saturating_mul(teams);
        let jobs = (work / TEAM_CHECKS_PER_JOB)
            .min(missing.len())
            .min(*MAX_JOBS);
        if jobs < 2 {
            return Ok(lookups.finish(&self.router, HashMap::new()));
        }

        let chunks = missing.chunks(missing.len().div_ceil(jobs)).map(|chunk| {
            let router = self.router.clone();
            let labels = chunk.to_vec();
            crate::blocking::offload(move || {
                labels
                    .into_iter()
                    .map(|labels| {
                        (
                            labels.fingerprint(),
                            Arc::new(Matches::new(&router, &labels)),
                        )
                    })
                    .collect::<Vec<_>>()
            })
        });
        let results = futures_util::future::try_join_all(chunks).await?;
        Ok(lookups.finish(&self.router, results.into_iter().flatten().collect()))
    }

    pub(super) fn cache_routes(&self, batch: &Batch<Arc<Alert>>, now: DateTime<Utc>) {
        let mut routes = self.routes.write().unwrap();
        for (alert, matches) in batch {
            if !alert.is_firing(now) {
                continue;
            }
            routes
                .entry(alert.labels.fingerprint())
                .or_insert_with(|| matches.clone());
        }
    }
}
