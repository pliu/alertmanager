//! Plan each fingerprint once per batch and cache admitted firing routes.
use super::{Route, Router};
use crate::alerts::{Alert, Fingerprint, LabelSet};
use chrono::{DateTime, Utc};
use std::borrow::Borrow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, LazyLock};

// Amortize thread handoff across many team evaluations. Cached alerts do no CEL work.
const TEAM_CHECKS_PER_JOB: usize = 2048;
static MAX_JOBS: LazyLock<usize> = LazyLock::new(|| {
    std::thread::available_parallelism()
        .map_or(1, usize::from)
        .min(8)
});

#[derive(Clone)]
pub(crate) struct Target {
    pub(crate) key: String,
    pub(crate) labels: BTreeMap<String, String>,
    pub(crate) route: Arc<Route>,
}

impl Target {
    pub(super) fn new(route: Arc<Route>, labels: &LabelSet) -> Self {
        let labels = route.group_labels(labels);
        Self {
            key: route.group_key(&labels),
            labels,
            route,
        }
    }
}

#[derive(Clone)]
pub(super) struct Matches {
    pub(super) targets: Vec<Target>,
    pub(super) receivers: Arc<[String]>,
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
            .map(|route| Target::new(route, labels))
            .collect();
        Self { targets, receivers }
    }
}

/// Keep the matched routes attached to the exact alerts admitted for publication.
pub(crate) struct Batch<T>(pub(super) Vec<(T, Arc<Matches>)>);

// Preserve input order, including multiple updates for one fingerprint.
struct Lookups<T>(Vec<(T, Option<Arc<Matches>>)>);

impl<T: Borrow<Alert>> Lookups<T> {
    fn finish(self, router: &Router, mut fresh: HashMap<Fingerprint, Arc<Matches>>) -> Batch<T> {
        Batch(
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
                .collect(),
        )
    }
}

impl Batch<Alert> {
    pub(crate) fn fingerprints(&self) -> impl Iterator<Item = Fingerprint> + '_ {
        self.0.iter().map(|(alert, _)| alert.labels.fingerprint())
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

pub(crate) struct Planner {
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

    pub(crate) fn preview(
        &self,
        labels: &LabelSet,
        on_error: impl FnMut(&Route, &crate::selector::EvalError),
    ) -> Vec<Target> {
        self.router
            .find_with(labels, on_error)
            .into_iter()
            .map(|route| Target::new(route, labels))
            .collect()
    }

    pub(crate) fn route<T: Borrow<Alert>>(&self, alerts: impl IntoIterator<Item = T>) -> Batch<T> {
        self.lookups(alerts).finish(&self.router, HashMap::new())
    }

    pub(crate) async fn plan(
        &self,
        alerts: Vec<Alert>,
    ) -> Result<Batch<Alert>, tokio::task::JoinError> {
        let teams = self.router.team_count();
        if alerts.len().saturating_mul(teams) < 2 * TEAM_CHECKS_PER_JOB {
            return Ok(self.route(alerts));
        }
        let lookups = self.lookups(alerts);
        let mut seen = HashSet::new();
        let missing: Vec<_> = lookups
            .0
            .iter()
            .filter(|(alert, hit)| hit.is_none() && seen.insert(alert.labels.fingerprint()))
            .map(|(alert, _)| alert.labels.clone())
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

    // Cache only after all capacity checks have succeeded.
    pub(crate) fn cache_routes(&self, batch: &Batch<Arc<Alert>>, now: DateTime<Utc>) {
        let mut routes = self.routes.write().unwrap();
        for (alert, matches) in &batch.0 {
            // Ended members may carry a partial plan for this delivery only.
            if !alert.is_firing(now) {
                continue;
            }
            routes
                .entry(alert.labels.fingerprint())
                .or_insert_with(|| matches.clone());
        }
    }
}
