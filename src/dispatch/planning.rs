//! Plan each fingerprint once per batch and cache firing routes.
use super::{Router, Target};
use crate::alerts::{Alert, Fingerprint, LabelSet};
use crate::inhibition::{SourceMatcher, SourcePlan};
use crate::team::Scope;
use chrono::{DateTime, Utc};
use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex, Weak};

// Amortize thread handoff across many team evaluations. Cached alerts do no CEL work.
const CHECKS_PER_JOB: usize = 2048;
static MAX_JOBS: LazyLock<usize> = LazyLock::new(|| {
    std::thread::available_parallelism()
        .map_or(1, usize::from)
        .min(8)
});

fn worker_count(missing: usize, checks: usize, limit: usize) -> usize {
    let work = missing.saturating_mul(checks);
    if work < 2 * CHECKS_PER_JOB {
        return 0;
    }
    (work / CHECKS_PER_JOB).min(missing).min(limit)
}

#[test]
fn large_plans_leave_the_runtime_even_on_one_cpu() {
    assert_eq!(worker_count(4096, 1, 1), 1);
    assert_eq!(worker_count(1, 4096, 8), 1);
    assert_eq!(worker_count(0, 4096, 8), 0);
}

pub(crate) type MatchMap = HashMap<Fingerprint, Arc<Matches>>;

// Reclaim space after a burst, leaving room for growth between cleanups.
fn shrink_if_sparse<K: Eq + std::hash::Hash, V>(cache: &mut HashMap<K, V>) {
    let len = cache.len();
    if cache.capacity() > len.saturating_mul(4) {
        cache.shrink_to(2 * len);
    }
}

// A pool belongs to one planner (one configuration generation). The group
// key includes the route ID. Only cached matches keep a target alive.
#[derive(Default)]
struct Targets(Mutex<HashMap<String, Weak<Target>>>);

impl Targets {
    fn share(&self, target: Target) -> Arc<Target> {
        // All labels already uniquely identify the alert.
        if matches!(target.route.group_by, crate::config::GroupBy::All) {
            return Arc::new(target);
        }
        let mut pool = self.0.lock().unwrap();
        if let Some(existing) = pool.get(&target.key).and_then(Weak::upgrade) {
            return existing;
        }
        let target = Arc::new(target);
        pool.insert(target.key.clone(), Arc::downgrade(&target));
        target
    }
}

pub(crate) struct Matches {
    pub(super) targets: Vec<Arc<Target>>,
    pub(super) sources: SourcePlan,
}

impl Matches {
    pub(crate) fn has_multiple_targets(&self) -> bool {
        self.targets.len() > 1
    }

    fn new(router: &Router, matcher: &SourceMatcher, pool: &Targets, labels: &LabelSet) -> Self {
        let routes = router.find(labels);
        let targets = routes
            .into_iter()
            .map(|route| pool.share(Target::new(route, labels)))
            .collect();
        Self {
            targets,
            sources: matcher.plan(labels),
        }
    }

    // The router visits each team tree once, so its targets are contiguous.
    pub(crate) fn teams(&self) -> impl Iterator<Item = MatchedTeam<'_>> {
        self.targets
            .chunk_by(|a, b| a.route.team == b.route.team)
            .map(|targets| MatchedTeam {
                scope: targets[0].route.scope(),
                targets,
            })
    }
}

pub(crate) struct MatchedTeam<'a> {
    pub scope: Scope,
    targets: &'a [Arc<Target>],
}

impl<'a> MatchedTeam<'a> {
    pub fn receiver_keys(&self) -> impl Iterator<Item = &'a String> + use<'a> {
        self.targets.iter().flat_map(|t| t.route.receivers.keys())
    }
}

/// Keep the matched routes attached to the alerts in input order.
pub(crate) type Batch<T> = Vec<(T, Arc<Matches>)>;

// Preserve input order, including multiple updates for one fingerprint.
struct Lookups<T>(Vec<(T, Option<Arc<Matches>>)>);

impl<T: Borrow<Alert>> Lookups<T> {
    fn finish(self, planner: &Planner, mut fresh: HashMap<Fingerprint, Arc<Matches>>) -> Batch<T> {
        self.0
            .into_iter()
            .map(|(alert, cached)| {
                let matches = cached.unwrap_or_else(|| {
                    let labels = &alert.borrow().labels;
                    fresh
                        .entry(labels.fingerprint())
                        .or_insert_with(|| {
                            Arc::new(Matches::new(
                                &planner.router,
                                &planner.matcher,
                                &planner.pool,
                                labels,
                            ))
                        })
                        .clone()
                });
                (alert, matches)
            })
            .collect()
    }
}

pub(super) struct Planner {
    pub(super) router: Arc<Router>,
    matcher: SourceMatcher,
    pool: Arc<Targets>,
    routes: std::sync::RwLock<HashMap<Fingerprint, Arc<Matches>>>,
}

impl Planner {
    pub(super) fn new(router: Arc<Router>, matcher: SourceMatcher) -> Self {
        Self {
            router,
            matcher,
            pool: Default::default(),
            routes: Default::default(),
        }
    }

    #[cfg(test)]
    pub(super) fn cached_count(&self) -> usize {
        self.routes.read().unwrap().len()
    }

    #[cfg(test)]
    pub(super) fn cache_capacities(&self) -> [usize; 2] {
        let routes = self.routes.read().unwrap().capacity();
        let targets = self.pool.0.lock().unwrap().capacity();
        [routes, targets]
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
        {
            let mut routes = self.routes.write().unwrap();
            routes.retain(|fp, _| existing.contains(fp));
            shrink_if_sparse(&mut routes);
        }
        let mut targets = self.pool.0.lock().unwrap();
        targets.retain(|_, target| target.strong_count() > 0);
        shrink_if_sparse(&mut targets);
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
        self.lookups(alerts).finish(self, HashMap::new())
    }

    pub(super) async fn plan<T: Borrow<Alert>>(
        &self,
        alerts: Vec<T>,
    ) -> Result<Batch<T>, tokio::task::JoinError> {
        let checks = (self.router.team_count() + self.matcher.rule_count()).max(1);
        if alerts.len().saturating_mul(checks) < 2 * CHECKS_PER_JOB {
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
        let jobs = worker_count(missing.len(), checks, *MAX_JOBS);
        if jobs == 0 {
            return Ok(lookups.finish(self, HashMap::new()));
        }

        let chunks = missing.chunks(missing.len().div_ceil(jobs)).map(|chunk| {
            let router = self.router.clone();
            let matcher = self.matcher.clone();
            let pool = self.pool.clone();
            let labels = chunk.to_vec();
            crate::blocking::OPERATIONAL.run(move || {
                labels
                    .into_iter()
                    .map(|labels| {
                        (
                            labels.fingerprint(),
                            Arc::new(Matches::new(&router, &matcher, &pool, &labels)),
                        )
                    })
                    .collect::<Vec<_>>()
            })
        });
        let results = futures_util::future::try_join_all(chunks).await?;
        Ok(lookups.finish(self, results.into_iter().flatten().collect()))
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
