//! Route each fingerprint once. Check capacity before publishing to live indexes.
use super::{Deadlines, Dispatcher, Route, Router};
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
pub(super) struct Target {
    pub(super) key: String,
    pub(super) labels: BTreeMap<String, String>,
    pub(super) route: Arc<Route>,
}

#[derive(Clone)]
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

    /// At capacity, retain just the branches that still owe a known resolution.
    /// Unknown resolutions (including post-restart replays) and transitions
    /// in the same batch must reach the notifier. Never mutate the route cache.
    pub(crate) fn filter_replays(
        &self,
        batch: &mut Batch<Alert>,
        now: DateTime<Utc>,
        known: impl Fn(Fingerprint) -> bool,
    ) {
        let live: HashSet<_> = batch
            .0
            .iter()
            .filter(|(a, _)| a.is_firing(now))
            .map(|(a, _)| a.labels.fingerprint())
            .collect();
        batch.0.retain_mut(|(alert, matches)| {
            let fp = alert.labels.fingerprint();
            if live.contains(&fp) {
                return true;
            }
            let known = known(fp);
            let groups = self.state.groups();
            let holds = |target: &Target| {
                groups
                    .get(&target.key)
                    .and_then(|group| group.alerts.get(&fp))
            };
            // A slow group can outlive the post-GC replay window.
            if !known
                && !matches
                    .targets
                    .iter()
                    .filter_map(holds)
                    .any(|a| !a.is_firing(now))
            {
                return true;
            }
            Arc::make_mut(matches)
                .targets
                .retain(|target| holds(target).is_some());
            !matches.targets.is_empty()
        });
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
        let mut batch = self.route(alerts.into_iter().filter_map(|(fp, alert)| {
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
        let routes = self.router.routes_by_id();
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

    // Writers are serialized by the pipeline. Timers can only remove groups
    // between admission and publication, so the projection is an upper bound.
    pub(crate) fn fits_group_limit<T>(&self, batch: &Batch<T>, limit: usize) -> bool {
        if limit == 0 {
            return true;
        }
        let mut keys = HashSet::new();
        for (_, matches) in &batch.0 {
            for target in &matches.targets {
                keys.insert(&target.key);
                if keys.len() > limit {
                    return false;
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
