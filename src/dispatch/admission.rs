//! Check group capacity before publishing to any live index.
use super::{Batch, Dispatcher, Target};
use crate::alerts::{Alert, Fingerprint};
use chrono::{DateTime, Utc};
use std::collections::HashSet;
use std::sync::Arc;

impl Dispatcher {
    /// At capacity, retain just the branches that still owe a known resolution.
    /// Unknown resolutions (including post-restart replays) and transitions
    /// in the same batch must reach the notifier. Never mutate the route cache.
    pub(crate) fn filter_replays(
        &self,
        batch: &mut Batch<Alert>,
        now: DateTime<Utc>,
        known: impl Fn(Fingerprint) -> bool,
        owes: impl Fn(&str, Fingerprint) -> bool,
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
                .retain(|target| holds(target).is_some() || owes(&target.key, fp));
            !matches.targets.is_empty()
        });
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
}
