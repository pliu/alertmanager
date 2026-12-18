//! Check group capacity before publishing to any live index.
use super::{Batch, Dispatcher, Target};
use crate::alerts::{Alert, Fingerprint};
use chrono::{DateTime, Utc};
use std::collections::HashSet;
use std::sync::Arc;

/// Admission needs only a settled view of outstanding group resolutions.
#[async_trait::async_trait]
pub(crate) trait ResolutionHistory: Sync {
    type Error;
    async fn settle(&self) -> Result<(), Self::Error>;
    fn owes(&self, key: &str, member: Fingerprint, now: DateTime<Utc>) -> bool;
}

/// Publication requires a plan admitted against this dispatcher. Storing
/// alerts and updating indexes happen together under the caller's write lock.
pub(crate) struct Admitted<'a> {
    dispatcher: &'a Dispatcher,
    batch: Batch<Alert>,
    now: DateTime<Utc>,
}

impl Admitted<'_> {
    pub(crate) fn publish(self, put: impl FnMut(Alert) -> Arc<Alert>) {
        self.dispatcher.publish_at(self.batch.store(put), self.now);
    }
}

impl Dispatcher {
    pub(crate) async fn plan(
        &self,
        alerts: Vec<Alert>,
    ) -> Result<Batch<Alert>, tokio::task::JoinError> {
        self.planner.plan(alerts).await
    }

    pub(crate) async fn admit<H: ResolutionHistory + ?Sized>(
        &self,
        mut batch: Batch<Alert>,
        limit: usize,
        now: DateTime<Utc>,
        known: impl Fn(Fingerprint) -> bool,
        history: &H,
    ) -> Result<Option<Admitted<'_>>, H::Error> {
        // Even when the batch fits, a settled replay could take the last
        // free slot and displace a firing in the next request.
        if limit != 0 && batch.has_resolutions(now) {
            history.settle().await?;
            self.filter_replays(&mut batch, now, known, |key, fp| history.owes(key, fp, now));
        }
        if !self.fits_group_limit(&batch, limit) {
            return Ok(None);
        }
        Ok(Some(Admitted {
            dispatcher: self,
            batch,
            now,
        }))
    }

    /// With a group limit, retain just the branches that still owe a known resolution.
    /// Unknown resolutions (including post-restart replays) and transitions
    /// in the same batch must reach the notifier. Never mutate the route cache.
    fn filter_replays(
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
    pub(super) fn fits_group_limit<T>(&self, batch: &Batch<T>, limit: usize) -> bool {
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
