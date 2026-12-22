//! Incremental label matching. A sequence identifies an immutable selector.
//! Time windows are checked again on every read, even for a cached match.
use super::{SilenceState, state};
use crate::alerts::{Fingerprint, LabelSet};
use crate::selector::{Selector, SelectorCache};
use crate::selector_diagnostics::{Reporter, SelectorKind};
use crate::store::{Silence, SilenceStore};
use crate::team::Scope;
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

#[derive(Default)]
pub(super) struct MatchCache {
    revision: Option<u64>,
    pub(super) teams: HashMap<Scope, TeamCache>,
    expired: BTreeMap<Scope, i64>,
    expired_through: Option<DateTime<Utc>>,
    next_expiry: Option<DateTime<Utc>>,
}

type MatchesByAlert = Mutex<HashMap<Fingerprint, Arc<Mutex<AlertMatches>>>>;

#[derive(Default)]
pub(super) struct TeamCache {
    pub(super) latest_sequence: u64,
    by_id: HashMap<Uuid, u64>,
    silences: BTreeMap<u64, CompiledSilence>,
    pub(super) alerts: Arc<MatchesByAlert>,
}

struct CompiledSilence {
    record: Arc<Silence>,
    selector: Option<Arc<Selector>>,
}

#[derive(Default)]
pub(super) struct AlertMatches {
    pub(super) checked_through: u64,
    pub(super) matching: Vec<u64>,
}

impl MatchCache {
    // Use the same records as suppression, including expired owners without
    // retaining their selectors or alert match caches.
    pub(super) fn counts(&self, now: DateTime<Utc>) -> BTreeMap<Scope, [i64; 3]> {
        let mut counts = BTreeMap::new();
        for (team, expired) in &self.expired {
            counts.entry(team.clone()).or_insert([0; 3])[SilenceState::Expired as usize] = *expired;
        }
        for (team, cache) in &self.teams {
            let totals = counts.entry(team.clone()).or_insert([0; 3]);
            for silence in cache.silences.values() {
                totals[state(&silence.record, now) as usize] += 1;
            }
        }
        counts
    }

    pub(super) fn valid(&self, revision: u64, now: DateTime<Utc>) -> bool {
        self.revision == Some(revision)
            && self.expired_through.is_none_or(|end| now >= end)
            && self.next_expiry.is_none_or(|end| now < end)
    }

    pub(super) fn refresh(
        &self,
        store: &dyn SilenceStore,
        selectors: &SelectorCache,
        revision: u64,
        now: DateTime<Utc>,
    ) -> Self {
        let mut next = Self {
            revision: Some(revision),
            ..Self::default()
        };
        for record in store.silences() {
            if record.ends_at <= now {
                *next.expired.entry(record.team.clone()).or_default() += 1;
                next.expired_through = next.expired_through.max(Some(record.ends_at));
                continue;
            }
            next.next_expiry = Some(
                next.next_expiry
                    .map_or(record.ends_at, |end| end.min(record.ends_at)),
            );
            let previous = self.teams.get(&record.team);
            let team = next.teams.entry(record.team.clone()).or_insert_with(|| {
                // Reuse incremental matches for this owner only. Dropping the last
                // live silence also releases the entire per-team alert cache.
                previous.map_or_else(TeamCache::default, |old| TeamCache {
                    latest_sequence: old.latest_sequence,
                    alerts: old.alerts.clone(),
                    ..TeamCache::default()
                })
            });
            let id = record.id;
            let existing = previous.and_then(|old| {
                let &seq = old.by_id.get(&id)?;
                let compiled = &old.silences[&seq];
                (compiled.record.selector == record.selector)
                    .then(|| (seq, compiled.selector.clone()))
            });
            let (sequence, selector) = existing.unwrap_or_else(|| {
                let selector = selectors.compile(&record.selector).map_err(|error| {
                    tracing::error!(kind = "silence", %id, %error, "stored silence selector failed to compile");
                }).ok();
                team.latest_sequence += 1;
                (team.latest_sequence, selector)
            });
            team.by_id.insert(id, sequence);
            team.silences
                .insert(sequence, CompiledSilence { record, selector });
        }
        next
    }
}

impl TeamCache {
    pub(super) fn matches(
        &self,
        alert: &mut AlertMatches,
        labels: &LabelSet,
        now: DateTime<Utc>,
        reporter: &Reporter,
    ) -> Vec<Uuid> {
        use std::ops::Bound::{Excluded, Unbounded};
        let mut map = None;
        for (&sequence, silence) in self
            .silences
            .range((Excluded(alert.checked_through), Unbounded))
        {
            let Some(selector) = &silence.selector else {
                continue;
            };
            match selector.matches_map(map.get_or_insert_with(|| labels.label_map())) {
                Ok(true) => alert.matching.push(sequence),
                Ok(false) => {}
                Err(error) => reporter.report(
                    SelectorKind::Silence,
                    &silence.record.id.to_string(),
                    &error,
                ),
            }
        }
        alert.checked_through = self.latest_sequence;

        let mut active = Vec::new();
        alert.matching.retain(|sequence| {
            let Some(silence) = self.silences.get(sequence) else {
                return false;
            };
            if state(&silence.record, now) == SilenceState::Active {
                active.push(silence.record.id);
            }
            true
        });
        active.sort_unstable();
        active
    }
}
