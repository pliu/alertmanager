//! Incremental label matching. A sequence identifies an immutable selector.
//! Time windows are checked again on every read, even for a cached match.
use super::{SilenceState, state};
use crate::alerts::LabelSet;
use crate::diagnostics::{Reporter, SelectorKind};
use crate::selector::{Selector, SelectorCache};
use crate::store::{Silence, SilenceStore};
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Default)]
pub(super) struct MatchCache {
    revision: Option<u64>,
    pub(super) latest_sequence: u64,
    by_id: HashMap<Uuid, u64>,
    pub(super) silences: BTreeMap<u64, CompiledSilence>,
    expired_through: Option<DateTime<Utc>>,
    next_expiry: Option<DateTime<Utc>>,
}

pub(super) struct CompiledSilence {
    record: Arc<Silence>,
    selector: Option<Arc<Selector>>,
}

#[derive(Default)]
pub(super) struct AlertMatches {
    pub(super) checked_through: u64,
    pub(super) matching: Vec<u64>,
}

impl MatchCache {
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
            latest_sequence: self.latest_sequence,
            ..Self::default()
        };
        for record in store.silences() {
            if record.ends_at <= now {
                next.expired_through = next.expired_through.max(Some(record.ends_at));
                continue;
            }
            next.next_expiry = Some(
                next.next_expiry
                    .map_or(record.ends_at, |end| end.min(record.ends_at)),
            );
            let id = record.id;
            let existing = self
                .by_id
                .get(&id)
                .filter(|seq| self.silences[seq].record.selector == record.selector);
            let (sequence, selector) = if let Some(&sequence) = existing {
                (sequence, self.silences[&sequence].selector.clone())
            } else {
                let selector = selectors.compile(&record.selector).map_err(|error| {
                    tracing::error!(kind = "silence", %id, %error, "stored silence selector failed to compile");
                }).ok();
                next.latest_sequence += 1;
                (next.latest_sequence, selector)
            };
            next.by_id.insert(id, sequence);
            next.silences
                .insert(sequence, CompiledSilence { record, selector });
        }
        next
    }

    pub(super) fn matches(
        &self,
        alert: &mut AlertMatches,
        labels: &LabelSet,
        now: DateTime<Utc>,
        reporter: &Reporter,
    ) -> Vec<Uuid> {
        use std::ops::Bound::{Excluded, Unbounded};
        for (&sequence, silence) in self
            .silences
            .range((Excluded(alert.checked_through), Unbounded))
        {
            let Some(selector) = &silence.selector else {
                continue;
            };
            match selector.matches(labels) {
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
