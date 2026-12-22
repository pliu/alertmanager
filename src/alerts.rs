use std::collections::{BTreeMap, HashSet};

use std::sync::{Arc, Mutex};

pub use crate::labels::{Fingerprint, LabelError, LabelSet};
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Alert {
    pub labels: Arc<LabelSet>,
    pub annotations: BTreeMap<String, String>,
    #[serde(rename = "generatorURL")]
    pub generator_url: String,
    #[serde(with = "crate::time::rfc3339_millis")]
    pub starts_at: DateTime<Utc>,
    #[serde(with = "crate::time::rfc3339_millis")]
    pub ends_at: DateTime<Utc>,
    /// Whether the stored deadline came from resolve_timeout.
    #[serde(skip)]
    pub ends_at_defaulted: bool,
    /// This incident followed a locally observed resolution of the same labels.
    #[serde(skip)]
    pub refired: bool,
    /// Shared by every branch holding this revision. A refresh has its own latch.
    #[serde(skip)]
    pub expired: std::sync::OnceLock<()>,
    #[serde(with = "crate::time::rfc3339_millis")]
    pub updated_at: DateTime<Utc>,
    #[serde(skip)]
    pub revision: u64,
}

impl Alert {
    pub(crate) fn from_input(
        labels: BTreeMap<String, String>,
        mut annotations: BTreeMap<String, String>,
        generator_url: String,
        start: Option<DateTime<Utc>>,
        end: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
        resolve_timeout: std::time::Duration,
    ) -> Result<Self, String> {
        let labels = LabelSet::new(labels).map_err(|error| error.to_string())?;
        let starts_at = start.unwrap_or_else(|| end.map_or(now, |end| now.min(end)));
        let ends_at = match end {
            Some(end) => end,
            None => crate::time::checked_add_rfc3339(now, resolve_timeout)
                .map_err(|_| "default endsAt is out of range")?,
        };
        if ends_at < starts_at {
            return Err("endsAt is before startsAt".into());
        }
        annotations.retain(|_, value| !value.is_empty());
        Ok(Alert {
            labels: Arc::new(labels),
            annotations,
            generator_url,
            starts_at,
            ends_at,
            ends_at_defaulted: end.is_none(),
            refired: false,
            expired: Default::default(),
            updated_at: now,
            revision: 0,
        })
    }

    // A refresh can arrive before any branch has flushed the refire.
    // Keep the evidence on every revision of this firing incident.
    pub(crate) fn follows_resolution(&self, previous: &Self, now: DateTime<Utc>) -> bool {
        self.is_firing(now) && (previous.refired || !previous.is_firing(now))
    }

    /// Compare resolutions for one fingerprint. An absent start on a
    /// replay defaults to its end, so retain any earlier known start.
    pub(crate) fn repeats_resolution(&self, previous: &Self, now: DateTime<Utc>) -> bool {
        if self.is_firing(now) || previous.is_firing(now) {
            return false;
        }
        self.ends_at < previous.ends_at
            || (self.ends_at == previous.ends_at
                && self.starts_at >= previous.starts_at
                && self.annotations == previous.annotations
                && self.generator_url == previous.generator_url)
    }

    pub(crate) fn merged_start(&self, previous: &Self, now: DateTime<Utc>) -> DateTime<Utc> {
        if previous.is_firing(now) || (!self.is_firing(now) && self.ends_at == previous.ends_at) {
            self.starts_at.min(previous.starts_at)
        } else {
            self.starts_at
        }
    }

    pub fn is_firing(&self, now: DateTime<Utc>) -> bool {
        // A backwards clock step cannot undo a resolution that was already
        // explicit at registration. A new firing still creates a new revision.
        self.ends_at > now
            && (self.revision == 0 || self.ends_at > self.updated_at)
            && self.expired.get().is_none()
    }
}

#[derive(Debug, Default)]
pub struct AlertStore {
    state: Mutex<StoreState>,
}

#[derive(Debug, Default)]
struct StoreState {
    alerts: BTreeMap<Fingerprint, Arc<Alert>>,
    revision: u64,
}

impl StoreState {
    fn put(&mut self, mut alert: Alert, now: DateTime<Utc>) -> Arc<Alert> {
        let fingerprint = alert.labels.fingerprint();
        if let Some(existing) = self.alerts.get(&fingerprint) {
            if alert.repeats_resolution(existing, now)
                || (!alert.is_firing(now) && alert.ends_at < existing.starts_at)
            {
                return Arc::clone(existing);
            }
            alert.refired = alert.follows_resolution(existing, now);
            alert.starts_at = alert.merged_start(existing, now);
            // Keep the explicit deadline on ties so a subsequent refresh
            // without an end time cannot shorten it.
            if alert.is_firing(now)
                && existing.is_firing(now)
                && !existing.ends_at_defaulted
                && existing.ends_at >= alert.ends_at
            {
                alert.ends_at = existing.ends_at;
                alert.ends_at_defaulted = false;
            }
        }
        self.revision = self
            .revision
            .checked_add(1)
            .expect("alert revisions exhausted");
        alert.revision = self.revision;
        alert.expired = Default::default();
        alert.updated_at = now;

        let alert = Arc::new(alert);
        self.alerts.insert(fingerprint, Arc::clone(&alert));
        alert
    }
}

impl AlertStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Merge in input order under one lock. Carry the caller's metadata for
    /// the final occurrence of each fingerprint through to publication.
    pub(crate) fn put_batch<T>(
        &self,
        batch: Vec<(Alert, T)>,
        now: DateTime<Utc>,
    ) -> Vec<(Arc<Alert>, T)> {
        let mut latest = BTreeMap::new();
        let mut state = self.state.lock().expect("alert store lock poisoned");
        for (alert, metadata) in batch {
            let stored = state.put(alert, now);
            latest.insert(stored.labels.fingerprint(), (stored, metadata));
        }
        drop(state);
        latest.into_values().collect()
    }

    pub fn get(&self, fp: Fingerprint) -> Option<Arc<Alert>> {
        let state = self.state.lock().expect("alert store lock poisoned");
        state.alerts.get(&fp).cloned()
    }

    pub fn firing(&self, now: DateTime<Utc>) -> Vec<Arc<Alert>> {
        let state = self.state.lock().expect("alert store lock poisoned");
        state
            .alerts
            .values()
            .filter(|alert| alert.is_firing(now))
            .cloned()
            .collect()
    }

    pub(crate) fn collect_garbage(&self, now: DateTime<Utc>) -> Vec<Arc<Alert>> {
        let mut state = self.state.lock().expect("alert store lock poisoned");
        let mut resolved = Vec::new();
        state.alerts.retain(|_, alert| {
            let firing = alert.is_firing(now);
            if !firing {
                resolved.push(Arc::clone(alert));
            }
            firing
        });
        resolved
    }

    pub fn fingerprints(&self) -> HashSet<Fingerprint> {
        let state = self.state.lock().expect("alert store lock poisoned");
        state.alerts.keys().copied().collect()
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::LabelSet;

    pub(crate) fn labels(pairs: &[(&str, &str)]) -> LabelSet {
        LabelSet::new(
            pairs
                .iter()
                .map(|&(name, value)| (name.into(), value.into()))
                .collect(),
        )
        .unwrap()
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeDelta;

    use super::*;

    fn labels(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|&(name, value)| (name.into(), value.into()))
            .collect()
    }

    #[test]
    fn normalizes_and_serializes_labels_in_name_order() {
        let labels = LabelSet::new(labels(&[
            ("東京", "east"),
            ("", ""),
            ("unused", ""),
            ("a.label", "value"),
        ]))
        .unwrap();
        assert_eq!(labels.get("東京"), "east");
        assert_eq!(labels.get("unused"), "");
        assert_eq!(labels.get("missing"), "");
        assert_eq!(
            serde_json::to_string(&labels).unwrap(),
            r#"{"a.label":"value","東京":"east"}"#
        );
    }

    #[test]
    fn rejects_empty_label_names_and_sets() {
        assert_eq!(
            LabelSet::new(labels(&[("", "x")])),
            Err(LabelError::EmptyName)
        );
        assert_eq!(
            LabelSet::new(labels(&[("", "")])),
            Err(LabelError::EmptySet)
        );
        assert_eq!(LabelSet::new(BTreeMap::new()), Err(LabelError::EmptySet));
        assert_eq!(serde_json::to_string(&LabelSet::empty()).unwrap(), "{}");
    }

    #[test]
    fn fingerprints_use_sorted_utf8_bytes_and_hex_padding() {
        // Independent FNV-1a reference over alertname FF DiskFull FF zone FF 東京 FF.
        let multi = LabelSet::new(labels(&[("zone", "東京"), ("alertname", "DiskFull")])).unwrap();
        assert_eq!(multi.fingerprint(), Fingerprint(0x50e1_a5e1_76fd_b896));
        let padded = LabelSet::new(labels(&[("alertname", "610")])).unwrap();
        assert_eq!(padded.fingerprint().to_string(), "0ec802a854648a47");
        assert_eq!(
            LabelSet::empty().fingerprint().to_string(),
            "cbf29ce484222325"
        );
    }

    impl AlertStore {
        fn put(&self, alert: Alert, now: DateTime<Utc>) -> Arc<Alert> {
            self.put_batch(vec![(alert, ())], now).pop().unwrap().0
        }
    }

    fn now() -> DateTime<Utc> {
        DateTime::from_timestamp(1_700_000_000, 0).unwrap()
    }

    fn alert(name: &str, start: i64, end: i64, defaulted: bool) -> Alert {
        Alert {
            labels: Arc::new(LabelSet::new(labels(&[("alertname", name)])).unwrap()),
            annotations: BTreeMap::new(),
            generator_url: String::new(),
            starts_at: now() + TimeDelta::seconds(start),
            ends_at: now() + TimeDelta::seconds(end),
            ends_at_defaulted: defaulted,
            refired: false,
            expired: Default::default(),
            updated_at: DateTime::UNIX_EPOCH,
            revision: 0,
        }
    }

    #[test]
    fn batch_merges_in_order_and_returns_last_metadata_per_fingerprint() {
        let store = AlertStore::new();
        let mut final_members = store.put_batch(
            vec![
                (alert("A", -10, 60, false), 0),
                (alert("B", -5, 30, false), 1),
                (alert("A", -3, 10, true), 2),
            ],
            now(),
        );
        final_members.sort_by_key(|(_, index)| *index);
        assert_eq!(final_members.len(), 2);
        assert_eq!(final_members[0].0.revision, 2);
        let (merged, index) = &final_members[1];
        assert_eq!((*index, merged.revision), (2, 3));
        assert_eq!(merged.starts_at, now() - TimeDelta::seconds(10));
        assert_eq!(merged.ends_at, now() + TimeDelta::seconds(60));
    }

    #[test]
    fn only_strictly_older_resolutions_leave_the_live_revision_untouched() {
        let store = AlertStore::new();
        let live = store.put(alert("A", -5, 30, false), now());
        let stale = store.put(alert("A", -20, -6, false), now());
        assert!(Arc::ptr_eq(&live, &stale));
        let boundary = store.put(alert("A", -20, -5, false), now());
        assert!(!boundary.is_firing(now()));
        assert_eq!(boundary.revision, live.revision + 1);
    }

    #[test]
    fn clock_rollback_cannot_revive_an_explicit_resolution() {
        let store = AlertStore::new();
        let ended = store.put(alert("A", -30, 0, false), now());
        let earlier = now() - TimeDelta::seconds(20);
        assert!(!ended.is_firing(earlier));
        assert!(store.firing(earlier).is_empty());
        let fresh = store.put(alert("A", -20, -10, true), earlier);
        assert!(fresh.is_firing(earlier));
        assert_eq!(fresh.starts_at, earlier);
        assert_eq!(fresh.ends_at, earlier + TimeDelta::seconds(10));
        assert!(fresh.ends_at_defaulted);
    }

    #[test]
    fn repeated_end_preserves_revision_but_a_correction_is_visible() {
        let store = AlertStore::new();
        let ended = store.put(alert("A", -10, -1, false), now());
        for replay in [alert("A", -10, -5, false), alert("A", -1, -1, false)] {
            assert!(Arc::ptr_eq(&ended, &store.put(replay, now())));
        }
        let mut corrected = alert("A", -1, -1, false);
        corrected.generator_url = "new".into();
        let changed = store.put(corrected, now());
        assert_eq!(changed.revision, ended.revision + 1);
        assert_eq!(changed.starts_at, ended.starts_at);
        assert_eq!(changed.generator_url, "new");
    }

    #[test]
    fn merges_alerts_using_the_fixed_now_and_incoming_metadata() {
        // Each end is paired with whether it came from resolve_timeout.
        let cases = [
            // Existing end, new start and end, merged start and end.
            ((0, false), -10, (20, true), -10, (20, true)),
            ((-1, false), -10, (0, false), -10, (0, false)),
            ((30, false), -10, (20, true), -20, (30, false)),
            ((30, false), -10, (20, false), -20, (30, false)),
            ((20, false), -30, (30, true), -30, (30, true)),
            ((20, false), -30, (30, false), -30, (30, false)),
            ((30, true), -10, (20, false), -20, (20, false)),
            ((30, true), -10, (20, true), -20, (20, true)),
            ((30, false), -10, (0, false), -20, (0, false)),
        ];
        for (
            (old_end, old_defaulted),
            new_start,
            (new_end, defaulted),
            merged_start,
            (merged_end, merged_defaulted),
        ) in cases
        {
            let store = AlertStore::new();
            let mut existing = alert("DiskFull", -20, old_end, old_defaulted);
            existing.annotations = labels(&[("old", "value")]);
            existing.generator_url = "old".into();
            let existing_time = now() - TimeDelta::seconds(2);
            let existing = store.put(existing, existing_time);
            assert_eq!(existing.updated_at, existing_time);

            let mut incoming = alert("DiskFull", new_start, new_end, defaulted);
            incoming.annotations = labels(&[("new", "value")]);
            incoming.generator_url = "new".into();
            let merged = store.put(incoming.clone(), now());
            assert_eq!(merged.starts_at, now() + TimeDelta::seconds(merged_start));
            assert_eq!(merged.ends_at, now() + TimeDelta::seconds(merged_end));
            assert_eq!(merged.ends_at_defaulted, merged_defaulted);
            assert_eq!(merged.annotations, incoming.annotations);
            assert_eq!(merged.generator_url, incoming.generator_url);
            assert_eq!(merged.updated_at, now());
            assert!(merged.revision > existing.revision);
            assert!(Arc::ptr_eq(
                &store.get(merged.labels.fingerprint()).unwrap(),
                &merged
            ));
        }
    }

    #[test]
    fn lists_firing_in_fingerprint_order_and_removes_only_resolved_alerts() {
        let store = AlertStore::new();
        let firing_a = alert("A", -10, 10, false);
        let firing_b = alert("B", -10, 1, false);
        let mut expected = [firing_a, firing_b];
        expected.sort_by_key(|alert| alert.labels.fingerprint());
        for alert in expected.iter().rev() {
            store.put(alert.clone(), now());
        }
        let expired = store.put(alert("Expired", -10, -1, false), now());
        let boundary = store.put(alert("Boundary", -10, 0, false), now());
        assert!(!boundary.is_firing(now()));
        assert!(Arc::ptr_eq(
            &store.get(boundary.labels.fingerprint()).unwrap(),
            &boundary
        ));
        assert_eq!(store.fingerprints().len(), 4);
        let expected = expected.map(|alert| alert.labels.fingerprint());
        let firing: Vec<_> = store
            .firing(now())
            .iter()
            .map(|alert| alert.labels.fingerprint())
            .collect();
        assert_eq!(firing, expected);

        let removed: HashSet<_> = store
            .collect_garbage(now())
            .iter()
            .map(|alert| alert.labels.fingerprint())
            .collect();
        assert_eq!(
            removed,
            HashSet::from([expired.labels.fingerprint(), boundary.labels.fingerprint()])
        );
        assert_eq!(store.fingerprints(), HashSet::from(expected));
        assert!(store.collect_garbage(now()).is_empty());
        let reinserted = store.put((*boundary).clone(), now());
        assert!(reinserted.revision > boundary.revision);
    }
}
