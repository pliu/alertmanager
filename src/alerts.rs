use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::selector::LabelMap;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum LabelError {
    #[error("label names cannot be empty")]
    EmptyName,
    #[error("at least one label must have a nonempty value")]
    EmptySet,
}

#[derive(Debug, Serialize)]
#[serde(transparent)]
pub struct LabelSet {
    labels: BTreeMap<String, String>,
    #[serde(skip)]
    fingerprint: Fingerprint,
    #[serde(skip)]
    label_map: LabelMap,
}

impl PartialEq for LabelSet {
    fn eq(&self, other: &Self) -> bool {
        self.labels == other.labels
    }
}

impl Eq for LabelSet {}

impl LabelSet {
    pub fn new(mut labels: BTreeMap<String, String>) -> Result<Self, LabelError> {
        labels.retain(|_, value| !value.is_empty());
        if labels.contains_key("") {
            return Err(LabelError::EmptyName);
        }
        if labels.is_empty() {
            return Err(LabelError::EmptySet);
        }

        let mut fingerprint = FNV_OFFSET;
        for (name, value) in &labels {
            for byte in name
                .bytes()
                .chain([0xff])
                .chain(value.bytes())
                .chain([0xff])
            {
                fingerprint = (fingerprint ^ u64::from(byte)).wrapping_mul(FNV_PRIME);
            }
        }
        Ok(Self {
            label_map: LabelMap::new(&labels),
            labels,
            fingerprint: Fingerprint(fingerprint),
        })
    }

    pub fn empty() -> Self {
        let labels = BTreeMap::new();
        Self {
            label_map: LabelMap::new(&labels),
            labels,
            fingerprint: Fingerprint(FNV_OFFSET),
        }
    }

    pub fn get(&self, name: &str) -> &str {
        self.labels.get(name).map_or("", String::as_str)
    }

    pub fn fingerprint(&self) -> Fingerprint {
        self.fingerprint
    }

    pub(crate) fn as_map(&self) -> &BTreeMap<String, String> {
        &self.labels
    }

    pub(crate) fn label_map(&self) -> &LabelMap {
        &self.label_map
    }
}

const FNV_OFFSET: u64 = 14_695_981_039_346_656_037;
const FNV_PRIME: u64 = 1_099_511_628_211;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Fingerprint(pub u64);

impl fmt::Display for Fingerprint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

#[derive(Debug, Clone)]
pub struct Alert {
    pub labels: Arc<LabelSet>,
    pub annotations: BTreeMap<String, String>,
    pub generator_url: String,
    pub starts_at: DateTime<Utc>,
    pub ends_at: DateTime<Utc>,
    pub ends_at_defaulted: bool,
    pub updated_at: DateTime<Utc>,
    pub revision: u64,
}

impl Alert {
    pub fn is_firing(&self, now: DateTime<Utc>) -> bool {
        self.ends_at > now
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

impl AlertStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn put(&self, mut alert: Alert, now: DateTime<Utc>) -> Arc<Alert> {
        let fingerprint = alert.labels.fingerprint();
        let mut state = self.state.lock().expect("alert store lock poisoned");
        if let Some(existing) = state.alerts.get(&fingerprint).filter(|a| a.is_firing(now)) {
            alert.starts_at = alert.starts_at.min(existing.starts_at);
            if alert.is_firing(now) && !existing.ends_at_defaulted {
                alert.ends_at = alert.ends_at.max(existing.ends_at);
            }
        }
        state.revision = state
            .revision
            .checked_add(1)
            .expect("alert revisions exhausted");
        alert.revision = state.revision;
        alert.updated_at = now;

        let alert = Arc::new(alert);
        state.alerts.insert(fingerprint, Arc::clone(&alert));
        alert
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

    pub fn collect_garbage(&self, now: DateTime<Utc>) -> Vec<Arc<Alert>> {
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
    use std::sync::Barrier;
    use std::thread;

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
            updated_at: DateTime::UNIX_EPOCH,
            revision: 0,
        }
    }

    #[test]
    fn merges_alerts_using_the_fixed_now_and_incoming_metadata() {
        // (existing end, existing default, new start, new end, merged start, merged end)
        let cases = [
            (0, false, -10, 20, -10, 20),
            (-1, false, -10, 0, -10, 0),
            (30, false, -10, 20, -20, 30),
            (20, false, -30, 30, -30, 30),
            (30, true, -10, 20, -20, 20),
            (30, false, -10, 0, -20, 0),
        ];
        for (old_end, old_defaulted, new_start, new_end, merged_start, merged_end) in cases {
            let store = AlertStore::new();
            let mut existing = alert("DiskFull", -20, old_end, old_defaulted);
            existing.annotations = labels(&[("old", "value")]);
            existing.generator_url = "old".into();
            let existing_time = now() - TimeDelta::seconds(2);
            let existing = store.put(existing, existing_time);
            assert_eq!(existing.updated_at, existing_time);

            let mut incoming = alert("DiskFull", new_start, new_end, !old_defaulted);
            incoming.annotations = labels(&[("new", "value")]);
            incoming.generator_url = "new".into();
            let merged = store.put(incoming.clone(), now());
            assert_eq!(merged.starts_at, now() + TimeDelta::seconds(merged_start));
            assert_eq!(merged.ends_at, now() + TimeDelta::seconds(merged_end));
            assert_eq!(merged.ends_at_defaulted, incoming.ends_at_defaulted);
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

    #[test]
    fn concurrent_writes_receive_distinct_revisions() {
        const WRITERS: usize = 8;
        const UPDATES: usize = 50;

        let store = AlertStore::new();
        let incoming = alert("Shared", -10, 10, false);
        let barrier = Barrier::new(WRITERS);
        let revisions = thread::scope(|scope| {
            let threads: Vec<_> = (0..WRITERS)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        (0..UPDATES)
                            .map(|_| store.put(incoming.clone(), now()).revision)
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            threads
                .into_iter()
                .flat_map(|thread| thread.join().unwrap())
                .collect::<HashSet<_>>()
        });

        assert_eq!(revisions.len(), WRITERS * UPDATES);
        let stored = store.get(incoming.labels.fingerprint()).unwrap();
        assert_eq!(Some(&stored.revision), revisions.iter().max());
    }
}
