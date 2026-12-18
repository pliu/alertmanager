use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock};

use chrono::{DateTime, Utc};

use crate::alerts::{Alert, Fingerprint, LabelSet};
use crate::config::InhibitRule;
use crate::selector::EvalError;
use crate::selector_diagnostics::{Reporter, SelectorKind};

type Bucket = BTreeMap<Fingerprint, Arc<Alert>>;
type SourceIndex = HashMap<Vec<String>, Arc<Bucket>>;

pub struct Inhibitor {
    rules: Arc<[IndexedRule]>,
    sources: RwLock<Arc<[Arc<SourceIndex>]>>,
}

/// Readers pin a complete batch without retaining a lock across evaluation or I/O.
#[derive(Clone, Default)]
pub struct Snapshot {
    rules: Arc<[IndexedRule]>,
    sources: Arc<[Arc<SourceIndex>]>,
}

pub(crate) struct Edits<'a>(Vec<(usize, Vec<String>, &'a Arc<Alert>, bool)>);

struct IndexedRule {
    reporter: Reporter,
    definition: InhibitRule,
}

impl Inhibitor {
    #[cfg(test)]
    pub(crate) fn new(rules: Vec<InhibitRule>) -> Self {
        Self::with_reporter(rules, Reporter::default())
    }

    pub(crate) fn with_reporter(rules: Vec<InhibitRule>, reporter: Reporter) -> Self {
        Self {
            sources: RwLock::new(rules.iter().map(|_| Arc::default()).collect()),
            rules: rules
                .into_iter()
                .map(|definition| IndexedRule {
                    reporter: reporter.clone(),
                    definition,
                })
                .collect(),
        }
    }

    pub(crate) fn snapshot(&self) -> Snapshot {
        Snapshot {
            rules: self.rules.clone(),
            sources: self
                .sources
                .read()
                .expect("inhibition index lock poisoned")
                .clone(),
        }
    }

    #[cfg(test)]
    pub(crate) fn observe(&self, alert: &Arc<Alert>) {
        self.apply(self.prepare([(alert, true)]));
    }

    pub fn remove(&self, alerts: &[Arc<Alert>]) {
        self.apply(self.prepare(alerts.iter().map(|a| (a, false))));
    }

    #[cfg(test)]
    pub(crate) fn publish<'a>(
        &self,
        alerts: impl Iterator<Item = &'a Arc<Alert>>,
        now: DateTime<Utc>,
    ) {
        self.apply(self.prepare(alerts.map(|a| (a, a.is_firing(now)))));
    }

    pub(crate) fn prepare<'a>(
        &self,
        changes: impl IntoIterator<Item = (&'a Arc<Alert>, bool)>,
    ) -> Edits<'a> {
        if self.rules.is_empty() {
            return Edits(Vec::new());
        }
        // Evaluate CEL before taking the write lock. Only overlapping readers
        // force copies, and untouched rules and buckets stay shared.
        let mut edits = Vec::new();
        for (alert, firing) in changes {
            for (index, rule) in self.rules.iter().enumerate() {
                if firing
                    && rule.evaluate(rule.definition.selector.source_matches(&alert.labels))
                        != Some(true)
                {
                    continue;
                }
                let key = rule.join_key(|(source, _)| alert.labels.get(source));
                edits.push((index, key, alert, firing));
            }
        }
        Edits(edits)
    }

    pub(crate) fn apply(&self, Edits(edits): Edits<'_>) {
        if edits.is_empty() {
            return;
        }
        let mut sources = self
            .sources
            .write()
            .expect("inhibition index lock poisoned");
        let indexes = Arc::make_mut(&mut sources);
        for (index, key, alert, firing) in edits {
            let fp = alert.labels.fingerprint();
            let sources = &mut indexes[index];
            let current = sources.get(&key).and_then(|bucket| bucket.get(&fp));
            if firing {
                if current.is_none_or(|old| old.revision < alert.revision) {
                    let bucket = Arc::make_mut(sources).entry(key).or_default();
                    Arc::make_mut(bucket).insert(fp, alert.clone());
                }
            } else if current.is_some_and(|old| old.revision <= alert.revision) {
                let sources = Arc::make_mut(sources);
                let bucket = Arc::make_mut(sources.get_mut(&key).unwrap());
                bucket.remove(&fp);
                if bucket.is_empty() {
                    sources.remove(&key);
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn inhibited_by(
        &self,
        target: &LabelSet,
        now: DateTime<Utc>,
    ) -> Option<Fingerprint> {
        self.snapshot().inhibited_by(target, now)
    }
}

impl Snapshot {
    pub(crate) fn inhibited_by(
        &self,
        target: &LabelSet,
        now: DateTime<Utc>,
    ) -> Option<Fingerprint> {
        self.rules
            .iter()
            .zip(self.sources.iter())
            .find_map(|(rule, sources)| rule.inhibited_by(sources, target, now))
    }
}

impl IndexedRule {
    fn join_key<'a>(&self, label_value: impl FnMut(&(String, String)) -> &'a str) -> Vec<String> {
        self.definition
            .selector
            .join_labels()
            .iter()
            .map(label_value)
            .map(str::to_owned)
            .collect()
    }

    fn evaluate(&self, result: Result<bool, EvalError>) -> Option<bool> {
        result
            .inspect_err(|error| {
                self.reporter
                    .report(SelectorKind::InhibitRule, &self.definition.name, error);
            })
            .ok()
    }

    fn inhibited_by(
        &self,
        sources: &SourceIndex,
        target: &LabelSet,
        now: DateTime<Utc>,
    ) -> Option<Fingerprint> {
        let selector = &self.definition.selector;
        if self.evaluate(selector.target_matches(target)) != Some(true) {
            return None;
        }

        let key = self.join_key(|(_, label)| target.get(label));
        let bucket = sources.get(&key)?;
        for (&fingerprint, source) in bucket.iter() {
            if source.is_firing(now)
                && fingerprint != target.fingerprint()
                && self.evaluate(selector.matches(&source.labels, target)) == Some(true)
                && self.evaluate(selector.matches(target, &source.labels)) == Some(false)
            {
                return Some(fingerprint);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests;
