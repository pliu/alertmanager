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

#[derive(Clone)]
pub(crate) struct SourceMatcher(Arc<[IndexedRule]>);

pub(crate) struct SourcePlan(Vec<(usize, Vec<String>)>);

impl SourceMatcher {
    pub(crate) fn rule_count(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn plan(&self, labels: &LabelSet) -> SourcePlan {
        SourcePlan(
            self.0
                .iter()
                .enumerate()
                .filter(|(_, rule)| {
                    rule.evaluate(rule.definition.selector.source_matches(labels)) == Some(true)
                })
                .map(|(index, rule)| (index, rule.join_key(|(source, _)| labels.get(source))))
                .collect(),
        )
    }
}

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

    pub(crate) fn matcher(&self) -> SourceMatcher {
        SourceMatcher(self.rules.clone())
    }

    #[cfg(test)]
    pub(crate) fn observe(&self, alert: &Arc<Alert>) {
        self.apply([(alert, &self.matcher().plan(&alert.labels), true)]);
    }

    #[cfg(test)]
    pub(crate) fn publish<'a>(
        &self,
        alerts: impl Iterator<Item = &'a Arc<Alert>>,
        now: DateTime<Utc>,
    ) {
        let matcher = self.matcher();
        let plans: Vec<_> = alerts.map(|a| (a, matcher.plan(&a.labels))).collect();
        self.apply(plans.iter().map(|(a, p)| (*a, p, a.is_firing(now))));
    }

    #[cfg(test)]
    pub(crate) fn remove(&self, alerts: &[Arc<Alert>]) {
        for alert in alerts {
            self.apply([(alert, &self.matcher().plan(&alert.labels), false)]);
        }
    }

    pub(crate) fn apply<'a>(
        &self,
        changes: impl IntoIterator<Item = (&'a Arc<Alert>, &'a SourcePlan, bool)>,
    ) {
        let mut edits = changes
            .into_iter()
            .flat_map(|(alert, plan, firing)| {
                plan.0
                    .iter()
                    .map(move |(index, key)| (*index, key, alert, firing))
            })
            .peekable();
        if edits.peek().is_none() {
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
            let current = sources.get(key).and_then(|bucket| bucket.get(&fp));
            if firing {
                if current.is_none_or(|old| old.revision < alert.revision) {
                    let bucket = Arc::make_mut(sources).entry(key.clone()).or_default();
                    Arc::make_mut(bucket).insert(fp, alert.clone());
                }
            } else if current.is_some_and(|old| old.revision <= alert.revision) {
                let sources = Arc::make_mut(sources);
                let bucket = Arc::make_mut(sources.get_mut(key).unwrap());
                bucket.remove(&fp);
                if bucket.is_empty() {
                    sources.remove(key);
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
