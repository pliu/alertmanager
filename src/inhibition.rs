use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock};

use chrono::{DateTime, Utc};

use crate::alerts::{Alert, Fingerprint, LabelSet};
use crate::config::InhibitRule;
use crate::diagnostics::{Reporter, SelectorKind};
use crate::selector::EvalError;

pub struct Inhibitor {
    rules: Vec<IndexedRule>,
}

type SourceIndex = HashMap<Vec<String>, BTreeMap<Fingerprint, Arc<Alert>>>;

struct IndexedRule {
    reporter: Reporter,
    definition: InhibitRule,
    sources: RwLock<SourceIndex>,
}

impl Inhibitor {
    pub fn new(rules: Vec<InhibitRule>) -> Self {
        Self::with_reporter(rules, Reporter::default())
    }

    pub(crate) fn with_reporter(rules: Vec<InhibitRule>, reporter: Reporter) -> Self {
        Self {
            rules: rules
                .into_iter()
                .map(|definition| IndexedRule {
                    reporter: reporter.clone(),
                    definition,
                    sources: RwLock::default(),
                })
                .collect(),
        }
    }

    /// Adds or updates a possible source.
    pub fn observe(&self, alert: &Arc<Alert>) {
        for rule in &self.rules {
            if rule.evaluate(rule.definition.selector.source_matches(&alert.labels)) != Some(true) {
                continue;
            }

            let key = rule.join_key(|(source, _)| alert.labels.get(source));
            let mut sources = rule
                .sources
                .write()
                .expect("inhibition index lock poisoned");
            let bucket = sources.entry(key).or_default();
            let fingerprint = alert.labels.fingerprint();
            if bucket
                .get(&fingerprint)
                .is_none_or(|stored| stored.revision < alert.revision)
            {
                bucket.insert(fingerprint, Arc::clone(alert));
            }
        }
    }

    /// Removes alerts, unless a newer revision has been observed.
    pub fn remove(&self, alerts: &[Arc<Alert>]) {
        for rule in &self.rules {
            let mut sources = rule
                .sources
                .write()
                .expect("inhibition index lock poisoned");
            for alert in alerts {
                let key = rule.join_key(|(source, _)| alert.labels.get(source));
                if let Some(bucket) = sources.get_mut(&key) {
                    let fingerprint = alert.labels.fingerprint();
                    if bucket
                        .get(&fingerprint)
                        .is_some_and(|stored| stored.revision <= alert.revision)
                    {
                        bucket.remove(&fingerprint);
                    }
                    if bucket.is_empty() {
                        sources.remove(&key);
                    }
                }
            }
        }
    }

    /// The source that inhibits this alert, if any.
    pub fn inhibited_by(&self, target: &LabelSet, now: DateTime<Utc>) -> Option<Fingerprint> {
        self.rules
            .iter()
            .find_map(|rule| rule.inhibited_by(target, now))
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

    fn inhibited_by(&self, target: &LabelSet, now: DateTime<Utc>) -> Option<Fingerprint> {
        let selector = &self.definition.selector;
        if self.evaluate(selector.target_matches(target)) != Some(true) {
            return None;
        }

        let key = self.join_key(|(_, label)| target.get(label));
        let sources = self.sources.read().expect("inhibition index lock poisoned");
        let bucket = sources.get(&key)?;
        for (&fingerprint, source) in bucket {
            if source.is_firing(now)
                && fingerprint != target.fingerprint()
                && self.evaluate(selector.residual_matches(&source.labels, target)) == Some(true)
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
