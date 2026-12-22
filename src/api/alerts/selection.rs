//! Select members once for full lists, pages and snapshot streams.
use super::{Alert, AlertQuery, AlertState, AlertStatus, Arc, DateTime, Evaluation, HashMap, Utc};
use crate::{
    alerts::Fingerprint,
    dispatch::{GroupView as Group, MatchMap},
};

pub(super) struct Selection<'a> {
    pub(super) group: &'a Group,
    pub(super) members: Vec<&'a Arc<Alert>>,
    pub(super) title: &'a str,
    pub(super) oldest: DateTime<Utc>,
    pub(super) suppression: HashMap<Fingerprint, AlertStatus>,
}

fn title<'a>(group: &'a Group, members: &[&'a Arc<Alert>]) -> &'a str {
    for key in ["alertname", "service", "cluster"] {
        if let Some(value) = group.labels.get(key) {
            return value;
        }
    }
    let mut names = members
        .iter()
        .map(|a| a.labels.get("alertname"))
        .filter(|s| !s.is_empty());
    if let Some(name) = names.next()
        && names.all(|n| n == name)
    {
        return name;
    }
    group
        .labels
        .values()
        .next()
        .map_or("All alerts", String::as_str)
}

fn contains<'a>(mut fields: impl Iterator<Item = (&'a str, &'a str)>, search: &str) -> bool {
    fields.any(|(key, value)| format!("{key}={value}").to_lowercase().contains(search))
}

impl Selection<'_> {
    pub(super) fn status(&self, alert: &Alert) -> AlertStatus {
        self.suppression
            .get(&alert.labels.fingerprint())
            .cloned()
            .unwrap_or_else(AlertStatus::active)
    }
}

pub(super) async fn select<'a>(
    query: &AlertQuery,
    groups: &'a [Group],
    matches: &MatchMap,
    evaluation: &Evaluation<'_>,
) -> Vec<Selection<'a>> {
    let page = &query.page;
    let now = evaluation.now();
    let mut selections = Vec::new();
    let mut common = HashMap::new();
    let mut scanned = 0usize;
    for group in groups {
        let scope = group.route.scope();
        let route = scope.qualify(&group.route.name);
        let search = &page.search;
        let all = search.is_empty()
            || route.to_lowercase().contains(search)
            || contains(
                group
                    .labels
                    .iter()
                    .chain(&group.route.receivers)
                    .map(|(k, v)| (k.as_str(), v.as_str())),
                search,
            );
        let muted = group.route.muted_by_time(now);
        let mut members = Vec::new();
        let mut suppression = HashMap::new();
        let mut oldest = DateTime::<Utc>::MAX_UTC;
        for alert in &group.alerts {
            scanned += 1;
            if scanned.is_multiple_of(128) {
                tokio::task::yield_now().await;
            }
            let fp = alert.labels.fingerprint();
            if !alert.is_firing(now) {
                continue;
            }
            if !all
                && !contains(alert.labels.iter(), search)
                && !contains(
                    alert
                        .annotations
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.as_str())),
                    search,
                )
                && !fp.to_string().contains(search)
            {
                continue;
            }
            // Only multi-route fingerprints need a cache. Never build wire
            // fields for an alert before its page has been selected.
            let Some(plan) = matches.get(&fp) else {
                continue;
            };
            let evaluate = || {
                query
                    .matches_labels(&alert.labels)
                    .then(|| evaluation.alert(&alert.labels))
            };
            let single;
            let common = if plan.has_multiple_targets() {
                common.entry(fp).or_insert_with(evaluate).as_ref()
            } else {
                single = evaluate();
                single.as_ref()
            };
            let Some(common) = common else { continue };
            let causes = common.causes(std::iter::once(scope.clone()));
            let status = AlertStatus::new(causes, &muted);
            if !status.included(query) {
                continue;
            }
            if status.state == AlertState::Suppressed {
                suppression.insert(fp, status);
            }
            oldest = oldest.min(alert.starts_at);
            members.push(alert);
        }
        if members.is_empty() || (!query.muted && suppression.len() == members.len()) {
            continue;
        }
        selections.push(Selection {
            group,
            title: title(group, &members),
            members,
            oldest,
            suppression,
        });
    }
    selections
}
