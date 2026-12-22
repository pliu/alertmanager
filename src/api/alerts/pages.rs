//! Page only after route-specific filtering and sorting. Hold borrowed members
//! until the page is chosen so off-page alerts never need a response model.
use super::*;
use crate::alerts::Fingerprint;
use crate::dispatch::{GroupView as Group, MatchMap};
use serde::Serialize;
use std::collections::BTreeSet;

#[derive(Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub(super) struct Stats {
    groups: usize,
    firing: usize,
    critical: usize,
    nodes: usize,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    teams: BTreeMap<String, Team>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    node_groups: BTreeMap<String, usize>,
}

#[derive(Serialize, Default)]
struct Team {
    firing: usize,
    critical: usize,
    nodes: BTreeMap<String, usize>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Page<T> {
    items: Vec<T>,
    total: usize,
    offset: usize,
    next_offset: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stats: Option<Stats>,
}

pub(super) fn response<T: Serialize>(
    items: Vec<T>,
    total: usize,
    offset: usize,
    stats: Option<Stats>,
) -> Response {
    let end = offset.saturating_add(items.len());
    Json(Page {
        items,
        total,
        offset,
        next_offset: (end < total).then_some(end),
        stats,
    })
    .into_response()
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Summary {
    #[serde(flatten)]
    destination: GroupMatch,
    group_by: crate::config::GroupBy,
    title: String,
    #[serde(with = "crate::time::rfc3339_millis")]
    oldest: DateTime<Utc>,
    levels: BTreeSet<String>,
    alert_count: usize,
    suppressed_count: usize,
    synthetic_count: usize,
    alerts: Vec<AlertView<SharedFields>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    members: Vec<String>,
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    suppression: HashMap<String, AlertStatus>,
}

struct Selection<'a> {
    group: &'a Group,
    members: Vec<&'a Arc<Alert>>,
    title: &'a str,
    oldest: DateTime<Utc>,
    suppressed: usize,
    suppression: HashMap<String, AlertStatus>,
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

fn destination(group: &Group) -> GroupMatch {
    GroupMatch::new(&group.route, group.key.clone(), group.labels.clone())
}

fn sort_by<T>(rows: &mut [T], sort: &str, key: impl Fn(&T) -> (&str, DateTime<Utc>, usize)) {
    if sort.is_empty() {
        return;
    }
    rows.sort_by(|a, b| {
        let (x, y) = (key(a), key(b));
        let order = match sort.trim_start_matches('-') {
            "age" => x.1.cmp(&y.1),
            "count" => y.2.cmp(&x.2),
            _ => x.0.cmp(y.0),
        };
        if sort.starts_with('-') {
            order.reverse()
        } else {
            order
        }
    });
}

pub(super) async fn groups(
    query: &AlertQuery,
    groups: &[Group],
    matches: &MatchMap,
    evaluation: &Evaluation<'_>,
) -> Response {
    let page = &query.page;
    let now = evaluation.now();
    let mut selections = Vec::new();
    let mut stats = Stats::default();
    let mut unique = HashSet::new();
    let mut team_alerts = HashSet::new();
    let mut nodes = HashSet::new();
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
        let mut suppressed = 0;
        let mut suppression = HashMap::new();
        let mut oldest = DateTime::<Utc>::MAX_UTC;
        for alert in &group.alerts {
            scanned += 1;
            if scanned.is_multiple_of(128) {
                tokio::task::yield_now().await;
            }
            let fp = alert.labels.fingerprint();
            if !alert.is_firing(now)
                || !matches.contains_key(&fp)
                || !query.matches_labels(&alert.labels)
            {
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
            let causes = evaluation
                .alert(&alert.labels)
                .causes(std::iter::once(scope.clone()));
            let status = AlertStatus::new(causes, &muted);
            if !status.included(query) {
                continue;
            }
            if status.state == AlertState::Suppressed {
                suppressed += 1;
                if page.ndjson {
                    suppression.insert(fp.to_string(), status);
                }
            }
            oldest = oldest.min(alert.starts_at);
            members.push(alert);
        }
        if members.is_empty() || (!query.muted && suppressed == members.len()) {
            continue;
        }
        nodes.insert(route.clone());
        let mut team = page.overview.then(|| {
            *stats.node_groups.entry(route).or_default() += 1;
            let team = stats.teams.entry(scope.name().to_owned()).or_default();
            *team.nodes.entry(group.route.name.clone()).or_default() += members.len();
            team
        });
        for alert in &members {
            let fp = alert.labels.fingerprint();
            let critical = usize::from(
                alert
                    .labels
                    .get("severity")
                    .eq_ignore_ascii_case("critical"),
            );
            if unique.insert(fp) {
                stats.critical += critical;
            }
            if let Some(team) = team.as_deref_mut()
                && team_alerts.insert((scope.clone(), fp))
            {
                team.firing += 1;
                team.critical += critical;
            }
        }
        selections.push(Selection {
            group,
            title: title(group, &members),
            members,
            oldest,
            suppressed,
            suppression,
        });
    }
    stats.firing = unique.len();
    stats.groups = selections.len();
    stats.nodes = nodes.len();
    let view = |group: &Group, alert: &Arc<Alert>| {
        let causes = evaluation
            .alert(&alert.labels)
            .causes(std::iter::once(group.route.scope()));
        AlertView {
            fields: SharedFields::new(alert, &matches[&alert.labels.fingerprint()], query),
            status: AlertStatus::new(causes, &group.route.muted_by_time(now)),
        }
    };
    if page.individual {
        return individuals(query, &selections, stats, view);
    }
    sort_by(&mut selections, &page.sort, |s| {
        (s.title, s.oldest, s.members.len())
    });
    let mut items = Vec::new();
    for (i, s) in selections.into_iter().enumerate() {
        if !page.contains(i) {
            continue;
        }
        let alerts = s
            .members
            .iter()
            .skip(page.member_offset)
            .take(page.member_limit)
            .map(|a| view(s.group, a))
            .collect();
        items.push(Summary {
            destination: destination(s.group),
            group_by: s.group.route.group_by.clone(),
            title: s.title.to_owned(),
            oldest: s.oldest,
            levels: s
                .members
                .iter()
                .map(|a| a.labels.get("severity"))
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect(),
            suppressed_count: s.suppressed,
            alert_count: s.members.len(),
            synthetic_count: s
                .members
                .iter()
                .filter(|a| a.labels.get("synthetic") == "true")
                .count(),
            alerts,
            members: if page.ndjson {
                s.members
                    .iter()
                    .map(|a| a.labels.fingerprint().to_string())
                    .collect()
            } else {
                Vec::new()
            },
            suppression: s.suppression,
        });
    }
    if page.ndjson {
        return ndjson(items);
    }
    response(items, stats.groups, page.offset, Some(stats))
}

#[derive(Serialize)]
struct Pair {
    group: GroupMatch,
    alert: AlertView<SharedFields>,
}

#[derive(Serialize)]
struct Individual {
    key: String,
    routes: Vec<Pair>,
}

fn individuals(
    query: &AlertQuery,
    selections: &[Selection<'_>],
    stats: Stats,
    view: impl Fn(&Group, &Arc<Alert>) -> AlertView<SharedFields>,
) -> Response {
    let page = &query.page;
    let mut index = HashMap::<Fingerprint, usize>::new();
    let mut rows = Vec::new();
    for s in selections {
        for &alert in &s.members {
            let i = *index.entry(alert.labels.fingerprint()).or_insert_with(|| {
                rows.push((alert, 0usize));
                rows.len() - 1
            });
            rows[i].1 += 1;
        }
    }
    sort_by(&mut rows, &page.sort, |(a, count)| {
        (a.labels.get("alertname"), a.starts_at, *count)
    });
    let offset = if let Some(id) = &page.focus {
        rows.iter()
            .position(|(a, _)| a.labels.fingerprint().to_string() == *id)
            .map_or(rows.len(), |i| {
                if page.limit == Some(1) {
                    i
                } else {
                    i.saturating_sub(1)
                }
            })
    } else {
        page.offset
    };
    index.clear();
    let mut items = Vec::new();
    for (a, _) in rows
        .into_iter()
        .skip(offset)
        .take(page.limit.unwrap_or_default())
    {
        let fp = a.labels.fingerprint();
        index.insert(fp, items.len());
        items.push(Individual {
            key: fp.to_string(),
            routes: Vec::new(),
        });
    }
    for s in selections {
        for alert in &s.members {
            if let Some(i) = index.get(&alert.labels.fingerprint()) {
                items[*i].routes.push(Pair {
                    group: destination(s.group),
                    alert: view(s.group, alert),
                });
            }
        }
    }
    response(items, stats.firing, offset, Some(stats))
}
