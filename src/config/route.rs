use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use serde::{Serialize, Serializer};

use super::{TeamId, TimeInterval, Validation, serialize_duration, yaml::Node};
use crate::{alerts::LabelSet, selector::Selector};

/// Grouping and timing settings that child routes can inherit.
#[derive(Clone, Debug, Serialize)]
pub struct RouteOptions {
    pub group_by: GroupBy,
    #[serde(serialize_with = "serialize_duration")]
    pub group_wait: Duration,
    #[serde(serialize_with = "serialize_duration")]
    pub group_interval: Duration,
    #[serde(serialize_with = "serialize_duration")]
    pub repeat_interval: Duration,
}

/// A team root supplies inherited defaults and cannot be a group destination.
#[derive(Debug, Serialize)]
pub struct TeamRoot {
    pub name: String,
    #[serde(flatten)]
    pub options: RouteOptions,
    pub routes: Vec<Arc<RouteConfig>>,
}

impl std::ops::Deref for TeamRoot {
    type Target = RouteOptions;
    fn deref(&self) -> &Self::Target {
        &self.options
    }
}

impl TeamRoot {
    pub(crate) fn visit<'a>(&'a self, visit: &mut impl FnMut(&'a Arc<RouteConfig>)) {
        for branch in &self.routes {
            branch.visit(visit);
        }
    }
}

/// A deliverable branch or the general fallback, shared across all consumers.
#[derive(Clone, Debug, Default)]
pub struct RouteConfig {
    pub team: Option<TeamId>,
    pub id: String,
    pub name: String,
    pub receivers: BTreeMap<String, String>,
    pub selector: Option<Selector>,
    pub continue_matching: bool,
    pub options: RouteOptions,
    pub mute_time_intervals: Vec<TimeInterval>,
    pub active_time_intervals: Vec<TimeInterval>,
    pub routes: Vec<Arc<RouteConfig>>,
}

impl RouteConfig {
    pub fn root_id(team: Option<&TeamId>) -> String {
        match team {
            Some(team) => format!("team/{team}/{{}}"),
            None => super::Scope::Shared.qualify("{}"),
        }
    }

    pub(crate) fn into_fallback(mut self) -> Arc<Self> {
        self.assign_ids(Self::root_id(None), None);
        Arc::new(self)
    }

    pub(crate) fn into_team(mut self, team: &TeamId) -> Arc<TeamRoot> {
        self.assign_ids(Self::root_id(Some(team)), Some(team));
        Arc::new(TeamRoot {
            name: self.name,
            options: self.options,
            routes: self.routes,
        })
    }

    fn assign_ids(&mut self, id: String, team: Option<&TeamId>) {
        self.team = team.cloned();
        self.id = id;
        let mut siblings = BTreeMap::new();
        for child in &mut self.routes {
            let source = child.selector.as_ref().map_or("", Selector::source);
            // A literal closing brace must never terminate a path component.
            let escaped = source.replace('%', "%25").replace('}', "%7D");
            let mut child_id = format!("{}/{{{escaped}}}", self.id);
            let count = siblings.entry(escaped).or_insert(0);
            *count += 1;
            if *count > 1 {
                child_id.push_str(&format!("#{count}"));
            }
            Arc::make_mut(child).assign_ids(child_id, team);
        }
    }

    /// Names of the intervals that mute this route now.
    pub fn muted_by_time(&self, now: chrono::DateTime<chrono::Utc>) -> Vec<String> {
        let mut muted: Vec<_> = self
            .mute_time_intervals
            .iter()
            .filter(|interval| interval.contains(now))
            .map(|interval| interval.name().to_owned())
            .collect();
        if !self
            .active_time_intervals
            .iter()
            .any(|interval| interval.contains(now))
        {
            muted.extend(
                self.active_time_intervals
                    .iter()
                    .map(|interval| interval.name().to_owned()),
            );
        }
        muted
    }

    pub fn group_labels(&self, labels: &LabelSet) -> BTreeMap<String, String> {
        let labels = labels.as_map();
        match &self.group_by {
            GroupBy::All => labels.clone(),
            GroupBy::Labels(names) => names
                .iter()
                .filter_map(|name| labels.get(name).map(|value| (name.clone(), value.clone())))
                .collect(),
        }
    }

    pub fn group_key(&self, group_labels: &BTreeMap<String, String>) -> String {
        let mut key = format!("{}:{{", self.id);
        for (index, (name, value)) in group_labels.iter().enumerate() {
            if index > 0 {
                key.push_str(", ");
            }
            if name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                key.push_str(name);
            } else {
                key.push_str(&serde_json::to_string(name).expect("a string serializes as JSON"));
            }
            key.push('=');
            key.push_str(&serde_json::to_string(value).expect("a string serializes as JSON"));
        }
        key.push('}');
        key
    }

    pub(crate) fn visit<'a>(self: &'a Arc<Self>, visit: &mut impl FnMut(&'a Arc<Self>)) {
        visit(self);
        for child in &self.routes {
            child.visit(visit);
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GroupBy {
    All,
    Labels(BTreeSet<String>),
}

impl std::ops::Deref for RouteConfig {
    type Target = RouteOptions;
    fn deref(&self) -> &Self::Target {
        &self.options
    }
}

impl Default for RouteOptions {
    fn default() -> Self {
        Self {
            group_by: GroupBy::Labels(BTreeSet::new()),
            group_wait: Duration::from_secs(30),
            group_interval: Duration::from_secs(300),
            repeat_interval: Duration::from_secs(14_400),
        }
    }
}

pub(super) fn compile_tree(
    node: &Node<'_>,
    intervals: &BTreeMap<String, TimeInterval>,
    validation: &mut Validation,
) -> RouteConfig {
    if node.get("routes").is_some() {
        validation.problem(node.field("routes"), "put routing branches in team files");
    }
    Compiler {
        names: BTreeSet::new(),
        intervals,
        validation,
    }
    .route(node, &RouteOptions::default(), true)
}

pub(super) fn compile_team(
    node: &Node<'_>,
    parent: &RouteOptions,
    intervals: &BTreeMap<String, TimeInterval>,
    validation: &mut Validation,
) -> RouteConfig {
    let mut compiler = Compiler {
        names: BTreeSet::new(),
        intervals,
        validation,
    };
    let root = compiler.route(node, parent, true);
    if root.routes.is_empty() {
        compiler
            .validation
            .problem(node.field("routes"), "expected at least one team branch");
    }
    root
}

struct Compiler<'a> {
    names: BTreeSet<String>,
    intervals: &'a BTreeMap<String, TimeInterval>,
    validation: &'a mut Validation,
}

impl Compiler<'_> {
    fn route(&mut self, node: &Node<'_>, parent: &RouteOptions, root: bool) -> RouteConfig {
        let name = self
            .validation
            .name(node, None, &mut self.names)
            .unwrap_or_default();
        if name.trim() != name || name.chars().any(char::is_control) || name.contains('/') {
            self.validation.problem(
                node.field("name"),
                "route names cannot contain slashes, control characters or surrounding whitespace",
            );
        }
        if root {
            for field in [
                "selector",
                "continue",
                "mute_time_intervals",
                "active_time_intervals",
            ] {
                if node.get(field).is_some() {
                    self.validation
                        .problem(node.field(field), "field is forbidden on the root route");
                }
            }
        }
        let selector = if !root {
            self.validation
                .required(node, "selector")
                .and_then(|field| match Selector::compile(field.string()?) {
                    Ok(selector) => Some(selector),
                    Err(error) => {
                        self.validation.problem(field.path, error.to_string());
                        None
                    }
                })
        } else {
            None
        };
        let receivers = node
            .get("receivers")
            .and_then(|map| map.decode(self.validation))
            .unwrap_or_default();
        let group_by = self.group_by(node, &parent.group_by);
        let group_wait = self
            .validation
            .duration(node, "group_wait", parent.group_wait, true);
        let group_interval =
            self.validation
                .duration(node, "group_interval", parent.group_interval, false);
        let repeat_interval =
            self.validation
                .duration(node, "repeat_interval", parent.repeat_interval, false);
        if repeat_interval < group_interval {
            self.validation.warnings.push(format!(
                "{}.repeat_interval is shorter than group_interval",
                node.path
            ));
        }
        let mut route = RouteConfig {
            id: String::new(),
            team: None,
            name,
            selector,
            continue_matching: node.boolean("continue", false),
            receivers,
            options: RouteOptions {
                group_by,
                group_wait,
                group_interval,
                repeat_interval,
            },
            mute_time_intervals: self.interval_refs(node, "mute_time_intervals"),
            active_time_intervals: self.interval_refs(node, "active_time_intervals"),
            routes: Vec::new(),
        };
        route.routes = node
            .list("routes")
            .iter()
            .map(|child| Arc::new(self.route(child, &route.options, false)))
            .collect();
        route
    }

    fn group_by(&mut self, node: &Node<'_>, inherited: &GroupBy) -> GroupBy {
        let Some(list) = node.get("group_by") else {
            return inherited.clone();
        };
        let mut labels = BTreeSet::new();
        for entry in list.items() {
            let Some(label) = entry.string() else {
                continue;
            };
            if label.is_empty() {
                self.validation
                    .problem(&entry.path, "label name must not be empty");
            }
            if !labels.insert(label.to_owned()) {
                self.validation
                    .problem(entry.path, "duplicate group_by label");
            }
        }
        if labels.contains("...") {
            if labels.len() > 1 {
                self.validation
                    .problem(list.path, "group_by cannot combine ... with other labels");
            }
            GroupBy::All
        } else {
            GroupBy::Labels(labels)
        }
    }

    fn interval_refs(&mut self, node: &Node<'_>, key: &str) -> Vec<TimeInterval> {
        let mut seen = BTreeSet::new();
        node.list(key)
            .into_iter()
            .filter_map(|entry| {
                let name = entry.string()?;
                if !seen.insert(name) {
                    self.validation
                        .problem(entry.path, "duplicate time interval reference");
                    return None;
                }
                self.intervals.get(name).cloned().or_else(|| {
                    self.validation
                        .problem(entry.path, "undefined time interval");
                    None
                })
            })
            .collect()
    }
}

impl Serialize for GroupBy {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::All => ["..."].serialize(serializer),
            Self::Labels(labels) => labels.serialize(serializer),
        }
    }
}

impl Serialize for RouteConfig {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct View<'a> {
            name: &'a str,
            receivers: &'a BTreeMap<String, String>,
            #[serde(flatten)]
            options: &'a RouteOptions,
            #[serde(flatten)]
            child: Option<Child<'a>>,
            routes: &'a [Arc<RouteConfig>],
        }
        #[derive(Serialize)]
        struct Child<'a> {
            selector: &'a str,
            #[serde(rename = "continue")]
            continue_matching: bool,
            mute_time_intervals: Vec<&'a str>,
            active_time_intervals: Vec<&'a str>,
        }
        View {
            name: &self.name,
            receivers: &self.receivers,
            options: &self.options,
            routes: &self.routes,
            child: self.selector.as_ref().map(|s| Child {
                selector: s.source(),
                continue_matching: self.continue_matching,
                mute_time_intervals: self
                    .mute_time_intervals
                    .iter()
                    .map(TimeInterval::name)
                    .collect(),
                active_time_intervals: self
                    .active_time_intervals
                    .iter()
                    .map(TimeInterval::name)
                    .collect(),
            }),
        }
        .serialize(serializer)
    }
}
