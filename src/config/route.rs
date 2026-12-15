use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use serde::{Serialize, Serializer};

use super::{Scope, TeamId, TimeInterval, Validation, serialize_duration, yaml::Node};
use crate::selector::Selector;

#[derive(Clone, Debug, Serialize)]
pub struct RouteOptions {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub receiver: String,
    pub group_by: GroupBy,
    #[serde(serialize_with = "serialize_duration")]
    pub group_wait: Duration,
    #[serde(serialize_with = "serialize_duration")]
    pub group_interval: Duration,
    #[serde(serialize_with = "serialize_duration")]
    pub repeat_interval: Duration,
}

#[derive(Debug, Default)]
pub struct RouteConfig {
    pub selector: Option<Selector>,
    pub continue_matching: bool,
    pub options: RouteOptions,
    pub mute_time_intervals: Vec<TimeInterval>,
    pub active_time_intervals: Vec<TimeInterval>,
    pub routes: Vec<RouteConfig>,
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
            receiver: String::new(),
            group_by: GroupBy::Labels(BTreeSet::new()),
            group_wait: Duration::from_secs(30),
            group_interval: Duration::from_secs(300),
            repeat_interval: Duration::from_secs(14_400),
        }
    }
}

pub(super) fn compile_tree(
    node: &Node<'_>,
    receivers: &BTreeSet<String>,
    intervals: &BTreeMap<String, TimeInterval>,
    scope: Option<Scope<'_>>,
    validation: &mut Validation,
) -> RouteConfig {
    let mut compiler = Compiler {
        scope,
        receivers,
        intervals,
        used_receivers: BTreeSet::new(),
        validation,
    };
    let route = compiler.route(node, &RouteConfig::default(), true);
    if scope.is_some() {
        return route;
    }
    for name in receivers.difference(&compiler.used_receivers) {
        compiler
            .validation
            .warnings
            .push(format!("unused receiver {name:?}"));
    }
    route
}

pub(super) fn compile_team(
    node: &Node<'_>,
    id: &TeamId,
    receivers: &BTreeSet<String>,
    parent: &RouteConfig,
    intervals: &BTreeMap<String, TimeInterval>,
    validation: &mut Validation,
) -> RouteConfig {
    let mut compiler = Compiler {
        scope: Some(Scope::Team(id)),
        receivers,
        intervals,
        used_receivers: BTreeSet::new(),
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
    scope: Option<Scope<'a>>,
    receivers: &'a BTreeSet<String>,
    intervals: &'a BTreeMap<String, TimeInterval>,
    used_receivers: BTreeSet<String>,
    validation: &'a mut Validation,
}

impl Compiler<'_> {
    fn route(&mut self, node: &Node<'_>, parent: &RouteConfig, root: bool) -> RouteConfig {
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
            match self.scope {
                Some(Scope::Team(_)) => {
                    if node.get("receiver").is_some() {
                        self.validation.problem(
                            node.field("receiver"),
                            "team roots cannot specify a receiver",
                        );
                    }
                }
                other => {
                    self.validation.required(node, "receiver");
                    if other.is_some() && node.get("routes").is_some() {
                        self.validation
                            .problem(node.field("routes"), "put routing branches in team files");
                    }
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
        let receiver = if root && matches!(self.scope, Some(Scope::Team(_))) {
            String::new()
        } else if let Some(scope) = self.scope {
            match node.text("receiver") {
                Some(name) => scope.resolve(name, self.receivers).unwrap_or_else(|msg| {
                    self.validation.problem(node.field("receiver"), msg);
                    String::new()
                }),
                None => {
                    if !root && parent.receiver.is_empty() {
                        self.validation.required(node, "receiver");
                    }
                    parent.receiver.clone()
                }
            }
        } else if let Some(receiver) = node.text("receiver") {
            if self.receivers.contains(receiver) {
                self.used_receivers.insert(receiver.to_owned());
            } else {
                self.validation
                    .problem(node.field("receiver"), "undefined receiver");
            }
            receiver.to_owned()
        } else {
            parent.receiver.clone()
        };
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
            selector,
            continue_matching: node.boolean("continue", false),
            options: RouteOptions {
                receiver,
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
            .map(|child| self.route(child, &route, false))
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
        node.list(key)
            .into_iter()
            .filter_map(|entry| {
                let name = entry.string()?;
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
            #[serde(flatten)]
            options: &'a RouteOptions,
            #[serde(flatten)]
            child: Option<Child<'a>>,
            routes: &'a [RouteConfig],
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
