use std::{collections::BTreeSet, time::Duration};

use serde::{Serialize, Serializer};

use super::{Validation, serialize_duration, yaml::Node};
use crate::selector::Selector;

#[derive(Debug)]
pub struct RouteConfig {
    pub selector: Option<Selector>,
    pub continue_matching: bool,
    pub receiver: String,
    pub group_by: GroupBy,
    pub group_wait: Duration,
    pub group_interval: Duration,
    pub repeat_interval: Duration,
    pub mute_time_intervals: Vec<String>,
    pub active_time_intervals: Vec<String>,
    pub routes: Vec<RouteConfig>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GroupBy {
    All,
    Labels(BTreeSet<String>),
}

impl Default for RouteConfig {
    fn default() -> Self {
        Self {
            selector: None,
            continue_matching: false,
            receiver: String::new(),
            group_by: GroupBy::Labels(BTreeSet::new()),
            group_wait: Duration::from_secs(30),
            group_interval: Duration::from_secs(300),
            repeat_interval: Duration::from_secs(14_400),
            mute_time_intervals: Vec::new(),
            active_time_intervals: Vec::new(),
            routes: Vec::new(),
        }
    }
}

pub(super) fn compile_tree(
    node: &Node<'_>,
    receivers: &BTreeSet<String>,
    intervals: &BTreeSet<String>,
    validation: &mut Validation,
) -> RouteConfig {
    let mut compiler = Compiler {
        receivers,
        intervals,
        used_receivers: BTreeSet::new(),
        validation,
    };
    let route = compiler.route(node, &RouteConfig::default(), true);
    for name in receivers.difference(&compiler.used_receivers) {
        compiler
            .validation
            .warnings
            .push(format!("unused receiver {name:?}"));
    }
    route
}

struct Compiler<'a> {
    receivers: &'a BTreeSet<String>,
    intervals: &'a BTreeSet<String>,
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
            self.validation.required(node, "receiver");
        }
        let selector =
            if !root {
                self.validation.required(node, "selector").and_then(
                    |field| match Selector::compile(field.value.as_str().unwrap()) {
                        Ok(selector) => Some(selector),
                        Err(error) => {
                            self.validation.problem(field.path, error.to_string());
                            None
                        }
                    },
                )
            } else {
                None
            };
        let receiver = if let Some(receiver) = node.text("receiver") {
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
            receiver,
            group_by,
            group_wait,
            group_interval,
            repeat_interval,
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
            let label = entry.value.as_str().unwrap();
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

    fn interval_refs(&mut self, node: &Node<'_>, key: &str) -> Vec<String> {
        node.list(key)
            .into_iter()
            .map(|entry| {
                let name = entry.value.as_str().unwrap();
                if !self.intervals.contains(name) {
                    self.validation
                        .problem(entry.path, "undefined time interval");
                }
                name.to_owned()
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

#[derive(Serialize)]
pub(super) struct RouteYaml<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    selector: Option<&'a str>,
    #[serde(rename = "continue", skip_serializing_if = "Option::is_none")]
    continue_matching: Option<bool>,
    receiver: &'a str,
    group_by: &'a GroupBy,
    #[serde(serialize_with = "serialize_duration")]
    group_wait: Duration,
    #[serde(serialize_with = "serialize_duration")]
    group_interval: Duration,
    #[serde(serialize_with = "serialize_duration")]
    repeat_interval: Duration,
    #[serde(skip_serializing_if = "Option::is_none")]
    mute_time_intervals: Option<&'a [String]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    active_time_intervals: Option<&'a [String]>,
    routes: Vec<Self>,
}

impl<'a> RouteYaml<'a> {
    pub fn new(route: &'a RouteConfig, root: bool) -> Self {
        Self {
            selector: route.selector.as_ref().map(Selector::source),
            continue_matching: (!root).then_some(route.continue_matching),
            receiver: &route.receiver,
            group_by: &route.group_by,
            group_wait: route.group_wait,
            group_interval: route.group_interval,
            repeat_interval: route.repeat_interval,
            mute_time_intervals: (!root).then_some(&route.mute_time_intervals),
            active_time_intervals: (!root).then_some(&route.active_time_intervals),
            routes: route
                .routes
                .iter()
                .map(|route| Self::new(route, false))
                .collect(),
        }
    }
}
