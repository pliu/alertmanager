use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::alerts::LabelSet;
use crate::config::{GroupBy, RouteConfig, RouteOptions, TimeInterval};
use crate::diagnostics::{Reporter, SelectorKind};
use crate::selector::Selector;

pub struct Router {
    root: RouteNode,
    reporter: Reporter,
}

#[derive(Debug)]
pub struct Route {
    pub id: String,
    pub options: RouteOptions,
    pub mute_time_intervals: Vec<TimeInterval>,
    pub active_time_intervals: Vec<TimeInterval>,
}

struct RouteNode {
    route: Arc<Route>,
    selector: Option<Selector>,
    continue_matching: bool,
    children: Vec<RouteNode>,
}

impl Router {
    /// The literal empty braces identify the root of the selector path.
    pub fn root_id(team: Option<&crate::config::TeamId>) -> String {
        match team {
            Some(team) => format!("team/{team}/{{}}"),
            None => "shared/{}".into(),
        }
    }

    pub fn new(root: &RouteConfig) -> Self {
        Self::with_reporter(root, Reporter::default())
    }

    pub(crate) fn with_reporter(root: &RouteConfig, reporter: Reporter) -> Self {
        Self {
            reporter,
            root: RouteNode::new(root, "{}".into()),
        }
    }

    /// Matching routes in tree order. Never empty.
    pub fn find(&self, labels: &LabelSet) -> Vec<Arc<Route>> {
        let mut matches = Vec::new();
        self.root
            .collect_matches(labels, &mut matches, &self.reporter);
        matches
    }
}

impl RouteNode {
    fn new(config: &RouteConfig, id: String) -> Self {
        let mut sibling_counts = HashMap::new();
        let children = config
            .routes
            .iter()
            .map(|child| {
                let source = child.selector.as_ref().map_or("", Selector::source);
                let count = sibling_counts.entry(source).or_insert(0);
                *count += 1;
                // A literal closing brace must never terminate a path component.
                let escaped = source.replace('%', "%25").replace('}', "%7D");
                let mut child_id = format!("{id}/{{{escaped}}}");
                if *count > 1 {
                    child_id.push_str(&format!("#{count}"));
                }
                Self::new(child, child_id)
            })
            .collect();

        Self {
            route: Arc::new(Route {
                id,
                options: config.options.clone(),
                mute_time_intervals: config.mute_time_intervals.clone(),
                active_time_intervals: config.active_time_intervals.clone(),
            }),
            selector: config.selector.clone(),
            continue_matching: config.continue_matching,
            children,
        }
    }

    fn collect_matches(
        &self,
        labels: &LabelSet,
        matches: &mut Vec<Arc<Route>>,
        reporter: &Reporter,
    ) {
        let before = matches.len();
        for child in &self.children {
            if child.matches(labels, reporter) {
                child.collect_matches(labels, matches, reporter);
                if !child.continue_matching {
                    break;
                }
            }
        }
        if matches.len() == before {
            matches.push(Arc::clone(&self.route));
        }
    }

    fn matches(&self, labels: &LabelSet, reporter: &Reporter) -> bool {
        self.selector.as_ref().is_some_and(|selector| {
            selector
                .matches(labels)
                .inspect_err(|error| {
                    reporter.report(SelectorKind::Route, &self.route.id, error);
                })
                .unwrap_or(false)
        })
    }
}

impl std::ops::Deref for Route {
    type Target = RouteOptions;
    fn deref(&self) -> &Self::Target {
        &self.options
    }
}

impl Route {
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
}

#[cfg(test)]
mod tests;
