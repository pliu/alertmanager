use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::alerts::LabelSet;
pub use crate::config::RouteConfig as Route;
#[cfg(test)]
use crate::config::TeamId;
use crate::config::{Config, GroupBy};
use crate::diagnostics::{Reporter, SelectorKind};
use crate::selector::EvalError;

pub struct Router {
    root: Arc<Route>,
    teams: Vec<Arc<Route>>,
    reporter: Reporter,
}

impl Router {
    pub fn from_config(config: &Config) -> Self {
        Self::configured(config, Reporter::default())
    }

    pub(crate) fn configured(config: &Config, reporter: Reporter) -> Self {
        Self {
            root: config.route.clone(),
            teams: config
                .teams
                .values()
                .map(|team| team.root.clone())
                .collect(),
            reporter,
        }
    }

    #[cfg(test)]
    pub(super) fn from_roots<'a>(
        general: &Route,
        teams: impl Iterator<Item = (&'a TeamId, &'a Route)>,
        reporter: Reporter,
    ) -> Self {
        Self {
            root: general.clone().into_tree(None),
            teams: teams
                .map(|(id, team)| team.clone().into_tree(Some(id)))
                .collect(),
            reporter,
        }
    }

    // An already owed resolution is independent of current sibling stopping.
    pub(super) fn routes_by_id(&self) -> HashMap<&str, &Arc<Route>> {
        fn visit<'a>(node: &'a Arc<Route>, routes: &mut HashMap<&'a str, &'a Arc<Route>>) {
            routes.insert(&node.id, node);
            for child in &node.routes {
                visit(child, routes);
            }
        }
        let mut routes = HashMap::new();
        visit(&self.root, &mut routes);
        for team in &self.teams {
            visit(team, &mut routes);
        }
        routes
    }

    pub(super) fn team_count(&self) -> usize {
        self.teams.len()
    }

    /// Matching routes in tree order. Never empty.
    pub fn find(&self, labels: &LabelSet) -> Vec<Arc<Route>> {
        self.find_with(labels, |route, error| {
            self.reporter.report(SelectorKind::Route, &route.id, error);
        })
    }

    // Previews return selector failures to the caller instead of logging them
    // and incrementing the production error counter.
    pub(super) fn find_with(
        &self,
        labels: &LabelSet,
        mut on_error: impl FnMut(&Route, &EvalError),
    ) -> Vec<Arc<Route>> {
        let mut matches = Vec::new();
        // Team roots hold defaults only. Their branches carry all selectors.
        for team in &self.teams {
            team.collect_children(labels, &mut matches, &mut on_error);
        }
        if matches.is_empty() {
            self.root
                .collect_matches(labels, &mut matches, &mut on_error);
        }
        matches
    }
}

impl Route {
    fn collect_matches(
        self: &Arc<Self>,
        labels: &LabelSet,
        matches: &mut Vec<Arc<Route>>,
        on_error: &mut impl FnMut(&Route, &EvalError),
    ) {
        let before = matches.len();
        self.collect_children(labels, matches, on_error);
        if matches.len() == before {
            matches.push(self.clone());
        }
    }

    fn collect_children(
        &self,
        labels: &LabelSet,
        matches: &mut Vec<Arc<Route>>,
        on_error: &mut impl FnMut(&Route, &EvalError),
    ) {
        for child in &self.routes {
            if child.matches(labels, on_error) {
                child.collect_matches(labels, matches, on_error);
                if !child.continue_matching {
                    break;
                }
            }
        }
    }

    fn matches(&self, labels: &LabelSet, on_error: &mut impl FnMut(&Route, &EvalError)) -> bool {
        self.selector.as_ref().is_some_and(|selector| {
            selector
                .matches(labels)
                .inspect_err(|error| on_error(self, error))
                .unwrap_or(false)
        })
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
