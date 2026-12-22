use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::alerts::LabelSet;
pub use crate::config::RouteConfig as Route;
use crate::config::{Config, TeamRoot};
use crate::selector::{EvalError, LabelMap};
use crate::selector_diagnostics::{Reporter, SelectorKind};
#[cfg(test)]
use crate::team::TeamId;

/// A direct route and the group it selects. Live dispatch uses the same target.
#[derive(Clone)]
pub struct Target {
    pub key: String,
    pub labels: BTreeMap<String, String>,
    pub route: Arc<Route>,
}

impl Target {
    pub(super) fn new(route: Arc<Route>, labels: &LabelSet) -> Self {
        let labels = route.group_labels(labels);
        Self {
            key: route.group_key(&labels),
            labels,
            route,
        }
    }
}

pub struct Router {
    root: Arc<Route>,
    teams: Vec<Arc<TeamRoot>>,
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
            root: general.clone().into_fallback(),
            teams: teams.map(|(id, team)| team.clone().into_team(id)).collect(),
            reporter,
        }
    }

    // An already owed resolution is independent of current sibling stopping.
    pub(super) fn routes_by_id<'a>(&'a self) -> HashMap<&'a str, &'a Arc<Route>> {
        let mut routes = HashMap::new();
        let mut index = |node: &'a Arc<Route>| {
            routes.insert(node.id.as_str(), node);
        };
        self.root.visit(&mut index);
        for team in &self.teams {
            team.visit(&mut index);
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
        // Reuse one temporary CEL map for every branch of every team.
        let map = labels.label_map();
        let mut matches = Vec::new();
        // Team roots hold defaults only. Their branches carry all selectors.
        for team in &self.teams {
            collect_children(&team.routes, &map, &mut matches, &mut on_error);
        }
        if matches.is_empty() {
            collect_matches(&self.root, &map, &mut matches, &mut on_error);
        }
        matches
    }
}

fn collect_matches(
    route: &Arc<Route>,
    labels: &LabelMap,
    matches: &mut Vec<Arc<Route>>,
    on_error: &mut impl FnMut(&Route, &EvalError),
) {
    let before = matches.len();
    collect_children(&route.routes, labels, matches, on_error);
    if matches.len() == before {
        matches.push(route.clone());
    }
}

fn collect_children(
    branches: &[Arc<Route>],
    labels: &LabelMap,
    matches: &mut Vec<Arc<Route>>,
    on_error: &mut impl FnMut(&Route, &EvalError),
) {
    for child in branches {
        let matched = child.selector.as_ref().is_some_and(|selector| {
            selector
                .matches_map(labels)
                .inspect_err(|error| on_error(child, error))
                .unwrap_or(false)
        });
        if matched {
            collect_matches(child, labels, matches, on_error);
            if !child.continue_matching {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests;
