use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::alerts::LabelSet;
use crate::config::{Config, GroupBy, RouteConfig, RouteOptions, TeamId, TimeInterval};
use crate::diagnostics::{Reporter, SelectorKind};
use crate::selector::{EvalError, Selector};

pub struct Router {
    root: RouteNode,
    teams: Vec<RouteNode>,
    reporter: Reporter,
}

#[derive(Debug)]
pub struct Route {
    pub team: Option<TeamId>,
    pub name: String,
    pub id: String,
    pub receivers: BTreeMap<String, String>,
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
            None => crate::config::Scope::Shared.qualify("{}"),
        }
    }

    pub fn from_config(config: &Config) -> Self {
        Self::configured(config, Reporter::default())
    }

    pub(crate) fn configured(config: &Config, reporter: Reporter) -> Self {
        Self::from_roots(
            &config.route,
            config.teams.iter().map(|(id, team)| (id, &team.root)),
            reporter,
        )
    }

    pub(super) fn from_roots<'a>(
        general: &RouteConfig,
        teams: impl Iterator<Item = (&'a TeamId, &'a RouteConfig)>,
        reporter: Reporter,
    ) -> Self {
        Self {
            reporter,
            teams: teams
                .map(|(id, root)| RouteNode::new(root, Self::root_id(Some(id)), Some(id)))
                .collect(),
            root: RouteNode::new(general, Self::root_id(None), None),
        }
    }

    // An already owed resolution is independent of current sibling stopping.
    pub(super) fn routes_by_id(&self) -> HashMap<&str, &Arc<Route>> {
        fn visit<'a>(node: &'a RouteNode, routes: &mut HashMap<&'a str, &'a Arc<Route>>) {
            routes.insert(&node.route.id, &node.route);
            for child in &node.children {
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

impl RouteNode {
    fn new(config: &RouteConfig, id: String, team: Option<&TeamId>) -> Self {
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
                Self::new(child, child_id, team)
            })
            .collect();

        Self {
            route: Arc::new(Route {
                team: team.cloned(),
                name: config.name.clone(),
                id,
                receivers: config.receivers.clone(),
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
        on_error: &mut impl FnMut(&Route, &EvalError),
    ) {
        let before = matches.len();
        self.collect_children(labels, matches, on_error);
        if matches.len() == before {
            matches.push(self.route.clone());
        }
    }

    fn collect_children(
        &self,
        labels: &LabelSet,
        matches: &mut Vec<Arc<Route>>,
        on_error: &mut impl FnMut(&Route, &EvalError),
    ) {
        for child in &self.children {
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
                .inspect_err(|error| on_error(&self.route, error))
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
