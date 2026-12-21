mod load;
mod teams;
use crate::team::{Scope, TeamFilter, TeamId};
pub(crate) use load::Snapshot;
pub use load::{ReloadReport, load, reload};
mod watch;
pub use teams::Team;
pub use watch::Watcher;
pub mod interval;
mod route;
pub mod source;
mod yaml;

pub use interval::TimeInterval;
pub use route::{GroupBy, RouteConfig, RouteOptions, TeamRoot};

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    time::Duration,
};

use serde::{Serialize, Serializer};

use crate::{
    selector::PairSelector,
    time::{format_duration, parse_duration},
};

use yaml::Node;

#[derive(Debug, Serialize)]
pub struct Global {
    #[serde(serialize_with = "serialize_duration")]
    pub resolve_timeout: Duration,
    pub max_notification_bytes: usize,
}

#[derive(Debug)]
pub struct Config {
    pub(crate) admin_groups: Option<BTreeSet<String>>,
    pub(crate) owner_groups: Option<BTreeSet<String>>,
    pub global: Global,
    pub route: std::sync::Arc<RouteConfig>,
    pub teams: BTreeMap<TeamId, Team>,
    pub teams_dir: String,
    pub report: ReloadReport,
    version: [u8; 32],
    pub inhibit_rules: Vec<InhibitRule>,
    pub time_intervals: BTreeMap<String, TimeInterval>,
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct InhibitRule {
    pub name: String,
    #[serde(serialize_with = "serialize_pair_selector")]
    pub selector: PairSelector,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub struct ConfigError {
    pub problems: Vec<Problem>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Problem {
    pub path: String,
    pub message: String,
}

impl Problem {
    fn new(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            message: message.into(),
        }
    }
}

impl From<Problem> for ConfigError {
    fn from(problem: Problem) -> Self {
        Self {
            problems: vec![problem],
        }
    }
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.path.is_empty() {
            write!(f, "{}: ", self.path)?;
        }
        f.write_str(&self.message)
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, problem) in self.problems.iter().enumerate() {
            if index != 0 {
                writeln!(f)?;
            }
            write!(f, "{problem}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) fn general_fixture(yaml: &str) -> Result<Config, ConfigError> {
    let mut value = yaml::GENERAL.read(yaml)?;
    if value.is_mapping() && value.get("teams_dir").is_none() {
        value["teams_dir"] = "teams".into();
    }
    compile_general(&value)
}

#[cfg(test)]
pub(crate) fn add_test_team(config: &mut Config, yaml: &str) -> Result<(), ConfigError> {
    let id = TeamId::parse("test").unwrap();
    let (team, warnings) = teams::compile_team(
        &id,
        std::path::Path::new("teams/test/alertmanager.yml"),
        yaml,
        config,
    )?;
    config.warnings.extend(warnings);
    config.teams.insert(id, team);
    Ok(())
}

fn compile_general(value: &serde_yaml_ng::Value) -> Result<Config, ConfigError> {
    let mut validation = Validation {
        problems: yaml::GENERAL.check(value)?,
        warnings: Vec::new(),
    };
    let root = Node::root(value);
    validation.required(&root, "teams_dir");
    let admin_groups = validation.groups(&root, "admin_groups");
    let owner_groups = validation.groups(&root, "owner_groups");
    let resolve_timeout = root.get("global").map_or(DEFAULT_RESOLVE, |global| {
        validation.duration(&global, "resolve_timeout", DEFAULT_RESOLVE, false)
    });
    let max_notification_bytes = root
        .get("global")
        .and_then(|global| global.get("max_notification_bytes"))
        .and_then(|limit| limit.decode(&mut validation))
        .unwrap_or(15_000_000);

    let mut time_intervals = BTreeMap::new();
    let mut interval_names = BTreeSet::new();
    for node in root.list("time_intervals") {
        let name = validation.name(&node, None, &mut interval_names);
        if let Some(entries) = validation.required(&node, "time_intervals") {
            let interval =
                TimeInterval::compile(name.clone().unwrap_or_default(), &entries, &mut validation);
            if let Some(name) = name {
                time_intervals.insert(name, interval);
            }
        }
    }

    let mut rule_names = BTreeSet::new();
    let mut inhibit_rules = Vec::new();
    for (index, node) in root.list("inhibit_rules").iter().enumerate() {
        let name = validation.name(node, Some(format!("rule-{}", index + 1)), &mut rule_names);
        if let Some(source) = validation.required(node, "selector")
            && let Some(text) = source.string()
        {
            match PairSelector::compile(text) {
                Ok(selector) => {
                    if let Some(name) = name {
                        if selector.join_labels().is_empty() {
                            validation.warnings.push(format!(
                                "inhibition rule {name:?} has no indexed label equality and may scan all eligible sources per target"
                            ));
                        }
                        inhibit_rules.push(InhibitRule { name, selector });
                    }
                }
                Err(error) => validation.problem(source.path, error.to_string()),
            }
        }
    }

    let route = validation
        .required(&root, "route")
        .map(|node| route::compile_tree(&node, &time_intervals, &mut validation));
    if !validation.problems.is_empty() {
        return Err(ConfigError {
            problems: validation.problems,
        });
    }
    Ok(Config {
        owner_groups,
        admin_groups,
        global: Global {
            resolve_timeout,
            max_notification_bytes,
        },
        route: route
            .expect("validated configuration has a root route")
            .into_fallback(),
        teams: BTreeMap::new(),
        teams_dir: root
            .text("teams_dir")
            .expect("validated teams directory")
            .to_owned(),
        report: ReloadReport::default(),
        version: [0; 32],
        inhibit_rules,
        time_intervals,
        warnings: validation.warnings,
    })
}

const DEFAULT_RESOLVE: Duration = Duration::from_secs(300);

struct Validation {
    problems: Vec<Problem>,
    warnings: Vec<String>,
}

impl Validation {
    fn groups(&mut self, node: &Node<'_>, key: &str) -> Option<BTreeSet<String>> {
        let list = node.get(key)?;
        let mut groups = BTreeSet::new();
        for item in list.items() {
            let value = item.string().expect("validated group name");
            if value.is_empty() || value.trim() != value || value.contains([',', '\n', '\r']) {
                self.problem(
                    item.path,
                    "expected a nonempty group without commas or surrounding whitespace",
                );
            } else if !groups.insert(value.to_owned()) {
                self.problem(item.path, "duplicate group");
            }
        }
        Some(groups)
    }

    fn problem(&mut self, path: impl Into<String>, message: impl Into<String>) {
        self.problems.push(Problem::new(path, message));
    }

    fn required<'a>(&mut self, node: &Node<'a>, key: &str) -> Option<Node<'a>> {
        let field = node.get(key);
        if field.is_none() {
            self.problem(node.field(key), "required field");
        }
        field
    }

    fn name(
        &mut self,
        node: &Node<'_>,
        default: Option<String>,
        names: &mut BTreeSet<String>,
    ) -> Option<String> {
        let name = node.text("name").map(str::to_owned).or(default);
        match name {
            None => self.problem(node.field("name"), "required field"),
            Some(name) if name.is_empty() => {
                self.problem(node.field("name"), "name must not be empty")
            }
            Some(name) if names.insert(name.clone()) => return Some(name),
            Some(_) => self.problem(node.field("name"), "duplicate name"),
        }
        None
    }

    fn duration(
        &mut self,
        node: &Node<'_>,
        key: &str,
        default: Duration,
        allow_zero: bool,
    ) -> Duration {
        let Some(field) = node.get(key) else {
            return default;
        };
        match parse_duration(field.string().unwrap_or("0")) {
            Ok(duration) if allow_zero || !duration.is_zero() => return duration,
            Ok(_) => self.problem(field.path, "duration must be greater than zero"),
            Err(error) => self.problem(field.path, error.to_string()),
        }
        default
    }
}

impl Config {
    /// Integration keys used by at least one group-producing node.
    pub fn receiver_names(&self) -> BTreeSet<String> {
        let mut names = BTreeSet::new();
        self.visit_routes(&TeamFilter::All, |_, route| {
            names.extend(route.receivers.keys().cloned())
        });
        names
    }

    /// Count nodes that can deliver alerts. A team root only supplies defaults.
    pub fn route_count(&self) -> usize {
        let mut count = 0;
        self.visit_routes(&TeamFilter::All, |_, _| count += 1);
        count
    }

    pub(crate) fn visit_routes(
        &self,
        filter: &TeamFilter,
        mut visit: impl FnMut(Scope, &RouteConfig),
    ) {
        if filter.matches(None) {
            visit(Scope::Shared, &self.route);
        }
        for (id, team) in &self.teams {
            if filter.matches(Some(id)) {
                team.root
                    .visit(&mut |route| visit(Scope::Team(id.clone()), route));
            }
        }
    }

    /// Effective snapshot for operators.
    pub fn to_redacted_yaml(&self) -> String {
        self.redacted_yaml_for(&TeamFilter::All)
            .expect("full configuration is always available")
    }

    pub(crate) fn redacted_yaml_for(&self, filter: &TeamFilter) -> Option<String> {
        #[derive(Serialize)]
        struct Document<'a> {
            #[serde(skip_serializing_if = "Option::is_none")]
            admin_groups: Option<&'a BTreeSet<String>>,
            #[serde(skip_serializing_if = "Option::is_none")]
            owner_groups: Option<&'a BTreeSet<String>>,
            #[serde(skip_serializing_if = "Option::is_none")]
            global: Option<&'a Global>,
            #[serde(skip_serializing_if = "Option::is_none")]
            route: Option<&'a RouteConfig>,
            #[serde(skip_serializing_if = "str::is_empty")]
            teams_dir: &'a str,
            #[serde(skip_serializing_if = "BTreeMap::is_empty")]
            teams: BTreeMap<&'a TeamId, &'a Team>,
            #[serde(skip_serializing_if = "Option::is_none")]
            inhibit_rules: Option<&'a [InhibitRule]>,
            time_intervals: Vec<&'a TimeInterval>,
        }

        let document = if let TeamFilter::Only(Scope::Team(id)) = filter {
            let team = self.teams.get(id)?;
            let mut intervals = BTreeMap::new();
            team.root.visit(&mut |route| {
                for interval in route
                    .active_time_intervals
                    .iter()
                    .chain(&route.mute_time_intervals)
                {
                    intervals.insert(interval.name(), interval);
                }
            });
            Document {
                admin_groups: None,
                owner_groups: None,
                global: None,
                route: None,
                teams_dir: "",
                teams: BTreeMap::from([(id, team)]),
                inhibit_rules: None,
                time_intervals: intervals.into_values().collect(),
            }
        } else {
            Document {
                admin_groups: self.admin_groups.as_ref(),
                owner_groups: self.owner_groups.as_ref(),
                global: Some(&self.global),
                route: Some(&self.route),
                teams_dir: &self.teams_dir,
                teams: self
                    .teams
                    .iter()
                    .filter(|(id, _)| filter.matches(Some(id)))
                    .collect(),
                inhibit_rules: Some(&self.inhibit_rules),
                time_intervals: self.time_intervals.values().collect(),
            }
        };
        Some(serde_yaml_ng::to_string(&document).expect("effective configuration is serializable"))
    }
}

fn serialize_duration<S: Serializer>(
    duration: &Duration,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let text = format_duration(*duration).map_err(serde::ser::Error::custom)?;
    serializer.serialize_str(&text)
}

fn serialize_pair_selector<S: Serializer>(
    selector: &PairSelector,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(selector.source())
}

#[cfg(test)]
mod tests;
