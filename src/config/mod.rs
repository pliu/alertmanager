mod teams;
pub use teams::{ReloadReport, Team, load, reload};
mod identity;
pub(crate) use identity::TeamFilter;
pub mod source;
pub use identity::{Scope, TeamId};
pub mod interval;
mod route;
mod webhook;
mod yaml;

pub use interval::TimeInterval;
pub use route::{GroupBy, RouteConfig, RouteOptions};
pub use webhook::{
    Authorization, BasicAuth, HttpConfig, Secret, TlsConfig, WebhookConfig, WebhookValueError,
};

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    path::Path,
    sync::Arc,
    time::Duration,
};

use serde::{Serialize, Serializer};

use crate::{
    selector::PairSelector,
    time::{format_duration, parse_duration},
};

use yaml::Node;

/// Require an explicit HTTP authority before URL normalization can repair it.
pub fn parse_http_url(text: &str) -> Option<url::Url> {
    let (_, authority) = text.split_once("://")?;
    if authority.is_empty()
        || authority.starts_with(['/', '?', '#'])
        || text.contains(|ch: char| ch.is_whitespace() || ch.is_control() || ch == '\\')
    {
        return None;
    }
    url::Url::parse(text)
        .ok()
        .filter(|url| matches!(url.scheme(), "http" | "https") && url.has_host())
}

#[derive(Debug, Serialize)]
pub struct Global {
    #[serde(serialize_with = "serialize_duration")]
    pub resolve_timeout: Duration,
    pub max_groups: usize,
    pub max_reload_buffer_alerts: usize,
    pub max_concurrent_webhooks: usize,
}

#[derive(Debug)]
pub struct Config {
    pub global: Global,
    pub route: RouteConfig,
    pub teams: BTreeMap<TeamId, Team>,
    pub teams_dir: String,
    pub report: ReloadReport,
    version: [u8; 32],
    pub receivers: BTreeMap<String, Arc<Receiver>>,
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

#[derive(Debug, Serialize)]
pub struct Receiver {
    pub name: String,
    #[serde(rename = "webhook_configs")]
    pub webhooks: Vec<Arc<WebhookConfig>>,
}

#[derive(Debug, thiserror::Error)]
pub struct ConfigError {
    pub problems: Vec<Problem>,
}

#[derive(Debug, PartialEq, Eq)]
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
pub(crate) fn general_fixture(yaml: &str, base: &Path) -> Result<Config, ConfigError> {
    let mut value = yaml::GENERAL.read(yaml)?;
    if value.is_mapping() && value.get("teams_dir").is_none() {
        value["teams_dir"] = "teams".into();
    }
    compile_general(&value, base)
}

#[cfg(test)]
pub(crate) fn add_test_team(config: &mut Config, yaml: &str) -> Result<(), ConfigError> {
    let id = TeamId::parse("test").unwrap();
    let (team, warnings) =
        teams::compile_team(&id, Path::new("teams/test/alertmanager.yml"), yaml, config)?;
    config.warnings.extend(warnings);
    config.teams.insert(id, team);
    Ok(())
}

fn compile_general(value: &serde_yaml_ng::Value, base: &Path) -> Result<Config, ConfigError> {
    let mut validation = Validation {
        problems: yaml::GENERAL.check(value)?,
        warnings: Vec::new(),
    };
    let root = Node::root(value);
    validation.required(&root, "teams_dir");
    let resolve_timeout = root.get("global").map_or(DEFAULT_RESOLVE, |global| {
        validation.duration(&global, "resolve_timeout", DEFAULT_RESOLVE, false)
    });

    let mut limit = |name, default, min, max| {
        let Some(node) = root.get("global").and_then(|g| g.get(name)) else {
            return default;
        };
        match node.unsigned().and_then(|n| usize::try_from(n).ok()) {
            Some(n) if (min..=max).contains(&n) => n,
            _ => {
                validation.problem(
                    node.path,
                    format!("expected a value from {min} through {max}"),
                );
                default
            }
        }
    };
    let max_groups = limit("max_groups", 0, 0, usize::MAX);
    let max_reload_buffer_alerts = limit("max_reload_buffer_alerts", 0, 0, usize::MAX);
    let max_concurrent_webhooks = limit(
        "max_concurrent_webhooks",
        64,
        1,
        tokio::sync::Semaphore::MAX_PERMITS,
    );
    validation.required(&root, "receivers");
    let receivers = receivers(&root, base, Scope::Shared, &mut validation);
    let receiver_names = receivers.keys().cloned().collect();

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
                                "inhibition rule {name:?} compares every pair of alerts"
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
        .map(|node| route::compile_tree(&node, &receiver_names, &time_intervals, &mut validation));
    if !validation.problems.is_empty() {
        return Err(ConfigError {
            problems: validation.problems,
        });
    }
    Ok(Config {
        global: Global {
            resolve_timeout,
            max_groups,
            max_reload_buffer_alerts,
            max_concurrent_webhooks,
        },
        route: route.expect("validated configuration has a root route"),
        receivers,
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

fn receivers(
    root: &Node<'_>,
    base: &Path,
    scope: Scope<'_>,
    validation: &mut Validation,
) -> BTreeMap<String, Arc<Receiver>> {
    let mut receivers = BTreeMap::new();
    let mut receiver_names = BTreeSet::new();
    for node in root.list("receivers") {
        let name = validation.name(&node, None, &mut receiver_names);
        let mut ids = webhook::IntegrationIds::default();
        let webhooks = node
            .list("webhook_configs")
            .iter()
            .filter_map(|node| webhook::compile(node, base, validation, &mut ids))
            .map(Arc::new)
            .collect();
        if let Some(name) = name {
            let name = match scope.definition(&name) {
                Ok(name) => name,
                Err(msg) => {
                    validation.problem(node.field("name"), msg);
                    continue;
                }
            };
            receivers.insert(name.clone(), Arc::new(Receiver { name, webhooks }));
        }
    }

    receivers
}

const DEFAULT_RESOLVE: Duration = Duration::from_secs(300);

struct Validation {
    problems: Vec<Problem>,
    warnings: Vec<String>,
}

impl Validation {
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
    /// Count nodes that can deliver alerts. A team root only supplies defaults.
    pub fn route_count(&self) -> usize {
        let mut count = 0;
        self.visit_routes(&TeamFilter::All, |_, _| count += 1);
        count
    }

    pub(crate) fn visit_routes(
        &self,
        filter: &TeamFilter,
        mut visit: impl FnMut(Scope<'_>, &RouteConfig),
    ) {
        if filter.matches(None) {
            visit(Scope::Shared, &self.route);
        }
        for (id, team) in &self.teams {
            if filter.matches(Some(id)) {
                for branch in &team.root.routes {
                    branch.visit(&mut |route| visit(Scope::Team(id), route));
                }
            }
        }
    }

    /// Effective snapshot for operators. Secret fields are always redacted.
    pub fn to_redacted_yaml(&self) -> String {
        self.redacted_yaml_for(&TeamFilter::All)
            .expect("full configuration is always available")
    }

    pub(crate) fn redacted_yaml_for(&self, filter: &TeamFilter) -> Option<String> {
        #[derive(Serialize)]
        struct Document<'a> {
            #[serde(skip_serializing_if = "Option::is_none")]
            global: Option<&'a Global>,
            #[serde(skip_serializing_if = "Option::is_none")]
            route: Option<&'a RouteConfig>,
            #[serde(skip_serializing_if = "str::is_empty")]
            teams_dir: &'a str,
            #[serde(skip_serializing_if = "BTreeMap::is_empty")]
            teams: BTreeMap<&'a TeamId, &'a RouteConfig>,
            receivers: Vec<&'a Receiver>,
            #[serde(skip_serializing_if = "Option::is_none")]
            inhibit_rules: Option<&'a [InhibitRule]>,
            time_intervals: Vec<&'a TimeInterval>,
        }

        let document = if let TeamFilter::Team(id) = filter {
            let team = self.teams.get(id)?;
            // Include unused local receivers, plus shared dependencies of the selected tree.
            let mut receivers: BTreeMap<_, _> = team.receivers.iter().collect();
            let mut intervals = BTreeMap::new();
            team.root.visit(&mut |route| {
                if let Some(receiver) = self.receivers.get(&route.receiver) {
                    receivers.insert(&route.receiver, receiver);
                }
                for interval in route
                    .active_time_intervals
                    .iter()
                    .chain(&route.mute_time_intervals)
                {
                    intervals.insert(interval.name(), interval);
                }
            });
            Document {
                global: None,
                route: None,
                teams_dir: "",
                teams: BTreeMap::from([(id, &team.root)]),
                receivers: receivers.into_values().map(Arc::as_ref).collect(),
                inhibit_rules: None,
                time_intervals: intervals.into_values().collect(),
            }
        } else {
            Document {
                global: Some(&self.global),
                route: Some(&self.route),
                teams_dir: &self.teams_dir,
                teams: self
                    .teams
                    .iter()
                    .filter(|(id, _)| filter.matches(Some(id)))
                    .map(|(id, t)| (id, &t.root))
                    .collect(),
                receivers: self
                    .receivers
                    .values()
                    .map(Arc::as_ref)
                    .filter(|receiver| {
                        matches!(filter, TeamFilter::All)
                            || Scope::Shared.local_name(&receiver.name).is_some()
                    })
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
