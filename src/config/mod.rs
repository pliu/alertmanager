mod effective;
mod general;
pub mod interval;
mod load;
mod route;
pub mod source;
mod teams;
mod validation;
mod watch;
mod yaml;

use crate::team::{Scope, TeamFilter, TeamId};
use effective::{serialize_duration, serialize_pair_selector};
use general::compile_general;
pub use interval::TimeInterval;
pub(crate) use load::Snapshot;
pub use load::{ReloadReport, load, reload};
pub use route::{GroupBy, RouteConfig, RouteOptions, TeamRoot};
pub use teams::Team;
use validation::Validation;
pub use watch::Watcher;

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    time::Duration,
};

use crate::selector::PairSelector;
use serde::Serialize;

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
        &config.route.options,
        &config.time_intervals,
    )?;
    config.warnings.extend(warnings);
    config.teams.insert(id, team);
    Ok(())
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
}

#[cfg(test)]
mod tests;
