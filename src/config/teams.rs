//! Retain the validated declaration, then bind it to each generation's defaults.
use super::{ConfigError, RouteOptions, TeamId, TeamRoot, TimeInterval, Validation, route, yaml};
use serde_yaml_ng::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Debug, serde::Serialize)]
pub struct Team {
    #[serde(flatten)]
    declaration: Arc<Declaration>,
    #[serde(flatten)]
    pub root: Arc<TeamRoot>,
}

#[derive(Debug, serde::Serialize)]
struct Declaration {
    #[serde(skip_serializing_if = "Option::is_none")]
    owner_groups: Option<BTreeSet<String>>,
    #[serde(skip)]
    path: PathBuf,
    #[serde(skip)]
    route: Value,
    #[serde(skip)]
    version: [u8; 32],
}

impl Team {
    pub fn path(&self) -> &Path {
        &self.declaration.path
    }

    pub(crate) fn owner_groups(&self) -> Option<&BTreeSet<String>> {
        self.declaration.owner_groups.as_ref()
    }

    pub(super) fn version(&self) -> [u8; 32] {
        self.declaration.version
    }

    pub(super) fn rebind(
        &self,
        id: &TeamId,
        defaults: &RouteOptions,
        intervals: &BTreeMap<String, TimeInterval>,
    ) -> Result<(Team, Vec<String>), ConfigError> {
        self.declaration
            .clone()
            .bind(id, defaults, intervals, Validation::default())
    }
}

impl Declaration {
    fn parse(path: &Path, yaml: &str) -> Result<(Arc<Self>, Validation), ConfigError> {
        let mut value = yaml::TEAM.read(yaml)?;
        let mut check = Validation {
            problems: yaml::TEAM.check(&value)?,
            warnings: Vec::new(),
        };
        let node = yaml::Node::root(&value);
        let owner_groups = check.groups(&node, "owner_groups");
        let Some(route) = check.required(&node, "route") else {
            return Err(ConfigError {
                problems: check.problems,
            });
        };
        if route.get("receivers").is_some() {
            check.problem(
                route.field("receivers"),
                "team roots never deliver notifications, put receivers on a branch",
            );
        }
        Ok((
            Arc::new(Self {
                path: path.to_owned(),
                owner_groups,
                version: Sha256::digest(yaml).into(),
                route: std::mem::take(&mut value["route"]),
            }),
            check,
        ))
    }

    fn bind(
        self: Arc<Self>,
        id: &TeamId,
        defaults: &RouteOptions,
        intervals: &BTreeMap<String, TimeInterval>,
        mut check: Validation,
    ) -> Result<(Team, Vec<String>), ConfigError> {
        let root = route::compile_team(
            &yaml::Node::route(&self.route),
            defaults,
            Some(intervals),
            &mut check,
        );
        if !check.problems.is_empty() {
            return Err(ConfigError {
                problems: check.problems,
            });
        }
        Ok((
            Team {
                declaration: self,
                root: root.into_team(id),
            },
            check.warnings,
        ))
    }
}

pub(super) fn compile_team(
    id: &TeamId,
    path: &Path,
    yaml: &str,
    defaults: &RouteOptions,
    intervals: &BTreeMap<String, TimeInterval>,
) -> Result<(Team, Vec<String>), ConfigError> {
    let (declaration, check) = Declaration::parse(path, yaml)?;
    declaration.bind(id, defaults, intervals, check)
}

// When general compilation failed, interval names cannot be resolved.
pub(super) fn diagnose_team(path: &Path, yaml: &str) -> ConfigError {
    let (declaration, mut check) = match Declaration::parse(path, yaml) {
        Ok(parsed) => parsed,
        Err(error) => return error,
    };
    route::compile_team(
        &yaml::Node::route(&declaration.route),
        &RouteOptions::default(),
        None,
        &mut check,
    );
    ConfigError {
        problems: check.problems,
    }
}
