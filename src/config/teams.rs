use super::{Config, ConfigError, TeamId, TeamRoot, Validation, route, yaml};
use serde_yaml_ng::Value;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Debug)]
pub struct Team {
    pub root: Arc<TeamRoot>,
    pub path: PathBuf,
    declaration: Arc<Value>,
    pub(super) version: [u8; 32],
}

pub(super) fn parse_team(yaml: &str) -> Result<(Value, Validation), ConfigError> {
    let value = yaml::TEAM.read(yaml)?;
    let mut check = Validation {
        problems: yaml::TEAM.check(&value)?,
        warnings: Vec::new(),
    };
    let node = yaml::Node::root(&value);
    if let Some(route) = check.required(&node, "route")
        && route.get("receivers").is_some()
    {
        check.problem(
            route.field("receivers"),
            "team roots never deliver notifications, put receivers on a branch",
        );
    }
    Ok((value, check))
}

pub(super) fn compile_team(
    id: &TeamId,
    path: &Path,
    yaml: &str,
    base: &Config,
) -> Result<(Team, Vec<String>), ConfigError> {
    let (mut value, check) = parse_team(yaml)?;
    let Some(declaration) = value.get_mut("route") else {
        return Err(ConfigError {
            problems: check.problems,
        });
    };
    bind(
        id,
        path,
        Arc::new(std::mem::take(declaration)),
        Sha256::digest(yaml).into(),
        base,
        check,
    )
}

// New and retained declarations must resolve defaults and windows identically.
fn bind(
    id: &TeamId,
    path: &Path,
    declaration: Arc<Value>,
    version: [u8; 32],
    base: &Config,
    mut check: Validation,
) -> Result<(Team, Vec<String>), ConfigError> {
    let route = yaml::Node::route(&declaration);
    let root = route::compile_team(
        &route,
        &base.route.options,
        &base.time_intervals,
        &mut check,
    );
    if !check.problems.is_empty() {
        return Err(ConfigError {
            problems: check.problems,
        });
    }
    Ok((
        Team {
            root: root.into_team(id),
            path: path.to_owned(),
            version,
            declaration,
        },
        check.warnings,
    ))
}

/// Rebind the retained tree to the new timing defaults and time intervals.
pub(super) fn rebind(
    id: &TeamId,
    old: &Team,
    base: &Config,
) -> Result<(Team, Vec<String>), ConfigError> {
    bind(
        id,
        &old.path,
        old.declaration.clone(),
        old.version,
        base,
        Validation {
            problems: Vec::new(),
            warnings: Vec::new(),
        },
    )
}
