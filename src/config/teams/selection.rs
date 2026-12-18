use super::{Config, ConfigError, ReloadReport, at, compile_team, rebind, yaml};
use crate::config::{
    Problem, compile_general,
    source::{Discovery, Source, discover},
};
use sha2::{Digest, Sha256};
use std::path::Path;

/// Strict startup and offline validation. All files must be usable.
pub fn load(path: &Path) -> Result<Config, ConfigError> {
    select(path, None)
}

pub fn reload(path: &Path, previous: &Config) -> Result<Config, ConfigError> {
    select(path, Some(previous))
}

fn select(path: &Path, previous: Option<&Config>) -> Result<Config, ConfigError> {
    let source = Source::read(path.to_owned());
    let base = source.base().to_owned();
    let general = source.yaml?;
    let value = yaml::GENERAL.read(&general).map_err(|e| at(path, e))?;
    let mut config = compile_general(&value).map_err(|error| {
        let mut error = at(path, error);
        // Without valid defaults we can still diagnose independent syntax
        // and schema errors. Never use a partial base to install a reload.
        if previous.is_none()
            && let Some(dir) = value.get("teams_dir").and_then(|d| d.as_str())
            && !dir.trim().is_empty()
        {
            error.problems.extend(check_schemas(path, &base, dir));
        }
        error
    })?;
    let scan = discover_teams(path, &base, &config.teams_dir)?;
    let problems = select_teams(&mut config, scan, previous)?;
    config.version = candidate_version(&config, &general);
    if !problems.is_empty()
        && previous.is_some_and(|old| {
            old.version == config.version && !recovered(&old.report, &config.report)
        })
    {
        return Err(ConfigError { problems });
    }
    config.report.errors = problems.iter().map(ToString::to_string).collect();
    Ok(config)
}

fn discover_teams(path: &Path, base: &Path, dir: &str) -> Result<Discovery, ConfigError> {
    let mut scan = discover(base, dir).map_err(|error| at(path, error))?;
    scan.invalid_names = at(
        path,
        ConfigError {
            problems: scan.invalid_names,
        },
    )
    .problems;
    Ok(scan)
}

fn check_schemas(path: &Path, base: &Path, dir: &str) -> Vec<Problem> {
    let scan = match discover_teams(path, base, dir) {
        Ok(scan) => scan,
        Err(error) => return error.problems,
    };
    let mut problems = scan.invalid_names;
    for source in scan.teams.into_values() {
        let yaml = match source.yaml {
            Err(error) => {
                problems.extend(error.problems);
                continue;
            }
            Ok(yaml) => yaml,
        };
        let errors = match super::parse_team(&yaml) {
            Ok((_, check)) => ConfigError {
                problems: check.problems,
            },
            Err(error) => error,
        };
        problems.extend(at(&source.path, errors).problems);
    }
    problems
}

// Restoring the exact last-good YAML still changes the active team report.
fn recovered(old: &ReloadReport, new: &ReloadReport) -> bool {
    old.retained.iter().any(|id| new.applied.contains(id))
        || old.skipped.iter().any(|id| !new.skipped.contains(id))
}

fn select_teams(
    config: &mut Config,
    scan: Discovery,
    previous: Option<&Config>,
) -> Result<Vec<Problem>, ConfigError> {
    let Discovery {
        teams: sources,
        invalid_names: mut problems,
    } = scan;
    if let Some(old) = previous {
        config.report.removed = old
            .teams
            .keys()
            .filter(|id| !sources.contains_key(*id))
            .cloned()
            .collect();
    }
    // A malformed directory could be a renamed active team. Never silently drop it.
    let mut fatal = !config.report.removed.is_empty() && !problems.is_empty();
    for (id, source) in sources {
        let result = source.yaml.and_then(|yaml| {
            compile_team(&id, &source.path, &yaml, config).map_err(|e| at(&source.path, e))
        });
        let (team, warnings) = match result {
            Ok(pair) => {
                config.report.applied.push(id.clone());
                pair
            }
            Err(error) => {
                problems.extend(error.problems);
                let Some(old) = previous.and_then(|c| c.teams.get(&id)) else {
                    config.report.skipped.push(id);
                    continue;
                };
                match rebind(&id, old, config) {
                    Ok(pair) => {
                        config.report.retained.push(id.clone());
                        pair
                    }
                    Err(error) => {
                        fatal = true;
                        problems.extend(error.problems);
                        continue;
                    }
                }
            }
        };
        config.warnings.extend(
            warnings
                .into_iter()
                .map(|w| format!("{}:{w}", team.path.display())),
        );
        config.teams.insert(id, team);
    }
    if config.teams.is_empty() || fatal || (previous.is_none() && !problems.is_empty()) {
        return Err(ConfigError { problems });
    }
    Ok(problems)
}

fn candidate_version(config: &Config, general: &str) -> [u8; 32] {
    let mut version = Sha256::new();
    version.update(Sha256::digest(general));
    for (id, team) in &config.teams {
        version.update(Sha256::digest(id.as_str()));
        version.update(Sha256::digest(team.path.as_os_str().as_encoded_bytes()));
        version.update(team.version);
    }
    version.finalize().into()
}
