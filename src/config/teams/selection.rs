use super::{Config, ConfigError, ReloadReport, at, compile_team, rebind, unused, yaml};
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
    let mut config = compile_general(&value, &base).map_err(|e| at(path, e))?;
    let scan = discover(&base, &config.teams_dir).map_err(|e| at(path, e))?;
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
    unused(&mut config);
    Ok(config)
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
    for team in config.teams.values() {
        config.receivers.extend(team.receivers.clone());
    }
    Ok(problems)
}

fn candidate_version(config: &Config, general: &str) -> [u8; 32] {
    // Include startup-loaded TLS assets so rotating a certificate alone
    // remains an applicable edit even with another team's broken YAML.
    let mut version = Sha256::new();
    version.update(Sha256::digest(general));
    for (id, team) in &config.teams {
        version.update(Sha256::digest(id.as_str()));
        // Retained teams can still resolve files relative to their previous directory.
        version.update(Sha256::digest(team.path.as_os_str().as_encoded_bytes()));
        version.update(team.version);
    }
    for receiver in config.receivers.values() {
        for hook in &receiver.webhooks {
            let tls = &hook.http_config.tls_config;
            version.update(tls.identity_digest);
            for ca in &tls.ca_certificates {
                version.update(Sha256::digest(ca.as_ref()));
            }
        }
    }
    version.finalize().into()
}
