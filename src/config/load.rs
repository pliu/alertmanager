//! Assemble the general file and select team versions for startup or reload.
use super::{
    Config, ConfigError, Problem, TeamId, compile_general,
    source::{Discovery, Source, discover},
    teams::{compile_team, diagnose_team},
    yaml,
};
use sha2::{Digest, Sha256};
use std::path::Path;

#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct ReloadReport {
    pub applied: Vec<TeamId>,
    pub retained: Vec<TeamId>,
    pub skipped: Vec<TeamId>,
    pub removed: Vec<TeamId>,
    pub errors: Vec<String>,
}

impl ReloadReport {
    pub fn is_partial(&self) -> bool {
        !self.errors.is_empty()
    }
}

fn at(path: &Path, mut error: ConfigError) -> ConfigError {
    for p in &mut error.problems {
        p.path = if p.path.is_empty() {
            path.display().to_string()
        } else {
            format!("{}:{}", path.display(), p.path)
        };
    }
    error
}

/// Strict startup and offline validation. All files must be usable.
pub fn load(path: &Path) -> Result<Config, ConfigError> {
    Snapshot::read(path, None).select(None)
}

pub fn reload(path: &Path, previous: &Config) -> Result<Config, ConfigError> {
    Snapshot::read(path, None).select(Some(previous))
}

/// A single observation of the files, including read failures. Compile only
/// the bytes that passed the stability check, even if the files change again.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Snapshot {
    general: Source,
    directory: Option<String>,
    teams: Option<Result<Discovery, ConfigError>>,
}

impl Snapshot {
    pub(super) fn read(path: &Path, previous: Option<&Self>) -> Self {
        let general = Source::read(path.to_owned());
        // Avoid parsing even the general file on the steady-state polling path.
        let directory = match previous {
            Some(old) if old.general == general => old.directory.clone(),
            _ => general
                .yaml
                .as_ref()
                .ok()
                .and_then(|text| yaml::GENERAL.read(text).ok())
                .and_then(|value| value.get("teams_dir")?.as_str().map(str::to_owned)),
        };
        let teams = directory
            .as_deref()
            .map(|dir| discover_teams(path, general.base(), dir));
        Self {
            general,
            directory,
            teams,
        }
    }

    pub(crate) fn select(self, previous: Option<&Config>) -> Result<Config, ConfigError> {
        let path = &self.general.path;
        let general = self.general.yaml?;
        let value = yaml::GENERAL.read(&general).map_err(|e| at(path, e))?;
        let mut config = match compile_general(&value) {
            Ok(config) => config,
            Err(error) => {
                let mut error = at(path, error);
                // Startup also diagnoses independent team errors.
                if previous.is_none()
                    && let Some(scan) = self.teams
                {
                    error.problems.extend(diagnose_teams(scan));
                }
                return Err(error);
            }
        };
        let scan = self.teams.expect("validated teams_dir")?;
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

fn diagnose_teams(scan: Result<Discovery, ConfigError>) -> Vec<Problem> {
    let scan = match scan {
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
        let errors = diagnose_team(&source.path, &yaml);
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
            compile_team(
                &id,
                &source.path,
                &yaml,
                &config.route.options,
                &config.time_intervals,
            )
            .map_err(|e| at(&source.path, e))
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
                match old.rebind(&id, &config.route.options, &config.time_intervals) {
                    Ok(pair) => {
                        config.report.retained.push(id.clone());
                        pair
                    }
                    Err(error) => {
                        fatal = true;
                        problems.extend(at(old.path(), error).problems);
                        continue;
                    }
                }
            }
        };
        config.warnings.extend(
            warnings
                .into_iter()
                .map(|w| format!("{}:{w}", team.path().display())),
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
        version.update(Sha256::digest(team.path().as_os_str().as_encoded_bytes()));
        version.update(team.version());
    }
    version.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    const GENERAL: &str =
        "teams_dir: teams\nroute: {name: fallback, receivers: {slack: other}, group_wait: 5s}\n";
    const LOCAL: &str = r#"
route:
  name: root
  routes:
    - {name: primary, selector: 'true', receivers: {pagerduty: page}, continue: true}
    - {name: audit, selector: 'true', receivers: {slack: audit}}
"#;
    fn example() -> (tempfile::TempDir, PathBuf) {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("alertmanager.yml");
        fs::write(&path, GENERAL).unwrap();
        for id in ["payments", "platform"] {
            let dir = tmp.path().join("teams").join(id);
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("alertmanager.yml"), LOCAL).unwrap();
        }
        (tmp, path)
    }

    #[test]
    fn team_diagnostics_are_independent_of_general_compilation() {
        let (tmp, path) = example();
        let root = tmp.path().join("teams");
        fs::create_dir(root.join("invalid.name")).unwrap();
        fs::write(
            root.join("payments/alertmanager.yml"),
            "owner_groups: [ops, ops]\nroute: {name: root, receivers: {slack: ignored}, routes: [{name: page, selector: '(', mute_time_intervals: [business]}]}",
        ).unwrap();
        fs::write(root.join("platform/alertmanager.yml"), "route: [").unwrap();
        for (general, valid) in [
            (GENERAL.to_owned(), true),
            (GENERAL.replace("5s", "invalid"), false),
        ] {
            fs::write(&path, general).unwrap();
            let error = load(&path).unwrap_err().to_string();
            for field in [
                "alertmanager.yml:teams_dir",
                "payments/alertmanager.yml:owner_groups[1]",
                "payments/alertmanager.yml:route.receivers",
                "payments/alertmanager.yml:route.routes[0].selector",
                "platform/alertmanager.yml",
            ] {
                assert!(error.contains(field), "{error}");
            }
            assert_eq!(error.contains("route.group_wait"), !valid, "{error}");
            // Interval resolution requires the general configuration.
            assert_eq!(error.contains("undefined time interval"), valid, "{error}");
        }
    }

    #[test]
    fn repairing_an_unchanged_team_updates_partial_status() {
        let (tmp, path) = example();
        let first = load(&path).unwrap();
        let dir = tmp.path().join("teams");
        let bad = dir.join("payments/alertmanager.yml");
        fs::write(&bad, "invalid").unwrap();
        fs::create_dir(dir.join("new")).unwrap();
        fs::write(&path, GENERAL.replace("5s", "7s")).unwrap();
        let partial = reload(&path, &first).unwrap();
        fs::write(&bad, LOCAL).unwrap();
        let repaired = reload(&path, &partial).unwrap();
        assert!(repaired.report.retained.is_empty());
        assert_eq!(repaired.report.skipped, [TeamId::parse("new").unwrap()]);
        assert!(reload(&path, &repaired).is_err());
    }

    #[test]
    fn stray_directory_cannot_block_updates_or_mask_team_removal() {
        let (tmp, path) = example();
        let first = load(&path).unwrap();
        let dir = tmp.path().join("teams");
        fs::create_dir(dir.join("payments.bak")).unwrap();
        fs::write(&path, GENERAL.replace("5s", "9s")).unwrap();
        assert!(load(&path).is_err());
        let partial = reload(&path, &first).unwrap();
        assert!(partial.report.errors[0].contains("payments.bak"));
        fs::rename(dir.join("payments"), dir.join("payments.old")).unwrap();
        assert!(reload(&path, &partial).is_err());
    }

    #[test]
    fn strict_load_reports_every_bad_file_and_field() {
        let (tmp, path) = example();
        fs::write(
            tmp.path().join("teams/payments/alertmanager.yml"),
            LOCAL.replace("receivers: {pagerduty: page}", "receivers: {pagerduty: []}"),
        )
        .unwrap();
        fs::write(
            tmp.path().join("teams/platform/alertmanager.yml"),
            "global: {}\nroute: {name: fallback, receivers: {pagerduty: page}}",
        )
        .unwrap();
        let err = load(&path).unwrap_err().to_string();
        for field in [
            "payments/alertmanager.yml:route.routes[0].receivers.pagerduty",
            "platform/alertmanager.yml:global",
            "platform/alertmanager.yml:route.routes",
        ] {
            assert!(err.contains(field), "{err}");
        }
        fs::write(&path, GENERAL.replace("teams_dir: teams", "")).unwrap();
        assert!(load(&path).unwrap_err().to_string().contains("teams_dir"));
    }

    #[test]
    fn teams_resolve_global_intervals_and_report_invalid_routes() {
        let (tmp, path) = example();
        fs::write(
            &path,
            format!("{GENERAL}time_intervals: [{{name: always, time_intervals: [{{}}]}}]\n"),
        )
        .unwrap();
        let dir = tmp.path().join("teams/platform");
        let team = dir.join("alertmanager.yml");
        let yaml = r#"
route:
  name: root
  routes:
    - {name: muted, selector: 'true', receivers: {pagerduty: page}, mute_time_intervals: [always]}
"#;
        fs::write(&team, yaml).unwrap();
        let cfg = load(&path).unwrap();
        let platform = &cfg.teams[&TeamId::parse("platform").unwrap()];
        assert_eq!(
            platform.root.routes[0].mute_time_intervals[0].name(),
            "always"
        );
        fs::write(
            &team,
            yaml.replace(
                "receivers: {pagerduty: page}",
                "active_time_intervals: [unknown]",
            )
            .replace("'true'", "'bad('"),
        )
        .unwrap();
        let err = load(&path).unwrap_err().to_string();
        for key in [
            "route.routes[0].selector",
            "route.routes[0].active_time_intervals",
        ] {
            assert!(
                err.contains(&format!("platform/alertmanager.yml:{key}")),
                "{err}"
            );
        }
    }

    #[test]
    fn partial_reload_rejects_empty_discovery() {
        let (tmp, path) = example();
        let first = load(&path).unwrap();
        fs::write(
            tmp.path().join("teams/payments/alertmanager.yml"),
            "invalid",
        )
        .unwrap();
        assert!(reload(&path, &first).is_err());
        fs::rename(tmp.path().join("teams"), tmp.path().join("backup")).unwrap();
        fs::create_dir(tmp.path().join("teams")).unwrap();
        assert!(
            reload(&path, &first)
                .unwrap_err()
                .to_string()
                .contains("no team configurations")
        );
    }

    #[test]
    fn equivalent_directory_paths_preserve_route_identity_and_settings() {
        let (_tmp, path) = example();
        let first = load(&path).unwrap();
        fs::write(
            &path,
            GENERAL.replace("teams_dir: teams", "teams_dir: ./teams"),
        )
        .unwrap();
        let reloaded = reload(&path, &first).unwrap();
        for (id, team) in &first.teams {
            let routes = &reloaded.teams[id].root.routes;
            let labels = [("service".into(), "checkout".into())].into();
            assert_eq!(
                routes[0].group_key(&labels),
                team.root.routes[0].group_key(&labels)
            );
            assert_eq!(routes[0].group_wait, std::time::Duration::from_secs(5));
            assert_eq!(routes[1].receivers["slack"], "audit");
        }
        assert_eq!(reloaded.route.receivers["slack"], "other");
    }

    #[test]
    fn partial_reload_reuses_last_good_locals_rebinding_defaults_and_recovers() {
        let (tmp, path) = example();
        let first = load(&path).unwrap();
        let bad = tmp.path().join("teams/payments/alertmanager.yml");
        let other = tmp.path().join("teams/platform/alertmanager.yml");
        let new = tmp.path().join("teams/new");
        fs::create_dir(&new).unwrap();
        fs::write(&bad, "not a team").unwrap();
        assert!(reload(&path, &first).is_err());
        fs::write(&other, LOCAL.replace(": page}", ": pager}")).unwrap();
        let second = reload(&path, &first).unwrap();
        assert!(second.report.is_partial());
        assert_eq!(second.report.applied, [TeamId::parse("platform").unwrap()]);
        assert_eq!(second.report.errors.len(), 2);
        assert!(second.warnings.is_empty());
        assert_eq!(second.report.retained, [TeamId::parse("payments").unwrap()]);
        assert_eq!(second.report.skipped, [TeamId::parse("new").unwrap()]);
        let destination = |cfg: &Config, id: &str| {
            cfg.teams[&TeamId::parse(id).unwrap()].root.routes[0].receivers["pagerduty"].clone()
        };
        assert_eq!(destination(&second, "platform"), "pager");
        assert_eq!(destination(&first, "platform"), "page");
        assert_eq!(destination(&second, "payments"), "page");
        fs::remove_file(&bad).unwrap();
        fs::write(&path, GENERAL.replace("5s", "12s")).unwrap();
        let third = reload(&path, &second).unwrap();
        assert_eq!(third.report.retained, second.report.retained);
        assert!(
            third
                .report
                .errors
                .iter()
                .any(|e| e.contains("payments/alertmanager.yml") && e.contains("cannot read"))
        );
        assert_eq!(
            third.teams[&TeamId::parse("payments").unwrap()]
                .root
                .group_wait,
            std::time::Duration::from_secs(12)
        );
        fs::write(&path, GENERAL).unwrap();
        fs::write(&bad, LOCAL).unwrap();
        fs::remove_dir(new).unwrap();
        let recovered = reload(&path, &third).unwrap();
        assert!(!recovered.report.is_partial());
        fs::rename(bad.parent().unwrap(), tmp.path().join("gone")).unwrap();
        let removed = reload(&path, &recovered).unwrap();
        assert_eq!(removed.report.removed, [TeamId::parse("payments").unwrap()]);
        assert!(removed.warnings.is_empty());
    }
}
