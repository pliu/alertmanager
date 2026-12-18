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
    version: [u8; 32],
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

fn parse_team(yaml: &str) -> Result<(Value, Validation), ConfigError> {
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

/// Rebind the retained tree to the new timing defaults and time intervals.
fn rebind(id: &TeamId, old: &Team, base: &Config) -> Result<(Team, Vec<String>), ConfigError> {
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
    .map_err(|error| at(&old.path, error))
}

mod selection;
pub use selection::{load, reload};

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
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
    fn invalid_team_names_always_identify_the_general_file() {
        let (tmp, path) = example();
        fs::create_dir(tmp.path().join("teams/invalid.name")).unwrap();
        for general in [GENERAL.to_owned(), GENERAL.replace("5s", "invalid")] {
            fs::write(&path, general).unwrap();
            assert!(
                load(&path)
                    .unwrap_err()
                    .to_string()
                    .contains("alertmanager.yml:teams_dir")
            );
        }
    }

    #[test]
    fn team_root_receivers_are_invalid_and_independent_errors_are_collected() {
        let (tmp, path) = example();
        let root = tmp.path().join("teams");
        fs::write(
            root.join("payments/alertmanager.yml"),
            LOCAL.replace("name: root", "name: root\n  receivers: {slack: ignored}"),
        )
        .unwrap();
        let error = load(&path).unwrap_err().to_string();
        assert!(
            error.contains("payments/alertmanager.yml:route.receivers"),
            "{error}"
        );
        fs::write(&path, GENERAL.replace("5s", "invalid")).unwrap();
        fs::write(root.join("platform/alertmanager.yml"), "route: [").unwrap();
        let error = load(&path).unwrap_err().to_string();
        for field in [
            "route.group_wait",
            "payments/alertmanager.yml:route.receivers",
            "platform/alertmanager.yml",
        ] {
            assert!(error.contains(field), "{error}");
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
    fn compiles_defaults_and_independent_maps() {
        let (_tmp, path) = example();
        let config = load(&path).unwrap();
        assert!(config.warnings.is_empty());
        assert_eq!(config.route.receivers["slack"], "other");
        for team in config.teams.values() {
            let branch = &team.root.routes[0];
            assert_eq!(branch.group_wait, std::time::Duration::from_secs(5));
            assert_eq!(branch.receivers["pagerduty"], "page");
            assert_eq!(team.root.routes[1].receivers["slack"], "audit");
        }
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
                .contains("no team directories")
        );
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
