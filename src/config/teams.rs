use super::{Config, ConfigError, Receiver, RouteConfig, Scope, TeamId, Validation, route, yaml};
use serde_yaml_ng::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Debug)]
pub struct Team {
    pub root: RouteConfig,
    pub path: PathBuf,
    declaration: Value,
    version: [u8; 32],
    receivers: BTreeMap<String, Arc<Receiver>>,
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

fn compile_team(
    id: &TeamId,
    path: &Path,
    yaml: &str,
    base: &Config,
) -> Result<(Team, Vec<String>), ConfigError> {
    let value = yaml::read(yaml)?;
    let mut check = Validation {
        problems: yaml::check_team(&value)?,
        warnings: Vec::new(),
    };
    let node = yaml::Node::root(&value);
    let receivers = super::receivers(
        &node,
        path.parent().unwrap_or(Path::new("")),
        Some(Scope::Team(id)),
        &mut check,
    );
    let Some(route) = check.required(&node, "route") else {
        return Err(ConfigError {
            problems: check.problems,
        });
    };
    let declaration = value["route"].clone();
    let root = compile_root(id, &route, &receivers, base, &mut check);
    if !check.problems.is_empty() {
        return Err(ConfigError {
            problems: check.problems,
        });
    }
    Ok((
        Team {
            root,
            path: path.to_owned(),
            version: Sha256::digest(yaml).into(),
            declaration,
            receivers,
        },
        check.warnings,
    ))
}

fn compile_root(
    id: &TeamId,
    node: &yaml::Node<'_>,
    receivers: &BTreeMap<String, Arc<Receiver>>,
    base: &Config,
    check: &mut Validation,
) -> RouteConfig {
    let available = base
        .receivers
        .keys()
        .chain(receivers.keys())
        .cloned()
        .collect();
    route::compile_team(
        node,
        id,
        &available,
        &base.route,
        &base.time_intervals,
        check,
    )
}

fn unused(config: &mut Config) {
    fn collect(route: &RouteConfig, used: &mut BTreeSet<String>) {
        used.insert(route.receiver.clone());
        for child in &route.routes {
            collect(child, used);
        }
    }
    let mut used = BTreeSet::new();
    collect(&config.route, &mut used);
    for team in config.teams.values() {
        collect(&team.root, &mut used);
    }
    for name in config.receivers.keys().filter(|n| !used.contains(*n)) {
        config.warnings.push(format!("unused receiver {name:?}"));
    }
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

/// The old team owns its compiled receivers, including TLS material. Rebind
/// only the route declaration against the candidate's shared dependencies.
fn rebind(id: &TeamId, old: &Team, base: &Config) -> Result<(Team, Vec<String>), ConfigError> {
    let mut check = Validation {
        problems: vec![],
        warnings: vec![],
    };
    let node = yaml::Node::route(&old.declaration);
    let root = compile_root(id, &node, &old.receivers, base, &mut check);
    if !check.problems.is_empty() {
        return Err(at(
            &old.path,
            ConfigError {
                problems: check.problems,
            },
        ));
    }
    Ok((
        Team {
            root,
            path: old.path.clone(),
            declaration: old.declaration.clone(),
            receivers: old.receivers.clone(),
            version: old.version,
        },
        check.warnings,
    ))
}

/// Strict startup and offline validation. All files must be usable.
pub fn load_teams(path: &Path) -> Result<Config, ConfigError> {
    select(path, None)
}

pub fn reload_teams(path: &Path, previous: &Config) -> Result<Config, ConfigError> {
    select(path, Some(previous))
}

fn select(path: &Path, previous: Option<&Config>) -> Result<Config, ConfigError> {
    let source = super::source::Source::read(path.to_owned());
    let base = source.base().to_owned();
    let general = source.yaml?;
    let value = yaml::read(&general).map_err(|e| at(path, e))?;
    let mut config =
        super::compile_general(&value, &base, Some(Scope::Shared)).map_err(|e| at(path, e))?;
    let dir = yaml::Node::root(&value)
        .text("teams_dir")
        .expect("validated teams directory");
    config.teams_dir = dir.to_owned();
    let sources = super::source::discover(&base, dir).map_err(|e| at(path, e))?;
    if let Some(old) = previous {
        config.report.removed = old
            .teams
            .keys()
            .filter(|id| !sources.contains_key(*id))
            .cloned()
            .collect();
    }
    let mut problems = Vec::new();
    let mut fatal = false;
    for (id, source) in sources {
        let result = source.yaml.and_then(|yaml| {
            compile_team(&id, &source.path, &yaml, &config).map_err(|e| at(&source.path, e))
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
                match rebind(&id, old, &config) {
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
    // Include startup-loaded TLS assets so rotating a certificate alone
    // remains an applicable edit even with another team's broken YAML.
    let mut version = Sha256::new();
    version.update(Sha256::digest(general));
    for (id, team) in &config.teams {
        version.update(Sha256::digest(id.as_str()));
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
    config.version = version.finalize().into();
    if !problems.is_empty() && previous.is_some_and(|old| old.version == config.version) {
        return Err(ConfigError { problems });
    }
    config.report.errors = problems.iter().map(ToString::to_string).collect();
    unused(&mut config);
    Ok(config)
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    const GENERAL: &str = "teams_dir: teams\nroute: {receiver: other, group_wait: 5s}\nreceivers: [{name: other}, {name: audit}]\n";
    const LOCAL: &str = r#"
route:
  routes:
    - {selector: 'true', receiver: page, continue: true}
    - {selector: 'true', receiver: shared/audit}
receivers:
  - name: page
    webhook_configs: [{url_file: hook.url}]
"#;
    fn example() -> (tempfile::TempDir, PathBuf) {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("alertmanager.yml");
        fs::write(&path, GENERAL).unwrap();
        for id in ["payments", "platform"] {
            let dir = tmp.path().join("teams").join(id);
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("alertmanager.yml"), LOCAL).unwrap();
            fs::write(dir.join("hook.url"), format!("https://example.org/{id}")).unwrap();
        }
        (tmp, path)
    }
    #[test]
    fn compiles_defaults_local_files_and_shared_refs() {
        let (_tmp, path) = example();
        let config = load_teams(&path).unwrap();
        assert!(config.warnings.is_empty());
        assert_eq!(config.route.receiver, "shared/other");
        for (id, team) in &config.teams {
            let branch = &team.root.routes[0];
            assert_eq!(branch.group_wait, std::time::Duration::from_secs(5));
            assert_eq!(branch.receiver, format!("{id}/page"));
            assert_eq!(team.root.routes[1].receiver, "shared/audit");
            assert_eq!(
                config.receivers[&branch.receiver].webhooks[0]
                    .read_url()
                    .unwrap()
                    .expose(),
                format!("https://example.org/{id}")
            );
        }
    }

    #[test]
    fn strict_load_reports_every_bad_file_and_field() {
        let (tmp, path) = example();
        fs::write(
            tmp.path().join("teams/payments/alertmanager.yml"),
            LOCAL.replace("receiver: page", "receiver: platform/page"),
        )
        .unwrap();
        fs::write(
            tmp.path().join("teams/platform/alertmanager.yml"),
            "global: {}\nroute: {receiver: page}",
        )
        .unwrap();
        let err = load_teams(&path).unwrap_err().to_string();
        for field in [
            "payments/alertmanager.yml:route.routes[0].receiver",
            "platform/alertmanager.yml:global",
            "platform/alertmanager.yml:route.receiver",
            "platform/alertmanager.yml:route.routes",
        ] {
            assert!(err.contains(field), "{err}");
        }
        fs::write(&path, GENERAL.replace("teams_dir: teams", "")).unwrap();
        assert!(
            load_teams(&path)
                .unwrap_err()
                .to_string()
                .contains("teams_dir")
        );
    }

    #[test]
    fn team_credentials_tls_and_intervals_resolve_in_their_declaring_scope() {
        let (tmp, path) = example();
        fs::write(
            &path,
            format!("{GENERAL}time_intervals: [{{name: always, time_intervals: [{{}}]}}]\n"),
        )
        .unwrap();
        let dir = tmp.path().join("teams/platform");
        let ca = rcgen::generate_simple_self_signed(["localhost".into()]).unwrap();
        fs::write(dir.join("ca.pem"), ca.cert.pem()).unwrap();
        fs::write(dir.join("token"), "PRIVATE_TOKEN").unwrap();
        let team = dir.join("alertmanager.yml");
        let yaml = r#"
route:
  routes:
    - {selector: 'true', receiver: page, mute_time_intervals: [always]}
receivers:
  - name: page
    webhook_configs:
      - url: https://example.org/PRIVATE_URL
        http_config:
          authorization: {credentials_file: token}
          tls_config: {ca_file: ca.pem}
"#;
        fs::write(&team, yaml).unwrap();
        let cfg = load_teams(&path).unwrap();
        let hook = &cfg.receivers["platform/page"].webhooks[0];
        assert_eq!(
            hook.read_credentials().unwrap().unwrap().expose(),
            "PRIVATE_TOKEN"
        );
        assert!(!cfg.to_redacted_yaml().contains("PRIVATE"));
        fs::write(
            &team,
            yaml.replace("ca.pem", "missing.pem")
                .replace("receiver: page", "receiver: shared/unknown")
                .replace("'true'", "'bad('"),
        )
        .unwrap();
        let err = load_teams(&path).unwrap_err().to_string();
        assert!(!err.contains("PRIVATE"));
        for key in [
            "route.routes[0].selector",
            "route.routes[0].receiver",
            "receivers[0].webhook_configs[0].http_config.tls_config.ca_file",
        ] {
            assert!(
                err.contains(&format!("platform/alertmanager.yml:{key}")),
                "{err}"
            );
        }
    }

    #[test]
    fn partial_reload_detects_rotated_ca_and_rejects_empty_discovery() {
        let (tmp, path) = example();
        let dir = tmp.path().join("teams/platform");
        let rotate = || {
            fs::write(
                dir.join("ca.pem"),
                rcgen::generate_simple_self_signed(["localhost".into()])
                    .unwrap()
                    .cert
                    .pem(),
            )
            .unwrap()
        };
        rotate();
        fs::write(
            dir.join("alertmanager.yml"),
            LOCAL.replace(
                "url_file: hook.url",
                "url_file: hook.url, http_config: {tls_config: {ca_file: ca.pem}}",
            ),
        )
        .unwrap();
        let first = load_teams(&path).unwrap();
        fs::write(
            tmp.path().join("teams/payments/alertmanager.yml"),
            "invalid",
        )
        .unwrap();
        assert!(reload_teams(&path, &first).is_err());
        rotate();
        assert!(reload_teams(&path, &first).unwrap().report.is_partial());
        fs::rename(tmp.path().join("teams"), tmp.path().join("backup")).unwrap();
        fs::create_dir(tmp.path().join("teams")).unwrap();
        assert!(
            reload_teams(&path, &first)
                .unwrap_err()
                .to_string()
                .contains("no team directories")
        );
    }

    #[test]
    fn partial_reload_reuses_last_good_locals_rebinding_defaults_and_recovers() {
        let (tmp, path) = example();
        let first = load_teams(&path).unwrap();
        let bad = tmp.path().join("teams/payments/alertmanager.yml");
        let other = tmp.path().join("teams/platform/alertmanager.yml");
        let new = tmp.path().join("teams/new");
        fs::create_dir(&new).unwrap();
        fs::write(&bad, "not a team").unwrap();
        assert!(reload_teams(&path, &first).is_err());
        fs::write(&other, LOCAL.replace("page", "pager")).unwrap();
        let second = reload_teams(&path, &first).unwrap();
        assert!(second.report.is_partial());
        assert_eq!(second.report.applied, [TeamId::parse("platform").unwrap()]);
        assert_eq!(second.report.errors.len(), 2);
        assert!(second.warnings.is_empty());
        assert_eq!(second.report.retained, [TeamId::parse("payments").unwrap()]);
        assert_eq!(second.report.skipped, [TeamId::parse("new").unwrap()]);
        assert!(second.receivers.contains_key("platform/pager"));
        assert!(first.receivers.contains_key("platform/page"));
        assert!(Arc::ptr_eq(
            &second.receivers["payments/page"],
            &first.receivers["payments/page"]
        ));
        fs::remove_file(&bad).unwrap();
        fs::write(&path, GENERAL.replace("5s", "12s")).unwrap();
        let third = reload_teams(&path, &second).unwrap();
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
        fs::write(&path, GENERAL.replace(", {name: audit}", "")).unwrap();
        fs::write(&other, LOCAL.replace("shared/audit", "shared/other")).unwrap();
        assert!(
            reload_teams(&path, &third)
                .unwrap_err()
                .to_string()
                .contains("undefined receiver")
        );
        fs::write(&path, GENERAL).unwrap();
        fs::write(&bad, LOCAL).unwrap();
        fs::remove_dir(new).unwrap();
        let recovered = reload_teams(&path, &third).unwrap();
        assert!(!recovered.report.is_partial());
        fs::rename(bad.parent().unwrap(), tmp.path().join("gone")).unwrap();
        let removed = reload_teams(&path, &recovered).unwrap();
        assert_eq!(removed.report.removed, [TeamId::parse("payments").unwrap()]);
        assert_eq!(removed.warnings, [r#"unused receiver "shared/audit""#]);
    }
}
