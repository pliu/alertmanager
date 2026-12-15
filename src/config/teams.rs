use super::{
    Config, ConfigError, Problem, Receiver, RouteConfig, Scope, TeamId, Validation, route, yaml,
};
use serde_yaml_ng::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Debug)]
pub struct Team {
    pub root: RouteConfig,
    pub path: PathBuf,
    pub declaration: Value,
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

/// Strict startup and offline validation. All files must be usable.
pub fn load_teams(path: &Path) -> Result<Config, ConfigError> {
    let source = super::source::Source::read(path.to_owned());
    let base = source.base().to_owned();
    let value = yaml::read(&source.yaml?).map_err(|e| at(path, e))?;
    let mut config =
        super::compile_general(&value, &base, Some(Scope::Shared)).map_err(|e| at(path, e))?;
    let dir = yaml::Node::root(&value)
        .text("teams_dir")
        .ok_or_else(|| at(path, Problem::new("teams_dir", "required field").into()))?;
    let sources = super::source::discover(&base, dir).map_err(|e| at(path, e))?;
    let mut problems = Vec::new();
    for (id, source) in sources {
        let result = source.yaml.and_then(|yaml| {
            compile_team(&id, &source.path, &yaml, &config).map_err(|e| at(&source.path, e))
        });
        match result {
            Err(e) => problems.extend(e.problems),
            Ok((team, warnings)) => {
                config.warnings.extend(
                    warnings
                        .into_iter()
                        .map(|w| format!("{}:{w}", source.path.display())),
                );
                config.teams.insert(id, team);
            }
        }
    }
    if !problems.is_empty() {
        return Err(ConfigError { problems });
    }
    for team in config.teams.values() {
        config.receivers.extend(team.receivers.clone());
    }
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
}
