use std::{collections::BTreeSet, fs};

use chrono::{DateTime, TimeZone, Utc};
use serde_yaml_ng::Value;
use tempfile::tempdir;

fn parse(yaml: &str, base: &Path) -> Result<Config, ConfigError> {
    let mut config = general_fixture(yaml, base)?;
    teams::unused(&mut config);
    Ok(config)
}
use super::*;

const BASIC: &str = "route: {name: fallback, receiver: default}\nreceivers: [{name: default}]\n";

fn config(yaml: &str) -> Config {
    parse(yaml, Path::new(".")).unwrap()
}

fn errors(yaml: &str) -> ConfigError {
    parse(yaml, Path::new(".")).unwrap_err()
}

fn paths(error: &ConfigError) -> BTreeSet<&str> {
    error
        .problems
        .iter()
        .map(|problem| problem.path.as_str())
        .collect()
}

fn check_paths(error: &ConfigError, expected: &[&str]) {
    assert_eq!(paths(error), expected.iter().copied().collect(), "{error}");
    assert_eq!(error.problems.len(), expected.len(), "{error}");
}

fn load_example(directory: &Path, markdown: &str) -> Config {
    for file in ["alertmanager.yml", "teams/data/alertmanager.yml"] {
        let marker = format!("```yaml\n# {file}\n");
        let yaml = markdown
            .split_once(&marker)
            .and_then(|(_, text)| text.split_once("```"))
            .unwrap_or_else(|| panic!("missing example for {file}"))
            .0;
        let path = directory.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, yaml).unwrap();
    }
    let path = directory.join("alertmanager.yml");
    load(&path).unwrap()
}

#[test]
fn loads_both_approved_examples() {
    let overview = load_example(
        tempdir().unwrap().path(),
        include_str!("../../docs/architecture/alertmanager-in-rust/overview.md"),
    );
    assert_eq!(
        overview.teams.values().next().unwrap().root.routes[0].receiver,
        "data/db-oncall"
    );
    assert_eq!(
        overview.inhibit_rules[0].selector.join_labels(),
        &[("cluster".into(), "cluster".into())]
    );
    assert!(overview.warnings.is_empty());

    let directory = tempdir().unwrap();
    let ca = rcgen::generate_simple_self_signed(["ca.internal".into()]).unwrap();
    let client = rcgen::generate_simple_self_signed(["client.internal".into()]).unwrap();
    fs::write(directory.path().join("ca.pem"), ca.cert.pem()).unwrap();
    fs::write(directory.path().join("client.pem"), client.cert.pem()).unwrap();
    fs::write(
        directory.path().join("client.key"),
        client.signing_key.serialize_pem(),
    )
    .unwrap();
    let config = load_example(
        directory.path(),
        include_str!("../../docs/architecture/alertmanager-in-rust/modules/config.md"),
    );
    let mut effective = yaml::GENERAL.read(&config.to_redacted_yaml()).unwrap();
    let teams = effective.as_mapping_mut().unwrap().remove("teams").unwrap();
    assert!(teams["data"].is_mapping());
    for route in teams.as_mapping().unwrap().values() {
        let mut team = Value::Mapping(Default::default());
        team["route"] = route.clone();
        assert_eq!(yaml::TEAM.check(&team).unwrap(), vec![]);
    }
    assert_eq!(yaml::GENERAL.check(&effective).unwrap(), vec![]);
    let webhook = &config.receivers["shared/db"].webhooks[0];
    let tls = &webhook.http_config.tls_config;
    assert_eq!(tls.ca_certificates[0].as_ref(), ca.cert.der().as_ref());
    assert!(!tls.use_builtin_roots());
    assert!(super::TlsConfig::default().use_builtin_roots());
    assert!(tls.identity.is_some());
    assert!(webhook.read_credentials().is_err());
    assert!(
        config.time_intervals["weekends"]
            .contains(Utc.with_ymd_and_hms(2026, 12, 4, 23, 0, 0).unwrap())
    );
    assert!(
        !config.time_intervals["weekends"]
            .contains(Utc.with_ymd_and_hms(2026, 12, 4, 21, 0, 0).unwrap())
    );
    assert!(config.warnings.is_empty());
}

#[test]
fn defaults_and_warnings() {
    let minimal = config(BASIC);
    assert_eq!(minimal.global.resolve_timeout, Duration::from_secs(300));
    assert_eq!(minimal.route.group_by, GroupBy::Labels(BTreeSet::new()));
    assert_eq!(minimal.route.group_wait, Duration::from_secs(30));
    assert_eq!(minimal.route.group_interval, Duration::from_secs(300));
    assert_eq!(minimal.route.repeat_interval, Duration::from_secs(14_400));
    assert!(!minimal.route.continue_matching);
    assert!(minimal.route.selector.is_none());
    assert!(minimal.receivers["shared/default"].webhooks.is_empty());
    assert!(minimal.inhibit_rules.is_empty());
    assert!(minimal.time_intervals.is_empty());
    assert!(minimal.warnings.is_empty());

    let config = config(
        r#"
route: {name: fallback, receiver: default, repeat_interval: 1m}
receivers:
  - name: default
    webhook_configs:
      - url: https://hooks.internal/test
        http_config: {authorization: {credentials: token}}
  - name: unused
inhibit_rules:
  - selector: source.labels.node == target.labels.node
  - selector: source.labels.alertname == "Down"
time_intervals:
  - name: midnight
    time_intervals: [{times: [{start_time: "00:00", end_time: "00:01"}]}]
"#,
    );
    let webhook = &config.receivers["shared/default"].webhooks[0];
    assert!(webhook.send_resolved);
    assert_eq!(webhook.timeout, Duration::from_secs(10));
    assert!(!webhook.http_config.tls_config.insecure_skip_verify);
    assert_eq!(
        webhook.http_config.authorization.as_ref().unwrap().scheme,
        "Bearer"
    );
    assert!(webhook.read_password().unwrap().is_none());
    assert_eq!(config.inhibit_rules[0].name, "rule-1");
    assert_eq!(config.inhibit_rules[1].name, "rule-2");
    assert!(config.time_intervals["midnight"].contains(DateTime::UNIX_EPOCH));
    assert_eq!(config.warnings.len(), 3);
    for phrase in [
        "repeat_interval is shorter than group_interval",
        "unused receiver",
        "compares every pair of alerts",
    ] {
        assert!(
            config
                .warnings
                .iter()
                .any(|warning| warning.contains(phrase)),
            "{phrase}"
        );
    }
}

#[test]
fn inherits_only_the_route_settings_that_can_be_inherited() {
    let mut config = config(
        r#"
route:
  name: fallback
  receiver: default
  group_by: ['...']
  group_wait: 7s
  group_interval: 2m
  repeat_interval: 1h
receivers: [{name: default}, {name: other}]
time_intervals: [{name: weekends, time_intervals: [{}]}]
"#,
    );
    add_test_team(
        &mut config,
        r#"route:
  name: root
  routes:
    - name: parent
      selector: 'true'
      receiver: shared/other
      continue: true
      group_wait: 0
      mute_time_intervals: [weekends]
      active_time_intervals: [weekends]
      routes:
        - name: child
          selector: 'true'
          group_by: []
          group_interval: 8m
          routes:
            - name: leaf
              selector: 'true'
"#,
    )
    .unwrap();
    let root = &config.teams.values().next().unwrap().root;
    let child = &root.routes[0];
    let grandchild = &child.routes[0];
    let great_grandchild = &grandchild.routes[0];
    assert_eq!(root.group_by, GroupBy::All);
    assert_eq!(child.group_by, GroupBy::All);
    assert_eq!(
        child
            .mute_time_intervals
            .iter()
            .map(|t| t.name())
            .collect::<Vec<_>>(),
        ["weekends"]
    );
    assert_eq!(
        child
            .active_time_intervals
            .iter()
            .map(|t| t.name())
            .collect::<Vec<_>>(),
        ["weekends"]
    );
    assert!(child.continue_matching);
    for descendant in [grandchild, great_grandchild] {
        assert_eq!(descendant.receiver, "shared/other");
        assert_eq!(descendant.group_by, GroupBy::Labels(BTreeSet::new()));
        assert_eq!(descendant.group_wait, Duration::ZERO);
        assert_eq!(descendant.group_interval, Duration::from_secs(480));
        assert_eq!(descendant.repeat_interval, Duration::from_secs(3600));
        assert!(descendant.mute_time_intervals.is_empty());
        assert!(descendant.active_time_intervals.is_empty());
        assert!(!descendant.continue_matching);
    }

    let effective = config.to_redacted_yaml();
    let yaml: Value = serde_yaml_ng::from_str(&effective).unwrap();
    let effective_grandchild = &yaml["teams"]["test"]["routes"][0]["routes"][0];
    assert_eq!(
        effective_grandchild["receiver"].as_str(),
        Some("shared/other")
    );
    assert_eq!(effective_grandchild["group_wait"].as_str(), Some("0s"));
    assert_eq!(effective_grandchild["group_interval"].as_str(), Some("8m"));
    assert_eq!(effective_grandchild["repeat_interval"].as_str(), Some("1h"));
    assert_eq!(effective_grandchild["continue"].as_bool(), Some(false));
    assert!(
        effective_grandchild["group_by"]
            .as_sequence()
            .unwrap()
            .is_empty()
    );
    assert!(yaml["route"].get("continue").is_none());
}

#[test]
fn structural_errors_collect_siblings_and_respect_the_document_schema() {
    let error = errors(
        "global: {resolve_timeout: 5, max_groups: -1}\nroute: {name: 1}\nreceivers: [null, {name: false}]",
    );
    check_paths(
        &error,
        &[
            "global.resolve_timeout",
            "global.max_groups",
            "route.name",
            "receivers[0]",
            "receivers[1].name",
        ],
    );
    let duplicate = yaml::TEAM
        .read("route: {routes: [{selector: true, selector: false}]}")
        .unwrap_err();
    check_paths(&duplicate, &["route.routes[0].selector"]);
    let general_only = "global: {}\nglobal: {}";
    check_paths(&yaml::TEAM.read(general_only).unwrap_err(), &[""]);
    check_paths(&yaml::GENERAL.read(general_only).unwrap_err(), &["global"]);
}

#[test]
fn structural_errors_report_one_problem_with_its_path() {
    let directory = tempdir().unwrap();
    assert!(
        load(&directory.path().join("missing"))
            .unwrap_err()
            .to_string()
            .contains("missing")
    );
    for (yaml, path) in [
        ("", ""),
        ("[]", ""),
        ("route: [bad", "route"),
        ("route: {}\n---\nreceivers: []", ""),
        ("route: null\nreceivers: []", "route"),
        (
            "route: {name: root, routes: [{name: main, selector: true}]}\nreceivers: [{}]",
            "route.routes[0].selector",
        ),
        (
            "route: {name: root, routes: [null]}\nreceivers: []",
            "route.routes[0]",
        ),
        ("route: {}\nreceivers: {name: default}", "receivers"),
        ("global: {max_groups: -1}", "global.max_groups"),
    ] {
        check_paths(&errors(yaml), &[path]);
    }
    let duplicate =
        errors("route: {name: fallback, receiver: default, receiver: other}\nreceivers: []");
    check_paths(&duplicate, &["route.receiver"]);
    assert!(duplicate.to_string().contains("duplicate YAML key"));
    let nested = errors("receivers: [{name: r, extra: {duplicate: 1, duplicate: 2}}]");
    check_paths(&nested, &["receivers[0].extra"]);
}

#[test]
fn rejects_removed_webhook_limit() {
    for limit in [0, 1] {
        let error = errors(&format!(
            "route: {{name: fallback, receiver: r}}\nreceivers: [{{name: r, webhook_configs: [{{url: https://example.org, max_alerts: {limit}}}]}}]"
        ));
        check_paths(&error, &["receivers[0].webhook_configs[0].max_alerts"]);
        assert!(error.to_string().contains("unknown key"));
    }
}

#[test]
fn route_names_are_required_and_unique_throughout_each_tree() {
    check_paths(
        &errors("route: {receiver: default}\nreceivers: [{name: default}]"),
        &["route.name"],
    );
    let mut base = config(BASIC);
    let error = add_test_team(
        &mut base,
        r#"
route:
  name: root
  routes:
    - name: checkout
      receiver: shared/default
      selector: 'true'
      routes:
        - {name: root, selector: 'true'}
        - {selector: 'false'}
    - {name: checkout, receiver: shared/default, selector: 'true'}
    - {name: ' ', receiver: shared/default, selector: 'true'}
    - {name: 'bad/name', receiver: shared/default, selector: 'true'}
"#,
    )
    .unwrap_err();
    check_paths(
        &error,
        &[
            "route.routes[0].routes[0].name",
            "route.routes[0].routes[1].name",
            "route.routes[1].name",
            "route.routes[2].name",
            "route.routes[3].name",
        ],
    );
}

#[test]
fn reports_required_and_root_fields() {
    check_paths(&errors("{}"), &["route", "receivers"]);
    check_paths(
        &errors(
            r#"
route:
  name: fallback
  selector: 'true'
  continue: false
  mute_time_intervals: []
  active_time_intervals: []
receivers: [{}]
inhibit_rules: [{}]
time_intervals: [{}]
"#,
        ),
        &[
            "route.selector",
            "route.continue",
            "route.mute_time_intervals",
            "route.active_time_intervals",
            "route.receiver",
            "receivers[0].name",
            "inhibit_rules[0].selector",
            "time_intervals[0].name",
            "time_intervals[0].time_intervals",
        ],
    );
}

#[test]
fn collects_unrelated_errors_with_indexed_paths() {
    let error = add_test_team(
        &mut config(BASIC),
        r#"
route:
  name: root
  routes:
    - {name: first, selector: 'true', receiver: shared/default}
    - name: missing-interval
      selector: 'labels.team == "db"'
      receiver: shared/default
      mute_time_intervals: [missing]
    - {name: invalid-selector, selector: 'labels.team ==', receiver: shared/default}
    - {name: missing-selector, receiver: shared/default}
    - name: invalid-timing
      selector: 'true'
      receiver: shared/default
      active_time_intervals: [missing]
      group_wait: wrong
"#,
    )
    .unwrap_err();
    check_paths(
        &error,
        &[
            "route.routes[3].selector",
            "route.routes[4].active_time_intervals[0]",
            "route.routes[4].group_wait",
            "route.routes[1].mute_time_intervals[0]",
            "route.routes[2].selector",
        ],
    );
    let selector = error
        .problems
        .iter()
        .find(|p| p.path.ends_with(".selector"))
        .unwrap();
    assert!(selector.message.contains("line 1, column"), "{selector:?}");
}

#[test]
fn validates_names_references_groups_and_durations() {
    check_paths(
        &errors(
            r#"
global: {resolve_timeout: 0}
route:
  name: fallback
  receiver: missing
  group_by: ['...', cluster, cluster, ""]
  group_interval: 0s
  repeat_interval: 0
receivers:
  - name: default
    webhook_configs: [{url: "https://example.com", timeout: 0}]
  - name: default
  - name: ""
inhibit_rules:
  - name: rule-2
    selector: 'true'
  - selector: 'true'
  - name: ""
    selector: 'source.labels.node =='
time_intervals:
  - name: known
    time_intervals: []
  - name: known
    time_intervals: []
  - name: ""
    time_intervals: []
"#,
        ),
        &[
            "route.receiver",
            "route.group_by",
            "route.group_by[2]",
            "route.group_by[3]",
            "route.group_interval",
            "route.repeat_interval",
            "global.resolve_timeout",
            "receivers[0].webhook_configs[0].timeout",
            "receivers[1].name",
            "receivers[2].name",
            "inhibit_rules[1].name",
            "inhibit_rules[2].name",
            "inhibit_rules[2].selector",
            "time_intervals[1].name",
            "time_intervals[2].name",
        ],
    );
}

#[test]
fn reports_legacy_and_unsupported_keys_with_specific_messages() {
    let error = errors(
        r#"
templates: [old.tmpl]
other: value
route: {name: fallback, receiver: default, match: {}, match_re: {}, matchers: []}
receivers: [{name: default, email_configs: [], pagerduty_configs: []}]
inhibit_rules:
  - selector: 'true'
    source_match: {}
    source_match_re: {}
    source_matchers: []
    target_match: {}
    target_match_re: {}
    target_matchers: []
    equal: []
"#,
    );
    assert_eq!(error.problems.len(), 14);
    for problem in &error.problems {
        if problem.path.starts_with("route.") {
            assert!(problem.message.contains(r#"labels.team == "db""#));
        } else if problem.path.starts_with("inhibit_rules") {
            assert!(
                problem
                    .message
                    .contains("source.labels.team == target.labels.team")
            );
        } else if problem.path == "other" {
            assert_eq!(problem.message, "unknown key");
        } else {
            assert!(problem.message.contains("not supported"));
        }
    }
}

#[test]
fn collects_calendar_errors_within_one_entry() {
    check_paths(
        &errors(&format!(
            "{BASIC}{}",
            r#"
time_intervals:
  - name: work
    time_intervals:
      - location: Mars/Olympus
        times:
          - {start_time: '1:00', end_time: '25:00'}
          - {start_time: '17:00', end_time: '09:00'}
        weekdays: [funday, saturday:monday]
        days_of_month: [0]
        months: [13]
        years: ['2:1']
        another: !tag value
"#
        )),
        &[
            "time_intervals[0].time_intervals[0].location",
            "time_intervals[0].time_intervals[0].times[0].start_time",
            "time_intervals[0].time_intervals[0].times[0].end_time",
            "time_intervals[0].time_intervals[0].times[1]",
            "time_intervals[0].time_intervals[0].weekdays[0]",
            "time_intervals[0].time_intervals[0].weekdays[1]",
            "time_intervals[0].time_intervals[0].days_of_month[0]",
            "time_intervals[0].time_intervals[0].months[0]",
            "time_intervals[0].time_intervals[0].years[0]",
            "time_intervals[0].time_intervals[0].another",
        ],
    );
}

#[test]
fn collects_missing_time_range_endpoints_with_other_problems() {
    let error = errors(&format!(
        "{BASIC}{}",
        r#"
global: {resolve_timeout: 0, unexpected: true}
time_intervals:
  - name: work
    time_intervals:
      - times:
          - {start_time: '09:00'}
          - {end_time: '25:00'}
          - {}
"#
    ));
    check_paths(
        &error,
        &[
            "global.resolve_timeout",
            "global.unexpected",
            "time_intervals[0].time_intervals[0].times[0].end_time",
            "time_intervals[0].time_intervals[0].times[1].start_time",
            "time_intervals[0].time_intervals[0].times[1].end_time",
            "time_intervals[0].time_intervals[0].times[2].start_time",
            "time_intervals[0].time_intervals[0].times[2].end_time",
        ],
    );
    assert_eq!(
        error
            .problems
            .iter()
            .filter(|problem| problem.message == "required field")
            .count(),
        4
    );
}

#[test]
fn loads_combined_certificate_and_key_pem() {
    let directory = tempdir().unwrap();
    let identity = rcgen::generate_simple_self_signed(["webhook.internal".into()]).unwrap();
    let cert = identity.cert.pem();
    let key = identity.signing_key.serialize_pem();
    let combined = directory.path().join("combined.pem");
    let yaml = r#"
route: {name: fallback, receiver: r}
receivers:
  - name: r
    webhook_configs:
      - url: https://webhook.internal
        http_config:
          tls_config: {ca_file: combined.pem, cert_file: combined.pem, key_file: combined.pem}
"#;
    for pem in [format!("{cert}{key}"), format!("{key}{cert}")] {
        fs::write(&combined, pem).unwrap();
        let config = parse(yaml, directory.path()).unwrap();
        let tls = &config.receivers["shared/r"].webhooks[0]
            .http_config
            .tls_config;
        assert_eq!(tls.ca_certificates, [identity.cert.der().clone()]);
        assert!(tls.identity.is_some());
    }

    const TLS: &str = "receivers[0].webhook_configs[0].http_config.tls_config";
    let ca_path = format!("{TLS}.ca_file");
    let cert_path = format!("{TLS}.cert_file");
    let key_path = format!("{TLS}.key_file");
    for (pem, invalid_paths) in [
        (cert.clone(), vec![key_path.as_str()]),
        (key.clone(), vec![ca_path.as_str(), cert_path.as_str()]),
        (
            format!("{cert}{key}-----BEGIN PRIVATE KEY-----\nYQ==\n-----END PRIVATE KEY-----\n"),
            vec![key_path.as_str()],
        ),
        (
            format!("{cert}{key}-----BEGIN CERTIFICATE-----\nYQ==\n-----END CERTIFICATE-----\n"),
            vec![ca_path.as_str(), cert_path.as_str()],
        ),
    ] {
        fs::write(&combined, pem).unwrap();
        check_paths(&parse(yaml, directory.path()).unwrap_err(), &invalid_paths);
    }
}

#[test]
fn validates_webhook_combinations_urls_and_tls_files() {
    let directory = tempdir().unwrap();
    fs::write(directory.path().join("bad-ca"), "bad certificate").unwrap();
    fs::write(
        directory.path().join("bad-cert"),
        "-----BEGIN CERTIFICATE-----\nYQ==\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    fs::write(
        directory.path().join("bad-key"),
        "-----BEGIN PRIVATE KEY-----\nYQ==\n-----END PRIVATE KEY-----\n",
    )
    .unwrap();
    let yaml = r#"
route: {name: fallback, receiver: r}
receivers:
  - name: r
    webhook_configs:
      - url: "ftp://host/path"
        url_file: missing
        http_config:
          authorization: {credentials: token, credentials_file: missing}
          basic_auth: {username: http}
          tls_config: {ca_file: missing, cert_file: bad-cert, key_file: bad-key}
      - url: /relative
        http_config:
          authorization: {}
          basic_auth: {password: pass, password_file: missing}
          tls_config: {ca_file: bad-ca, key_file: missing}
      - http_config:
          tls_config: {cert_file: missing}
      - url: https:missing-authority
      - url: https:///missing-authority
"#;
    let error = parse(yaml, directory.path()).unwrap_err();
    let paths: Vec<_> = error
        .problems
        .iter()
        .map(|problem| {
            problem
                .path
                .strip_prefix("receivers[0].webhook_configs")
                .unwrap()
        })
        .collect();
    let expected = [
        "[0].url",
        "[0].url",
        "[0].http_config",
        "[0].http_config.authorization.credentials",
        "[0].http_config.basic_auth.password",
        "[0].http_config.tls_config.ca_file",
        "[0].http_config.tls_config.cert_file",
        "[0].http_config.tls_config.key_file",
        "[1].url",
        "[1].http_config",
        "[1].http_config.authorization.credentials",
        "[1].http_config.basic_auth.password",
        "[1].http_config.tls_config.ca_file",
        "[1].http_config.tls_config.cert_file",
        "[1].http_config.tls_config.key_file",
        "[2].url",
        "[2].http_config.tls_config.cert_file",
        "[2].http_config.tls_config.key_file",
        "[3].url",
        "[4].url",
    ];
    let mut paths = paths;
    paths.sort_unstable();
    let mut expected = expected;
    expected.sort_unstable();
    assert_eq!(paths, expected, "{error}");
}

#[test]
fn reloads_secret_files_on_every_read_and_trims_content() {
    let directory = tempdir().unwrap();
    let yaml = r#"
route: {name: fallback, receiver: r}
receivers:
  - name: r
    webhook_configs:
      - url_file: url
        http_config: {authorization: {credentials_file: token}}
      - url_file: url
        http_config: {basic_auth: {username: user, password_file: password}}
"#;
    let config = parse(yaml, directory.path()).unwrap();
    let config_yaml = config.to_redacted_yaml();
    assert!(config_yaml.contains("url_file: url"));
    assert!(config_yaml.contains("credentials_file: token"));
    assert!(config_yaml.contains("password_file: password"));
    let [auth, basic] = config.receivers["shared/r"].webhooks.as_slice() else {
        panic!("expected two webhooks");
    };
    assert!(auth.read_url().is_err());
    assert!(auth.read_credentials().is_err());
    assert!(basic.read_password().is_err());

    for rotation in [1, 2] {
        let url = format!("https://localhost/path-{rotation}");
        let token = format!("token-{rotation}");
        let password = format!("password-{rotation}");
        fs::write(directory.path().join("url"), format!(" {url}\r\n")).unwrap();
        fs::write(directory.path().join("token"), format!("  {token}\n")).unwrap();
        fs::write(directory.path().join("password"), format!(" {password}\t")).unwrap();
        assert_eq!(auth.read_url().unwrap().expose(), url);
        assert_eq!(auth.read_credentials().unwrap().unwrap().expose(), token);
        assert_eq!(basic.read_password().unwrap().unwrap().expose(), password);
        for secret in [&url, &token, &password] {
            assert!(!config.to_redacted_yaml().contains(secret));
            assert!(!format!("{config:?}").contains(secret));
        }
    }

    fs::write(directory.path().join("url"), "private-invalid-file-url").unwrap();
    let error = auth.read_url().unwrap_err();
    assert!(matches!(error, WebhookValueError::InvalidUrl));
    assert!(!format!("{error:?} {error}").contains("private-invalid-file-url"));
}

#[test]
fn redacts_secrets_from_serialization_debug_display_and_errors() {
    let yaml = r#"
route: {name: fallback, receiver: r}
receivers:
  - name: r
    webhook_configs:
      - url: https://secret-url.internal/a
        http_config: {authorization: {credentials: my-secret-token}}
      - url: https://secret-url.internal/b
        http_config: {basic_auth: {username: user, password: my-secret-password}}
"#;
    let config = config(yaml);
    let webhook = &config.receivers["shared/r"].webhooks[0];
    let credential = webhook.read_credentials().unwrap().unwrap();
    assert_eq!(format!("{credential} {credential:?}"), "<secret> <secret>");
    assert_eq!(serde_json::to_string(&credential).unwrap(), r#""<secret>""#);
    let redacted = config.to_redacted_yaml();
    assert_eq!(redacted.matches("<secret>").count(), 4);
    let error = errors(&yaml.replace("https://secret-url.internal/a", "bad-secret-url"));
    let type_error = errors(&yaml.replace(
        "credentials: my-secret-token",
        "credentials: [my-secret-token]",
    ));
    let duplicate_error = errors(&yaml.replace(
        "credentials: my-secret-token",
        "credentials: my-secret-token, credentials: my-secret-token",
    ));
    let observed = format!(
        "{redacted}\n{config:?}\n{error:?}\n{error}\n{type_error:?}\n{type_error}\n{duplicate_error:?}\n{duplicate_error}"
    );
    for secret in [
        "secret-url.internal",
        "my-secret-token",
        "my-secret-password",
        "bad-secret-url",
    ] {
        assert!(!observed.contains(secret), "leaked {secret}");
    }
}

#[test]
fn malformed_flow_mapping_keys_do_not_leak_secrets() {
    let yaml = r#"
route: {name: fallback, receiver: r}
receivers:
  - name: r
    webhook_configs:
      - {url:https://hooks.internal/private-hook}
      - url: https://hooks.internal
        http_config: {basic_auth: {username: am, password:private-password}}
      - url: https://hooks.internal
        http_config: {authorization: {credentials:PRIVATE_TOKEN}}
"#;
    let error = errors(yaml);
    for path in [
        "receivers[0].webhook_configs[0]",
        "receivers[0].webhook_configs[1].http_config.basic_auth",
        "receivers[0].webhook_configs[2].http_config.authorization",
    ] {
        assert!(
            error
                .problems
                .iter()
                .any(|problem| problem.path == path && problem.message == "unknown key"),
            "missing unknown-key error at {path}"
        );
    }
    let duplicate = errors(&yaml.replace(
        "credentials:PRIVATE_TOKEN",
        "credentials:PRIVATE_TOKEN: {duplicate: 1, duplicate: 2}",
    ));
    check_paths(
        &duplicate,
        &["receivers[0].webhook_configs[2].http_config.authorization"],
    );
    assert!(duplicate.to_string().contains("duplicate YAML key"));
    for error in [error, duplicate] {
        let observed = format!("{error:?}\n{error}");
        for secret in ["private-hook", "private-password", "PRIVATE_TOKEN"] {
            assert!(!observed.contains(secret), "leaked {secret}");
        }
    }
}

#[test]
fn capacity_limits_validate_and_serialize() {
    let defaults = config(BASIC);
    assert_eq!(defaults.global.max_groups, 0);
    assert_eq!(defaults.global.max_reload_buffer_alerts, 0);
    assert_eq!(defaults.global.max_concurrent_webhooks, 64);
    let limits = config(&format!(
        "global: {{max_groups: 24, max_reload_buffer_alerts: 250, max_concurrent_webhooks: 3}}\n{BASIC}"
    ));
    let output = yaml::GENERAL.read(&limits.to_redacted_yaml()).unwrap();
    assert_eq!(output["global"]["max_groups"], 24);
    assert_eq!(output["global"]["max_reload_buffer_alerts"], 250);
    assert_eq!(output["global"]["max_concurrent_webhooks"], 3);
    for bad in ["0", "-1", "18446744073709551615"] {
        check_paths(
            &errors(&format!(
                "global: {{max_concurrent_webhooks: {bad}}}\n{BASIC}"
            )),
            &["global.max_concurrent_webhooks"],
        );
    }
    for key in ["max_groups", "max_reload_buffer_alerts"] {
        check_paths(
            &errors(&format!("global: {{{key}: -1}}\n{BASIC}")),
            &[&format!("global.{key}")],
        );
    }
}
