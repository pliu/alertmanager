use std::{collections::BTreeSet, fs, path::Path};

use chrono::{DateTime, TimeZone, Utc};
use serde_yaml_ng::Value;
use tempfile::tempdir;

use super::*;

const BASIC: &str = "route: {name: fallback}\n";

fn config(yaml: &str) -> Config {
    general_fixture(yaml).unwrap()
}

fn errors(yaml: &str) -> ConfigError {
    general_fixture(yaml).unwrap_err()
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
        overview.teams.values().next().unwrap().root.routes[0].receivers["slack"],
        "data/db-oncall"
    );
    assert_eq!(
        overview.inhibit_rules[0].selector.join_labels(),
        &[("cluster".into(), "cluster".into())]
    );
    assert!(overview.warnings.is_empty());

    let directory = tempdir().unwrap();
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
    assert!(config.receiver_names().contains("slack"));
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
    assert!(minimal.route.receivers.is_empty());
    assert!(minimal.inhibit_rules.is_empty());
    assert!(minimal.time_intervals.is_empty());
    assert!(minimal.warnings.is_empty());

    let config = config(
        r#"
route: {name: fallback, repeat_interval: 1m}

inhibit_rules:
  - selector: source.labels.node == target.labels.node
  - selector: source.labels.alertname == "Down"
time_intervals:
  - name: midnight
    time_intervals: [{times: [{start_time: "00:00", end_time: "00:01"}]}]
"#,
    );
    assert_eq!(config.inhibit_rules[0].name, "rule-1");
    assert_eq!(config.inhibit_rules[1].name, "rule-2");
    assert!(config.time_intervals["midnight"].contains(DateTime::UNIX_EPOCH));
    assert_eq!(config.warnings.len(), 2);
    for phrase in [
        "repeat_interval is shorter than group_interval",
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
  receivers: {slack: fallback}
  group_by: ['...']
  group_wait: 7s
  group_interval: 2m
  repeat_interval: 1h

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
      receivers: {slack: parent, pagerduty: primary}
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
        assert!(descendant.receivers.is_empty());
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
    assert!(
        effective_grandchild["receivers"]
            .as_mapping()
            .unwrap()
            .is_empty()
    );
    assert_eq!(child.receivers.len(), 2);
    assert!(
        serde_yaml_ng::to_value(root)
            .unwrap()
            .get("receivers")
            .is_none()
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
        "global: {resolve_timeout: 5, max_groups: -1}\nroute: {name: 1, receivers: {slack: [], email: false}}",
    );
    check_paths(
        &error,
        &[
            "global.resolve_timeout",
            "global.max_groups",
            "route.name",
            "route.receivers.slack",
            "route.receivers.email",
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
        ("route: null", "route"),
        (
            "route: {name: root, routes: [{name: main, selector: true}]}",
            "route.routes[0].selector",
        ),
        ("route: {name: root, routes: [null]}", "route.routes[0]"),
        (
            "route: {name: fallback}\nreceivers: {name: default}",
            "receivers",
        ),
        ("global: {max_groups: -1}", "global.max_groups"),
    ] {
        check_paths(&errors(yaml), &[path]);
    }
    let duplicate = errors("route: {name: fallback, receivers: {}, receivers: {}}");
    check_paths(&duplicate, &["route.receivers"]);

    assert!(duplicate.to_string().contains("duplicate YAML key"));
    let nested = errors("receivers: [{name: r, extra: {duplicate: 1, duplicate: 2}}]");
    check_paths(&nested, &["receivers[0].extra"]);
}

#[test]
fn rejects_legacy_registries_and_invalid_maps() {
    let error = errors(
        "global: {max_concurrent_webhooks: 64}\nroute: {name: fallback, receiver: db}\nreceivers: [{name: db}]",
    );
    check_paths(
        &error,
        &[
            "global.max_concurrent_webhooks",
            "route.receiver",
            "receivers",
        ],
    );
    for map in [
        "null",
        "[]",
        "{slack: null}",
        "{slack: true}",
        "{slack: [a,b]}",
        "{slack: {nested: value}}",
        "{1: channel}",
        "{'': channel}",
        "{slack: a, slack: b}",
    ] {
        assert!(
            general_fixture(&format!("route: {{name: fallback, receivers: {map}}}")).is_err(),
            "{map}"
        );
    }
}

#[test]
fn route_names_are_required_and_unique_throughout_each_tree() {
    check_paths(&errors("route: {}"), &["route.name"]);
    let mut base = config(BASIC);
    let error = add_test_team(
        &mut base,
        r#"
route:
  name: root
  routes:
    - name: checkout

      selector: 'true'
      routes:
        - {name: root, selector: 'true'}
        - {selector: 'false'}
    - {name: checkout, selector: 'true'}
    - {name: ' ', selector: 'true'}
    - {name: 'bad/name', selector: 'true'}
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
    check_paths(&errors("{}"), &["route"]);
    check_paths(
        &errors(
            r#"
route:
  name: fallback
  selector: 'true'
  continue: false
  mute_time_intervals: []
  active_time_intervals: []

inhibit_rules: [{}]
time_intervals: [{}]
"#,
        ),
        &[
            "route.selector",
            "route.continue",
            "route.mute_time_intervals",
            "route.active_time_intervals",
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
    - {name: first, selector: 'true'}
    - name: missing-interval
      selector: 'labels.team == "db"'

      mute_time_intervals: [missing]
    - {name: invalid-selector, selector: 'labels.team =='}
    - {name: missing-selector}
    - name: invalid-timing
      selector: 'true'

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

  group_by: ['...', cluster, cluster, ""]
  group_interval: 0s
  repeat_interval: 0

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
            "route.group_by",
            "route.group_by[2]",
            "route.group_by[3]",
            "route.group_interval",
            "route.repeat_interval",
            "global.resolve_timeout",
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
route: {name: fallback, match: {}, match_re: {}, matchers: []}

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
    assert_eq!(error.problems.len(), 12);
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
fn malformed_flow_mapping_keys_do_not_leak_values() {
    let yaml = "route: {name: fallback, credentials:PRIVATE_TOKEN}";
    let error = errors(yaml);
    check_paths(&error, &["route"]);
    let duplicate = errors(&yaml.replace(
        "credentials:PRIVATE_TOKEN",
        "credentials:PRIVATE_TOKEN: {duplicate: 1, duplicate: 2}",
    ));
    check_paths(&duplicate, &["route"]);
    assert!(duplicate.to_string().contains("duplicate YAML key"));
    for error in [error, duplicate] {
        assert!(!format!("{error:?} {error}").contains("PRIVATE_TOKEN"));
    }
}

#[test]
fn group_limit_validates_and_serializes() {
    let defaults = config(BASIC);
    assert_eq!(defaults.global.max_groups, 0);
    let limits = config(&format!("global: {{max_groups: 24}}\n{BASIC}"));
    let output = yaml::GENERAL.read(&limits.to_redacted_yaml()).unwrap();
    assert_eq!(output["global"]["max_groups"], 24);
    check_paths(
        &errors(&format!("global: {{max_groups: -1}}\n{BASIC}")),
        &["global.max_groups"],
    );
    check_paths(
        &errors(&format!(
            "global: {{max_reload_buffer_alerts: 10}}\n{BASIC}"
        )),
        &["global.max_reload_buffer_alerts"],
    );
}

#[test]
fn rejects_duplicate_interval_references_in_each_list() {
    let mut base =
        config("route: {name: fallback}\ntime_intervals: [{name: weekends, time_intervals: [{}]}]");
    let err = add_test_team(
        &mut base,
        r#"route:
  name: root
  routes:
    - name: oncall
      selector: 'true'
      active_time_intervals: [weekends, weekends]
      mute_time_intervals: [weekends, weekends]"#,
    )
    .unwrap_err();
    check_paths(
        &err,
        &[
            "route.routes[0].active_time_intervals[1]",
            "route.routes[0].mute_time_intervals[1]",
        ],
    );
}
