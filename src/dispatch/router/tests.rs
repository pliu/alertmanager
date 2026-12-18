use std::collections::BTreeMap;
use std::path::Path;

use super::*;
use crate::alerts::test_support::labels;
use crate::config;
use crate::diagnostics::test_support::capture_logs;

fn route_ids(routes: &[Arc<Route>]) -> Vec<&str> {
    routes.iter().map(|route| route.id.as_str()).collect()
}

fn parse(general: &str, team: &str) -> Router {
    let mut config = config::general_fixture(general).unwrap();
    config::add_test_team(&mut config, team).unwrap();
    Router::from_config(&config)
}

#[test]
fn router_shares_the_compiled_nodes() {
    let mut config = config::general_fixture("route: {name: fallback}").unwrap();
    config::add_test_team(
        &mut config,
        "route: {name: root, routes: [{name: all, selector: 'true'}]}",
    )
    .unwrap();
    let router = Router::from_config(&config);
    let team = config.teams.values().next().unwrap();
    assert!(Arc::ptr_eq(&config.route, &router.root));
    let lookup = router.routes_by_id();
    assert_eq!(lookup.len(), config.route_count());
    assert!(!lookup.contains_key("team/test/{}"));
    assert!(lookup.contains_key("shared/{}"));
    assert!(Arc::ptr_eq(
        &team.root.routes[0],
        &router.find(&LabelSet::empty())[0]
    ));
}

#[test]
fn finds_deepest_matches_in_order_and_respects_continue_at_each_level() {
    let router = parse(
        r#"
route:
  name: fallback
  receivers: {slack: default}
"#,
        r#"route:
  name: root
  routes:
    - name: database
      selector: 'labels.team == "db"'
      receivers: {slack: shared/default}
      continue: true
      routes:
        - name: cluster-a
          selector: 'labels.cluster == "a"'
        - name: any-cluster
          selector: 'labels.cluster != ""'
    - name: starts-with-d
      selector: 'labels.team.startsWith("d")'
      receivers: {slack: shared/default}
      routes:
        - name: primary-cluster
          selector: 'labels.cluster == "a"'
          continue: true
    - name: ends-with-b
      selector: 'labels.team.endsWith("b")'
      receivers: {slack: shared/default}
"#,
    );

    assert_eq!(
        route_ids(&router.find(&labels(&[("team", "db"), ("cluster", "a")]))),
        [
            r#"team/test/{}/{labels.team == "db"}/{labels.cluster == "a"}"#,
            r#"team/test/{}/{labels.team.startsWith("d")}/{labels.cluster == "a"}"#,
        ]
    );
    assert_eq!(
        route_ids(&router.find(&labels(&[("team", "db")]))),
        [
            r#"team/test/{}/{labels.team == "db"}"#,
            r#"team/test/{}/{labels.team.startsWith("d")}"#
        ]
    );
    assert_eq!(route_ids(&router.find(&LabelSet::empty())), ["shared/{}"]);
}

#[test]
fn numbers_duplicate_selectors_per_parent_and_preserves_configured_text() {
    let router = parse(
        r#"
route:
  name: fallback
  receivers: {slack: default}
"#,
        r#"route:
  name: root
  routes:
    - name: first
      selector: 'true'
      receivers: {slack: shared/default}
      continue: true
      routes:
        - name: child-one
          selector: 'true'
          continue: true
        - name: child-two
          selector: 'true'
    - name: spaced
      selector: ' true '
      receivers: {slack: shared/default}
      continue: true
    - name: second
      selector: 'true'
      receivers: {slack: shared/default}
      continue: true
      routes:
        - name: nested
          selector: 'true'
    - name: third
      selector: 'true'
      receivers: {slack: shared/default}
"#,
    );

    assert_eq!(
        route_ids(&router.find(&LabelSet::empty())),
        [
            "team/test/{}/{true}/{true}",
            "team/test/{}/{true}/{true}#2",
            "team/test/{}/{ true }",
            "team/test/{}/{true}#2/{true}",
            "team/test/{}/{true}#3",
        ]
    );
}

#[test]
fn reports_a_failing_selector_with_its_route_id_and_tries_later_siblings() {
    let router = parse(
        r#"
route:
  name: fallback
  receivers: {slack: default}
"#,
        r#"route:
  name: root
  routes:
    - name: high-port
      selector: 'int(labels.port) > 80'
      receivers: {slack: shared/default}
    - name: any-port
      selector: 'has(labels.port)'
      receivers: {slack: shared/default}
"#,
    );
    let (log, _guard) = capture_logs();

    assert_eq!(
        route_ids(&router.find(&labels(&[("port", "bad")]))),
        ["team/test/{}/{has(labels.port)}"]
    );
    assert!(
        log.text()
            .contains(r#"kind="route" id="team/test/{}/{int(labels.port) > 80}""#)
    );
}

#[test]
fn uses_inherited_grouping_and_formats_the_design_keys() {
    let router = parse(
        r#"
route:
  name: fallback
  receivers: {slack: default}
  group_by: [cluster, missing, alertname]
  group_wait: 7s
  group_interval: 2m
  repeat_interval: 20m
time_intervals:
  - name: weekends
    time_intervals: [{weekdays: [saturday, sunday]}]
  - name: business-hours
    time_intervals: [{weekdays: ['monday:friday']}]
"#,
        r#"route:
  name: root
  routes:
    - name: scheduled
      selector: 'labels.team == "db"'
      receivers: {slack: shared/default}
      mute_time_intervals: [weekends]
      active_time_intervals: [business-hours]
"#,
    );
    let labels = labels(&[("cluster", "a"), ("team", "db"), ("alertname", "Down")]);
    let routes = router.find(&labels);
    let route = &routes[0];
    assert_eq!(route.id, r#"team/test/{}/{labels.team == "db"}"#);
    assert_eq!(route.receivers["slack"], "shared/default");
    assert_eq!(route.group_wait, Duration::from_secs(7));
    assert_eq!(route.group_interval, Duration::from_secs(120));
    assert_eq!(route.repeat_interval, Duration::from_secs(1200));
    assert_eq!(
        route
            .mute_time_intervals
            .iter()
            .map(|t| t.name())
            .collect::<Vec<_>>(),
        ["weekends"]
    );
    assert_eq!(
        route
            .active_time_intervals
            .iter()
            .map(|t| t.name())
            .collect::<Vec<_>>(),
        ["business-hours"]
    );
    let group_labels = route.group_labels(&labels);
    assert_eq!(
        group_labels,
        BTreeMap::from([
            ("alertname".into(), "Down".into()),
            ("cluster".into(), "a".into()),
        ])
    );
    assert_eq!(
        route.group_key(&group_labels),
        r#"team/test/{}/{labels.team == "db"}:{alertname="Down", cluster="a"}"#
    );
}

#[test]
fn groups_by_all_or_no_labels_and_quotes_values_as_json() {
    let router = parse(
        r#"
route:
  name: fallback
  receivers: {slack: default}
  group_by: ['...']
"#,
        r#"route:
  name: root
  routes:
    - name: ungrouped
      selector: 'has(labels.ungrouped)'
      receivers: {slack: shared/default}
      group_by: []
"#,
    );
    let all = labels(&[("z", "last"), ("a", "quote\"\nline\\")]);
    let routes = router.find(&all);
    let group_labels = routes[0].group_labels(&all);
    assert_eq!(&group_labels, all.as_map());
    assert_eq!(
        routes[0].group_key(&group_labels),
        r#"shared/{}:{a="quote\"\nline\\", z="last"}"#
    );

    let ungrouped = labels(&[("ungrouped", "yes")]);
    let routes = router.find(&ungrouped);
    let group_labels = routes[0].group_labels(&ungrouped);
    assert!(group_labels.is_empty());
    assert_eq!(
        routes[0].group_key(&group_labels),
        "team/test/{}/{has(labels.ungrouped)}:{}"
    );
}

#[test]
fn delimiters_in_labels_and_selector_comments_cannot_merge_groups() {
    let router = parse(
        r#"
route:
  name: fallback
  receivers: {slack: default}
  group_by: ['...']
"#,
        r#"route:
  name: root
  routes:
    - name: parent
      selector: 'true // parent'
      receivers: {slack: shared/default}
      continue: true
      routes: [{name: child, selector: 'true'}]
    - name: sibling
      selector: 'true // parent}/{true'
      receivers: {slack: shared/second}
"#,
    );
    let first = labels(&[("a", "b"), ("c", "d")]);
    let second = labels(&[(r#"a="b", c"#, "d")]);
    let routes = router.find(&first);
    assert_eq!(routes.len(), 2);
    assert_ne!(routes[0].id, routes[1].id);
    assert_ne!(
        routes[0].group_key(first.as_map()),
        routes[0].group_key(second.as_map())
    );
}

use std::time::Duration;

#[test]
fn nested_and_repeated_routes_have_distinct_group_keys() {
    let router = Router::from_config(
        &config::load(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/alertmanager.yml"),
        )
        .unwrap(),
    );
    for (team, receiver, id) in [
        ("other", "shared/fallback", "shared/{}"),
        (
            "db",
            "data/primary",
            r#"team/data/{}/{labels.team == "db"}"#,
        ),
    ] {
        let ls = labels(&[("alertname", "Down"), ("team", team)]);
        let routes = router.find(&ls);
        let expected: &[&str] = if team == "db" {
            &["data/primary", "data/audit"]
        } else {
            &["shared/fallback"]
        };
        assert_eq!(
            routes
                .iter()
                .map(|r| r.receivers["slack"].as_str())
                .collect::<Vec<_>>(),
            expected
        );
        let route = &routes[0];
        assert_eq!(route.receivers["slack"], receiver);
        assert_eq!(
            route.group_key(&route.group_labels(&ls)),
            format!("{id}:{{alertname=\"Down\"}}")
        );
    }
    let labels = labels(&[
        ("alertname", "Down"),
        ("team", "db"),
        ("severity", "critical"),
    ]);
    let keys: Vec<_> = router
        .find(&labels)
        .iter()
        .map(|r| r.group_key(&r.group_labels(&labels)))
        .collect();
    assert_eq!(
        keys,
        [
            r#"team/data/{}/{labels.team == "db"}/{labels.severity == "critical"}:{alertname="Down"}"#,
            r#"team/data/{}/{labels.team == "db"}#2:{alertname="Down"}"#
        ]
    );
}

#[test]
fn team_root_key_depends_only_on_its_own_name() {
    let db = config::TeamId::parse("db").unwrap();
    for sibling in ["audit", "storage"] {
        let other = config::TeamId::parse(sibling).unwrap();
        assert_ne!(Route::root_id(Some(&db)), Route::root_id(Some(&other)));
        assert_eq!(Route::root_id(Some(&db)), "team/db/{}");
    }
    assert_eq!(Route::root_id(None), "shared/{}");
}

#[test]
fn every_team_gets_an_independent_tree_and_one_global_fallback() {
    let tmp = tempfile::tempdir().unwrap();
    let main = tmp.path().join("alertmanager.yml");
    let docs = include_str!("../../../docs/architecture/alertmanager-in-rust/team-routing.md")
        .split("```yaml\n")
        .skip(1)
        .map(|s| s.split_once("```").unwrap().0)
        .collect::<Vec<_>>();
    assert_eq!(docs.len(), 3);
    for (file, body) in [
        "alertmanager.yml",
        "teams/payments/alertmanager.yml",
        "teams/platform/alertmanager.yml",
    ]
    .into_iter()
    .zip(docs)
    {
        let path = tmp.path().join(file);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, body).unwrap();
    }
    let load = || Router::from_config(&config::load(&main).unwrap());
    let router = load();
    for (service, severity, expected) in [
        (
            "checkout",
            "critical",
            vec!["#payments-on-call", "#incidents", "#incidents"],
        ),
        ("checkout", "warning", vec!["#payments-on-call"]),
        ("search", "critical", vec!["#incidents"]),
        ("search", "warning", vec!["#triage"]),
    ] {
        let routes = router.find(&labels(&[("service", service), ("severity", severity)]));
        assert_eq!(
            routes
                .iter()
                .map(|r| r.receivers["slack"].as_str())
                .collect::<Vec<_>>(),
            expected
        );
        let keys: std::collections::BTreeSet<_> = route_ids(&routes).into_iter().collect();
        assert_eq!(keys.len(), routes.len());
    }
    let alert = labels(&[("severity", "critical")]);
    let key = router.find(&alert)[0].id.clone();
    // The first matching branch stops only its own siblings.
    let yaml = std::fs::read_to_string(tmp.path().join("teams/platform/alertmanager.yml")).unwrap();
    std::fs::write(tmp.path().join("teams/payments/alertmanager.yml"), yaml).unwrap();
    let routes = load().find(&alert);
    assert_eq!(routes.len(), 2);
    assert_ne!(routes[0].id, routes[1].id);
    assert_eq!(routes[1].id, key);
    let payments = tmp.path().join("teams/payments");
    let renamed = tmp.path().join("teams/z-last");
    std::fs::rename(&payments, &renamed).unwrap();
    assert_eq!(load().find(&alert)[0].id, key);
    std::fs::rename(&renamed, &payments).unwrap();
    std::fs::write(
        tmp.path().join("teams/payments/alertmanager.yml"),
        "route: {name: root, routes: [{name: main, selector: 'int(labels.port) > 80', receivers: {slack: shared/incident-log}}]}",
    )
    .unwrap();
    std::fs::write(tmp.path().join("teams/platform/alertmanager.yml"),
        "route: {name: root, routes: [{name: main, selector: 'true', receivers: {slack: shared/incident-log}, mute_time_intervals: [all]}]}").unwrap();
    let base = std::fs::read_to_string(&main).unwrap();
    std::fs::write(
        &main,
        base + "\ntime_intervals: [{name: all, time_intervals: [{}]}]\n",
    )
    .unwrap();
    let (log, _guard) = capture_logs();
    let routes = load().find(&labels(&[("port", "bad")]));
    assert!(
        log.text()
            .contains("team/payments/{}/{int(labels.port) > 80}")
    );
    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0].receivers["slack"], "shared/incident-log");
    assert_eq!(routes[0].mute_time_intervals.len(), 1);
}
