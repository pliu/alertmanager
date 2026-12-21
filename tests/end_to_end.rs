#[path = "support/harness.rs"]
mod harness;

use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use reqwest::StatusCode;
use serde_json::{Value, json};

use harness::{ALERTS, Delivery, GROUP_INTERVAL, Harness, SILENCE, SILENCES, expect_status};

const PRIMARY: &str = "primary";
const REPLACEMENT: &str = "replacement";
const NO_REPEAT: Duration = Duration::from_secs(60);

async fn start() -> Harness {
    let mut server = Harness::new().await;
    server.configure(PRIMARY, NO_REPEAT, "");
    server.start().await;
    server
}

fn alert(instance: &str) -> Value {
    json!({"labels": {"alertname": "InstanceDown", "instance": instance}})
}

async fn expect_delivery(
    server: &mut Harness,
    receiver: &str,
    status: &str,
    instances: &[&str],
) -> Delivery {
    let delivery = server.next_delivery().await;
    let body = &delivery.body;
    assert_eq!(body["receivers"]["slack"], format!("shared/{receiver}"));
    assert_eq!(body["version"], 4);
    assert_eq!(body["status"], status);
    assert_eq!(body["groupLabels"], json!({"alertname": "InstanceDown"}));
    let alerts = body["alerts"].as_array().unwrap();
    let mut actual_instances: Vec<_> = alerts
        .iter()
        .map(|alert| {
            assert_eq!(alert["status"], status);
            alert["labels"]["instance"]
                .as_str()
                .or_else(|| body["commonLabels"]["instance"].as_str())
                .unwrap()
        })
        .collect();
    actual_instances.sort_unstable();
    assert_eq!(actual_instances, instances, "{body}");
    delivery
}

async fn get_json(server: &Harness, path: &str) -> Value {
    expect_status(server.get(path), StatusCode::OK)
        .await
        .json()
        .await
        .unwrap()
}

async fn silence(server: &Harness) -> String {
    let response: Value = expect_status(
        server.post(SILENCES).json(&json!({
            "selector": "labels.instance == 'muted'",
            "endsAt": (Utc::now() + TimeDelta::minutes(5)).to_rfc3339(),
            "team": "test", "createdBy": "end-to-end test",
            "comment": "suppress one instance"
        })),
        StatusCode::OK,
    )
    .await
    .json()
    .await
    .unwrap();
    response["silenceID"].as_str().unwrap().to_owned()
}

fn resolved(mut alert: Value, end: DateTime<Utc>) -> Value {
    alert["endsAt"] = json!(end.to_rfc3339_opts(SecondsFormat::Millis, true));
    alert
}

#[tokio::test]
async fn notification_budget_limits_details_but_preserves_live_groups_and_resolutions() {
    let mut server = start().await;
    server.configure(PRIMARY, NO_REPEAT, "global: {max_notification_bytes: 1200}");
    server.wait_for_reload().await;
    let mut large = alert("large");
    large["annotations"] = json!({"summary": "東京".repeat(500)});
    let members = [large, alert("small")];
    server.ingest(&members).await;
    let firing = expect_delivery(&mut server, PRIMARY, "firing", &["small"]).await;
    assert_eq!(firing.body["firingCount"], 2);
    assert_eq!(firing.body["resolvedCount"], 0);
    assert_eq!(firing.body["truncatedAlerts"], 1);
    assert!(serde_json::to_vec(&firing.body).unwrap().len() <= 1200);

    let live = get_json(&server, "/api/v2/alerts/groups?team=test&node=main").await;
    assert_eq!(live[0]["groupKey"], firing.body["groupKey"]);
    assert_eq!(live[0]["alerts"].as_array().unwrap().len(), 2);

    server.configure(PRIMARY, NO_REPEAT, "global: {max_notification_bytes: 8000}");
    server.wait_for_reload().await;
    let end = Utc::now();
    server.ingest(&members.map(|a| resolved(a, end))).await;
    let resolved = expect_delivery(&mut server, PRIMARY, "resolved", &["large", "small"]).await;
    assert_eq!(resolved.body["groupKey"], firing.body["groupKey"]);
    assert_eq!(resolved.body["firingCount"], 0);
    assert_eq!(resolved.body["resolvedCount"], 2);
    assert_eq!(resolved.body["truncatedAlerts"], 0);
}

#[tokio::test]
async fn groups_two_alerts_and_reports_their_resolution() {
    let mut server = start().await;
    let alerts = [alert("node-1"), alert("node-2")];
    server.ingest(&alerts).await;
    let firing = expect_delivery(&mut server, PRIMARY, "firing", &["node-1", "node-2"]).await;
    assert_eq!(
        firing.body["commonLabels"],
        json!({"alertname": "InstanceDown"})
    );

    let end = Utc::now();
    server
        .ingest(&alerts.map(|alert| resolved(alert, end)))
        .await;
    let ended = expect_delivery(&mut server, PRIMARY, "resolved", &["node-1", "node-2"]).await;
    assert_eq!(ended.body["groupKey"], firing.body["groupKey"]);
    for alert in ended.body["alerts"].as_array().unwrap() {
        assert_eq!(
            alert["endsAt"],
            end.to_rfc3339_opts(SecondsFormat::Millis, true)
        );
    }
}

#[tokio::test]
async fn repeats_a_firing_notification_without_resubmission() {
    let mut server = Harness::new().await;
    let repeat_interval = 6 * GROUP_INTERVAL;
    server.configure(PRIMARY, repeat_interval, "");
    server.start().await;

    let submitted = Instant::now();
    server.ingest(&[alert("node-1")]).await;
    let first = expect_delivery(&mut server, PRIMARY, "firing", &["node-1"]).await;
    let repeat = server.next_delivery().await;
    assert!(
        submitted.elapsed() >= repeat_interval,
        "notification repeated too soon"
    );
    assert!(first.body.get("id").is_none());
    let epoch = first.body["epoch"].as_str().unwrap();
    assert!(!uuid::Uuid::parse_str(epoch).unwrap().is_nil());
    assert_eq!(repeat.body["epoch"], epoch);
    assert_eq!(first.body["sequence"], 1);
    assert_eq!(repeat.body["sequence"], 2);
    for field in [
        "alerts",
        "commonLabels",
        "commonAnnotations",
        "receivers",
        "groupKey",
        "status",
    ] {
        assert_eq!(repeat.body[field], first.body[field]);
    }
}

#[tokio::test]
async fn a_silence_only_blocks_its_team_even_with_identical_destinations() {
    let mut server = Harness::new().await;
    server.configure(PRIMARY, NO_REPEAT, "");
    server.write_team("other", "route: {name: root, routes: [{name: main, selector: 'true', receivers: {slack: shared/primary}}]}");
    server.start().await;
    let id = silence(&server).await;
    server.ingest(&[alert("muted")]).await;
    let first = expect_delivery(&mut server, PRIMARY, "firing", &["muted"]).await;
    assert_eq!(first.body["team"], "other");
    server.expect_quiet().await;

    expect_status(server.delete(&format!("{SILENCE}/{id}")), StatusCode::OK).await;
    let resumed = expect_delivery(&mut server, PRIMARY, "firing", &["muted"]).await;
    assert_eq!(resumed.body["team"], "test");
}

#[tokio::test]
async fn removing_and_restoring_a_team_preserves_silences_across_all_its_nodes() {
    let mut server = start().await;
    let id = silence(&server).await;
    server.write_team(
        "other",
        "route: {name: root, routes: [{name: main, selector: 'false'}]}",
    );
    server.remove_team("test");
    server.wait_for_reload().await;
    let retained = get_json(&server, "/api/v2/silences?team=test").await;
    assert_eq!(retained[0]["id"], id);
    let metrics = expect_status(server.get("/metrics"), StatusCode::OK)
        .await
        .text()
        .await
        .unwrap();
    assert!(
        !metrics
            .lines()
            .any(|line| line.starts_with("alertmanager_team_silences{")
                && line.contains(r#"team="test""#))
    );
    server.ingest(&[alert("muted")]).await;
    let fallback = expect_delivery(&mut server, PRIMARY, "firing", &["muted"]).await;
    assert!(fallback.body["team"].is_null());

    server.write_team(
        "test",
        r#"route:
  name: root
  routes:
    - {name: first, selector: 'true', continue: true}
    - {name: second, selector: 'true'}
"#,
    );
    server.wait_for_reload().await;
    let groups = get_json(&server, "/api/v2/alerts/groups?team=test").await;
    let groups = groups.as_array().unwrap();
    assert_eq!(groups.len(), 2);
    for group in groups {
        assert_eq!(group["alerts"][0]["status"]["silencedBy"], json!([id]));
    }
    server.expect_quiet().await;
    expect_status(server.delete(&format!("{SILENCE}/{id}")), StatusCode::OK).await;
    let mut nodes = [
        server.next_delivery().await.body["node"].clone(),
        server.next_delivery().await.body["node"].clone(),
    ];
    nodes.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
    assert_eq!(nodes, [json!("first"), json!("second")]);
}

#[tokio::test]
async fn alert_status_and_metrics_require_every_selected_team_to_be_silenced() {
    let mut server = Harness::new().await;
    server.configure(PRIMARY, NO_REPEAT, "");
    for team in ["test", "other"] {
        server.write_team(
            team,
            &format!(
                r#"route:
  name: root
  routes:
    - name: main
      selector: 'labels.instance == "muted"'
      receivers: {{{team}: channel}}
"#
            ),
        );
    }
    server.start().await;
    server.ingest(&[alert("muted"), alert("fallback")]).await;
    let get = |path| get_json(&server, path);
    let active_count = async |count| {
        let body = expect_status(server.get("/metrics"), StatusCode::OK)
            .await
            .text()
            .await
            .unwrap();
        let expected = format!(r#"alertmanager_alerts{{state="active"}} {count}"#);
        assert!(body.lines().any(|line| line == expected), "{body}");
    };
    let first = silence(&server).await;
    active_count(2).await;
    let groups = get("/api/v2/alerts/groups?team=test").await;
    assert_eq!(
        groups[0]["alerts"][0]["status"]["silencedBy"],
        json!([first])
    );
    assert_eq!(
        get("/api/v2/alerts/groups?team=other").await[0]["alerts"][0]["status"]["state"],
        "active"
    );
    let filtered = get("/api/v2/alerts?team=test").await;
    assert_eq!(filtered[0]["status"]["silencedBy"], json!([first]));
    assert_eq!(filtered[0]["receivers"], json!([{"name":"test"}]));
    assert_eq!(
        get("/api/v2/alerts?team=test&receiver=other").await,
        json!([])
    );
    assert_eq!(
        get("/api/v2/alerts?team=test&silenced=false").await,
        json!([])
    );
    assert_eq!(
        get("/api/v2/alerts?silenced=false")
            .await
            .as_array()
            .unwrap()
            .len(),
        2
    );

    for (team, expected) in [("other", 1), ("shared", 0)] {
        expect_status(
            server.post(SILENCES).json(&json!({
                "team": team, "selector": "has(labels.instance)",
                "endsAt": (Utc::now() + TimeDelta::minutes(5)).to_rfc3339(),
                "createdBy": "operator", "comment": "work"
            })),
            StatusCode::OK,
        )
        .await;
        active_count(expected).await;
    }
    assert_eq!(
        get("/api/v2/alerts?team=shared").await[0]["labels"]["instance"],
        "fallback"
    );
    assert_eq!(get("/api/v2/alerts?silenced=false").await, json!([]));
    let all = get(ALERTS).await;
    let matched = all
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["labels"]["instance"] == "muted")
        .unwrap();
    assert_eq!(matched["status"]["silencedBy"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn inhibition_compares_source_and_target_labels() {
    let mut server = Harness::new().await;
    server.configure(
        PRIMARY,
        NO_REPEAT,
        r#"inhibit_rules:
  - name: critical-hides-warning-in-same-cluster
    selector: >-
      source.labels.severity == 'critical' && target.labels.severity == 'warning'
      && source.labels.cluster == target.labels.cluster
"#,
    );
    server.start().await;

    let instance = |name, severity, cluster| {
        json!({"labels": {
            "alertname": "InstanceDown", "instance": name,
            "severity": severity, "cluster": cluster
        }})
    };
    server
        .ingest(&[
            instance("warning-a", "warning", "a"),
            instance("warning-b", "warning", "b"),
            instance("critical-a", "critical", "a"),
        ])
        .await;
    expect_delivery(&mut server, PRIMARY, "firing", &["critical-a", "warning-b"]).await;
    server.expect_quiet().await;
}

#[cfg(unix)]
#[tokio::test]
async fn restart_keeps_notification_deduplication_and_silences() {
    let mut server = start().await;
    let id = silence(&server).await;
    let alerts = [alert("node-1"), alert("muted")];
    server.ingest(&alerts).await;
    let first = expect_delivery(&mut server, PRIMARY, "firing", &["node-1"]).await;

    server.stop().await;
    server.start().await;
    let persisted = get_json(&server, &format!("{SILENCE}/{id}")).await;
    assert_eq!(persisted["id"], id);
    assert_eq!(persisted["team"], "test");
    assert_eq!(persisted["selector"], "labels.instance == 'muted'");
    assert_eq!(persisted["status"]["state"], "active");

    server.ingest(&alerts).await;
    server.expect_quiet().await;
    server.ingest(&[alert("node-2")]).await;
    let next = expect_delivery(&mut server, PRIMARY, "firing", &["node-1", "node-2"]).await;
    assert_eq!(next.body["epoch"], first.body["epoch"]);
    assert_eq!(first.body["sequence"], 1);
    assert_eq!(next.body["sequence"], 2);
}

#[cfg(unix)]
#[tokio::test]
async fn reports_an_alert_resolved_while_the_server_was_stopped() {
    let mut server = start().await;
    let mut firing = alert("node-1");
    firing["startsAt"] = json!((Utc::now() - TimeDelta::minutes(1)).to_rfc3339());
    server.ingest(std::slice::from_ref(&firing)).await;
    let first = expect_delivery(&mut server, PRIMARY, "firing", &["node-1"]).await;

    server.stop().await;
    let end = Utc::now();
    let ended = resolved(firing, end);
    server.start().await;
    server.ingest(&[ended]).await;
    let delivery = expect_delivery(&mut server, PRIMARY, "resolved", &["node-1"]).await;
    assert_eq!(delivery.body["groupKey"], first.body["groupKey"]);
    assert_eq!(
        delivery.body["alerts"][0]["fingerprint"],
        first.body["alerts"][0]["fingerprint"]
    );
    assert_eq!(
        delivery.body["alerts"][0]["endsAt"],
        end.to_rfc3339_opts(SecondsFormat::Millis, true)
    );
}

#[tokio::test]
async fn selector_edits_preserve_history_but_renaming_a_node_starts_a_new_group() {
    let mut server = start().await;
    server.ingest(&[alert("node-1")]).await;
    let sent = expect_delivery(&mut server, PRIMARY, "firing", &["node-1"]).await;
    server.write_team(
        "test",
        "route: {name: root, routes: [{name: main, selector: 'has(labels.instance)', receivers: {slack: shared/primary}}]}",
    );
    server.wait_for_reload().await;
    server.expect_quiet().await;
    server.write_team(
        "test",
        "route: {name: root, routes: [{name: renamed, selector: 'true', receivers: {slack: shared/primary}}]}",
    );
    server.wait_for_reload().await;
    let groups = expect_status(
        server.get("/api/v2/alerts/groups?node=renamed"),
        StatusCode::OK,
    )
    .await
    .json::<Vec<Value>>()
    .await
    .unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0]["node"], "renamed");
    assert_ne!(groups[0]["groupKey"], sent.body["groupKey"]);
    let renamed = expect_delivery(&mut server, PRIMARY, "firing", &["node-1"]).await;
    assert_eq!(groups[0]["groupKey"], renamed.body["groupKey"]);
}

#[tokio::test]
async fn queue_events_use_only_receivers_from_the_matching_node() {
    let mut server = Harness::new().await;
    server.write_config("teams_dir: teams\nroute: {name: fallback, group_wait: 0s, group_by: [instance], receivers: {audit: general}}");
    server.write_team(
        "ops",
        r##"route:
  name: root
  routes:
    - name: parent
      selector: 'true'
      receivers: {slack: "#parent", pagerduty: primary}
      routes:
        - name: child
          selector: 'labels.instance == "child"'
          receivers: {slack: "#child"}
        - name: omitted
          selector: 'labels.instance == "omitted"'
        - name: empty
          selector: 'labels.instance == "empty"'
          receivers: {}
"##,
    );
    server.start().await;
    let mut expected = std::collections::BTreeMap::from([
        (
            "parent",
            json!({"slack": "#parent", "pagerduty": "primary"}),
        ),
        ("child", json!({"slack": "#child"})),
        ("omitted", json!({})),
        ("empty", json!({})),
    ]);
    let alerts: Vec<_> = expected.keys().map(|name| alert(name)).collect();
    server.ingest(&alerts).await;
    while !expected.is_empty() {
        let event = server.next_delivery().await.body;
        let node = event["node"].as_str().unwrap();
        assert_eq!(event["groupLabels"]["instance"], node);
        assert_eq!(event["receivers"], expected.remove(node).unwrap());
    }
    server.expect_quiet().await;
}

#[tokio::test]
async fn receiver_edits_apply_only_to_future_publications() {
    let mut server = start().await;
    server.ingest(&[alert("node-1")]).await;
    expect_delivery(&mut server, PRIMARY, "firing", &["node-1"]).await;

    server.configure(REPLACEMENT, NO_REPEAT, "");
    server.wait_for_reload().await;
    server.expect_quiet().await;

    // A rejected change must leave the last accepted destination and members intact.
    server.write_config("teams_dir: teams\nroute: {name: fallback, receivers: {slack: []}}\n");
    let error = server.wait_for_rejection().await.to_string();
    assert!(
        error.contains("route.receivers.slack") && error.contains("expected a string"),
        "{error}"
    );

    server.ingest(&[alert("node-2")]).await;
    expect_delivery(&mut server, REPLACEMENT, "firing", &["node-1", "node-2"]).await;

    // Changing destinations again must preserve the group's known firing set.
    server.configure("final", NO_REPEAT, "");
    server.wait_for_reload().await;
    let end = Utc::now();
    server
        .ingest(&[
            resolved(alert("node-1"), end),
            resolved(alert("node-2"), end),
        ])
        .await;
    expect_delivery(&mut server, "final", "resolved", &["node-1", "node-2"]).await;
}

#[tokio::test]
async fn accepts_a_prometheus_v2_alert_payload() {
    let mut server = start().await;
    let now = Utc::now();
    let start = now - TimeDelta::minutes(1);
    let end = now + TimeDelta::minutes(4);
    let generator_url = "http://prometheus.internal:9090/graph?g0.expr=up+%3D%3D+0&g0.tab=1";
    let body = format!(
        r#"[{{
  "labels": {{"alertname": "InstanceDown", "instance": "localhost:9100", "job": "node"}},
  "annotations": {{"summary": "Node exporter is down"}},
  "startsAt": "{}",
  "endsAt": "{}",
  "generatorURL": "{generator_url}"
}}]"#,
        start.to_rfc3339_opts(SecondsFormat::Nanos, true),
        end.to_rfc3339_opts(SecondsFormat::Nanos, true)
    );
    expect_status(
        server
            .post(ALERTS)
            .header("Content-Type", "application/json")
            .body(body),
        StatusCode::OK,
    )
    .await;

    let delivery = expect_delivery(&mut server, PRIMARY, "firing", &["localhost:9100"]).await;
    let alert = &delivery.body["alerts"][0];
    assert_eq!(delivery.body["commonLabels"]["job"], "node");
    assert_eq!(
        delivery.body["commonAnnotations"],
        json!({"summary": "Node exporter is down"})
    );
    assert_eq!(
        alert["startsAt"],
        start.to_rfc3339_opts(SecondsFormat::Millis, true)
    );
    assert_eq!(
        alert["endsAt"],
        end.to_rfc3339_opts(SecondsFormat::Millis, true)
    );
    assert_eq!(alert["generatorURL"], generator_url);
}

#[cfg(unix)]
#[tokio::test]
async fn nested_routes_and_receivers_deduplicate_after_restart() {
    use alertmanager::store::{NotificationLog, Store};
    use std::collections::BTreeSet;
    let mut server = Harness::new().await;
    let yaml = include_str!("fixtures/alertmanager.yml");
    server.write_team("data", include_str!("fixtures/teams/data/alertmanager.yml"));
    let primary = r#"team/data/critical:{alertname="Down"}"#;
    let audit = r#"team/data/audit:{alertname="Down"}"#;
    let expected = [
        ("data/primary", primary),
        ("data/audit", audit),
        ("shared/fallback", r#"shared/fallback:{alertname="Down"}"#),
    ];
    server.write_config(yaml);
    let alerts = [
        json!({"labels":{"alertname":"Down","team":"db","severity":"critical"}}),
        json!({"labels":{"alertname":"Down","team":"other"}}),
    ];
    server.start().await;
    server.ingest(&alerts).await;
    let mut pending = BTreeSet::from(expected.map(|(a, b)| (a.to_string(), b.to_string())));
    for _ in expected {
        let d = server.next_delivery().await;
        assert_eq!(d.body["alerts"].as_array().unwrap().len(), 1);
        assert_eq!(
            d.body["commonLabels"]["team"],
            if d.body["receivers"]["slack"] == "shared/fallback" {
                "other"
            } else {
                "db"
            }
        );
        assert!(
            pending.remove(&(
                d.body["receivers"]["slack"].as_str().unwrap().into(),
                d.body["groupKey"].as_str().unwrap().into()
            )),
            "{d:?}"
        );
    }
    server.expect_quiet().await;
    server.stop().await;
    {
        let disk = Store::open(&server.data_dir()).unwrap();
        for (_, key) in expected {
            assert!(disk.notification(key).is_some());
        }
    }
    server.start().await;
    server.ingest(&alerts).await;
    server.expect_quiet().await;
    server
        .ingest(&[json!({"labels":{"alertname":"Down","team":"other","instance":"second"}})])
        .await;
    let fresh = server.next_delivery().await;
    assert_eq!(fresh.body["receivers"]["slack"], "shared/fallback");
    assert_eq!(fresh.body["groupKey"], expected[2].1);
    server.expect_quiet().await;
}

#[tokio::test]
async fn api_shows_team_ownership_for_shared_groups_and_one_fallback() {
    let mut server = Harness::new().await;
    server.write_config(
        "teams_dir: teams\nroute: {name: fallback, receivers: {audit: other}}\ntime_intervals: [{name: work, time_intervals: [{}]}, {name: unused, time_intervals: [{}]}]",
    );
    for team in ["payments", "ops"] {
        server.write_team(
            team,
            r#"
route:
  name: root
  routes: [{name: main, selector: 'labels.instance == "both"', receivers: {slack: incidents}, active_time_intervals: [work]}]
"#,
        );
    }
    server.start().await;
    server.ingest(&[alert("both"), alert("unmatched")]).await;
    let get = |path| get_json(&server, path);
    assert_eq!(
        get("/api/v2/receivers").await,
        json!([{"name":"audit"},{"name":"slack"}])
    );
    let matched = get("/api/v2/alerts?receiver=slack").await;
    assert_eq!(matched.as_array().unwrap().len(), 1);
    assert_eq!(matched[0]["receivers"], json!([{"name":"slack"}]));
    let groups = get("/api/v2/alerts/groups?receiver=slack").await;
    assert_eq!(groups.as_array().unwrap().len(), 2);
    assert_eq!(groups[0]["team"], "ops");
    assert_eq!(groups[1]["team"], "payments");
    assert_ne!(groups[0]["groupKey"], groups[1]["groupKey"]);
    assert_eq!(get("/api/v2/teams").await, json!(["ops", "payments"]));
    assert_eq!(
        get("/api/v2/routes").await,
        json!(["shared/fallback", "ops/main", "payments/main"])
    );
    assert_eq!(
        get("/api/v2/routes?team=payments").await,
        json!(["payments/main"])
    );
    assert_eq!(
        get("/api/v2/alerts/groups?node=payments%2Fmain").await,
        json!([groups[1]])
    );
    assert_eq!(
        get("/api/v2/alerts/groups?team=ops&node=payments%2Fmain").await,
        json!([])
    );
    assert_eq!(
        get("/api/v2/alerts/groups?team=payments&receiver=slack").await,
        json!([groups[1]])
    );
    assert_eq!(get("/api/v2/alerts/groups?team=unknown").await, json!([]));
    let fallback = get("/api/v2/alerts/groups?receiver=audit").await;
    assert_eq!(fallback.as_array().unwrap().len(), 1);
    assert!(fallback[0].get("team").is_none());
    assert_eq!(get("/api/v2/alerts/groups?team=shared").await, fallback);
    assert_eq!(
        get("/api/v2/alerts/groups?node=shared%2Ffallback").await,
        fallback
    );
    let status = get("/api/v2/status").await;
    assert_eq!(
        status["config"]["teams"]["applied"],
        json!(["ops", "payments"])
    );
    let yaml = status["config"]["original"].as_str().unwrap();
    assert!(yaml.contains("slack: incidents") && yaml.contains("audit: other"));
    let payments = get("/api/v2/status?team=payments").await;
    let yaml = payments["config"]["original"].as_str().unwrap();
    let selected: serde_yaml_ng::Value = serde_yaml_ng::from_str(yaml).unwrap();
    assert_eq!(selected["teams"].as_mapping().unwrap().len(), 1);
    assert_eq!(selected["teams"]["payments"]["name"], "root");
    assert_eq!(selected["teams"]["payments"]["routes"][0]["name"], "main");
    assert_eq!(
        selected["teams"]["payments"]["routes"][0]["receivers"]["slack"],
        "incidents"
    );
    assert!(selected.get("receivers").is_none());
    assert_eq!(selected["time_intervals"].as_sequence().unwrap().len(), 1);
    assert_eq!(selected["time_intervals"][0]["name"], "work");
    let general = get("/api/v2/status?team=shared").await;
    let yaml = general["config"]["original"].as_str().unwrap();
    assert!(yaml.contains("audit: other") && !yaml.contains("slack:"));
    assert!(!yaml.contains("payments") && !yaml.contains("local"));
    expect_status(
        server.get("/api/v2/status?team=missing"),
        StatusCode::NOT_FOUND,
    )
    .await;
    for path in ["/api/v2/status", "/api/v2/alerts/groups"] {
        expect_status(
            server.get(&format!("{path}?team=bad.name")),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
}

#[tokio::test]
async fn reload_publishes_only_usable_edits_and_reports_active_versions() {
    let mut server = Harness::new().await;
    server.write_config("teams_dir: teams\nroute: {name: fallback, receivers: {slack: fallback}}");
    let local = |name: &str| {
        format!(
            "route: {{name: root, routes: [{{name: main, selector: 'true', receivers: {{slack: {name}}}}}]}}"
        )
    };
    server.write_team("ops", &local("old"));
    server.write_team("payments", &local("old"));
    server.start().await;
    let metrics = async || {
        let text = expect_status(server.get("/metrics"), StatusCode::OK)
            .await
            .text()
            .await
            .unwrap();
        let value = |key: &str| {
            text.lines()
                .find_map(|l| l.strip_prefix(key))
                .unwrap()
                .parse::<f64>()
                .unwrap()
        };
        (
            value("alertmanager_config_last_reload_successful "),
            value("alertmanager_config_last_reload_success_timestamp_seconds "),
        )
    };
    let status = async || {
        expect_status(server.get("/api/v2/status"), StatusCode::OK)
            .await
            .json::<Value>()
            .await
            .unwrap()["config"]
            .clone()
    };
    let (_, timestamp) = metrics().await;
    server.write_team("payments", "route: [broken-secret");
    server.write_team("new", "{}");
    server.write_team("ops", &local("new"));
    server.write_team("extra", &local("active"));
    let report = server.wait_for_reload().await;
    assert_eq!(report["applied"], json!(["extra", "ops"]));
    assert_eq!(report["retained"], json!(["payments"]));
    assert_eq!(report["skipped"], json!(["new"]));
    assert!(!report["errors"].as_array().unwrap().is_empty());
    let partial = status().await;
    assert_eq!(partial["teams"], report);
    let yaml = partial["original"].as_str().unwrap();
    assert!(yaml.contains("slack: new") && yaml.contains("slack: old"));
    assert!(!partial.to_string().contains("broken-secret"));
    assert_eq!(metrics().await, (0.0, timestamp));
    server.write_team("payments", "route: [another-secret");
    server.wait_for_rejection().await;
    let rejected = status().await;
    assert_eq!(rejected["teams"], partial["teams"]);
    assert_eq!(rejected["original"], partial["original"]);
    assert_eq!(rejected["rejectedReloadErrors"], report["errors"]);
    assert!(!rejected.to_string().contains("broken-secret"));
    server.write_team("payments", &local("fixed"));
    server.write_team("new", &local("ready"));
    server.remove_team("extra");
    assert_eq!(server.wait_for_reload().await["errors"], json!([]));
    assert!(status().await.get("rejectedReloadErrors").is_none());
    assert_eq!(status().await["teams"]["removed"], json!(["extra"]));
    assert_eq!(metrics().await.0, 1.0);
}

#[tokio::test]
async fn adding_and_removing_a_team_keeps_sibling_history() {
    let mut server = start().await;
    server.ingest(&[alert("first")]).await;
    expect_delivery(&mut server, PRIMARY, "firing", &["first"]).await;
    server.write_team(
        "new",
        "route: {name: root, routes: [{name: main, selector: 'true', receivers: {slack: shared/primary}}]}",
    );
    server.wait_for_reload().await;
    let added = expect_delivery(&mut server, PRIMARY, "firing", &["first"]).await;
    assert!(
        added.body["groupKey"]
            .as_str()
            .unwrap()
            .starts_with("team/new/")
    );
    server.expect_quiet().await;
    server.remove_team("new");
    server.wait_for_reload().await;
    server.ingest(&[alert("second")]).await;
    let next = expect_delivery(&mut server, PRIMARY, "firing", &["first", "second"]).await;
    assert!(
        next.body["groupKey"]
            .as_str()
            .unwrap()
            .starts_with("team/test/")
    );
    server.expect_quiet().await;
}

#[cfg(unix)]
#[tokio::test]
async fn example_team_routing_lifecycle() {
    use std::collections::BTreeSet;

    async fn check_calls(server: &mut Harness, name: &str, state: &str, platform: &str) {
        let mut paths = BTreeSet::from(
            [
                ("payments", "#payments-on-call"),
                ("payments", "#incidents"),
                ("platform", platform),
            ]
            .map(|(owner, path)| (owner.to_string(), path.to_string())),
        );
        let mut keys = BTreeSet::new();
        for _ in 0..3 {
            let delivery = server.next_delivery().await;
            assert_eq!(delivery.body["status"], state);
            assert_eq!(delivery.body["groupLabels"]["alertname"], name);
            let key = delivery.body["groupKey"].as_str().unwrap();
            let owner = key
                .strip_prefix("team/")
                .unwrap()
                .split('/')
                .next()
                .unwrap();
            assert!(
                paths.remove(&(
                    owner.to_owned(),
                    delivery.body["receivers"]["slack"]
                        .as_str()
                        .unwrap()
                        .to_owned()
                )),
                "{delivery:?}"
            );
            assert!(keys.insert(key.to_owned()));
        }
        server.expect_quiet().await;
    }
    let mut server = Harness::new().await;
    let general = include_str!("../examples/alertmanager.yml");
    let payments = include_str!("../examples/teams/payments/alertmanager.yml");
    assert!(general.contains("group_wait: 30s") && general.contains("group_interval: 5m"));
    assert!(payments.contains("group_wait: 5s"));
    let general = general
        .replace("group_wait: 30s", "group_wait: 100ms")
        .replace("group_interval: 5m", "group_interval: 200ms");
    let payments = payments.replace("group_wait: 5s", "group_wait: 100ms");
    let platform = include_str!("../examples/teams/platform/alertmanager.yml");
    server.write_config(&general);
    server.write_team("payments", &payments);
    server.write_team("platform", platform);
    server.start().await;
    let checkout = |name: &str| {
        json!({"labels": {
            "alertname": name, "service": "checkout", "severity": "critical", "cluster": "test"
        }})
    };
    let mut first = checkout("First");
    server.ingest(std::slice::from_ref(&first)).await;
    check_calls(&mut server, "First", "firing", "#incidents").await;
    first["endsAt"] = json!(Utc::now().to_rfc3339());
    server.ingest(&[first]).await;
    check_calls(&mut server, "First", "resolved", "#incidents").await;

    server.write_team("payments", "route: [");
    let edited = platform.replace("#incidents", "new-log");
    server.write_team("platform", &edited);
    let partial = server.wait_for_reload().await;
    assert_eq!(partial["retained"], json!(["payments"]));
    assert_eq!(partial["applied"], json!(["platform"]));
    assert!(!partial["errors"].as_array().unwrap().is_empty());
    let mut fresh = checkout("Fresh");
    server.ingest(std::slice::from_ref(&fresh)).await;
    check_calls(&mut server, "Fresh", "firing", "new-log").await;
    server.write_team("payments", &payments);
    assert_eq!(server.wait_for_reload().await["errors"], json!([]));
    server.expect_quiet().await;
    server.stop().await;
    server.start().await;
    server.ingest(std::slice::from_ref(&fresh)).await;
    server.expect_quiet().await;
    fresh["endsAt"] = json!(Utc::now().to_rfc3339());
    server.ingest(&[fresh]).await;
    check_calls(&mut server, "Fresh", "resolved", "new-log").await;
}

#[tokio::test]
async fn restart_reopens_a_group_when_an_unseen_sibling_returns() {
    let mut s = start().await;
    let a = alert("a");
    let b = alert("b");
    s.ingest(&[a.clone(), b.clone()]).await;
    expect_delivery(&mut s, PRIMARY, "firing", &["a", "b"]).await;
    s.stop().await;
    s.start().await;
    s.ingest(&[resolved(a, Utc::now())]).await;
    expect_delivery(&mut s, PRIMARY, "resolved", &["a"]).await;
    s.ingest(std::slice::from_ref(&b)).await;
    expect_delivery(&mut s, PRIMARY, "firing", &["b"]).await;
    s.ingest(&[b]).await;
    s.expect_quiet().await;
}

#[tokio::test]
async fn restart_ignores_resolution_from_a_previous_incident() {
    let mut s = start().await;
    let now = Utc::now();
    let mut current = alert("a");
    current["startsAt"] = json!(now.to_rfc3339());
    s.ingest(std::slice::from_ref(&current)).await;
    expect_delivery(&mut s, PRIMARY, "firing", &["a"]).await;
    s.stop().await;
    s.start().await;
    s.ingest(&[resolved(alert("a"), now - TimeDelta::seconds(30))])
        .await;
    s.expect_quiet().await;
    s.ingest(&[resolved(current, Utc::now())]).await;
    expect_delivery(&mut s, PRIMARY, "resolved", &["a"]).await;
}

#[tokio::test]
async fn restart_preserves_staggered_resolutions() {
    let mut s = start().await;
    let a = alert("a");
    let b = alert("b");
    s.ingest(&[a.clone(), b.clone()]).await;
    expect_delivery(&mut s, PRIMARY, "firing", &["a", "b"]).await;
    s.stop().await;
    let end = Utc::now();
    s.start().await;
    s.ingest(&[resolved(a, end)]).await;
    expect_delivery(&mut s, PRIMARY, "resolved", &["a"]).await;
    s.expect_quiet().await;
    s.ingest(&[resolved(b, end)]).await;
    tokio::time::timeout(
        Duration::from_secs(2),
        expect_delivery(&mut s, PRIMARY, "resolved", &["b"]),
    )
    .await
    .expect("B did not resolve within 10 group intervals");
}

#[tokio::test]
async fn changing_continue_preserves_an_owed_sibling_resolution() {
    let mut s = Harness::new().await;
    s.configure(PRIMARY, NO_REPEAT, "");
    let team = "route:\n  name: root\n  routes:\n    - {name: fast, selector: 'true', receivers: {slack: shared/primary}, continue: true}\n    - {name: slow, selector: 'true', receivers: {slack: shared/primary}, group_interval: 1500ms}";
    s.write_team("test", team);
    s.start().await;
    let a = alert("a");
    s.ingest(std::slice::from_ref(&a)).await;
    for _ in 0..2 {
        expect_delivery(&mut s, PRIMARY, "firing", &["a"]).await;
    }
    s.ingest(&[resolved(a, Utc::now())]).await;
    expect_delivery(&mut s, PRIMARY, "resolved", &["a"]).await;
    s.write_team("test", &team.replace("continue: true", "continue: false"));
    s.wait_for_reload().await;
    tokio::time::timeout(
        Duration::from_secs(2),
        expect_delivery(&mut s, PRIMARY, "resolved", &["a"]),
    )
    .await
    .expect("second branch never received owed resolution");
}

#[tokio::test]
async fn repaired_team_uses_its_new_directory_during_partial_reload() {
    let mut s = Harness::new().await;
    let general =
        "teams_dir: teams\nroute: {name: fallback, receivers: {slack: default}, group_wait: 0s}";
    let team =
        "route: {name: root, routes: [{name: main, selector: 'true', receivers: {slack: local}}]}";
    s.write_config(general);
    s.write_team("first", team);
    for id in ["second", "third"] {
        s.write_team(
            id,
            "route: {name: root, routes: [{name: main, selector: 'false', receivers: {slack: shared/default}}]}",
        );
    }
    s.start().await;
    let new = s.data_dir().parent().unwrap().join("new");
    for id in ["first", "second", "third"] {
        std::fs::create_dir_all(new.join(id)).unwrap();
        std::fs::write(
            new.join(id).join("alertmanager.yml"),
            if id == "third" {
                "route: {name: root, routes: [{name: main, selector: 'false', receivers: {slack: shared/default}}]}"
            } else {
                "route: ["
            },
        )
        .unwrap();
    }
    s.write_config(&general.replace(": teams", ": new"));
    s.wait_for_reload().await;
    std::fs::write(
        new.join("first/alertmanager.yml"),
        team.replace("name: main", "name: repaired"),
    )
    .unwrap();
    let report = s.wait_for_reload().await;
    assert_eq!(report["retained"], json!(["second"]));
    s.ingest(&[alert("x")]).await;
    let event = s.next_delivery().await.body;
    assert_eq!(event["receivers"]["slack"], "local");
    assert_eq!(event["node"], "repaired");
    assert_eq!(event["team"], "first");
}
#[tokio::test]
async fn restart_preserves_batched_resolutions() {
    let mut s = start().await;
    let a = alert("a");
    let b = alert("b");
    s.ingest(&[a.clone(), b.clone()]).await;
    expect_delivery(&mut s, PRIMARY, "firing", &["a", "b"]).await;
    s.stop().await;
    let end = Utc::now();
    s.start().await;
    s.ingest(&[resolved(a, end), resolved(b, end)]).await;
    expect_delivery(&mut s, PRIMARY, "resolved", &["a", "b"]).await;
}

#[tokio::test]
async fn equivalent_team_directory_paths_preserve_notification_history() {
    let mut server = Harness::new().await;
    let general = "teams_dir: teams\nroute: {name: fallback, receivers: {slack: fallback}, group_wait: 50ms, group_interval: 200ms}";
    server.write_config(general);
    server.write_team(
        "ops",
        "route: {name: root, routes: [{name: main, selector: 'true', receivers: {slack: local}}]}",
    );
    server.start().await;
    server.ingest(&[alert("x")]).await;
    assert_eq!(
        server.next_delivery().await.body["receivers"]["slack"],
        "local"
    );
    server.expect_quiet().await;
    server.write_config(&general.replace(": teams", ": ./teams"));
    server.wait_for_reload().await;
    server.expect_quiet().await;
}
