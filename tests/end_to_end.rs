mod support;

use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use reqwest::StatusCode;
use serde_json::{Value, json};

use support::{ALERTS, Delivery, GROUP_INTERVAL, Harness, SILENCE, SILENCES, expect_status};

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
    assert_eq!(delivery.path, format!("/{receiver}"));
    assert_eq!(body["receiver"], receiver);
    assert_eq!(body["version"], "4");
    assert_eq!(body["status"], status);
    assert_eq!(body["groupLabels"], json!({"alertname": "InstanceDown"}));
    let alerts = body["alerts"].as_array().unwrap();
    let mut actual_instances: Vec<_> = alerts
        .iter()
        .map(|alert| {
            assert_eq!(alert["status"], status);
            alert["labels"]["instance"].as_str().unwrap()
        })
        .collect();
    actual_instances.sort_unstable();
    assert_eq!(actual_instances, instances, "{body}");
    delivery
}

async fn silence(server: &Harness) -> String {
    let response: Value = expect_status(
        server.post(SILENCES).json(&json!({
            "selector": "labels.instance == 'muted'",
            "endsAt": (Utc::now() + TimeDelta::minutes(5)).to_rfc3339(),
            "createdBy": "end-to-end test",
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
    assert_eq!(repeat.path, first.path);
    assert_eq!(repeat.body, first.body);
}

#[tokio::test]
async fn silence_created_through_the_api_suppresses_webhooks_until_expired() {
    let mut server = start().await;
    let id = silence(&server).await;
    server.ingest(&[alert("muted")]).await;
    server.expect_quiet().await;

    expect_status(server.delete(&format!("{SILENCE}/{id}")), StatusCode::OK).await;
    expect_delivery(&mut server, PRIMARY, "firing", &["muted"]).await;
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
    expect_delivery(&mut server, PRIMARY, "firing", &["node-1"]).await;

    server.stop().await;
    server.start().await;
    let persisted: Value = expect_status(server.get(&format!("{SILENCE}/{id}")), StatusCode::OK)
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(persisted["id"], id);
    assert_eq!(persisted["selector"], "labels.instance == 'muted'");
    assert_eq!(persisted["status"]["state"], "active");

    server.ingest(&alerts).await;
    server.expect_quiet().await;
    server.ingest(&[alert("node-2")]).await;
    expect_delivery(&mut server, PRIMARY, "firing", &["node-1", "node-2"]).await;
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
async fn valid_reload_sends_existing_alerts_to_the_new_receiver() {
    let mut server = start().await;
    server.ingest(&[alert("node-1")]).await;
    expect_delivery(&mut server, PRIMARY, "firing", &["node-1"]).await;

    server.configure(REPLACEMENT, NO_REPEAT, "");
    expect_status(server.post("/-/reload"), StatusCode::OK).await;
    expect_delivery(&mut server, REPLACEMENT, "firing", &["node-1"]).await;
    server.expect_quiet().await;
}

#[tokio::test]
async fn invalid_reload_keeps_the_original_receiver() {
    let mut server = start().await;
    server.ingest(&[alert("node-1")]).await;
    expect_delivery(&mut server, PRIMARY, "firing", &["node-1"]).await;

    server.write_config("route: {receiver: missing}\nreceivers: [{name: replacement}]\n");
    let error = expect_status(server.post("/-/reload"), StatusCode::BAD_REQUEST)
        .await
        .text()
        .await
        .unwrap();
    assert!(
        error.contains("route.receiver") && error.contains("undefined receiver"),
        "{error}"
    );

    server.ingest(&[alert("node-2")]).await;
    expect_delivery(&mut server, PRIMARY, "firing", &["node-1", "node-2"]).await;
    server.expect_quiet().await;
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
    assert_eq!(alert["labels"]["job"], "node");
    assert_eq!(
        alert["annotations"],
        json!({"summary": "Node exporter is down"})
    );
    assert_eq!(
        alert["startsAt"],
        start.to_rfc3339_opts(SecondsFormat::Millis, true)
    );
    assert_eq!(alert["endsAt"], "0001-01-01T00:00:00Z");
    assert_eq!(alert["generatorURL"], generator_url);
}

#[cfg(unix)]
#[tokio::test]
async fn nested_routes_and_webhooks_deduplicate_after_restart() {
    use alertmanager::store::{Record, StateStore, Store};
    use std::collections::BTreeSet;
    let mut server = Harness::new().await;
    let base = server.webhook_url();
    let yaml = include_str!("fixtures/single.yml").replace("https://example.invalid", base);
    let primary = r#"{}/{labels.team == "db"}/{labels.severity == "critical"}:{alertname="Down"}"#;
    let audit = r#"{}/{labels.team == "db"}#2:{alertname="Down"}"#;
    let expected = [
        ("/one", "primary", primary),
        ("/two", "primary", primary),
        ("/audit", "audit", audit),
        ("/fallback", "fallback", r#"{}:{alertname="Down"}"#),
    ];
    server.write_config(&yaml);
    let alerts = [
        json!({"labels":{"alertname":"Down","team":"db","severity":"critical"}}),
        json!({"labels":{"alertname":"Down","team":"other"}}),
    ];
    server.start().await;
    server.ingest(&alerts).await;
    let mut pending =
        BTreeSet::from(expected.map(|(a, b, c)| (a.to_string(), b.to_string(), c.to_string())));
    for _ in expected {
        let d = server.next_delivery().await;
        assert_eq!(d.body["alerts"].as_array().unwrap().len(), 1);
        assert_eq!(
            d.body["alerts"][0]["labels"]["team"],
            if d.path == "/fallback" { "other" } else { "db" }
        );
        assert!(
            pending.remove(&(
                d.path.clone(),
                d.body["receiver"].as_str().unwrap().into(),
                d.body["groupKey"].as_str().unwrap().into()
            )),
            "{d:?}"
        );
    }
    server.expect_quiet().await;
    server.stop().await;
    {
        let disk = Store::open(&server.data_dir()).unwrap();
        let actual: BTreeSet<_> = disk
            .snapshot()
            .into_iter()
            .filter_map(|record| match record {
                Record::Notification(n) => {
                    Some((n.key.group_key, n.key.receiver, n.key.integration))
                }
                _ => None,
            })
            .collect();
        assert_eq!(actual.len(), expected.len());
        let mut recorded: Vec<_> = actual
            .iter()
            .map(|(key, name, _)| (key.as_str(), name.as_str()))
            .collect();
        let mut wanted = expected.map(|(_, name, key)| (key, name));
        recorded.sort();
        wanted.sort();
        assert_eq!(recorded, wanted);
    }
    server.start().await;
    server.ingest(&alerts).await;
    server.expect_quiet().await;
    server
        .ingest(&[json!({"labels":{"alertname":"Down","team":"other","instance":"second"}})])
        .await;
    let fresh = server.next_delivery().await;
    assert_eq!(fresh.path, "/fallback");
    assert_eq!(fresh.body["receiver"], "fallback");
    assert_eq!(fresh.body["groupKey"], expected[3].2);
    server.expect_quiet().await;
}

#[tokio::test]
async fn api_shows_team_ownership_for_shared_groups_and_one_fallback() {
    let mut server = Harness::new().await;
    server.write_config(
        "teams_dir: teams\nroute: {receiver: other}\nreceivers: [{name: other},{name: log}]",
    );
    for team in ["payments", "ops"] {
        server.write_team(
            team,
            r#"
route:
  routes: [{selector: 'labels.instance == "both"', receiver: shared/log}]
receivers:
  - name: local
    webhook_configs: [{url: https://example.invalid/hidden-token}]
"#,
        );
    }
    server.start().await;
    server.ingest(&[alert("both"), alert("unmatched")]).await;
    let get = async |path: &str| {
        expect_status(server.get(path), StatusCode::OK)
            .await
            .json::<Value>()
            .await
            .unwrap()
    };
    assert_eq!(
        get("/api/v2/receivers").await,
        json!([{"name":"ops/local"},{"name":"payments/local"},{"name":"shared/log"},{"name":"shared/other"}])
    );
    let matched = get("/api/v2/alerts?receiver=shared%2Flog").await;
    assert_eq!(matched.as_array().unwrap().len(), 1);
    assert_eq!(matched[0]["receivers"], json!([{"name":"shared/log"}]));
    let groups = get("/api/v2/alerts/groups?receiver=shared%2Flog").await;
    assert_eq!(groups.as_array().unwrap().len(), 2);
    assert_eq!(groups[0]["team"], "ops");
    assert_eq!(groups[1]["team"], "payments");
    assert_ne!(groups[0]["groupKey"], groups[1]["groupKey"]);
    let fallback = get("/api/v2/alerts/groups?receiver=shared%2Fother").await;
    assert_eq!(fallback.as_array().unwrap().len(), 1);
    assert!(fallback[0].get("team").is_none());
    let status = get("/api/v2/status").await;
    assert_eq!(
        status["config"]["teams"]["applied"],
        json!(["ops", "payments"])
    );
    let yaml = status["config"]["original"].as_str().unwrap();
    assert!(yaml.contains("payments/local") && yaml.contains("shared/log"));
    assert!(!yaml.contains("hidden-token"));
}
