#[path = "support/http.rs"]
mod http;

use std::sync::Arc;
use std::time::Duration;

use alertmanager::alerts::LabelSet;
use alertmanager::pipeline::App;
use alertmanager::silences::SilenceInput;
use alertmanager::store::{NotificationLog, Store};
use axum::Router;
use axum::body::Body;
use axum::http::{Method, StatusCode};
use axum::response::Response;
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};

use http::{NOW, app_and_router, decode, empty_ok, now, request};

const ALERTS: &str = "/api/v2/alerts";
const DRY_RUN: &str = "/api/v2/alerts/dry-run";
const GROUPS: &str = "/api/v2/alerts/groups";
const DEFAULT_END: &str = "2026-01-01T10:07:00.000Z";
const BASIC: &str = r#"
global: {resolve_timeout: 7m}
route: {name: fallback, receivers: {shared/db: target}, group_by: [alertname], group_wait: 1h}
"#;

fn setup(yaml: &str) -> (Arc<App>, Router) {
    setup_with_team(
        yaml,
        "route: {name: root, routes: [{name: main, selector: 'false', receivers: {shared/db: target}}]}",
    )
}

fn setup_with_team(yaml: &str, team: &str) -> (Arc<App>, Router) {
    app_and_router(yaml, team, Arc::new(Store::in_memory()))
}

async fn post(router: &Router, body: impl Into<Body>) -> Response {
    request(router, Method::POST, ALERTS, Some("application/json"), body).await
}

async fn dry_run(router: &Router, body: Value, status: StatusCode) -> Value {
    let response = request(
        router,
        Method::POST,
        DRY_RUN,
        Some("application/json"),
        body.to_string(),
    )
    .await;
    decode(response, status).await
}

#[tokio::test]
async fn dry_run_predicts_nested_and_continuing_branches_without_publishing() {
    let records = Arc::new(Store::in_memory());
    let (app, router) = app_and_router(
        BASIC,
        r#"
route:
  name: root
  routes:
    - name: parent
      selector: 'labels.service == "db"'
      receivers: {data/local: target}
      continue: true
      routes:
        - name: child
          selector: 'labels.severity == "critical"'
          group_by: [cluster, missing]
    - name: log
      selector: 'true'
      receivers: {shared/db: target}
    - name: unreachable
      selector: 'true'
      receivers: {data/local: target}
"#,
        records.clone(),
    );
    let labels = json!({"alertname":"Down","cluster":"east","service":"db","severity":"critical","empty":""});
    let input = json!([{"labels":labels,"annotations":{"note":"example"}}]);
    let predictions = dry_run(&router, input.clone(), StatusCode::OK).await;
    assert_eq!(predictions.as_array().unwrap().len(), 1);
    let preview = &predictions[0];
    assert_eq!(preview["fingerprint"], fingerprint(&labels));
    assert_eq!(preview["selectorErrors"], json!([]));
    let predicted = preview["groups"].as_array().unwrap();
    assert_eq!(predicted.len(), 2);
    assert_eq!(predicted[0]["team"], "data");
    assert_eq!(predicted[0]["node"], "child");
    assert_eq!(predicted[0]["receivers"], json!({}));
    assert_eq!(predicted[0]["labels"], json!({"cluster":"east"}));
    assert_eq!(predicted[1]["node"], "log");
    assert_eq!(predicted[1]["labels"], json!({"alertname":"Down"}));
    assert!(app.alerts().fingerprints().is_empty());
    assert_eq!(app.active_pipeline().await.group_count(), 0);
    for group in predicted {
        let key = group["groupKey"].as_str().unwrap();
        assert!(records.notification(key).is_none());
    }

    empty_ok(post(&router, input.to_string()).await).await;
    let actual = get(&router, GROUPS, &[], StatusCode::OK).await;
    assert_eq!(actual.as_array().unwrap().len(), predicted.len());
    for destination in predicted {
        let group = actual
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["groupKey"] == destination["groupKey"])
            .unwrap();
        for field in ["team", "node", "labels", "receivers"] {
            assert_eq!(group[field], destination[field]);
        }
        assert_eq!(group["alerts"][0]["fingerprint"], preview["fingerprint"]);
    }
    let again = dry_run(
        &router,
        json!([{"labels":labels,"endsAt":NOW}]),
        StatusCode::OK,
    )
    .await;
    assert_eq!(again, predictions);
    assert_eq!(get(&router, GROUPS, &[], StatusCode::OK).await, actual);
}

#[tokio::test]
async fn dry_run_reports_selector_errors_and_fallback_without_changing_metrics() {
    let (_, router) = setup_with_team(
        BASIC,
        "route: {name: root, routes: [{name: high, selector: 'int(labels.port) > 80', receivers: {shared/db: target}}]}",
    );
    let before = metrics(&router).await;
    let bad_port = json!({"port":"bad","alertname":"Down"});
    let high_port = json!({"port":"443","alertname":"Down"});
    let input = json!([
        {"labels":bad_port},
        {"labels":high_port, "generatorURL":"https://example.org", "startsAt":NOW},
        {"labels":bad_port, "annotations":{"summary":"updated"}}
    ]);
    let results = dry_run(&router, input, StatusCode::OK).await;
    assert_eq!(results.as_array().unwrap().len(), 3);
    assert_eq!(results[2], results[0]);
    assert_eq!(results[0]["fingerprint"], fingerprint(&bad_port));
    assert_eq!(results[1]["fingerprint"], fingerprint(&high_port));
    assert_eq!(results[1]["groups"][0]["node"], "high");
    assert_eq!(results[1]["selectorErrors"], json!([]));
    let preview = &results[0];
    assert_eq!(
        preview["groups"],
        json!([{
            "node":"fallback","groupKey":r#"shared/fallback:{alertname="Down"}"#,
            "labels":{"alertname":"Down"},"receivers":{"shared/db":"target"}
        }])
    );
    let errors = preview["selectorErrors"].as_array().unwrap();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0]["team"], "data");
    assert_eq!(errors[0]["node"], "high");
    assert!(!errors[0]["message"].as_str().unwrap().is_empty());
    assert_eq!(metrics(&router).await, before);
}

#[tokio::test]
async fn dry_run_validates_the_same_alert_array_as_ingestion() {
    let (app, router) = setup(BASIC);
    assert_eq!(dry_run(&router, json!([]), StatusCode::OK).await, json!([]));
    empty_ok(post(&router, "[]").await).await;
    for input in [
        json!({"labels":{"alertname":"Down"}}),
        json!([null, {}, {"labels":{"all":""}}, {"labels":{"alertname":1}}]),
        json!([{"labels":{"a":"b"},"startsAt":"invalid"}]),
        json!([{"labels":{"a":"b"},"startsAt":NOW,"endsAt":"0001-06-01T00:00:00Z"}]),
    ] {
        let error = dry_run(&router, input.clone(), StatusCode::BAD_REQUEST).await;
        let ingest_error = decode(
            post(&router, input.to_string()).await,
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(error, ingest_error);
    }
    for (method, content, body, status) in [
        (Method::GET, None, "", StatusCode::METHOD_NOT_ALLOWED),
        (Method::POST, None, "{}", StatusCode::UNSUPPORTED_MEDIA_TYPE),
        (
            Method::POST,
            Some("application/json"),
            "{",
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let response = request(&router, method, DRY_RUN, content, body).await;
        assert!(decode(response, status).await.is_string());
    }
    assert!(app.alerts().fingerprints().is_empty());
}

#[tokio::test]
async fn mixed_dry_run_reports_all_invalid_indexes_and_publishes_nothing() {
    let (app, router) = setup(BASIC);
    let batch = json!([
        {"labels":{"alertname":"Valid"}},
        false,
        {"labels":{"alertname":"Another"}},
        {"labels":{"a":"b"},"startsAt":NOW,"endsAt":"2025-01-01T00:00:00Z"}
    ]);
    let error = dry_run(&router, batch.clone(), StatusCode::BAD_REQUEST).await;
    assert_eq!(
        error,
        "alert[1]: expected an alert object\nalert[3]: endsAt is before startsAt"
    );
    assert!(app.alerts().fingerprints().is_empty());
    assert_eq!(app.active_pipeline().await.group_count(), 0);
    let ingest_error = decode(
        post(&router, batch.to_string()).await,
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(ingest_error, error);
    assert_eq!(app.alerts().fingerprints().len(), 2);
}

async fn get(router: &Router, path: &str, params: &[(&str, &str)], status: StatusCode) -> Value {
    let query = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(params)
        .finish();
    let path = format!("{path}?{query}");
    decode(
        request(router, Method::GET, &path, None, Body::empty()).await,
        status,
    )
    .await
}

#[tokio::test]
async fn repeated_team_filters_return_json_errors() {
    let (_app, router) = setup(BASIC);
    for endpoint in [
        "/api/v2/status",
        "/api/v2/routes",
        ALERTS,
        GROUPS,
        "/api/v2/silences",
    ] {
        let error = get(
            &router,
            endpoint,
            &[("team", "data"), ("team", "other")],
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(error, "team: expected a single value");
    }
}

fn fingerprint(labels: &Value) -> String {
    LabelSet::new(serde_json::from_value(labels.clone()).unwrap())
        .unwrap()
        .fingerprint()
        .to_string()
}

fn alert(labels: Value, receivers: Value) -> Value {
    json!({
        "fingerprint": fingerprint(&labels),
        "labels": labels,
        "annotations": {},
        "startsAt": NOW,
        "endsAt": DEFAULT_END,
        "updatedAt": NOW,
        "generatorURL": "",
        "receivers": receivers,
        "status": {"state": "active", "silencedBy": [], "inhibitedBy": [], "mutedBy": []},
    })
}

fn group(node: &str, labels: Value, receiver: &str, alerts: Vec<Value>) -> Value {
    let (name, value) = labels.as_object().unwrap().iter().next().unwrap();
    let mut group = json!({
        "node": node,
        "labels": labels,
        "receivers": {(receiver): "target"},
        "routeLabels": {},
        "alerts": sorted(alerts),
    });
    let prefix = if node == "fallback" {
        "shared"
    } else {
        group["team"] = json!("data");
        "team/data"
    };
    group["groupKey"] = json!(format!("{prefix}/{node}:{{{name}={value}}}"));
    group
}

fn sorted(mut alerts: Vec<Value>) -> Vec<Value> {
    alerts.sort_by(|a, b| a["fingerprint"].as_str().cmp(&b["fingerprint"].as_str()));
    alerts
}

#[tokio::test(start_paused = true)]
async fn accepts_prometheus_batch_and_returns_complete_alerts_groups_and_receivers() {
    let (_, router) = setup_with_team(
        r#"
global: {resolve_timeout: 7m}
route:
  name: fallback
  receivers: {shared/unused: target}
  group_by: [alertname]
  group_wait: 1h
"#,
        r#"
route:
  name: root
  routes:
  - {name: web, selector: 'true', receivers: {shared/web: target}, continue: true}
  - {name: db, selector: 'true', receivers: {shared/db: target}, continue: true}
  - {name: web-copy, selector: 'true', receivers: {shared/web: target}}
"#,
    );
    empty_ok(
        request(
            &router,
            Method::POST,
            ALERTS,
            Some("application/json; charset=utf-8"),
            r#"[
            {"labels":{"alertname":"Down","node":"n1","empty":""},
             "annotations":{"summary":"n1 is down","empty":""},
             "startsAt":"2026-01-01T18:58:00.123456+09:00",
             "endsAt":"2026-01-01T10:04:00Z",
             "generatorURL":"http://prometheus.internal/graph",
             "ignored":{"anything":true}},
            {"labels":{"alertname":"Down","node":"n2"},"startsAt":"0001-01-01T00:00:00Z",
             "endsAt":"2026-01-01T10:04:00Z"},
            {"labels":{"alertname":"Clear"},"endsAt":"2026-01-01T10:00:00Z"},
            {"labels":{"alertname":"Warning"}}
        ]"#,
        )
        .await,
    )
    .await;
    let receivers = json!([{"name":"shared/web"},{"name":"shared/db"}]);
    let mut first = alert(json!({"alertname":"Down","node":"n1"}), receivers.clone());
    first["startsAt"] = json!("2026-01-01T09:58:00.123Z");
    first["endsAt"] = json!("2026-01-01T10:04:00.000Z");
    first["annotations"] = json!({"summary":"n1 is down"});
    first["generatorURL"] = json!("http://prometheus.internal/graph");
    let mut second = alert(json!({"alertname":"Down","node":"n2"}), receivers.clone());
    second["endsAt"] = first["endsAt"].clone();
    let warning = alert(json!({"alertname":"Warning"}), receivers);

    let expected = json!(sorted(vec![first.clone(), second.clone(), warning.clone()]));
    assert_eq!(get(&router, ALERTS, &[], StatusCode::OK).await, expected);
    for path in [ALERTS, GROUPS] {
        assert_eq!(
            get(&router, path, &[("receiver", "")], StatusCode::OK).await,
            get(&router, path, &[], StatusCode::OK).await
        );
    }
    for (pattern, matches) in [
        ("shared/web|shared/db", true),
        ("(?x) shared/web # comment", true),
        ("d", false),
        ("we|b", false),
    ] {
        assert_eq!(
            get(&router, ALERTS, &[("receiver", pattern)], StatusCode::OK).await,
            if matches { expected.clone() } else { json!([]) },
        );
    }
    let expected_groups = |labels, alerts: Vec<Value>| {
        [
            ("shared/db", "db"),
            ("shared/web", "web-copy"),
            ("shared/web", "web"),
        ]
        .map(|(receiver, node)| group(node, json!({"alertname": labels}), receiver, alerts.clone()))
    };
    assert_eq!(
        get(&router, GROUPS, &[], StatusCode::OK).await,
        json!(
            [
                expected_groups("Down", vec![first.clone(), second]),
                expected_groups("Warning", vec![warning])
            ]
            .concat()
        )
    );
    let params = [
        ("filter", r#"labels.alertname == "Down""#),
        ("filter", r#"labels.node == "n1""#),
        ("receiver", "shared/db"),
    ];
    assert_eq!(
        get(&router, ALERTS, &params, StatusCode::OK).await,
        json!([first])
    );
    assert_eq!(
        get(&router, GROUPS, &params, StatusCode::OK).await,
        json!([group(
            "db",
            json!({"alertname":"Down"}),
            "shared/db",
            vec![first]
        )])
    );
    let runtime_failure = [("filter", "int(labels.node) > 0")];
    for path in [ALERTS, GROUPS] {
        assert_eq!(
            get(&router, path, &runtime_failure, StatusCode::OK).await,
            json!([])
        );
    }
    assert_eq!(
        get(&router, "/api/v2/receivers", &[], StatusCode::OK).await,
        json!([{"name":"shared/db"},{"name":"shared/unused"},{"name":"shared/web"}])
    );
}

#[tokio::test(start_paused = true)]
async fn node_filter_and_maps_are_independent_for_parent_and_child() {
    let (_app, router) = setup_with_team(
        BASIC,
        r#"
route:
  name: root
  routes:
    - name: database
      selector: 'true'
      receivers: {shared/db: target}
      routes:
        - {name: urgent, selector: 'labels.severity == "critical"'}
        - {name: inactive, selector: 'false'}
"#,
    );
    let team = ("team", "data");
    assert_eq!(
        get(&router, "/api/v2/routes", &[team], StatusCode::OK).await,
        json!(["data/database", "data/urgent", "data/inactive"])
    );
    empty_ok(
        post(
            &router,
            r#"[
        {"labels":{"alertname":"Slow","severity":"warning"}},
        {"labels":{"alertname":"Down","severity":"critical"}}
    ]"#,
        )
        .await,
    )
    .await;
    for (node, alert) in [("database", "Slow"), ("urgent", "Down")] {
        let groups = get(&router, GROUPS, &[team, ("node", node)], StatusCode::OK).await;
        assert_eq!(groups.as_array().unwrap().len(), 1);
        assert_eq!(groups[0]["node"], node);
        assert_eq!(groups[0]["labels"]["alertname"], alert);
        assert_eq!(
            groups[0]["receivers"],
            if node == "urgent" {
                json!({})
            } else {
                json!({"shared/db":"target"})
            }
        );
    }
    let all = get(&router, GROUPS, &[team], StatusCode::OK).await;
    assert_eq!(all.as_array().unwrap().len(), 2);
    assert_eq!(
        get(&router, GROUPS, &[team, ("node", "root")], StatusCode::OK).await,
        json!([])
    );
}

#[tokio::test(start_paused = true)]
async fn applies_every_time_default_with_missing_null_and_go_zero_times() {
    let (app, router) = setup(BASIC);
    let zero = json!("0001-01-01T00:00:00Z");
    let start: DateTime<Utc> = "2026-01-01T09:59:00Z".parse().unwrap();
    let end: DateTime<Utc> = "2026-01-01T10:01:00Z".parse().unwrap();
    let default = DEFAULT_END.parse().unwrap();
    let cases = [
        (None, None, now(), default, true),
        (Some(Value::Null), Some(Value::Null), now(), default, true),
        (Some(zero.clone()), Some(zero.clone()), now(), default, true),
        (
            Some(json!("0001-01-01T01:00:00+01:00")),
            None,
            now(),
            default,
            true,
        ),
        (
            Some(json!("0001-01-01T00:00:00.000000001Z")),
            Some(json!("0001-06-01T00:00:00Z")),
            "0001-01-01T00:00:00Z".parse().unwrap(),
            "0001-06-01T00:00:00Z".parse().unwrap(),
            false,
        ),
        (
            Some(json!((start).to_rfc3339())),
            Some(zero.clone()),
            start,
            default,
            true,
        ),
        (
            Some(json!((now() + TimeDelta::minutes(1)).to_rfc3339())),
            None,
            now() + TimeDelta::minutes(1),
            default,
            true,
        ),
        (
            Some(zero.clone()),
            Some(json!((end).to_rfc3339())),
            now(),
            end,
            false,
        ),
        (
            Some(zero),
            Some(json!((start).to_rfc3339())),
            start,
            start,
            false,
        ),
        (
            Some(json!((start).to_rfc3339())),
            Some(json!((end).to_rfc3339())),
            start,
            end,
            false,
        ),
    ];
    let inputs: Vec<_> = cases
        .iter()
        .enumerate()
        .map(|(index, (start, end, ..))| {
            let mut input = json!({"labels":{"alertname":index.to_string()}});
            if let Some(start) = start {
                input["startsAt"] = start.clone();
            }
            if let Some(end) = end {
                input["endsAt"] = end.clone();
            }
            input
        })
        .collect();
    empty_ok(post(&router, json!(inputs).to_string()).await).await;
    for (index, (_, _, start, end, defaulted)) in cases.into_iter().enumerate() {
        let labels = LabelSet::new([("alertname".into(), index.to_string())].into()).unwrap();
        let stored = app.alerts().get(labels.fingerprint()).unwrap();
        assert_eq!(
            (
                stored.starts_at,
                stored.ends_at,
                stored.ends_at_defaulted,
                stored.updated_at
            ),
            (start, end, defaulted, now()),
            "time case {index}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn implicit_refreshes_preserve_an_explicit_deadline_until_they_extend_it() {
    let (app, router) = setup(BASIC);
    let labels = LabelSet::new([("alertname".into(), "Refresh".into())].into()).unwrap();
    let stored = || app.alerts().get(labels.fingerprint()).unwrap();
    let submit = async |end: Option<&str>| {
        let mut input = json!({"labels": labels});
        if let Some(end) = end {
            input["endsAt"] = json!(end);
        }
        empty_ok(post(&router, json!([input]).to_string()).await).await;
    };

    // The configured timeout is seven minutes. The third refresh ties the deadline.
    submit(Some("2026-01-01T10:10:00Z")).await;
    for _ in 0..3 {
        tokio::time::advance(Duration::from_secs(60)).await;
        submit(None).await;
        assert_eq!(stored().ends_at, now() + TimeDelta::minutes(10));
        assert!(!stored().ends_at_defaulted);
    }
    tokio::time::advance(Duration::from_secs(60)).await;
    submit(None).await;
    assert_eq!(stored().ends_at, now() + TimeDelta::minutes(11));
    assert!(stored().ends_at_defaulted);

    // A sender can replace an implicit deadline and explicitly resolve at any time.
    submit(Some("2026-01-01T10:09:00Z")).await;
    assert_eq!(stored().ends_at, now() + TimeDelta::minutes(9));
    assert!(!stored().ends_at_defaulted);
    submit(Some("2026-01-01T10:04:00Z")).await;
    assert!(!stored().is_firing(app.now()));
    assert_eq!(get(&router, ALERTS, &[], StatusCode::OK).await, json!([]));
}

#[tokio::test(start_paused = true)]
async fn truncates_received_times_before_validation_and_storage() {
    let (app, router) = setup(BASIC);
    empty_ok(
        post(
            &router,
            r#"[{"labels":{"alertname":"MillisecondBoundary"},
                 "startsAt":"2026-01-01T10:00:00.0009Z",
                 "endsAt":"2026-01-01T10:00:00.0001Z"}]"#,
        )
        .await,
    )
    .await;

    let labels =
        LabelSet::new([("alertname".into(), "MillisecondBoundary".into())].into()).unwrap();
    let stored = app.alerts().get(labels.fingerprint()).unwrap();
    assert_eq!(stored.starts_at, now());
    assert_eq!(stored.ends_at, now());
    for path in [ALERTS, GROUPS] {
        assert_eq!(get(&router, path, &[], StatusCode::OK).await, json!([]));
    }
}

#[tokio::test(start_paused = true)]
async fn rejects_bad_elements_individually_and_never_stores_a_malformed_document() {
    let (app, router) = setup(BASIC);
    let body = r#"[
        {"labels":{"alertname":"One"}},
        {"labels":{"alertname":42}},
        {"labels":{"alertname":""}},
        {"labels":{"":"bad","another":"good"}},
        {"labels":{"alertname":"BadTime"},"startsAt":"not a date"},
        {"labels":{"alertname":"Reverse"},"startsAt":"2026-01-01T10:01:00Z","endsAt":"2026-01-01T10:00:00Z"},
        {"labels":{"alertname":"Future"},"startsAt":"2026-01-01T11:00:00Z"},
        {"generatorURL":"https://example.com/"},
        null,
        [{"alertname":"Array"}],
        {"labels":{"alertname":"Two"},"unknown":1e99999}
    ]"#;
    let error = decode(post(&router, body).await, StatusCode::BAD_REQUEST).await;
    let lines: Vec<_> = error.as_str().unwrap().lines().collect();
    for (index, reason) in [
        "labels.alertname",
        "empty",
        "name",
        "startsAt",
        "before startsAt", // explicit end
        "before startsAt", // default end
        "labels",
        "object",
        "object",
    ]
    .into_iter()
    .enumerate()
    {
        assert!(
            lines[index].starts_with(&format!("alert[{}]: ", index + 1)),
            "{lines:?}"
        );
        assert!(lines[index].contains(reason), "{lines:?}");
    }
    assert_eq!(lines.len(), 9);

    for invalid in [
        r#"[{"labels":{"alertname":"NeverStored"}},]"#,
        r#"[{"labels":{"alertname":"NeverStored"}}] garbage"#,
        r#"{"labels":{"alertname":"NotAnArray"}}"#,
        "null",
        "",
    ] {
        let error = decode(post(&router, invalid).await, StatusCode::BAD_REQUEST).await;
        assert!(error.as_str().unwrap().contains("invalid alert array"));
    }
    empty_ok(post(&router, "[]").await).await;
    assert_eq!(app.alerts().fingerprints().len(), 2);
    assert_eq!(
        get(&router, ALERTS, &[], StatusCode::OK).await,
        json!(sorted(vec![
            alert(json!({"alertname":"One"}), json!([{"name":"shared/db"}])),
            alert(json!({"alertname":"Two"}), json!([{"name":"shared/db"}])),
        ]))
    );
}

#[tokio::test]
async fn one_alert_keeps_distinct_route_muting_in_group_queries() {
    let (app, router) = setup_with_team(
        &format!("{BASIC}time_intervals: [{{name: always, time_intervals: [{{}}]}}]\n"),
        r#"route:
  name: root
  routes:
    - {name: maintenance, selector: 'true', receivers: {shared/db: target}, continue: true, mute_time_intervals: [always]}
    - {name: regular, selector: 'true', receivers: {shared/db: target}}
"#,
    );
    assert_eq!(
        post(&router, r#"[{"labels":{"alertname":"Fanout"}}]"#)
            .await
            .status(),
        StatusCode::OK
    );
    for (param, expected) in [("muted", "active"), ("active", "suppressed")] {
        let groups = get(&router, GROUPS, &[(param, "false")], StatusCode::OK).await;
        assert_eq!(groups.as_array().unwrap().len(), 1);
        let alert = &groups[0]["alerts"][0];
        assert_eq!(alert["status"]["state"], expected);
        assert_eq!(alert["receivers"], json!([{"name":"shared/db"}]));
    }
    app.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn reports_and_filters_silenced_inhibited_active_and_time_muted_alerts() {
    let (app, router) = setup_with_team(
        r#"
global: {resolve_timeout: 7m}
route:
  name: fallback
  receivers: {shared/db: target}
  group_by: [bucket]
  group_wait: 1h
inhibit_rules:
- name: dependency
  selector: 'source.labels.alertname == "Source" && target.labels.alertname == "Inhibited"'
time_intervals:
- name: maintenance
  time_intervals: [{times: [{start_time: "09:00", end_time: "11:00"}]}]
"#,
        r#"
route:
  name: root
  routes:
  - name: timed
    selector: 'labels.alertname == "Timed"'
    receivers: {shared/db: target}
    mute_time_intervals: [maintenance]
"#,
    );
    let silence_id = app
        .set_silence(
            SilenceInput {
                team: alertmanager::team::Scope::Shared,
                id: None,
                selector: r#"labels.alertname == "Silenced""#.into(),
                starts_at: Some(now()),
                ends_at: now() + TimeDelta::hours(1),
                created_by: "operator".into(),
                comment: "Maintenance".into(),
            },
            None,
        )
        .await
        .unwrap();
    let alerts = [
        ("Source", "mixed"),
        ("Inhibited", "mixed"),
        ("Silenced", "isolated"),
        ("Timed", "timed"),
        ("Plain", "mixed"),
    ];
    let labels = |name, bucket| json!({"alertname": name, "bucket": bucket});
    let input: Vec<_> = alerts
        .iter()
        .map(|&(name, bucket)| json!({"labels":labels(name, bucket)}))
        .collect();
    empty_ok(post(&router, json!(input).to_string()).await).await;

    let response = request(
        &router,
        Method::GET,
        "/api/v2/alerts/groups?format=ndjson",
        None,
        Body::empty(),
    )
    .await;
    let bytes = axum::body::to_bytes(response.into_body(), 100000)
        .await
        .unwrap();
    let streamed = std::str::from_utf8(&bytes)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str::<Value>(s).unwrap())
        .collect::<Vec<_>>();
    let regular = get(&router, GROUPS, &[], StatusCode::OK).await;
    assert_eq!(streamed.len(), regular.as_array().unwrap().len());
    for (index, (summary, group)) in streamed.iter().zip(regular.as_array().unwrap()).enumerate() {
        let page = get(
            &router,
            GROUPS,
            &[
                ("limit", "1"),
                ("memberLimit", "100"),
                ("offset", &index.to_string()),
            ],
            StatusCode::OK,
        )
        .await;
        assert_eq!(page["items"][0]["alerts"], group["alerts"]);
        assert_eq!(page["items"][0]["groupKey"], group["groupKey"]);
        assert_eq!(summary["groupKey"], group["groupKey"]);
        assert_eq!(summary["alerts"], json!([]));
        let members = group["alerts"].as_array().unwrap();
        assert_eq!(summary["members"].as_array().unwrap().len(), members.len());
        for (id, member) in summary["members"].as_array().unwrap().iter().zip(members) {
            assert_eq!(id, &member["fingerprint"]);
            let status = &summary["suppression"][id.as_str().unwrap()];
            if member["status"]["state"] == "active" {
                assert!(status.is_null());
            } else {
                assert_eq!(*status, member["status"]);
            }
        }
    }
    let [source, mut inhibited, mut silenced, timed, plain] =
        alerts.map(|(name, bucket)| alert(labels(name, bucket), json!([{"name":"shared/db"}])));
    inhibited["status"]["state"] = json!("suppressed");
    inhibited["status"]["inhibitedBy"] = json!([source["fingerprint"]]);
    silenced["status"]["state"] = json!("suppressed");
    silenced["status"]["silencedBy"] = json!([silence_id]);
    assert_eq!(
        get(&router, ALERTS, &[], StatusCode::OK).await,
        json!(sorted(vec![
            source.clone(),
            inhibited.clone(),
            silenced.clone(),
            timed.clone(),
            plain.clone(),
        ]))
    );

    let mut muted = timed.clone();
    muted["status"]["state"] = json!("suppressed");
    muted["status"]["mutedBy"] = json!(["maintenance"]);
    let isolated = group(
        "fallback",
        json!({"bucket":"isolated"}),
        "shared/db",
        vec![silenced.clone()],
    );
    let mixed = group(
        "fallback",
        json!({"bucket":"mixed"}),
        "shared/db",
        vec![source.clone(), inhibited.clone(), plain.clone()],
    );
    let timed_group = group("timed", json!({"bucket":"timed"}), "shared/db", vec![muted]);
    assert_eq!(
        get(&router, GROUPS, &[], StatusCode::OK).await,
        json!([isolated, mixed, timed_group])
    );
    for (flag, expected_alerts, expected_groups) in [
        (
            "active",
            vec![inhibited.clone(), silenced.clone()],
            vec![
                isolated.clone(),
                group(
                    "fallback",
                    json!({"bucket":"mixed"}),
                    "shared/db",
                    vec![inhibited.clone()],
                ),
                timed_group.clone(),
            ],
        ),
        (
            "silenced",
            vec![
                source.clone(),
                inhibited.clone(),
                timed.clone(),
                plain.clone(),
            ],
            vec![mixed.clone(), timed_group.clone()],
        ),
        (
            "inhibited",
            vec![source.clone(), silenced.clone(), timed, plain.clone()],
            vec![
                isolated,
                group(
                    "fallback",
                    json!({"bucket":"mixed"}),
                    "shared/db",
                    vec![source, plain],
                ),
                timed_group,
            ],
        ),
    ] {
        let params = [(flag, "false")];
        assert_eq!(
            get(&router, ALERTS, &params, StatusCode::OK).await,
            json!(sorted(expected_alerts)),
            "{flag}"
        );
        assert_eq!(
            get(&router, GROUPS, &params, StatusCode::OK).await,
            json!(expected_groups),
            "{flag}"
        );
    }
    assert_eq!(
        get(&router, GROUPS, &[("muted", "false")], StatusCode::OK).await,
        json!([mixed])
    );
    assert_eq!(
        get(
            &router,
            GROUPS,
            &[
                ("muted", "false"),
                ("filter", r#"labels.alertname == "Inhibited""#)
            ],
            StatusCode::OK
        )
        .await,
        json!([])
    );
}

#[tokio::test(start_paused = true)]
async fn returns_complete_status_with_node_receiver_maps() {
    let (app, router) = setup(
        r#"
route: {name: fallback, receivers: {shared/db: target}}
"#,
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    let status = get(&router, "/api/v2/status", &[], StatusCode::OK).await;
    assert_eq!(
        status,
        json!({
            "cluster": {"status":"disabled"},
            "versionInfo": {"version":env!("CARGO_PKG_VERSION"), "revision":env!("ALERTMANAGER_REVISION")},
            "config": {"original":app.active_pipeline().await.config.to_redacted_yaml(), "teams":{"applied":["data"],"retained":[],"skipped":[],"removed":[],"errors":[]}},
            "uptime": NOW,
        })
    );
    let config = status["config"]["original"].as_str().unwrap();
    let parsed: serde_yaml_ng::Value = serde_yaml_ng::from_str(config).unwrap();
    assert_eq!(
        serde_json::to_value(&parsed["route"]["receivers"]).unwrap(),
        json!({"shared/db":"target"})
    );
    assert!(config.contains("resolve_timeout: 5m"));
}

#[tokio::test(start_paused = true)]
async fn invalid_queries_and_http_errors_use_json_strings() {
    let (app, router) = setup(BASIC);
    for path in [ALERTS, GROUPS] {
        let error = get(
            &router,
            path,
            &[("receiver", ""), ("receiver", "db")],
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(error, "receiver: expected a single value");
        for (param, value) in [
            ("filter", "labels."),
            ("filter", r#"team="db""#),
            ("receiver", "["),
            ("receiver", &"x".repeat(4097)),
            ("receiver", "db)|(?:other"),
            ("active", "maybe"),
            ("silenced", ""),
            ("inhibited", "yes"),
        ] {
            let error = get(&router, path, &[(param, value)], StatusCode::BAD_REQUEST).await;
            assert!(error.as_str().unwrap().starts_with(param), "{error}");
        }
    }
    assert!(
        get(&router, GROUPS, &[("muted", "no")], StatusCode::BAD_REQUEST)
            .await
            .is_string()
    );
    for path in [
        "/api/v2",
        "/api/v2/",
        "/api/v2/missing",
        "/api/v2/alerts/extra",
    ] {
        assert!(
            get(&router, path, &[], StatusCode::NOT_FOUND)
                .await
                .is_string(),
            "{path}"
        );
    }

    for (method, path) in [
        (Method::PATCH, ALERTS),
        (Method::POST, GROUPS),
        (Method::DELETE, "/api/v2/status"),
        (Method::OPTIONS, "/api/v2/receivers"),
    ] {
        let response = request(&router, method, path, None, Body::empty()).await;
        assert!(response.headers().contains_key("allow"));
        assert!(
            !response
                .headers()
                .contains_key("access-control-allow-origin")
        );
        assert!(
            decode(response, StatusCode::METHOD_NOT_ALLOWED)
                .await
                .is_string()
        );
    }
    for content_type in [
        None,
        Some("text/plain"),
        Some("application/vnd.example+json"),
        Some("application/json+other"),
    ] {
        let response = request(&router, Method::POST, ALERTS, content_type, "[]").await;
        assert!(
            decode(response, StatusCode::UNSUPPORTED_MEDIA_TYPE)
                .await
                .is_string()
        );
    }

    let mut exact_limit = Vec::from(b"[]");
    exact_limit.resize(10 * 1024 * 1024, b' ');
    empty_ok(post(&router, exact_limit.clone()).await).await;
    // Exercise the limit while streaming without a declared Content-Length.
    let chunks = futures_util::stream::iter([Ok::<_, std::io::Error>(exact_limit), Ok(vec![b' '])]);
    assert!(
        decode(
            post(&router, Body::from_stream(chunks)).await,
            StatusCode::PAYLOAD_TOO_LARGE
        )
        .await
        .is_string()
    );
    app.begin_shutdown();
    assert!(
        decode(
            post(&router, r#"[{"labels":{"alertname":"TooLate"}}]"#).await,
            StatusCode::SERVICE_UNAVAILABLE
        )
        .await
        .is_string()
    );
    assert!(app.alerts().fingerprints().is_empty());
}

#[tokio::test(start_paused = true)]
async fn nullable_alert_fields_and_generated_times_round_trip() {
    let (_, router) = setup(BASIC);
    tokio::time::advance(Duration::from_micros(617)).await;
    let labels = json!({"alertname":"A"});
    let batch = json!([{"labels":labels, "annotations":null, "generatorURL":null}]);
    let preview = dry_run(&router, batch.clone(), StatusCode::OK).await;
    assert_eq!(preview.as_array().unwrap().len(), 1);
    empty_ok(post(&router, batch.to_string()).await).await;
    let alerts = get(&router, ALERTS, &[], StatusCode::OK).await;
    assert_eq!(alerts[0]["annotations"], json!({}));
    assert_eq!(alerts[0]["generatorURL"], "");
    let start = &alerts[0]["startsAt"];
    assert_eq!(start, NOW);
    for (end, remaining) in [
        (json!((now() - TimeDelta::milliseconds(1)).to_rfc3339()), 1),
        (start.clone(), 0),
    ] {
        empty_ok(post(&router, json!([{"labels":labels,"endsAt":end}]).to_string()).await).await;
        let alerts = get(&router, ALERTS, &[], StatusCode::OK).await;
        assert_eq!(alerts.as_array().unwrap().len(), remaining);
    }
}

async fn metrics(router: &Router) -> String {
    let response = request(router, Method::GET, "/metrics", None, "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test]
async fn application_registries_do_not_share_alert_counters() {
    let (_, first) = setup(BASIC);
    let (_, second) = setup(BASIC);
    empty_ok(post(&first, r#"[{"labels":{"a":"b"}}]"#).await).await;
    let name = r#"alerts_received_total{status="firing"}"#;
    assert_sample(&metrics(&first).await, name, 1);
    assert_sample(&metrics(&second).await, name, 0);
}

#[tokio::test]
async fn body_rejections_exclude_dry_runs_and_count_invalid_entries_separately() {
    let (_, router) = setup(BASIC);
    for (path, body) in [(DRY_RUN, "{}"), (ALERTS, "{}"), (ALERTS, "[{},false]")] {
        let response = request(&router, Method::POST, path, Some("application/json"), body).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    let samples = metrics(&router).await;
    assert_sample(
        &samples,
        r#"alert_batches_rejected_total{reason="body"}"#,
        1,
    );
    assert_sample(&samples, "alerts_invalid_total", 2);
}

fn assert_sample(samples: &str, series: &str, value: u64) {
    let expected = format!("alertmanager_{series} {value}");
    assert!(
        samples.lines().any(|line| line == expected),
        "missing {expected}"
    );
}

#[tokio::test]
async fn streamed_lists_keep_snapshot_fields_and_valid_array_boundaries() {
    use futures_util::TryStreamExt;
    let (_, router) = setup(BASIC);
    let alerts: Vec<_> = (0..4)
        .map(|i| {
            json!({
                "labels":{"alertname":format!("A{i}")},
                "annotations":{"summary":"x".repeat(40000)},
                "generatorURL":"http://source.example/"
            })
        })
        .collect();
    empty_ok(post(&router, json!(alerts).to_string()).await).await;
    let list = request(&router, Method::GET, ALERTS, None, Body::empty()).await;
    let groups = request(&router, Method::GET, GROUPS, None, Body::empty()).await;
    empty_ok(post(&router, json!([{"labels":{"alertname":"A0"}}]).to_string()).await).await;
    for (response, grouped) in [(list, false), (groups, true)] {
        let chunks: Vec<_> = response
            .into_body()
            .into_data_stream()
            .try_collect()
            .await
            .unwrap();
        assert!(chunks.len() > 1);
        let rows: Vec<Value> = serde_json::from_slice(&chunks.concat()).unwrap();
        assert_eq!(rows.len(), 4);
        for row in rows {
            let alert = if grouped { &row["alerts"][0] } else { &row };
            assert_eq!(
                alert["annotations"]["summary"].as_str().unwrap().len(),
                40000
            );
            assert_eq!(alert["generatorURL"], "http://source.example/");
            assert!(alert.get("revision").is_none());
            assert!(alert.get("endsAtDefaulted").is_none());
        }
    }
}

#[tokio::test]
async fn alert_pages_filter_before_counting_and_keep_complete_route_details() {
    let (_, router) = setup(BASIC);
    let input = json!([
        {"labels":{"alertname":"Disk","instance":"a","severity":"critical"}},
        {"labels":{"alertname":"Disk","instance":"b"}},
        {"labels":{"alertname":"Canary","synthetic":"true"}},
        {"labels":{"alertname":"Other","instance":"c"}}
    ]);
    empty_ok(post(&router, input.to_string()).await).await;
    let alerts = get(&router, ALERTS, &[("synthetic", "false")], StatusCode::OK).await;
    let page = get(
        &router,
        ALERTS,
        &[("synthetic", "false"), ("offset", "1"), ("limit", "1")],
        StatusCode::OK,
    )
    .await;
    assert_eq!(page["total"], 3);
    assert_eq!(page["items"], json!([alerts[1]]));
    assert_eq!(page["nextOffset"], 2);
    let summary = get(
        &router,
        GROUPS,
        &[
            ("limit", "1"),
            ("synthetic", "false"),
            ("overview", "true"),
            ("sort", "count"),
        ],
        StatusCode::OK,
    )
    .await;
    assert_eq!(summary["total"], 2);
    assert_eq!(summary["nextOffset"], 1);
    assert_eq!(summary["items"][0]["alertCount"], 2);
    assert_eq!(summary["items"][0]["alerts"], json!([]));
    assert_eq!(summary["stats"]["firing"], 3);
    assert_eq!(summary["stats"]["teams"]["shared"]["critical"], 1);
    assert_eq!(summary["stats"]["teams"]["shared"]["nodes"]["fallback"], 3);
    let key = summary["items"][0]["groupKey"].as_str().unwrap();
    let details = get(
        &router,
        GROUPS,
        &[
            ("groupKey", key),
            ("memberLimit", "1"),
            ("limit", "1"),
            ("memberOffset", "1"),
        ],
        StatusCode::OK,
    )
    .await;
    let full = get(&router, GROUPS, &[("groupKey", key)], StatusCode::OK).await;
    assert_eq!(full.as_array().unwrap().len(), 1);
    assert_eq!(details["items"][0]["alerts"], json!([full[0]["alerts"][1]]));
    let individual = get(
        &router,
        GROUPS,
        &[
            ("individual", "true"),
            ("search", "INSTANCE=A"),
            ("limit", "1"),
        ],
        StatusCode::OK,
    )
    .await;
    assert_eq!(individual["total"], 1);
    assert_eq!(
        individual["items"][0]["routes"][0]["alert"]["labels"]["instance"],
        "a"
    );
    for params in [
        vec![("limit", "0")],
        vec![("offset", "5")],
        vec![("limit", "1001")],
        vec![("limit", "5"), ("limit", "1")],
        vec![("limit", "1"), ("memberLimit", "101")],
    ] {
        get(&router, GROUPS, &params, StatusCode::BAD_REQUEST).await;
    }
}

#[tokio::test]
async fn snapshot_stream_preserves_complete_rows_and_counts() {
    let (_, router) = setup(BASIC);
    empty_ok(
        post(
            &router,
            r#"[{"labels":{"alertname":"A","id":"1"}},{"labels":{"alertname":"A","id":"2"}}]"#,
        )
        .await,
    )
    .await;
    for (url, total) in [
        ("/api/v2/alerts?format=ndjson", 2),
        ("/api/v2/alerts/groups?format=ndjson&memberLimit=1", 1),
    ] {
        let response = request(&router, Method::GET, url, None, Body::empty()).await;
        use alertmanager::api::model::snapshot::{
            AlertRow, GENERATION_HEADER, GroupRow, IndexFields,
        };
        let generation = response.headers()[GENERATION_HEADER]
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(response.headers()["x-total-count"], total.to_string());
        let bytes = axum::body::to_bytes(response.into_body(), 10000)
            .await
            .unwrap();
        for line in std::str::from_utf8(&bytes).unwrap().lines() {
            if total == 1 {
                assert!(
                    serde_json::from_str::<GroupRow>(line)
                        .unwrap()
                        .valid(Some(generation))
                );
            } else {
                let row = serde_json::from_str::<AlertRow<IndexFields>>(line).unwrap();
                assert!(row.snapshot_revision.is_some());
            }
        }
        let mut rows = std::str::from_utf8(&bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), total);
        if total == 1 {
            assert_eq!(rows[0]["alertCount"], 2);
            assert_eq!(rows[0]["alerts"].as_array().unwrap().len(), 1);
        } else {
            for alert in &mut rows {
                alert.as_object_mut().unwrap().remove("snapshotRevision");
            }
            assert_eq!(json!(rows), get(&router, ALERTS, &[], StatusCode::OK).await);
        }
    }
}

#[tokio::test]
async fn group_summary_preserves_absent_dimensions_for_silence_drafts() {
    let (_, router) = setup(&BASIC.replace("[alertname]", "[alertname, cluster]"));
    empty_ok(
        post(
            &router,
            r#"[{"labels":{"alertname":"Down"}},{"labels":{"alertname":"Down","cluster":"prod"}}]"#,
        )
        .await,
    )
    .await;
    let page = get(&router, GROUPS, &[("limit", "10")], StatusCode::OK).await;
    let absent = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["labels"]["cluster"].is_null())
        .unwrap();
    assert_eq!(absent["groupBy"], json!(["alertname", "cluster"]));
    for filter in [
        r#"labels.alertname == "Down" && labels.cluster == """#,
        r#"labels.alertname == "Down" && labels.size() == 1"#,
    ] {
        let preview = get(&router, ALERTS, &[("filter", filter)], StatusCode::OK).await;
        assert_eq!(preview.as_array().unwrap().len(), 1);
        assert_eq!(preview[0]["labels"], absent["labels"]);
    }
}

#[tokio::test]
async fn focused_pages_include_the_target_and_honor_explicit_continuations() {
    let (_, router) = setup(BASIC);
    empty_ok(post(&router, r#"[{"labels":{"alertname":"A"}},{"labels":{"alertname":"B"}},{"labels":{"alertname":"C"}}]"#).await).await;
    let all = get(
        &router,
        GROUPS,
        &[("individual", "true"), ("limit", "3")],
        StatusCode::OK,
    )
    .await;
    for i in 0..3 {
        let focus = all["items"][i]["key"].as_str().unwrap();
        let mut params = vec![("individual", "true"), ("limit", "1"), ("focus", focus)];
        let page = get(&router, GROUPS, &params, StatusCode::OK).await;
        assert_eq!(page["items"][0]["key"], focus);
        if i < 2 {
            let offset = page["nextOffset"].to_string();
            params.push(("offset", &offset));
            let next = get(&router, GROUPS, &params, StatusCode::OK).await;
            assert_eq!(next["items"][0], all["items"][i + 1]);
        } else {
            assert!(page["nextOffset"].is_null());
        }
    }
    let missing = get(
        &router,
        GROUPS,
        &[("individual", "true"), ("limit", "1"), ("focus", "unknown")],
        StatusCode::OK,
    )
    .await;
    assert_eq!(missing["items"], json!([]));
}

#[tokio::test]
async fn group_age_preserves_milliseconds_on_leap_seconds() {
    let (_, router) = setup(BASIC);
    for fraction in ["000", "123"] {
        let start = format!("2016-12-31T23:59:60.{fraction}Z");
        let body = json!([{"labels":{"alertname":fraction},"startsAt":start}]);
        empty_ok(post(&router, body.to_string()).await).await;
        let page = get(
            &router,
            GROUPS,
            &[("limit", "1"), ("search", fraction)],
            StatusCode::OK,
        )
        .await;
        assert_eq!(page["items"][0]["oldest"], start);
    }
}
