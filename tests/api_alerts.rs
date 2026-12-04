use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use alertmanager::alerts::LabelSet;
use alertmanager::server::{self, App};
use alertmanager::silences::SilenceInput;
use alertmanager::store::MemoryStore;
use alertmanager::time::TokioClock;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header::CONTENT_TYPE};
use axum::response::Response;
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};
use tower::ServiceExt;

const ALERTS: &str = "/api/v2/alerts";
const GROUPS: &str = "/api/v2/alerts/groups";
const NOW: &str = "2026-01-01T10:00:00.000Z";
const DEFAULT_END: &str = "2026-01-01T10:07:00.000Z";
const BASIC: &str = r#"
global: {resolve_timeout: 7m}
route: {receiver: db, group_by: [alertname], group_wait: 1h}
receivers: [{name: db}]
"#;

fn now() -> DateTime<Utc> {
    NOW.parse().unwrap()
}

fn setup(yaml: &str) -> (Arc<App>, Router) {
    let app = Arc::new(
        App::new(
            "alertmanager.yml".into(),
            alertmanager::config::parse(yaml, Path::new(".")).unwrap(),
            Arc::new(MemoryStore::new()),
            Arc::new(TokioClock::new(now())),
            "http://localhost:9093".parse().unwrap(),
            Duration::from_secs(3600),
        )
        .unwrap(),
    );
    let router = server::routes(app.clone());
    (app, router)
}

async fn request(
    router: &Router,
    method: Method,
    path: &str,
    content_type: Option<&str>,
    body: impl Into<Body>,
) -> Response {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(content_type) = content_type {
        request = request.header(CONTENT_TYPE, content_type);
    }
    router
        .clone()
        .oneshot(request.body(body.into()).unwrap())
        .await
        .unwrap()
}

async fn post(router: &Router, body: impl Into<Body>) -> Response {
    request(router, Method::POST, ALERTS, Some("application/json"), body).await
}

async fn decode(response: Response, status: StatusCode) -> Value {
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    serde_json::from_slice(&body).unwrap()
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

async fn success(response: Response) {
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );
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

fn group(labels: Value, receiver: &str, alerts: Vec<Value>) -> Value {
    json!({
        "labels": labels,
        "receiver": {"name": receiver},
        "routeLabels": {},
        "alerts": sorted(alerts),
    })
}

fn sorted(mut alerts: Vec<Value>) -> Vec<Value> {
    alerts.sort_by(|a, b| a["fingerprint"].as_str().cmp(&b["fingerprint"].as_str()));
    alerts
}

#[tokio::test(start_paused = true)]
async fn accepts_prometheus_batch_and_returns_complete_alerts_groups_and_receivers() {
    let (_, router) = setup(
        r#"
global: {resolve_timeout: 7m}
route:
  receiver: unused
  group_by: [alertname]
  group_wait: 1h
  routes:
  - {selector: 'true', receiver: web, continue: true}
  - {selector: 'true', receiver: db, continue: true}
  - {selector: 'true', receiver: web}
receivers: [{name: web}, {name: db}, {name: unused}]
"#,
    );
    success(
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
    let receivers = json!([{"name":"web"},{"name":"db"}]);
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
    for (pattern, matches) in [
        ("web|db", true),
        ("(?x) web # comment", true),
        ("d", false),
        ("we|b", false),
    ] {
        assert_eq!(
            get(&router, ALERTS, &[("receiver", pattern)], StatusCode::OK).await,
            if matches { expected.clone() } else { json!([]) },
        );
    }
    let expected_groups = |labels, alerts: Vec<Value>| {
        ["db", "web", "web"]
            .map(|receiver| group(json!({"alertname": labels}), receiver, alerts.clone()))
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
        ("receiver", "db"),
    ];
    assert_eq!(
        get(&router, ALERTS, &params, StatusCode::OK).await,
        json!([first])
    );
    assert_eq!(
        get(&router, GROUPS, &params, StatusCode::OK).await,
        json!([group(json!({"alertname":"Down"}), "db", vec![first])])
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
        json!([{"name":"db"},{"name":"unused"},{"name":"web"}])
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
            Some(json!((start).to_rfc3339())),
            Some(zero.clone()),
            start,
            default,
            true,
        ),
        (
            Some(json!((now() + TimeDelta::hours(1)).to_rfc3339())),
            None,
            now() + TimeDelta::hours(1),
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
    success(post(&router, json!(inputs).to_string()).await).await;
    for (index, (_, _, start, end, defaulted)) in cases.into_iter().enumerate() {
        let labels = LabelSet::new([("alertname".into(), index.to_string())].into()).unwrap();
        let stored = app.alerts.get(labels.fingerprint()).unwrap();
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
async fn truncates_received_times_before_validation_and_storage() {
    let (app, router) = setup(BASIC);
    success(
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
    let stored = app.alerts.get(labels.fingerprint()).unwrap();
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
        "before startsAt",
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
    assert_eq!(lines.len(), 8);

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
    success(post(&router, "[]").await).await;
    assert_eq!(app.alerts.fingerprints().len(), 2);
    assert_eq!(
        get(&router, ALERTS, &[], StatusCode::OK).await,
        json!(sorted(vec![
            alert(json!({"alertname":"One"}), json!([{"name":"db"}])),
            alert(json!({"alertname":"Two"}), json!([{"name":"db"}])),
        ]))
    );
}

#[tokio::test(start_paused = true)]
async fn reports_and_filters_silenced_inhibited_active_and_time_muted_alerts() {
    let (app, router) = setup(
        r#"
global: {resolve_timeout: 7m}
route:
  receiver: db
  group_by: [bucket]
  group_wait: 1h
  routes:
  - selector: 'labels.alertname == "Timed"'
    mute_time_intervals: [maintenance]
receivers: [{name: db}]
inhibit_rules:
- name: dependency
  selector: 'source.labels.alertname == "Source" && target.labels.alertname == "Inhibited"'
time_intervals:
- name: maintenance
  time_intervals: [{times: [{start_time: "09:00", end_time: "11:00"}]}]
"#,
    );
    let silence_id = app
        .silences
        .set(SilenceInput {
            id: None,
            selector: r#"labels.alertname == "Silenced""#.into(),
            starts_at: Some(now()),
            ends_at: now() + TimeDelta::hours(1),
            created_by: "operator".into(),
            comment: "Maintenance".into(),
        })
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
    success(post(&router, json!(input).to_string()).await).await;

    let [source, mut inhibited, mut silenced, timed, plain] =
        alerts.map(|(name, bucket)| alert(labels(name, bucket), json!([{"name":"db"}])));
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
    let isolated = group(json!({"bucket":"isolated"}), "db", vec![silenced.clone()]);
    let mixed = group(
        json!({"bucket":"mixed"}),
        "db",
        vec![source.clone(), inhibited.clone(), plain.clone()],
    );
    let timed_group = group(json!({"bucket":"timed"}), "db", vec![muted]);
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
                group(json!({"bucket":"mixed"}), "db", vec![inhibited.clone()]),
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
                group(json!({"bucket":"mixed"}), "db", vec![source, plain]),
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
async fn returns_complete_status_with_redacted_effective_configuration() {
    let (app, router) = setup(
        r#"
route: {receiver: db}
receivers:
- name: db
  webhook_configs:
  - url: https://secret-url.internal/a
    http_config: {authorization: {credentials: private-bearer-token}}
  - url: https://secret-url.internal/b
    http_config: {basic_auth: {username: user, password: private-basic-password}}
"#,
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    let status = get(&router, "/api/v2/status", &[], StatusCode::OK).await;
    assert_eq!(
        status,
        json!({
            "cluster": {"status":"disabled"},
            "versionInfo": {"version":env!("CARGO_PKG_VERSION"), "revision":env!("ALERTMANAGER_REVISION")},
            "config": {"original":app.pipeline().await.config.to_redacted_yaml()},
            "uptime": NOW,
        })
    );
    let body = status.to_string();
    for secret in [
        "secret-url.internal",
        "private-bearer-token",
        "private-basic-password",
    ] {
        assert!(!body.contains(secret));
    }
    let config = status["config"]["original"].as_str().unwrap();
    assert_eq!(config.matches("<secret>").count(), 4);
    assert!(config.contains("resolve_timeout: 5m"));
}

#[tokio::test(start_paused = true)]
async fn invalid_queries_and_http_errors_use_json_strings() {
    let (app, router) = setup(BASIC);
    for path in [ALERTS, GROUPS] {
        for (param, value) in [
            ("filter", "labels."),
            ("receiver", "["),
            ("receiver", "db)|(?:other"),
            ("active", "maybe"),
            ("silenced", ""),
            ("inhibited", "yes"),
        ] {
            let error = get(&router, path, &[(param, value)], StatusCode::BAD_REQUEST).await;
            assert!(error.as_str().unwrap().starts_with(param), "{error}");
        }
        let error = get(
            &router,
            path,
            &[("filter", r#"team="db""#)],
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(error.as_str().unwrap().contains(r#"labels.team == "db""#));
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
    success(post(&router, exact_limit.clone()).await).await;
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
    assert!(app.alerts.fingerprints().is_empty());
}
