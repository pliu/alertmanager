use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use alertmanager::alerts::{Alert, LabelSet};
use alertmanager::config;
use alertmanager::store::{
    NotificationEntry, NotificationKey, NotificationLog, Record, StateStore, Store,
};
use alertmanager::time::{SystemClock, TokioClock};
use alertmanager::{pipeline::App, server};
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use chrono::{DateTime, TimeDelta, Utc};
use reqwest::Client;
use serde_json::Value;
use tempfile::TempDir;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use url::Url;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);
const EXTERNAL_URL: &str = "http://alertmanager.example:9093";

struct HttpServer {
    url: String,
    task: JoinHandle<()>,
}

impl HttpServer {
    async fn start(router: Router) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self { url, task }
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct TestApp {
    app: Arc<App>,
    config_file: PathBuf,
    _dir: TempDir,
    webhook: HttpServer,
    deliveries: mpsc::UnboundedReceiver<Value>,
}

impl TestApp {
    async fn start() -> Self {
        Self::start_with_delivery_gate(None).await
    }

    async fn start_with_delivery_gate(gate: Option<Arc<Notify>>) -> Self {
        Self::configured(gate, |file, url| {
            write_team(file, DATA);
            std::fs::write(file, yaml(url)).unwrap();
            config::load(file).unwrap()
        })
        .await
    }

    async fn configured(
        gate: Option<Arc<Notify>>,
        configure: impl FnOnce(&std::path::Path, &str) -> config::Config,
    ) -> Self {
        let (sender, deliveries) = mpsc::unbounded_channel();
        let webhook = HttpServer::start(Router::new().route(
            "/",
            post(move |Json(body): Json<Value>| {
                let sender = sender.clone();
                let gate = gate.clone();
                async move {
                    sender.send(body).unwrap();
                    if let Some(gate) = gate {
                        gate.notified().await;
                    }
                    StatusCode::NO_CONTENT
                }
            }),
        ))
        .await;

        let dir = tempfile::tempdir().unwrap();
        let config_file = dir.path().join("alertmanager.yml");
        let config = configure(&config_file, &webhook.url);
        let app = Arc::new(
            App::new(
                config_file.clone(),
                config,
                Arc::new(Store::in_memory()),
                Arc::new(SystemClock),
                Url::parse(EXTERNAL_URL).unwrap(),
                Duration::from_secs(3600),
            )
            .unwrap(),
        );
        Self {
            app,
            config_file,
            _dir: dir,
            webhook,
            deliveries,
        }
    }

    async fn deliver(&mut self) -> Value {
        timeout(TEST_TIMEOUT, self.deliveries.recv())
            .await
            .expect("webhook delivery timed out")
            .unwrap()
    }
}

fn write_team(file: &std::path::Path, team: &str) {
    let dir = file.parent().unwrap().join("teams/data");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("alertmanager.yml"), team).unwrap();
}

const DATA: &str =
    "route: {name: root, routes: [{name: main, selector: 'true', receiver: shared/db}]}";

fn yaml(webhook: &str) -> String {
    format!(
        "teams_dir: teams\nroute:\n  name: fallback\n  receiver: db\n  group_by: [alertname]\n  group_wait: 10ms\n  group_interval: 1h\n\
         receivers:\n- name: db\n  webhook_configs:\n  - url: {webhook}\n"
    )
}

fn firing_alert(name: &str) -> Alert {
    let now = Utc::now();
    Alert {
        labels: Arc::new(LabelSet::new([("alertname".into(), name.into())].into()).unwrap()),
        annotations: Default::default(),
        generator_url: String::new(),
        starts_at: now - TimeDelta::minutes(1),
        ends_at: now + TimeDelta::hours(1),
        ends_at_defaulted: false,
        updated_at: now,
        revision: 0,
    }
}

async fn wait_for_notification_record(store: &dyn StateStore) {
    timeout(TEST_TIMEOUT, async {
        while store.snapshot().is_empty() {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("delivery was not recorded");
}

#[tokio::test]
async fn reload_keeps_pending_resolved_notification() {
    let mut server = TestApp::start().await;
    std::fs::write(
        &server.config_file,
        yaml(&server.webhook.url).replace("1h", "300ms"),
    )
    .unwrap();
    server.app.reload().await.unwrap();
    let mut alert = firing_alert("DatabaseDown");
    server.app.ingest(vec![alert.clone()]).await.unwrap();
    let body = server.deliver().await;
    assert_eq!(body["status"], "firing");
    assert_eq!(body["receiver"], "shared/db");
    assert_eq!(body["externalURL"], EXTERNAL_URL);
    assert_eq!(body["alerts"][0]["labels"]["alertname"], "DatabaseDown");
    wait_for_notification_record(server.app.store()).await;

    alert.ends_at = Utc::now() - TimeDelta::seconds(1);
    server.app.ingest(vec![alert]).await.unwrap();
    assert!(server.app.alerts().firing(Utc::now()).is_empty());
    server.app.reload().await.unwrap();

    let body = server.deliver().await;
    assert_eq!(body["status"], "resolved");
    assert_eq!(body["alerts"][0]["labels"]["alertname"], "DatabaseDown");
    server.app.shutdown().await;
    assert!(
        server
            .app
            .ingest(vec![firing_alert("AfterShutdown")])
            .await
            .is_err()
    );
}

#[tokio::test]
async fn unchanged_reload_deduplicates_and_invalid_reload_leaves_pipeline_working() {
    let mut server = TestApp::start().await;
    let http = HttpServer::start(server::routes(server.app.clone())).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let reload = format!("{}/-/reload", http.url);
    server
        .app
        .ingest(vec![firing_alert("DatabaseDown")])
        .await
        .unwrap();
    assert_eq!(server.deliver().await["status"], "firing");
    wait_for_notification_record(server.app.store()).await;

    let original = server.app.pipeline().await;
    for header in [
        ("sec-fetch-site", "cross-site"),
        ("origin", "https://elsewhere.example"),
    ] {
        assert_eq!(
            client
                .post(&reload)
                .header(header.0, header.1)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    assert!(Arc::ptr_eq(&original, &server.app.pipeline().await));
    assert_eq!(
        client.post(&reload).send().await.unwrap().status(),
        StatusCode::OK
    );
    let reloaded = server.app.pipeline().await;
    assert!(!Arc::ptr_eq(&original, &reloaded));
    assert_eq!(reloaded.groups().len(), 1);
    assert!(
        timeout(Duration::from_millis(150), server.deliveries.recv())
            .await
            .is_err()
    );

    std::fs::write(
        &server.config_file,
        r#"route:
  name: fallback
  receiver: missing
  group_interval: 0s
  routes:
  - name: invalid
    selector: 'labels.alertname.matches("[")'
receivers: []
"#,
    )
    .unwrap();
    let error = config::load(&server.config_file).unwrap_err();
    let response = client.post(&reload).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = response.text().await.unwrap();
    assert_eq!(body.lines().count(), error.problems.len());
    assert!(body.contains("route.receiver: undefined receiver"));
    assert!(body.contains("route.group_interval"));
    assert!(body.contains("invalid regular expression"));
    assert!(Arc::ptr_eq(&reloaded, &server.app.pipeline().await));

    server
        .app
        .ingest(vec![firing_alert("SecondDatabaseDown")])
        .await
        .unwrap();
    assert_eq!(
        server.deliver().await["alerts"][0]["labels"]["alertname"],
        "SecondDatabaseDown"
    );
    server.app.shutdown().await;
    let response = client
        .get(format!("{}/-/ready", http.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        client.post(&reload).send().await.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn reload_reports_client_creation_failure_at_named_webhook() {
    let server = TestApp::start().await;
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let key = rcgen::KeyPair::generate().unwrap();
    let dir = server.config_file.parent().unwrap();
    std::fs::write(dir.join("client.crt"), cert.cert.pem()).unwrap();
    std::fs::write(dir.join("client.key"), key.serialize_pem()).unwrap();

    let url = &server.webhook.url;
    let mut config = yaml(url);
    config.push_str(&format!(
        "  - url: {url}\n    http_config:\n      tls_config:\n        cert_file: client.crt\n        key_file: client.key\n"
    ));
    std::fs::write(&server.config_file, config).unwrap();
    assert!(config::load(&server.config_file).is_err());
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_amtool"))
        .arg("check-config")
        .arg(&server.config_file)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("webhook_configs[1]"));
    let original = server.app.pipeline().await;

    let http = HttpServer::start(server::routes(server.app.clone())).await;
    let response = Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(format!("{}/-/reload", http.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = response.text().await.unwrap();
    assert_eq!(body.lines().count(), 1);
    assert!(
        body.contains(
            "alertmanager.yml:receivers[0].webhook_configs[1].http_config.tls_config.key_file: "
        ),
        "{body}"
    );
    assert!(Arc::ptr_eq(&original, &server.app.pipeline().await));
    server.app.shutdown().await;
}

#[tokio::test]
async fn ingestion_during_drain_buffers_latest_revision_and_enforces_new_limits() {
    let gate = Arc::new(Notify::new());
    let mut server = TestApp::start_with_delivery_gate(Some(gate.clone())).await;
    let http = HttpServer::start(server::routes(server.app.clone())).await;
    let original = server.app.pipeline().await;
    server.app.ingest(vec![firing_alert("A")]).await.unwrap();
    assert_eq!(
        server.deliver().await["alerts"][0]["labels"]["alertname"],
        "A"
    );

    std::fs::write(
        &server.config_file,
        format!(
            "global:\n  max_groups: 2\n  max_reload_buffer_alerts: 1\n  resolve_timeout: 2m\n{}",
            yaml(&server.webhook.url)
        ),
    )
    .unwrap();
    write_team(
        &server.config_file,
        &DATA.replace("name: main", "name: replacement"),
    );
    let app = server.app.clone();
    let reload = tokio::spawn(async move { app.reload().await });
    timeout(TEST_TIMEOUT, async {
        while !original.is_draining() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // A response must arrive while A still owns the delivery gate.
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    let url = format!("{}/api/v2/alerts", http.url);
    let input = |name: &str, value: &str| {
        serde_json::json!({
            "labels": {"alertname": name}, "annotations": {"value": value}
        })
    };
    let submit = |items: &[Value]| client.post(&url).json(items).send();
    let preview = client
        .post(format!("{url}/dry-run"))
        .json(&[input("preview", "only")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(preview[0]["groups"][0]["node"], "replacement");
    let mut extra = input("B", "extra");
    extra["labels"]["instance"] = "another".into();
    // These two fingerprints fit in one group. Reject both without consuming a slot.
    let rejected = submit(&[extra.clone(), input("B", "other")]).await.unwrap();
    assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        rejected.json::<String>().await.unwrap(),
        "global.max_reload_buffer_alerts exceeded"
    );
    assert_eq!(server.app.alerts().fingerprints().len(), 1);

    for items in [
        vec![input("B", "first"), input("B", "initial")],
        vec![input("B", "latest")],
    ] {
        assert_eq!(submit(&items).await.unwrap().status(), StatusCode::OK);
    }
    // Check both independent limits and atomic rejection of a mixed batch.
    for (other, key) in [
        (extra.clone(), "max_reload_buffer_alerts"),
        (input("C", "extra"), "max_groups"),
    ] {
        let rejected = submit(&[input("B", "rejected"), other]).await.unwrap();
        assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            rejected.json::<String>().await.unwrap(),
            format!("global.{key} exceeded")
        );
    }
    let alerts = client
        .get(&url)
        .send()
        .await
        .unwrap()
        .json::<Vec<Value>>()
        .await
        .unwrap();
    assert_eq!(alerts.len(), 2);
    let b = alerts
        .iter()
        .find(|a| a["labels"]["alertname"] == "B")
        .unwrap();
    assert_eq!(b["annotations"]["value"], "latest");
    let timestamp = |name: &str| DateTime::parse_from_rfc3339(b[name].as_str().unwrap()).unwrap();
    assert_eq!(
        timestamp("endsAt") - timestamp("updatedAt"),
        TimeDelta::minutes(2)
    );
    let groups = client
        .get(format!("{url}/groups"))
        .send()
        .await
        .unwrap()
        .json::<Vec<Value>>()
        .await
        .unwrap();
    assert_eq!(groups.len(), 2);
    assert_eq!(original.group_count(), 1);
    assert!(
        timeout(Duration::from_millis(50), server.deliveries.recv())
            .await
            .is_err()
    );
    assert!(!reload.is_finished());

    gate.notify_one();
    reload.await.unwrap().unwrap();
    let body = server.deliver().await;
    assert_eq!(body["alerts"][0]["labels"]["alertname"], "B");
    assert_eq!(body["alerts"][0]["annotations"]["value"], "latest");
    gate.notify_one();
    // The buffer limit applies only during drain.
    assert_eq!(submit(&[extra]).await.unwrap().status(), StatusCode::OK);
    server.app.shutdown().await;
    assert!(server.deliveries.try_recv().is_err());
    assert_eq!(server.app.store().snapshot().len(), 2);
}

#[tokio::test]
async fn disconnected_reload_finishes_after_old_flush() {
    let gate = Arc::new(Notify::new());
    let mut server = TestApp::start_with_delivery_gate(Some(gate.clone())).await;
    let http = HttpServer::start(server::routes(server.app.clone())).await;
    let original = server.app.pipeline().await;
    server
        .app
        .ingest(vec![firing_alert("DatabaseDown")])
        .await
        .unwrap();
    assert_eq!(server.deliver().await["status"], "firing");

    let mut connection = TcpStream::connect(http.url.strip_prefix("http://").unwrap())
        .await
        .unwrap();
    connection
        .write_all(b"POST /-/reload HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n")
        .await
        .unwrap();
    timeout(TEST_TIMEOUT, async {
        while !original.is_draining() {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("reload did not start");

    drop(connection);
    let client = Client::builder().no_proxy().build().unwrap();
    for path in ["/api/v2/status", "/api/v2/alerts/groups", "/metrics"] {
        let response = timeout(
            Duration::from_secs(1),
            client.get(format!("{}{path}", http.url)).send(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        if path.ends_with("groups") {
            assert_eq!(
                response
                    .json::<Value>()
                    .await
                    .unwrap()
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
        }
    }
    gate.notify_one();
    let replacement = timeout(TEST_TIMEOUT, async {
        loop {
            let pipeline = server.app.pipeline().await;
            if !Arc::ptr_eq(&pipeline, &original) {
                break pipeline;
            }
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert!(!Arc::ptr_eq(&original, &replacement));
    assert_eq!(replacement.groups().len(), 1);
    server.app.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn maintenance_removes_resolved_alerts_and_purges_expired_records() {
    let now = DateTime::UNIX_EPOCH;
    let store = Arc::new(Store::in_memory());
    let record = NotificationEntry {
        unseen_until_ms: Default::default(),
        destination: None,
        key: NotificationKey {
            group_key: "group".into(),
            receiver: "db".into(),
            integration: "webhook[0]".into(),
        },
        firing: Default::default(),
        notified_at: now,
        updated_at: now,
        expires_at: now + TimeDelta::minutes(2),
    };
    assert!(
        store
            .merge(Record::Notification(record.clone()), now)
            .await
            .unwrap()
    );
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("alertmanager.yml");
    write_team(&file, DATA);
    std::fs::write(
        &file,
        "teams_dir: teams\nroute: {name: fallback, receiver: db}\nreceivers: [{name: db}]",
    )
    .unwrap();
    let app = App::new(
        file.clone(),
        config::load(&file).unwrap(),
        store.clone(),
        Arc::new(TokioClock::new(now)),
        Url::parse(EXTERNAL_URL).unwrap(),
        Duration::from_secs(3600),
    )
    .unwrap();
    let mut resolved = firing_alert("DatabaseDown");
    resolved.starts_at = now - TimeDelta::seconds(10);
    resolved.ends_at = now;
    let fingerprint = resolved.labels.fingerprint();
    app.ingest(vec![resolved]).await.unwrap();
    assert!(app.alerts().get(fingerprint).is_some());

    sleep(Duration::from_secs(61)).await;
    assert!(app.alerts().get(fingerprint).is_none());
    assert!(store.notification(&record.key).is_some());

    sleep(Duration::from_secs(14 * 60)).await;
    assert!(store.notification(&record.key).is_none());
    app.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_ingestion_publishes_the_last_store_revision() {
    let server = TestApp::start().await;
    let mut writers = tokio::task::JoinSet::new();
    for n in 0..32 {
        let app = server.app.clone();
        writers.spawn(async move {
            let mut alert = firing_alert("Race");
            if n % 2 == 0 {
                alert.ends_at = Utc::now();
            }
            app.ingest(vec![alert]).await.unwrap();
        });
    }
    while let Some(result) = writers.join_next().await {
        result.unwrap();
    }
    let current = server
        .app
        .alerts()
        .get(firing_alert("Race").labels.fingerprint())
        .unwrap();
    let groups = server.app.pipeline().await.groups();
    if let Some(group) = groups.first() {
        assert_eq!(group.alerts[0].revision, current.revision);
    } else {
        assert!(!current.is_firing(Utc::now()));
    }
    server.app.shutdown().await;
}

#[tokio::test]
async fn lowering_group_capacity_preserves_the_live_pipeline_on_rejection() {
    let mut server = TestApp::start().await;
    let live = server.app.pipeline().await;
    server
        .app
        .ingest(vec![firing_alert("A"), firing_alert("B")])
        .await
        .unwrap();
    std::fs::write(
        &server.config_file,
        format!("global: {{max_groups: 1}}\n{}", yaml(&server.webhook.url)),
    )
    .unwrap();
    let alertmanager::pipeline::ReloadError::Invalid(error) =
        server.app.reload().await.unwrap_err()
    else {
        panic!("unexpected shutdown")
    };
    assert_eq!(error.problems[0].path, "global.max_groups");
    assert!(Arc::ptr_eq(&live, &server.app.pipeline().await));
    assert_eq!(live.groups().len(), 2);
    let mut delivered = [server.deliver().await, server.deliver().await];
    delivered.sort_by_key(|message| message["groupKey"].as_str().unwrap().to_string());
    assert_eq!(delivered[0]["groupLabels"]["alertname"], "A");
    assert_eq!(delivered[1]["groupLabels"]["alertname"], "B");
    server.app.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn no_dead_source_after_reload() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("am.yml");
    write_team(&file, DATA);
    std::fs::write(&file,"teams_dir: teams\nroute: {name: fallback, receiver: db, group_wait: 3m}\nreceivers: [{name: db}]\ninhibit_rules:\n  - selector: 'source.labels.alertname == \"Source\" && target.labels.alertname == \"Target\"'\n").unwrap();
    let now = DateTime::UNIX_EPOCH;
    let app = App::new(
        file.clone(),
        config::load(&file).unwrap(),
        Arc::new(Store::in_memory()),
        Arc::new(TokioClock::new(now)),
        Url::parse(EXTERNAL_URL).unwrap(),
        Duration::from_secs(3600),
    )
    .unwrap();
    let mut alert = firing_alert("Source");
    alert.starts_at = now - TimeDelta::seconds(1);
    alert.ends_at = now;
    let fp = alert.labels.fingerprint();
    app.ingest(vec![alert]).await.unwrap();
    let weak = Arc::downgrade(&app.alerts().get(fp).unwrap());
    sleep(Duration::from_secs(61)).await;
    assert!(app.alerts().get(fp).is_none());
    assert_eq!(app.pipeline().await.group_count(), 1);
    app.reload().await.unwrap();
    sleep(Duration::from_secs(300)).await;
    assert_eq!(app.pipeline().await.group_count(), 0);
    assert!(
        weak.upgrade().is_none(),
        "resolved source retained after dispatcher and store released it"
    );
}

#[tokio::test]
async fn shutdown_during_drain_never_installs_replacement() {
    let gate = Arc::new(Notify::new());
    let mut server = TestApp::start_with_delivery_gate(Some(gate.clone())).await;
    let original = server.app.pipeline().await;
    server.app.ingest(vec![firing_alert("A")]).await.unwrap();
    server.deliver().await;
    let app = server.app.clone();
    let reload = tokio::spawn(async move { app.reload().await });
    timeout(TEST_TIMEOUT, async {
        while !original.is_draining() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    server.app.begin_shutdown();
    gate.notify_one();
    assert!(matches!(
        reload.await.unwrap(),
        Err(alertmanager::pipeline::ReloadError::ShuttingDown)
    ));
    assert!(Arc::ptr_eq(&original, &server.app.pipeline().await));
    server.app.shutdown().await;
}

#[tokio::test]
async fn additional_integration_is_due_before_next_group_interval() {
    let mut server = TestApp::start().await;
    server.app.ingest(vec![firing_alert("A")]).await.unwrap();
    server.deliver().await;
    wait_for_notification_record(server.app.store()).await;
    // Even two identical URLs are independent integrations.
    let url = &server.webhook.url;
    std::fs::write(
        &server.config_file,
        format!("{}  - url: {url}\n", yaml(url)),
    )
    .unwrap();
    server.app.reload().await.unwrap();
    assert_eq!(server.deliver().await["status"], "firing");
    server.app.shutdown().await;
    assert_eq!(server.app.store().snapshot().len(), 2);
    assert!(server.deliveries.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn reload_preserves_only_the_pending_branch_at_capacity() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("am.yml");
    std::fs::write(
        &file,
        r#"
teams_dir: teams
global: {max_groups: 2}
route:
  name: fallback
  receiver: main
  group_by: [alertname]
  group_wait: 0s
  group_interval: 1s
receivers: [{name: main}, {name: fast}, {name: slow}]
"#,
    )
    .unwrap();
    write_team(
        &file,
        r#"route:
  name: root
  routes:
    - {name: fast, receiver: shared/fast, selector: 'true', continue: true}
    - {name: slow, receiver: shared/slow, selector: 'labels.alertname == "A"', group_interval: 1h}
"#,
    );
    let now = Utc::now();
    let app = App::new(
        file.clone(),
        config::load(&file).unwrap(),
        Arc::new(Store::in_memory()),
        Arc::new(TokioClock::new(now)),
        Url::parse(EXTERNAL_URL).unwrap(),
        Duration::from_secs(3600),
    )
    .unwrap();
    let mut a = firing_alert("A");
    app.ingest(vec![a.clone()]).await.unwrap();
    sleep(Duration::from_secs(2)).await;
    a.ends_at = now;
    app.ingest(vec![a.clone()]).await.unwrap();
    sleep(Duration::from_secs(2)).await;
    assert_eq!(app.pipeline().await.group_count(), 1);
    app.ingest(vec![firing_alert("B")]).await.unwrap();
    app.ingest(vec![a, firing_alert("B")]).await.unwrap();
    app.reload().await.unwrap();
    let groups = app.pipeline().await.groups();
    assert_eq!(groups.len(), 2);
    assert!(
        groups
            .iter()
            .all(|g| g.labels["alertname"] != "A" || g.route.receiver == "shared/slow")
    );
    app.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn replayed_resolution_does_not_displace_a_live_refresh() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("am.yml");
    write_team(
        &file,
        "route: {name: root, routes: [{name: main, selector: 'true', receiver: shared/main}]}",
    );
    std::fs::write(&file,"teams_dir: teams\nglobal: {max_groups: 1}\nroute: {name: fallback, receiver: main, group_by: [alertname], group_wait: 0s, group_interval: 1s}\nreceivers: [{name: main}]").unwrap();
    let now = Utc::now();
    let app = App::new(
        file.clone(),
        config::load(&file).unwrap(),
        Arc::new(Store::in_memory()),
        Arc::new(TokioClock::new(now)),
        Url::parse(EXTERNAL_URL).unwrap(),
        Duration::from_secs(3600),
    )
    .unwrap();
    let mut old = firing_alert("old");
    old.ends_at = now;
    app.ingest(vec![old.clone()]).await.unwrap();
    sleep(Duration::from_secs(2)).await;
    assert_eq!(app.pipeline().await.group_count(), 0);
    let live = firing_alert("live");
    app.ingest(vec![live.clone()]).await.unwrap();
    app.ingest(vec![live.clone(), old.clone()]).await.unwrap();
    sleep(Duration::from_secs(62)).await;
    assert!(app.alerts().get(old.labels.fingerprint()).is_none());
    app.ingest(vec![live.clone(), old]).await.unwrap();
    let mut unknown = firing_alert("unknown");
    unknown.ends_at = now;
    assert!(app.ingest(vec![live, unknown]).await.is_err());
    app.shutdown().await;
}

// A single stored revision fans out to two groups even when they share a client.
#[tokio::test]
async fn two_teams_share_one_receiver_but_keep_independent_delivery_history() {
    use alertmanager::store::Record;
    let mut recorder = TestApp::configured(None, |main, url| {
        std::fs::write(
            main,
            format!(
                r#"teams_dir: teams
global: {{max_groups: 2}}
route: {{name: fallback, receiver: fallback, group_by: [alertname], group_wait: 0s, group_interval: 200ms}}
receivers:
  - name: fallback
  - name: log
    webhook_configs: [{{url: {}, send_resolved: true}}]
"#,
                url
            ),
        )
        .unwrap();
        for (team, interval) in [("db", "150ms"), ("ops", "1s")] {
            let dir = main.parent().unwrap().join("teams").join(team);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(
                dir.join("alertmanager.yml"),
                format!(
                    r#"
route:
  name: root
  group_interval: {interval}
  routes: [{{name: main, selector: 'true', receiver: shared/log}}]
"#
                ),
            )
            .unwrap();
        }
        config::load(main).unwrap()
    })
    .await;
    let app = recorder.app.clone();
    let http = HttpServer::start(server::routes(app.clone())).await;
    let preview = Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(format!("{}/api/v2/alerts/dry-run", http.url))
        .json(&serde_json::json!([{"labels":{"alertname":"A"}}]))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let predicted = preview[0]["groups"].as_array().unwrap();
    assert_eq!(predicted.len(), 2);
    assert_eq!(predicted[0]["team"], "db");
    assert_eq!(predicted[1]["team"], "ops");
    assert_ne!(predicted[0]["groupKey"], predicted[1]["groupKey"]);
    assert!(
        predicted
            .iter()
            .all(|g| g["receiver"]["name"] == "shared/log")
    );
    assert!(recorder.deliveries.try_recv().is_err());
    assert!(app.store().snapshot().is_empty());
    let mut a = firing_alert("A");
    assert!(
        app.ingest(vec![a.clone(), firing_alert("B")])
            .await
            .is_err()
    );
    assert!(app.alerts().fingerprints().is_empty());
    assert_eq!(app.pipeline().await.group_count(), 0);
    app.ingest(vec![a.clone()]).await.unwrap();
    assert_eq!(app.alerts().fingerprints().len(), 1);
    let groups = app.pipeline().await.groups();
    assert_eq!(groups.len(), 2);
    for group in &groups {
        assert!(predicted.iter().any(|g| g["groupKey"] == group.key));
    }
    assert!(Arc::ptr_eq(&groups[0].alerts[0], &groups[1].alerts[0]));
    assert_ne!(
        groups[0].route.group_interval,
        groups[1].route.group_interval
    );
    for status in ["firing", "resolved"] {
        if status == "resolved" {
            a.ends_at = Utc::now();
            app.ingest(vec![a.clone()]).await.unwrap();
        }
        let mut keys = groups
            .iter()
            .map(|g| g.key.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        for _ in 0..2 {
            let body = recorder.deliver().await;
            assert_eq!(body["status"], status);
            assert_eq!(body["receiver"], "shared/log");
            if status == "resolved" && keys.len() == 2 {
                assert!(body["groupKey"].as_str().unwrap().starts_with("team/db/"));
            }
            assert!(keys.remove(body["groupKey"].as_str().unwrap()));
        }
    }
    app.shutdown().await;
    let records = app.store().snapshot();
    assert_eq!(records.len(), 2);
    assert!(
        records
            .iter()
            .all(|r| matches!(r,Record::Notification(n) if n.firing.is_empty()))
    );
    assert!(recorder.deliveries.try_recv().is_err());
}
