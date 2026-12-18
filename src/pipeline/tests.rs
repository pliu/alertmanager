#[allow(dead_code)]
#[path = "../../tests/common/mod.rs"]
mod common;

use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::time::Duration;

use crate::config;
use crate::dispatch::{Flush, Flusher};
use crate::queue::{Notification, NotificationQueue, PublishError};
use crate::silences::SilenceInput;
use crate::store::Store;
use crate::time::Clock;
use crate::{pipeline::App, server};
use axum::Router;
use axum::body::to_bytes;
use axum::http::{Method, StatusCode, header::CONTENT_TYPE};
use chrono::{DateTime, TimeDelta, Utc};
use tokio::sync::Notify;
use tokio::time::timeout;

use common::{decode, empty_ok, now, request};

const RETENTION: Duration = Duration::from_secs(3600);
const DEADLINE: Duration = Duration::from_secs(5);
const QUEUE: &str = r#"{node="fallback",team="shared"}"#;
const LATENCY_COUNT: &str = r#"notification_latency_seconds_count"#;

#[derive(Default)]
struct TestClock(AtomicI64);

impl Clock for TestClock {
    fn now(&self) -> DateTime<Utc> {
        now() + TimeDelta::seconds(self.0.load(Ordering::Relaxed))
    }
}

struct Scrape {
    types: BTreeMap<String, String>,
    samples: BTreeMap<String, f64>,
}

impl Scrape {
    async fn get(router: &Router) -> Self {
        let response = request(router, Method::GET, "/metrics", None, "").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[CONTENT_TYPE],
            "text/plain; version=0.0.4"
        );
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let mut types = BTreeMap::new();
        let mut samples = BTreeMap::new();
        for line in std::str::from_utf8(&body).unwrap().lines() {
            if let Some(declaration) = line.strip_prefix("# TYPE alertmanager_") {
                let (name, kind) = declaration.split_once(' ').unwrap();
                assert!(types.insert(name.to_owned(), kind.to_owned()).is_none());
            } else if !line.starts_with('#') {
                let (series, value) = line
                    .strip_prefix("alertmanager_")
                    .unwrap()
                    .rsplit_once(' ')
                    .unwrap();
                assert!(
                    samples
                        .insert(series.to_owned(), value.parse().unwrap())
                        .is_none()
                );
            }
        }
        Self { types, samples }
    }

    fn delivery_delta(&self, previous: &Self, failed: f64, attempts: f64) {
        for (series, expected) in [
            (format!("notifications_total{QUEUE}"), 1.0),
            (format!("notifications_failed_total{QUEUE}"), failed),
            (
                format!("notifications_acknowledged_total{QUEUE}"),
                1.0 - failed,
            ),
            (LATENCY_COUNT.to_owned(), attempts),
        ] {
            assert_eq!(self.samples[&series] - previous.samples[&series], expected);
        }
    }
}

fn assert_initial_metrics(scrape: &Scrape) {
    let build = format!(
        r#"{{revision="{}",version="{}"}}"#,
        env!("ALERTMANAGER_REVISION"),
        env!("CARGO_PKG_VERSION")
    );
    let nodes = &[
        QUEUE,
        r#"{node="_retired",team="_retired"}"#,
        r#"{node="port",team="data"}"#,
        r#"{node="scheduled",team="data"}"#,
    ];
    let specs: [(&str, &str, &[&str]); 22] = [
        (
            "alerts",
            "gauge",
            &[r#"{state="active"}"#, r#"{state="suppressed"}"#],
        ),
        (
            "alerts_received_total",
            "counter",
            &[r#"{status="firing"}"#, r#"{status="resolved"}"#],
        ),
        ("alerts_invalid_total", "counter", &[""]),
        (
            "silences",
            "gauge",
            &[
                r#"{state="active"}"#,
                r#"{state="expired"}"#,
                r#"{state="pending"}"#,
            ],
        ),
        (
            "team_silences",
            "gauge",
            &[
                r#"{state="active",team="data"}"#,
                r#"{state="expired",team="data"}"#,
                r#"{state="pending",team="data"}"#,
                r#"{state="active",team="shared"}"#,
                r#"{state="expired",team="shared"}"#,
                r#"{state="pending",team="shared"}"#,
            ],
        ),
        ("dispatcher_aggregation_groups", "gauge", &[""]),
        ("outbox_pending", "gauge", &[""]),
        ("outbox_oldest_age_seconds", "gauge", &[""]),
        ("outbox_retries_total", "counter", &[""]),
        ("config_reload_preflight_duration_seconds", "histogram", &[]),
        (
            "alert_batches_rejected_total",
            "counter",
            &[
                r#"{reason="body"}"#,
                r#"{reason="shutdown"}"#,
                r#"{reason="routing"}"#,
            ],
        ),
        (
            "group_flushes_total",
            "counter",
            &[
                r#"{outcome="firing"}"#,
                r#"{outcome="resolved"}"#,
                r#"{outcome="suppressed"}"#,
                r#"{outcome="skipped"}"#,
                r#"{outcome="history_only"}"#,
                r#"{outcome="failed"}"#,
                r#"{outcome="interrupted"}"#,
            ],
        ),
        ("outbox_storage_failures_total", "counter", &[""]),
        ("notifications_total", "counter", nodes),
        ("notifications_failed_total", "counter", nodes),
        ("notifications_acknowledged_total", "counter", nodes),
        ("notification_latency_seconds", "histogram", &[]),
        ("group_size", "histogram", &[]),
        (
            "selector_errors_total",
            "counter",
            &[
                r#"{kind="route"}"#,
                r#"{kind="silence"}"#,
                r#"{kind="inhibit_rule"}"#,
            ],
        ),
        ("config_last_reload_successful", "gauge", &[""]),
        (
            "config_last_reload_success_timestamp_seconds",
            "gauge",
            &[""],
        ),
        ("build_info", "gauge", &[&build]),
    ];
    assert_eq!(scrape.types.len(), specs.len());
    for (name, kind, labels) in specs {
        assert_eq!(scrape.types[name], kind, "{name}");
        let expected = labels.iter().map(|suffix| format!("{name}{suffix}"));
        let actual = scrape.samples.keys().filter(|series| {
            series.as_str() == name || series.split_once('{').is_some_and(|(base, _)| base == name)
        });
        let mut expected: Vec<_> = expected.collect();
        expected.sort_unstable();
        assert!(actual.eq(&expected), "{name} has unexpected series");
        for series in expected {
            let value = match name {
                "config_last_reload_successful" | "build_info" => 1.0,
                "config_last_reload_success_timestamp_seconds" => now().timestamp() as f64,
                _ => 0.0,
            };
            assert_eq!(scrape.samples[&series], value, "{series}");
        }
    }

    let buckets: Vec<_> = scrape
        .samples
        .iter()
        .filter_map(|(series, value)| {
            let bound = series
                .strip_prefix(r#"notification_latency_seconds_bucket{le=""#)?
                .strip_suffix(r#""}"#)?;
            assert_eq!(*value, 0.0);
            Some(bound)
        })
        .collect();
    assert!(buckets.contains(&"+Inf"));
    assert_eq!(scrape.samples[LATENCY_COUNT], 0.0);
    assert_eq!(scrape.samples[r#"notification_latency_seconds_sum"#], 0.0);
}

#[tokio::test]
async fn metrics_report_current_state_and_lifecycle_events() {
    struct TestQueue {
        attempts: AtomicUsize,
        in_flight: Notify,
    }
    #[async_trait::async_trait]
    impl NotificationQueue for TestQueue {
        async fn publish(&self, _: Arc<Notification>) -> Result<(), PublishError> {
            match self.attempts.fetch_add(1, Ordering::Relaxed) {
                0 | 1 | 3 | 5 => Ok(()),
                2 => Err(PublishError::Full),
                4 => {
                    self.in_flight.notify_one();
                    Err(PublishError::Unavailable)
                }
                attempt => panic!("unexpected attempt {attempt}"),
            }
        }
    }
    let queue = Arc::new(TestQueue {
        attempts: AtomicUsize::new(0),
        in_flight: Notify::new(),
    });
    let yaml = r#"
teams_dir: teams
route:
  name: fallback
  receivers: {}
  group_by: [alertname]
  group_wait: 1h
inhibit_rules:
  - selector: 'source.labels.alertname == "source" && target.labels.alertname == "inhibited"'
time_intervals:
  - name: always
    time_intervals: [{}]
"#;
    let dir = tempfile::tempdir().unwrap();
    let config_file = dir.path().join("alertmanager.yml");
    let team = dir.path().join("teams/data");
    fs::create_dir_all(&team).unwrap();
    fs::write(
        team.join("alertmanager.yml"),
        r#"route:
  name: root
  routes:
    - name: port
      receivers: {}
      selector: 'has(labels.port) && int(labels.port) > 80'
    - name: scheduled
      receivers: {}
      selector: 'labels.alertname == "scheduled"'
      mute_time_intervals: [always]
"#,
    )
    .unwrap();
    fs::write(&config_file, yaml).unwrap();
    let clock = Arc::new(TestClock::default());
    let external_url = "http://localhost:9093".parse::<url::Url>().unwrap();
    let app = Arc::new(App::new(
        config_file.clone(),
        config::load(&config_file).unwrap(),
        Arc::new(Store::in_memory()),
        clock.clone(),
        external_url.clone(),
        RETENTION,
        queue.clone(),
    ));
    let router = server::routes(app.clone());
    let initial = Scrape::get(&router).await;
    assert_initial_metrics(&initial);

    for (start, end) in [(0, 5), (30, 40)] {
        app.set_silence(
            SilenceInput {
                team: crate::config::Scope::Shared,
                id: None,
                selector: r#"labels.alertname == "silenced""#.into(),
                starts_at: Some(now() + TimeDelta::seconds(start)),
                ends_at: now() + TimeDelta::seconds(end),
                created_by: "test".into(),
                comment: "test".into(),
            },
            None,
        )
        .await
        .unwrap();
    }
    decode(
        request(
            &router,
            Method::POST,
            "/api/v2/alerts",
            Some("application/json"),
            r#"[
                {"labels":{"alertname":"plain","port":"bad"}},
                {"labels":{"alertname":"source","port":"also bad"}},
                {"labels":{"alertname":"failed"}},
                {"labels":{"alertname":"cancelled"}},
                {"labels":{"alertname":"scheduled"}},
                {"labels":{"alertname":"silenced"}},
                {"labels":{"alertname":"inhibited"}},
                {"labels":{"alertname":"resolved"},"endsAt":"2026-01-01T09:59:00Z"},
                {"labels":{}},
                false
            ]"#,
        )
        .await,
        StatusCode::BAD_REQUEST,
    )
    .await;
    for path in ["/api/v2/alerts", "/api/v2/alerts/groups"] {
        assert_eq!(
            request(&router, Method::GET, path, None, "").await.status(),
            StatusCode::OK
        );
    }
    let ingested = Scrape::get(&router).await;
    for (series, delta) in [
        (r#"alerts{state="active"}"#, 5.0),
        (r#"alerts{state="suppressed"}"#, 2.0),
        (r#"alerts_received_total{status="firing"}"#, 7.0),
        (r#"alerts_received_total{status="resolved"}"#, 1.0),
        ("alerts_invalid_total", 2.0),
        ("dispatcher_aggregation_groups", 8.0),
        (r#"silences{state="active"}"#, 1.0),
        (r#"silences{state="pending"}"#, 1.0),
        (r#"team_silences{state="active",team="shared"}"#, 1.0),
        (r#"team_silences{state="active",team="data"}"#, 0.0),
        // Both alerts hit the same failing route, including the rate-limited report.
        (r#"selector_errors_total{kind="route"}"#, 2.0),
    ] {
        assert_eq!(
            ingested.samples[series] - initial.samples[series],
            delta,
            "{series}"
        );
    }

    let pipeline = app.active_pipeline().await;
    let notifier = &app.runtime.resources.notifier;
    let flush = |name: &str| {
        let group = pipeline
            .groups()
            .into_iter()
            .find(|group| group.labels["alertname"] == name)
            .unwrap();
        Flush {
            sources: pipeline.dispatcher.sources(),
            group_key: group.key,
            route: group.route,
            group_labels: group.labels,
            alerts: group.alerts,
            now: clock.now(),
        }
    };

    // Time windows are scoped to groups. Silences and inhibition also count
    // towards the alert-level gauges. All three prevent delivery.
    for name in ["scheduled", "silenced", "inhibited"] {
        notifier.flush(flush(name)).await.unwrap();
    }
    assert_eq!(queue.attempts.load(Ordering::Relaxed), 0);
    let mut previous = ingested;
    for (name, failed, attempts) in [
        ("plain", 0.0, 1.0),
        ("source", 0.0, 1.0),
        ("failed", 1.0, 1.0),
    ] {
        let result = timeout(DEADLINE, notifier.flush(flush(name)))
            .await
            .unwrap();
        result.unwrap();
        timeout(DEADLINE, async {
            while queue.attempts.load(Ordering::Relaxed)
                == previous.samples[&format!("notifications_total{QUEUE}")] as usize
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let scrape = Scrape::get(&router).await;
        scrape.delivery_delta(&previous, failed, attempts);
        previous = scrape;
    }
    assert_eq!(
        previous.samples[r#"group_flushes_total{outcome="suppressed"}"#],
        3.0
    );
    assert_eq!(
        previous.samples[r#"group_flushes_total{outcome="firing"}"#],
        3.0
    );
    assert_eq!(previous.samples["group_size_sum"], 6.0);
    assert_eq!(previous.samples["group_size_count"], 6.0);
    // A skipped flush observes its members without publishing.
    notifier.flush(flush("plain")).await.unwrap();
    *previous
        .samples
        .get_mut(r#"group_flushes_total{outcome="skipped"}"#)
        .unwrap() += 1.0;
    let skipped = Scrape::get(&router).await;
    assert_eq!(skipped.samples["group_size_sum"], 7.0);
    assert_eq!(skipped.samples["group_size_count"], 7.0);
    for (series, value) in &previous.samples {
        if !series.starts_with("group_size_") {
            assert_eq!(skipped.samples[series], *value, "{series}");
        }
    }

    assert_eq!(previous.samples["outbox_pending"], 1.0);
    timeout(DEADLINE, async {
        while app.outbox_stats().pending > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let recovered = Scrape::get(&router).await;
    recovered.delivery_delta(&previous, 0.0, 1.0);
    assert_eq!(recovered.samples["outbox_retries_total"], 1.0);
    assert_eq!(recovered.samples["outbox_pending"], 0.0);
    notifier.flush(flush("cancelled")).await.unwrap();
    timeout(DEADLINE, queue.in_flight.notified()).await.unwrap();
    let cancelled = Scrape::get(&router).await;
    cancelled.delivery_delta(&recovered, 1.0, 1.0);
    assert_eq!(queue.attempts.load(Ordering::Relaxed), 5);

    clock.0.store(10, Ordering::Relaxed);
    fs::write(&config_file, "route: {name: fallback, receivers: {}}").unwrap();
    let reload = request(&router, Method::POST, "/-/reload", None, "").await;
    assert_eq!(reload.status(), StatusCode::BAD_REQUEST);
    let failed_reload = Scrape::get(&router).await;
    let timestamp = "config_last_reload_success_timestamp_seconds";
    let success = "config_last_reload_successful";
    assert_eq!(
        failed_reload.samples[success] - cancelled.samples[success],
        -1.0
    );
    assert_eq!(
        failed_reload.samples[timestamp],
        cancelled.samples[timestamp]
    );
    for (series, delta) in [
        (r#"alerts{state="active"}"#, 1.0),
        (r#"alerts{state="suppressed"}"#, -1.0),
        (r#"silences{state="active"}"#, -1.0),
        (r#"silences{state="expired"}"#, 1.0),
    ] {
        assert_eq!(
            failed_reload.samples[series] - cancelled.samples[series],
            delta
        );
    }

    fs::write(&config_file, yaml).unwrap();
    empty_ok(request(&router, Method::POST, "/-/reload", None, "").await).await;
    let successful_reload = Scrape::get(&router).await;
    assert_eq!(
        failed_reload.samples["config_reload_preflight_duration_seconds_count"],
        0.0
    );
    assert_eq!(
        successful_reload.samples["config_reload_preflight_duration_seconds_count"],
        1.0
    );
    assert!(successful_reload.samples[&format!("notifications_total{QUEUE}")] >= 5.0);

    assert_eq!(
        successful_reload.samples[success] - failed_reload.samples[success],
        1.0
    );
    assert_eq!(
        successful_reload.samples[timestamp] - failed_reload.samples[timestamp],
        10.0
    );

    app.shutdown().await;
    let response = request(&router, Method::POST, "/-/reload", None, "").await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(app.config_status().await.1.is_none());
    let stopped = Scrape::get(&router).await;
    for key in [success, timestamp] {
        assert_eq!(stopped.samples[key], successful_reload.samples[key]);
    }
}

#[tokio::test]
async fn application_registries_do_not_share_alert_counters() {
    let build = || {
        common::app_and_router(
            "route: {name: fallback, receivers: {}}",
            "route: {name: root, routes: [{name: main, selector: 'true', receivers: {}}]}",
            Arc::new(Store::in_memory()),
        )
    };
    let (_, first) = build();
    let (_, second) = build();
    empty_ok(
        request(
            &first,
            Method::POST,
            "/api/v2/alerts",
            Some("application/json"),
            r#"[{"labels":{"a":"b"}}]"#,
        )
        .await,
    )
    .await;
    let name = r#"alerts_received_total{status="firing"}"#;
    assert_eq!(Scrape::get(&first).await.samples[name], 1.0);
    assert_eq!(Scrape::get(&second).await.samples[name], 0.0);
}

#[tokio::test]
async fn staged_alerts_are_indexed_once_across_teams() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("alertmanager.yml");
    fs::write(&path, "teams_dir: teams\nroute: {name: fallback, receivers: {}}\ninhibit_rules:\n- selector: 'int(source.labels.port) > 0 && target.labels.alertname == \"unused\"'").unwrap();
    for id in ["one", "two"] {
        let folder = dir.path().join("teams").join(id);
        fs::create_dir_all(&folder).unwrap();
        fs::write(
            folder.join("alertmanager.yml"),
            "route: {name: root, routes: [{name: main, selector: 'true', receivers: {slack: ops}}]}",
        )
        .unwrap();
    }
    let (queue, _events) = alertmanager::queue::in_memory(32.try_into().unwrap());
    let app = Arc::new(App::new(
        path.clone(),
        config::load(&path).unwrap(),
        Arc::new(Store::in_memory()),
        Arc::new(TestClock::default()),
        "http://localhost".parse().unwrap(),
        RETENTION,
        queue,
    ));
    let staged = app.runtime.resources.build(config::load(&path).unwrap());
    app.runtime.begin_handoff(staged.clone()).await.unwrap();
    let router = server::routes(app.clone());
    for name in ["a", "a", "b"] {
        let response = request(
            &router,
            Method::POST,
            "/api/v2/alerts",
            Some("application/json"),
            serde_json::json!([{"labels":{"alertname":name}}]).to_string(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
    }
    // An invalid port exercises the source selector once per successful
    // submission, irrespective of the number of matching teams.
    let samples = Scrape::get(&router).await.samples;
    assert_eq!(
        samples[r#"selector_errors_total{kind="inhibit_rule"}"#],
        3.0
    );
    assert_eq!(staged.group_count(), 2);
    let (alerts, _) = app.alert_snapshot().await;
    let (groups, _) = app.group_snapshot(|_| true).await;
    assert_eq!(alerts.items.len(), 2);
    assert_eq!(groups.items.len(), 2);
    assert_eq!(groups.matches_by_alert.len(), 2);
    for alert in alerts.items {
        let fp = alert.labels.fingerprint();
        let matches = &alerts.matches_by_alert[&fp];
        let receivers = matches.receivers(&crate::config::TeamFilter::All);
        assert_eq!(receivers.len(), 1);
        assert_eq!(receivers[0].name, "slack");
        assert!(Arc::ptr_eq(matches, &groups.matches_by_alert[&fp]));
    }
    app.shutdown().await;
}

#[tokio::test]
async fn concurrent_plans_publish_in_order_after_cancellation() {
    let (app, router) = common::app_and_router(
        "route: {name: fallback, receivers: {}, group_by: [alertname], group_wait: 1h}",
        "route: {name: root, routes: [{name: main, selector: 'int(labels.alertname) > 0', receivers: {}}]}",
        Arc::new(Store::in_memory()),
    );
    let post = |name, version| {
        Box::pin(request(
            &router,
            Method::POST,
            "/api/v2/alerts",
            Some("application/json"),
            serde_json::json!([{"labels":{"alertname":name}, "annotations":{"version":version}}])
                .to_string(),
        ))
    };
    let handoff = app.runtime.ingestion.exclusive().await;
    let gate = app.runtime.ingestion.pause_publication().await;
    let mut cancelled = post("cancelled", "0");
    let mut first = post("one", "1");
    let mut second = post("one", "2");
    let mut other = post("other", "3");
    for request in [&mut cancelled, &mut first, &mut second, &mut other] {
        assert!(futures_util::poll!(request).is_pending());
    }
    // A reload can wake several waiting requests together. Resume them
    // out of order, then let them all finish planning.
    drop(handoff);
    assert!(futures_util::poll!(&mut second).is_pending());
    for request in [&mut cancelled, &mut first, &mut second, &mut other] {
        assert!(futures_util::poll!(request).is_pending());
    }
    // Every nonnumeric name causes a CEL evaluation error and takes the
    // fallback. All four have routed while publication is blocked.
    let metrics = Scrape::get(&router).await;
    assert_eq!(
        metrics.samples[r#"selector_errors_total{kind="route"}"#],
        4.0
    );
    assert!(app.alerts().fingerprints().is_empty());
    assert!(futures_util::poll!(Box::pin(app.runtime.ingestion.exclusive())).is_pending());

    drop(cancelled);
    drop(gate);
    // Poll in reverse order. Only the first writer may publish.
    assert!(futures_util::poll!(&mut other).is_pending());
    assert!(futures_util::poll!(&mut second).is_pending());
    empty_ok(first.await).await;
    empty_ok(second.await).await;
    empty_ok(other.await).await;
    let samples = Scrape::get(&router).await.samples;
    assert_eq!(samples[r#"alerts_received_total{status="firing"}"#], 3.0);
    let groups = app.active_pipeline().await.groups();
    assert_eq!(groups.len(), 2);
    for (name, revision) in [("one", 2), ("other", 3)] {
        let group = groups
            .iter()
            .find(|g| g.labels["alertname"] == name)
            .unwrap();
        assert_eq!(group.alerts[0].revision, revision);
        assert_eq!(group.alerts[0].annotations["version"], revision.to_string());
    }
    assert_eq!(app.alerts().fingerprints().len(), 2);
    app.shutdown().await;
}

#[tokio::test]
async fn shutdown_rejects_a_planned_batch_before_publication() {
    let (app, router) = common::app_and_router(
        "route: {name: fallback, receivers: {}}",
        "route: {name: root, routes: [{name: main, selector: 'true', receivers: {}}]}",
        Arc::new(Store::in_memory()),
    );
    let gate = app.runtime.ingestion.pause_publication().await;
    let mut post = Box::pin(request(
        &router,
        Method::POST,
        "/api/v2/alerts",
        Some("application/json"),
        r#"[{"labels":{"alertname":"late"}}]"#,
    ));
    assert!(futures_util::poll!(&mut post).is_pending());
    app.begin_shutdown();
    drop(gate);
    assert_eq!(post.await.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        Scrape::get(&router).await.samples[r#"alert_batches_rejected_total{reason="shutdown"}"#],
        1.0
    );
    assert!(app.alerts().fingerprints().is_empty());
    app.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn queued_refresh_preserves_explicit_deadline() {
    let (app, router) = common::app_and_router(
        "global: {resolve_timeout: 1s}\nroute: {name: fallback, receivers: {}, group_wait: 1h}",
        "route: {name: root, routes: [{name: main, selector: 'true', receivers: {}}]}",
        Arc::new(Store::in_memory()),
    );
    let post = |body| {
        Box::pin(request(
            &router,
            Method::POST,
            "/api/v2/alerts",
            Some("application/json"),
            body,
        ))
    };
    empty_ok(
        post(
            r#"[
        {"labels":{"alertname":"A"},"endsAt":"2026-01-01T11:00:00.000Z"},
        {"labels":{"alertname":"B"},"endsAt":"2026-01-01T11:00:00.000Z"},
        {"labels":{"alertname":"C"},"startsAt":"2026-01-01T09:59:58.000Z","endsAt":"2026-01-01T11:00:00.000Z"}
    ]"#,
        )
        .await,
    )
    .await;
    let gate = app.runtime.ingestion.pause_publication().await;
    let mut refresh = post(
        r#"[
        {"labels":{"alertname":"A"}},
        {"labels":{"alertname":"B"},"endsAt":"2026-01-01T10:00:01.000Z"},
        {"labels":{"alertname":"C"},"endsAt":"2026-01-01T09:59:59.000Z"}
    ]"#,
    );
    assert!(futures_util::poll!(&mut refresh).is_pending());
    tokio::time::advance(Duration::from_secs(2)).await;
    drop(gate);
    empty_ok(refresh.await).await;
    let groups = app.active_pipeline().await.groups();
    let ends: BTreeMap<_, _> = groups
        .iter()
        .flat_map(|group| &group.alerts)
        .map(|a| (a.labels.get("alertname"), a.ends_at))
        .collect();
    assert_eq!(ends["A"], now() + TimeDelta::hours(1));
    assert_eq!(ends["B"], now() + TimeDelta::hours(1));
    // This resolution ends after C started, before the queued request.
    assert_eq!(ends["C"], now() - TimeDelta::seconds(1));
    let metrics = Scrape::get(&router).await;
    assert_eq!(
        metrics.samples[r#"alerts_received_total{status="firing"}"#],
        5.0
    );
    assert_eq!(
        metrics.samples[r#"alerts_received_total{status="resolved"}"#],
        1.0
    );
}

#[tokio::test]
async fn shutdown_during_invalid_reload_preserves_validation_state() {
    let (app, router) = common::app_and_router(
        "route: {name: fallback}",
        "route: {name: root, routes: [{name: main, selector: 'true'}]}",
        Arc::new(Store::in_memory()),
    );
    fs::write(&app.runtime.config_file, "invalid").unwrap();
    // Pin the read side so rejection cannot be published until shutdown.
    let guard = app.runtime.pause_changes().await;
    let mut reload = Box::pin(app.runtime.reload());
    assert!(futures_util::poll!(&mut reload).is_pending());
    app.begin_shutdown();
    drop(guard);
    assert!(matches!(
        reload.await,
        Err(super::ReloadError::ShuttingDown)
    ));
    assert!(app.config_status().await.1.is_none());
    assert_eq!(
        Scrape::get(&router).await.samples["config_last_reload_successful"],
        1.0
    );
    app.shutdown().await;
}

#[tokio::test]
async fn body_rejections_exclude_dry_runs_and_count_invalid_entries_separately() {
    let (_app, router) = common::app_and_router(
        "route: {name: fallback, receivers: {}}",
        "route: {name: root, routes: [{name: main, selector: 'true', receivers: {}}]}",
        Arc::new(Store::in_memory()),
    );
    for (path, body) in [
        ("/api/v2/alerts/dry-run", "{}"),
        ("/api/v2/alerts", "{}"),
        ("/api/v2/alerts", "[{},false]"),
    ] {
        let response = request(&router, Method::POST, path, Some("application/json"), body).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    let samples = Scrape::get(&router).await.samples;
    assert_eq!(
        samples[r#"alert_batches_rejected_total{reason="body"}"#],
        1.0
    );
    assert_eq!(samples["alerts_invalid_total"], 2.0);
}
