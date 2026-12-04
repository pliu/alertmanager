use std::sync::{Arc, LazyLock, Mutex};

use axum::extract::State;
use axum::http::{StatusCode, header::CONTENT_TYPE};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use prometheus::{
    Encoder, Gauge, Histogram, HistogramOpts, HistogramTimer, IntCounter, IntCounterVec, IntGauge,
    IntGaugeVec, TextEncoder, register_gauge, register_histogram_vec, register_int_counter,
    register_int_counter_vec, register_int_gauge, register_int_gauge_vec,
};

use crate::config::Config;
use crate::notify::is_suppressed;
use crate::server::App;
use crate::silences::{SilenceState, state};

const ALERT_STATES: [&str; 2] = ["active", "suppressed"];
const ALERT_STATUSES: [&str; 2] = ["firing", "resolved"];
const WEBHOOK: &str = "webhook";

static METRICS: LazyLock<Metrics> = LazyLock::new(Metrics::new);

struct Metrics {
    // Serialize updates of scrape-time gauges and the reload status/timestamp pair
    // with collection so concurrent requests get their own snapshot.
    snapshot: Mutex<()>,
    alerts: IntGaugeVec,
    alerts_received: IntCounterVec,
    alerts_invalid: IntCounter,
    silences: IntGaugeVec,
    groups: IntGauge,
    notifications: IntCounterVec,
    notifications_failed: IntCounterVec,
    notification_latency: Histogram,
    selector_errors: IntCounterVec,
    reload_successful: IntGauge,
    reload_timestamp: Gauge,
}

impl Metrics {
    fn new() -> Self {
        let alerts = register_int_gauge_vec!(
            "alertmanager_alerts",
            "Number of firing alerts by state.",
            &["state"]
        )
        .unwrap();
        let alerts_received = register_int_counter_vec!(
            "alertmanager_alerts_received_total",
            "Number of valid alerts received by status.",
            &["status"]
        )
        .unwrap();
        let alerts_invalid = register_int_counter!(
            "alertmanager_alerts_invalid_total",
            "Number of invalid alerts received."
        )
        .unwrap();
        let silences = register_int_gauge_vec!(
            "alertmanager_silences",
            "Number of stored silences by state.",
            &["state"]
        )
        .unwrap();
        let groups = register_int_gauge!(
            "alertmanager_dispatcher_aggregation_groups",
            "Number of dispatcher aggregation groups."
        )
        .unwrap();
        let notifications = register_int_counter_vec!(
            "alertmanager_notifications_total",
            "Number of notification deliveries started.",
            &["integration", "receiver"]
        )
        .unwrap();
        let notifications_failed = register_int_counter_vec!(
            "alertmanager_notifications_failed_total",
            "Number of notification deliveries that failed or were cancelled.",
            &["integration", "receiver"]
        )
        .unwrap();
        let notification_latency = register_histogram_vec!(
            HistogramOpts::new(
                "alertmanager_notification_latency_seconds",
                "Duration of an individual HTTP notification attempt."
            ),
            &["integration"]
        )
        .unwrap()
        .with_label_values(&[WEBHOOK]);
        let selector_errors = register_int_counter_vec!(
            "alertmanager_selector_errors_total",
            "Number of runtime selector errors by kind.",
            &["kind"]
        )
        .unwrap();
        let reload_successful = register_int_gauge!(
            "alertmanager_config_last_reload_successful",
            "Whether the last configuration load succeeded."
        )
        .unwrap();
        let reload_timestamp = register_gauge!(
            "alertmanager_config_last_reload_success_timestamp_seconds",
            "Unix timestamp of the last successful configuration load."
        )
        .unwrap();
        let build = register_int_gauge_vec!(
            "alertmanager_build_info",
            "Build version and revision.",
            &["version", "revision"]
        )
        .unwrap();
        build
            .with_label_values(&[env!("CARGO_PKG_VERSION"), env!("ALERTMANAGER_REVISION")])
            .set(1);

        for state in ALERT_STATES {
            alerts.with_label_values(&[state]);
        }
        for status in ALERT_STATUSES {
            alerts_received.with_label_values(&[status]);
        }
        for state in SilenceState::ALL {
            silences.with_label_values(&[state.as_str()]);
        }
        for kind in crate::diagnostics::SelectorKind::ALL {
            selector_errors.with_label_values(&[kind.as_str()]);
        }

        Self {
            snapshot: Mutex::new(()),
            alerts,
            alerts_received,
            alerts_invalid,
            silences,
            groups,
            notifications,
            notifications_failed,
            notification_latency,
            selector_errors,
            reload_successful,
            reload_timestamp,
        }
    }
}

pub(crate) fn alert_received(firing: bool) {
    let status = if firing { "firing" } else { "resolved" };
    METRICS.alerts_received.with_label_values(&[status]).inc();
}

pub(crate) fn invalid_alert() {
    METRICS.alerts_invalid.inc();
}

pub(crate) fn selector_error(kind: crate::diagnostics::SelectorKind) {
    METRICS
        .selector_errors
        .with_label_values(&[kind.as_str()])
        .inc();
}

pub(crate) fn config_loaded(config: &Config, now: DateTime<Utc>) {
    let _snapshot = METRICS.snapshot.lock().unwrap();
    for (name, receiver) in &config.receivers {
        if !receiver.webhooks.is_empty() {
            METRICS.notifications.with_label_values(&[WEBHOOK, name]);
            METRICS
                .notifications_failed
                .with_label_values(&[WEBHOOK, name]);
        }
    }
    METRICS
        .reload_timestamp
        .set(now.timestamp_millis() as f64 / 1000.0);
    METRICS.reload_successful.set(1);
}

pub(crate) fn config_load_failed() {
    let _snapshot = METRICS.snapshot.lock().unwrap();
    METRICS.reload_successful.set(0);
}

/// Counts a started delivery as failed if its future returns an error or is dropped.
pub(crate) struct Delivery {
    failed: Option<IntCounter>,
}

impl Delivery {
    pub(crate) fn start(receiver: &str) -> Self {
        let labels = &[WEBHOOK, receiver];
        let failed = METRICS.notifications_failed.with_label_values(labels);
        METRICS.notifications.with_label_values(labels).inc();
        Self {
            failed: Some(failed),
        }
    }

    pub(crate) fn succeed(mut self) {
        self.failed = None;
    }
}

impl Drop for Delivery {
    fn drop(&mut self) {
        if let Some(failed) = &self.failed {
            failed.inc();
        }
    }
}

pub(crate) fn time_http_attempt() -> HistogramTimer {
    METRICS.notification_latency.start_timer()
}

pub(crate) async fn scrape(State(app): State<Arc<App>>) -> Response {
    let (pipeline, firing, groups, now) = app
        .read_pipeline(|pipeline| {
            let now = app.clock.now();
            (
                Arc::clone(pipeline),
                app.alerts.firing(now),
                pipeline.dispatcher.group_count(),
                now,
            )
        })
        .await;
    let mut alerts = [0; ALERT_STATES.len()];
    for alert in firing {
        let suppressed = is_suppressed(&app.silences, &pipeline.inhibitor, &alert.labels, now);
        alerts[usize::from(suppressed)] += 1;
    }
    let mut silences = [0; SilenceState::ALL.len()];
    for silence in app.silences.list() {
        silences[state(&silence, now) as usize] += 1;
    }

    let families = {
        let _snapshot = METRICS.snapshot.lock().unwrap();
        for (state, count) in ALERT_STATES.into_iter().zip(alerts) {
            METRICS.alerts.with_label_values(&[state]).set(count);
        }
        for (state, count) in SilenceState::ALL.into_iter().zip(silences) {
            METRICS
                .silences
                .with_label_values(&[state.as_str()])
                .set(count);
        }
        METRICS.groups.set(groups as i64);
        prometheus::gather()
    };
    let encoder = TextEncoder::new();
    let mut body = Vec::new();
    match encoder.encode(&families, &mut body) {
        Ok(()) => ([(CONTENT_TYPE, encoder.format_type())], body).into_response(),
        Err(error) => {
            tracing::error!(%error, "failed to encode metrics");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}
