use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::{StatusCode, header::CONTENT_TYPE};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use prometheus::{
    Encoder, Gauge, Histogram, HistogramOpts, HistogramTimer, IntCounter, IntCounterVec, IntGauge,
    IntGaugeVec, TextEncoder, register_gauge_with_registry, register_histogram_vec_with_registry,
    register_int_counter_vec_with_registry, register_int_counter_with_registry,
    register_int_gauge_vec_with_registry, register_int_gauge_with_registry,
};

use crate::config::Config;
use crate::notify::is_suppressed;
use crate::server::App;
use crate::silences::{SilenceState, state};

const ALERT_STATES: [&str; 2] = ["active", "suppressed"];
const ALERT_STATUSES: [&str; 2] = ["firing", "resolved"];
const WEBHOOK: &str = "webhook";

pub(crate) struct Metrics {
    registry: prometheus::Registry,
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
    pub(crate) reporter: crate::diagnostics::Reporter,
    reload_successful: IntGauge,
    reload_timestamp: Gauge,
}

impl Metrics {
    pub(crate) fn new() -> Self {
        let registry = prometheus::Registry::new();
        let alerts = register_int_gauge_vec_with_registry!(
            "alertmanager_alerts",
            "Number of firing alerts by state.",
            &["state"],
            registry
        )
        .unwrap();
        let alerts_received = register_int_counter_vec_with_registry!(
            "alertmanager_alerts_received_total",
            "Number of valid alerts received by status.",
            &["status"],
            registry
        )
        .unwrap();
        let alerts_invalid = register_int_counter_with_registry!(
            "alertmanager_alerts_invalid_total",
            "Number of invalid alerts received.",
            registry
        )
        .unwrap();
        let silences = register_int_gauge_vec_with_registry!(
            "alertmanager_silences",
            "Number of stored silences by state.",
            &["state"],
            registry
        )
        .unwrap();
        let groups = register_int_gauge_with_registry!(
            "alertmanager_dispatcher_aggregation_groups",
            "Number of dispatcher aggregation groups.",
            registry
        )
        .unwrap();
        let notifications = register_int_counter_vec_with_registry!(
            "alertmanager_notifications_total",
            "Number of notification deliveries started.",
            &["integration", "receiver"],
            registry
        )
        .unwrap();
        let notifications_failed = register_int_counter_vec_with_registry!(
            "alertmanager_notifications_failed_total",
            "Number of notification deliveries that failed or were cancelled.",
            &["integration", "receiver"],
            registry
        )
        .unwrap();
        let notification_latency = register_histogram_vec_with_registry!(
            HistogramOpts::new(
                "alertmanager_notification_latency_seconds",
                "Duration of an individual HTTP notification attempt."
            ),
            &["integration"],
            registry
        )
        .unwrap()
        .with_label_values(&[WEBHOOK]);
        let selector_errors = register_int_counter_vec_with_registry!(
            "alertmanager_selector_errors_total",
            "Number of runtime selector errors by kind.",
            &["kind"],
            registry
        )
        .unwrap();
        let reload_successful = register_int_gauge_with_registry!(
            "alertmanager_config_last_reload_successful",
            "Whether the last configuration load succeeded.",
            registry
        )
        .unwrap();
        let reload_timestamp = register_gauge_with_registry!(
            "alertmanager_config_last_reload_success_timestamp_seconds",
            "Unix timestamp of the last successful configuration load.",
            registry
        )
        .unwrap();
        let build = register_int_gauge_vec_with_registry!(
            "alertmanager_build_info",
            "Build version and revision.",
            &["version", "revision"],
            registry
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
            reporter: crate::diagnostics::Reporter::new(selector_errors),
            registry,
            reload_successful,
            reload_timestamp,
        }
    }

    pub(crate) fn alerts_received(&self, firing: u64, resolved: u64) {
        for (status, count) in ALERT_STATUSES.into_iter().zip([firing, resolved]) {
            self.alerts_received
                .with_label_values(&[status])
                .inc_by(count);
        }
    }

    pub(crate) fn invalid_alert(&self) {
        self.alerts_invalid.inc();
    }

    pub(crate) fn config_loaded(&self, config: &Config, now: DateTime<Utc>) {
        let _snapshot = self.snapshot.lock().unwrap();
        for (name, receiver) in &config.receivers {
            if !receiver.webhooks.is_empty() {
                self.notifications.with_label_values(&[WEBHOOK, name]);
                self.notifications_failed
                    .with_label_values(&[WEBHOOK, name]);
            }
        }
        self.reload_timestamp
            .set(now.timestamp_millis() as f64 / 1000.0);
        self.reload_successful.set(1);
    }

    pub(crate) fn config_load_failed(&self) {
        let _snapshot = self.snapshot.lock().unwrap();
        self.reload_successful.set(0);
    }
}

/// Counts a started delivery as failed if its future returns an error or is dropped.
pub(crate) struct Delivery {
    failed: Option<IntCounter>,
    latency: Histogram,
}

impl Delivery {
    pub(crate) fn start(metrics: &Metrics, receiver: &str) -> Self {
        let labels = &[WEBHOOK, receiver];
        let failed = metrics.notifications_failed.with_label_values(labels);
        metrics.notifications.with_label_values(labels).inc();
        Self {
            failed: Some(failed),
            latency: metrics.notification_latency.clone(),
        }
    }

    pub(crate) fn time_http_attempt(&self) -> HistogramTimer {
        self.latency.start_timer()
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

    let metrics = &app.metrics;
    let families = {
        let _snapshot = metrics.snapshot.lock().unwrap();
        for (state, count) in ALERT_STATES.into_iter().zip(alerts) {
            metrics.alerts.with_label_values(&[state]).set(count);
        }
        for (state, count) in SilenceState::ALL.into_iter().zip(silences) {
            metrics
                .silences
                .with_label_values(&[state.as_str()])
                .set(count);
        }
        metrics.groups.set(groups as i64);
        metrics.registry.gather()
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
