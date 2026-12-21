mod publication;
pub(crate) use publication::{Publication, PublishMetrics};

use chrono::{DateTime, Utc};
use prometheus::{
    Encoder, Gauge, Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge, IntGaugeVec,
    TextEncoder, register_gauge_with_registry, register_histogram_with_registry,
    register_int_counter_vec_with_registry, register_int_counter_with_registry,
    register_int_gauge_vec_with_registry, register_int_gauge_with_registry,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use crate::config::Config;
use crate::silences::SilenceState;
use crate::suppression::AlertState;
use crate::team::Scope;

const ALERT_STATES: [&str; 2] = [AlertState::Active.as_str(), AlertState::Suppressed.as_str()];
const ALERT_STATUSES: [&str; 2] = ["firing", "resolved"];
use crate::dispatch::FlushOutcome;

#[derive(Clone, Copy)]
pub(crate) enum Rejection {
    Body,
    Shutdown,
    Routing,
}

impl Rejection {
    fn label(self) -> &'static str {
        match self {
            Self::Body => "body",
            Self::Shutdown => "shutdown",
            Self::Routing => "routing",
        }
    }
}

fn flush_label(outcome: FlushOutcome) -> &'static str {
    match outcome {
        FlushOutcome::Firing => "firing",
        FlushOutcome::Resolved => "resolved",
        FlushOutcome::HistoryOnly => "history_only",
        FlushOutcome::Suppressed => "suppressed",
        FlushOutcome::Skipped => "skipped",
        FlushOutcome::Failed => "failed",
        FlushOutcome::Timeout => "timeout",
        FlushOutcome::Interrupted => "interrupted",
    }
}

pub(crate) struct Metrics {
    registry: prometheus::Registry,
    // Serialize updates of scrape-time gauges and the reload status/timestamp pair
    // with collection so concurrent requests get their own snapshot.
    snapshot: Mutex<BTreeSet<Scope>>,
    alerts: IntGaugeVec,
    alerts_received: IntCounterVec,
    alerts_invalid: IntCounter,
    silences: IntGaugeVec,
    team_silences: IntGaugeVec,
    groups: IntGauge,
    rejected: IntCounterVec,
    pub(crate) flushes: FlushMetrics,
    pub(crate) preflight: Histogram,
    pending: IntGauge,
    oldest: Gauge,
    pub(crate) publications: PublishMetrics,
    pub(crate) reporter: crate::selector_diagnostics::Reporter,
    reload_successful: IntGauge,
    reload_timestamp: Gauge,
}

impl Metrics {
    pub(crate) fn new() -> Self {
        let registry = prometheus::Registry::new();
        let publications = PublishMetrics::new(&registry);
        let alerts = register_int_gauge_vec_with_registry!(
            "alertmanager_alerts",
            "Number of firing alerts by state.",
            &["state"],
            registry
        )
        .unwrap();
        let alerts_received = register_int_counter_vec_with_registry!(
            "alertmanager_alerts_received_total",
            "Valid HTTP alert entries in accepted batches, including refreshes and replays.",
            &["status"],
            registry
        )
        .unwrap();
        let alerts_invalid = register_int_counter_with_registry!(
            "alertmanager_alerts_invalid_total",
            "Invalid HTTP alert entries in parsed arrays.",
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
        let rejected = register_int_counter_vec_with_registry!(
            "alertmanager_alert_batches_rejected_total",
            "HTTP alert batches rejected before publication by reason.",
            &["reason"],
            registry
        )
        .unwrap();
        for reason in [Rejection::Body, Rejection::Shutdown, Rejection::Routing] {
            rejected.with_label_values(&[reason.label()]);
        }
        let flushes = register_int_counter_vec_with_registry!(
            "alertmanager_group_flushes_total",
            "Group flushes by local notification outcome before queue publication.",
            &["outcome"],
            registry
        )
        .unwrap();
        for outcome in [
            FlushOutcome::Firing,
            FlushOutcome::Resolved,
            FlushOutcome::HistoryOnly,
            FlushOutcome::Suppressed,
            FlushOutcome::Skipped,
            FlushOutcome::Failed,
            FlushOutcome::Timeout,
            FlushOutcome::Interrupted,
        ] {
            flushes.with_label_values(&[flush_label(outcome)]);
        }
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
        for kind in crate::selector_diagnostics::SelectorKind::ALL {
            selector_errors.with_label_values(&[kind.as_str()]);
        }

        Self {
            snapshot: Mutex::default(),
            alerts,
            alerts_received,
            alerts_invalid,
            silences,
            team_silences: register_int_gauge_vec_with_registry!(
                "alertmanager_team_silences",
                "Stored silences for each configured team and the shared fallback.",
                &["team", "state"],
                registry
            ).unwrap(),
            groups,
            rejected,
            flushes: FlushMetrics {
                routes: publications.routes.clone(),
                outcomes: flushes,
                size: register_histogram_with_registry!(
                    HistogramOpts::new("alertmanager_group_size", "Members per group at flush start, before suppression.")
                        .buckets(prometheus::exponential_buckets(1.0, 2.0, 18).unwrap()),
                    registry
                ).unwrap(),
            },
            preflight: register_histogram_with_registry!(
                HistogramOpts::new("alertmanager_config_reload_preflight_duration_seconds",
                    "Time holding exclusive ingestion access while staging a reload, excluding drain."),
                registry
            ).unwrap(),
            pending: register_int_gauge_with_registry!(
                "alertmanager_outbox_pending",
                "Events awaiting queue acknowledgement and removal.",
                registry
            )
            .unwrap(),
            oldest: register_gauge_with_registry!(
                "alertmanager_outbox_oldest_age_seconds",
                "Age of the earliest pending outbox entry.",
                registry
            )
            .unwrap(),
            publications,
            reporter: crate::selector_diagnostics::Reporter::new(selector_errors),
            registry,
            reload_successful,
            reload_timestamp,
        }
    }

    pub(crate) fn rejected(&self, reason: Rejection) {
        self.rejected.with_label_values(&[reason.label()]).inc();
    }

    pub(crate) fn invalid_alerts(&self, count: usize) {
        self.alerts_invalid.inc_by(count as u64);
    }

    pub(crate) fn alerts_received(&self, firing: u64, resolved: u64) {
        for (status, count) in ALERT_STATUSES.into_iter().zip([firing, resolved]) {
            self.alerts_received
                .with_label_values(&[status])
                .inc_by(count);
        }
    }

    pub(crate) fn config_loaded(&self, config: &Config, now: DateTime<Utc>) {
        let _snapshot = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
        self.publications.routes.configure(config);
        // A partial activation has new routes, but preserves the last clean timestamp.
        if config.report.is_partial() {
            self.reload_successful.set(0);
            return;
        }
        self.reload_timestamp
            .set(now.timestamp_millis() as f64 / 1000.0);
        self.reload_successful.set(1);
    }

    pub(crate) fn config_load_failed(&self) {
        let _snapshot = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
        self.reload_successful.set(0);
    }
}

#[derive(Default)]
pub(crate) struct MetricsSnapshot {
    pub alerts: [i64; 2],
    pub teams: BTreeSet<Scope>,
    pub silences: BTreeMap<Scope, [i64; 3]>,
    pub groups: usize,
    pub outbox: crate::store::OutboxStats,
    pub now: DateTime<Utc>,
}

impl Metrics {
    pub(crate) fn encode(&self, snapshot: MetricsSnapshot) -> prometheus::Result<Vec<u8>> {
        let MetricsSnapshot {
            alerts,
            teams,
            silences,
            groups,
            outbox,
            now,
        } = snapshot;
        let families = {
            let mut previous = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
            if *previous != teams {
                self.team_silences.reset();
                *previous = teams;
            }
            for (state, count) in ALERT_STATES.into_iter().zip(alerts) {
                self.alerts.with_label_values(&[state]).set(count);
            }
            // Removed owners remain in the overall count until retention expires.
            for state in SilenceState::ALL {
                let total = silences.values().map(|counts| counts[state as usize]).sum();
                self.silences
                    .with_label_values(&[state.as_str()])
                    .set(total);
                for team in previous.iter() {
                    let count = silences
                        .get(team)
                        .map_or(0, |counts| counts[state as usize]);
                    self.team_silences
                        .with_label_values(&[team.name(), state.as_str()])
                        .set(count);
                }
            }
            self.groups.set(groups as i64);
            self.pending.set(outbox.pending as i64);
            self.oldest.set(outbox.oldest.map_or(0.0, |old| {
                (now - old).num_milliseconds().max(0) as f64 / 1000.0
            }));
            let mut families = self.registry.gather();
            self.publications.routes.collect(&mut families);
            families
        };
        let encoder = TextEncoder::new();
        let mut body = Vec::new();
        encoder.encode(&families, &mut body)?;
        Ok(body)
    }
}

#[derive(Clone)]
pub(crate) struct FlushMetrics {
    routes: publication::RouteMetrics,
    outcomes: IntCounterVec,
    size: Histogram,
}

impl FlushMetrics {
    pub(crate) fn truncated(&self, route: &crate::config::RouteConfig, omitted: usize) {
        self.routes.truncated(route, omitted);
    }

    pub(crate) fn started(&self, members: usize) {
        self.size.observe(members as f64);
    }

    pub(crate) fn finished(&self, outcome: FlushOutcome) {
        self.outcomes
            .with_label_values(&[flush_label(outcome)])
            .inc();
    }

    #[cfg(test)]
    pub(crate) fn count(&self, outcome: &str) -> u64 {
        self.outcomes.with_label_values(&[outcome]).get()
    }
}

#[cfg(test)]
mod tests;
