//! Keep live queue attribution bounded by the current routing configuration.
use crate::config::Config;
use prometheus::{
    Histogram, HistogramOpts, HistogramTimer, IntCounter, IntCounterVec, Registry,
    register_histogram_with_registry, register_int_counter_vec_with_registry,
    register_int_counter_with_registry,
};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

const RETIRED: [&str; 2] = ["_retired", "_retired"];

#[derive(Clone)]
pub(crate) struct PublishMetrics {
    pub(crate) retries: IntCounter,
    routes: Arc<Mutex<BTreeSet<[String; 2]>>>,
    pub(crate) storage_failed: IntCounter,
    notifications: IntCounterVec,
    notifications_failed: IntCounterVec,
    acknowledged: IntCounterVec,
    notification_latency: Histogram,
}

impl PublishMetrics {
    pub(super) fn new(registry: &Registry) -> Self {
        let notifications = register_int_counter_vec_with_registry!(
            "alertmanager_notifications_total",
            "Number of queue publications started.",
            &["team", "node"],
            registry
        )
        .unwrap();
        let notifications_failed = register_int_counter_vec_with_registry!(
            "alertmanager_notifications_failed_total",
            "Number of queue publications that failed or were cancelled.",
            &["team", "node"],
            registry
        )
        .unwrap();
        let acknowledged = register_int_counter_vec_with_registry!(
            "alertmanager_notifications_acknowledged_total",
            "Number of notifications accepted by the queue.",
            &["team", "node"],
            registry
        )
        .unwrap();
        let notification_latency = register_histogram_with_registry!(
            HistogramOpts::new(
                "alertmanager_notification_latency_seconds",
                "Duration of a queue publish attempt."
            ),
            registry
        )
        .unwrap();
        Self {
            retries: register_int_counter_with_registry!(
                "alertmanager_outbox_retries_total",
                "Repeat queue attempts during this process lifetime.",
                registry
            )
            .unwrap(),
            routes: Arc::default(),
            storage_failed: register_int_counter_with_registry!(
                "alertmanager_outbox_storage_failures_total",
                "Failed publisher reads or removals.",
                registry
            )
            .unwrap(),
            notifications,
            notifications_failed,
            acknowledged,
            notification_latency,
        }
    }

    pub(super) fn configure(&self, config: &Config) {
        let mut next = BTreeSet::new();
        config.visit_routes(&crate::team::TeamFilter::All, |scope, route| {
            next.insert([scope.name().to_owned(), route.name.clone()]);
        });
        let mut current = self.routes.lock().unwrap();
        for counter in [
            &self.notifications,
            &self.notifications_failed,
            &self.acknowledged,
        ] {
            counter.with_label_values(&RETIRED);
            for [team, node] in current.difference(&next) {
                counter
                    .remove_label_values(&[team, node])
                    .expect("registered route");
            }
            for [team, node] in next.difference(&current) {
                counter.with_label_values(&[team, node]);
            }
        }
        *current = next;
    }

    // Recheck on completion. An attempt can outlive its node, including
    // across a restart. Never recreate unbounded labels from outbox data.
    fn record(&self, counter: &IntCounterVec, route: &[String; 2]) {
        let current = self.routes.lock().unwrap();
        let labels = if current.contains(route) {
            [route[0].as_str(), route[1].as_str()]
        } else {
            RETIRED
        };
        counter.with_label_values(&labels).inc();
    }
}

/// Counts a started publication as failed if its future returns an error or is dropped.
pub(crate) struct Publication<'a> {
    metrics: &'a PublishMetrics,
    route: [String; 2],
    succeeded: bool,
    _timer: HistogramTimer,
}

impl<'a> Publication<'a> {
    pub(crate) fn start(
        metrics: &'a PublishMetrics,
        event: &crate::notification_event::Notification,
    ) -> Self {
        let route = [
            event
                .team
                .clone()
                .unwrap_or_else(|| crate::team::Scope::Shared.name().into()),
            event.node.clone(),
        ];
        metrics.record(&metrics.notifications, &route);
        Self {
            metrics,
            route,
            succeeded: false,
            _timer: metrics.notification_latency.start_timer(),
        }
    }

    pub(crate) fn succeed(mut self) {
        self.succeeded = true;
    }
}

impl Drop for Publication<'_> {
    fn drop(&mut self) {
        let counter = if self.succeeded {
            &self.metrics.acknowledged
        } else {
            &self.metrics.notifications_failed
        };
        self.metrics.record(counter, &self.route);
    }
}
