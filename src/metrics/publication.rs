//! Keep live queue attribution bounded by the current routing configuration.
use crate::config::Config;
use crate::queue::PublishError;
use prometheus::{
    Histogram, HistogramOpts, HistogramTimer, IntCounter, Registry,
    proto::{Counter, LabelPair, Metric, MetricFamily, MetricType},
    register_histogram_with_registry, register_int_counter_with_registry,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

type Route = [String; 2];

#[derive(Default, Clone, Copy)]
struct Counts {
    started: u64,
    failed: u64,
    too_large: u64,
    truncated: u64,
    omitted: u64,
    acknowledged: u64,
}

#[derive(Default)]
struct Routes {
    active: BTreeMap<Route, Counts>,
    retired: Counts,
}

#[derive(Clone, Default)]
pub(super) struct RouteMetrics(Arc<Mutex<Routes>>);

impl RouteMetrics {
    fn record(&self, route: &Route, increment: impl FnOnce(&mut Counts)) {
        let mut routes = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let Routes { active, retired } = &mut *routes;
        increment(active.get_mut(route).unwrap_or(retired));
    }

    pub(super) fn truncated(&self, route: &crate::config::RouteConfig, omitted: usize) {
        let key = [route.scope().name().to_owned(), route.name.clone()];
        self.record(&key, |c| {
            c.truncated += 1;
            c.omitted += omitted as u64;
        });
    }
}

#[derive(Clone)]
pub(crate) struct PublishMetrics {
    pub(crate) retries: IntCounter,
    pub(super) routes: RouteMetrics,
    pub(crate) storage_failed: IntCounter,
    notification_latency: Histogram,
}

impl PublishMetrics {
    pub(super) fn new(registry: &Registry) -> Self {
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
            routes: RouteMetrics::default(),
            storage_failed: register_int_counter_with_registry!(
                "alertmanager_outbox_storage_failures_total",
                "Failed publisher reads or removals.",
                registry
            )
            .unwrap(),
            notification_latency,
        }
    }
}

impl RouteMetrics {
    pub(super) fn configure(&self, config: &Config) {
        let mut routes = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let mut next = BTreeMap::new();
        config.visit_routes(&crate::team::TeamFilter::All, |scope, route| {
            let key = [scope.name().to_owned(), route.name.clone()];
            let counts = routes.active.get(&key).copied().unwrap_or_default();
            next.insert(key, counts);
        });
        routes.active = next;
    }

    // prometheus 0.14 hashes consecutive label values without a separator.
    // Keep tuple keys all the way to the exposition boundary.
    pub(super) fn collect(&self, families: &mut Vec<MetricFamily>) {
        let counts = {
            let routes = self.0.lock().unwrap_or_else(|e| e.into_inner());
            let mut counts = routes.active.clone();
            counts.insert(["_retired".into(), "_retired".into()], routes.retired);
            counts
        };
        let mut append = |name: &str, help: &str, value: fn(&Counts) -> u64| {
            let mut family = MetricFamily::default();
            family.set_name(name.into());
            family.set_help(help.into());
            family.set_field_type(MetricType::COUNTER);
            for ([team, node], count) in &counts {
                let mut metric = Metric::default();
                let mut counter = Counter::default();
                counter.set_value(value(count) as f64);
                metric.set_counter(counter);
                metric.set_label(vec![label("node", node), label("team", team)]);
                family.mut_metric().push(metric);
            }
            families.push(family);
        };
        append(
            "alertmanager_notifications_total",
            "Number of queue publications started.",
            |c| c.started,
        );
        append(
            "alertmanager_notifications_failed_total",
            "Number of queue publications that failed or were cancelled.",
            |c| c.failed,
        );
        append(
            "alertmanager_notifications_too_large_total",
            "Queue publish attempts rejected for exceeding a record or batch size limit.",
            |c| c.too_large,
        );
        append(
            "alertmanager_notifications_truncated_total",
            "Committed notifications with alert details omitted by the byte budget.",
            |c| c.truncated,
        );
        append(
            "alertmanager_notification_alerts_truncated_total",
            "Alert details omitted from committed notifications by the byte budget.",
            |c| c.omitted,
        );
        append(
            "alertmanager_notifications_acknowledged_total",
            "Number of notifications accepted by the queue.",
            |c| c.acknowledged,
        );
    }
}

fn label(name: &str, value: &str) -> LabelPair {
    let mut label = LabelPair::default();
    label.set_name(name.into());
    label.set_value(value.into());
    label
}

/// Counts a started publication as failed if its future returns an error or is dropped.
pub(crate) struct Publication<'a> {
    metrics: &'a PublishMetrics,
    route: [String; 2],
    result: Result<(), PublishError>,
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
        metrics.routes.record(&route, |c| c.started += 1);
        Self {
            metrics,
            route,
            result: Err(PublishError::Unknown),
            _timer: metrics.notification_latency.start_timer(),
        }
    }

    pub(crate) fn finish(mut self, result: Result<(), PublishError>) {
        self.result = result;
    }
}

impl Drop for Publication<'_> {
    fn drop(&mut self) {
        self.metrics.routes.record(&self.route, |c| {
            if let Err(error) = self.result {
                c.failed += 1;
                if error == PublishError::TooLarge {
                    c.too_large += 1;
                }
            } else {
                c.acknowledged += 1;
            }
        });
    }
}
