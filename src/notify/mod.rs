pub mod decision;
mod history;
mod message;

use std::{sync::Arc, time::Duration};

pub use crate::dispatch::FlushError;
use crate::{
    alerts::Alert,
    dispatch::{Flush, Flusher},
    notification::Notification,
    silences::Silences,
    store::{NotificationKey, NotificationLog},
    suppression::Evaluation,
    time::Clock,
};
use async_trait::async_trait;
pub use decision::{DecideInput, Decision, decide};
use history::Update;
use url::Url;

pub struct Notifier {
    metrics: crate::metrics::PublishMetrics,
    silences: Arc<Silences>,
    store: Arc<dyn NotificationLog>,
    clock: Arc<dyn Clock>,
    external_url: String,
    retention: Duration,
}

#[derive(Default)]
struct FlushAlerts {
    firing: Vec<Arc<Alert>>,
    resolved: Vec<Arc<Alert>>,
    muted_resolved: Vec<Arc<Alert>>,
}

fn normalize_external_url(url: &Url) -> String {
    use url::Position::{AfterPath, BeforePath};
    format!(
        "{}{}{}",
        &url[..BeforePath],
        url.path().trim_end_matches('/'),
        &url[AfterPath..]
    )
}

impl Notifier {
    pub(crate) fn build(
        silences: Arc<Silences>,
        store: Arc<dyn NotificationLog>,
        clock: Arc<dyn Clock>,
        external_url: Url,
        retention: Duration,
        metrics: crate::metrics::PublishMetrics,
    ) -> Self {
        Self {
            metrics,
            silences,
            store,
            clock,
            external_url: normalize_external_url(&external_url),
            retention,
        }
    }
    async fn classify(&self, flush: &Flush) -> FlushAlerts {
        let mut classified = FlushAlerts::default();
        let time_muted = !muted_by_time(&flush.route, flush.now).is_empty();
        if time_muted {
            classified.muted_resolved.extend(
                flush
                    .alerts
                    .iter()
                    .filter(|a| !a.is_firing(flush.now))
                    .cloned(),
            );
            return classified;
        }
        let evaluation = Evaluation::new(&self.silences, flush.now, flush.sources.clone()).await;
        for batch in flush.alerts.chunks(64) {
            for alert in batch {
                let muted = evaluation.suppressed(&alert.labels);
                match (alert.is_firing(flush.now), muted) {
                    (true, false) => classified.firing.push(alert.clone()),
                    (false, false) => classified.resolved.push(alert.clone()),
                    (false, true) => classified.muted_resolved.push(alert.clone()),
                    (true, true) => {}
                }
            }
            if batch.len() == 64 {
                tokio::task::yield_now().await;
            }
        }
        classified
    }

    async fn commit(&self, flush: &Flush) -> Result<(), String> {
        let alerts = self.classify(flush).await;
        let key = NotificationKey::for_group(flush.group_key.clone());
        let retention = self
            .retention
            .max(flush.route.repeat_interval.saturating_mul(2));
        // A cancelled firing can still commit on the blocking worker. A
        // skipped resolution has no compare-and-swap to detect a stale read.
        if !alerts.resolved.is_empty() || !alerts.muted_resolved.is_empty() {
            self.store.settle_notifications().await.map_err(|err| {
                self.metrics.commit_failed.inc();
                format!("notification recovery failed: {err}")
            })?;
        }
        let entry = self.store.notification(&key);
        let input = DecideInput {
            entry: entry.as_deref(),
            firing: &alerts.firing,
            resolved: &alerts.resolved,
            muted_resolved: &alerts.muted_resolved,
            repeat_interval: flush.route.repeat_interval,
            now: flush.now,
        };
        let (update, event) = match decide(input) {
            Decision::Skip => return Ok(()),
            Decision::RecordOnly { firing } => (
                Update::retire(
                    flush,
                    input.entry.expect("retirement requires history"),
                    firing,
                ),
                None,
            ),
            Decision::Send { alerts, firing } => (
                Update::sent(flush, input.entry, firing),
                Some(Notification::snapshot(flush, &alerts, &self.external_url)),
            ),
        };
        let next = update.entry(
            key,
            entry.as_deref(),
            self.clock.now(),
            flush.now,
            retention,
        );
        self.store
            .commit_notification(entry, next, event)
            .await
            .map_err(|err| {
                self.metrics.commit_failed.inc();
                format!("notification transaction failed: {err}")
            })
    }
}

#[async_trait]
impl Flusher for Notifier {
    async fn flush(&self, flush: Flush) -> Result<(), FlushError> {
        self.commit(&flush).await.map_err(FlushError)
    }
}

pub use crate::suppression::muted_by_time;

#[cfg(test)]
mod tests;
