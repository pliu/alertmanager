pub mod decision;
mod history;
mod message;
pub(crate) use history::PendingWrites;

use std::{sync::Arc, time::Duration};

pub use crate::dispatch::FlushError;
use crate::{
    alerts::Alert,
    dispatch::{Flush, Flusher},
    metrics::Publication,
    queue::{Notification, NotificationQueue},
    store::{NotificationKey, NotificationLog},
    suppression::Suppression,
    time::Clock,
};
use async_trait::async_trait;
pub use decision::{DecideInput, Decision, decide};
use history::Update;
use url::Url;

pub(crate) struct Runtime {
    pub pending: PendingWrites,
    pub metrics: crate::metrics::PublishMetrics,
}

pub struct Notifier {
    pending: PendingWrites,
    metrics: crate::metrics::PublishMetrics,
    queue: Arc<dyn NotificationQueue>,
    suppression: Suppression,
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
        queue: Arc<dyn NotificationQueue>,
        suppression: Suppression,
        store: Arc<dyn NotificationLog>,
        clock: Arc<dyn Clock>,
        external_url: Url,
        retention: Duration,
        runtime: Runtime,
    ) -> Self {
        Self {
            pending: runtime.pending,
            metrics: runtime.metrics,
            queue,
            suppression,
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
        let evaluation = self.suppression.at(flush.now).await;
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

    async fn publish(&self, flush: &Flush) -> Result<(), String> {
        let alerts = self.classify(flush).await;
        let key = NotificationKey::for_group(flush.group_key.clone());
        let retention = self
            .retention
            .max(flush.route.repeat_interval.saturating_mul(2));
        let entry = self.latest(&key);
        let input = DecideInput {
            entry: entry.as_deref(),
            firing: &alerts.firing,
            resolved: &alerts.resolved,
            muted_resolved: &alerts.muted_resolved,
            repeat_interval: flush.route.repeat_interval,
            now: flush.now,
        };
        let update = match decide(input) {
            Decision::Skip => return self.retry_pending(&key).await,
            Decision::RecordOnly { firing } => Update::retire(
                flush,
                input.entry.expect("retirement requires history"),
                firing,
            ),
            Decision::Send { alerts, firing } => {
                // A failed publication must not resurrect muted resolutions.
                if let Some(remaining) = input.retirement() {
                    let old = input.entry.expect("retirement requires history");
                    self.record(
                        &key,
                        Update::retire(flush, old, remaining),
                        flush.now,
                        retention,
                    )
                    .await?;
                }
                let event = Arc::new(Notification::snapshot(flush, &alerts, &self.external_url));
                let publication = Publication::start(&self.metrics, &flush.route);
                self.queue
                    .publish(event)
                    .await
                    .map_err(|err| err.to_string())?;
                publication.succeed();
                Update::sent(flush, input.entry, firing)
            }
        };
        self.record(&key, update, flush.now, retention).await
    }
}

#[async_trait]
impl Flusher for Notifier {
    async fn flush(&self, flush: Flush) -> Result<(), FlushError> {
        self.publish(&flush).await.map_err(FlushError)
    }
}

pub use crate::suppression::muted_by_time;

#[cfg(test)]
mod tests;
