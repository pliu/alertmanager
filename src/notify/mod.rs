pub mod decision;
mod delivery;
mod history;
pub(crate) use history::PendingWrites;
pub mod message;

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;

use crate::config::WebhookConfig;
use futures_util::future::join_all;
use history::Update;
use url::Url;

use crate::{
    alerts::Alert,
    config::Config,
    dispatch::{Flush, Flusher, QueueWait},
    inhibition::Inhibitor,
    metrics::Delivery,
    silences::Silences,
    store::{NotificationKey, NotificationLog},
    suppression::Suppression,
    time::Clock,
};

pub use crate::dispatch::FlushError;
pub use decision::{DecideInput, Decision, decide};

#[derive(Default)]
pub(crate) struct Runtime {
    pub pending: PendingWrites,
    pub metrics: Option<crate::metrics::DeliveryMetrics>,
}

pub struct Notifier {
    pending: PendingWrites,
    metrics: Option<crate::metrics::DeliveryMetrics>,
    config: Arc<Config>,
    lookups: tokio::sync::Semaphore,
    concurrency: tokio::sync::Semaphore,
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

fn webhook_external_url(url: &Url) -> String {
    use url::Position::{AfterPath, BeforePath};
    format!(
        "{}{}{}",
        &url[..BeforePath],
        url.path().trim_end_matches('/'),
        &url[AfterPath..]
    )
}

impl Notifier {
    pub fn new(
        config: Arc<Config>,
        silences: Arc<Silences>,
        inhibitor: Arc<Inhibitor>,
        store: Arc<dyn NotificationLog>,
        clock: Arc<dyn Clock>,
        external_url: Url,
        retention: Duration,
    ) -> Self {
        Self::build(
            config,
            Suppression {
                silences,
                inhibitor,
            },
            store,
            clock,
            external_url,
            retention,
            Runtime::default(),
        )
    }

    pub(crate) fn build(
        config: Arc<Config>,
        suppression: Suppression,
        store: Arc<dyn NotificationLog>,
        clock: Arc<dyn Clock>,
        external_url: Url,
        retention: Duration,
        runtime: Runtime,
    ) -> Self {
        let concurrency = tokio::sync::Semaphore::new(config.global.max_concurrent_webhooks);
        Self {
            pending: runtime.pending,
            metrics: runtime.metrics,
            lookups: tokio::sync::Semaphore::new(config.global.max_concurrent_webhooks),
            config,
            concurrency,
            suppression,
            store,
            clock,
            external_url: webhook_external_url(&external_url),
            retention,
        }
    }

    fn webhooks(&self, receiver: &str) -> &[Arc<WebhookConfig>] {
        self.config
            .receivers
            .get(receiver)
            .map_or(&[], |r| &r.webhooks)
    }

    pub(crate) fn has_new_targets(&self, previous: &Self, receiver: &str) -> bool {
        let old = previous.webhooks(receiver);
        self.webhooks(receiver).iter().any(|hook| {
            !old.iter()
                .any(|prior| prior.integration == hook.integration)
        })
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

    async fn flush_webhook(
        &self,
        flush: &Flush,
        alerts: &FlushAlerts,
        index: usize,
        webhook: &Arc<WebhookConfig>,
        queue: &QueueWait,
    ) -> Result<(), String> {
        let key = NotificationKey {
            group_key: flush.group_key.clone(),
            receiver: flush.route.receiver.clone(),
            integration: webhook.integration.clone(),
        };
        let retention = self
            .retention
            .max(flush.route.repeat_interval.saturating_mul(2));
        let entry = self.history(&key, webhook.previous_integration.as_deref());
        let mut input = DecideInput {
            entry: entry.as_deref(),
            firing: &alerts.firing,
            resolved: &alerts.resolved,
            muted_resolved: &alerts.muted_resolved,
            send_resolved: webhook.send_resolved,
            repeat_interval: flush.route.repeat_interval,
            now: flush.now,
        };
        let retired;
        if let Some(firing) = input.retirement() {
            let old = entry.as_ref().unwrap();
            retired = self
                .record(
                    &key,
                    Update::retire(flush, old, firing),
                    flush.now,
                    retention,
                )
                .await?;
            input.entry = Some(&retired);
        }
        if input.firing.is_empty() && matches!(decide(input), Decision::Skip) {
            return self.retry_pending(&key).await;
        }

        let mut delivery = None;
        let mut backoff = Duration::from_millis(500);
        loop {
            let attempt = self
                .attempt(flush, webhook, input, queue, &mut delivery)
                .await;
            match attempt {
                Ok(None) => {
                    self.retry_pending(&key).await?;
                    if let Some(delivery) = delivery {
                        delivery.succeed();
                    }
                    return Ok(());
                }
                Ok(Some(update)) => {
                    self.record(&key, update, flush.now, retention).await?;
                    if let Some(delivery) = delivery {
                        delivery.succeed();
                    }
                    return Ok(());
                }
                Err(failure) => {
                    tracing::warn!(receiver = %key.receiver, integration = %format_args!("webhook[{index}]"),
                        status = failure.status.map(|s| s.as_u16()), reason = %failure.reason,
                        retry = failure.retry, "Webhook delivery attempt failed");
                    if !failure.retry {
                        return Err(failure.reason);
                    }
                }
            }
            tokio::time::sleep(backoff.mul_f64(rand::random_range(0.8..=1.2))).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    }

    async fn permit(&self, queue: &QueueWait, receiver: &str) -> tokio::sync::SemaphorePermit<'_> {
        if let Ok(permit) = self.concurrency.try_acquire() {
            return permit;
        }
        let _timer = self.metrics.as_ref().map(|m| m.queue_timer(receiver));
        queue
            .measure(self.concurrency.acquire())
            .await
            .expect("delivery semaphore stays open")
    }

    async fn attempt(
        &self,
        flush: &Flush,
        webhook: &Arc<WebhookConfig>,
        input: DecideInput<'_>,
        queue: &QueueWait,
        delivery: &mut Option<Delivery>,
    ) -> Result<Option<Update>, delivery::AttemptFailure> {
        let receiver = &flush.route.receiver;
        let lookup = async || {
            webhook.url().await.inspect_err(|_| {
                if let Some(metrics) = &self.metrics {
                    metrics.lookup_errors.with_label_values(&[receiver]).inc();
                }
            })
        };
        // File-backed destinations can rotate during a queue wait. A bounded
        // pre-check lets steady-state groups skip without occupying send slots.
        if webhook.inline_url().is_none() && !input.firing.is_empty() {
            let _lookup = self
                .lookups
                .acquire()
                .await
                .expect("lookup semaphore stays open");
            let url = lookup().await?;
            if matches!(
                input.for_destination(delivery::destination(url.expose())),
                Decision::Skip
            ) {
                return Ok(None);
            }
        }
        let mut permit = if webhook.inline_url().is_none() {
            Some(self.permit(queue, receiver).await)
        } else {
            None
        };
        let url = lookup().await?;
        let digest = delivery::destination(url.expose());
        match input.for_destination(digest) {
            Decision::Send { alerts, firing } => {
                self.start_delivery(delivery, receiver);
                if permit.is_none() {
                    permit = Some(self.permit(queue, receiver).await);
                }
                let message = message::WebhookMessage::new(
                    flush,
                    &alerts,
                    &self.external_url,
                    webhook.max_alerts,
                );
                webhook.send(url, &message, delivery.as_ref()).await?;
                drop(permit);
                Ok(Some(Update::sent(flush, input.entry, firing, digest)))
            }
            Decision::RecordOnly { firing } => Ok(Some(Update::retire(
                flush,
                input.entry.expect("retirement requires history"),
                firing,
            ))),
            Decision::Skip => Ok(None),
        }
    }

    fn start_delivery(&self, delivery: &mut Option<Delivery>, receiver: &str) {
        if let Some(metrics) = &self.metrics {
            delivery.get_or_insert_with(|| Delivery::start(metrics, receiver));
        }
    }
}

#[async_trait]
impl Flusher for Notifier {
    async fn flush(&self, flush: Flush) -> Result<(), FlushError> {
        self.flush_tracked(flush, &QueueWait::default()).await
    }

    async fn flush_tracked(&self, flush: Flush, queue: &QueueWait) -> Result<(), FlushError> {
        let webhooks = self.webhooks(&flush.route.receiver);
        if webhooks.is_empty() {
            return Ok(());
        }

        let alerts = self.classify(&flush).await;
        let results =
            join_all(webhooks.iter().enumerate().map(|(index, webhook)| {
                self.flush_webhook(&flush, &alerts, index, webhook, queue)
            }))
            .await;
        let failures: Vec<_> = results
            .into_iter()
            .enumerate()
            .filter_map(|(index, result)| {
                result
                    .err()
                    .map(|reason| (format!("webhook[{index}]"), reason))
            })
            .collect();
        if failures.is_empty() {
            Ok(())
        } else {
            Err(FlushError { failures })
        }
    }
}

pub use crate::suppression::muted_by_time;

#[cfg(test)]
mod tests;
