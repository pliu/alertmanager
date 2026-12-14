pub mod decision;
mod delivery;
mod history;
pub(crate) use history::PendingWrites;
pub mod message;

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use async_trait::async_trait;

use delivery::Webhook;
use futures_util::future::join_all;
use history::Update;
use url::Url;

use crate::{
    alerts::Alert,
    config::{Config, ConfigError, Problem},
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

#[derive(Debug, thiserror::Error)]
#[error("receiver {receiver:?} webhook[{index}]: {reason}")]
pub struct NotifyError {
    pub receiver: String,
    pub index: usize,
    pub reason: String,
}

pub struct Notifier {
    pub(crate) pending: PendingWrites,
    metrics: Option<crate::metrics::DeliveryMetrics>,
    webhooks: BTreeMap<String, Vec<Webhook>>,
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
    ) -> Result<Self, NotifyError> {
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
            None,
        )
    }

    pub(crate) fn build(
        config: Arc<Config>,
        suppression: Suppression,
        store: Arc<dyn NotificationLog>,
        clock: Arc<dyn Clock>,
        external_url: Url,
        retention: Duration,
        metrics: Option<crate::metrics::DeliveryMetrics>,
    ) -> Result<Self, NotifyError> {
        let clients = Self::build_clients(&config)?;
        let concurrency = tokio::sync::Semaphore::new(config.global.max_concurrent_webhooks);
        Ok(Self {
            pending: Default::default(),
            metrics,
            webhooks: clients,
            concurrency,
            suppression,
            store,
            clock,
            external_url: webhook_external_url(&external_url),
            retention,
        })
    }

    pub fn validate_clients(config: &Config) -> Result<(), NotifyError> {
        Self::build_clients(config).map(drop)
    }

    fn build_clients(config: &Config) -> Result<BTreeMap<String, Vec<Webhook>>, NotifyError> {
        let mut clients = BTreeMap::new();
        for (receiver, settings) in &config.receivers {
            let mut occurrences = BTreeMap::<_, usize>::new();
            let webhooks = settings
                .webhooks
                .iter()
                .enumerate()
                .map(|(index, webhook)| {
                    let digest = webhook.source_digest();
                    let ordinal = occurrences.entry(digest).or_default();
                    let id = format!(
                        "webhook/{}/{ordinal}",
                        digest
                            .iter()
                            .map(|b| format!("{b:02x}"))
                            .collect::<String>()
                    );
                    *ordinal += 1;
                    Webhook::new(webhook, id).map_err(|reason| NotifyError {
                        receiver: receiver.clone(),
                        index,
                        reason,
                    })
                })
                .collect::<Result<_, _>>()?;
            clients.insert(receiver.clone(), webhooks);
        }
        Ok(clients)
    }

    pub(crate) fn has_new_targets(&self, previous: &Self, receiver: &str) -> bool {
        let old = previous
            .webhooks
            .get(receiver)
            .map(Vec::as_slice)
            .unwrap_or_default();
        self.webhooks.get(receiver).is_some_and(|new| {
            new.iter().any(|hook| {
                !old.iter()
                    .any(|prior| prior.integration == hook.integration)
            })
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
        webhook: &Webhook,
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
        let entry = self.history(&key, index, webhook);
        let mut input = DecideInput {
            entry: entry.as_deref(),
            firing: &alerts.firing,
            resolved: &alerts.resolved,
            muted_resolved: &alerts.muted_resolved,
            send_resolved: webhook.config.send_resolved,
            repeat_interval: flush.route.repeat_interval,
            now: flush.now,
        };
        let retired;
        if let Some(firing) = input.retirement() {
            let old = entry.as_ref().unwrap();
            retired = self
                .record(&key, Update::retire(old, firing), flush.now, retention)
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
                Ok(None) => return self.retry_pending(&key).await,
                Ok(Some(update)) => {
                    self.record(&key, update, flush.now, retention).await?;
                    if let Some(delivery) = delivery {
                        delivery.succeed();
                    }
                    return Ok(());
                }
                Err(failure) => {
                    self.start_delivery(&mut delivery, &key.receiver);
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
        webhook: &Webhook,
        input: DecideInput<'_>,
        queue: &QueueWait,
        delivery: &mut Option<Delivery>,
    ) -> Result<Option<Update>, delivery::AttemptFailure> {
        // Resolve rotating files only after queueing so we never dispatch to a
        // destination read before a long wait. Inline dedup needs no permit.
        let receiver = &flush.route.receiver;
        let mut permit = if webhook.config.inline_url().is_none() {
            Some(self.permit(queue, receiver).await)
        } else {
            None
        };
        let url = webhook.url().await?;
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
                    webhook.config.max_alerts,
                );
                webhook.send(url, &message, delivery.as_ref()).await?;
                drop(permit);
                Ok(Some(Update {
                    firing,
                    notified_at: flush.now,
                    destination: Some(digest),
                }))
            }
            Decision::RecordOnly { firing } => {
                drop(delivery.take());
                Ok(Some(Update::retire(
                    input.entry.expect("retirement requires history"),
                    firing,
                )))
            }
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
        let Some(webhooks) = self.webhooks.get(&flush.route.receiver) else {
            return Ok(());
        };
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

impl From<NotifyError> for ConfigError {
    fn from(error: NotifyError) -> Self {
        Problem {
            path: format!(
                "receivers[{:?}].webhook_configs[{}]",
                error.receiver, error.index
            ),
            message: error.reason,
        }
        .into()
    }
}

#[cfg(test)]
mod tests;
