pub mod decision;
mod delivery;
pub mod message;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use delivery::Webhook;
use futures_util::future::join_all;
use url::Url;

use crate::{
    alerts::{Alert, Fingerprint},
    config::{Config, ConfigError, Problem},
    dispatch::{Flush, Flusher},
    inhibition::Inhibitor,
    metrics::Delivery,
    silences::Silences,
    store::{NotificationEntry, NotificationKey, NotificationLog, next_updated_at},
    suppression::Suppression,
    time::{Clock, rfc3339_millis},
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
    metrics: Option<crate::metrics::DeliveryMetrics>,
    config: Arc<Config>,
    webhooks: BTreeMap<String, Vec<Webhook>>,
    concurrency: tokio::sync::Semaphore,
    suppression: Suppression,
    store: Arc<dyn NotificationLog>,
    clock: Arc<dyn Clock>,
    external_url: String,
    retention: Duration,
}

enum Outcome {
    Skip,
    Retire(BTreeSet<Fingerprint>),
    Sent(BTreeSet<Fingerprint>, [u8; 32]),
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
            metrics,
            config,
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
            let webhooks = settings
                .webhooks
                .iter()
                .enumerate()
                .map(|(index, webhook)| {
                    Webhook::new(webhook).map_err(|reason| NotifyError {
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

    async fn classify(&self, flush: &Flush) -> FlushAlerts {
        let mut classified = FlushAlerts::default();
        let time_muted = !muted_by_time(&self.config, &flush.route, flush.now).is_empty();
        let evaluation = self.suppression.at(flush.now).await;
        for batch in flush.alerts.chunks(64) {
            for alert in batch {
                let muted = time_muted || evaluation.suppressed(&alert.labels);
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
    ) -> Result<(), String> {
        let key = NotificationKey {
            group_key: flush.group_key.clone(),
            receiver: flush.route.receiver.clone(),
            integration: format!("webhook[{index}]"),
        };
        let entry = self.store.notification(&key);
        let input = DecideInput {
            entry: entry.as_deref(),
            firing: &alerts.firing,
            resolved: &alerts.resolved,
            muted_resolved: &alerts.muted_resolved,
            send_resolved: webhook.config.send_resolved,
            repeat_interval: flush.route.repeat_interval,
            now: flush.now,
        };
        let mut delivery = None;
        let mut backoff = Duration::from_millis(500);
        let (firing, notified_at, destination) = loop {
            let attempt = self.attempt(flush, input, webhook, &mut delivery).await;
            match attempt {
                Ok(Outcome::Skip) => return Ok(()),
                Ok(Outcome::Retire(firing)) => {
                    // A previous failed delivery may have become ineligible on rotation.
                    drop(delivery.take());
                    let old = entry.as_ref().expect("record requires history");
                    break (firing, old.notified_at, old.destination);
                }
                Ok(Outcome::Sent(firing, digest)) => break (firing, flush.now, Some(digest)),
                Err(failure) => {
                    tracing::warn!(receiver = %key.receiver, integration = %key.integration,
                        status = failure.status.map(|s| s.as_u16()), reason = %failure.reason,
                        retry = failure.retry, "Webhook delivery attempt failed");
                    if !failure.retry {
                        return Err(failure.reason);
                    }
                }
            }
            tokio::time::sleep(backoff.mul_f64(rand::random_range(0.8..=1.2))).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
        };
        let retention = self
            .retention
            .max(flush.route.repeat_interval.saturating_mul(2));
        self.record(key, firing, notified_at, flush.now, retention, destination)
            .await?;
        if let Some(delivery) = delivery {
            delivery.succeed();
        }
        Ok(())
    }

    async fn attempt(
        &self,
        flush: &Flush,
        input: DecideInput<'_>,
        webhook: &Webhook,
        delivery: &mut Option<Delivery>,
    ) -> Result<Outcome, delivery::AttemptFailure> {
        let mut start = || {
            if let Some(metrics) = &self.metrics {
                delivery.get_or_insert_with(|| Delivery::start(metrics, &flush.route.receiver));
            }
        };
        // The permit covers one attempt, including file reads, and never backoff.
        let _permit;
        let (decision, destination) = if input.needs_destination() {
            _permit = self
                .concurrency
                .acquire()
                .await
                .expect("delivery semaphore stays open");
            let url = webhook.url().await.inspect_err(|_| start())?;
            let digest = delivery::destination(url.expose());
            (input.for_destination(digest), Some((url, digest)))
        } else {
            (decide(input), None)
        };
        match decision {
            Decision::Skip => Ok(Outcome::Skip),
            Decision::RecordOnly { firing } => Ok(Outcome::Retire(firing)),
            Decision::Send { alerts, firing } => {
                let (url, digest) = destination.expect("a send requires a destination");
                let message = message::WebhookMessage::new(
                    flush,
                    &alerts,
                    &self.external_url,
                    webhook.config.max_alerts,
                );
                start();
                webhook.send(url, &message, delivery.as_ref()).await?;
                Ok(Outcome::Sent(firing, digest))
            }
        }
    }

    async fn record(
        &self,
        key: NotificationKey,
        firing: BTreeSet<Fingerprint>,
        notified_at: DateTime<Utc>,
        flush_now: DateTime<Utc>,
        retention: Duration,
        destination: Option<[u8; 32]>,
    ) -> Result<(), String> {
        let now = self.clock.now();
        let old = self.store.notification(&key);
        let expires_at = TimeDelta::from_std(retention)
            .ok()
            .and_then(|duration| flush_now.checked_add_signed(duration))
            .unwrap_or(rfc3339_millis::MAX)
            .min(rfc3339_millis::MAX);
        let entry = NotificationEntry {
            key: key.clone(),
            destination,
            firing,
            notified_at,
            updated_at: next_updated_at(now, old.map(|entry| entry.updated_at)),
            expires_at,
        };
        let reason = match self.store.write_notification(entry, now).await {
            Ok(true) => return Ok(()),
            Ok(false) => "notification log write was rejected by the store",
            Err(_) => "notification log write failed",
        };
        tracing::error!(receiver = %key.receiver, integration = %key.integration, reason,
            "Failed to record webhook notification");
        Err(reason.to_owned())
    }
}

#[async_trait]
impl Flusher for Notifier {
    async fn flush(&self, flush: Flush) -> Result<(), FlushError> {
        let Some(webhooks) = self.webhooks.get(&flush.route.receiver) else {
            return Ok(());
        };
        if webhooks.is_empty() {
            return Ok(());
        }

        let alerts = self.classify(&flush).await;
        let results = join_all(
            webhooks
                .iter()
                .enumerate()
                .map(|(index, webhook)| self.flush_webhook(&flush, &alerts, index, webhook)),
        )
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
