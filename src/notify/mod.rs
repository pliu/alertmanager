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
use futures_util::future::join_all;
use reqwest::Client;
use url::Url;

use crate::{
    alerts::{Alert, Fingerprint, LabelSet},
    config::{Config, Receiver},
    dispatch::{Flush, Flusher, Route},
    inhibition::Inhibitor,
    metrics::Delivery,
    silences::Silences,
    store::{NotificationEntry, NotificationKey, Record, StateStore, next_updated_at},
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
    pub(crate) metrics: Option<Arc<crate::metrics::Metrics>>,
    config: Arc<Config>,
    clients: BTreeMap<String, Vec<Client>>,
    concurrency: tokio::sync::Semaphore,
    silences: Arc<Silences>,
    inhibitor: Arc<Inhibitor>,
    store: Arc<dyn StateStore>,
    clock: Arc<dyn Clock>,
    external_url: Url,
    retention: Duration,
}

#[derive(Default)]
struct FlushAlerts {
    firing: Vec<Arc<Alert>>,
    resolved: Vec<Arc<Alert>>,
    muted_resolved: Vec<Arc<Alert>>,
}

impl Notifier {
    pub fn new(
        config: Arc<Config>,
        silences: Arc<Silences>,
        inhibitor: Arc<Inhibitor>,
        store: Arc<dyn StateStore>,
        clock: Arc<dyn Clock>,
        external_url: Url,
        retention: Duration,
    ) -> Result<Self, NotifyError> {
        let clients = Self::build_clients(&config)?;
        let concurrency = tokio::sync::Semaphore::new(config.max_concurrent_webhooks);
        Ok(Self {
            metrics: None,
            config,
            clients,
            concurrency,
            silences,
            inhibitor,
            store,
            clock,
            external_url,
            retention,
        })
    }

    pub fn validate_clients(config: &Config) -> Result<(), NotifyError> {
        Self::build_clients(config).map(drop)
    }

    fn build_clients(config: &Config) -> Result<BTreeMap<String, Vec<Client>>, NotifyError> {
        let mut clients = BTreeMap::new();
        for (receiver, settings) in &config.receivers {
            let webhooks = settings
                .webhooks
                .iter()
                .enumerate()
                .map(|(index, webhook)| {
                    delivery::client(webhook).map_err(|error| NotifyError {
                        receiver: receiver.clone(),
                        index,
                        reason: error.without_url().to_string(),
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
        for batch in flush.alerts.chunks(64) {
            for alert in batch {
                let muted = time_muted
                    || is_suppressed(&self.silences, &self.inhibitor, &alert.labels, flush.now);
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
        receiver: &Arc<Receiver>,
        index: usize,
        client: &Client,
    ) -> Result<(), String> {
        let key = NotificationKey {
            group_key: flush.group_key.clone(),
            receiver: flush.route.receiver.clone(),
            integration: format!("webhook[{index}]"),
        };
        let entry = self.store.notification(&key);
        let webhook = &receiver.webhooks[index];
        // The receiver name and index can stay the same when its URL changes.
        // A file may also rotate between flushes without a configuration reload.
        let entry = match entry {
            Some(entry) if entry.destination.is_some() => {
                let digest = if let Some(url) = webhook.inline_url() {
                    Some(delivery::destination(url))
                } else {
                    let receiver = receiver.clone();
                    tokio::task::spawn_blocking(move || {
                        receiver.webhooks[index]
                            .read_url()
                            .ok()
                            .map(|url| delivery::destination(url.expose()))
                    })
                    .await
                    .map_err(|_| "cannot read webhook destination")?
                };
                if digest.is_none() && alerts.firing.is_empty() {
                    return Err("cannot verify webhook destination".into());
                }
                (digest == entry.destination).then_some(entry)
            }
            // Older records still identify which resolutions are due.
            legacy => legacy,
        };
        let (firing, notified_at, destination, delivery) = match decide(DecideInput {
            entry: entry.as_deref(),
            firing: &alerts.firing,
            resolved: &alerts.resolved,
            muted_resolved: &alerts.muted_resolved,
            send_resolved: webhook.send_resolved,
            repeat_interval: flush.route.repeat_interval,
            now: flush.now,
        }) {
            Decision::Skip => return Ok(()),
            Decision::RecordOnly { firing } => {
                let entry = entry.expect("RecordOnly requires an existing entry");
                (firing, entry.notified_at, entry.destination, None)
            }
            Decision::Send { alerts, firing } => {
                let message = message::WebhookMessage::new(
                    flush,
                    &alerts,
                    self.external_url.as_str(),
                    webhook.max_alerts,
                );
                let delivery = self
                    .metrics
                    .as_ref()
                    .map(|m| Delivery::start(m, &key.receiver));
                let destination = delivery::send(
                    client,
                    receiver,
                    index,
                    &key,
                    &message,
                    &self.concurrency,
                    delivery.as_ref(),
                )
                .await?;
                (firing, flush.now, Some(destination), delivery)
            }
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
        let reason = match self.store.merge(Record::Notification(entry), now).await {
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
        let Some(receiver) = self.config.receivers.get(&flush.route.receiver) else {
            return Ok(());
        };
        let clients = &self.clients[&flush.route.receiver];
        if clients.is_empty() {
            return Ok(());
        }

        let alerts = self.classify(&flush).await;
        let results =
            join_all(clients.iter().enumerate().map(|(index, client)| {
                self.flush_webhook(&flush, &alerts, receiver, index, client)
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

pub(crate) fn is_suppressed(
    silences: &Silences,
    inhibitor: &Inhibitor,
    labels: &LabelSet,
    now: DateTime<Utc>,
) -> bool {
    !silences.silenced_by(labels, now).is_empty() || inhibitor.inhibited_by(labels, now).is_some()
}

/// Names of the intervals that mute this route now.
pub fn muted_by_time(config: &Config, route: &Route, now: DateTime<Utc>) -> Vec<String> {
    let contains_now = |name: &String| {
        config
            .time_intervals
            .get(name)
            .is_some_and(|interval| interval.contains(now))
    };
    let mut muted: Vec<_> = route
        .mute_time_intervals
        .iter()
        .filter(|name| contains_now(name))
        .cloned()
        .collect();
    if !route.active_time_intervals.iter().any(contains_now) {
        muted.extend(route.active_time_intervals.iter().cloned());
    }
    muted
}

#[cfg(test)]
mod tests;
