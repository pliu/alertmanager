mod decision;
mod history;
mod snapshot;

use std::{sync::Arc, time::Duration};

use crate::{
    alerts::{Alert, Fingerprint},
    dispatch::{Flush, FlushError, Flusher},
    notification_event::Notification,
    silences::Silences,
    store::{NotificationLog, StoreError},
    suppression::Evaluation,
    time::Clock,
};
use async_trait::async_trait;
use decision::{DecideInput, Decision, decide};
use history::Update;
use url::Url;

pub(crate) struct Notifier {
    flushes: crate::metrics::FlushMetrics,
    silences: Arc<Silences>,
    store: Arc<dyn NotificationLog>,
    clock: Arc<dyn Clock>,
    external_url: String,
    retention: Duration,
    max_notification_bytes: usize,
}

#[derive(Debug, thiserror::Error)]
enum CommitError {
    #[error("notification transaction failed: {0}")]
    Store(#[from] StoreError),
    #[error(transparent)]
    Snapshot(#[from] snapshot::SnapshotError),
}

#[derive(Default)]
struct FlushAlerts {
    firing: Vec<Arc<Alert>>,
    resolved: Vec<Arc<Alert>>,
    muted_resolved: Vec<Arc<Alert>>,
    muted_firing: Vec<Fingerprint>,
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
        flushes: crate::metrics::FlushMetrics,
        max_notification_bytes: usize,
    ) -> Self {
        Self {
            flushes,
            silences,
            store,
            clock,
            external_url: normalize_external_url(&external_url),
            retention,
            max_notification_bytes,
        }
    }
    async fn classify(&self, flush: &Flush) -> FlushAlerts {
        let mut classified = FlushAlerts::default();
        let time_muted = !flush.route.muted_by_time(flush.now).is_empty();
        let evaluation = if time_muted {
            None
        } else {
            Some(Evaluation::new(&self.silences, flush.now, flush.sources.clone()).await)
        };
        let team = flush.route.scope();
        for batch in flush.alerts.chunks(64) {
            for alert in batch {
                let muted = evaluation
                    .as_ref()
                    .is_none_or(|e| e.suppressed(&alert.labels, &team));
                match (alert.is_firing(flush.now), muted) {
                    (true, false) => classified.firing.push(alert.clone()),
                    (false, false) => classified.resolved.push(alert.clone()),
                    (false, true) => classified.muted_resolved.push(alert.clone()),
                    (true, true) => classified.muted_firing.push(alert.labels.fingerprint()),
                }
            }
            if batch.len() == 64 {
                tokio::task::yield_now().await;
            }
        }
        classified
    }

    async fn commit(&self, flush: &Flush) -> Result<&'static str, String> {
        let alerts = self.classify(flush).await;
        // A previously cancelled write can win between the read and commit.
        // Re-evaluate once with the same pinned members and suppression state.
        match self.attempt(flush, &alerts).await {
            Err(CommitError::Store(StoreError::StaleNotification)) => {
                self.attempt(flush, &alerts).await
            }
            result => result,
        }
        .map_err(|err| err.to_string())
    }

    async fn attempt(
        &self,
        flush: &Flush,
        alerts: &FlushAlerts,
    ) -> Result<&'static str, CommitError> {
        let skipped = if alerts.firing.is_empty() && alerts.resolved.is_empty() {
            "suppressed"
        } else {
            "skipped"
        };
        let mut entry = self.store.notification(&flush.group_key);
        let mut action = history::transition(flush, alerts, entry.as_deref());
        // Writes compare history during commit. A skip needs its own check:
        // a cancelled flush may still be committing a firing or resolution.
        if matches!(action, Decision::Skip) {
            self.store.settle_notifications().await?;
            let settled = self.store.notification(&flush.group_key);
            if matches!((&entry, &settled), (Some(a), Some(b)) if Arc::ptr_eq(a, b)) {
                return Ok(skipped);
            }
            entry = settled;
            action = history::transition(flush, alerts, entry.as_deref());
        }
        let (update, event) = match action {
            Decision::Skip => return Ok(skipped),
            Decision::RecordOnly { retained } => (
                Update::record_only(
                    flush,
                    entry
                        .as_deref()
                        .expect("record-only decisions require history"),
                    retained,
                ),
                None,
            ),
            Decision::Send {
                alerts: outgoing,
                published,
            } => (
                Update::sent(flush, entry.as_deref(), published, &alerts.muted_firing),
                Some(Notification::snapshot(
                    flush,
                    &outgoing,
                    &self.external_url,
                    entry.as_deref(),
                    self.max_notification_bytes,
                )?),
            ),
        };
        let next = update.entry(
            flush.group_key.clone(),
            entry.as_deref(),
            self.clock.now(),
            flush.now,
            history::retention(flush, self.retention),
        );
        let outcome = match event.as_ref().map(|event| event.status) {
            Some(crate::notification_event::Status::Firing) => "firing",
            Some(crate::notification_event::Status::Resolved) => "resolved",
            None => "history_only",
        };
        let omitted = event.as_ref().map_or(0, |event| event.truncated_alerts);
        self.store.commit_notification(entry, next, event).await?;
        if omitted > 0 {
            self.flushes.truncated(&flush.route, omitted);
        }
        Ok(outcome)
    }
}

#[async_trait]
impl Flusher for Notifier {
    fn observe(&self, members: usize) -> Option<crate::metrics::FlushObservation<'_>> {
        Some(self.flushes.start(members))
    }

    async fn try_flush(&self, flush: Flush) -> Result<&'static str, FlushError> {
        self.commit(&flush).await.map_err(FlushError)
    }
}

#[cfg(test)]
mod tests;
