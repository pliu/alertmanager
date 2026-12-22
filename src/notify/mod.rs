mod snapshot;
mod transition;

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use crate::{
    alerts::{Alert, Fingerprint},
    dispatch::{Flush, FlushError, FlushOutcome, Flusher},
    notification_event::Notification,
    silences::Silences,
    store::{NotificationEntry, NotificationLog, StoreError},
    suppression::Evaluation,
    time::Clock,
};
use async_trait::async_trait;
use transition::{Change, transition};
use url::Url;

pub(crate) struct Budget {
    pub value: usize,
    pub record: Option<usize>,
}

impl Budget {
    fn for_key(&self, key: &str) -> usize {
        self.record.map_or(self.value, |limit| {
            self.value.min(limit.saturating_sub(key.len()))
        })
    }
}

// Each group has a single flush loop. Hold the exact history and only the
// resolutions it owed across failed or cancelled writes and reloads.
struct Pending {
    history: Arc<NotificationEntry>,
    members: HashSet<Fingerprint>,
}

pub(crate) struct Notifier {
    pending: Mutex<HashMap<String, Pending>>,
    flushes: crate::metrics::FlushMetrics,
    silences: Arc<Silences>,
    store: Arc<dyn NotificationLog>,
    clock: Arc<dyn Clock>,
    external_url: String,
    retention: Duration,
    budget: Budget,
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
    muted_firing: Vec<Arc<Alert>>,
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
    // Only called between drain and activation. No old or new timer can
    // concurrently create or clear a retry. Release pins for removed groups.
    pub(crate) fn inherit_retries(&self, previous: &Self, retained: impl Fn(&str) -> bool) {
        let mut retries = std::mem::take(&mut *previous.pending.lock().unwrap());
        retries.retain(|key, _| retained(key));
        *self.pending.lock().unwrap() = retries;
    }

    pub(crate) fn build(
        silences: Arc<Silences>,
        store: Arc<dyn NotificationLog>,
        clock: Arc<dyn Clock>,
        external_url: Url,
        retention: Duration,
        flushes: crate::metrics::FlushMetrics,
        budget: Budget,
    ) -> Self {
        Self {
            pending: Mutex::default(),
            flushes,
            silences,
            store,
            clock,
            external_url: normalize_external_url(&external_url),
            retention,
            budget,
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
                    (true, true) => classified.muted_firing.push(alert.clone()),
                }
            }
            if batch.len() == 64 {
                tokio::task::yield_now().await;
            }
        }
        classified
    }

    async fn commit(&self, flush: &Flush) -> Result<FlushOutcome, String> {
        let alerts = self.classify(flush).await;
        // A previously cancelled write can win between the read and commit.
        // Re-evaluate once with the same pinned members and suppression state.
        let result = match self.attempt(flush, &alerts).await {
            Err(CommitError::Store(StoreError::StaleNotification)) => {
                self.attempt(flush, &alerts).await
            }
            result => result,
        }
        .map_err(|err| err.to_string());
        if result.is_ok() {
            self.pending.lock().unwrap().remove(&flush.group_key);
        }
        result
    }

    fn decide(
        &self,
        flush: &Flush,
        alerts: &FlushAlerts,
        entry: Option<&Arc<NotificationEntry>>,
    ) -> Option<Change> {
        let retry = entry.and_then(|old| {
            let pending = self.pending.lock().unwrap();
            pending
                .get(&flush.group_key)
                .filter(|p| Arc::ptr_eq(&p.history, old) || p.history == *old)
                .map(|p| p.members.clone())
        });
        transition(
            flush,
            alerts,
            entry.map(Arc::as_ref),
            self.clock.now(),
            self.retention,
            retry.as_ref(),
        )
    }

    async fn attempt(
        &self,
        flush: &Flush,
        alerts: &FlushAlerts,
    ) -> Result<FlushOutcome, CommitError> {
        let skipped = if alerts.firing.is_empty() && alerts.resolved.is_empty() {
            FlushOutcome::Suppressed
        } else {
            FlushOutcome::Skipped
        };
        let mut entry = self.store.notification(&flush.group_key);
        let mut action = self.decide(flush, alerts, entry.as_ref());
        // Writes compare history during commit. A skip needs its own check:
        // a cancelled flush may still be committing a firing or resolution.
        if action.is_none() {
            self.store.settle_notifications().await?;
            let settled = self.store.notification(&flush.group_key);
            if matches!((&entry, &settled), (Some(a), Some(b)) if Arc::ptr_eq(a, b)) {
                return Ok(skipped);
            }
            entry = settled;
            action = self.decide(flush, alerts, entry.as_ref());
        }
        let Some(Change {
            next,
            outgoing,
            owed,
        }) = action
        else {
            return Ok(skipped);
        };
        if !owed.is_empty() {
            self.pending.lock().unwrap().insert(
                flush.group_key.clone(),
                Pending {
                    history: entry
                        .as_ref()
                        .expect("owed resolutions require history")
                        .clone(),
                    members: owed,
                },
            );
        }
        let event = if outgoing.is_empty() {
            None
        } else {
            Some(Notification::snapshot(
                flush,
                outgoing,
                &self.external_url,
                self.budget.for_key(&flush.group_key),
            )?)
        };
        let outcome = match event.as_ref().map(|event| event.status) {
            Some(crate::notification_event::Status::Firing) => FlushOutcome::Firing,
            Some(crate::notification_event::Status::Resolved) => FlushOutcome::Resolved,
            None => FlushOutcome::HistoryOnly,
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
    fn started(&self, members: usize) {
        self.flushes.started(members);
    }

    fn finished(&self, outcome: FlushOutcome) {
        self.flushes.finished(outcome);
    }

    async fn try_flush(&self, flush: Flush) -> Result<FlushOutcome, FlushError> {
        self.commit(&flush).await.map_err(FlushError)
    }
}

#[cfg(test)]
mod tests;
