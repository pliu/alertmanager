//! The remote acknowledgement precedes the durable log write. Keep the latest
//! acknowledgement visible to subsequent flushes, including after cancellation
//! or a pipeline swap. A group has only one active flush across generations.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};

use super::Notifier;
use crate::dispatch::Flush;
use crate::{
    alerts::Fingerprint,
    store::{NotificationEntry, NotificationKey, next_updated_at},
    time::rfc3339_millis,
};

#[derive(Clone, Default)]
pub(crate) struct PendingWrites(Arc<Mutex<BTreeMap<NotificationKey, Arc<NotificationEntry>>>>);

impl PendingWrites {
    pub(crate) fn purge(&self, now: DateTime<Utc>) {
        self.0
            .lock()
            .unwrap()
            .retain(|_, entry| entry.expires_at > now);
    }

    fn get(&self, key: &NotificationKey) -> Option<Arc<NotificationEntry>> {
        self.0.lock().unwrap().get(key).cloned()
    }
}

pub(super) struct Update {
    pub firing: BTreeSet<Fingerprint>,
    pub unseen_until_ms: BTreeMap<Fingerprint, i64>,
    pub notified_at: DateTime<Utc>,
    pub destination: Option<[u8; 32]>,
}

impl Update {
    pub fn sent(
        flush: &Flush,
        old: Option<&NotificationEntry>,
        firing: BTreeSet<Fingerprint>,
        digest: [u8; 32],
    ) -> Self {
        let mut update = Self {
            firing,
            unseen_until_ms: BTreeMap::new(),
            notified_at: flush.now,
            destination: Some(digest),
        };
        if let Some(old) = old.filter(|e| e.destination.is_none_or(|dest| dest == digest)) {
            let missing = old.firing.difference(&update.firing).copied().collect();
            update.preserve_unseen(flush, old, missing);
        }
        update
    }

    pub fn retire(flush: &Flush, old: &NotificationEntry, firing: BTreeSet<Fingerprint>) -> Self {
        let mut update = Self {
            firing,
            unseen_until_ms: BTreeMap::new(),
            notified_at: old.notified_at,
            destination: old.destination,
        };
        // A muted resolution can be the first replay after a restart.
        update.preserve_unseen(flush, old, update.firing.clone());
        update
    }

    fn preserve_unseen(
        &mut self,
        flush: &Flush,
        old: &NotificationEntry,
        mut missing: BTreeSet<Fingerprint>,
    ) {
        if missing.is_empty() {
            return;
        }
        // The flush contains every observed member, including muted ones
        // and those omitted from the payload by max_alerts.
        for alert in &flush.alerts {
            missing.remove(&alert.labels.fingerprint());
        }
        for fp in missing {
            let until = old
                .unseen_until_ms
                .get(&fp)
                .copied()
                .unwrap_or_else(|| old.expires_at.timestamp_millis());
            if until > flush.now.timestamp_millis() {
                self.unseen_until_ms.insert(fp, until);
                self.firing.insert(fp);
            } else {
                self.firing.remove(&fp);
            }
        }
    }
}

impl Notifier {
    pub(super) fn history(
        &self,
        key: &NotificationKey,
        previous: Option<&str>,
    ) -> Option<Arc<NotificationEntry>> {
        self.pending
            .get(key)
            .or_else(|| self.store.notification(key))
            .or_else(|| {
                self.store.notification(&NotificationKey {
                    integration: previous?.to_owned(),
                    ..key.clone()
                })
            })
    }

    pub(super) async fn record(
        &self,
        key: &NotificationKey,
        update: Update,
        flush_now: DateTime<Utc>,
        retention: Duration,
    ) -> Result<Arc<NotificationEntry>, String> {
        let now = self.clock.now();
        let old = self
            .pending
            .get(key)
            .or_else(|| self.store.notification(key));
        let expires_at = TimeDelta::from_std(retention)
            .ok()
            .and_then(|duration| now.max(flush_now).checked_add_signed(duration))
            .unwrap_or(rfc3339_millis::MAX)
            .min(rfc3339_millis::MAX);
        let entry = Arc::new(NotificationEntry {
            key: key.clone(),
            destination: update.destination,
            firing: update.firing,
            unseen_until_ms: update.unseen_until_ms,
            notified_at: update.notified_at,
            updated_at: next_updated_at(now, old.map(|entry| entry.updated_at)),
            expires_at,
        });
        self.pending
            .0
            .lock()
            .unwrap()
            .insert(key.clone(), entry.clone());
        self.persist(&entry).await?;
        Ok(entry)
    }

    pub(super) async fn retry_pending(&self, key: &NotificationKey) -> Result<(), String> {
        if let Some(entry) = self.pending.get(key) {
            self.persist(&entry).await?;
        }
        Ok(())
    }

    async fn persist(&self, entry: &Arc<NotificationEntry>) -> Result<(), String> {
        let key = &entry.key;
        let result = self
            .store
            .write_notification((**entry).clone(), self.clock.now())
            .await;
        let reason = match result {
            Ok(false)
                if !self.store.notification(key).is_some_and(|stored| {
                    stored.updated_at >= crate::time::truncate_to_millis(entry.updated_at)
                        && stored.firing == entry.firing
                        && stored.unseen_until_ms == entry.unseen_until_ms
                        && stored.destination == entry.destination
                }) =>
            {
                "notification log write was rejected by the store"
            }
            Err(_) => "notification log write failed",
            Ok(_) => {
                let mut pending = self.pending.0.lock().unwrap();
                if pending
                    .get(key)
                    .is_some_and(|current| Arc::ptr_eq(current, entry))
                {
                    pending.remove(key);
                }
                return Ok(());
            }
        };
        tracing::error!(receiver = %key.receiver, reason, "Failed to record webhook notification");
        Err(reason.to_owned())
    }
}
