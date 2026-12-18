//! Build the history update that commits alongside a notification.
use crate::{
    alerts::Fingerprint,
    dispatch::Flush,
    dispatch::ResolutionHistory,
    store::{NotificationEntry, NotificationKey, NotificationLog, StoreError, next_updated_at},
    time::rfc3339_millis,
};
use chrono::{DateTime, TimeDelta, Utc};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

#[async_trait::async_trait]
impl<T: NotificationLog + ?Sized> ResolutionHistory for T {
    type Error = StoreError;

    async fn settle(&self) -> Result<(), StoreError> {
        self.settle_notifications().await
    }

    fn owes(&self, key: &str, member: Fingerprint, now: DateTime<Utc>) -> bool {
        self.notification(&NotificationKey::for_group(key.to_owned()))
            .is_some_and(|entry| entry.knows(member, now))
    }
}

pub(super) struct Update {
    pub firing: BTreeSet<Fingerprint>,
    pub muted: BTreeSet<Fingerprint>,
    pub unseen_until_ms: BTreeMap<Fingerprint, i64>,
    pub notified_at: DateTime<Utc>,
}

impl Update {
    pub fn sent(
        flush: &Flush,
        old: Option<&NotificationEntry>,
        firing: BTreeSet<Fingerprint>,
    ) -> Self {
        let mut update = Self {
            firing,
            muted: BTreeSet::new(),
            unseen_until_ms: BTreeMap::new(),
            notified_at: flush.now,
        };
        if let Some(old) = old {
            // A previously published firing can be absent from this event
            // while still needing a resolution. Never mark a new muted member.
            for alert in &flush.alerts {
                let fp = alert.labels.fingerprint();
                if alert.is_firing(flush.now)
                    && !update.firing.contains(&fp)
                    && old.knows(fp, flush.now)
                {
                    update.muted.insert(fp);
                    update.firing.insert(fp);
                }
            }
            let missing = old.firing.difference(&update.firing).copied().collect();
            update.preserve_unseen(flush, old, missing);
        }
        update
    }

    pub fn retire(flush: &Flush, old: &NotificationEntry, firing: BTreeSet<Fingerprint>) -> Self {
        let mut update = Self {
            muted: old.muted.intersection(&firing).copied().collect(),
            firing,
            unseen_until_ms: BTreeMap::new(),
            notified_at: old.notified_at,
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
        // The flush contains every observed member, including muted ones.
        for alert in &flush.alerts {
            missing.remove(&alert.labels.fingerprint());
        }
        for fp in missing {
            if old.knows(fp, flush.now) {
                let expiry = old.expires_at.timestamp_millis();
                let until = old.unseen_until_ms.get(&fp).copied().unwrap_or(expiry);
                self.unseen_until_ms.insert(fp, until.min(expiry));
                self.firing.insert(fp);
                if old.muted.contains(&fp) {
                    self.muted.insert(fp);
                }
            } else {
                self.firing.remove(&fp);
            }
        }
    }

    pub fn entry(
        self,
        key: NotificationKey,
        old: Option<&NotificationEntry>,
        now: DateTime<Utc>,
        flush_now: DateTime<Utc>,
        retention: Duration,
    ) -> NotificationEntry {
        let expires_at = TimeDelta::from_std(retention)
            .ok()
            .and_then(|duration| now.max(flush_now).checked_add_signed(duration))
            .unwrap_or(rfc3339_millis::MAX)
            .min(rfc3339_millis::MAX);
        NotificationEntry {
            key,
            firing: self.firing,
            muted: self.muted,
            unseen_until_ms: self.unseen_until_ms,
            notified_at: self.notified_at,
            updated_at: next_updated_at(now, old.map(|entry| entry.updated_at)),
            expires_at,
        }
    }
}
