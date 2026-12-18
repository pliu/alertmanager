//! Build the history update that commits alongside a notification.
use super::{DecideInput, Decision, FlushAlerts, decide};
use crate::{
    alerts::Fingerprint,
    dispatch::Flush,
    dispatch::ResolutionHistory,
    store::{NotificationEntry, NotificationKey, StoreError, next_updated_at},
    time::{checked_add_rfc3339, rfc3339_millis},
};
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

#[async_trait::async_trait]
impl ResolutionHistory for super::Notifier {
    type Error = StoreError;

    async fn settle(&self) -> Result<(), StoreError> {
        self.store.settle_notifications().await
    }

    fn owes(&self, key: &str, member: Fingerprint, now: DateTime<Utc>) -> bool {
        self.store
            .notification(&NotificationKey::for_group(key.to_owned()))
            .is_some_and(|entry| entry.knows(member, now))
    }
}

impl NotificationEntry {
    fn deadline_ms(&self, fp: Fingerprint) -> i64 {
        self.unseen_until_ms
            .get(&fp)
            .copied()
            .map_or(self.expires_at.timestamp_millis(), |until| {
                until.min(self.expires_at.timestamp_millis())
            })
    }

    pub(super) fn knows(&self, fp: Fingerprint, now: DateTime<Utc>) -> bool {
        self.firing.contains(&fp) && self.deadline_ms(fp) > now.timestamp_millis()
    }

    pub(super) fn valid_members(&self, now: DateTime<Utc>) -> BTreeSet<Fingerprint> {
        self.firing
            .iter()
            .copied()
            .filter(|fp| self.knows(*fp, now))
            .collect()
    }

    // A previous schedule may expire before our next check. Only renew
    // observed, still-live members. Preserve the last publication time.
    fn needs_renewal(&self, flush: &Flush) -> bool {
        let next = deadline(flush.now, flush.route.group_interval).timestamp_millis();
        if self.expires_at.timestamp_millis() > next && self.unseen_until_ms.is_empty() {
            return false;
        }
        flush.alerts.iter().any(|a| {
            let fp = a.labels.fingerprint();
            a.is_firing(flush.now) && self.knows(fp, flush.now) && self.deadline_ms(fp) <= next
        })
    }
}

fn deadline(now: DateTime<Utc>, duration: Duration) -> DateTime<Utc> {
    checked_add_rfc3339(now, duration)
        .unwrap_or(rfc3339_millis::MAX)
        .min(rfc3339_millis::MAX)
}

pub(super) fn retention(flush: &Flush, minimum: Duration) -> Duration {
    minimum.max(
        flush
            .route
            .repeat_interval
            .max(flush.route.group_interval)
            .saturating_mul(2),
    )
}

pub(super) fn transition(
    flush: &Flush,
    alerts: &FlushAlerts,
    entry: Option<&NotificationEntry>,
) -> Decision {
    let action = decide(DecideInput {
        entry,
        firing: &alerts.firing,
        resolved: &alerts.resolved,
        muted_resolved: &alerts.muted_resolved,
        repeat_interval: flush.route.repeat_interval,
        now: flush.now,
    });
    if matches!(action, Decision::Skip)
        && let Some(old) = entry
        && old.needs_renewal(flush)
    {
        return Decision::RecordOnly {
            firing: old.valid_members(flush.now),
        };
    }
    action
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

    pub fn record_only(
        flush: &Flush,
        old: &NotificationEntry,
        firing: BTreeSet<Fingerprint>,
    ) -> Self {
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
                self.unseen_until_ms.insert(fp, old.deadline_ms(fp));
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
        mut self,
        key: NotificationKey,
        old: Option<&NotificationEntry>,
        now: DateTime<Utc>,
        flush_now: DateTime<Utc>,
        retention: Duration,
    ) -> NotificationEntry {
        let observed = deadline(now.max(flush_now), retention);
        let mut expires_at = observed;
        // Keep the enclosing record until the last member expires. If an
        // unreplayed member outlives the new policy, cap observed members at
        // the new deadline so they cannot inherit the old retention window.
        if let Some(latest) = self.unseen_until_ms.values().max()
            && *latest > observed.timestamp_millis()
        {
            expires_at = DateTime::from_timestamp_millis(*latest).unwrap_or(rfc3339_millis::MAX);
            for fp in &self.firing {
                self.unseen_until_ms
                    .entry(*fp)
                    .or_insert(observed.timestamp_millis());
            }
        }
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
