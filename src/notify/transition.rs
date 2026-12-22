//! A publication and its history are two outputs of one decision.
use super::FlushAlerts;
use crate::{
    alerts::{Alert, Fingerprint},
    dispatch::Flush,
    store::{FiringMember, NotificationEntry, next_updated_at},
    time::{checked_add_rfc3339, rfc3339_millis},
};
use chrono::{DateTime, Utc};
use std::{collections::HashSet, sync::Arc, time::Duration};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Priority {
    New,
    Resolved,
    Repeat,
}

#[derive(Debug)]
pub(super) struct Change {
    pub next: NotificationEntry,
    pub owed: HashSet<Fingerprint>,
    /// Empty for history-only changes.
    pub outgoing: Vec<(Priority, Arc<Alert>)>,
}

impl NotificationEntry {
    fn member(&self, fp: Fingerprint, now: DateTime<Utc>) -> Option<&FiringMember> {
        self.firing
            .get(&fp)
            .filter(|m| self.expires_at > now && m.expires_at_ms > now.timestamp_millis())
    }
}

fn deadline(now: DateTime<Utc>, duration: Duration) -> DateTime<Utc> {
    checked_add_rfc3339(now, duration)
        .unwrap_or(rfc3339_millis::MAX)
        .min(rfc3339_millis::MAX)
}

pub(super) fn transition(
    flush: &Flush,
    alerts: &FlushAlerts,
    old: Option<&NotificationEntry>,
    now: DateTime<Utc>,
    minimum: Duration,
    retry: Option<&HashSet<Fingerprint>>,
) -> Option<Change> {
    let at = flush.now;
    let member = |fp| old.and_then(|entry| entry.member(fp, at));
    // A resolution replayed before its firing refresh after restart must
    // refer to the current incident. This also applies to muted resolutions.
    let owed = |a: &Arc<Alert>| {
        let fp = a.labels.fingerprint();
        let prior = if retry.is_some_and(|pending| pending.contains(&fp)) {
            old.and_then(|entry| entry.firing.get(&fp))
        } else {
            member(fp)
        };
        prior.is_some_and(|m| a.ends_at.timestamp_millis() >= m.starts_at_ms)
    };
    let announce =
        |a: &Arc<Alert>| member(a.labels.fingerprint()).is_none_or(|m| m.needs_announcement);
    let send = alerts.resolved.iter().any(owed)
        || alerts.firing.iter().any(announce)
        || (!alerts.firing.is_empty()
            && old.is_some_and(|entry| {
                at.signed_duration_since(entry.notified_at)
                    .to_std()
                    .is_ok_and(|elapsed| elapsed >= flush.route.repeat_interval)
            }));
    if !send && !alerts.muted_resolved.iter().any(owed) {
        let next = deadline(at, flush.route.group_interval).timestamp_millis();
        if !flush.alerts.iter().any(|a| {
            a.is_firing(at)
                && member(a.labels.fingerprint()).is_some_and(|m| {
                    m.expires_at_ms <= next
                        || (a.refired && a.starts_at.timestamp_millis() > m.starts_at_ms)
                })
        }) {
            return None;
        }
    }

    let retention = minimum.max(
        flush
            .route
            .repeat_interval
            .max(flush.route.group_interval)
            .saturating_mul(2),
    );
    let observed = deadline(now.max(at), retention);
    let mut next = NotificationEntry {
        group_key: flush.group_key.clone(),
        firing: old
            .map(|e| {
                e.firing
                    .iter()
                    .filter(|(_, m)| e.expires_at > at && m.expires_at_ms > at.timestamp_millis())
                    .map(|(fp, m)| (*fp, m.clone()))
                    .collect()
            })
            .unwrap_or_default(),
        notified_at: if send {
            at
        } else {
            old.expect("renewal requires history").notified_at
        },
        updated_at: next_updated_at(now, old.map(|e| e.updated_at)),
        expires_at: observed,
    };
    // Unseen members keep their original deadlines. After a group-level
    // resolution they must reopen the incident if they return as firing.
    if send && alerts.firing.is_empty() {
        for m in next.firing.values_mut() {
            m.needs_announcement = true;
        }
    }
    let mut outgoing = Vec::new();
    for a in &alerts.firing {
        let fp = a.labels.fingerprint();
        if send {
            let priority = if announce(a) {
                Priority::New
            } else {
                Priority::Repeat
            };
            outgoing.push((priority, a.clone()));
            next.firing.insert(
                fp,
                FiringMember {
                    starts_at_ms: a.starts_at.timestamp_millis(),
                    expires_at_ms: observed.timestamp_millis(),
                    needs_announcement: false,
                },
            );
        }
    }
    // Muted members and deduplicated firings can advance incident history
    // without publishing or resetting the group's repeat timer.
    for a in alerts
        .muted_firing
        .iter()
        .chain(alerts.firing.iter().filter(|_| !send))
    {
        if let Some(m) = next.firing.get_mut(&a.labels.fingerprint()) {
            if a.refired {
                m.starts_at_ms = m.starts_at_ms.max(a.starts_at.timestamp_millis());
            }
            m.needs_announcement |= send;
            m.expires_at_ms = observed.timestamp_millis();
        }
    }
    let mut pending = HashSet::new();
    for a in &alerts.resolved {
        if owed(a) {
            pending.insert(a.labels.fingerprint());
            next.firing.remove(&a.labels.fingerprint());
            outgoing.push((Priority::Resolved, a.clone()));
        }
    }
    for a in &alerts.muted_resolved {
        if owed(a) {
            pending.insert(a.labels.fingerprint());
            next.firing.remove(&a.labels.fingerprint());
        }
    }
    if let Some(last) = next.firing.values().map(|m| m.expires_at_ms).max() {
        next.expires_at =
            observed.max(DateTime::from_timestamp_millis(last).unwrap_or(rfc3339_millis::MAX));
    }
    Some(Change {
        next,
        outgoing,
        owed: pending,
    })
}
