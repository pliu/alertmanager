use std::{collections::BTreeSet, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};

use crate::{
    alerts::{Alert, Fingerprint},
    store::NotificationEntry,
};

#[derive(Debug)]
pub enum Decision {
    Skip,
    /// Nothing to send, but the recorded firing set needs updating.
    RecordOnly {
        firing: BTreeSet<Fingerprint>,
    },
    Send {
        alerts: Vec<Arc<Alert>>,
        firing: BTreeSet<Fingerprint>,
    },
}

pub struct DecideInput<'a> {
    pub entry: Option<&'a NotificationEntry>,
    pub firing: &'a [Arc<Alert>],
    pub resolved: &'a [Arc<Alert>],
    pub muted_resolved: &'a [Arc<Alert>],
    pub send_resolved: bool,
    pub repeat_interval: Duration,
    pub now: DateTime<Utc>,
}

pub fn decide(input: DecideInput<'_>) -> Decision {
    let known = |alert: &Arc<Alert>| {
        input
            .entry
            .is_some_and(|entry| entry.firing.contains(&alert.labels.fingerprint()))
    };
    let reported: Vec<_> = input
        .resolved
        .iter()
        .filter(|alert| input.send_resolved && known(alert))
        .cloned()
        .collect();

    if input.firing.iter().any(|alert| !known(alert))
        || !reported.is_empty()
        || (!input.firing.is_empty()
            && input.entry.is_some_and(|entry| {
                // Refresh a pre-digest record once, even inside the repeat interval.
                entry.destination.is_none()
                    || input
                        .now
                        .signed_duration_since(entry.notified_at)
                        .to_std()
                        .is_ok_and(|elapsed| elapsed >= input.repeat_interval)
            }))
    {
        let firing = input
            .firing
            .iter()
            .map(|alert| alert.labels.fingerprint())
            .collect();
        let mut alerts = input.firing.to_vec();
        alerts.extend(reported);
        return Decision::Send { alerts, firing };
    }

    let ended: BTreeSet<_> = input
        .resolved
        .iter()
        .chain(input.muted_resolved)
        .filter(|alert| known(alert))
        .map(|alert| alert.labels.fingerprint())
        .collect();
    match input.entry {
        Some(entry) if !ended.is_empty() => Decision::RecordOnly {
            firing: entry.firing.difference(&ended).copied().collect(),
        },
        _ => Decision::Skip,
    }
}
