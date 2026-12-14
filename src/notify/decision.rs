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

#[derive(Clone, Copy)]
pub struct DecideInput<'a> {
    pub entry: Option<&'a NotificationEntry>,
    pub firing: &'a [Arc<Alert>],
    pub resolved: &'a [Arc<Alert>],
    pub muted_resolved: &'a [Arc<Alert>],
    pub send_resolved: bool,
    pub repeat_interval: Duration,
    pub now: DateTime<Utc>,
}

impl DecideInput<'_> {
    fn known(&self, alert: &Alert) -> bool {
        self.entry
            .is_some_and(|entry| entry.firing.contains(&alert.labels.fingerprint()))
    }

    // With no possible delivery, an unreadable destination must not block
    // retiring muted or disabled resolutions.
    pub(super) fn needs_destination(&self) -> bool {
        !self.firing.is_empty()
            || (self.send_resolved && self.resolved.iter().any(|a| self.known(a)))
    }

    pub(super) fn for_destination(mut self, digest: [u8; 32]) -> Decision {
        if self
            .entry
            .and_then(|e| e.destination)
            .is_some_and(|old| old != digest)
        {
            if self.firing.is_empty() {
                // Retire ended fingerprints from the old log without sending them to a new endpoint.
                self.send_resolved = false;
            } else {
                self.entry = None;
            }
        }
        decide(self)
    }
}

pub fn decide(input: DecideInput<'_>) -> Decision {
    let reported: Vec<_> = input
        .resolved
        .iter()
        .filter(|alert| input.send_resolved && input.known(alert))
        .cloned()
        .collect();

    if input.firing.iter().any(|alert| !input.known(alert))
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
        .filter(|alert| input.known(alert))
        .map(|alert| alert.labels.fingerprint())
        .collect();
    match input.entry {
        Some(entry) if !ended.is_empty() => Decision::RecordOnly {
            firing: entry.firing.difference(&ended).copied().collect(),
        },
        _ => Decision::Skip,
    }
}
