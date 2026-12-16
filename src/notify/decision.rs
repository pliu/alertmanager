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
            .is_some_and(|entry| entry.knows(alert.labels.fingerprint(), self.now))
    }

    /// Retire ended alerts that can never require transport, even when a
    /// sibling needs a URL lookup or an HTTP request that might time out.
    pub(super) fn retirement(&self) -> Option<BTreeSet<Fingerprint>> {
        let old = self.entry?;
        let ended = self
            .muted_resolved
            .iter()
            .chain(self.resolved.iter().filter(|_| !self.send_resolved));
        let mut remaining = None;
        for alert in ended {
            let fp = alert.labels.fingerprint();
            if old.knows(fp, self.now) {
                remaining
                    .get_or_insert_with(|| old.valid_members(self.now))
                    .remove(&fp);
            }
        }
        remaining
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

    match input.retirement() {
        Some(firing) => Decision::RecordOnly { firing },
        None => Decision::Skip,
    }
}
