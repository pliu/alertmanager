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
        retained: BTreeSet<Fingerprint>,
    },
    Send {
        alerts: Vec<Arc<Alert>>,
        published: BTreeSet<Fingerprint>,
    },
}

#[derive(Clone, Copy)]
pub struct DecideInput<'a> {
    pub entry: Option<&'a NotificationEntry>,
    pub firing: &'a [Arc<Alert>],
    pub resolved: &'a [Arc<Alert>],
    pub muted_resolved: &'a [Arc<Alert>],
    pub repeat_interval: Duration,
    pub now: DateTime<Utc>,
}

impl DecideInput<'_> {
    fn known(&self, alert: &Alert) -> bool {
        self.entry
            .is_some_and(|entry| entry.knows(alert.labels.fingerprint(), self.now))
    }

    /// Retire muted resolutions even if a sibling publication later fails.
    pub(super) fn retirement(&self) -> Option<BTreeSet<Fingerprint>> {
        let old = self.entry?;
        let mut remaining = None;
        for alert in self.muted_resolved {
            let fp = alert.labels.fingerprint();
            if old.knows(fp, self.now) {
                remaining
                    .get_or_insert_with(|| old.valid_members(self.now))
                    .remove(&fp);
            }
        }
        remaining
    }
}

pub fn decide(input: DecideInput<'_>) -> Decision {
    let reported: Vec<_> = input
        .resolved
        .iter()
        .filter(|alert| input.known(alert))
        .cloned()
        .collect();

    if input.firing.iter().any(|alert| {
        !input.known(alert)
            || input
                .entry
                .is_some_and(|entry| entry.muted.contains(&alert.labels.fingerprint()))
    }) || !reported.is_empty()
        || (!input.firing.is_empty()
            && input.entry.is_some_and(|entry| {
                input
                    .now
                    .signed_duration_since(entry.notified_at)
                    .to_std()
                    .is_ok_and(|elapsed| elapsed >= input.repeat_interval)
            }))
    {
        let published = input
            .firing
            .iter()
            .map(|alert| alert.labels.fingerprint())
            .collect();
        let mut alerts = input.firing.to_vec();
        alerts.extend(reported);
        return Decision::Send { alerts, published };
    }

    match input.retirement() {
        Some(retained) => Decision::RecordOnly { retained },
        None => Decision::Skip,
    }
}
