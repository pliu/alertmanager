use std::{collections::BTreeMap, io, sync::Arc};

use crate::{
    alerts::Alert,
    dispatch::Flush,
    notification_event::{Notification, NotificationAlert, NotificationId, Status},
    store::NotificationEntry,
};

#[derive(Debug, thiserror::Error)]
pub(super) enum SnapshotError {
    #[error("cannot size notification: {0}")]
    Encoding(#[from] serde_json::Error),
    #[error(
        "minimal notification requires {bytes} bytes, exceeding global.max_notification_bytes={limit}"
    )]
    TooLarge { bytes: usize, limit: usize },
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Priority {
    New,
    Resolved,
    Repeat,
}

impl Notification {
    pub(super) fn snapshot(
        flush: &Flush,
        alerts: &[Arc<Alert>],
        external_url: &str,
        previous: Option<&NotificationEntry>,
        limit: usize,
    ) -> Result<Self, SnapshotError> {
        let mut firing_count = 0;
        let mut ordered = Vec::with_capacity(alerts.len());
        for alert in alerts {
            let fp = alert.labels.fingerprint();
            let priority = if alert.is_firing(flush.now) {
                firing_count += 1;
                if previous.is_some_and(|entry| entry.reported(fp, flush.now)) {
                    Priority::Repeat
                } else {
                    Priority::New
                }
            } else {
                Priority::Resolved
            };
            ordered.push((priority, alert));
        }

        // Compute shared metadata across the full eligible set before sampling.
        let mut common_labels = BTreeMap::new();
        let mut common_annotations = BTreeMap::new();
        if let Some((first, rest)) = alerts.split_first() {
            common_labels = first.labels.as_map().clone();
            common_annotations = first.annotations.clone();
            for alert in rest {
                common_labels.retain(|name, value| alert.labels.as_map().get(name) == Some(value));
                common_annotations.retain(|name, value| alert.annotations.get(name) == Some(value));
            }
        }

        let mut event = Self {
            version: Self::VERSION,
            id: NotificationId::UNASSIGNED,
            created_at: flush.now,
            team: flush.route.team.as_ref().map(ToString::to_string),
            node: flush.route.name.clone(),
            group_key: flush.group_key.clone(),
            group_labels: flush.group_labels.clone(),
            receivers: flush.route.receivers.clone(),
            status: if firing_count > 0 {
                Status::Firing
            } else {
                Status::Resolved
            },
            firing_count,
            resolved_count: alerts.len() - firing_count,
            truncated_alerts: alerts.len(),
            external_url: external_url.to_owned(),
            common_labels,
            common_annotations,
            alerts: Vec::new(),
        };

        let base = json_bytes(&event)?;
        if base > limit {
            // Never emit partial member maps or cut strings to fit a summary.
            event.common_labels.clear();
            event.common_annotations.clear();
            event.external_url.clear();
            let mut bytes = json_bytes(&event)?;
            if bytes > limit {
                // The opaque group key still identifies the group.
                event.group_labels.clear();
                bytes = json_bytes(&event)?;
            }
            if bytes > limit {
                return Err(SnapshotError::TooLarge { bytes, limit });
            }
            return Ok(event);
        }

        ordered
            .sort_unstable_by_key(|(priority, a)| (*priority, a.starts_at, a.labels.fingerprint()));
        // The empty array already includes both brackets. Account for commas
        // and the changing digit count of truncatedAlerts as we admit members.
        let mut used = base - digits(event.truncated_alerts);
        for (priority, alert) in ordered {
            let member = NotificationAlert {
                status: if priority == Priority::Resolved {
                    Status::Resolved
                } else {
                    Status::Firing
                },
                labels: member_fields(alert.labels.as_map(), &event.common_labels),
                annotations: member_fields(&alert.annotations, &event.common_annotations),
                starts_at: alert.starts_at,
                ends_at: alert.ends_at,
                generator_url: alert.generator_url.clone(),
                fingerprint: alert.labels.fingerprint().to_string(),
            };
            let next = used + usize::from(!event.alerts.is_empty()) + json_bytes(&member)?;
            if next + digits(event.truncated_alerts - 1) <= limit {
                used = next;
                event.alerts.push(member);
                event.truncated_alerts -= 1;
            }
        }
        // Priority determines membership only. Keep the public ordering stable.
        event.alerts.sort_unstable_by(|a, b| {
            (a.starts_at, &a.fingerprint).cmp(&(b.starts_at, &b.fingerprint))
        });
        Ok(event)
    }
}

fn digits(n: usize) -> usize {
    n.checked_ilog10().unwrap_or(0) as usize + 1
}

// Use the same serializer as redb and Kafka, including UTF-8 and JSON escaping.
// Count bytes without allocating a second serialized copy of the event.
fn json_bytes(value: &impl serde::Serialize) -> Result<usize, serde_json::Error> {
    struct Counter(usize);
    impl io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut count = Counter(0);
    serde_json::to_writer(&mut count, value)?;
    Ok(count.0)
}

fn member_fields(
    fields: &BTreeMap<String, String>,
    common: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    fields
        .iter()
        .filter(|(name, _)| !common.contains_key(*name))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}
