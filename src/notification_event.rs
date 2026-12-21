//! Immutable event contract shared by notification decisions, storage and transports.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

/// Stable notification identity. Sequences are comparable within one epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct NotificationId {
    pub epoch: Uuid,
    pub sequence: u64,
}

impl NotificationId {
    // The store stamps the real identity under the writer lock. Reserve the
    // full width of a u64 when sizing a snapshot before that point.
    pub(crate) const UNASSIGNED: Self = Self {
        epoch: Uuid::nil(),
        sequence: u64::MAX,
    };
}

/// A self-contained snapshot. Never look up current alert state when consuming it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Notification {
    pub version: u8,
    #[serde(flatten)]
    pub id: NotificationId,
    #[serde(with = "crate::time::rfc3339_millis")]
    pub created_at: DateTime<Utc>,
    pub team: Option<String>,
    pub node: String,
    pub group_key: String,
    pub group_labels: BTreeMap<String, String>,
    pub receivers: BTreeMap<String, String>,
    pub status: Status,
    /// Eligible members before applying the notification byte budget.
    pub firing_count: usize,
    pub resolved_count: usize,
    pub truncated_alerts: usize,
    pub common_labels: BTreeMap<String, String>,
    pub common_annotations: BTreeMap<String, String>,
    #[serde(rename = "externalURL")]
    pub external_url: String,
    pub alerts: Vec<NotificationAlert>,
}

impl Notification {
    pub const VERSION: u8 = 4;

    pub(crate) fn team_name(&self) -> &str {
        self.team
            .as_deref()
            .unwrap_or(crate::team::Scope::Shared.name())
    }

    #[cfg(test)]
    pub(crate) fn example() -> Self {
        Self {
            version: Notification::VERSION,
            firing_count: 0,
            resolved_count: 0,
            truncated_alerts: 0,
            id: NotificationId::UNASSIGNED,
            created_at: DateTime::UNIX_EPOCH,
            team: Some("ops".into()),
            node: "page".into(),
            group_key: "group".into(),
            group_labels: Default::default(),
            receivers: [("slack".into(), "#ops".into())].into(),
            status: Status::Firing,
            common_labels: Default::default(),
            common_annotations: Default::default(),
            external_url: String::new(),
            alerts: vec![],
        }
    }

    /// Reconstruct the original labels of a member of this notification.
    pub fn full_labels(&self, alert: &NotificationAlert) -> BTreeMap<String, String> {
        let mut labels = self.common_labels.clone();
        labels.extend(alert.labels.clone());
        labels
    }

    /// Reconstruct the original annotations of a member of this notification.
    pub fn full_annotations(&self, alert: &NotificationAlert) -> BTreeMap<String, String> {
        let mut annotations = self.common_annotations.clone();
        annotations.extend(alert.annotations.clone());
        annotations
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NotificationAlert {
    pub fingerprint: String,
    pub status: Status,
    /// Labels outside the notification's `commonLabels`.
    pub labels: BTreeMap<String, String>,
    /// Annotations outside the notification's `commonAnnotations`.
    pub annotations: BTreeMap<String, String>,
    #[serde(with = "crate::time::rfc3339_millis")]
    pub starts_at: DateTime<Utc>,
    #[serde(with = "crate::time::rfc3339_millis")]
    pub ends_at: DateTime<Utc>,
    #[serde(rename = "generatorURL")]
    pub generator_url: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Firing,
    Resolved,
}
