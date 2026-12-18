//! Notification publishing boundary. Success transfers responsibility to the queue.
mod memory;
pub(crate) mod publisher;
pub use memory::InMemoryQueue;

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A publisher must acknowledge only after accepting the complete snapshot.
/// Backend retries within this call must reuse the event ID and payload.
/// Errors and cancellation leave the immutable outbox record pending.
/// Every retry, including after a restart, uses the same ID and payload.
#[async_trait]
pub trait NotificationQueue: Send + Sync {
    async fn publish(&self, event: Arc<Notification>) -> Result<(), PublishError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PublishError {
    #[error("notification queue full")]
    Full,
    #[error("notification queue unavailable")]
    Unavailable,
    #[error("notification rejected by queue")]
    Rejected,
    #[error("queue acknowledgement unknown")]
    Unknown,
}

/// A self-contained snapshot. Never look up current alert state when consuming it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Notification {
    pub version: u8,
    pub id: Uuid,
    #[serde(with = "crate::time::rfc3339_millis")]
    pub created_at: DateTime<Utc>,
    pub team: Option<String>,
    pub node: String,
    pub group_key: String,
    pub group_labels: BTreeMap<String, String>,
    pub receivers: BTreeMap<String, String>,
    pub status: Status,
    pub common_labels: BTreeMap<String, String>,
    pub common_annotations: BTreeMap<String, String>,
    #[serde(rename = "externalURL")]
    pub external_url: String,
    pub alerts: Vec<NotificationAlert>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NotificationAlert {
    pub fingerprint: String,
    pub status: Status,
    pub labels: BTreeMap<String, String>,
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
