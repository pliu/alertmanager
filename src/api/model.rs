//! Shared v2 request and response contracts. Clients can preserve the exact
//! timestamp spelling while the server validates and normalizes on input.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertRequest<T> {
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub annotations: BTreeMap<String, String>,
    #[serde(
        default,
        rename = "generatorURL",
        skip_serializing_if = "String::is_empty"
    )]
    pub generator_url: String,
    pub starts_at: Option<T>,
    pub ends_at: Option<T>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SilenceRequest<T> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_updated_at: Option<T>,
    pub selector: String,
    pub starts_at: Option<T>,
    pub ends_at: T,
    pub created_by: String,
    pub comment: String,
}

#[derive(Deserialize, Serialize)]
pub struct Receiver {
    pub name: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertStatus {
    pub state: crate::suppression::AlertState,
    pub silenced_by: Vec<Uuid>,
    pub inhibited_by: Vec<String>,
    pub muted_by: Vec<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertView {
    pub labels: BTreeMap<String, String>,
    pub annotations: BTreeMap<String, String>,
    pub starts_at: String,
    pub ends_at: String,
    pub updated_at: String,
    #[serde(rename = "generatorURL")]
    pub generator_url: String,
    pub fingerprint: String,
    pub receivers: std::sync::Arc<[Receiver]>,
    pub status: AlertStatus,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupMatch {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub team: Option<crate::config::TeamId>,
    pub node: String,
    pub group_key: String,
    pub labels: BTreeMap<String, String>,
    pub receiver: Receiver,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteError {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub team: Option<crate::config::TeamId>,
    pub node: String,
    pub message: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DryRun {
    pub fingerprint: String,
    pub groups: Vec<GroupMatch>,
    pub selector_errors: Vec<RouteError>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupView {
    #[serde(flatten)]
    pub destination: GroupMatch,
    pub route_labels: BTreeMap<String, String>,
    pub alerts: Vec<AlertView>,
}

#[derive(Deserialize, Serialize)]
pub struct SilenceResult {
    #[serde(rename = "silenceID")]
    pub id: String,
}

#[derive(Deserialize, Serialize)]
pub struct SilenceStatus {
    pub state: crate::silences::SilenceState,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SilenceView {
    pub id: String,
    pub selector: String,
    pub starts_at: String,
    pub ends_at: String,
    pub created_by: String,
    pub comment: String,
    pub updated_at: String,
    pub status: SilenceStatus,
}
