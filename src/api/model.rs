//! Shared v2 request and response contracts. Clients can preserve the exact
//! timestamp spelling while the server validates and normalizes on input.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

pub mod snapshot;
pub use crate::dispatch::RouteError;

/// One distinct receiver map key, in route traversal order.
#[derive(serde::Deserialize, serde::Serialize)]
pub struct Receiver {
    pub name: String,
}

fn null_default<'de, D: serde::Deserializer<'de>, T: Deserialize<'de> + Default>(
    deserializer: D,
) -> Result<T, D::Error> {
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertRequest<T> {
    pub labels: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "null_default")]
    pub annotations: BTreeMap<String, String>,
    #[serde(
        default,
        deserialize_with = "null_default",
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
    pub team: crate::team::Scope,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_updated_at: Option<T>,
    pub selector: String,
    pub starts_at: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ends_at: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default)]
    pub created_by: String,
    #[serde(default)]
    pub comment: String,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertStatus {
    pub state: crate::suppression::AlertState,
    pub silenced_by: Vec<Uuid>,
    pub inhibited_by: Vec<String>,
    pub muted_by: Vec<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertView<F = AlertFields> {
    #[serde(flatten)]
    pub fields: std::sync::Arc<F>,
    pub status: AlertStatus,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertFields {
    pub labels: BTreeMap<String, String>,
    pub annotations: BTreeMap<String, String>,
    pub starts_at: String,
    pub ends_at: String,
    pub updated_at: String,
    #[serde(rename = "generatorURL")]
    pub generator_url: String,
    pub fingerprint: String,
    pub receivers: Vec<Receiver>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupMatch {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub team: Option<crate::team::TeamId>,
    pub node: String,
    pub group_key: String,
    pub labels: BTreeMap<String, String>,
    pub receivers: BTreeMap<String, String>,
}

impl GroupMatch {
    pub(super) fn new(
        route: &crate::dispatch::Route,
        group_key: String,
        labels: BTreeMap<String, String>,
    ) -> Self {
        Self {
            team: route.team.clone(),
            node: route.name.clone(),
            group_key,
            labels,
            receivers: route.receivers.clone(),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DryRun {
    pub fingerprint: String,
    pub groups: Vec<GroupMatch>,
    pub selector_errors: Vec<RouteError>,
}

impl From<crate::dispatch::Prediction> for DryRun {
    fn from(prediction: crate::dispatch::Prediction) -> Self {
        Self {
            fingerprint: prediction.fingerprint.to_string(),
            groups: prediction
                .groups
                .into_iter()
                .map(|target| GroupMatch::new(&target.route, target.key, target.labels))
                .collect(),
            selector_errors: prediction.selector_errors,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupView<F = AlertFields> {
    #[serde(flatten)]
    pub destination: GroupMatch,
    pub route_labels: BTreeMap<String, String>,
    pub alerts: Vec<AlertView<F>>,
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
    pub team: crate::team::Scope,
    pub id: String,
    pub selector: String,
    pub starts_at: String,
    pub ends_at: String,
    pub created_by: String,
    pub comment: String,
    pub updated_at: String,
    pub status: SilenceStatus,
}

/// Effective destination trees. Team roots only provide inherited defaults.
#[derive(Serialize)]
pub(super) struct RouteTree<'a> {
    pub team: crate::team::Scope,
    pub owners: Option<&'a std::collections::BTreeSet<String>>,
    pub branches: &'a [std::sync::Arc<crate::config::RouteConfig>],
}

impl<'a> RouteTree<'a> {
    pub fn selected(
        config: &'a crate::config::Config,
        filter: &crate::team::TeamFilter,
    ) -> Vec<Self> {
        use crate::team::Scope;
        let mut trees = config
            .teams
            .iter()
            .filter(|(id, _)| filter.matches(Some(id)))
            .map(|(id, team)| Self {
                team: Scope::Team(id.clone()),
                owners: team.owner_groups(),
                branches: &team.root.routes,
            })
            .collect::<Vec<_>>();
        if filter.matches(None) {
            trees.push(Self {
                team: Scope::Shared,
                owners: config.owner_groups.as_ref(),
                branches: std::slice::from_ref(&config.route),
            });
        }
        trees
    }
}
