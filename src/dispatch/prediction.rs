//! Read-only routing predictions for offline configuration tests and live dry runs.
use std::collections::BTreeMap;
use std::sync::Arc;

use super::{Route, Router};
use crate::alerts::{Fingerprint, LabelSet};
use crate::config::TeamId;

pub struct Prediction {
    pub fingerprint: Fingerprint,
    pub groups: Vec<Target>,
    pub selector_errors: Vec<RouteError>,
}

#[derive(serde::Serialize)]
pub struct RouteError {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub team: Option<TeamId>,
    pub node: String,
    pub message: String,
}

/// A direct route and the group it selects. Live dispatch uses the same target.
#[derive(Clone)]
pub struct Target {
    pub key: String,
    pub labels: BTreeMap<String, String>,
    pub route: Arc<Route>,
}

impl Target {
    pub(super) fn new(route: Arc<Route>, labels: &LabelSet) -> Self {
        let labels = route.group_labels(labels);
        Self {
            key: route.group_key(&labels),
            labels,
            route,
        }
    }
}

impl Router {
    /// Predict every group in traversal order without using the route cache or
    /// reporting selector failures to production metrics.
    pub fn predict(&self, labels: &LabelSet) -> Prediction {
        let mut selector_errors = Vec::new();
        let groups = self
            .find_with(labels, |route, error| {
                selector_errors.push(RouteError {
                    team: route.team.clone(),
                    node: route.name.clone(),
                    message: error.to_string(),
                });
            })
            .into_iter()
            .map(|route| Target::new(route, labels))
            .collect();
        Prediction {
            fingerprint: labels.fingerprint(),
            groups,
            selector_errors,
        }
    }
}
