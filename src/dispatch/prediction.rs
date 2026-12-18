//! Read-only routing predictions for offline configuration tests and live dry runs.

use super::{Router, Target};
use crate::alerts::{Fingerprint, LabelSet};
use crate::team::TeamId;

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
