//! Alert-level suppression is independent of the route's time windows.
use crate::{
    alerts::{Fingerprint, LabelSet},
    inhibition::Snapshot,
    silences::{SilenceSnapshot, Silences},
    team::Scope,
};
use chrono::{DateTime, Utc};

use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AlertState {
    Active,
    Suppressed,
}

impl AlertState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Suppressed => "suppressed",
        }
    }
}

pub(crate) struct Evaluation<'a> {
    now: DateTime<Utc>,
    pub(crate) silences: SilenceSnapshot<'a>,
    inhibitor: Snapshot,
}

/// Reuse the global inhibition result across all the groups for one alert.
pub(crate) struct AlertEvaluation<'a> {
    labels: std::sync::Arc<LabelSet>,
    silences: &'a SilenceSnapshot<'a>,
    inhibited_by: Option<Fingerprint>,
}

pub(crate) struct Causes {
    pub silenced_by: Vec<Uuid>,
    pub inhibited_by: Option<Fingerprint>,
}

impl Causes {
    pub fn state(&self, muted_by: &[String]) -> AlertState {
        if self.silenced_by.is_empty() && self.inhibited_by.is_none() && muted_by.is_empty() {
            AlertState::Active
        } else {
            AlertState::Suppressed
        }
    }
}

impl<'a> Evaluation<'a> {
    pub(crate) async fn new(
        silences: &'a Silences,
        now: DateTime<Utc>,
        inhibitor: Snapshot,
    ) -> Self {
        Self {
            now,
            silences: silences.snapshot(now).await,
            inhibitor,
        }
    }

    pub(crate) fn now(&self) -> DateTime<Utc> {
        self.now
    }

    fn inhibited_by(&self, labels: &LabelSet) -> Option<Fingerprint> {
        self.inhibitor.inhibited_by(labels, self.now)
    }

    pub(crate) fn suppressed(&self, labels: &LabelSet, team: &Scope) -> bool {
        !self.silences.matches(team, labels).is_empty() || self.inhibited_by(labels).is_some()
    }

    pub(crate) fn alert(&self, labels: &std::sync::Arc<LabelSet>) -> AlertEvaluation<'_> {
        AlertEvaluation {
            labels: labels.clone(),
            silences: &self.silences,
            inhibited_by: self.inhibited_by(labels),
        }
    }
}

impl AlertEvaluation<'_> {
    pub(crate) fn causes(&self, teams: impl Iterator<Item = Scope>) -> Causes {
        Causes {
            inhibited_by: self.inhibited_by,
            silenced_by: self.silenced_by(teams),
        }
    }

    /// An alert is silenced only when every selected destination is silenced.
    /// Do not expose partial silence IDs as causes of aggregate suppression.
    fn silenced_by(&self, teams: impl Iterator<Item = Scope>) -> Vec<Uuid> {
        let mut ids = Vec::new();
        for team in teams {
            let matched = self.silences.matches(&team, &self.labels);
            if matched.is_empty() {
                return matched;
            }
            if ids.is_empty() {
                ids = matched;
            } else {
                ids.extend(matched);
            }
        }
        ids.sort_unstable();
        ids
    }
}
