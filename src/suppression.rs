//! Alert-level suppression is independent of the route's time windows.
use crate::{
    alerts::{Fingerprint, LabelSet},
    inhibition::Snapshot,
    silences::{SilenceSnapshot, Silences},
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
    silences: SilenceSnapshot<'a>,
    inhibitor: Snapshot,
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

    pub fn suppressed(&self, labels: &LabelSet) -> bool {
        !self.silences.matching_ids(labels).is_empty()
            || self.inhibitor.inhibited_by(labels, self.now).is_some()
    }
    pub fn explain(&self, labels: &LabelSet) -> Causes {
        Causes {
            silenced_by: self.silences.matching_ids(labels),
            inhibited_by: self.inhibitor.inhibited_by(labels, self.now),
        }
    }
}
