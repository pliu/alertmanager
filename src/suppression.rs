//! Alert-level suppression is independent of the route's time windows.
use crate::{
    alerts::{Fingerprint, LabelSet},
    dispatch::Route,
    inhibition::{Inhibitor, Snapshot},
    silences::{SilenceSnapshot, Silences},
};
use chrono::{DateTime, Utc};
use std::sync::Arc;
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

#[derive(Clone)]
pub(crate) struct Suppression {
    pub silences: Arc<Silences>,
    pub inhibitor: Arc<Inhibitor>,
}

impl Suppression {
    pub async fn at(&self, now: DateTime<Utc>) -> Evaluation<'_> {
        self.with_sources(now, self.inhibitor.snapshot()).await
    }

    pub async fn with_sources(&self, now: DateTime<Utc>, inhibitor: Snapshot) -> Evaluation<'_> {
        Evaluation {
            now,
            silences: self.silences.snapshot(now).await,
            inhibitor,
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

impl Evaluation<'_> {
    pub fn suppressed(&self, labels: &LabelSet) -> bool {
        !self.silences.matches(labels).is_empty()
            || self.inhibitor.inhibited_by(labels, self.now).is_some()
    }
    pub fn explain(&self, labels: &LabelSet) -> Causes {
        Causes {
            silenced_by: self.silences.matches(labels),
            inhibited_by: self.inhibitor.inhibited_by(labels, self.now),
        }
    }
}

/// Names of the intervals that mute this route now.
pub fn muted_by_time(route: &Route, now: DateTime<Utc>) -> Vec<String> {
    let mut muted: Vec<_> = route
        .mute_time_intervals
        .iter()
        .filter(|interval| interval.contains(now))
        .map(|interval| interval.name().to_owned())
        .collect();
    if !route
        .active_time_intervals
        .iter()
        .any(|interval| interval.contains(now))
    {
        muted.extend(
            route
                .active_time_intervals
                .iter()
                .map(|interval| interval.name().to_owned()),
        );
    }
    muted
}
