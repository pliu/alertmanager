//! Render the active settings without exposing rejected source documents.
use super::{
    Config, Global, InhibitRule, RouteConfig, Scope, Team, TeamFilter, TeamId, TimeInterval,
};
use crate::{selector::PairSelector, time::format_duration};
use serde::{Serialize, Serializer};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

impl Config {
    /// Effective snapshot for operators.
    pub fn to_redacted_yaml(&self) -> String {
        self.redacted_yaml_for(&TeamFilter::All)
            .expect("full configuration is always available")
    }

    pub(crate) fn redacted_yaml_for(&self, filter: &TeamFilter) -> Option<String> {
        #[derive(Serialize)]
        struct Document<'a> {
            #[serde(skip_serializing_if = "Option::is_none")]
            admin_groups: Option<&'a BTreeSet<String>>,
            #[serde(skip_serializing_if = "Option::is_none")]
            owner_groups: Option<&'a BTreeSet<String>>,
            #[serde(skip_serializing_if = "Option::is_none")]
            global: Option<&'a Global>,
            #[serde(skip_serializing_if = "Option::is_none")]
            route: Option<&'a RouteConfig>,
            #[serde(skip_serializing_if = "str::is_empty")]
            teams_dir: &'a str,
            #[serde(skip_serializing_if = "BTreeMap::is_empty")]
            teams: BTreeMap<&'a TeamId, &'a Team>,
            #[serde(skip_serializing_if = "Option::is_none")]
            inhibit_rules: Option<&'a [InhibitRule]>,
            time_intervals: Vec<&'a TimeInterval>,
        }

        let document = if let TeamFilter::Only(Scope::Team(id)) = filter {
            let team = self.teams.get(id)?;
            let mut intervals = BTreeMap::new();
            team.root.visit(&mut |route| {
                for interval in route
                    .active_time_intervals
                    .iter()
                    .chain(&route.mute_time_intervals)
                {
                    intervals.insert(interval.name(), interval);
                }
            });
            Document {
                admin_groups: None,
                owner_groups: None,
                global: None,
                route: None,
                teams_dir: "",
                teams: BTreeMap::from([(id, team)]),
                inhibit_rules: None,
                time_intervals: intervals.into_values().collect(),
            }
        } else {
            Document {
                admin_groups: self.admin_groups.as_ref(),
                owner_groups: self.owner_groups.as_ref(),
                global: Some(&self.global),
                route: Some(&self.route),
                teams_dir: &self.teams_dir,
                teams: self
                    .teams
                    .iter()
                    .filter(|(id, _)| filter.matches(Some(id)))
                    .collect(),
                inhibit_rules: Some(&self.inhibit_rules),
                time_intervals: self.time_intervals.values().collect(),
            }
        };
        Some(serde_yaml_ng::to_string(&document).expect("effective configuration is serializable"))
    }
}

pub(super) fn serialize_duration<S: Serializer>(
    duration: &Duration,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let text = format_duration(*duration).map_err(serde::ser::Error::custom)?;
    serializer.serialize_str(&text)
}

pub(super) fn serialize_pair_selector<S: Serializer>(
    selector: &PairSelector,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(selector.source())
}
