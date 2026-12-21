//! Fixtures are deliberately independent of the router and Helm templates.
use alertmanager::notification_event::Status::{self, Firing, Resolved};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scenario {
    Heartbeat,
    Grouping,
    Deduplication,
    MultiTeam,
    PartialResolution,
}
use Scenario::*;

pub const ALL: [Scenario; 5] = [
    Heartbeat,
    Grouping,
    Deduplication,
    MultiTeam,
    PartialResolution,
];
pub const HOLD: i64 = 60;
pub const DEADLINE: i64 = 45;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Phase {
    Firing,
    Change,
    Resolved,
}

pub type Members = &'static [(&'static str, Status)];

impl Scenario {
    pub fn node(self) -> &'static str {
        match self {
            Heartbeat => "heartbeat",
            Grouping => "grouping",
            Deduplication => "deduplication",
            MultiTeam => "multi-team",
            PartialResolution => "partial-resolution",
        }
    }

    fn alert(self) -> &'static str {
        match self {
            Heartbeat => "AlertmanagerCanary",
            Grouping => "CanaryGrouping",
            Deduplication => "CanaryDeduplication",
            MultiTeam => "CanaryMultiTeam",
            PartialResolution => "CanaryPartialResolution",
        }
    }

    pub fn period(self) -> i64 {
        match self {
            Heartbeat | Grouping | Deduplication => 120,
            _ => 300,
        }
    }

    pub fn teams(self) -> &'static [&'static str] {
        if self == MultiTeam {
            &["canary", "canary-peer"]
        } else {
            &["canary"]
        }
    }

    pub fn phases(self) -> &'static [Phase] {
        match self {
            PartialResolution => &[Phase::Firing, Phase::Change, Phase::Resolved],
            _ => &[Phase::Firing, Phase::Resolved],
        }
    }

    pub fn end(self) -> i64 {
        HOLD * (self.phases().len() as i64 - 1)
    }

    // Only the changing member is sent on a partial resolution. The other
    // member must reappear from Alertmanager's own state.
    fn submitted(self, phase: Phase) -> Members {
        match (self, phase) {
            (Grouping | PartialResolution, Phase::Firing) => &[("A", Firing), ("B", Firing)],
            (Grouping, Phase::Resolved) => &[("A", Resolved), ("B", Resolved)],
            (PartialResolution, Phase::Change) => &[("A", Resolved)],
            (PartialResolution, Phase::Resolved) => &[("B", Resolved)],
            (_, Phase::Firing) => &[("alert", Firing)],
            (_, Phase::Resolved) => &[("alert", Resolved)],
            (_, Phase::Change) => unreachable!(),
        }
    }

    pub fn members(self) -> Members {
        self.submitted(Phase::Firing)
    }

    pub fn expected(self, phase: Phase) -> Members {
        match (self, phase) {
            (PartialResolution, Phase::Change) => &[("A", Resolved), ("B", Firing)],
            _ => self.submitted(phase),
        }
    }
}

#[derive(Clone, Copy)]
pub struct Probe {
    pub scenario: Scenario,
    pub id: Uuid,
    pub start: DateTime<Utc>,
}

impl Probe {
    pub fn new(scenario: Scenario, start: DateTime<Utc>) -> Self {
        Self {
            scenario,
            id: Uuid::new_v4(),
            start,
        }
    }

    pub fn labels(self, member: &str) -> Value {
        let mut labels = json!({"alertname":self.scenario.alert(),"cluster":"kind",
            "synthetic":"true","service":"canary","canary_id":self.id,"severity":"info"});
        match self.scenario {
            PartialResolution | Grouping => labels["instance"] = json!(member),
            _ => (),
        }
        labels
    }

    pub fn expiry(self) -> DateTime<Utc> {
        self.start + chrono::TimeDelta::seconds(self.scenario.end() + DEADLINE + 5)
    }

    pub fn payload(self, phase: Phase, now: DateTime<Utc>) -> Value {
        Value::Array(
            self.scenario
                .submitted(phase)
                .iter()
                .map(|&(name, status)| {
                    let end = if status == Firing { self.expiry() } else { now };
                    json!({"labels":self.labels(name),
                "annotations":{"summary":"Synthetic notification delivery check"},
                "startsAt":self.start.to_rfc3339_opts(SecondsFormat::Millis,true),
                "endsAt":end.to_rfc3339_opts(SecondsFormat::Millis,true)})
                })
                .collect(),
        )
    }

    pub fn group_labels(self) -> Value {
        let mut labels = json!({"alertname":self.scenario.alert(),"cluster":"kind"});
        if self.scenario != Heartbeat {
            labels["canary_id"] = json!(self.id);
        }
        labels
    }

    pub fn key(self, team: &str) -> String {
        let id = if self.scenario == Heartbeat {
            String::new()
        } else {
            format!(r#", canary_id="{}""#, self.id)
        };
        format!(
            r#"team/{team}/{}:{{alertname="{}"{id}, cluster="kind"}}"#,
            self.scenario.node(),
            self.scenario.alert()
        )
    }

    pub fn safe_route(self, preview: &Value, count: usize) -> bool {
        let expected: Vec<_> = self
            .scenario
            .teams()
            .iter()
            .map(|team| {
                json!({
                    "team":team,"node":self.scenario.node(),"groupKey":self.key(team),
                    "labels":self.group_labels(),"receivers":{"canary":"verifier"}
                })
            })
            .collect();
        preview.as_array().is_some_and(|items| {
            items.len() == count
                && items.iter().all(|item| {
                    item["selectorErrors"] == json!([])
                        && item["groups"].as_array().is_some_and(|groups| {
                            groups.len() == expected.len()
                                && expected.iter().all(|group| groups.contains(group))
                        })
                })
        })
    }
}
