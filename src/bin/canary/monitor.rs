//! HTTP success never counts as delivery. Only matching Kafka records do.
use crate::scenario::{ALL, DEADLINE, HOLD, Members, Phase, Probe, Scenario};
use alertmanager::notification_event::{Notification, NotificationId, Status};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{HashSet, VecDeque};
use uuid::Uuid;

const HISTORY: usize = 30;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Check {
    team: &'static str,
    phase: Phase,
    expected: Members,
    sent_at: Option<DateTime<Utc>>,
    received_at: Option<DateTime<Utc>>,
    actual: Option<Vec<(&'static str, Status)>>,
    latency_ms: Option<i64>,
    after_flush_ms: Option<i64>,
    #[serde(skip)]
    notification: Option<NotificationId>,
}

impl Check {
    fn observe(
        &mut self,
        probe: Probe,
        event: &Notification,
        now: DateTime<Utc>,
    ) -> Result<(), &'static str> {
        let sent = self
            .sent_at
            .ok_or("Notification arrived before submission")?;
        self.received_at = Some(now);
        self.latency_ms = Some((now - sent).num_milliseconds());
        let after = (now - event.created_at).num_milliseconds();
        self.after_flush_ms = (after >= 0).then_some(after);
        self.notification = Some(event.id);

        let mut actual = Vec::new();
        let mut timestamps_match = true;
        for alert in &event.alerts {
            let labels = json!(event.full_labels(alert));
            let name = probe
                .scenario
                .members()
                .iter()
                .find(|(name, _)| labels == probe.labels(name))
                .map_or("unknown", |(name, _)| *name);
            actual.push((name, alert.status));
            let end = if alert.status == Status::Resolved {
                sent
            } else {
                probe.expiry()
            };
            timestamps_match &= alert.starts_at.timestamp_millis()
                == probe.start.timestamp_millis()
                && alert.ends_at.timestamp_millis() == end.timestamp_millis();
        }
        let firing = self
            .expected
            .iter()
            .filter(|(_, status)| *status == Status::Firing)
            .count();
        let matches = actual.len() == self.expected.len()
            && self.expected.iter().all(|item| actual.contains(item));
        self.actual = Some(actual);
        if !matches
            || event.truncated_alerts != 0
            || event.firing_count != firing
            || event.resolved_count != self.expected.len() - firing
            || event.status
                != if firing > 0 {
                    Status::Firing
                } else {
                    Status::Resolved
                }
        {
            return Err("Unexpected notification members or status");
        }
        if !timestamps_match {
            return Err("Unexpected member timestamps");
        }
        Ok(())
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Cycle {
    id: Uuid,
    started_at: DateTime<Utc>,
    checks: Vec<Check>,
    pub error: Option<&'static str>,
    replays: u32,
    pub refreshes: u8,
    #[serde(skip)]
    scenario: Scenario,
}

impl Cycle {
    pub fn new(probe: Probe) -> Self {
        let scenario = probe.scenario;
        let mut checks = vec![];
        for &phase in scenario.phases() {
            for &team in scenario.teams() {
                checks.push(Check {
                    team,
                    phase,
                    expected: scenario.expected(phase),
                    sent_at: (phase == Phase::Firing).then_some(probe.start),
                    received_at: None,
                    actual: None,
                    latency_ms: None,
                    after_flush_ms: None,
                    notification: None,
                });
            }
        }
        Self {
            id: probe.id,
            started_at: probe.start,
            scenario,
            checks,
            error: None,
            replays: 0,
            refreshes: 0,
        }
    }

    pub fn sent(&mut self, phase: Phase, now: DateTime<Utc>) {
        self.check_deadlines(now);
        for check in &mut self.checks {
            if check.phase == phase {
                check.sent_at = Some(now);
            }
        }
    }

    pub fn received_firing(&self) -> bool {
        self.checks[0].received_at.is_some()
    }

    fn check_deadlines(&mut self, now: DateTime<Utc>) {
        for check in &self.checks {
            let offset = match check.phase {
                Phase::Firing => 0,
                Phase::Change => HOLD,
                Phase::Resolved => self.scenario.end(),
            };
            let start = check
                .sent_at
                .unwrap_or(self.started_at + TimeDelta::seconds(offset));
            if check.received_at.is_none() && now > start + TimeDelta::seconds(DEADLINE) {
                self.error.get_or_insert(match check.phase {
                    Phase::Firing => "Firing notification missed its deadline",
                    Phase::Change => "Membership change missed its deadline",
                    Phase::Resolved => "Resolved notification missed its deadline",
                });
            }
        }
    }

    fn completed(&self) -> Option<DateTime<Utc>> {
        if self.error.is_some()
            || self.checks.iter().any(|check| check.received_at.is_none())
            || (self.scenario == Scenario::Deduplication && self.refreshes != 2)
        {
            return None;
        }
        self.checks.iter().filter_map(|c| c.received_at).max()
    }

    fn observe(
        &mut self,
        key: Option<&[u8]>,
        event: &Notification,
        now: DateTime<Utc>,
    ) -> Result<(), &'static str> {
        self.check_deadlines(now);
        let probe = Probe {
            scenario: self.scenario,
            id: self.id,
            start: self.started_at,
        };
        let team = event.team.as_deref().unwrap_or_default();
        if event.version != Notification::VERSION
            || event.id.sequence == 0
            || event.id.epoch.is_nil()
            || !self.scenario.teams().contains(&team)
            || event.node != self.scenario.node()
            || event.group_key != probe.key(team)
            || key != Some(event.group_key.as_bytes())
            || json!(event.group_labels) != probe.group_labels()
            || event.receivers.len() != 1
            || event.receivers.get("canary").map(String::as_str) != Some("verifier")
        {
            return Err("Unexpected team, route, receiver or Kafka key");
        }
        // The two teams can land on different partitions. Order only within a group.
        for previous in self
            .checks
            .iter()
            .filter(|check| check.team == team)
            .filter_map(|c| c.notification)
        {
            if previous == event.id {
                self.replays += 1;
                return Ok(());
            }
            if previous.epoch != event.id.epoch || previous.sequence > event.id.sequence {
                return Err("Out-of-order notification");
            }
        }
        let check = self
            .checks
            .iter_mut()
            .find(|c| c.team == team && c.received_at.is_none())
            .ok_or("Unexpected duplicate notification")?;
        if check.sent_at.is_none() && event.status == Status::Firing {
            return Err("Unexpected extra firing notification");
        }
        check.observe(probe, event, now)
    }

    // Preserve the original top-level heartbeat API for existing clients.
    fn heartbeat(&self) -> Value {
        let first = &self.checks[0];
        let last = &self.checks[1];
        json!({"id":self.id,"startedAt":self.started_at,"resolveAt":last.sent_at,
            "firingMs":first.latency_ms,"resolvedMs":last.latency_ms,
            "firingAfterFlushMs":first.after_flush_ms,"resolvedAfterFlushMs":last.after_flush_ms,
            "error":self.error,"replays":self.replays})
    }
}

pub struct History {
    scenario: Scenario,
    pub cycles: VecDeque<Cycle>,
}

impl History {
    pub fn begin(&mut self, probe: Probe) {
        // Preserve missed deadlines even when nobody polled the verifier.
        if let Some(previous) = self.cycles.front_mut() {
            previous.check_deadlines(probe.start);
        }
        self.cycles.push_front(Cycle::new(probe));
        self.cycles.truncate(HISTORY);
    }

    fn last_outcome(&self) -> Option<&'static str> {
        self.cycles.iter().find_map(|cycle| {
            if cycle.error.is_some() {
                Some("failed")
            } else {
                cycle.completed().map(|_| "healthy")
            }
        })
    }

    fn health(&self, now: DateTime<Utc>, kafka_error: bool) -> &'static str {
        if kafka_error
            || self.cycles.front().is_some_and(|c| {
                now > c.started_at + TimeDelta::seconds(self.scenario.period() + DEADLINE)
            })
        {
            return "failed";
        }
        self.last_outcome().unwrap_or("starting")
    }

    fn last_success(&self) -> Option<DateTime<Utc>> {
        self.cycles.iter().find_map(Cycle::completed)
    }
}

pub struct Monitor {
    histories: [History; ALL.len()],
    pub kafka_error: bool,
    pub assigned: bool,
}

impl Default for Monitor {
    fn default() -> Self {
        Self {
            histories: ALL.map(|scenario| History {
                scenario,
                cycles: VecDeque::new(),
            }),
            kafka_error: false,
            assigned: false,
        }
    }
}

impl Monitor {
    pub fn history(&mut self, scenario: Scenario) -> &mut History {
        self.histories
            .iter_mut()
            .find(|h| h.scenario == scenario)
            .unwrap()
    }

    pub fn record(&mut self, key: Option<&[u8]>, event: &Notification, now: DateTime<Utc>) {
        // One Kafka record may contain many members sharing the same ID.
        let ids: HashSet<_> = std::iter::once(&event.common_labels)
            .chain(event.alerts.iter().map(|a| &a.labels))
            .filter_map(|labels| labels.get("canary_id")?.parse::<Uuid>().ok())
            .collect();
        if ids.is_empty() {
            return;
        }
        for cycle in self.histories.iter_mut().flat_map(|h| &mut h.cycles) {
            if ids.contains(&cycle.id)
                && let Err(reason) = cycle.observe(key, event, now)
            {
                cycle.error.get_or_insert(reason);
            }
        }
    }

    fn health(&mut self, now: DateTime<Utc>) -> &'static str {
        for history in &mut self.histories {
            if let Some(cycle) = history.cycles.front_mut() {
                cycle.check_deadlines(now);
            }
        }
        if self
            .histories
            .iter()
            .any(|h| h.health(now, self.kafka_error) == "failed")
        {
            "failed"
        } else if self
            .histories
            .iter()
            .all(|h| h.health(now, self.kafka_error) == "healthy")
        {
            "healthy"
        } else {
            "starting"
        }
    }

    pub fn metrics(&mut self, now: DateTime<Utc>) -> String {
        use std::fmt::Write;
        let healthy = u8::from(self.health(now) == "healthy");
        let last = |h: &History| h.last_success().map_or(0, |t| t.timestamp());
        let oldest = self.histories.iter().map(last).min().unwrap_or(0);
        let mut metrics = format!(
            "alertmanager_canary_healthy {healthy}\nalertmanager_canary_last_success_timestamp_seconds {oldest}\n"
        );
        for h in &self.histories {
            let name = h.scenario.node();
            let ok = u8::from(h.health(now, self.kafka_error) == "healthy");
            writeln!(
                metrics,
                "alertmanager_canary_scenario_healthy{{scenario=\"{name}\"}} {ok}"
            )
            .unwrap();
            writeln!(metrics, "alertmanager_canary_scenario_last_success_timestamp_seconds{{scenario=\"{name}\"}} {}", last(h)).unwrap();
        }
        metrics
    }

    pub fn snapshot(&mut self, now: DateTime<Utc>) -> Value {
        let health = self.health(now);
        let scenarios: Vec<_> = self
            .histories
            .iter()
            .map(|h| {
                json!({
                    "name":h.scenario.node(), "intervalSeconds":h.scenario.period(),
                    "health":h.health(now, self.kafka_error), "lastOutcome":h.last_outcome(), "lastSuccess":h.last_success(),"cycles":h.cycles,
                })
            })
            .collect();
        let heartbeat: Vec<_> = self.histories[0]
            .cycles
            .iter()
            .map(Cycle::heartbeat)
            .collect();
        json!({"health":health,"kafkaError":self.kafka_error,"scenarios":scenarios,
            "cycles":heartbeat,"intervalSeconds":Scenario::Heartbeat.period(),
            "resolveAfterSeconds":HOLD,"deadlineSeconds":DEADLINE})
    }
}

#[cfg(test)]
mod tests;
