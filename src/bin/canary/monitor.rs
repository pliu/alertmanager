//! The expected route is independent of the Alertmanager router. An HTTP
//! success never counts as delivery. Only the matching Kafka records do.
use alertmanager::notification_event::{Notification, NotificationId, Status};
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::VecDeque;
use uuid::Uuid;

pub const PERIOD: i64 = 120;
pub const HOLD: i64 = 60;
const DEADLINE: i64 = 45;
const HISTORY: usize = 30;
const KEY: &str = r#"team/canary/heartbeat:{alertname="AlertmanagerCanary", cluster="kind"}"#;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Cycle {
    pub id: Uuid,
    pub started_at: DateTime<Utc>,
    pub resolve_at: Option<DateTime<Utc>>,
    pub firing_ms: Option<i64>,
    pub resolved_ms: Option<i64>,
    pub firing_after_flush_ms: Option<i64>,
    pub resolved_after_flush_ms: Option<i64>,
    pub error: Option<&'static str>,
    pub replays: u32,
    #[serde(skip)]
    ids: [Option<NotificationId>; 2],
}

impl Cycle {
    pub fn new(now: DateTime<Utc>) -> Self {
        Self {
            id: Uuid::new_v4(),
            started_at: now,
            resolve_at: None,
            firing_ms: None,
            resolved_ms: None,
            firing_after_flush_ms: None,
            resolved_after_flush_ms: None,
            error: None,
            replays: 0,
            ids: [None; 2],
        }
    }

    pub fn payload(&self) -> Value {
        // Expire even if the sender is killed. Expiry is after both deadlines.
        let end = self
            .resolve_at
            .unwrap_or(self.started_at + TimeDelta::seconds(110));
        json!([{
            "labels": {"alertname":"AlertmanagerCanary", "cluster":"kind",
                "severity":"info","service":"canary","synthetic":"true","canary_id":self.id},
            "annotations":{"summary":"Synthetic notification delivery check"},
            "startsAt": self.started_at.to_rfc3339_opts(SecondsFormat::Millis,true),
            "endsAt": end.to_rfc3339_opts(SecondsFormat::Millis,true)
        }])
    }

    fn check_deadline(&mut self, now: DateTime<Utc>) {
        let overdue = |at| now > at + TimeDelta::seconds(DEADLINE);
        if self.firing_ms.is_none() && overdue(self.started_at) {
            self.error
                .get_or_insert("Firing notification missed its deadline");
        } else if self.resolved_ms.is_none() && self.resolve_at.is_some_and(overdue) {
            self.error
                .get_or_insert("Resolved notification missed its deadline");
        }
    }

    fn observe(&mut self, key: Option<&[u8]>, event: &Notification, now: DateTime<Utc>) {
        self.check_deadline(now);
        if self.ids.contains(&Some(event.id)) {
            self.replays += 1;
            return;
        }
        let firing = event.status == Status::Firing;
        let index = usize::from(!firing);
        if self.ids[index].is_some() {
            self.error
                .get_or_insert("Unexpected duplicate notification");
            return;
        }
        if event.version != Notification::VERSION
            || event.id.sequence == 0
            || event.id.epoch.is_nil()
            || event.group_key != KEY
            || key != Some(KEY.as_bytes())
            || event.team.as_deref() != Some("canary")
            || event.node != "heartbeat"
            || event.receivers.len() != 1
            || event.receivers.get("canary").map(String::as_str) != Some("verifier")
            || event.truncated_alerts != 0
            || event.alerts.len() != 1
            || event.firing_count != usize::from(firing)
            || event.resolved_count != index
            || event.alerts[0].status != event.status
            || event.alerts[0].starts_at.timestamp_millis() != self.started_at.timestamp_millis()
            || json!(event.group_labels)
                != json!({"alertname":"AlertmanagerCanary","cluster":"kind"})
            || json!(event.full_labels(&event.alerts[0])) != self.payload()[0]["labels"]
        {
            self.error
                .get_or_insert("Unexpected route, key or notification payload");
            return;
        }
        // created_at is the dispatcher's flush time. Ignore negative samples
        // if the two hosts' wall clocks disagree.
        let elapsed = (now - event.created_at).num_milliseconds();
        let after_flush = (elapsed >= 0).then_some(elapsed);
        if firing {
            self.firing_ms = Some((now - self.started_at).num_milliseconds());
            self.firing_after_flush_ms = after_flush;
        } else if let (Some(start), Some(first)) = (self.resolve_at, self.ids[0])
            && event.alerts[0].ends_at.timestamp_millis() == start.timestamp_millis()
            && first.epoch == event.id.epoch
            && first.sequence < event.id.sequence
        {
            self.resolved_ms = Some((now - start).num_milliseconds());
            self.resolved_after_flush_ms = after_flush;
        } else {
            self.error.get_or_insert("Resolution out of order");
            return;
        }
        self.ids[index] = Some(event.id);
    }
}

pub fn safe_route(preview: &Value) -> bool {
    preview.as_array().is_some_and(|items| items.len() == 1)
        && preview[0]["selectorErrors"] == json!([])
        && preview[0]["groups"]
            == json!([{
                "team":"canary","node":"heartbeat","groupKey":KEY,
                "labels":{"alertname":"AlertmanagerCanary","cluster":"kind"},
                "receivers":{"canary":"verifier"}
            }])
}

#[derive(Default)]
pub struct Monitor {
    pub cycles: VecDeque<Cycle>,
    pub kafka_error: bool,
    pub assigned: bool,
}

impl Monitor {
    pub fn begin(&mut self, cycle: Cycle) {
        self.cycles.push_front(cycle);
        self.cycles.truncate(HISTORY);
    }

    pub fn record(&mut self, key: Option<&[u8]>, event: &Notification, now: DateTime<Utc>) {
        for alert in &event.alerts {
            let Some(id) = alert
                .labels
                .get("canary_id")
                .or_else(|| event.common_labels.get("canary_id"))
                .and_then(|s| Uuid::parse_str(s).ok())
            else {
                continue;
            };
            if let Some(cycle) = self.cycles.iter_mut().find(|c| c.id == id) {
                cycle.observe(key, event, now);
            }
        }
    }

    fn health(&mut self, now: DateTime<Utc>) -> &'static str {
        let mut health = "starting";
        for cycle in &mut self.cycles {
            cycle.check_deadline(now);
        }
        if let Some(last) = self
            .cycles
            .iter()
            .find(|c| c.error.is_some() || c.resolved_ms.is_some())
        {
            health = if last.error.is_some() {
                "failed"
            } else {
                "healthy"
            };
        }
        if self.kafka_error
            || self.cycles.front().is_some_and(|c| {
                now > c.started_at + TimeDelta::seconds(PERIOD + DEADLINE)
                    || (c.resolve_at.is_none()
                        && now > c.started_at + TimeDelta::seconds(HOLD + DEADLINE))
            })
        {
            health = "failed";
        }
        health
    }

    pub fn metrics(&mut self, now: DateTime<Utc>) -> String {
        let healthy = u8::from(self.health(now) == "healthy");
        let last = self
            .cycles
            .iter()
            .find_map(|c| {
                if c.error.is_some() {
                    return None;
                }
                Some((c.resolve_at? + TimeDelta::milliseconds(c.resolved_ms?)).timestamp())
            })
            .unwrap_or(0);
        format!(
            "alertmanager_canary_healthy {healthy}\nalertmanager_canary_last_success_timestamp_seconds {last}\n"
        )
    }

    pub fn snapshot(&mut self, now: DateTime<Utc>) -> Value {
        let health = self.health(now);
        json!({"health":health, "kafkaError":self.kafka_error, "cycles":self.cycles,
            "intervalSeconds":PERIOD,"resolveAfterSeconds":HOLD,"deadlineSeconds":DEADLINE})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn firing(c: &Cycle) -> Notification {
        serde_json::from_value(json!({
            "version":4,"epoch":Uuid::new_v4(),"sequence":1,"createdAt":c.started_at,
            "groupKey":KEY,"team":"canary","node":"heartbeat","receivers":{"canary":"verifier"},
            "commonLabels":c.payload()[0]["labels"], "commonAnnotations":{},
            "groupLabels":{"alertname":"AlertmanagerCanary","cluster":"kind"},
            "alerts":[{"labels":{},"annotations":{},"startsAt":c.payload()[0]["startsAt"],
                "endsAt":c.payload()[0]["endsAt"],"status":"firing","fingerprint":"test","generatorURL":""}],
            "status":"firing","firingCount":1,"resolvedCount":0,"truncatedAlerts":0,"externalURL":""
        })).unwrap()
    }

    fn resolve(event: &mut Notification, end: DateTime<Utc>) {
        event.status = Status::Resolved;
        event.alerts[0].ends_at = end;
        event.alerts[0].status = Status::Resolved;
        event.firing_count = 0;
        event.resolved_count = 1;
        event.id.sequence += 1;
    }

    #[test]
    fn requires_two_ordered_records_and_distinguishes_replays() {
        let now = Utc::now();
        let mut m = Monitor::default();
        m.begin(Cycle::new(now));
        let key = Some(KEY.as_bytes());
        let mut event = firing(&m.cycles[0]);
        event.created_at = now + TimeDelta::milliseconds(4985);
        m.record(key, &firing(&Cycle::new(now)), now);
        assert!(m.cycles[0].firing_ms.is_none());
        m.record(key, &event, now + TimeDelta::seconds(5));
        m.record(key, &event, now + TimeDelta::seconds(6));
        assert_eq!(m.cycles[0].replays, 1);
        assert_eq!(m.cycles[0].firing_ms, Some(5000));
        assert_eq!(m.cycles[0].firing_after_flush_ms, Some(15));
        assert_eq!(m.snapshot(now)["health"], "starting");
        let end = now + TimeDelta::seconds(HOLD);
        m.cycles[0].resolve_at = Some(end);
        resolve(&mut event, end);
        event.created_at = end + TimeDelta::milliseconds(2980);
        m.record(key, &event, end + TimeDelta::seconds(3));
        assert_eq!(m.cycles[0].resolved_ms, Some(3000));
        assert_eq!(m.cycles[0].resolved_after_flush_ms, Some(20));
        assert_eq!(m.snapshot(end)["health"], "healthy");
        assert!(m.metrics(end).contains("alertmanager_canary_healthy 1"));
        assert_eq!(m.snapshot(end + TimeDelta::minutes(4))["health"], "failed");
        event.id.sequence += 1;
        m.record(key, &event, end + TimeDelta::seconds(6));
        assert_eq!(m.snapshot(end)["health"], "failed");
    }

    #[test]
    fn missing_late_misrouted_or_out_of_order_records_fail() {
        let now = Utc::now();
        let key = Some(KEY.as_bytes());
        for case in ["missing", "late", "route", "order", "key", "unresolved"] {
            let mut m = Monitor::default();
            m.begin(Cycle::new(now));
            let mut event = firing(&m.cycles[0]);
            let late = now + TimeDelta::seconds(DEADLINE + 1);
            match case {
                "missing" => (),
                "late" => m.record(key, &event, late),
                "route" => {
                    event
                        .receivers
                        .insert("slack".to_owned(), "unexpected".into());
                    m.record(key, &event, now);
                }
                "order" => {
                    resolve(&mut event, now);
                    m.record(key, &event, now);
                }
                "key" => m.record(None, &event, now),
                _ => {
                    m.record(key, &event, now);
                    m.cycles[0].resolve_at = Some(now);
                }
            }
            assert_eq!(m.snapshot(late)["health"], "failed", "{case}");
        }
    }

    #[test]
    fn refuses_additional_routes_and_selector_errors() {
        let mut preview = json!([{"groups":[{"team":"canary","node":"heartbeat","groupKey":KEY,
            "labels":{"alertname":"AlertmanagerCanary","cluster":"kind"},
            "receivers":{"canary":"verifier"}}],"selectorErrors":[]}]);
        assert!(safe_route(&preview));
        preview[0]["selectorErrors"] = json!(["bad selector"]);
        assert!(!safe_route(&preview));
        preview[0]["selectorErrors"] = json!([]);
        preview[0]["groups"]
            .as_array_mut()
            .unwrap()
            .push(json!({"team":"ops"}));
        assert!(!safe_route(&preview));
    }
}
