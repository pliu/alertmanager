use super::*;
use crate::scenario::Scenario::*;
use Status::{Firing, Resolved};

fn sec(seconds: i64) -> TimeDelta {
    TimeDelta::seconds(seconds)
}

// Build real wire-format notifications, including the split between common
// and per-alert labels. Member order is intentionally different from input.
fn record(
    probe: Probe,
    team: &str,
    sequence: u64,
    sent: DateTime<Utc>,
    members: &[(&str, Status)],
) -> Notification {
    let count = members
        .iter()
        .filter(|(_, status)| *status == Firing)
        .count();
    let mut common = probe.labels(members[0].0);
    let mut alerts = vec![];
    for &(member, status) in members.iter().rev() {
        let labels = probe.labels(member);
        common
            .as_object_mut()
            .unwrap()
            .retain(|name, value| labels[name] == *value);
        alerts.push(
            json!({"labels":labels,"annotations":{},"startsAt":probe.start,
            "endsAt":if status == Firing { probe.expiry() } else { sent },
            "status":status,"fingerprint":member,"generatorURL":""}),
        );
    }
    for alert in &mut alerts {
        alert["labels"]
            .as_object_mut()
            .unwrap()
            .retain(|name, _| common.get(name).is_none());
    }
    serde_json::from_value(json!({
        "version":4,"epoch":Uuid::from_u128(123),"sequence":sequence,"createdAt":sent+sec(5),
        "groupKey":probe.key(team),"team":team,"node":probe.scenario.node(),
        "receivers":{"canary":"verifier"},"commonLabels":common,"commonAnnotations":{},
        "groupLabels":probe.group_labels(),"alerts":alerts,"status":if count>0 {Firing} else {Resolved},
        "firingCount":count,"resolvedCount":members.len()-count,"truncatedAlerts":0,"externalURL":""
    })).unwrap()
}

fn receive(m: &mut Monitor, event: &Notification, now: DateTime<Utc>) {
    m.record(Some(event.group_key.as_bytes()), event, now);
}

fn probe(scenario: Scenario) -> Probe {
    Probe::new(scenario, DateTime::from_timestamp(1800000000, 0).unwrap())
}

#[test]
fn all_scenarios_must_pass_and_each_reports_latency_and_freshness() {
    let mut m = Monitor::default();
    let now = probe(Heartbeat).start;
    assert_eq!(m.snapshot(now)["health"], "starting");
    for (index, scenario) in ALL.iter().copied().enumerate() {
        let p = probe(scenario);
        m.history(scenario).begin(p);
        let cycle = &mut m.history(scenario).cycles[0];
        if scenario == Deduplication {
            cycle.refreshes = 2;
        }
        let steps: &[Members] = match scenario {
            Grouping => &[
                &[("A", Firing), ("B", Firing)],
                &[("A", Resolved), ("B", Resolved)],
            ],
            PartialResolution => &[
                &[("A", Firing), ("B", Firing)],
                &[("A", Resolved), ("B", Firing)],
                &[("B", Resolved)],
            ],
            _ => &[&[("alert", Firing)], &[("alert", Resolved)]],
        };
        for (n, members) in steps.iter().enumerate() {
            let sent = now + sec(n as i64 * HOLD);
            let phase = scenario.phases()[n];
            m.history(scenario).cycles[0].sent(phase, sent);
            // Peer records may precede primary records on the wire.
            for (i, team) in scenario.teams().iter().enumerate().rev() {
                let event = record(p, team, (index * 10 + n * 2 + i + 1) as u64, sent, members);
                let at = sent + TimeDelta::milliseconds(5015);
                receive(&mut m, &event, at);
                receive(&mut m, &event, at + sec(1));
            }
        }
        let cycle = &m.history(scenario).cycles[0];
        assert_eq!(cycle.error, None, "{scenario:?}");
        assert!(cycle.completed().is_some());
        assert_eq!(cycle.replays as usize, cycle.checks.len());
        assert!(
            cycle
                .checks
                .iter()
                .all(|c| c.after_flush_ms == Some(15) && c.latency_ms == Some(5015))
        );
    }
    let status = m.snapshot(now + sec(126));
    assert_eq!(status["scenarios"].as_array().unwrap().len(), 5);
    assert_eq!(status["health"], "healthy");
    assert_eq!(status["cycles"][0]["resolvedMs"], 5015);
    assert!(
        m.metrics(now + sec(126))
            .contains("alertmanager_canary_healthy 1")
    );
    m.kafka_error = true;
    let outage = m.snapshot(now + sec(126));
    assert_eq!(outage["health"], "failed");
    let gauges = m.metrics(now + sec(126));
    for scenario in outage["scenarios"].as_array().unwrap() {
        assert_eq!(scenario["health"], "failed");
        assert_eq!(scenario["lastOutcome"], "healthy");
        assert!(gauges.contains(&format!(
            "alertmanager_canary_scenario_healthy{{scenario={}}} 0",
            scenario["name"]
        )));
    }
    m.kafka_error = false;
    assert_eq!(m.snapshot(now + sec(126))["health"], "healthy");
    assert_eq!(m.snapshot(now + sec(166))["health"], "failed");
}

#[test]
fn rejects_split_groups_and_dropped_members() {
    for (scenario, bad) in [
        (Grouping, &[("A", Firing)][..]),
        (Grouping, &[("B", Firing), ("B", Firing)]),
        (PartialResolution, &[("A", Resolved)]),
    ] {
        let p = probe(scenario);
        let mut m = Monitor::default();
        m.history(scenario).begin(p);
        let mut sent = p.start;
        if scenario == PartialResolution {
            receive(
                &mut m,
                &record(p, "canary", 1, sent, &[("A", Firing), ("B", Firing)]),
                sent + sec(5),
            );
            sent += sec(HOLD);
            m.history(scenario).cycles[0].sent(Phase::Change, sent);
        }
        receive(&mut m, &record(p, "canary", 2, sent, bad), sent + sec(5));
        assert_eq!(
            m.snapshot(sent + sec(5))["health"],
            "failed",
            "{scenario:?}"
        );
    }
}

#[test]
fn duplicate_publication_fails_but_a_kafka_replay_does_not() {
    let p = probe(Deduplication);
    let mut m = Monitor::default();
    m.history(Deduplication).begin(p);
    let mut event = record(p, "canary", 1, p.start, &[("alert", Firing)]);
    receive(&mut m, &event, p.start + sec(5));
    receive(&mut m, &event, p.start + sec(6));
    assert_eq!(m.history(Deduplication).cycles[0].error, None);
    event.id.sequence += 1;
    receive(&mut m, &event, p.start + sec(20));
    assert_eq!(m.snapshot(p.start + sec(20))["health"], "failed");
}

#[test]
fn missing_team_and_late_records_fail_without_polling() {
    let p = probe(MultiTeam);
    let mut m = Monitor::default();
    m.history(MultiTeam).begin(p);
    receive(
        &mut m,
        &record(p, "canary", 1, p.start, &[("alert", Firing)]),
        p.start + sec(5),
    );
    assert_eq!(m.snapshot(p.start + sec(10))["health"], "starting");
    let late = p.start + sec(DEADLINE + 1);
    receive(
        &mut m,
        &record(p, "canary-peer", 2, p.start, &[("alert", Firing)]),
        late,
    );
    assert_eq!(m.snapshot(late)["health"], "failed");
    m.history(Grouping).begin(probe(Grouping));
    m.history(Grouping)
        .begin(Probe::new(Grouping, p.start + sec(120)));
    assert!(m.history(Grouping).cycles[1].error.is_some());
}

#[test]
fn ignores_unrelated_cycles_and_rejects_invalid_records() {
    for case in [
        "key",
        "receiver",
        "order",
        "epoch",
        "timestamp",
        "extra-team",
        "missing",
    ] {
        let p = probe(Heartbeat);
        let mut m = Monitor::default();
        m.history(Heartbeat).begin(p);
        let other = probe(Heartbeat);
        receive(
            &mut m,
            &record(other, "canary", 1, p.start, &[("alert", Firing)]),
            p.start + sec(5),
        );
        assert!(!m.history(Heartbeat).cycles[0].received_firing());
        let mut event = record(p, "canary", 2, p.start, &[("alert", Firing)]);
        match case {
            "missing" => {}
            "key" => m.record(None, &event, p.start + sec(5)),
            "order" | "epoch" => {
                receive(&mut m, &event, p.start + sec(5));
                let sent = p.start + sec(HOLD);
                m.history(Heartbeat).cycles[0].sent(Phase::Resolved, sent);
                event = record(p, "canary", 1, sent, &[("alert", Resolved)]);
                if case == "epoch" {
                    event.id.epoch = Uuid::new_v4();
                    event.id.sequence = 3;
                }
                receive(&mut m, &event, sent + sec(5));
            }
            _ => {
                match case {
                    "receiver" => {
                        event.receivers.insert("slack".into(), "bad".into());
                    }
                    "timestamp" => event.alerts[0].starts_at += sec(1),
                    _ => event.team = Some("platform".into()),
                }
                receive(&mut m, &event, p.start + sec(5));
            }
        }
        assert_eq!(m.snapshot(p.start + sec(66))["health"], "failed", "{case}");
    }
}

#[test]
fn preview_requires_every_member_and_only_the_intended_routes() {
    let p = probe(MultiTeam);
    let group = |team: &str| {
        json!({"team":team,"node":"multi-team","groupKey":p.key(team),
        "labels":p.group_labels(),"receivers":{"canary":"verifier"}})
    };
    let mut preview =
        json!([{"groups":[group("canary-peer"),group("canary")],"selectorErrors":[]}]);
    assert!(p.safe_route(&preview, 1));
    assert!(!p.safe_route(&preview, 2));
    preview[0]["selectorErrors"] = json!(["bad selector"]);
    assert!(!p.safe_route(&preview, 1));
    preview[0]["selectorErrors"] = json!([]);
    preview[0]["groups"][0] = group("canary");
    assert!(!p.safe_route(&preview, 1));
    preview[0]["groups"][0] = group("platform");
    assert!(!p.safe_route(&preview, 1));
}
