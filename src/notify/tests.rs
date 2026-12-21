use std::{collections::BTreeSet, sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};

use super::{Change, FlushAlerts, transition, transition::Priority};
use crate::queue::Notification;
use crate::{
    alerts::{Alert, Fingerprint, test_support::labels},
    config::{self, RouteConfig},
    dispatch::{Flush, Router},
    store::NotificationEntry,
};

const URL: &str = "http://alertmanager.internal:9093";
const REPEAT: Duration = Duration::from_secs(25);

fn at(seconds: i64) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-01-01T10:00:00Z")
        .unwrap()
        .to_utc()
        + TimeDelta::seconds(seconds)
}

fn alert(node: &str, start: i64, end: i64) -> Arc<Alert> {
    Arc::new(Alert {
        labels: Arc::new(labels(&[
            ("alertname", "Down"),
            ("cluster", "a"),
            ("node", node),
        ])),
        annotations: [("summary".into(), format!("{node} is down"))].into(),
        generator_url: "http://prometheus.internal/graph".into(),
        starts_at: at(start),
        ends_at: at(end),
        ends_at_defaulted: false,
        updated_at: at(start),
        revision: 0,
    })
}

fn fingerprints(alerts: &[Arc<Alert>]) -> BTreeSet<Fingerprint> {
    alerts.iter().map(|a| a.labels.fingerprint()).collect()
}

fn entry(firing: BTreeSet<Fingerprint>, now: DateTime<Utc>) -> NotificationEntry {
    NotificationEntry {
        group_key: r#"shared/fallback:{alertname="Down"}"#.into(),
        firing: firing
            .into_iter()
            .map(|fp| {
                (
                    fp,
                    crate::store::FiringMember {
                        starts_at_ms: at(0).timestamp_millis(),
                        expires_at_ms: at(3600).timestamp_millis(),
                        needs_announcement: false,
                    },
                )
            })
            .collect(),
        notified_at: now,
        updated_at: now,
        expires_at: now + TimeDelta::hours(1),
    }
}

fn run(
    entry: Option<&NotificationEntry>,
    firing: &[Arc<Alert>],
    resolved: &[Arc<Alert>],
    muted_resolved: &[Arc<Alert>],
    seconds: i64,
) -> Option<Change> {
    let alerts = FlushAlerts {
        firing: firing.to_vec(),
        resolved: resolved.to_vec(),
        muted_resolved: muted_resolved.to_vec(),
        ..Default::default()
    };
    let mut group = flush(
        firing
            .iter()
            .chain(resolved)
            .chain(muted_resolved)
            .cloned()
            .collect(),
        at(seconds),
    );
    let route = Arc::make_mut(&mut group.route);
    route.options.repeat_interval = REPEAT;
    route.options.group_interval = Duration::from_secs(10);
    transition(
        &group,
        &alerts,
        entry,
        at(seconds),
        Duration::from_secs(3600),
    )
}

fn sent(
    decision: Option<Change>,
    expected_alerts: &[Arc<Alert>],
    expected_firing: &[Arc<Alert>],
) -> BTreeSet<Fingerprint> {
    let change = decision.expect("expected a send");
    assert_eq!(change.outgoing.len(), expected_alerts.len());
    for ((_, actual), expected) in change.outgoing.iter().zip(expected_alerts) {
        assert!(Arc::ptr_eq(actual, expected));
    }
    let firing = fingerprints(expected_firing);
    for fp in &firing {
        assert!(change.next.firing.contains_key(fp));
    }
    firing
}

fn snapshot(
    flush: &Flush,
    alerts: &[Arc<Alert>],
    url: &str,
    previous: Option<&NotificationEntry>,
    limit: usize,
) -> Result<Notification, super::snapshot::SnapshotError> {
    let outgoing = alerts
        .iter()
        .map(|a| {
            let p = if !a.is_firing(flush.now) {
                Priority::Resolved
            } else if previous.is_some_and(|e| e.firing.contains_key(&a.labels.fingerprint())) {
                Priority::Repeat
            } else {
                Priority::New
            };
            (p, a.clone())
        })
        .collect();
    Notification::snapshot(flush, outgoing, url, limit)
}

#[test]
fn notification_lifecycle() {
    let a = alert("n1", 0, 30);
    let b = alert("n2", 20, 70);
    let a_again = alert("n1", 80, 100);
    let first = [a.clone()];
    let both = [a.clone(), b.clone()];
    let remaining = [b.clone()];
    let firing_again = [a_again];

    let firing = sent(run(None, &first, &[], &[], 0), &first, &first);
    let log = entry(firing, at(0));
    assert!(run(Some(&log), &first, &[], &[], 10).is_none());

    let firing = sent(run(Some(&log), &both, &[], &[], 20), &both, &both);
    let log = entry(firing, at(20));
    let firing = sent(
        run(Some(&log), &remaining, &first, &[], 30),
        &[b, a],
        &remaining,
    );
    let log = entry(firing, at(30));

    // With 10-second group flushes, the 25-second repeat first applies at t=60.
    for seconds in [40, 50] {
        assert!(run(Some(&log), &remaining, &[], &[], seconds).is_none());
    }
    sent(
        run(Some(&log), &remaining, &[], &[], 55),
        &remaining,
        &remaining,
    );
    let firing = sent(
        run(Some(&log), &remaining, &[], &[], 60),
        &remaining,
        &remaining,
    );
    let log = entry(firing, at(60));

    let firing = sent(run(Some(&log), &[], &remaining, &[], 70), &remaining, &[]);
    let log = entry(firing, at(70));
    sent(
        run(Some(&log), &firing_again, &[], &[], 80),
        &firing_again,
        &firing_again,
    );
}

#[test]
fn unnotified_resolutions_and_empty_repeats_are_skipped() {
    let resolved = [alert("n1", 0, 10)];
    assert!(run(None, &[], &resolved, &[], 10).is_none());
    let log = entry(fingerprints(&[alert("n2", 0, 100)]), at(0));
    assert!(run(Some(&log), &[], &resolved, &[], 25).is_none());
}

#[test]
fn records_resolutions_without_sending_when_muted() {
    let unmuted = [alert("n1", 0, 10)];
    let muted = [alert("n2", 0, 10)];
    let still_firing = [alert("n3", 0, 100)];
    let log = entry(
        fingerprints(&[
            unmuted[0].clone(),
            muted[0].clone(),
            still_firing[0].clone(),
        ]),
        at(0),
    );

    let expected = fingerprints(&[unmuted[0].clone(), still_firing[0].clone()]);
    let change = run(Some(&log), &[], &[], &muted, 25).unwrap();
    assert!(change.outgoing.is_empty());
    let updated = change.next;
    assert_eq!(
        updated.firing.keys().copied().collect::<BTreeSet<_>>(),
        expected
    );

    // Unmuting after resolution never sends the ended alert.
    assert!(run(Some(&updated), &[], &muted, &[], 30).is_none());
    let firing_again = [alert("n2", 35, 100)];
    sent(
        run(Some(&updated), &firing_again, &[], &[], 35),
        &firing_again,
        &firing_again,
    );
}

#[test]
fn sending_takes_precedence_over_recording_and_filters_resolutions() {
    let known_resolved = [alert("n1", 0, 10), alert("n2", 0, 10), alert("n3", 0, 10)];
    let log = entry(fingerprints(&known_resolved), at(0));
    let firing = [alert("n4", 10, 100)];
    let resolved = [known_resolved[0].clone(), alert("n5", 0, 10)];
    let muted = &known_resolved[1..2];

    sent(
        run(Some(&log), &firing, &resolved, muted, 10),
        &[firing[0].clone(), resolved[0].clone()],
        &firing,
    );

    // An expired repeat interval takes precedence over recording muted resolutions.
    let log = entry(fingerprints(&[firing[0].clone(), muted[0].clone()]), at(0));
    sent(run(Some(&log), &firing, &[], muted, 25), &firing, &firing);
}

#[test]
fn unmuted_firing_alert_sends_when_forgotten_or_repeat_is_due() {
    let unmuted = [alert("n1", 0, 100)];
    let original = entry(fingerprints(&unmuted), at(0));
    assert!(run(Some(&original), &[], &[], &[], 10).is_none());
    assert!(run(Some(&original), &unmuted, &[], &[], 24).is_none());
    sent(
        run(Some(&original), &unmuted, &[], &[], 25),
        &unmuted,
        &unmuted,
    );

    let other = [alert("n2", 10, 100)];
    let firing = sent(run(Some(&original), &other, &[], &[], 10), &other, &other);
    let updated = entry(firing, at(10));
    let both = [unmuted[0].clone(), other[0].clone()];
    sent(run(Some(&updated), &both, &[], &[], 20), &both, &both);
}

#[test]
fn unreplayed_members_keep_their_original_deadlines() {
    let a = alert("a", 0, 9000);
    let b = alert("b", 0, 9000);
    let fp = b.labels.fingerprint();
    let mut previous = entry(fingerprints(&[a.clone(), b]), at(0));
    let retired = run(Some(&previous), &[], &[], &[alert("a", 0, 1)], 1)
        .unwrap()
        .next;
    assert_eq!(
        retired.firing[&fp].expires_at_ms,
        at(3600).timestamp_millis()
    );
    for time in [25, 3500] {
        let change = run(Some(&previous), std::slice::from_ref(&a), &[], &[], time).unwrap();
        previous = serde_json::from_slice(&serde_json::to_vec(&change.next).unwrap()).unwrap();
        assert_eq!(
            previous.firing[&fp].expires_at_ms,
            at(3600).timestamp_millis()
        );
    }
    let sent = run(Some(&previous), &[a], &[], &[], 3600).unwrap();
    assert!(!sent.next.firing.contains_key(&fp));
}

fn flush(alerts: Vec<Arc<Alert>>, now: DateTime<Utc>) -> Flush {
    let config = config::general_fixture(
        "route: {name: fallback, receivers: {slack: db}, group_by: [alertname]}",
    )
    .unwrap();
    let route = config.route.clone();
    let group_labels = alerts
        .first()
        .map(|a| route.group_labels(&a.labels))
        .unwrap_or_default();
    Flush {
        sources: Default::default(),
        group_key: route.group_key(&group_labels),
        group_labels,
        route,
        alerts,
        now,
    }
}

#[test]
fn snapshot_round_trips_with_frozen_status() {
    let flush = flush(vec![alert("n1", 0, 100)], at(0));
    let event = snapshot(&flush, &flush.alerts, URL, None, usize::MAX).unwrap();
    let json = serde_json::to_value(&event).unwrap();
    assert_eq!(json["version"], 4);
    assert_eq!(json["team"], serde_json::Value::Null);
    assert_eq!(json["node"], "fallback");
    assert_eq!(json["receivers"]["slack"], "db");
    assert_eq!(json["alerts"][0]["endsAt"], "2026-01-01T10:01:40.000Z");
    assert_eq!(json["alerts"][0]["labels"], serde_json::json!({}));
    assert_eq!(json["alerts"][0]["annotations"], serde_json::json!({}));
    assert_eq!(&event.common_labels, flush.alerts[0].labels.as_map());
    assert_eq!(event.common_annotations, flush.alerts[0].annotations);
    assert_eq!(serde_json::from_value::<Notification>(json).unwrap(), event);
}

#[test]
fn message_includes_all_selected_alerts_and_computes_status_across_the_group() {
    let annotated = |node, start, end| {
        let mut alert = alert(node, start, end);
        Arc::make_mut(&mut alert)
            .annotations
            .insert("runbook".into(), "check nodes".into());
        alert
    };
    let a = annotated("n1", 0, 60);
    let b = annotated("n2", 0, 60);
    let mut later = annotated("n3", 5, 60);
    Arc::make_mut(&mut later)
        .annotations
        .insert("detail".into(), "only on n3".into());
    let resolved = annotated("n4", -5, 20);
    let mut tied = [&a, &b];
    tied.sort_by_key(|a| a.labels.fingerprint());
    let flush = flush(
        vec![
            resolved.clone(),
            later.clone(),
            tied[1].clone(),
            tied[0].clone(),
        ],
        at(20),
    );

    let event = snapshot(&flush, &flush.alerts, URL, None, usize::MAX).unwrap();
    let message = serde_json::to_value(&event).unwrap();
    assert_eq!(message["status"], "firing");
    assert_eq!(
        message["commonLabels"],
        serde_json::json!({"alertname": "Down", "cluster": "a"})
    );
    assert_eq!(
        message["commonAnnotations"],
        serde_json::json!({"runbook": "check nodes"})
    );
    let alerts = message["alerts"].as_array().unwrap();
    let expected = [&resolved, tied[0], tied[1], &later];
    assert_eq!(alerts.len(), expected.len());
    assert_eq!(alerts[0]["status"], "resolved");
    assert_eq!(alerts[1]["status"], "firing");
    for (member, expected) in event.alerts.iter().zip(expected) {
        assert_eq!(
            member.fingerprint,
            expected.labels.fingerprint().to_string()
        );
        assert_eq!(member.labels.len(), 1);
        assert!(!member.annotations.contains_key("runbook"));
        assert_eq!(&event.full_labels(member), expected.labels.as_map());
        assert_eq!(event.full_annotations(member), expected.annotations);
    }

    // An alert ending exactly at flush time is resolved, even with only resolved alerts selected.
    let selected = [resolved];
    let message =
        serde_json::to_value(snapshot(&flush, &selected, URL, None, usize::MAX).unwrap()).unwrap();
    assert_eq!(message["status"], "resolved");
    assert_eq!(message["alerts"][0]["status"], "resolved");
    assert_eq!(message["alerts"][0]["endsAt"], "2026-01-01T10:00:20.000Z");
}

#[test]
fn time_muting_combines_matching_mute_intervals_with_inactive_schedules() {
    let mut config = config::general_fixture(
        r#"
route:
  name: fallback
  receivers: {slack: db}
time_intervals:
  - name: morning
    time_intervals: [{times: [{start_time: "09:00", end_time: "11:00"}]}]
  - name: midday
    time_intervals: [{times: [{start_time: "10:00", end_time: "12:00"}]}]
  - name: afternoon
    time_intervals: [{times: [{start_time: "13:00", end_time: "17:00"}]}]
  - name: office
    time_intervals: [{times: [{start_time: "11:00", end_time: "15:00"}]}]
"#,
    )
    .unwrap();
    config::add_test_team(
        &mut config,
        r#"route:
  name: root
  routes:
    - name: down
      selector: 'labels.alertname == "Down"'
      receivers: {slack: shared/db}
      mute_time_intervals: [morning, midday]
      active_time_intervals: [afternoon, office]
"#,
    )
    .unwrap();
    let router = Router::from_config(&config);
    let route = router.find(&labels(&[("alertname", "Down")])).remove(0);
    let root = router.find(&labels(&[("alertname", "Up")])).remove(0);

    assert!(root.muted_by_time(at(0)).is_empty());
    assert_eq!(
        route.muted_by_time(at(0)),
        ["morning", "midday", "afternoon", "office"]
    );
    assert_eq!(route.muted_by_time(at(3600)), ["midday"]);
    assert!(route.muted_by_time(at(7200)).is_empty());
    assert_eq!(route.muted_by_time(at(7 * 3600)), ["afternoon", "office"]);

    let mute_only = RouteConfig {
        mute_time_intervals: vec![config.time_intervals["morning"].clone()],
        ..RouteConfig::default()
    };
    config.route = mute_only.into_fallback();
    let route = Router::from_config(&config)
        .find(&labels(&[("alertname", "Up")]))
        .remove(0);
    assert_eq!(route.muted_by_time(at(0)), ["morning"]);
    assert!(route.muted_by_time(at(3600)).is_empty());
}

#[test]
fn external_url_normalizes_the_path_only() {
    let url = url::Url::parse("https://example.org/am/?q=/").unwrap();
    assert_eq!(
        super::normalize_external_url(&url),
        "https://example.org/am?q=/"
    );
}

#[test]
fn history_expires_before_purge_and_retirement_cannot_revive_a_member() {
    let a = alert("a", 0, 1);
    let b = alert("b", 0, 100);
    let mut old = entry(fingerprints(&[a.clone(), b.clone()]), at(40));
    old.expires_at = at(90);
    old.firing
        .get_mut(&b.labels.fingerprint())
        .unwrap()
        .expires_at_ms = at(50).timestamp_millis();
    let muted = [a.clone()];
    let firing = [b];
    let retired = run(Some(&old), &[], &[], &muted, 51).unwrap().next;
    assert!(retired.firing.is_empty());
    sent(run(Some(&old), &firing, &[], &muted, 51), &firing, &firing);
    assert!(run(Some(&old), &[], &[a], &[], 90).is_none());
}

mod publishing;

#[test]
fn a_sibling_publication_does_not_forget_muted_firings() {
    let a = alert("a", 0, 10);
    let b = alert("b", 0, 90);
    let hidden = alert("never-published", 0, 10);
    let old = entry(fingerprints(std::slice::from_ref(&a)), at(0));
    let group = flush(vec![a.clone(), b.clone(), hidden.clone()], at(5));
    let classified = FlushAlerts {
        firing: vec![b],
        muted_firing: vec![a.labels.fingerprint(), hidden.labels.fingerprint()],
        ..Default::default()
    };
    let saved = transition(&group, &classified, Some(&old), at(5), REPEAT)
        .unwrap()
        .next;
    assert!(
        !run(Some(&saved), std::slice::from_ref(&a), &[], &[], 6)
            .unwrap()
            .outgoing
            .is_empty()
    );
    sent(
        run(Some(&saved), &[], &[a.clone(), hidden], &[], 11),
        &[a],
        &[],
    );
}

#[test]
fn shorter_intervals_preserve_unseen_member_deadline() {
    let a = alert("a", 0, 9000);
    let b = alert("b", 0, 9000);
    let fp = b.labels.fingerprint();
    let original = entry(fingerprints(&[a.clone(), b]), at(0));
    let observed = a.labels.fingerprint();
    let mut partial = flush(vec![a.clone()], at(10));
    let opts = &mut Arc::make_mut(&mut partial.route).options;
    opts.group_interval = Duration::from_secs(1);
    opts.repeat_interval = Duration::from_secs(10);
    let classified = FlushAlerts {
        firing: vec![a],
        ..Default::default()
    };
    let persisted = transition(
        &partial,
        &classified,
        Some(&original),
        at(10),
        Duration::from_secs(60),
    )
    .unwrap()
    .next;
    assert_eq!(
        persisted.firing[&fp].expires_at_ms,
        at(3600).timestamp_millis()
    );
    assert_eq!(persisted.expires_at, at(3600));
    assert_eq!(
        persisted.firing[&observed].expires_at_ms,
        at(70).timestamp_millis()
    );
}

#[test]
fn stale_muted_and_visible_resolutions_preserve_newer_history_on_sibling_send() {
    let old = run(None, &[alert("a", 10, 99)], &[], &[], 10).unwrap().next;
    let stale = [alert("a", 0, 5)];
    let fp = stale[0].labels.fingerprint();
    for (visible, muted) in [(&stale[..], &[][..]), (&[][..], &stale[..])] {
        let change = run(Some(&old), &[alert("b", 0, 99)], visible, muted, 20).unwrap();
        assert_eq!(change.outgoing.len(), 1);
        assert_eq!(change.next.firing[&fp], old.firing[&fp]);
    }
}

#[test]
fn byte_budget_prioritizes_changes_and_counts_exact_json_bytes() {
    let repeat = alert("repeat", -10, 100);
    let resolved = alert("ended", -5, 2);
    let new = alert("new-東京\"\n", 0, 100);
    let previous = entry(fingerprints(&[repeat.clone(), resolved.clone()]), at(0));
    let group = flush(vec![repeat, resolved, new], at(3));
    let snapshot = |limit| snapshot(&group, &group.alerts, URL, Some(&previous), limit).unwrap();
    let full = snapshot(usize::MAX);
    let len = |event: &Notification| serde_json::to_vec(event).unwrap().len();
    assert_eq!(
        (
            full.firing_count,
            full.resolved_count,
            full.truncated_alerts
        ),
        (2, 1, 0)
    );
    for omitted in 0..=3 {
        // The oldest is a repeat, followed by a resolution, then a new firing.
        let mut expected = full.clone();
        expected.alerts.drain(..omitted);
        expected.truncated_alerts = omitted;
        let limit = len(&expected);
        let actual = snapshot(limit);
        assert_eq!(len(&actual), limit);
        assert_eq!(actual.alerts, expected.alerts);
        assert_eq!(actual.truncated_alerts, omitted);
        assert_eq!(actual.common_labels, full.common_labels);
        assert_eq!(actual.common_annotations, full.common_annotations);
        assert_eq!(actual.status, crate::queue::Status::Firing);
        assert!(len(&snapshot(limit - 1)) < limit);
    }
}

#[test]
fn omits_large_members_and_accounts_for_changes_in_truncation_digits() {
    let mut huge = alert("large", -1, 100);
    Arc::make_mut(&mut huge).generator_url = "x".repeat(5000);
    let mut members = vec![huge];
    members.extend((0..10).map(|index| alert(&format!("n{index}"), index, 100)));
    let group = flush(members, at(10));
    let snapshot = |limit| snapshot(&group, &group.alerts, URL, None, limit).unwrap();
    let mut expected = snapshot(usize::MAX);
    expected.alerts = expected.alerts[1..3].to_vec();
    expected.truncated_alerts = 9;
    let limit = serde_json::to_vec(&expected).unwrap().len();
    let actual = snapshot(limit);
    assert_eq!(actual.alerts, expected.alerts);
    assert_eq!(actual.truncated_alerts, 9);
    assert_eq!(actual.firing_count, 11);
    assert_eq!(snapshot(limit - 1).truncated_alerts, 10);
}
