use std::{collections::BTreeSet, path::Path, sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};

use super::{DecideInput, Decision, decide, message::WebhookMessage, muted_by_time};
use crate::{
    alerts::{Alert, Fingerprint, test_support::labels},
    config::{self, RouteConfig},
    dispatch::{Flush, Router},
    store::{NotificationEntry, NotificationKey},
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
        unseen_until_ms: Default::default(),
        destination: Some([1; 32]),
        key: NotificationKey {
            group_key: r#"{}:{alertname="Down"}"#.into(),
            receiver: "db".into(),
            integration: "webhook[0]".into(),
        },
        firing,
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
    send_resolved: bool,
    seconds: i64,
) -> Decision {
    decide(DecideInput {
        entry,
        firing,
        resolved,
        muted_resolved,
        send_resolved,
        repeat_interval: REPEAT,
        now: at(seconds),
    })
}

fn sent(
    decision: Decision,
    expected_alerts: &[Arc<Alert>],
    expected_firing: &[Arc<Alert>],
) -> BTreeSet<Fingerprint> {
    let Decision::Send { alerts, firing } = decision else {
        panic!("expected Send, got {decision:?}");
    };
    assert_eq!(alerts.len(), expected_alerts.len());
    for (actual, expected) in alerts.iter().zip(expected_alerts) {
        assert!(Arc::ptr_eq(actual, expected));
    }
    assert_eq!(firing, fingerprints(expected_firing));
    firing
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

    let firing = sent(run(None, &first, &[], &[], true, 0), &first, &first);
    let log = entry(firing, at(0));
    assert!(matches!(
        run(Some(&log), &first, &[], &[], true, 10),
        Decision::Skip
    ));

    let firing = sent(run(Some(&log), &both, &[], &[], true, 20), &both, &both);
    let log = entry(firing, at(20));
    let firing = sent(
        run(Some(&log), &remaining, &first, &[], true, 30),
        &[b, a],
        &remaining,
    );
    let log = entry(firing, at(30));

    // With 10-second group flushes, the 25-second repeat first applies at t=60.
    for seconds in [40, 50] {
        assert!(matches!(
            run(Some(&log), &remaining, &[], &[], true, seconds),
            Decision::Skip
        ));
    }
    sent(
        run(Some(&log), &remaining, &[], &[], true, 55),
        &remaining,
        &remaining,
    );
    let firing = sent(
        run(Some(&log), &remaining, &[], &[], true, 60),
        &remaining,
        &remaining,
    );
    let log = entry(firing, at(60));

    let firing = sent(
        run(Some(&log), &[], &remaining, &[], true, 70),
        &remaining,
        &[],
    );
    let log = entry(firing, at(70));
    sent(
        run(Some(&log), &firing_again, &[], &[], true, 80),
        &firing_again,
        &firing_again,
    );
}

#[test]
fn unnotified_resolutions_and_empty_repeats_are_skipped() {
    let resolved = [alert("n1", 0, 10)];
    assert!(matches!(
        run(None, &[], &resolved, &[], true, 10),
        Decision::Skip
    ));
    let log = entry(fingerprints(&[alert("n2", 0, 100)]), at(0));
    assert!(matches!(
        run(Some(&log), &[], &resolved, &[], true, 25),
        Decision::Skip
    ));
}

#[test]
fn records_resolutions_without_sending_when_muted_or_disabled() {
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

    for (resolved, send_resolved, expected) in [
        (
            &[][..],
            true,
            fingerprints(&[unmuted[0].clone(), still_firing[0].clone()]),
        ),
        (&unmuted[..], false, fingerprints(&still_firing)),
    ] {
        let Decision::RecordOnly { firing } =
            run(Some(&log), &[], resolved, &muted, send_resolved, 25)
        else {
            panic!("expected RecordOnly");
        };
        assert_eq!(firing, expected);
        let updated = NotificationEntry {
            firing,
            ..log.clone()
        };

        // Unmuting after resolution never sends the ended alert.
        assert!(matches!(
            run(Some(&updated), &[], &muted, &[], true, 30),
            Decision::Skip
        ));
        let firing_again = [alert("n2", 35, 100)];
        sent(
            run(Some(&updated), &firing_again, &[], &[], true, 35),
            &firing_again,
            &firing_again,
        );
    }
}

#[test]
fn sending_takes_precedence_over_recording_and_filters_resolutions() {
    let known_resolved = [alert("n1", 0, 10), alert("n2", 0, 10), alert("n3", 0, 10)];
    let log = entry(fingerprints(&known_resolved), at(0));
    let firing = [alert("n4", 10, 100)];
    let resolved = [known_resolved[0].clone(), alert("n5", 0, 10)];
    let muted = &known_resolved[1..2];

    sent(
        run(Some(&log), &firing, &resolved, muted, true, 10),
        &[firing[0].clone(), resolved[0].clone()],
        &firing,
    );
    sent(
        run(Some(&log), &firing, &resolved, muted, false, 10),
        &firing,
        &firing,
    );

    // An expired repeat interval takes precedence over recording muted resolutions.
    let log = entry(fingerprints(&[firing[0].clone(), muted[0].clone()]), at(0));
    sent(
        run(Some(&log), &firing, &[], muted, true, 25),
        &firing,
        &firing,
    );
}

#[test]
fn unmuted_firing_alert_sends_when_forgotten_or_repeat_is_due() {
    let unmuted = [alert("n1", 0, 100)];
    let original = entry(fingerprints(&unmuted), at(0));
    assert!(matches!(
        run(Some(&original), &[], &[], &[], true, 10),
        Decision::Skip
    ));
    assert!(matches!(
        run(Some(&original), &unmuted, &[], &[], true, 24),
        Decision::Skip
    ));
    sent(
        run(Some(&original), &unmuted, &[], &[], true, 25),
        &unmuted,
        &unmuted,
    );

    let other = [alert("n2", 10, 100)];
    let firing = sent(
        run(Some(&original), &other, &[], &[], true, 10),
        &other,
        &other,
    );
    let updated = entry(firing, at(10));
    let both = [unmuted[0].clone(), other[0].clone()];
    sent(run(Some(&updated), &both, &[], &[], true, 20), &both, &both);
}

#[test]
fn unreplayed_members_keep_their_original_deadlines_and_destination() {
    use super::history::Update;
    let a = alert("a", 0, 9000);
    let b = alert("b", 0, 9000);
    let fp = b.labels.fingerprint();
    let mut previous = entry(fingerprints(&[a.clone(), b]), at(0));
    let retired = Update::retire(&flush(vec![a.clone()], at(1)), &previous, [fp].into());
    assert_eq!(retired.unseen_until_ms[&fp], at(3600).timestamp_millis());
    for time in [10, 3500] {
        let flush = flush(vec![a.clone()], at(time));
        let sent = Update::sent(
            &flush,
            Some(&previous),
            fingerprints(&flush.alerts),
            [1; 32],
        );
        previous.firing = sent.firing;
        previous.unseen_until_ms = sent.unseen_until_ms;
        previous.expires_at = at(time + 3600);
        previous = serde_json::from_slice(&serde_json::to_vec(&previous).unwrap()).unwrap();
        assert!(previous.knows(fp, at(3599)));
        assert!(!previous.knows(fp, at(3600)));
        let changed = Update::sent(
            &flush,
            Some(&previous),
            fingerprints(&flush.alerts),
            [2; 32],
        );
        assert!(!changed.firing.contains(&fp));
    }
    let flush = flush(vec![a], at(3600));
    let sent = Update::sent(
        &flush,
        Some(&previous),
        fingerprints(&flush.alerts),
        [1; 32],
    );
    assert!(sent.unseen_until_ms.is_empty());
    assert!(!sent.firing.contains(&fp));
}

fn flush(alerts: Vec<Arc<Alert>>, now: DateTime<Utc>) -> Flush {
    let config = config::general_fixture(
        "route: {name: fallback, receiver: db, group_by: [alertname]}\nreceivers: [{name: db}]",
        Path::new(""),
    )
    .unwrap();
    let route = Router::from_config(&config)
        .find(&alerts[0].labels)
        .remove(0);
    let group_labels = route.group_labels(&alerts[0].labels);
    Flush {
        group_key: route.group_key(&group_labels),
        group_labels,
        route,
        alerts,
        now,
    }
}

#[test]
fn full_webhook_matches_the_design_example() {
    let flush = flush(vec![alert("n1", 0, 100)], at(0));
    let message = WebhookMessage::new(&flush, &flush.alerts, URL);
    // The example's singleton has every label and annotation in common.
    // Its illustrated fingerprint is replaced with the real FNV-1a value.
    let expected = concat!(
        r#"{"version":"4","groupKey":"shared/{}:{alertname=\"Down\"}","truncatedAlerts":0,"status":"firing","receiver":"shared/db","#,
        r#""groupLabels":{"alertname":"Down"},"commonLabels":{"alertname":"Down","cluster":"a","node":"n1"},"#,
        r#""commonAnnotations":{"summary":"n1 is down"},"externalURL":"http://alertmanager.internal:9093","alerts":["#,
        r#"{"status":"firing","labels":{"alertname":"Down","cluster":"a","node":"n1"},"annotations":{"summary":"n1 is down"},"#,
        r#""startsAt":"2026-01-01T10:00:00.000Z","endsAt":"0001-01-01T00:00:00Z","generatorURL":"http://prometheus.internal/graph","#,
        r#""fingerprint":"0cbf4be4e070eeee"}]}"#,
    );
    assert_eq!(serde_json::to_string(&message).unwrap(), expected);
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
    let later = annotated("n3", 5, 60);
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

    let message = serde_json::to_value(WebhookMessage::new(&flush, &flush.alerts, URL)).unwrap();
    assert_eq!(message["status"], "firing");
    assert_eq!(message["truncatedAlerts"], 0);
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
    for (actual, expected) in alerts.iter().zip(expected) {
        assert_eq!(
            actual["fingerprint"],
            expected.labels.fingerprint().to_string()
        );
    }

    // An alert ending exactly at flush time is resolved, even with only resolved alerts selected.
    let selected = [resolved];
    let message = serde_json::to_value(WebhookMessage::new(&flush, &selected, URL)).unwrap();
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
  receiver: db
receivers: [{name: db}]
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
        Path::new(""),
    )
    .unwrap();
    config::add_test_team(
        &mut config,
        r#"route:
  name: root
  routes:
    - name: down
      selector: 'labels.alertname == "Down"'
      receiver: shared/db
      mute_time_intervals: [morning, midday]
      active_time_intervals: [afternoon, office]
"#,
    )
    .unwrap();
    let router = Router::from_config(&config);
    let route = router.find(&labels(&[("alertname", "Down")])).remove(0);
    let root = router.find(&labels(&[("alertname", "Up")])).remove(0);

    assert!(muted_by_time(&root, at(0)).is_empty());
    assert_eq!(
        muted_by_time(&route, at(0)),
        ["morning", "midday", "afternoon", "office"]
    );
    assert_eq!(muted_by_time(&route, at(3600)), ["midday"]);
    assert!(muted_by_time(&route, at(7200)).is_empty());
    assert_eq!(muted_by_time(&route, at(7 * 3600)), ["afternoon", "office"]);

    let mute_only = RouteConfig {
        mute_time_intervals: vec![config.time_intervals["morning"].clone()],
        ..RouteConfig::default()
    };
    config.route = mute_only;
    let route = Router::from_config(&config)
        .find(&labels(&[("alertname", "Up")]))
        .remove(0);
    assert_eq!(muted_by_time(&route, at(0)), ["morning"]);
    assert!(muted_by_time(&route, at(3600)).is_empty());
}

mod delivery;

#[test]
fn legacy_firing_is_refreshed_inside_the_repeat_interval() {
    let firing = [alert("n1", 0, 30)];
    let mut legacy = entry(fingerprints(&firing), at(0));
    legacy.destination = None;
    sent(
        run(Some(&legacy), &firing, &[], &[], true, 1),
        &firing,
        &firing,
    );
}

#[test]
fn external_url_normalizes_the_path_only() {
    let url = url::Url::parse("https://example.org/am/?q=/").unwrap();
    assert_eq!(
        super::webhook_external_url(&url),
        "https://example.org/am?q=/"
    );
}

#[test]
fn history_expires_before_purge_and_retirement_cannot_revive_a_member() {
    let a = alert("a", 0, 1);
    let b = alert("b", 0, 100);
    let mut old = entry(fingerprints(&[a.clone(), b.clone()]), at(40));
    old.expires_at = at(90);
    old.unseen_until_ms
        .insert(b.labels.fingerprint(), at(50).timestamp_millis());
    let muted = [a.clone()];
    let firing = [b];
    let input = DecideInput {
        entry: Some(&old),
        firing: &firing,
        resolved: &[],
        muted_resolved: &muted,
        send_resolved: false,
        repeat_interval: REPEAT,
        now: at(51),
    };
    assert!(input.retirement().unwrap().is_empty());
    sent(decide(input), &firing, &firing);
    assert!(matches!(
        run(Some(&old), &[], &[a], &[], true, 90),
        Decision::Skip
    ));
}
