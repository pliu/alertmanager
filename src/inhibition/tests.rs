use chrono::TimeDelta;

use super::*;
use crate::alerts::test_support::labels;
use crate::selector::PairSelector;
use crate::selector_diagnostics::test_support::capture_logs;

const NOW: DateTime<Utc> = DateTime::UNIX_EPOCH;

fn alert(pairs: &[(&str, &str)], revision: u64, end_seconds: i64) -> Arc<Alert> {
    Arc::new(Alert {
        labels: Arc::new(labels(pairs)),
        annotations: BTreeMap::new(),
        generator_url: String::new(),
        starts_at: NOW - TimeDelta::seconds(1),
        ends_at: NOW + TimeDelta::seconds(end_seconds),
        ends_at_defaulted: false,
        refired: false,
        expired: Default::default(),
        updated_at: NOW,
        revision,
    })
}

fn rule(name: &str, expression: &str) -> InhibitRule {
    InhibitRule {
        name: name.into(),
        selector: PairSelector::compile(expression).unwrap(),
    }
}

#[test]
fn checks_source_target_residual_and_asymmetry() {
    let inhibitor = Inhibitor::new(vec![rule(
        "severity",
        r#"source.labels.kind == "server" && target.labels.kind == "server"
            && source.labels.level > target.labels.level"#,
    )]);
    let source = alert(&[("kind", "server"), ("level", "2")], 1, 10);
    let excluded_source = alert(&[("kind", "client"), ("level", "3")], 2, 10);
    let target = labels(&[("kind", "server"), ("level", "1")]);
    inhibitor.observe(&excluded_source);
    assert_eq!(inhibitor.inhibited_by(&target, NOW), None);

    inhibitor.observe(&source);
    assert_eq!(
        inhibitor.inhibited_by(&target, NOW),
        Some(source.labels.fingerprint())
    );
    assert_eq!(inhibitor.inhibited_by(&excluded_source.labels, NOW), None);
    let higher_level = labels(&[("kind", "server"), ("level", "3")]);
    assert_eq!(inhibitor.inhibited_by(&higher_level, NOW), None);

    let symmetric = Inhibitor::new(vec![rule("symmetric", "true")]);
    symmetric.observe(&source);
    assert_eq!(symmetric.inhibited_by(&source.labels, NOW), None);
    assert_eq!(symmetric.inhibited_by(&target, NOW), None);
}

#[test]
fn indexes_multiple_joins_by_their_respective_label_names() {
    let inhibitor = Inhibitor::new(vec![rule(
        "delegation",
        r#"source.labels.role == "primary" && target.labels.role == "replica"
            && source.labels.region == target.labels.home
            && target.labels.cluster == source.labels.cluster"#,
    )]);
    let missing = alert(&[("role", "primary")], 1, 10);
    let east = alert(
        &[("role", "primary"), ("region", "east"), ("cluster", "a")],
        2,
        10,
    );
    inhibitor.observe(&missing);
    inhibitor.observe(&east);

    for (home, cluster, expected) in [
        ("east", "a", Some(east.labels.fingerprint())),
        ("west", "a", None),
        ("east", "b", None),
        ("", "", Some(missing.labels.fingerprint())),
    ] {
        let target = labels(&[("role", "replica"), ("home", home), ("cluster", cluster)]);
        assert_eq!(inhibitor.inhibited_by(&target, NOW), expected);
    }
    inhibitor.remove(std::slice::from_ref(&east));
    let target = labels(&[("role", "replica"), ("home", "east"), ("cluster", "a")]);
    assert_eq!(inhibitor.inhibited_by(&target, NOW), None);
}

#[test]
fn picks_lowest_fingerprint_in_first_matching_rule_with_a_disjunction() {
    let inhibitor = Inhibitor::new(vec![
        rule(
            "preferred",
            r#"source.labels.role == "primary" || source.labels.role == "backup""#,
        ),
        rule("fallback", r#"source.labels.role == "peer""#),
    ]);
    let [fallback, backup, primary] = [("2", "peer"), ("1", "backup"), ("0", "primary")]
        .map(|(id, role)| alert(&[("id", id), ("role", role)], 1, 10));
    assert!(fallback.labels.fingerprint() < backup.labels.fingerprint());
    assert!(backup.labels.fingerprint() < primary.labels.fingerprint());
    let target = labels(&[("role", "replica")]);
    inhibitor.observe(&fallback);
    inhibitor.observe(&primary);
    inhibitor.observe(&backup);
    assert_eq!(
        inhibitor.inhibited_by(&target, NOW),
        Some(backup.labels.fingerprint())
    );
    inhibitor.remove(&[Arc::clone(&backup), primary]);
    assert_eq!(
        inhibitor.inhibited_by(&target, NOW),
        Some(fallback.labels.fingerprint())
    );
}

#[test]
fn ignores_outdated_observations_and_removals() {
    let inhibitor = Inhibitor::new(vec![rule("role", r#"source.labels.role == "primary""#)]);
    let old = alert(&[("role", "primary")], 1, -1);
    let current = alert(&[("role", "primary")], 2, 10);
    let same_revision = alert(&[("role", "primary")], 2, -1);
    let newer = alert(&[("role", "primary")], 3, -1);
    let target = labels(&[("role", "replica")]);

    inhibitor.observe(&old);
    inhibitor.observe(&current);
    inhibitor.observe(&old);
    inhibitor.observe(&same_revision);
    inhibitor.remove(&[old]);
    assert_eq!(
        inhibitor.inhibited_by(&target, NOW),
        Some(current.labels.fingerprint())
    );

    inhibitor.remove(std::slice::from_ref(&same_revision));
    assert_eq!(inhibitor.inhibited_by(&target, NOW), None);
    inhibitor.observe(&current);
    inhibitor.remove(std::slice::from_ref(&newer));
    assert_eq!(inhibitor.inhibited_by(&target, NOW), None);
    inhibitor.observe(&current);
    inhibitor.observe(&newer);
    assert_eq!(inhibitor.inhibited_by(&target, NOW), None);
}

#[test]
fn source_stops_inhibiting_at_its_end_time_without_an_update() {
    let inhibitor = Inhibitor::new(vec![rule("role", r#"source.labels.role == "primary""#)]);
    let source = alert(&[("role", "primary")], 1, 10);
    let target = labels(&[("role", "replica")]);
    inhibitor.observe(&source);
    assert_eq!(
        inhibitor.inhibited_by(&target, source.ends_at - TimeDelta::milliseconds(1)),
        Some(source.labels.fingerprint())
    );
    assert_eq!(inhibitor.inhibited_by(&target, source.ends_at), None);
}

#[test]
fn reports_runtime_errors_in_all_parts_and_rejects_the_source() {
    let (log, _guard) = capture_logs();
    for (name, expression, source, target) in [
        (
            "source-error",
            r#"int(source.labels.level) > 0 && target.labels.level == "1""#,
            "bad",
            "1",
        ),
        (
            "target-error",
            r#"source.labels.level == "2" && int(target.labels.level) > 0"#,
            "2",
            "bad",
        ),
        (
            "residual-error",
            r#"source.labels.level == "bad" ? int(source.labels.level) > int(target.labels.level) : false"#,
            "bad",
            "1",
        ),
        (
            "swapped-error",
            "int(source.labels.level) > 0 && source.labels.level != target.labels.level",
            "1",
            "bad",
        ),
    ] {
        let inhibitor = Inhibitor::new(vec![rule(name, expression)]);
        inhibitor.observe(&alert(&[("level", source)], 1, 10));
        assert_eq!(
            inhibitor.inhibited_by(&labels(&[("level", target)]), NOW),
            None,
            "{name}"
        );
        assert!(
            log.text()
                .contains(&format!(r#"kind="inhibit_rule" id="{name}""#)),
            "{name}"
        );
    }
}

#[test]
fn indexed_results_match_a_full_pair_scan() {
    let inhibitor = Inhibitor::new(vec![
        rule(
            "primary",
            r#"source.labels.role == "primary" && target.labels.role == "replica"
                && source.labels.region == target.labels.home && source.labels.zone == target.labels.zone
                && source.labels.rank > target.labels.rank"#,
        ),
        rule(
            "backup",
            r#"source.labels.role == "backup" && target.labels.role == "replica"
                && source.labels.zone == target.labels.zone"#,
        ),
        rule(
            "peer",
            r#"source.labels.role == "primary" && target.labels.role == "peer"
                || source.labels.role == "peer" && target.labels.role == "backup""#,
        ),
    ]);
    let alerts = (0..300)
        .map(|i| {
            let regions = ["east", "west", ""];
            alert(
                &[
                    ("id", &i.to_string()),
                    (
                        "role",
                        ["primary", "replica", "backup", "peer", "other"][i % 5],
                    ),
                    ("region", regions[i / 5 % 3]),
                    ("home", regions[i / 7 % 3]),
                    ("zone", ["a", "b", ""][i / 11 % 3]),
                    ("rank", &(i % 9).to_string()),
                ],
                i as u64 + 1,
                if i % 7 == 0 { 0 } else { 10 },
            )
        })
        .collect::<Vec<_>>();
    for source in alerts.iter().rev() {
        inhibitor.observe(source);
    }

    for target in alerts.iter().map(|alert| &alert.labels) {
        let expected = inhibitor.rules.iter().find_map(|rule| {
            let selector = &rule.definition.selector;
            alerts
                .iter()
                .filter(|source| {
                    source.is_firing(NOW)
                        && source.labels.fingerprint() != target.fingerprint()
                        && selector.matches(&source.labels, target) == Ok(true)
                        && selector.matches(target, &source.labels) == Ok(false)
                })
                .map(|source| source.labels.fingerprint())
                .min()
        });
        assert_eq!(
            inhibitor.inhibited_by(target, NOW),
            expected,
            "target {}",
            target.get("id")
        );
    }
}

#[test]
fn indexed_inhibition_respects_the_entire_expression_budget() {
    let definition = rule(
        "budget",
        r#"source.labels.role == "source" && target.labels.role == "target" &&
        source.labels.all(i,source.labels.all(j,source.labels[j] != "")) &&
        target.labels.all(i,target.labels.all(j,target.labels[j] != ""))"#,
    );
    for n in [60, 75, 100] {
        let set = |role: &str| {
            let mut map: BTreeMap<_, _> = (1..n).map(|i| (format!("k{i}"), "x".into())).collect();
            map.insert("role".into(), role.into());
            LabelSet::new(map).unwrap()
        };
        let mut source = alert(&[("role", "source")], 1, 30);
        Arc::make_mut(&mut source).labels = Arc::new(set("source"));
        let target = set("target");
        let forward = definition.selector.matches(&source.labels, &target);
        assert_eq!(forward.is_ok(), n == 60);
        let inhibitor = Inhibitor::new(vec![definition.clone()]);
        inhibitor.observe(&source);
        assert_eq!(
            inhibitor.inhibited_by(&target, NOW).is_some(),
            forward.unwrap_or(false)
        );
    }
}

#[test]
fn source_replacement_is_atomic_and_pinned_readers_keep_their_snapshot() {
    let inhibitor = Inhibitor::new(vec![rule(
        "primary",
        r#"source.labels.role == "primary" && target.labels.role == "replica""#,
    )]);
    let first = alert(&[("role", "primary"), ("id", "a")], 1, 30);
    let resolved = alert(&[("role", "primary"), ("id", "a")], 2, 0);
    let next = alert(&[("role", "primary"), ("id", "b")], 3, 30);
    let target = labels(&[("role", "replica")]);
    inhibitor.observe(&first);
    let before = inhibitor.snapshot();
    let initial = Some(first.labels.fingerprint());
    let updates = std::iter::once(&resolved).chain(std::iter::once_with(|| {
        assert_eq!(inhibitor.inhibited_by(&target, NOW), initial);
        &next
    }));
    inhibitor.publish(updates, NOW);
    assert_eq!(
        inhibitor.inhibited_by(&target, NOW),
        Some(next.labels.fingerprint())
    );
    assert_eq!(before.inhibited_by(&target, NOW), initial);
}
