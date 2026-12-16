use std::path::Path;

use serde_yaml_ng::Value;

use super::*;
use crate::config::{self, Config};

const BASIC: &str = "route: {name: fallback, receiver: test}\nreceivers: [{name: test}]\n";

fn interval_yaml(entries: &str) -> String {
    let entries = entries.replace('\n', "\n  ");
    format!("{BASIC}time_intervals:\n- name: test\n  time_intervals:\n  {entries}\n")
}

fn parse(entries: &str) -> TimeInterval {
    load_config(&interval_yaml(entries))
        .time_intervals
        .remove("test")
        .unwrap()
}

fn load_config(yaml: &str) -> Config {
    config::general_fixture(yaml, Path::new(".")).unwrap()
}

fn check_problem(yaml: &str, expected: &str) {
    let error = config::general_fixture(yaml, Path::new(".")).unwrap_err();
    assert_eq!(error.problems.len(), 1, "{yaml}\n{error}");
    assert_eq!(error.problems[0].path, expected, "{yaml}\n{error}");
}

fn check(interval: &TimeInterval, cases: &[(&str, bool)]) {
    for (timestamp, expected) in cases {
        let at = DateTime::parse_from_rfc3339(timestamp).unwrap().to_utc();
        assert_eq!(interval.contains(at), *expected, "{timestamp}");
    }
}

#[test]
fn combines_entries_and_fields_and_distinguishes_absent_from_empty() {
    let interval = parse(
        r#"
  - weekdays: [Monday:Friday]
    times: [{start_time: "09:00", end_time: "17:00"}]
    years: [2026]
  - weekdays: [Sunday]
"#,
    );
    assert_eq!(interval.name(), "test");
    check(
        &interval,
        &[
            ("2026-11-30T08:59:59.999Z", false),
            ("2026-11-30T09:00:00Z", true),
            ("2026-12-04T16:59:59.999Z", true),
            ("2026-12-04T17:00:00Z", false),
            ("2026-12-05T12:00:00Z", false),
            ("2026-12-06T03:00:00Z", true),
            ("2027-01-04T12:00:00Z", false),
        ],
    );
    let at = DateTime::UNIX_EPOCH;
    assert!(parse("  - {}").contains(at));
    assert!(!parse("  - {weekdays: []}").contains(at));
    assert!(!parse("  []").contains(at));
}

#[test]
fn accepts_multiple_time_windows_and_the_end_of_day() {
    let interval = parse(
        r#"
  - times:
      - {start_time: "00:00", end_time: "00:01"}
      - {start_time: "23:59", end_time: "24:00"}
"#,
    );
    check(
        &interval,
        &[
            ("2026-12-04T00:00:00Z", true),
            ("2026-12-04T00:01:00Z", false),
            ("2026-12-04T23:58:59.999Z", false),
            ("2026-12-04T23:59:00Z", true),
            ("2026-12-04T23:59:59.999Z", true),
        ],
    );
}

#[test]
fn matches_single_dates_and_inclusive_name_and_number_ranges() {
    let interval = parse(
        "  - {months: [JANUARY:March, 5:6, September, 12], years: [2024:2026, 2030], days_of_month: [1, 3:5]}",
    );
    check(
        &interval,
        &[
            ("2023-01-01T00:00:00Z", false),
            ("2024-01-01T00:00:00Z", true),
            ("2024-01-02T00:00:00Z", false),
            ("2024-02-03T00:00:00Z", true),
            ("2026-03-05T00:00:00Z", true),
            ("2026-03-06T00:00:00Z", false),
            ("2026-04-01T00:00:00Z", false),
            ("2026-05-04T00:00:00Z", true),
            ("2026-06-05T00:00:00Z", true),
            ("2026-09-01T00:00:00Z", true),
            ("2027-09-01T00:00:00Z", false),
            ("2030-12-01T00:00:00Z", true),
        ],
    );
}

#[test]
fn resolves_negative_and_mixed_days_for_each_month() {
    let last = parse("  - {days_of_month: [-1]}");
    check(
        &last,
        &[
            ("2024-02-28T12:00:00Z", false),
            ("2024-02-29T12:00:00Z", true),
            ("2025-02-28T12:00:00Z", true),
        ],
    );

    let negative = parse("  - {days_of_month: [-31:-29, -3:-1]}");
    check(
        &negative,
        &[
            ("2024-02-01T00:00:00Z", true),
            ("2024-02-02T00:00:00Z", false),
            ("2024-02-26T00:00:00Z", false),
            ("2024-02-27T00:00:00Z", true),
            ("2024-02-29T00:00:00Z", true),
            ("2025-02-01T00:00:00Z", false),
            ("2025-02-26T00:00:00Z", true),
            ("2025-02-28T00:00:00Z", true),
        ],
    );

    let mixed = parse("  - {days_of_month: [29:-1, -2:28]}");
    check(
        &mixed,
        &[
            ("2024-02-27T00:00:00Z", false),
            ("2024-02-28T00:00:00Z", true),
            ("2024-02-29T00:00:00Z", true),
            ("2025-02-26T00:00:00Z", false),
            ("2025-02-27T00:00:00Z", true),
            ("2025-02-28T00:00:00Z", true),
            ("2025-04-28T00:00:00Z", false),
            ("2025-04-29T00:00:00Z", true),
        ],
    );
    check(
        &parse("  - {days_of_month: [29:-1]}"),
        &[("2025-02-28T00:00:00Z", false)],
    );

    let single = parse("  - {days_of_month: [31]}");
    let clipped = parse("  - {days_of_month: [30:31]}");
    check(
        &single,
        &[
            ("2025-04-30T00:00:00Z", false),
            ("2025-05-31T00:00:00Z", true),
        ],
    );
    check(
        &clipped,
        &[
            ("2025-04-29T00:00:00Z", false),
            ("2025-04-30T00:00:00Z", true),
        ],
    );
}

#[test]
fn evaluates_the_entire_calendar_in_the_local_zone() {
    let interval = parse(
        r#"
  - location: America/Los_Angeles
    weekdays: [Wednesday]
    days_of_month: [31]
    months: [December]
    years: [2025]
    times: [{start_time: "23:00", end_time: "24:00"}]
"#,
    );
    check(
        &interval,
        &[
            ("2025-12-31T23:30:00Z", false),
            ("2026-01-01T07:30:00Z", true),
            ("2026-01-01T08:00:00Z", false),
        ],
    );
}

#[test]
fn skips_nonexistent_wall_times_and_matches_both_repeated_wall_times() {
    let interval = parse(
        r#"
  - location: Europe/Berlin
    times: [{start_time: "02:15", end_time: "02:45"}]
"#,
    );
    check(
        &interval,
        &[
            ("2026-03-28T01:15:00Z", true),
            ("2026-03-29T00:59:59Z", false),
            ("2026-03-29T01:00:00Z", false),
            ("2026-10-25T00:15:00Z", true),
            ("2026-10-25T00:45:00Z", false),
            ("2026-10-25T01:15:00Z", true),
            ("2026-10-25T01:45:00Z", false),
        ],
    );
}

#[test]
fn rejects_invalid_values_at_their_paths() {
    for (entry, field) in [
        (
            r#"times: [{start_time: "24:00", end_time: "24:00"}]"#,
            "times[0].start_time",
        ),
        (
            r#"times: [{start_time: "09:00", end_time: "09:60"}]"#,
            "times[0].end_time",
        ),
        (
            r#"times: [{start_time: "09:00", end_time: "09:00"}]"#,
            "times[0]",
        ),
        ("days_of_month: [-32]", "days_of_month[0]"),
        ("days_of_month: [32]", "days_of_month[0]"),
        ("days_of_month: [-1:-3]", "days_of_month[0]"),
        ("days_of_month: [5:1]", "days_of_month[0]"),
        ("months: [December:January]", "months[0]"),
        ("years: [wrong]", "years[0]"),
        ("location: '+02:00'", "location"),
        (
            r#"times: [{start_time: "09:00", end_time: "17:00", extra: sample}]"#,
            "times[0].extra",
        ),
    ] {
        check_problem(
            &interval_yaml(&format!("  - {entry}")),
            &format!("time_intervals[0].time_intervals[0].{field}"),
        );
    }
}

#[test]
fn validates_mapping_structure() {
    for (interval, path) in [
        ("{name: test, time_intervals: null}", "time_intervals"),
        ("{name: test, time_intervals: [null]}", "time_intervals[0]"),
        ("{name: test, name: other, time_intervals: []}", "name"),
        (
            "{name: test, time_intervals: [{months: [1], months: [2]}]}",
            "time_intervals[0].months",
        ),
        (
            "{name: test, time_intervals: [{months: null}]}",
            "time_intervals[0].months",
        ),
        (
            "{name: test, time_intervals: [{years: 2026}]}",
            "time_intervals[0].years",
        ),
        (
            "{name: test, time_intervals: [{times: [{start_time: '09:00', end_time: '17:00', end_time: '18:00'}]}]}",
            "time_intervals[0].times[0].end_time",
        ),
        ("{name: test, time_intervals: [], extra: example}", "extra"),
    ] {
        check_problem(
            &format!("{BASIC}time_intervals: [{interval}]"),
            &format!("time_intervals[0].{path}"),
        );
    }
}

#[test]
fn yaml_round_trip_preserves_shape_and_matching() {
    let yaml = interval_yaml(
        r#"
  - weekdays: [sATurday, Sunday]
    months: [11, December, 1:2]
    days_of_month: [-3:-1, 7]
    years: [2024:2027, 2030]
    location: Europe/Berlin
    times: [{start_time: "09:00", end_time: "24:00"}]
  - {months: []}
"#,
    );
    let config = load_config(&yaml);
    let serialized = config.to_redacted_yaml();
    let mut expected: Value = serde_yaml_ng::from_str(&yaml).unwrap();
    expected["time_intervals"][0]["time_intervals"][1]["location"] = Value::String("UTC".into());
    let actual: Value = serde_yaml_ng::from_str(&serialized).unwrap();
    assert_eq!(expected["time_intervals"], actual["time_intervals"]);

    let mut round_trip = expected;
    round_trip["time_intervals"] = actual["time_intervals"].clone();
    let reloaded = load_config(&serde_yaml_ng::to_string(&round_trip).unwrap());
    for interval in [
        &config.time_intervals["test"],
        &reloaded.time_intervals["test"],
    ] {
        check(
            interval,
            &[
                ("2026-12-26T08:00:00Z", false),
                ("2026-11-22T02:00:00Z", false),
                ("2026-11-28T08:00:00Z", true),
                ("2026-11-28T23:00:00Z", false),
            ],
        );
    }
}
