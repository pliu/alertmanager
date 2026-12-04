use super::*;

fn parse(entries: &str) -> TimeInterval {
    serde_yaml_ng::from_str(&format!("name: test\ntime_intervals:\n{entries}")).unwrap()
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
fn rejects_invalid_values_with_field_and_value() {
    for (entry, field, value) in [
        (
            r#"times: [{start_time: "9:00", end_time: "17:00"}]"#,
            "times.start_time",
            "9:00",
        ),
        (
            r#"times: [{start_time: "24:00", end_time: "24:00"}]"#,
            "times.start_time",
            "24:00",
        ),
        (
            r#"times: [{start_time: "09:00", end_time: "09:60"}]"#,
            "times.end_time",
            "09:60",
        ),
        (
            r#"times: [{start_time: "09:00", end_time: "24:01"}]"#,
            "times.end_time",
            "24:01",
        ),
        (
            r#"times: [{start_time: "17:00", end_time: "09:00"}]"#,
            "times",
            "17:00 to 09:00",
        ),
        (
            r#"times: [{start_time: "09:00", end_time: "09:00"}]"#,
            "times",
            "09:00 to 09:00",
        ),
        ("weekdays: [funday]", "weekdays", "funday"),
        ("weekdays: [saturday:sunday]", "weekdays", "saturday:sunday"),
        ("days_of_month: [0]", "days_of_month", "0"),
        ("days_of_month: [-32]", "days_of_month", "-32"),
        ("days_of_month: [32]", "days_of_month", "32"),
        ("days_of_month: [-1:-3]", "days_of_month", "-1:-3"),
        ("days_of_month: [5:1]", "days_of_month", "5:1"),
        ("months: [13]", "months", "13"),
        ("months: [December:January]", "months", "December:January"),
        ("years: [wrong]", "years", "wrong"),
        ("years: [2028:2026]", "years", "2028:2026"),
        ("location: Mars/Olympus", "location", "Mars/Olympus"),
        ("location: '+02:00'", "location", "+02:00"),
        ("holiday: observed", "holiday", "observed"),
        (
            r#"times: [{start_time: "09:00", end_time: "17:00", extra: sample}]"#,
            "extra",
            "sample",
        ),
    ] {
        let yaml = format!("name: test\ntime_intervals:\n  - {entry}");
        let message = serde_yaml_ng::from_str::<TimeInterval>(&yaml)
            .unwrap_err()
            .to_string();
        assert!(
            message.contains(field) && message.contains(value),
            "{yaml}\n{message}"
        );
    }
}

#[test]
fn validates_mapping_structure() {
    for yaml in [
        "name: ''\ntime_intervals: []",
        "name: test",
        "name: test\ntime_intervals:",
        "name: test\ntime_intervals:\n  -",
        "name: test\nname: other\ntime_intervals: []",
        "name: test\ntime_intervals: [{months: [1], months: [2]}]",
        "name: test\ntime_intervals: [{months: null}]",
        "name: test\ntime_intervals:\n  - months:",
        "name: test\ntime_intervals: [{years: 2026}]",
        "name: test\ntime_intervals: [{times: [{start_time: '09:00'}]}]",
        "name: test\ntime_intervals: [{times: [{start_time: '09:00', end_time: '17:00', end_time: '18:00'}]}]",
    ] {
        assert!(
            serde_yaml_ng::from_str::<TimeInterval>(yaml).is_err(),
            "{yaml}"
        );
    }

    let yaml = "name: test\ntime_intervals: []\nextra: example";
    let message = serde_yaml_ng::from_str::<TimeInterval>(yaml)
        .unwrap_err()
        .to_string();
    assert!(
        message.contains("extra") && message.contains("example"),
        "{message}"
    );
}

#[test]
fn yaml_round_trip_preserves_shape_and_matching() {
    let yaml = r#"
name: weekend
time_intervals:
  - weekdays: [sATurday, Sunday]
    months: [11, December, 1:2]
    days_of_month: [-3:-1, 7]
    years: [2024:2027, 2030]
    location: Europe/Berlin
    times: [{start_time: "09:00", end_time: "24:00"}]
  - {months: []}
"#;
    let interval = serde_yaml_ng::from_str::<TimeInterval>(yaml).unwrap();
    let serialized = serde_yaml_ng::to_string(&interval).unwrap();
    assert_eq!(
        serde_yaml_ng::from_str::<Value>(yaml).unwrap(),
        serde_yaml_ng::from_str::<Value>(&serialized).unwrap(),
    );
    let reloaded = serde_yaml_ng::from_str::<TimeInterval>(&serialized).unwrap();
    for interval in [&interval, &reloaded] {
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
