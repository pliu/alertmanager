use std::time::Duration;

use chrono::{DateTime, SubsecRound, TimeDelta, Utc};
use thiserror::Error;
use tokio::time::Instant;

pub trait Clock: Send + Sync {
    fn now(&self) -> DateTime<Utc>;
}

#[derive(Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

#[derive(Debug)]
pub struct TokioClock {
    start: DateTime<Utc>,
    created_at: Instant,
}

impl TokioClock {
    pub fn new(start: DateTime<Utc>) -> Self {
        Self {
            start,
            created_at: Instant::now(),
        }
    }
}

impl Clock for TokioClock {
    fn now(&self) -> DateTime<Utc> {
        TimeDelta::from_std(self.created_at.elapsed())
            .ok()
            .and_then(|elapsed| self.start.checked_add_signed(elapsed))
            .unwrap_or(DateTime::<Utc>::MAX_UTC)
    }
}

const UNITS: [(&str, u128); 7] = [
    ("y", 365 * 24 * 60 * 60 * 1_000),
    ("w", 7 * 24 * 60 * 60 * 1_000),
    ("d", 24 * 60 * 60 * 1_000),
    ("h", 60 * 60 * 1_000),
    ("m", 60 * 1_000),
    ("s", 1_000),
    ("ms", 1),
];

#[derive(Debug, Error, PartialEq, Eq)]
pub enum DurationError {
    #[error("expected duration components in descending unit order")]
    InvalidFormat,
    #[error("duration exceeds the supported range")]
    Overflow,
    #[error("duration must be a whole number of milliseconds")]
    SubMillisecondPrecision,
}

pub fn parse_duration(mut input: &str) -> Result<Duration, DurationError> {
    if input == "0" {
        return Ok(Duration::ZERO);
    }
    if input.is_empty() {
        return Err(DurationError::InvalidFormat);
    }

    let mut total_ms = 0_u128;
    let mut units = UNITS.iter();
    while !input.is_empty() {
        let number_end = input.bytes().take_while(u8::is_ascii_digit).count();
        if number_end == 0 {
            return Err(DurationError::InvalidFormat);
        }
        let (number, rest) = input.split_at(number_end);
        let unit_end = rest.bytes().take_while(u8::is_ascii_alphabetic).count();
        let (suffix, rest) = rest.split_at(unit_end);
        let (_, unit_ms) = units
            .find(|(unit, _)| *unit == suffix)
            .ok_or(DurationError::InvalidFormat)?;
        let number = number
            .parse::<u128>()
            .map_err(|_| DurationError::Overflow)?;
        total_ms = number
            .checked_mul(*unit_ms)
            .and_then(|ms| total_ms.checked_add(ms))
            .ok_or(DurationError::Overflow)?;
        input = rest;
    }

    let seconds = u64::try_from(total_ms / 1_000).map_err(|_| DurationError::Overflow)?;
    let nanos = (total_ms % 1_000) as u32 * 1_000_000;
    Ok(Duration::new(seconds, nanos))
}

/// Formats a duration exactly at the precision supported by Prometheus units.
pub fn format_duration(duration: Duration) -> Result<String, DurationError> {
    if !duration.subsec_nanos().is_multiple_of(1_000_000) {
        return Err(DurationError::SubMillisecondPrecision);
    }
    if duration.is_zero() {
        return Ok("0s".into());
    }

    let mut remaining = duration.as_millis();
    let mut result = String::new();
    for (unit, unit_ms) in UNITS {
        let count = remaining / unit_ms;
        if count != 0 {
            result.push_str(&count.to_string());
            result.push_str(unit);
            remaining %= unit_ms;
        }
    }
    Ok(result)
}

/// Add a duration without overflowing the UTC year range accepted by the API and store.
pub fn checked_add_rfc3339(
    base: DateTime<Utc>,
    duration: Duration,
) -> Result<DateTime<Utc>, &'static str> {
    let end = TimeDelta::from_std(duration)
        .ok()
        .and_then(|delta| base.checked_add_signed(delta))
        .ok_or("timestamp is out of range")?;
    rfc3339_millis::validate_year(&end)?;
    Ok(end)
}

pub fn truncate_to_millis(time: DateTime<Utc>) -> DateTime<Utc> {
    time.trunc_subsecs(3)
}

/// Serde adapter for UTC timestamps with millisecond precision.
/// The UTC year must be in the RFC 3339 range `0000` through `9999`.
pub mod rfc3339_millis {
    use chrono::{DateTime, Datelike, NaiveDate, SecondsFormat, Utc};
    use serde::{Deserialize, Deserializer, Serializer, de, ser};

    use super::truncate_to_millis;

    pub(crate) const MAX: DateTime<Utc> = NaiveDate::from_ymd_opt(9999, 12, 31)
        .unwrap()
        .and_hms_milli_opt(23, 59, 59, 999)
        .unwrap()
        .and_utc();

    pub fn validate_year(time: &DateTime<Utc>) -> Result<(), &'static str> {
        if (0..=9999).contains(&time.year()) {
            Ok(())
        } else {
            Err("RFC 3339 UTC year must be between 0000 and 9999")
        }
    }

    pub(crate) fn format(time: &DateTime<Utc>) -> String {
        time.to_rfc3339_opts(SecondsFormat::Millis, true)
    }

    pub fn serialize<S>(value: &DateTime<Utc>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        validate_year(value).map_err(ser::Error::custom)?;
        serializer.serialize_str(&format(value))
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<DateTime<Utc>, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserialize_exact(deserializer).map(truncate_to_millis)
    }

    pub(crate) fn deserialize_exact<'de, D>(deserializer: D) -> Result<DateTime<Utc>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        let time = DateTime::parse_from_rfc3339(&value)
            .map_err(de::Error::custom)?
            .to_utc();
        validate_year(&time).map_err(de::Error::custom)?;
        Ok(time)
    }
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    use super::*;

    #[test]
    fn parses_and_formats_prometheus_durations() {
        let cases = [
            ("0", 0, "0s"),
            ("0s", 0, "0s"),
            ("5ms", 5, "5ms"),
            ("1s2ms", 1_002, "1s2ms"),
            ("1m2ms", 60_002, "1m2ms"),
            ("1h30m", 5_400_000, "1h30m"),
            ("60m", 3_600_000, "1h"),
            ("1y1w1d1h1m1s1ms", 32_230_861_001, "1y1w1d1h1m1s1ms"),
        ];
        for (input, millis, formatted) in cases {
            let parsed = parse_duration(input).unwrap();
            assert_eq!(parsed, Duration::from_millis(millis));
            assert_eq!(format_duration(parsed).unwrap(), formatted);
            assert_eq!(parse_duration(formatted).unwrap(), parsed);
        }
        let largest = Duration::new(u64::MAX, 999_000_000);
        assert_eq!(
            parse_duration(&format_duration(largest).unwrap()),
            Ok(largest)
        );
        assert_eq!(
            format_duration(Duration::from_nanos(1)),
            Err(DurationError::SubMillisecondPrecision)
        );
    }

    #[test]
    fn rejects_invalid_and_overflowing_durations() {
        for input in [
            "", "5", "1m1h", "1h1h", "1ms1s", "1.5h", "-1m", "+1m", "1m 1s", " 1s", "1s\n", "1mss",
            "1µs", "０s", "00",
        ] {
            assert_eq!(
                parse_duration(input),
                Err(DurationError::InvalidFormat),
                "{input:?}"
            );
        }
        for input in [
            "18446744073709551616s",
            "18446744073709551615s1000ms",
            "340282366920938463463374607431768211456ms",
            "340282366920938463463374607431768211455y",
            "1y340282366920938463463374607431768211455ms",
        ] {
            assert_eq!(
                parse_duration(input),
                Err(DurationError::Overflow),
                "{input:?}"
            );
        }
    }

    #[test]
    fn timestamp_addition_checks_duration_and_year_bounds() {
        let max = rfc3339_millis::MAX;
        let ms = Duration::from_millis(1);
        assert_eq!(
            checked_add_rfc3339(max - TimeDelta::milliseconds(1), ms),
            Ok(max)
        );
        assert!(checked_add_rfc3339(max, ms).is_err());
        assert!(checked_add_rfc3339(max, Duration::MAX).is_err());
    }

    #[derive(Debug, Deserialize, Serialize)]
    struct Timestamp {
        #[serde(with = "rfc3339_millis")]
        at: DateTime<Utc>,
    }

    #[test]
    fn truncation_preserves_leap_seconds_and_supports_utc_extrema() {
        let leap_second = DateTime::parse_from_rfc3339("2016-12-31T23:59:60.123999999Z")
            .unwrap()
            .to_utc();
        let expected = DateTime::parse_from_rfc3339("2016-12-31T23:59:60.123Z")
            .unwrap()
            .to_utc();
        assert_eq!(truncate_to_millis(leap_second), expected);
        assert_eq!(
            serde_json::to_string(&Timestamp { at: leap_second }).unwrap(),
            r#"{"at":"2016-12-31T23:59:60.123Z"}"#
        );
        let min = DateTime::<Utc>::MIN_UTC;
        let max = DateTime::<Utc>::MAX_UTC;
        assert_eq!(truncate_to_millis(min), min);
        assert_eq!(
            truncate_to_millis(max),
            max - TimeDelta::nanoseconds(999_999)
        );
    }

    #[test]
    fn serde_normalizes_utc_and_truncates_submilliseconds() {
        let timestamp: Timestamp =
            serde_json::from_str(r#"{"at":"1970-01-01T08:59:59.999999999123+09:00"}"#).unwrap();
        assert_eq!(timestamp.at.timestamp_millis(), -1);
        assert_eq!(timestamp.at.timestamp_subsec_nanos(), 999_000_000);
        assert_eq!(
            serde_json::to_string(&timestamp).unwrap(),
            r#"{"at":"1969-12-31T23:59:59.999Z"}"#
        );

        let timestamp = Timestamp {
            at: DateTime::from_timestamp(0, 123_999_999).unwrap(),
        };
        assert_eq!(
            serde_json::to_string(&timestamp).unwrap(),
            r#"{"at":"1970-01-01T00:00:00.123Z"}"#
        );
        let timestamp: Timestamp =
            serde_json::from_str(r#"{"at":"1970-01-01T00:00:00Z"}"#).unwrap();
        assert_eq!(
            serde_json::to_string(&timestamp).unwrap(),
            r#"{"at":"1970-01-01T00:00:00.000Z"}"#
        );
        assert!(serde_json::from_str::<Timestamp>(r#"{"at":"invalid"}"#).is_err());
    }

    #[test]
    fn serde_rejects_timestamps_outside_four_digit_utc_years() {
        for (boundary, delta, offset_input) in [
            (
                "0000-01-01T00:00:00Z",
                TimeDelta::seconds(-1),
                r#"{"at":"0000-01-01T00:00:00+01:00"}"#,
            ),
            (
                "9999-12-31T23:59:59Z",
                TimeDelta::seconds(1),
                r#"{"at":"9999-12-31T23:59:59-01:00"}"#,
            ),
        ] {
            let at = DateTime::parse_from_rfc3339(boundary).unwrap().to_utc() + delta;
            assert!(serde_json::to_string(&Timestamp { at }).is_err(), "{at}");
            assert!(
                serde_json::from_str::<Timestamp>(offset_input).is_err(),
                "{offset_input}"
            );
        }
    }

    #[test]
    fn serde_round_trips_the_first_and_last_four_digit_utc_years() {
        for (input, expected) in [
            (
                r#"{"at":"0000-01-01T01:00:00+01:00"}"#,
                r#"{"at":"0000-01-01T00:00:00.000Z"}"#,
            ),
            (
                r#"{"at":"9999-12-31T22:59:59.9999-01:00"}"#,
                r#"{"at":"9999-12-31T23:59:59.999Z"}"#,
            ),
        ] {
            let timestamp: Timestamp = serde_json::from_str(input).unwrap();
            let serialized = serde_json::to_string(&timestamp).unwrap();
            assert_eq!(serialized, expected);
            let read_back: Timestamp = serde_json::from_str(&serialized).unwrap();
            assert_eq!(read_back.at, timestamp.at);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn tokio_clock_advances_with_paused_time() {
        tokio::time::advance(Duration::from_secs(5)).await;
        let start = DateTime::UNIX_EPOCH;
        let clock = TokioClock::new(start);
        assert_eq!(clock.now(), start);
        tokio::time::advance(Duration::from_millis(1_234)).await;
        assert_eq!(clock.now(), start + TimeDelta::milliseconds(1_234));
    }

    #[tokio::test(start_paused = true)]
    async fn tokio_clock_caps_elapsed_time_at_the_maximum_utc_timestamp() {
        let max = DateTime::<Utc>::MAX_UTC;
        let start = max - TimeDelta::milliseconds(1);
        let clock = TokioClock::new(start);
        tokio::time::advance(Duration::from_millis(2)).await;
        assert_eq!(clock.now(), max);
    }
}
