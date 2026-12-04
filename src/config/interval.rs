use std::{
    collections::BTreeMap,
    ops::{Range, RangeInclusive},
};

use chrono::{DateTime, Datelike, Timelike, Utc};
use chrono_tz::Tz;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_yaml_ng::Value;
use thiserror::Error;

/// A named union of local-time calendar entries.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(try_from = "NamedInterval")]
pub struct TimeInterval {
    name: String,
    time_intervals: Vec<Entry>,
}

impl TimeInterval {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn contains(&self, at: DateTime<Utc>) -> bool {
        self.time_intervals.iter().any(|entry| entry.contains(at))
    }
}

#[derive(Deserialize)]
struct NamedInterval {
    name: String,
    #[serde(deserialize_with = "non_null")]
    time_intervals: Vec<Entry>,
    #[serde(flatten)]
    unknown: BTreeMap<String, Value>,
}

impl TryFrom<NamedInterval> for TimeInterval {
    type Error = IntervalError;

    fn try_from(raw: NamedInterval) -> Result<Self, Self::Error> {
        reject_unknown(&raw.unknown)?;
        if raw.name.is_empty() {
            return Err(IntervalError::Invalid {
                field: "name",
                value: raw.name,
                reason: "expected a nonempty name",
            });
        }
        Ok(Self {
            name: raw.name,
            time_intervals: raw.time_intervals,
        })
    }
}

#[derive(Clone, Debug)]
struct Entry {
    yaml: EntryYaml,
    location: Tz,
    times: Option<Vec<Range<u32>>>,
    weekdays: Option<Vec<RangeInclusive<i32>>>,
    days_of_month: Option<Vec<RangeInclusive<i32>>>,
    months: Option<Vec<RangeInclusive<i32>>>,
    years: Option<Vec<RangeInclusive<i32>>>,
}

impl Entry {
    fn contains(&self, at: DateTime<Utc>) -> bool {
        let local = at.with_timezone(&self.location);
        let minute = local.hour() * 60 + local.minute();
        matches_field(&self.times, |range| range.contains(&minute))
            && matches_field(&self.weekdays, |range| {
                range.contains(&(local.weekday().num_days_from_sunday() as i32))
            })
            && matches_field(&self.days_of_month, |range| {
                let month_length = i32::from(local.num_days_in_month());
                let resolve_day = |day| {
                    if day < 0 { month_length + 1 + day } else { day }
                };
                let days = resolve_day(*range.start())..=resolve_day(*range.end());
                days.contains(&(local.day() as i32))
            })
            && matches_field(&self.months, |range| {
                range.contains(&(local.month() as i32))
            })
            && matches_field(&self.years, |range| range.contains(&local.year()))
    }
}

fn matches_field<T>(field: &Option<Vec<T>>, matches: impl FnMut(&T) -> bool) -> bool {
    field
        .as_ref()
        .is_none_or(|ranges| ranges.iter().any(matches))
}

// Keep the original scalar spellings and omitted fields for YAML serialization.
// Matching uses only the parsed ranges and time zone.
#[derive(Clone, Debug, Deserialize, Serialize)]
struct EntryYaml {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    times: Option<Vec<TimeRangeYaml>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    weekdays: Option<Vec<RangeYaml>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    days_of_month: Option<Vec<RangeYaml>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    months: Option<Vec<RangeYaml>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    years: Option<Vec<RangeYaml>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    location: Option<String>,
    #[serde(flatten, skip_serializing)]
    unknown: BTreeMap<String, Value>,
}

fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    non_null(deserializer).map(Some)
}

fn non_null<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<T, D::Error> {
    Option::<T>::deserialize(deserializer)?
        .ok_or_else(|| serde::de::Error::custom("expected a non-null value"))
}

impl<'de> Deserialize<'de> for Entry {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let yaml: EntryYaml = non_null(deserializer)?;
        Self::try_from(yaml).map_err(serde::de::Error::custom)
    }
}

impl Serialize for Entry {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.yaml.serialize(serializer)
    }
}

impl TryFrom<EntryYaml> for Entry {
    type Error = IntervalError;

    fn try_from(yaml: EntryYaml) -> Result<Self, Self::Error> {
        reject_unknown(&yaml.unknown)?;
        let location = yaml.location.as_deref().unwrap_or("UTC");
        let location = location.parse().map_err(|_| IntervalError::Invalid {
            field: "location",
            value: location.into(),
            reason: "expected an IANA time zone name",
        })?;
        let times = parse_field(&yaml.times, TimeRangeYaml::parse)?;
        let weekdays = parse_field(&yaml.weekdays, |range| {
            range.parse("weekdays", |value| named_index(&WEEKDAYS, value), false)
        })?;
        let days_of_month = parse_field(&yaml.days_of_month, |range| {
            range.parse("days_of_month", parse_day, true)
        })?;
        let months = parse_field(&yaml.months, |range| {
            range.parse("months", parse_month, false)
        })?;
        let years = parse_field(&yaml.years, |range| {
            range.parse("years", |value| value.parse().ok(), false)
        })?;

        Ok(Self {
            yaml,
            location,
            times,
            weekdays,
            days_of_month,
            months,
            years,
        })
    }
}

fn parse_field<T, U>(
    field: &Option<Vec<T>>,
    parse: impl FnMut(&T) -> Result<U, IntervalError>,
) -> Result<Option<Vec<U>>, IntervalError> {
    field
        .as_ref()
        .map(|values| values.iter().map(parse).collect())
        .transpose()
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct TimeRangeYaml {
    start_time: String,
    end_time: String,
    #[serde(flatten, skip_serializing)]
    unknown: BTreeMap<String, Value>,
}

impl TimeRangeYaml {
    fn parse(&self) -> Result<Range<u32>, IntervalError> {
        reject_unknown(&self.unknown)?;
        let start =
            parse_minute(&self.start_time, false).ok_or_else(|| IntervalError::Invalid {
                field: "times.start_time",
                value: self.start_time.clone(),
                reason: "expected HH:MM from 00:00 through 23:59",
            })?;
        let end = parse_minute(&self.end_time, true).ok_or_else(|| IntervalError::Invalid {
            field: "times.end_time",
            value: self.end_time.clone(),
            reason: "expected HH:MM from 00:00 through 24:00",
        })?;
        if start >= end {
            return Err(IntervalError::Invalid {
                field: "times",
                value: format!("{} to {}", self.start_time, self.end_time),
                reason: "start_time must be before end_time",
            });
        }
        Ok(start..end)
    }
}

fn parse_minute(value: &str, end: bool) -> Option<u32> {
    let &[
        h1 @ b'0'..=b'9',
        h2 @ b'0'..=b'9',
        b':',
        m1 @ b'0'..=b'9',
        m2 @ b'0'..=b'9',
    ] = value.as_bytes()
    else {
        return None;
    };
    let hour = u32::from((h1 - b'0') * 10 + (h2 - b'0'));
    let minute = u32::from((m1 - b'0') * 10 + (m2 - b'0'));
    ((hour < 24 && minute < 60) || (end && hour == 24 && minute == 0)).then_some(hour * 60 + minute)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
enum RangeYaml {
    Number(i64),
    Text(String),
}

impl RangeYaml {
    fn parse(
        &self,
        field: &'static str,
        parse_bound: impl Fn(&str) -> Option<i32>,
        allow_mixed_signs: bool,
    ) -> Result<RangeInclusive<i32>, IntervalError> {
        let value = match self {
            Self::Number(number) => number.to_string(),
            Self::Text(text) => text.clone(),
        };
        let invalid = |reason| IntervalError::Invalid {
            field,
            value: value.clone(),
            reason,
        };
        let (start, end) = value.split_once(':').unwrap_or((&value, &value));
        let start = parse_bound(start).ok_or_else(|| invalid("invalid range bound"))?;
        let end = parse_bound(end).ok_or_else(|| invalid("invalid range bound"))?;
        if start > end && !(allow_mixed_signs && start.signum() != end.signum()) {
            return Err(invalid("range start is after its end"));
        }
        Ok(start..=end)
    }
}

const WEEKDAYS: [&str; 7] = [
    "sunday",
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
];
const MONTHS: [&str; 12] = [
    "january",
    "february",
    "march",
    "april",
    "may",
    "june",
    "july",
    "august",
    "september",
    "october",
    "november",
    "december",
];

fn named_index(names: &[&str], value: &str) -> Option<i32> {
    names
        .iter()
        .position(|name| name.eq_ignore_ascii_case(value))
        .map(|index| index as i32)
}

fn parse_month(value: &str) -> Option<i32> {
    named_index(&MONTHS, value)
        .map(|index| index + 1)
        .or_else(|| value.parse().ok().filter(|month| (1..=12).contains(month)))
}

fn parse_day(value: &str) -> Option<i32> {
    value
        .parse::<i32>()
        .ok()
        .filter(|day| *day != 0 && (-31..=31).contains(day))
}

#[derive(Debug, Error)]
enum IntervalError {
    #[error("invalid {field} value {value:?}: {reason}")]
    Invalid {
        field: &'static str,
        value: String,
        reason: &'static str,
    },
    #[error("unknown field {field:?} with value {value:?}")]
    Unknown { field: String, value: Value },
}

fn reject_unknown(unknown: &BTreeMap<String, Value>) -> Result<(), IntervalError> {
    if let Some((field, value)) = unknown.first_key_value() {
        return Err(IntervalError::Unknown {
            field: field.clone(),
            value: value.clone(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
