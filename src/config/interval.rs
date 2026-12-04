use std::ops::{Range, RangeInclusive};

use chrono::{DateTime, Datelike, Timelike, Utc};
use chrono_tz::Tz;
use serde::{Serialize, Serializer};

use super::{Validation, yaml::Node};

/// A named union of local-time calendar entries.
#[derive(Clone, Debug, Serialize)]
pub struct TimeInterval {
    name: String,
    time_intervals: Vec<Entry>,
}

impl TimeInterval {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub(super) fn compile(name: String, entries: &Node<'_>, validation: &mut Validation) -> Self {
        let time_intervals = entries
            .items()
            .map(|entry| {
                let yaml = EntryYaml::from_node(&entry);
                Entry::compile(yaml, |path, reason| {
                    validation.problem(entry.field(path), reason);
                })
            })
            .collect();
        Self {
            name,
            time_intervals,
        }
    }

    pub fn contains(&self, at: DateTime<Utc>) -> bool {
        self.time_intervals.iter().any(|entry| entry.contains(at))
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
#[derive(Clone, Debug, Serialize)]
struct EntryYaml {
    #[serde(skip_serializing_if = "Option::is_none")]
    times: Option<Vec<TimeRangeYaml>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    weekdays: Option<Vec<RangeYaml>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    days_of_month: Option<Vec<RangeYaml>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    months: Option<Vec<RangeYaml>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    years: Option<Vec<RangeYaml>>,
    location: String,
}

impl EntryYaml {
    fn from_node(entry: &Node<'_>) -> Self {
        let ranges = |key| {
            entry.get(key).map(|list| {
                list.items()
                    .map(|node| {
                        if let Some(number) = node.value.as_i64() {
                            RangeYaml::Number(number)
                        } else {
                            RangeYaml::Text(node.value.as_str().unwrap().to_owned())
                        }
                    })
                    .collect()
            })
        };
        Self {
            times: entry.get("times").map(|list| {
                list.items()
                    .map(|range| TimeRangeYaml {
                        start_time: range.text("start_time").map(str::to_owned),
                        end_time: range.text("end_time").map(str::to_owned),
                    })
                    .collect()
            }),
            weekdays: ranges("weekdays"),
            days_of_month: ranges("days_of_month"),
            months: ranges("months"),
            years: ranges("years"),
            location: entry.text("location").unwrap_or("UTC").to_owned(),
        }
    }
}

impl Serialize for Entry {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.yaml.serialize(serializer)
    }
}

impl Entry {
    fn compile(yaml: EntryYaml, mut report: impl FnMut(&str, &'static str)) -> Self {
        let location = yaml.location.parse().unwrap_or_else(|_| {
            report("location", "expected an IANA time zone name");
            chrono_tz::UTC
        });
        let times = yaml.times.as_ref().map(|ranges| {
            ranges
                .iter()
                .enumerate()
                .filter_map(|(index, range)| {
                    range.parse(|field, reason| {
                        report(&format!("times[{index}]{field}"), reason);
                    })
                })
                .collect()
        });
        let weekdays = parse_field(
            &yaml.weekdays,
            "weekdays",
            |value| named_index(&WEEKDAYS, value),
            false,
            &mut report,
        );
        let days_of_month = parse_field(
            &yaml.days_of_month,
            "days_of_month",
            parse_day,
            true,
            &mut report,
        );
        let months = parse_field(&yaml.months, "months", parse_month, false, &mut report);
        let years = parse_field(
            &yaml.years,
            "years",
            |value| value.parse().ok(),
            false,
            &mut report,
        );
        Self {
            yaml,
            location,
            times,
            weekdays,
            days_of_month,
            months,
            years,
        }
    }
}

fn parse_field(
    field: &Option<Vec<RangeYaml>>,
    name: &'static str,
    parse_bound: impl Fn(&str) -> Option<i32>,
    allow_mixed_signs: bool,
    report: &mut impl FnMut(&str, &'static str),
) -> Option<Vec<RangeInclusive<i32>>> {
    field.as_ref().map(|values| {
        values
            .iter()
            .enumerate()
            .filter_map(
                |(index, value)| match value.parse(&parse_bound, allow_mixed_signs) {
                    Ok(range) => Some(range),
                    Err(reason) => {
                        report(&format!("{name}[{index}]"), reason);
                        None
                    }
                },
            )
            .collect()
    })
}

#[derive(Clone, Debug, Serialize)]
struct TimeRangeYaml {
    start_time: Option<String>,
    end_time: Option<String>,
}

impl TimeRangeYaml {
    fn parse(&self, mut report: impl FnMut(&str, &'static str)) -> Option<Range<u32>> {
        let start = checked_minute(self.start_time.as_deref(), false)
            .map_err(|reason| report(".start_time", reason))
            .ok();
        let end = checked_minute(self.end_time.as_deref(), true)
            .map_err(|reason| report(".end_time", reason))
            .ok();
        let (start, end) = (start?, end?);
        if start >= end {
            report("", "start_time must be before end_time");
            return None;
        }
        Some(start..end)
    }
}

fn checked_minute(value: Option<&str>, end: bool) -> Result<u32, &'static str> {
    let value = value.ok_or("required field")?;
    parse_minute(value, end).ok_or(if end {
        "expected HH:MM from 00:00 through 24:00"
    } else {
        "expected HH:MM from 00:00 through 23:59"
    })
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

#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
enum RangeYaml {
    Number(i64),
    Text(String),
}

impl RangeYaml {
    fn parse(
        &self,
        parse_bound: impl Fn(&str) -> Option<i32>,
        allow_mixed_signs: bool,
    ) -> Result<RangeInclusive<i32>, &'static str> {
        let number;
        let value = match self {
            Self::Number(value) => {
                number = value.to_string();
                number.as_str()
            }
            Self::Text(text) => text.as_str(),
        };
        let (start, end) = value.split_once(':').unwrap_or((value, value));
        let start = parse_bound(start).ok_or("invalid range bound")?;
        let end = parse_bound(end).ok_or("invalid range bound")?;
        if start > end && !(allow_mixed_signs && start.signum() != end.signum()) {
            return Err("range start is after its end");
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

#[cfg(test)]
mod tests;
