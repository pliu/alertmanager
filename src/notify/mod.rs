pub mod decision;
pub mod message;

use chrono::{DateTime, Utc};

use crate::{config::Config, dispatch::Route};

pub use decision::{DecideInput, Decision, decide};

/// Names of the intervals that mute this route now.
pub fn muted_by_time(config: &Config, route: &Route, now: DateTime<Utc>) -> Vec<String> {
    let contains_now = |name: &String| {
        config
            .time_intervals
            .get(name)
            .is_some_and(|interval| interval.contains(now))
    };
    let mut muted: Vec<_> = route
        .mute_time_intervals
        .iter()
        .filter(|name| contains_now(name))
        .cloned()
        .collect();
    if !route.active_time_intervals.iter().any(contains_now) {
        muted.extend(route.active_time_intervals.iter().cloned());
    }
    muted
}

#[cfg(test)]
mod tests;
