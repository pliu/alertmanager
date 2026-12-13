use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use axum::Json;
use axum::extract::{RawQuery, Request, State};
use axum::http::StatusCode;
use chrono::{DateTime, Datelike, TimeDelta, Utc};
use serde_json::value::RawValue;

use crate::alerts::{Alert, LabelSet};
use crate::config::Config;
use crate::notify::muted_by_time;
use crate::server::{App, Pipeline};
use crate::time::rfc3339_millis;

use super::error::ApiError;
use super::query::AlertQuery;
use super::{Timestamp, read_json_body};

use super::model::{AlertRequest, AlertStatus, AlertView, GroupView, Receiver};

impl AlertRequest<Timestamp> {
    fn parse(raw: &RawValue) -> Result<Self, String> {
        if !raw.get().starts_with('{') {
            return Err("expected an alert object".into());
        }
        serde_path_to_error::deserialize(&mut serde_json::Deserializer::from_str(raw.get()))
            .map_err(|error| error.to_string())
    }

    fn into_alert(mut self, config: &Config, now: DateTime<Utc>) -> Result<Alert, String> {
        let labels = LabelSet::new(self.labels).map_err(|error| error.to_string())?;
        let given = |t: Timestamp| (t.0.year() != 1).then_some(t.0);
        let start = self.starts_at.and_then(given);
        let end = self.ends_at.and_then(given);
        let starts_at = start.unwrap_or_else(|| end.map_or(now, |end| now.min(end)));
        let ends_at = match end {
            Some(end) => end,
            None => TimeDelta::from_std(config.resolve_timeout)
                .ok()
                .and_then(|timeout| now.checked_add_signed(timeout))
                .filter(|end| rfc3339_millis::validate_year(end).is_ok())
                .ok_or("default endsAt is out of range")?,
        };
        if ends_at < starts_at {
            return Err("endsAt is before startsAt".into());
        }
        self.annotations.retain(|_, value| !value.is_empty());
        Ok(Alert {
            labels: Arc::new(labels),
            annotations: self.annotations,
            generator_url: self.generator_url,
            starts_at,
            ends_at,
            ends_at_defaulted: end.is_none(),
            updated_at: now,
            revision: 0,
        })
    }
}

pub(super) async fn receive(
    State(app): State<Arc<App>>,
    request: Request,
) -> Result<StatusCode, ApiError> {
    if !app.is_ready() {
        return Err(ApiError::shutting_down());
    }
    let body = read_json_body(request).await?;
    let raw_alerts: Vec<&RawValue> = serde_json::from_slice(&body)
        .map_err(|error| ApiError::bad_request(format!("invalid alert array: {error}")))?;
    let inputs: Vec<_> = raw_alerts.into_iter().map(AlertRequest::parse).collect();
    let mut errors = Vec::new();
    let (mut firing, mut resolved) = (0, 0);
    app.ingest_with(|config, now| {
        let mut alerts = Vec::new();
        for (index, input) in inputs.into_iter().enumerate() {
            match input.and_then(|input| input.into_alert(config, now)) {
                Ok(alert) => {
                    if alert.is_firing(now) {
                        firing += 1;
                    } else {
                        resolved += 1;
                    }
                    alerts.push(alert);
                }
                Err(reason) => {
                    app.metrics.invalid_alert();
                    errors.push(format!("alert[{index}]: {reason}"));
                }
            }
        }
        alerts
    })
    .await
    .map_err(|error| ApiError::new(StatusCode::SERVICE_UNAVAILABLE, error.to_string()))?;
    app.metrics.alerts_received(firing, resolved);
    if errors.is_empty() {
        Ok(StatusCode::OK)
    } else {
        Err(ApiError::bad_request(errors.join("\n")))
    }
}

pub(super) async fn list(
    State(app): State<Arc<App>>,
    RawQuery(query): RawQuery,
) -> Result<Json<Vec<AlertView>>, ApiError> {
    let query = AlertQuery::parse(query, false)?;
    let (pipeline, alerts, now) = app
        .read_pipeline(|pipeline| {
            let now = app.clock.now();
            (Arc::clone(pipeline), app.alerts.firing(now), now)
        })
        .await;
    let alerts = alerts
        .iter()
        .filter(|alert| query.matches_labels(&alert.labels))
        .filter_map(|alert| {
            let receivers = alert_receivers(&pipeline, &alert.labels);
            if !receivers.iter().any(|name| query.matches_receiver(name)) {
                return None;
            }
            let status = AlertStatus::new(&app, &pipeline, &alert.labels, now, &[]);
            status
                .included(&query)
                .then(|| AlertView::new(alert, receivers, status))
        })
        .collect();
    Ok(Json(alerts))
}

pub(super) async fn groups(
    State(app): State<Arc<App>>,
    RawQuery(query): RawQuery,
) -> Result<Json<Vec<GroupView>>, ApiError> {
    let query = AlertQuery::parse(query, true)?;
    let (pipeline, mut groups, now) = app
        .read_pipeline(|pipeline| {
            let now = app.clock.now();
            (Arc::clone(pipeline), pipeline.dispatcher.groups(), now)
        })
        .await;
    groups.sort_unstable_by(|a, b| {
        (&a.labels, &a.route.receiver, &a.key).cmp(&(&b.labels, &b.route.receiver, &b.key))
    });
    let result = groups
        .into_iter()
        .filter(|group| query.matches_receiver(&group.route.receiver))
        .filter_map(|group| {
            let muted_by = muted_by_time(&pipeline.config, &group.route, now);
            let mut any_active = false;
            let alerts: Vec<_> = group
                .alerts
                .iter()
                .filter(|alert| alert.is_firing(now) && query.matches_labels(&alert.labels))
                .filter_map(|alert| {
                    let status = AlertStatus::new(&app, &pipeline, &alert.labels, now, &muted_by);
                    if !status.included(&query) {
                        return None;
                    }
                    any_active |= status.state == "active";
                    let receivers = alert_receivers(&pipeline, &alert.labels);
                    Some(AlertView::new(alert, receivers, status))
                })
                .collect();
            if alerts.is_empty() || (!query.muted && !any_active) {
                return None;
            }
            Some(GroupView {
                group_key: group.key,
                labels: group.labels,
                receiver: Receiver {
                    name: group.route.receiver.clone(),
                },
                route_labels: BTreeMap::new(),
                alerts,
            })
        })
        .collect();
    Ok(Json(result))
}

impl AlertStatus {
    fn new(
        app: &App,
        pipeline: &Pipeline,
        labels: &LabelSet,
        now: DateTime<Utc>,
        muted_by: &[String],
    ) -> Self {
        let silenced_by = app.silences.silenced_by(labels, now);
        let inhibited_by: Vec<_> = pipeline
            .inhibitor
            .inhibited_by(labels, now)
            .map(|fingerprint| fingerprint.to_string())
            .into_iter()
            .collect();
        let state = if silenced_by.is_empty() && inhibited_by.is_empty() && muted_by.is_empty() {
            "active"
        } else {
            "suppressed"
        };
        Self {
            state: state.into(),
            silenced_by,
            inhibited_by,
            muted_by: muted_by.to_vec(),
        }
    }

    fn included(&self, query: &AlertQuery) -> bool {
        (query.active || self.state != "active")
            && (query.silenced || self.silenced_by.is_empty())
            && (query.inhibited || self.inhibited_by.is_empty())
    }
}

fn alert_receivers(pipeline: &Pipeline, labels: &LabelSet) -> Vec<String> {
    let mut seen = HashSet::new();
    let routes = pipeline.router.find(labels);
    routes
        .iter()
        .filter(|route| seen.insert(route.receiver.as_str()))
        .map(|route| route.receiver.clone())
        .collect()
}

impl AlertView {
    fn new(alert: &Alert, receivers: Vec<String>, status: AlertStatus) -> Self {
        Self {
            labels: alert.labels.as_map().clone(),
            annotations: alert.annotations.clone(),
            starts_at: rfc3339_millis::format(&alert.starts_at),
            ends_at: rfc3339_millis::format(&alert.ends_at),
            updated_at: rfc3339_millis::format(&alert.updated_at),
            generator_url: alert.generator_url.clone(),
            fingerprint: alert.labels.fingerprint().to_string(),
            receivers: receivers
                .into_iter()
                .map(|name| Receiver { name })
                .collect(),
            status,
        }
    }
}
