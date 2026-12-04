use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::{FromRequest, RawQuery, Request, State};
use axum::http::{StatusCode, header::CONTENT_TYPE};
use chrono::{DateTime, Datelike, TimeDelta, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json, value::RawValue};
use uuid::Uuid;

use crate::alerts::{Alert, LabelSet};
use crate::config::Config;
use crate::notify::muted_by_time;
use crate::server::{App, Pipeline};
use crate::time::rfc3339_millis;

use super::error::ApiError;
use super::query::AlertQuery;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AlertInput {
    labels: BTreeMap<String, String>,
    #[serde(default)]
    annotations: BTreeMap<String, String>,
    #[serde(default, rename = "generatorURL")]
    generator_url: String,
    #[serde(default, deserialize_with = "given_time")]
    starts_at: Option<DateTime<Utc>>,
    #[serde(default, deserialize_with = "given_time")]
    ends_at: Option<DateTime<Utc>>,
}

impl AlertInput {
    fn parse(raw: &RawValue) -> Result<Self, String> {
        if !raw.get().starts_with('{') {
            return Err("expected an alert object".into());
        }
        serde_path_to_error::deserialize(&mut serde_json::Deserializer::from_str(raw.get()))
            .map_err(|error| error.to_string())
    }

    fn into_alert(mut self, config: &Config, now: DateTime<Utc>) -> Result<Alert, String> {
        let labels = LabelSet::new(self.labels).map_err(|error| error.to_string())?;
        let start = self.starts_at;
        let end = self.ends_at;
        if matches!((start, end), (Some(start), Some(end)) if end < start) {
            return Err("endsAt is before startsAt".into());
        }

        let starts_at = start.unwrap_or_else(|| end.map_or(now, |end| now.min(end)));
        let ends_at = match end {
            Some(end) => end,
            None => TimeDelta::from_std(config.resolve_timeout)
                .ok()
                .and_then(|timeout| now.checked_add_signed(timeout))
                .filter(|end| rfc3339_millis::validate_year(end).is_ok())
                .ok_or("default endsAt is out of range")?,
        };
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

fn given_time<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<DateTime<Utc>>, D::Error> {
    #[derive(Deserialize)]
    struct Timestamp(#[serde(with = "rfc3339_millis")] DateTime<Utc>);

    Ok(Option::<Timestamp>::deserialize(deserializer)?
        .map(|timestamp| timestamp.0)
        .filter(|time| time.year() != 1))
}

pub(super) async fn receive(
    State(app): State<Arc<App>>,
    request: Request,
) -> Result<StatusCode, ApiError> {
    if !app.is_ready() {
        return Err(ApiError::shutting_down());
    }
    let media_type = request
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<mime::Mime>().ok());
    if !media_type.is_some_and(|media_type| {
        media_type.type_() == mime::APPLICATION
            && media_type.subtype() == mime::JSON
            && media_type.suffix().is_none()
    }) {
        return Err(ApiError::new(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "expected Content-Type: application/json",
        ));
    }
    let body = Bytes::from_request(request, &app).await.map_err(|error| {
        if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
            ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "body exceeds 10 MiB")
        } else {
            ApiError::bad_request("could not read request body")
        }
    })?;
    let raw_alerts: Vec<&RawValue> = serde_json::from_slice(&body)
        .map_err(|error| ApiError::bad_request(format!("invalid alert array: {error}")))?;
    let inputs: Vec<_> = raw_alerts.into_iter().map(AlertInput::parse).collect();
    let mut errors = Vec::new();
    app.ingest_with(|config, now| {
        let mut alerts = Vec::new();
        for (index, input) in inputs.into_iter().enumerate() {
            match input.and_then(|input| input.into_alert(config, now)) {
                Ok(alert) => alerts.push(alert),
                Err(reason) => errors.push(format!("alert[{index}]: {reason}")),
            }
        }
        alerts
    })
    .await
    .map_err(|_| ApiError::shutting_down())?;
    if errors.is_empty() {
        Ok(StatusCode::OK)
    } else {
        Err(ApiError::bad_request(errors.join("\n")))
    }
}

pub(super) async fn list(
    State(app): State<Arc<App>>,
    RawQuery(query): RawQuery,
) -> Result<Json<Vec<Value>>, ApiError> {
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
                .then(|| alert_json(alert, &receivers, &status))
        })
        .collect();
    Ok(Json(alerts))
}

pub(super) async fn groups(
    State(app): State<Arc<App>>,
    RawQuery(query): RawQuery,
) -> Result<Json<Vec<Value>>, ApiError> {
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
                    Some(alert_json(alert, &receivers, &status))
                })
                .collect();
            if alerts.is_empty() || (!query.muted && !any_active) {
                return None;
            }
            Some(json!({
                "labels": group.labels,
                "receiver": { "name": group.route.receiver },
                "routeLabels": {},
                "alerts": alerts,
            }))
        })
        .collect();
    Ok(Json(result))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AlertStatus<'a> {
    state: &'static str,
    silenced_by: Vec<Uuid>,
    inhibited_by: Vec<String>,
    muted_by: &'a [String],
}

impl<'a> AlertStatus<'a> {
    fn new(
        app: &App,
        pipeline: &Pipeline,
        labels: &LabelSet,
        now: DateTime<Utc>,
        muted_by: &'a [String],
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
            state,
            silenced_by,
            inhibited_by,
            muted_by,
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

fn alert_json(alert: &Alert, receivers: &[String], status: &AlertStatus<'_>) -> Value {
    json!({
        "labels": alert.labels.as_ref(),
        "annotations": alert.annotations,
        "startsAt": rfc3339_millis::format(&alert.starts_at),
        "endsAt": rfc3339_millis::format(&alert.ends_at),
        "updatedAt": rfc3339_millis::format(&alert.updated_at),
        "generatorURL": alert.generator_url,
        "fingerprint": alert.labels.fingerprint().to_string(),
        "receivers": receivers.iter().map(|name| json!({ "name": name })).collect::<Vec<_>>(),
        "status": status,
    })
}
