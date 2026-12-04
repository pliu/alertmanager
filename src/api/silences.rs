use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path, RawQuery, Request, State};
use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use uuid::Uuid;

use crate::server::App;
use crate::silences::{SilenceError, SilenceInput, SilenceState, state};
use crate::store::Silence;
use crate::time::rfc3339_millis;

use super::error::ApiError;
use super::query::parse_bool;
use super::{Timestamp, read_json_body};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SilenceRequest {
    id: Option<String>,
    selector: String,
    starts_at: Option<Timestamp>,
    ends_at: Timestamp,
    created_by: String,
    comment: String,
}

impl SilenceRequest {
    fn parse(body: &[u8]) -> Result<SilenceInput, ApiError> {
        // Check the raw fields first so a legacy request gets the selector hint
        // even when required fields are missing or a selector is already present.
        let fields: BTreeMap<String, &RawValue> = serde_json::from_slice(body)
            .map_err(|error| ApiError::bad_request(format!("invalid silence: {error}")))?;
        if fields.contains_key("matchers") {
            return Err(ApiError::bad_request(
                r#"matchers is unsupported. A CEL selector is required, for example {"selector":"labels.cluster == \"a\""}"#,
            ));
        }
        let input: Self =
            serde_path_to_error::deserialize(&mut serde_json::Deserializer::from_slice(body))
                .map_err(|error| ApiError::bad_request(format!("invalid silence: {error}")))?;
        Ok(SilenceInput {
            id: input
                .id
                .as_deref()
                .filter(|id| !id.is_empty())
                .map(parse_id)
                .transpose()?,
            selector: input.selector,
            starts_at: input.starts_at.map(|time| time.0),
            ends_at: input.ends_at.0,
            created_by: input.created_by,
            comment: input.comment,
        })
    }
}

pub(super) async fn set(
    State(app): State<Arc<App>>,
    request: Request,
) -> Result<Json<Value>, ApiError> {
    let body = read_json_body(request).await?;
    let input = SilenceRequest::parse(&body)?;
    let id = app.silences.set(input).await.map_err(silence_error)?;
    Ok(Json(json!({ "silenceID": id })))
}

pub(super) async fn get(
    State(app): State<Arc<App>>,
    path: Result<Path<String>, PathRejection>,
) -> Result<Json<Value>, ApiError> {
    let id = path_id(path)?;
    let now = app.clock.now();
    let silence = app
        .silences
        .get(id)
        .ok_or(SilenceError::NotFound)
        .map_err(silence_error)?;
    Ok(Json(silence_json(&silence, now)))
}

pub(super) async fn expire(
    State(app): State<Arc<App>>,
    path: Result<Path<String>, PathRejection>,
) -> Result<StatusCode, ApiError> {
    app.silences
        .expire(path_id(path)?)
        .await
        .map_err(silence_error)?;
    Ok(StatusCode::OK)
}

pub(super) async fn list(
    State(app): State<Arc<App>>,
    RawQuery(query): RawQuery,
) -> Result<Json<Vec<Value>>, ApiError> {
    let (mut active, mut pending, mut expired) = (true, true, true);
    for (name, value) in url::form_urlencoded::parse(query.as_deref().unwrap_or("").as_bytes()) {
        match name.as_ref() {
            "active" => active = parse_bool(&name, &value)?,
            "pending" => pending = parse_bool(&name, &value)?,
            "expired" => expired = parse_bool(&name, &value)?,
            "filter" => {
                return Err(ApiError::bad_request(
                    "filter: matcher comparisons are unavailable for CEL silence selectors",
                ));
            }
            _ => {}
        }
    }

    let now = app.clock.now();
    let mut silences: Vec<_> = app
        .silences
        .list()
        .into_iter()
        .filter_map(|silence| {
            let order = match state(&silence, now) {
                SilenceState::Active if active => ListOrder::Active(silence.ends_at),
                SilenceState::Pending if pending => ListOrder::Pending(silence.starts_at),
                SilenceState::Expired if expired => ListOrder::Expired(Reverse(silence.ends_at)),
                _ => return None,
            };
            Some((order, silence))
        })
        .collect();
    silences.sort_unstable_by_key(|(order, silence)| (*order, silence.id));
    Ok(Json(
        silences
            .into_iter()
            .map(|(_, silence)| silence_json(&silence, now))
            .collect(),
    ))
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ListOrder {
    Active(DateTime<Utc>),
    Pending(DateTime<Utc>),
    Expired(Reverse<DateTime<Utc>>),
}

fn silence_json(silence: &Silence, now: DateTime<Utc>) -> Value {
    let state = match state(silence, now) {
        SilenceState::Active => "active",
        SilenceState::Pending => "pending",
        SilenceState::Expired => "expired",
    };
    json!({
        "id": silence.id,
        "selector": silence.selector,
        "startsAt": rfc3339_millis::format(&silence.starts_at),
        "endsAt": rfc3339_millis::format(&silence.ends_at),
        "createdBy": silence.created_by,
        "comment": silence.comment,
        "updatedAt": rfc3339_millis::format(&silence.updated_at),
        "status": { "state": state },
    })
}

fn parse_id(id: &str) -> Result<Uuid, ApiError> {
    Uuid::parse_str(id).map_err(|_| ApiError::bad_request("id: expected a UUID"))
}

fn path_id(path: Result<Path<String>, PathRejection>) -> Result<Uuid, ApiError> {
    let Path(id) = path.map_err(|_| ApiError::bad_request("id: expected a UUID"))?;
    parse_id(&id)
}

fn silence_error(error: SilenceError) -> ApiError {
    match error {
        SilenceError::Invalid(message) => ApiError::bad_request(message),
        SilenceError::NotFound => ApiError::new(StatusCode::NOT_FOUND, error.to_string()),
        SilenceError::Store(error) => {
            tracing::error!(%error, "silence store operation failed");
            ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
        }
    }
}
