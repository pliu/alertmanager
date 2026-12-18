use std::cmp::Reverse;
use std::sync::Arc;

use axum::Json;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path, RawQuery, Request, State};
use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::config::Scope;
use crate::pipeline::App;
use crate::silences::{SilenceError, SilenceInput, SilenceState, state};
use crate::store::Silence;
use crate::time::rfc3339_millis;

use super::error::ApiError;
use super::query::{parse_bool, team_filter};
use super::{Timestamp, read_json_body};

use super::model::{SilenceRequest, SilenceResult, SilenceStatus, SilenceView};

impl SilenceRequest<Timestamp> {
    fn parse(body: &[u8]) -> Result<(SilenceInput, Option<DateTime<Utc>>), ApiError> {
        // Serde also accepts positional arrays for structs. Require one JSON object.
        if body.trim_ascii_start().first() != Some(&b'{') {
            return Err(ApiError::bad_request("invalid silence: expected an object"));
        }
        let mut json = serde_json::Deserializer::from_slice(body);
        let input: Self = serde_path_to_error::deserialize(&mut json)
            .map_err(|error| ApiError::bad_request(format!("invalid silence: {error}")))?;
        json.end()
            .map_err(|error| ApiError::bad_request(format!("invalid silence: {error}")))?;
        Ok((
            SilenceInput {
                team: input.team,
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
            },
            input.expected_updated_at.map(|t| t.0),
        ))
    }
}

pub(super) async fn set(
    State(app): State<Arc<App>>,
    request: Request,
) -> Result<Json<SilenceResult>, ApiError> {
    let body = read_json_body(request).await?;
    let (input, expected) = SilenceRequest::parse(&body)?;
    if input.id.is_none()
        && let Scope::Team(id) = &input.team
        && !app.incoming_config().await.teams.contains_key(id)
    {
        return Err(ApiError::bad_request(format!("team: unknown team {id}")));
    }
    let id = app
        .silences()
        .set_if_current(input, expected)
        .await
        .map_err(silence_error)?;
    Ok(Json(SilenceResult { id: id.to_string() }))
}

pub(super) async fn get(
    State(app): State<Arc<App>>,
    path: Result<Path<String>, PathRejection>,
) -> Result<Json<SilenceView>, ApiError> {
    let id = path_id(path)?;
    let now = app.now();
    let silence = app
        .silences()
        .get(id)
        .ok_or(SilenceError::NotFound)
        .map_err(silence_error)?;
    Ok(Json(silence_view(&silence, now)))
}

pub(super) async fn expire(
    State(app): State<Arc<App>>,
    path: Result<Path<String>, PathRejection>,
) -> Result<StatusCode, ApiError> {
    app.silences()
        .expire(path_id(path)?)
        .await
        .map_err(silence_error)?;
    Ok(StatusCode::OK)
}

pub(super) async fn list(
    State(app): State<Arc<App>>,
    RawQuery(query): RawQuery,
) -> Result<Json<Vec<SilenceView>>, ApiError> {
    let team = team_filter(query.as_deref())?;
    let (mut active, mut pending, mut expired) = (true, true, true);
    for (name, value) in url::form_urlencoded::parse(query.as_deref().unwrap_or("").as_bytes()) {
        match name.as_ref() {
            "active" => active = parse_bool(&name, &value)?,
            "pending" => pending = parse_bool(&name, &value)?,
            "expired" => expired = parse_bool(&name, &value)?,
            "filter" => {
                return Err(ApiError::bad_request("filter: unsupported for silences"));
            }
            _ => {}
        }
    }

    let now = app.now();
    let mut silences: Vec<_> = app
        .silences()
        .list()
        .into_iter()
        .filter(|silence| team.matches(silence.team.team_id()))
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
            .map(|(_, silence)| silence_view(&silence, now))
            .collect(),
    ))
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ListOrder {
    Active(DateTime<Utc>),
    Pending(DateTime<Utc>),
    Expired(Reverse<DateTime<Utc>>),
}

fn silence_view(silence: &Silence, now: DateTime<Utc>) -> SilenceView {
    SilenceView {
        team: silence.team.clone(),
        id: silence.id.to_string(),
        selector: silence.selector.clone(),
        starts_at: rfc3339_millis::format(&silence.starts_at),
        ends_at: rfc3339_millis::format(&silence.ends_at),
        created_by: silence.created_by.clone(),
        comment: silence.comment.clone(),
        updated_at: rfc3339_millis::format(&silence.updated_at),
        status: SilenceStatus {
            state: state(silence, now),
        },
    }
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
        SilenceError::Conflict => ApiError::new(StatusCode::CONFLICT, error.to_string()),
        SilenceError::NotFound => ApiError::new(StatusCode::NOT_FOUND, error.to_string()),
        SilenceError::Store(error) => {
            tracing::error!(%error, "silence store operation failed");
            ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
        }
    }
}
