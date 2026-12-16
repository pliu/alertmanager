mod alerts;
mod error;
pub mod model;
mod query;
mod silences;

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, FromRequest, Query, Request, State};
use axum::http::{StatusCode, header::CONTENT_TYPE};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::pipeline::App;
use crate::time::rfc3339_millis;

use self::error::ApiError;

const MAX_BODY: usize = 10 * 1024 * 1024;

pub fn router(app: Arc<App>) -> Router {
    let v2 = Router::new()
        .route("/alerts", get(alerts::list).post(alerts::receive))
        .route("/alerts/groups", get(alerts::groups))
        .route("/silences", get(silences::list).post(silences::set))
        .route("/silence/{id}", get(silences::get).delete(silences::expire))
        .route("/receivers", get(receivers))
        .route("/teams", get(teams))
        .route("/routes", get(routes))
        .route("/status", get(status))
        .fallback(error::not_found)
        .method_not_allowed_fallback(error::method_not_allowed)
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(app);
    Router::new().nest_service("/api/v2", v2)
}

#[derive(Deserialize)]
struct Timestamp(#[serde(with = "rfc3339_millis")] DateTime<Utc>);

async fn read_json_body(request: Request) -> Result<Bytes, ApiError> {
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
    Bytes::from_request(request, &()).await.map_err(|error| {
        if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
            ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "body exceeds 10 MiB")
        } else {
            ApiError::bad_request("could not read request body")
        }
    })
}

async fn receivers(State(app): State<Arc<App>>) -> Json<Vec<model::Receiver>> {
    let pipeline = app.read_pipeline(Arc::clone).await;
    Json(
        pipeline
            .config
            .receivers
            .keys()
            .cloned()
            .map(|name| model::Receiver { name })
            .collect(),
    )
}

async fn teams(State(app): State<Arc<App>>) -> Json<Vec<crate::config::TeamId>> {
    Json(
        app.read_pipeline(|pipeline| pipeline.config.teams.keys().cloned().collect())
            .await,
    )
}

#[derive(Deserialize)]
struct TeamQuery {
    #[serde(default)]
    team: String,
}

/// List every destination node, even if it currently has no alert groups.
async fn routes(
    State(app): State<Arc<App>>,
    Query(params): Query<TeamQuery>,
) -> Result<Json<Vec<String>>, ApiError> {
    let filter = query::parse_team(&params.team)?;
    let config = app.read_pipeline(|pipeline| pipeline.config.clone()).await;
    let mut nodes = Vec::new();
    if filter.matches(None) {
        nodes.push(format!("shared/{}", config.route.name));
    }
    for (id, team) in &config.teams {
        if filter.matches(Some(id)) {
            // Team roots provide defaults and cannot receive groups directly.
            for branch in &team.root.routes {
                branch.visit(&mut |route| nodes.push(format!("{id}/{}", route.name)));
            }
        }
    }
    Ok(Json(nodes))
}

async fn status(
    State(app): State<Arc<App>>,
    Query(params): Query<TeamQuery>,
) -> Result<Json<Value>, ApiError> {
    let filter = query::parse_team(&params.team)?;
    let (active, rejection) = app.config_status().await;
    let yaml = active.redacted_yaml_for(&filter).ok_or_else(|| {
        ApiError::new(
            StatusCode::NOT_FOUND,
            "This team has no active configuration.",
        )
    })?;
    let mut config = json!({"original":yaml, "teams":active.report});
    if let Some(errors) = rejection {
        config["rejectedReloadErrors"] = json!(errors);
    }
    Ok(Json(json!({
        "cluster": { "status": "disabled" },
        "versionInfo": {
            "version": env!("CARGO_PKG_VERSION"),
            "revision": env!("ALERTMANAGER_REVISION"),
        },
        "config": config,
        "uptime": rfc3339_millis::format(&app.started_at),
    })))
}
