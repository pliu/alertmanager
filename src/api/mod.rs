mod alerts;
mod error;
pub mod model;
mod query;
mod silences;

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, FromRequest, RawQuery, Request, State};
use axum::http::{StatusCode, header::CONTENT_TYPE};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::auth::{Access, Principal};
use crate::pipeline::App;
use crate::time::rfc3339_millis;

use self::error::ApiError;

const MAX_BODY: usize = 10 * 1024 * 1024;

pub fn router(app: Arc<App>) -> Router {
    let v2 = Router::new()
        .route("/access", get(access))
        .route("/alerts", get(alerts::list).post(alerts::receive))
        .route("/alerts/groups", get(alerts::groups))
        .route("/alerts/dry-run", post(alerts::dry_run))
        .route("/silences", get(silences::list).post(silences::set))
        .route("/silence/{id}", get(silences::get).delete(silences::expire))
        .route("/receivers", get(receivers))
        .route("/teams", get(teams))
        .route("/routes", get(routes))
        .route("/status", get(status))
        .fallback(error::not_found)
        .method_not_allowed_fallback(error::method_not_allowed)
        .layer(axum::Extension(Arc::new(
            crate::selector::SelectorCache::default(),
        )))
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

async fn access(
    State(app): State<Arc<App>>,
    principal: Result<Principal, StatusCode>,
) -> Result<Json<Access>, ApiError> {
    let config = app.incoming_config().await;
    Ok(Json(principal?.access(&config)?))
}

async fn receivers(State(app): State<Arc<App>>) -> Json<Vec<model::Receiver>> {
    Json(
        app.incoming_config()
            .await
            .receiver_names()
            .into_iter()
            .map(|name| model::Receiver { name })
            .collect(),
    )
}

async fn teams(State(app): State<Arc<App>>) -> Json<Vec<crate::team::TeamId>> {
    Json(app.incoming_config().await.teams.keys().cloned().collect())
}

/// List every destination node, even if it currently has no alert groups.
async fn routes(
    State(app): State<Arc<App>>,
    RawQuery(query): RawQuery,
) -> Result<Json<Vec<String>>, ApiError> {
    let filter = query::team_filter(query.as_deref())?;
    let config = app.incoming_config().await;
    let mut nodes = Vec::new();
    config.visit_routes(&filter, |scope, route| {
        nodes.push(scope.qualify(&route.name))
    });
    Ok(Json(nodes))
}

async fn status(
    State(app): State<Arc<App>>,
    RawQuery(query): RawQuery,
) -> Result<Json<Value>, ApiError> {
    let filter = query::team_filter(query.as_deref())?;
    let (active, rejection) = app.config_status().await;
    let missing = || {
        ApiError::new(
            StatusCode::NOT_FOUND,
            "This team has no active configuration.",
        )
    };
    let structured = url::form_urlencoded::parse(query.as_deref().unwrap_or_default().as_bytes())
        .any(|(key, value)| key == "format" && value == "routes");
    let mut config = if structured {
        let routing = model::RouteTree::selected(&active, &filter);
        if routing.is_empty() {
            return Err(missing());
        }
        json!({"routing":routing, "teams":active.report})
    } else {
        let yaml = active.redacted_yaml_for(&filter).ok_or_else(missing)?;
        json!({"original":yaml, "teams":active.report})
    };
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
