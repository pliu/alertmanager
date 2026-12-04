mod alerts;
mod error;
mod query;

use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, State};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};

use crate::server::App;
use crate::time::rfc3339_millis;

const MAX_BODY: usize = 10 * 1024 * 1024;

pub fn router(app: Arc<App>) -> Router {
    let v2 = Router::new()
        .route("/alerts", get(alerts::list).post(alerts::receive))
        .route("/alerts/groups", get(alerts::groups))
        .route("/receivers", get(receivers))
        .route("/status", get(status))
        .fallback(error::not_found)
        .method_not_allowed_fallback(error::method_not_allowed)
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(app);
    Router::new().nest_service("/api/v2", v2)
}

async fn receivers(State(app): State<Arc<App>>) -> Json<Value> {
    let pipeline = app.pipeline().await;
    Json(json!(
        pipeline
            .config
            .receivers
            .keys()
            .map(|name| json!({ "name": name }))
            .collect::<Vec<_>>()
    ))
}

async fn status(State(app): State<Arc<App>>) -> Json<Value> {
    let pipeline = app.pipeline().await;
    Json(json!({
        "cluster": { "status": "disabled" },
        "versionInfo": {
            "version": env!("CARGO_PKG_VERSION"),
            "revision": env!("ALERTMANAGER_REVISION"),
        },
        "config": { "original": pipeline.config.to_redacted_yaml() },
        "uptime": rfc3339_millis::format(&app.started_at),
    }))
}
