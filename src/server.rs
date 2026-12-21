use crate::auth::{Principal, TrustedProxy};
use crate::pipeline::App;
use axum::Router as HttpRouter;
use axum::extract::State;
use axum::http::StatusCode;
use axum::http::header::CONTENT_TYPE;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::routing::get;
use std::sync::Arc;
pub fn routes(app: Arc<App>) -> HttpRouter {
    HttpRouter::new()
        .route("/-/healthy", get(|| async { StatusCode::OK }))
        .route("/-/ready", get(ready))
        .route("/metrics", get(authorized_scrape))
        .with_state(app.clone())
        .merge(crate::api::router(app))
        .merge(crate::ui::router())
}

/// Only expose this router on a private listener behind an authenticating proxy.
pub fn proxy_routes(app: Arc<App>, prefix: &str) -> HttpRouter {
    let routes = routes(app.clone()).layer(axum::Extension(TrustedProxy));
    let prefix = prefix.trim_end_matches('/');
    if prefix.is_empty() {
        routes
    } else {
        HttpRouter::new()
            .route("/metrics", get(scrape))
            .with_state(app)
            .nest_service(prefix, routes)
    }
}

async fn ready(State(app): State<Arc<App>>) -> StatusCode {
    if app.is_ready() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn authorized_scrape(state: State<Arc<App>>, principal: Principal) -> Response {
    let config = state.incoming_config().await;
    match principal.access(&config) {
        Ok(access) if access.admin => scrape(state).await,
        Ok(_) => StatusCode::FORBIDDEN.into_response(),
        Err(code) => code.into_response(),
    }
}

async fn scrape(State(app): State<Arc<App>>) -> Response {
    let snapshot = app.metrics_snapshot().await;
    match app.metrics().encode(snapshot) {
        Ok(body) => ([(CONTENT_TYPE, prometheus::TEXT_FORMAT)], body).into_response(),
        Err(error) => {
            tracing::error!(%error, "failed to encode metrics");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}
