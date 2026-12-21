use crate::auth::{Principal, TrustedProxy};
use crate::pipeline::{App, ReloadError};
use axum::Router as HttpRouter;
use axum::extract::State;
use axum::http::StatusCode;
use axum::http::{
    HeaderMap,
    header::{CONTENT_TYPE, HOST, ORIGIN},
};
use axum::response::IntoResponse;
use axum::response::Response;
use axum::routing::{get, post};
use std::sync::Arc;
pub fn routes(app: Arc<App>) -> HttpRouter {
    HttpRouter::new()
        .route("/-/healthy", get(|| async { StatusCode::OK }))
        .route("/-/ready", get(ready))
        .route("/-/reload", post(reload))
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

// Allow non-browser administrative clients. Reject browser submissions
// from other sites, including form posts that need no CORS preflight.
pub(crate) fn same_origin(headers: &HeaderMap) -> bool {
    if let Some(site) = headers.get("sec-fetch-site")
        && site != "same-origin"
        && site != "none"
    {
        return false;
    }
    let Some(origin) = headers.get(ORIGIN) else {
        return true;
    };
    let Some(host) = headers.get(HOST).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let Ok(origin) = origin.to_str() else {
        return false;
    };
    ["http://", "https://"].iter().any(|scheme| {
        origin
            .strip_prefix(scheme)
            .is_some_and(|authority| authority.eq_ignore_ascii_case(host))
    })
}

async fn reload(State(app): State<Arc<App>>, principal: Principal, headers: HeaderMap) -> Response {
    let config = app.incoming_config().await;
    match principal.access(&config) {
        Ok(access) if access.admin => (),
        Ok(_) => return StatusCode::FORBIDDEN.into_response(),
        Err(code) => return code.into_response(),
    }
    if !same_origin(&headers) {
        return (StatusCode::FORBIDDEN, "cross-origin reload rejected").into_response();
    }
    match app.reload().await {
        Ok(report) if report.is_partial() => axum::Json(report).into_response(),
        Ok(_) => StatusCode::OK.into_response(),
        Err(ReloadError::Routing) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "reload route evaluation failed",
        )
            .into_response(),
        Err(ReloadError::ShuttingDown) => {
            (StatusCode::SERVICE_UNAVAILABLE, "server is shutting down").into_response()
        }
        Err(ReloadError::Invalid(error)) => {
            let body = error
                .problems
                .iter()
                .map(|problem| single_line(&problem.to_string()))
                .collect::<Vec<_>>()
                .join("\n");
            (StatusCode::BAD_REQUEST, body).into_response()
        }
    }
}

fn single_line(text: &str) -> String {
    text.replace('\r', "\\r").replace('\n', "\\n")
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
