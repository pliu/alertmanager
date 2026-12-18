use crate::pipeline::{App, ReloadError};
use crate::silences::{SilenceState, state};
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
        .route("/metrics", get(scrape))
        .with_state(app.clone())
        .merge(crate::api::router(app))
        .merge(crate::ui::router())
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
fn allowed_reload(headers: &HeaderMap) -> bool {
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

async fn reload(State(app): State<Arc<App>>, headers: HeaderMap) -> impl IntoResponse {
    if !allowed_reload(&headers) {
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

async fn scrape(State(app): State<Arc<App>>) -> Response {
    let ((firing, groups), evaluation) = app.metrics_snapshot().await;
    let now = evaluation.now();
    let mut alerts = [0; 2];
    for (i, alert) in firing.items.into_iter().enumerate() {
        if i > 0 && i % 64 == 0 {
            tokio::task::yield_now().await;
        }
        let Some(matches) = firing.matches_by_alert.get(&alert.labels.fingerprint()) else {
            continue;
        };
        let suppressed = evaluation.inhibited_by(&alert.labels).is_some()
            || !evaluation
                .silenced_by(&alert.labels, matches.teams().map(|(team, _)| team))
                .is_empty();
        alerts[usize::from(suppressed)] += 1;
    }
    let mut silences = std::collections::BTreeMap::new();
    for silence in app.silences().list() {
        let counts = silences
            .entry(silence.team.clone())
            .or_insert([0; SilenceState::ALL.len()]);
        counts[state(&silence, now) as usize] += 1;
    }

    match app
        .metrics()
        .encode(alerts, silences, groups, app.store().outbox().stats(), now)
    {
        Ok(body) => ([(CONTENT_TYPE, prometheus::TEXT_FORMAT)], body).into_response(),
        Err(error) => {
            tracing::error!(%error, "failed to encode metrics");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}
