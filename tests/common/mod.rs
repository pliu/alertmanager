use std::fs;
use std::sync::Arc;
use std::time::Duration;

use alertmanager::store::StateStore;
use alertmanager::time::TokioClock;
use alertmanager::{pipeline::App, server};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header::CONTENT_TYPE};
use axum::response::Response;
use chrono::{DateTime, Utc};
use serde_json::Value;
use tower::ServiceExt;

pub const NOW: &str = "2026-01-01T10:00:00.000Z";

pub fn now() -> DateTime<Utc> {
    NOW.parse().unwrap()
}

pub fn app_and_router(yaml: &str, team: &str, store: Arc<dyn StateStore>) -> (Arc<App>, Router) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("alertmanager.yml");
    let team_dir = dir.path().join("teams/data");
    fs::create_dir_all(&team_dir).unwrap();
    fs::write(team_dir.join("alertmanager.yml"), team).unwrap();
    fs::write(&path, format!("teams_dir: teams\n{yaml}")).unwrap();
    let queue = Arc::new(alertmanager::queue::InMemoryQueue::new(
        32.try_into().unwrap(),
    ));
    let _events = queue.subscribe();
    let app = Arc::new(
        App::new(
            path.clone(),
            alertmanager::config::load(&path).unwrap(),
            store,
            Arc::new(TokioClock::new(now())),
            "http://localhost:9093".parse().unwrap(),
            Duration::from_secs(3600),
            queue,
        )
        .unwrap(),
    );
    // Keep the files available for reloads through this router.
    let router = server::routes(app.clone()).layer(axum::Extension(Arc::new((
        dir,
        std::sync::Mutex::new(_events),
    ))));
    (app, router)
}

pub async fn request(
    router: &Router,
    method: Method,
    path: &str,
    content_type: Option<&str>,
    body: impl Into<Body>,
) -> Response {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(content_type) = content_type {
        request = request.header(CONTENT_TYPE, content_type);
    }
    router
        .clone()
        .oneshot(request.body(body.into()).unwrap())
        .await
        .unwrap()
}

pub async fn decode(response: Response, status: StatusCode) -> Value {
    let (parts, body) = response.into_parts();
    let body = to_bytes(body, usize::MAX).await.unwrap();
    assert_eq!(parts.status, status, "{}", String::from_utf8_lossy(&body));
    assert_eq!(parts.headers[CONTENT_TYPE], "application/json");
    serde_json::from_slice(&body).unwrap()
}

pub async fn empty_ok(response: Response) {
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );
}
