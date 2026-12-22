#[path = "support/http.rs"]
mod http;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use alertmanager::store::{
    NotificationEntry, NotificationLog, Silence, SilenceStore, StateStore, Store, StoreError,
};
use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Method, StatusCode};
use axum::response::Response;
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};
use uuid::Uuid;

use http::{NOW, app_and_router, decode, empty_ok, now, request};

const SILENCES: &str = "/api/v2/silences";
const SILENCE: &str = "/api/v2/silence";
const ALERTS: &str = "/api/v2/alerts";
const END: &str = "2026-01-01T12:00:00.000Z";
const SELECTOR: &str = r#"labels.cluster == "a""#;

fn setup(store: Arc<dyn StateStore>) -> Router {
    let (_, router) = app_and_router(
        "route: {name: fallback, receivers: {}, group_wait: 1h}",
        "route: {name: root, routes: [{name: main, selector: 'true', receivers: {}}]}",
        store,
    );
    router
}

async fn get(router: &Router, path: &str, status: StatusCode) -> Value {
    decode(
        request(router, Method::GET, path, None, Body::empty()).await,
        status,
    )
    .await
}

async fn post(router: &Router, path: &str, body: &Value) -> Response {
    request(
        router,
        Method::POST,
        path,
        Some("application/json"),
        body.to_string(),
    )
    .await
}

async fn delete(router: &Router, path: &str) -> Response {
    request(router, Method::DELETE, path, None, Body::empty()).await
}

fn input(ends_at: &str) -> Value {
    json!({
        "team": "data",
        "selector": SELECTOR,
        "endsAt": ends_at,
        "createdBy": "sam",
        "comment": "Maintenance",
    })
}

async fn set(router: &Router, body: &Value) -> Uuid {
    let result = decode(post(router, SILENCES, body).await, StatusCode::OK).await;
    let id = result["silenceID"]
        .as_str()
        .unwrap()
        .parse::<Uuid>()
        .unwrap();
    assert_eq!(result, json!({"silenceID": id}));
    id
}

fn returned(id: Uuid, body: &Value, starts_at: &str, updated_at: &str, state: &str) -> Value {
    json!({
        "id": id,
        "team": body["team"],
        "selector": body["selector"],
        "startsAt": starts_at,
        "endsAt": body["endsAt"],
        "createdBy": body["createdBy"],
        "comment": body["comment"],
        "updatedAt": updated_at,
        "status": {"state": state},
    })
}

#[tokio::test(start_paused = true)]
async fn edits_preserve_identity_and_cannot_revive_an_expired_silence() {
    let router = setup(Arc::new(Store::in_memory()));
    let mut body = input(END);
    body["id"] = json!("");
    let id = set(&router, &body).await;
    let path = format!("{SILENCE}/{id}");
    let initial = returned(id, &body, NOW, NOW, "active");
    assert_eq!(
        get(&router, "/api/v2/silences?team=shared", StatusCode::OK).await,
        json!([])
    );
    assert_eq!(
        get(&router, "/api/v2/silences?team=data", StatusCode::OK).await,
        json!([initial])
    );
    assert_eq!(get(&router, &path, StatusCode::OK).await, initial);
    assert_eq!(
        get(&router, SILENCES, StatusCode::OK).await,
        json!([initial])
    );

    tokio::time::advance(Duration::from_secs(1)).await;
    let changed_at = "2026-01-01T10:00:01.000Z";
    body["id"] = json!(id);
    body["comment"] = json!("Extended maintenance");
    assert_eq!(set(&router, &body).await, id);
    assert_eq!(
        get(&router, &path, StatusCode::OK).await,
        returned(id, &body, NOW, changed_at, "active")
    );

    tokio::time::advance(Duration::from_secs(1)).await;
    for (field, value) in [
        ("selector", r#"labels.cluster == "b""#),
        ("startsAt", END),
        ("team", "shared"),
        ("createdBy", "another"),
    ] {
        let mut invalid = body.clone();
        invalid[field] = json!(value);
        let error = decode(
            post(&router, SILENCES, &invalid).await,
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(error.as_str().unwrap().contains(field));
    }
    assert_eq!(
        get(&router, SILENCES, StatusCode::OK).await,
        json!([returned(id, &body, NOW, changed_at, "active")])
    );

    let ended_at = "2026-01-01T10:00:02.000Z";
    empty_ok(delete(&router, &path).await).await;
    assert_eq!(
        post(&router, SILENCES, &body).await.status(),
        StatusCode::CONFLICT
    );
    body["endsAt"] = json!(ended_at);
    let ended = returned(id, &body, NOW, ended_at, "expired");
    assert_eq!(get(&router, &path, StatusCode::OK).await, ended);
    tokio::time::advance(Duration::from_secs(1)).await;
    empty_ok(delete(&router, &path).await).await;
    assert_eq!(get(&router, &path, StatusCode::OK).await, ended);
}

#[tokio::test(start_paused = true)]
async fn creates_a_pending_silence_with_an_explicit_start() {
    let router = setup(Arc::new(Store::in_memory()));
    let starts_at = "2026-01-01T11:00:00.000Z";
    let mut body = input(END);
    body["startsAt"] = json!(starts_at);

    let id = set(&router, &body).await;
    let path = format!("{SILENCE}/{id}");
    assert_eq!(
        get(&router, &path, StatusCode::OK).await,
        returned(id, &body, starts_at, NOW, "pending")
    );
}

#[tokio::test(start_paused = true)]
async fn lists_two_silences_in_each_state_in_order_and_applies_state_filters() {
    let store = Arc::new(Store::in_memory());
    let now = now();
    let mut expected = Vec::new();
    let times = [
        (NOW, "2026-01-01T10:02:00.000Z", "active"),
        (NOW, "2026-01-01T10:03:00.000Z", "active"),
        ("2026-01-01T10:02:00.000Z", END, "pending"),
        (
            "2026-01-01T10:03:00.000Z",
            "2026-01-01T11:00:00.000Z",
            "pending",
        ),
        (NOW, "2026-01-01T10:01:00.000Z", "expired"),
        (NOW, "2026-01-01T10:00:30.000Z", "expired"),
    ];
    for (index, (start, end, state)) in times.into_iter().enumerate() {
        let id = Uuid::from_u128((times.len() - index) as u128);
        let ends_at = end.parse::<DateTime<Utc>>().unwrap();
        assert!(
            store
                .commit_silence(
                    None,
                    Silence {
                        team: "data".parse().unwrap(),
                        id,
                        selector: SELECTOR.into(),
                        starts_at: start.parse().unwrap(),
                        ends_at,
                        created_by: "sam".into(),
                        comment: "Maintenance".into(),
                        updated_at: now,
                        expires_at: ends_at + TimeDelta::hours(1),
                    },
                    now,
                )
                .await
                .unwrap()
        );
        expected.push(returned(id, &input(end), start, NOW, state));
    }
    let router = setup(store);
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(
        get(&router, SILENCES, StatusCode::OK).await,
        json!(expected)
    );

    for (query, range) in [
        ("active=true&pending=false&expired=false", 0..2),
        ("active=false&pending=true&expired=false", 2..4),
        ("active=false&pending=false&expired=true", 4..6),
        ("active=false&pending=false&expired=false", 0..0),
    ] {
        assert_eq!(
            get(&router, &format!("{SILENCES}?{query}"), StatusCode::OK).await,
            json!(expected[range])
        );
    }
}

#[tokio::test(start_paused = true)]
async fn creating_and_ending_a_silence_changes_matching_alert_status() {
    let router = setup(Arc::new(Store::in_memory()));
    empty_ok(post(&router, ALERTS, &json!([{"labels": {"cluster": "a"}}])).await).await;
    let id = set(&router, &input(END)).await;

    let alerts = get(&router, ALERTS, StatusCode::OK).await;
    assert_eq!(alerts.as_array().unwrap().len(), 1);
    assert_eq!(
        alerts[0]["status"],
        json!({"state": "suppressed", "silencedBy": [id], "inhibitedBy": [], "mutedBy": []})
    );
    empty_ok(delete(&router, &format!("{SILENCE}/{id}")).await).await;
    let alerts = get(&router, ALERTS, StatusCode::OK).await;
    assert_eq!(alerts.as_array().unwrap().len(), 1);
    assert_eq!(
        alerts[0]["status"],
        json!({"state": "active", "silencedBy": [], "inhibitedBy": [], "mutedBy": []})
    );
}

#[tokio::test(start_paused = true)]
async fn rejects_invalid_silence_requests_with_specific_messages() {
    let router = setup(Arc::new(Store::in_memory()));
    let invalid = [
        (
            json!({"team": "data", "endsAt": END, "comment": "test"}),
            "selector",
        ),
        (
            json!({"selector": SELECTOR, "status": {"state": "active"}}),
            "status",
        ),
        (json!({"selector": SELECTOR, "updatedAt": NOW}), "updatedAt"),
        (
            json!({"selector": SELECTOR, "annotation": "typo"}),
            "annotation",
        ),
        (json!({"selector": SELECTOR}), "team"),
        (json!({"team": "data","selector": SELECTOR}), "endsAt"),
        (json!({"startsAt": "yesterday"}), "startsAt"),
    ];
    for (body, field) in invalid {
        let result = decode(
            post(&router, SILENCES, &body).await,
            StatusCode::BAD_REQUEST,
        )
        .await;
        let message = result.as_str().unwrap();
        assert!(message.contains(field), "{message}");
    }

    for (field, value, reason) in [
        ("team", "unknown", "team: unknown team"),
        ("id", "invalid", "id: expected a UUID"),
        ("selector", "labels.cluster ==", "selector: line "),
        (
            "selector",
            "true",
            "selector: at least one condition must require a label",
        ),
        (
            "endsAt",
            NOW,
            "ends_at must be after starts_at and in the future",
        ),
        ("createdBy", " ", "created_by must not be empty"),
        ("comment", "", "comment must not be empty"),
    ] {
        let mut body = input(END);
        body[field] = json!(value);
        let result = decode(
            post(&router, SILENCES, &body).await,
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(result.as_str().unwrap().starts_with(reason), "{result}");
    }
    assert_eq!(get(&router, SILENCES, StatusCode::OK).await, json!([]));
}

#[tokio::test(start_paused = true)]
async fn rejects_invalid_paths_queries_and_missing_silences() {
    let router = setup(Arc::new(Store::in_memory()));
    for id in ["not-a-uuid", "%FF"] {
        let path = format!("{SILENCE}/{id}");
        let expected = json!("id: expected a UUID");
        assert_eq!(get(&router, &path, StatusCode::BAD_REQUEST).await, expected);
        assert_eq!(
            decode(delete(&router, &path).await, StatusCode::BAD_REQUEST).await,
            expected
        );
    }

    let id = Uuid::nil();
    let path = format!("{SILENCE}/{id}");
    let mut body = input(END);
    body["id"] = json!(id);
    let expected = json!("silence not found");
    assert_eq!(get(&router, &path, StatusCode::NOT_FOUND).await, expected);
    assert_eq!(
        decode(delete(&router, &path).await, StatusCode::NOT_FOUND).await,
        expected
    );
    assert_eq!(
        decode(post(&router, SILENCES, &body).await, StatusCode::NOT_FOUND).await,
        expected
    );

    for flag in ["active", "pending", "expired"] {
        assert_eq!(
            get(
                &router,
                &format!("{SILENCES}?{flag}=yes"),
                StatusCode::BAD_REQUEST
            )
            .await,
            json!(format!("{flag}: expected true or false"))
        );
    }
    for query in ["filter", "filter=labels.cluster%20%3D%3D%20%22a%22"] {
        let result = get(
            &router,
            &format!("{SILENCES}?{query}"),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(result, json!("filter: unsupported for silences"));
    }
}

#[tokio::test(start_paused = true)]
async fn rejects_malformed_json_wrong_media_types_and_oversized_bodies() {
    let router = setup(Arc::new(Store::in_memory()));
    let trailing = format!("{} {{}}", input(END));
    let array = json!([null, null, SELECTOR, null, END, "operator", "test"]).to_string();
    for (content_type, body, status) in [
        (Some("application/json"), "{", StatusCode::BAD_REQUEST),
        (
            Some("application/json"),
            array.as_str(),
            StatusCode::BAD_REQUEST,
        ),
        (
            Some("application/json"),
            trailing.as_str(),
            StatusCode::BAD_REQUEST,
        ),
        (None, "{}", StatusCode::UNSUPPORTED_MEDIA_TYPE),
        (
            Some("application/other+json"),
            "{}",
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
        ),
    ] {
        let response = request(
            &router,
            Method::POST,
            SILENCES,
            content_type,
            body.to_owned(),
        )
        .await;
        assert!(decode(response, status).await.is_string());
    }
    let response = request(
        &router,
        Method::POST,
        SILENCES,
        Some("application/json"),
        vec![b' '; 10 * 1024 * 1024 + 1],
    )
    .await;
    assert_eq!(
        decode(response, StatusCode::PAYLOAD_TOO_LARGE).await,
        json!("body exceeds 10 MiB")
    );
}

#[tokio::test(start_paused = true)]
async fn failed_silence_writes_return_generic_server_errors() {
    let store = Arc::new(FailingStore::default());
    let router = setup(store.clone());
    let body = input(END);
    let id = set(&router, &body).await;
    let path = format!("{SILENCE}/{id}");
    store.fail.store(true, Ordering::Relaxed);

    let expected = json!("internal server error");
    assert_eq!(
        decode(
            post(&router, SILENCES, &body).await,
            StatusCode::INTERNAL_SERVER_ERROR
        )
        .await,
        expected
    );
    assert_eq!(
        decode(
            delete(&router, &path).await,
            StatusCode::INTERNAL_SERVER_ERROR
        )
        .await,
        expected
    );
    assert_eq!(
        get(&router, SILENCES, StatusCode::OK).await,
        json!([returned(id, &body, NOW, NOW, "active")])
    );
}

#[derive(Default)]
struct FailingStore {
    inner: Store,
    fail: AtomicBool,
}

#[async_trait]
impl SilenceStore for FailingStore {
    async fn silence_for_update(&self, id: uuid::Uuid) -> Result<Option<Arc<Silence>>, StoreError> {
        self.inner.silence_for_update(id).await
    }
    fn silence(&self, id: Uuid) -> Option<Arc<Silence>> {
        self.inner.silence(id)
    }

    fn silences(&self) -> Vec<Arc<Silence>> {
        self.inner.silences()
    }

    fn silence_revision(&self) -> u64 {
        self.inner.silence_revision()
    }

    async fn expire_silence(
        &self,
        id: Uuid,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<bool, StoreError> {
        if self.fail.load(Ordering::Relaxed) {
            return Err(StoreError::Io("private store error details".into()));
        }
        self.inner.expire_silence(id, now, expires_at).await
    }

    async fn commit_silence(
        &self,
        previous: Option<Arc<Silence>>,
        new: Silence,
        now: DateTime<Utc>,
    ) -> Result<bool, StoreError> {
        if self.fail.load(Ordering::Relaxed) {
            return Err(StoreError::Io("private store error details".into()));
        }
        self.inner.commit_silence(previous, new, now).await
    }
}
#[async_trait]
impl NotificationLog for FailingStore {
    async fn settle_notifications(&self) -> Result<(), StoreError> {
        self.inner.settle_notifications().await
    }
    async fn commit_notification(
        &self,
        previous: Option<Arc<NotificationEntry>>,
        entry: NotificationEntry,
        event: Option<alertmanager::queue::Notification>,
    ) -> Result<(), StoreError> {
        self.inner.commit_notification(previous, entry, event).await
    }
    fn notification(&self, key: &str) -> Option<Arc<NotificationEntry>> {
        self.inner.notification(key)
    }
}
#[async_trait]
impl StateStore for FailingStore {
    fn outbox(&self) -> Arc<dyn alertmanager::store::Outbox> {
        self.inner.outbox()
    }
    async fn purge(&self, now: DateTime<Utc>) -> Result<usize, StoreError> {
        self.inner.purge(now).await
    }
}

#[tokio::test(start_paused = true)]
async fn conditional_edits_cannot_overwrite_updates_or_revive_ended_silences() {
    let router = setup(Arc::new(Store::in_memory()));
    let mut draft = input(END);
    let id = set(&router, &draft).await;
    draft["id"] = json!(id);
    draft["expectedUpdatedAt"] = json!(NOW);
    let (a, b) = tokio::join!(
        post(&router, SILENCES, &draft),
        post(&router, SILENCES, &draft)
    );
    let mut statuses = [a.status(), b.status()];
    statuses.sort();
    assert_eq!(statuses, [StatusCode::OK, StatusCode::CONFLICT]);
    let path = format!("{SILENCE}/{id}");
    draft["expectedUpdatedAt"] = get(&router, &path, StatusCode::OK).await["updatedAt"].clone();
    empty_ok(delete(&router, &path).await).await;
    assert_eq!(
        post(&router, SILENCES, &draft).await.status(),
        StatusCode::CONFLICT
    );
    let list = get(&router, SILENCES, StatusCode::OK).await;
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert_eq!(list[0]["status"]["state"], "expired");
}

#[tokio::test(start_paused = true)]
async fn duration_uses_one_server_clock_at_submission_and_only_for_new_silences() {
    let router = setup(Arc::new(Store::in_memory()));
    let mut body = input(END);
    body["durationMs"] = json!(600000);
    assert_eq!(
        post(&router, SILENCES, &body).await.status(),
        StatusCode::BAD_REQUEST
    );
    body.as_object_mut().unwrap().remove("endsAt");
    tokio::time::advance(Duration::from_secs(480)).await;
    let id = set(&router, &body).await;
    let saved = get(&router, &format!("{SILENCE}/{id}"), StatusCode::OK).await;
    assert_eq!(saved["startsAt"], "2026-01-01T10:08:00.000Z");
    assert_eq!(saved["endsAt"], "2026-01-01T10:18:00.000Z");
    for extra in [
        json!({"id":id}),
        json!({"startsAt":END}),
        json!({"durationMs":0}),
        json!({"durationMs":u64::MAX}),
    ] {
        let mut invalid = body.clone();
        invalid
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        assert_eq!(
            post(&router, SILENCES, &invalid).await.status(),
            StatusCode::BAD_REQUEST
        );
    }
}
