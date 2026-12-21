use super::*;
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
    routing::get,
};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use tower::ServiceExt;

fn post(body: Value) -> Request<Body> {
    Request::post("/mcp")
        .header("host", "localhost")
        .header("accept", "application/json, text/event-stream")
        .header("content-type", "application/json")
        .header("mcp-protocol-version", "2025-11-25")
        .body(Body::from(body.to_string()))
        .unwrap()
}

async fn rpc(app: &Router, method: &str, params: Value) -> Value {
    let response = app
        .clone()
        .oneshot(post(
            json!({"jsonrpc":"2.0","id":42,"method":method,"params":params}),
        ))
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), crate::MAX_RESPONSE)
        .await
        .unwrap();
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&bytes));
    let result: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(result["id"], 42, "{result}");
    result
}

async fn call(app: &Router, name: &str, args: Value) -> Value {
    rpc(app, "tools/call", json!({"name":name,"arguments":args})).await
}

fn snapshot(data: Value) -> Snapshot {
    Snapshot {
        data: Arc::new(data),
        captured: Utc::now(),
        started: Instant::now(),
        stale: false,
    }
}

#[tokio::test]
async fn discovery_is_read_only_and_describes_filters() {
    let app = crate::router(Cache::default(), false, vec![]);
    let init=rpc(&app,"initialize",json!({"protocolVersion":"2025-11-25","clientInfo":{"name":"test","version":"1"},"capabilities":{}})).await;
    assert!(
        init["result"]["capabilities"]["tools"].is_object(),
        "{init}"
    );
    assert_eq!(init["result"]["serverInfo"]["name"], "alertmanager-mcp");
    let list = rpc(&app, "tools/list", json!({})).await;
    let tools = list["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 7);
    assert!(
        tools
            .iter()
            .all(|t| t["annotations"]["readOnlyHint"] == true
                && t["description"].as_str().unwrap().contains("/api/v2/"))
    );
    let groups = tools
        .iter()
        .find(|t| t["name"] == "list_alert_groups")
        .unwrap();
    for param in [
        "team",
        "labels",
        "limit",
        "node",
        "include_synthetic",
        "state",
    ] {
        assert!(
            groups["inputSchema"]["properties"][param].is_object(),
            "{groups}"
        );
    }
    for name in ["get_canary", "post_alerts", "set_silence", "refresh"] {
        let r = call(&app, name, json!({})).await;
        assert!(
            r["error"].is_object() || r["result"]["isError"] == true,
            "{r}"
        );
    }
}

#[tokio::test]
async fn exact_filters_exclude_synthetic_and_paginate_matches() {
    let cache = Cache::default();
    let alert = |id: &str| {
        json!({"labels":{"service":"checkout","synthetic":if id=="test" {"true"}else{"false"}},
        "status":{"state":"active"},"fingerprint":id,"receivers":[{"name":"slack"}]})
    };
    let alerts = json!([alert("test"), alert("a"), alert("b")]);
    cache.publish(Source::Alerts, Some(snapshot(alerts.clone())));
    cache.publish(Source::Groups,Some(snapshot(json!([{"team":"payments","node":"checkout","receivers":{"slack":"#oncall"},"alerts":alerts}]))));
    let app = crate::router(cache, false, vec![]);
    let first = call(
        &app,
        "list_alerts",
        json!({"limit":1,"labels":{"service":"checkout"},"state":"active","receiver":"slack"}),
    )
    .await;
    let data = &first["result"]["structuredContent"]["data"];
    assert_eq!(data["items"][0]["fingerprint"], "a", "{first}");
    assert_eq!(data["nextOffset"], 1);
    let next = call(&app, "list_alerts", json!({"offset":1})).await;
    assert_eq!(
        next["result"]["structuredContent"]["data"]["items"],
        json!([alert("b")])
    );
    let groups=call(&app,"list_alert_groups",json!({"team":"payments","node":"checkout","include_synthetic":true,"fingerprint":"test","limit":1})).await;
    assert_eq!(
        groups["result"]["structuredContent"]["data"]["items"][0]["alerts"],
        json!([alert("test")]),
        "{groups}"
    );
    for args in [
        json!({"limit":201}),
        json!({"filter":"true"}),
        json!({"url":"http://localhost/other"}),
    ] {
        let bad = call(&app, "list_alerts", args).await;
        assert!(
            bad["result"]["isError"] == true || bad["error"].is_object(),
            "{bad}"
        );
    }
}

#[tokio::test]
async fn requests_cannot_fetch_on_miss_hit_or_failure() {
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = hits.clone();
    let upstream = Router::new().route(
        "/prefix/api/v2/alerts",
        get(move || {
            let n = counter.fetch_add(1, Ordering::Relaxed);
            async move {
                if n == 0 {
                    (StatusCode::OK, "[]")
                } else {
                    (StatusCode::SERVICE_UNAVAILABLE, "offline")
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/prefix/", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    let cache = Cache::default();
    let mut poller = Poller::new(cache.clone(), base, None).unwrap();
    poller.jobs.retain(|j| j.source == Source::Alerts);
    let app = crate::router(cache.clone(), false, vec![]);
    let query = || call(&app, "list_alerts", json!({}));
    assert_eq!(query().await["result"]["isError"], true);
    assert_eq!(hits.load(Ordering::Relaxed), 0);
    poller.tick().await;
    for _ in 0..3 {
        let results = futures_util::future::join_all((0..4).map(|_| query())).await;
        for r in results {
            assert_eq!(r["result"]["structuredContent"]["stale"], false, "{r}");
        }
    }
    assert_eq!(hits.load(Ordering::Relaxed), 1);
    poller.jobs[0].next = Instant::now();
    poller.tick().await;
    assert_eq!(poller.jobs[0].delay, Duration::from_secs(10));
    assert_eq!(query().await["result"]["structuredContent"]["stale"], true);
    cache
        .0
        .write()
        .unwrap()
        .get_mut(&Source::Alerts)
        .unwrap()
        .started -= MAX_AGE;
    assert_eq!(query().await["result"]["isError"], true);
    assert_eq!(hits.load(Ordering::Relaxed), 2);
    server.abort();
}

#[tokio::test(start_paused = true)]
async fn per_process_rate_and_concurrency_limits_reject_without_waiting() {
    use crate::Limits;
    use axum::middleware;
    let limits = Arc::new(Limits::default());
    let app = Router::new()
        .route("/mcp", axum::routing::post(|| async { "ok" }))
        .route_layer(middleware::from_fn_with_state(limits.clone(), crate::limit));
    let request = || app.clone().oneshot(post(json!({})));
    let busy = limits
        .active
        .acquire_many(crate::MAX_CONCURRENT as u32)
        .await
        .unwrap();
    assert_eq!(request().await.unwrap().status(), 429);
    drop(busy);
    for _ in 0..20 {
        assert_eq!(request().await.unwrap().status(), 200);
    }
    let rejected = request().await.unwrap();
    assert_eq!(rejected.status(), 429);
    assert_eq!(rejected.headers()["retry-after"], "1");
    tokio::time::advance(Duration::from_millis(50)).await;
    assert_eq!(request().await.unwrap().status(), 200);
    assert_eq!(request().await.unwrap().status(), 429);
}

#[tokio::test]
async fn checks_request_size_and_origin() {
    let app = crate::router(Cache::default(), false, vec![]);
    let mut req = post(json!({}));
    req.headers_mut()
        .insert("origin", "https://untrusted.invalid".parse().unwrap());
    assert_eq!(app.clone().oneshot(req).await.unwrap().status(), 403);
    let req = post(
        json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"padding":"a".repeat(17000)}}),
    );
    assert_eq!(app.oneshot(req).await.unwrap().status(), 413);
}

#[tokio::test]
async fn response_budget_shortens_pages_and_refuses_oversize_items() {
    let cache = Cache::default();
    let app = crate::router(cache.clone(), false, vec![]);
    cache.publish(
        Source::Teams,
        Some(snapshot(json!(["a".repeat(50000), "x".repeat(50000)]))),
    );
    let result = call(&app, "list_teams", json!({})).await;
    assert_eq!(
        result["result"]["structuredContent"]["data"]["nextOffset"],
        1
    );
    cache.publish(Source::Teams, Some(snapshot(json!(["a".repeat(80000)]))));
    assert_eq!(
        call(&app, "list_teams", json!({})).await["result"]["isError"],
        true
    );
}

#[tokio::test]
async fn status_silence_and_canary_detail_are_opt_in() {
    let cache = Cache::default();
    let app = crate::router(cache.clone(), true, vec![]);
    cache.publish(
        Source::Status,
        Some(snapshot(
            json!({"config":{"original":"team config","teams":{}}}),
        )),
    );
    let status = call(&app, "get_status", json!({})).await;
    assert_eq!(
        status["result"]["structuredContent"]["data"]["config"],
        json!({"teams":{}})
    );
    cache.publish(
        Source::Silences,
        Some(snapshot(json!([
        {"id":"a","team":"ops","status":{"state":"pending"}},
        {"id":"b","team":"ops","status":{"state":"active"}}]))),
    );
    let silences = call(
        &app,
        "list_silences",
        json!({"team":"ops","state":"active"}),
    )
    .await;
    assert_eq!(
        silences["result"]["structuredContent"]["data"]["items"][0]["id"],
        "b"
    );
    cache.publish(
        Source::Canary,
        Some(snapshot(json!({"health":"healthy","scenarios":[
        {"name":"grouping","cycles":[1,2]}, {"name":"heartbeat","cycles":[3,4]}]}))),
    );
    let canary = call(&app, "get_canary", json!({"scenario":"grouping"})).await;
    assert_eq!(
        canary["result"]["structuredContent"]["data"]["scenarios"],
        json!([{"name":"grouping","cycles":[1]}])
    );
}
