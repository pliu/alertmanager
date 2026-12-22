//! Stateless, read-only MCP over Streamable HTTP. Runs separately from Alertmanager.
mod cache;
#[path = "../support/shutdown.rs"]
mod shutdown;
mod tools;

use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use cache::{Cache, Poller};
use clap::Parser;
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::Semaphore,
    time::{Instant, timeout},
};
use url::Url;

#[derive(Parser)]
#[command(about = "Serve read-only Alertmanager snapshots over MCP at /mcp")]
struct Args {
    #[arg(long, default_value = "127.0.0.1:9096")]
    listen_address: SocketAddr,
    /// Base URL including any path prefix, without /api/v2.
    #[arg(long, default_value="http://127.0.0.1:9093", value_parser=base_url)]
    alertmanager_url: Url,
    /// Maximum encoded alert data retained per snapshot, in MiB.
    #[arg(long, default_value_t = 128, value_parser = clap::value_parser!(u32).range(1..=1024))]
    alerts_cache_mib: u32,
    /// Maximum encoded group data retained per snapshot, in MiB.
    #[arg(long, default_value_t = 32, value_parser = clap::value_parser!(u32).range(1..=1024))]
    groups_cache_mib: u32,
    /// Optional verifier base URL, including its /alertmanager prefix.
    #[arg(long, value_parser=base_url)]
    canary_url: Option<Url>,
    /// Additional trusted HTTP Host (repeatable). Loopback hosts are always allowed.
    #[arg(long)]
    allowed_host: Vec<String>,
}

fn base_url(input: &str) -> Result<Url, &'static str> {
    alertmanager::parse_http_url(input)
        .filter(|url| {
            url.query().is_none()
                && url.fragment().is_none()
                && url.username().is_empty()
                && url.password().is_none()
        })
        .ok_or("expected an HTTP(S) base URL without credentials, query or fragment")
}

const MAX_CONCURRENT: usize = 4;
const REQUESTS_PER_SECOND: f64 = 20.0;
const MAX_RESPONSE: usize = 256 * 1024;

struct Limits {
    active: Semaphore,
    bucket: Mutex<(Instant, f64)>,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            active: Semaphore::new(MAX_CONCURRENT),
            bucket: Mutex::new((Instant::now(), REQUESTS_PER_SECOND)),
        }
    }
}

impl Limits {
    fn admit(&self) -> bool {
        let mut bucket = self.bucket.lock().unwrap();
        let (then, tokens) = *bucket;
        let now = Instant::now();
        let available =
            (tokens + (now - then).as_secs_f64() * REQUESTS_PER_SECOND).min(REQUESTS_PER_SECOND);
        if available < 1.0 {
            return false;
        }
        *bucket = (now, available - 1.0);
        true
    }
}

async fn limit(State(limits): State<Arc<Limits>>, req: Request, next: Next) -> Response {
    let busy = || {
        (
            StatusCode::TOO_MANY_REQUESTS,
            [("retry-after", "1")],
            "MCP busy",
        )
            .into_response()
    };
    let Ok(_permit) = limits.active.try_acquire() else {
        return busy();
    };
    if !limits.admit() {
        return busy();
    }
    // Include reading the request and draining the SDK response in the limit.
    let handle = async {
        let (parts, body) = next.run(req).await.into_parts();
        match to_bytes(body, MAX_RESPONSE).await {
            Ok(bytes) => Response::from_parts(parts, Body::from(bytes)),
            Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, "MCP response too large").into_response(),
        }
    };
    timeout(Duration::from_secs(5), handle)
        .await
        .unwrap_or_else(|_| StatusCode::REQUEST_TIMEOUT.into_response())
}

fn router(cache: Cache, canary: bool, hosts: Vec<String>) -> Router {
    let server = tools::Queries::new(cache, canary);
    let mut config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_max_request_body_bytes(16 * 1024)
        .enforce_origin_validation();
    config.allowed_hosts.extend(hosts);
    let service = StreamableHttpService::new(
        move || Ok(server.clone()),
        Arc::new(LocalSessionManager::default()),
        config,
    );
    Router::new()
        .route_service("/mcp", service)
        .route_layer(middleware::from_fn_with_state(
            Arc::new(Limits::default()),
            limit,
        ))
        .route("/-/ready", get(|| async { StatusCode::OK }))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let shutdown = shutdown::listen();
    let cache = Cache::default();
    let app = router(cache.clone(), args.canary_url.is_some(), args.allowed_host);
    let poller = Poller::new(
        cache,
        args.alertmanager_url,
        args.canary_url,
        args.alerts_cache_mib,
        args.groups_cache_mib,
    )?;
    let listener = tokio::net::TcpListener::bind(args.listen_address).await?;
    tokio::select! {
        result = axum::serve(listener,app).with_graceful_shutdown(shutdown) => result?,
        result = tokio::spawn(poller.run()) => result?,
    }
    Ok(())
}
