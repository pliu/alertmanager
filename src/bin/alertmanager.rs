use alertmanager::queue;
use std::future::IntoFuture;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use alertmanager::config::{self, ConfigError};
use alertmanager::pipeline::{self, App, SHUTDOWN_GRACE};
use alertmanager::server;
use alertmanager::store::{Store, StoreError};
use alertmanager::time::{SystemClock, parse_duration};
use clap::{Parser, ValueEnum};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::oneshot;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::prelude::*;
use url::{Host, Url};

const VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    " (revision ",
    env!("ALERTMANAGER_REVISION"),
    ")"
);

#[derive(Parser)]
#[command(version = VERSION)]
struct Flags {
    #[arg(long, default_value = "alertmanager.yml")]
    config_file: PathBuf,
    #[arg(long, default_value = "data")]
    data_dir: PathBuf,
    #[arg(long, default_value = "120h", value_parser = retention)]
    retention: Duration,
    #[arg(long, default_value = "0.0.0.0:9093")]
    listen_address: SocketAddr,
    #[arg(long, value_parser = external_url)]
    external_url: Option<Url>,
    /// Trust OAuth2 Proxy headers on a loopback listener and serve at the external URL path.
    #[arg(long)]
    auth_proxy: bool,
    #[arg(long, value_enum, default_value = "info")]
    log_level: LogLevel,
    #[arg(long, value_enum, default_value = "text")]
    log_format: LogFormat,
    /// Maximum queued snapshots waiting for the development JSON lines stream on stdout.
    #[arg(long, default_value = "1024", value_parser = queue_capacity)]
    notification_queue_capacity: NonZeroUsize,
    /// Send notifications to these comma-separated Kafka brokers instead of stdout.
    #[arg(long, value_parser = non_blank, conflicts_with = "notification_queue_capacity")]
    kafka_brokers: Option<String>,
    /// Existing topic for group-keyed notification snapshots.
    #[arg(long, requires = "kafka_brokers", value_parser = non_blank)]
    kafka_topic: Option<String>,
}

#[derive(Clone, Copy, ValueEnum)]
enum LogLevel {
    Debug,
    Info,
    Warn,
    Error,
}

#[derive(Clone, Copy, ValueEnum)]
enum LogFormat {
    Text,
    Json,
}

fn non_blank(value: &str) -> Result<String, String> {
    if value.trim().is_empty() {
        return Err("expected a non-empty value".into());
    }
    Ok(value.trim().to_owned())
}

fn queue_capacity(value: &str) -> Result<NonZeroUsize, String> {
    let max = tokio::sync::Semaphore::MAX_PERMITS;
    value
        .parse::<NonZeroUsize>()
        .ok()
        .filter(|n| n.get() <= max)
        .ok_or_else(|| format!("expected a queue capacity between 1 and {max}"))
}

fn retention(value: &str) -> Result<Duration, String> {
    let duration = parse_duration(value).map_err(|error| error.to_string())?;
    if duration.is_zero() {
        return Err("retention must be positive".into());
    }
    Ok(duration)
}

fn external_url(value: &str) -> Result<Url, String> {
    alertmanager::parse_http_url(value)
        .ok_or_else(|| "expected an HTTP or HTTPS URL with a host".into())
}

fn default_external_url(port: u16) -> Url {
    let host = hostname::get()
        .ok()
        .and_then(|name| Host::parse(name.to_str()?).ok())
        .filter(|host| !matches!(host, Host::Domain(domain) if domain.is_empty()))
        .unwrap_or_else(|| Host::Domain("localhost".into()));
    Url::parse(&format!("http://{host}:{port}")).expect("valid host and port")
}

fn init_logs(flags: &Flags, writer: impl for<'a> MakeWriter<'a> + Send + Sync + 'static) {
    let level = match flags.log_level {
        LogLevel::Debug => tracing::Level::DEBUG,
        LogLevel::Info => tracing::Level::INFO,
        LogLevel::Warn => tracing::Level::WARN,
        LogLevel::Error => tracing::Level::ERROR,
    };
    let targets = Targets::new()
        .with_default(level.min(tracing::Level::WARN))
        .with_target(env!("CARGO_CRATE_NAME"), level);
    let logs = tracing_subscriber::fmt::layer()
        .with_writer(writer)
        .with_ansi(false);
    let subscriber = tracing_subscriber::registry().with(targets);
    match flags.log_format {
        LogFormat::Text => subscriber.with(logs).init(),
        LogFormat::Json => subscriber.with(logs.json()).init(),
    }
}

#[derive(Debug, thiserror::Error)]
enum ServerError {
    #[error("--auth-proxy requires a loopback --listen-address")]
    ProxyListener,
    #[error("cannot configure process signals: {0}")]
    Signals(io::Error),
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error("cannot open state store: {0}")]
    Store(#[from] StoreError),
    #[error("cannot listen on {address}: {source}")]
    Listen {
        address: SocketAddr,
        source: io::Error,
    },
    #[error("HTTP server failed: {0}")]
    Http(io::Error),
    #[error("cannot close Kafka producer: {0}")]
    Kafka(#[from] confluent_kafka::common::Error),
    #[error("notification output failed: {0}")]
    Output(io::Error),
}

#[tokio::main]
async fn main() -> ExitCode {
    let flags = Flags::parse();
    init_logs(&flags, io::stderr);
    match run(flags).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(ServerError::Config(error)) => {
            pipeline::log_config_error("configuration startup failed", &error);
            ExitCode::FAILURE
        }
        Err(error) => {
            tracing::error!("{error}");
            ExitCode::FAILURE
        }
    }
}

async fn stream_notifications(
    mut events: tokio::sync::mpsc::Receiver<Arc<alertmanager::queue::Notification>>,
) -> io::Result<()> {
    let (done, drained) = oneshot::channel();
    // A slow pipe must never block a Tokio worker or hold up shutdown indefinitely.
    std::thread::Builder::new()
        .name("notification-output".into())
        .spawn(move || {
            let mut write_events = || -> io::Result<()> {
                let mut out = io::stdout().lock();
                while let Some(event) = events.blocking_recv() {
                    serde_json::to_writer(&mut out, &event)?;
                    writeln!(out)?;
                    out.flush()?;
                }
                Ok(())
            };
            let _ = done.send(write_events());
        })?;
    drained
        .await
        .map_err(|_| io::Error::other("notification output thread stopped"))?
}

async fn run(flags: Flags) -> Result<(), ServerError> {
    let kafka = flags.kafka_brokers.map(|brokers| {
        let topic = flags
            .kafka_topic
            .unwrap_or_else(|| "alertmanager.notifications".into());
        tracing::info!(%topic, "Kafka notification queue enabled");
        Arc::new(queue::KafkaQueue::new(brokers, topic))
    });
    let (queue, events): (Arc<dyn queue::NotificationQueue>, _) = if let Some(queue) = &kafka {
        (queue.clone(), None)
    } else {
        let (queue, events) = queue::in_memory(flags.notification_queue_capacity);
        tracing::info!("development queue enabled. Notification snapshots are written to stdout");
        (queue, Some(events))
    };
    let mut output_done = events.is_none();
    let output = async move {
        if let Some(events) = events {
            stream_notifications(events).await?;
        }
        Ok::<_, io::Error>(())
    };
    tokio::pin!(output);
    let mut signals = signals::Signals::new().map_err(ServerError::Signals)?;
    if flags.auth_proxy && !flags.listen_address.ip().is_loopback() {
        return Err(ServerError::ProxyListener);
    }
    let config = config::load(&flags.config_file)?;
    pipeline::log_config_warnings(&config);
    let store = Arc::new(Store::open(&flags.data_dir)?);
    let listen_error = |source| ServerError::Listen {
        address: flags.listen_address,
        source,
    };
    let socket = match flags.listen_address {
        SocketAddr::V4(_) => TcpSocket::new_v4(),
        SocketAddr::V6(_) => TcpSocket::new_v6(),
    }
    .map_err(listen_error)?;
    #[cfg(not(windows))]
    socket.set_reuseaddr(true).map_err(listen_error)?;
    socket.bind(flags.listen_address).map_err(listen_error)?;
    let address = socket.local_addr().map_err(listen_error)?;
    let external_url = flags
        .external_url
        .unwrap_or_else(|| default_external_url(address.port()));
    let prefix = external_url.path().to_owned();
    let app = Arc::new(App::new(
        flags.config_file,
        config,
        store,
        Arc::new(SystemClock),
        external_url,
        flags.retention,
        queue,
    ));
    let listener = socket.listen(1024).map_err(listen_error)?;
    tracing::info!(%address, "HTTP server listening");

    let (listening, stopped_accepting) = oneshot::channel();
    let listener = HttpListener {
        socket: listener,
        _listening: listening,
    };
    let shutdown_app = app.clone();
    let routes = if flags.auth_proxy {
        server::proxy_routes(app.clone(), &prefix)
    } else {
        server::routes(app.clone())
    };
    let mut http = Box::pin(
        axum::serve(listener, routes)
            .with_graceful_shutdown(async move { shutdown_app.wait_for_shutdown().await })
            .into_future(),
    );
    // The output stream normally ends when shutdown drops the publisher.
    // Its completion must never cancel a graceful HTTP drain.
    let mut http_done = false;
    let result = tokio::select! {
        biased;
        result = signals.wait(&app) => result.map_err(ServerError::Signals),
        result = &mut http => {
            http_done = true;
            result.map_err(ServerError::Http)
        }
        result = &mut output, if !output_done => {
            output_done = true;
            Err(ServerError::Output(result.err().unwrap_or_else(|| io::Error::other("publisher stopped unexpectedly"))))
        }
    };
    app.begin_shutdown();
    tracing::info!("shutting down");
    if http_done {
        app.shutdown().await;
    } else {
        let (http_result, ()) = tokio::join!(tokio::time::timeout(SHUTDOWN_GRACE, http), async {
            let _ = stopped_accepting.await;
            app.shutdown().await;
        });
        if let Ok(result) = http_result {
            result.map_err(ServerError::Http)?;
        }
    }
    if let Some(kafka) = kafka {
        kafka.close().await?;
    }
    if !output_done {
        tokio::time::timeout(SHUTDOWN_GRACE, output)
            .await
            .map_err(|_| ServerError::Output(io::ErrorKind::TimedOut.into()))?
            .map_err(ServerError::Output)?;
    }
    result
}

struct HttpListener {
    socket: TcpListener,
    // Axum drops the listener before waiting for open connections to drain.
    _listening: oneshot::Sender<()>,
}

impl axum::serve::Listener for HttpListener {
    type Io = TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        axum::serve::Listener::accept(&mut self.socket).await
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.socket.local_addr()
    }
}

#[cfg(unix)]
mod signals {
    use std::sync::atomic::AtomicBool;

    use signal_hook::{consts::signal, flag};
    use tokio::signal::unix::{Signal, SignalKind, signal};

    use super::*;

    pub struct Signals {
        terminate: Signal,
        interrupt: Signal,
        hangup: Signal,
    }

    impl Signals {
        pub fn new() -> io::Result<Self> {
            // These handlers also cover the time Tokio spends joining store writes.
            let stopping = Arc::new(AtomicBool::new(false));
            for signo in [signal::SIGTERM, signal::SIGINT] {
                flag::register_conditional_shutdown(signo, 1, stopping.clone())?;
                flag::register(signo, stopping.clone())?;
            }
            Ok(Self {
                terminate: signal(SignalKind::terminate())?,
                interrupt: signal(SignalKind::interrupt())?,
                hangup: signal(SignalKind::hangup())?,
            })
        }

        pub async fn wait(&mut self, app: &Arc<App>) -> io::Result<()> {
            loop {
                tokio::select! {
                    biased;
                    _ = self.terminate.recv() => return Ok(()),
                    _ = self.interrupt.recv() => return Ok(()),
                    _ = self.hangup.recv() => {
                        let app = app.clone();
                        tokio::spawn(async move { let _ = app.reload().await; });
                    }
                }
            }
        }
    }
}

#[cfg(not(unix))]
mod signals {
    use super::*;

    pub struct Signals;

    impl Signals {
        pub fn new() -> io::Result<Self> {
            Ok(Self)
        }

        pub async fn wait(&mut self, _: &Arc<App>) -> io::Result<()> {
            tokio::signal::ctrl_c().await
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use axum::http::StatusCode;
    use axum::routing::post;

    use super::*;

    #[test]
    fn kafka_flags_select_one_backend() {
        let parse = |args: &[&str]| {
            Flags::try_parse_from(std::iter::once("alertmanager").chain(args.iter().copied()))
        };
        assert!(parse(&["--kafka-brokers", "broker:9092"]).is_ok());
        assert!(parse(&["--kafka-topic", "alerts"]).is_err());
        assert!(parse(&["--kafka-brokers", " "]).is_err());
        assert!(
            parse(&[
                "--kafka-brokers",
                "broker:9092",
                "--notification-queue-capacity",
                "20"
            ])
            .is_err()
        );
    }

    #[test]
    fn queue_capacity_is_positive_and_bounded() {
        assert_eq!(queue_capacity("1").unwrap().get(), 1);
        assert!(queue_capacity("0").is_err());
        assert!(queue_capacity(&usize::MAX.to_string()).is_err());
    }

    #[tokio::test]
    async fn debug_logging_omits_http_destination() {
        let log = tempfile::NamedTempFile::new().unwrap();
        init_logs(
            &Flags::parse_from(["alertmanager", "--log-level", "debug"]),
            log.reopen().unwrap(),
        );
        tracing::debug!("project debug message");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let http = tokio::spawn(async move {
            let router = axum::Router::new().route("/", post(|| async { StatusCode::NO_CONTENT }));
            axum::serve(listener, router).await.unwrap();
        });

        let response = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap()
            .post(format!("http://{address}/"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        http.abort();

        let captured = fs::read_to_string(log.path()).unwrap();
        assert!(captured.contains("DEBUG") && captured.contains("project debug message"));
        assert!(!captured.contains(&address.to_string()), "{captured}");
    }
}
