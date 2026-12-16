use std::{fs, io, net::SocketAddr, path::Path, sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    task::JoinHandle,
    time::{sleep, timeout},
};
use url::Url;

use super::{URL, alert, at, fingerprints};
use crate::{
    alerts::Alert,
    config::{self, Config},
    diagnostics::test_support::capture_logs,
    dispatch::{Flush, Flusher, Router},
    inhibition::Inhibitor,
    notify::Notifier,
    silences::{SilenceInput, Silences},
    store::{NotificationKey, StateStore, Store},
    time::Clock,
};

const DEADLINE: Duration = Duration::from_secs(5);
const RETENTION: Duration = Duration::from_secs(30);

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

struct Fixture {
    config: Arc<Config>,
    silences: Arc<Silences>,
    inhibitor: Arc<Inhibitor>,
    store: Arc<dyn StateStore>,
    clock: Arc<dyn Clock>,
}

impl Fixture {
    fn new(webhooks: &str, extra: &str, base: &Path, store: Arc<dyn StateStore>) -> Self {
        Self::with_repeat_interval(webhooks, extra, base, store, "25s")
    }

    fn with_repeat_interval(
        webhooks: &str,
        extra: &str,
        base: &Path,
        store: Arc<dyn StateStore>,
        repeat_interval: &str,
    ) -> Self {
        let mut config = config::general_fixture(
            &format!(
                "route:\n  name: fallback\n  receiver: db\n  group_by: [alertname]\n  repeat_interval: {repeat_interval}\n{extra}\nreceivers:\n- name: db\n  webhook_configs:\n{webhooks}"
            ),
            base,
        )
        .unwrap();
        let clock: Arc<dyn Clock> = Arc::new(FixedClock(at(0)));
        let silences = Arc::new(Silences::new(store.clone(), clock.clone(), RETENTION));
        let inhibitor = Arc::new(Inhibitor::new(std::mem::take(&mut config.inhibit_rules)));
        Self {
            config: Arc::new(config),
            silences,
            inhibitor,
            store,
            clock,
        }
    }

    fn memory(webhooks: &str) -> Self {
        Self::new(webhooks, "", Path::new(""), Arc::new(Store::in_memory()))
    }

    fn notifier(&self) -> Notifier {
        Notifier::new(
            self.config.clone(),
            self.silences.clone(),
            self.inhibitor.clone(),
            self.store.clone(),
            self.clock.clone(),
            Url::parse(URL).unwrap(),
            RETENTION,
        )
    }

    fn flush(&self, alerts: Vec<Arc<Alert>>, now: DateTime<Utc>) -> Flush {
        let route = Router::from_config(&self.config)
            .find(&alerts[0].labels)
            .remove(0);
        let group_labels = route.group_labels(&alerts[0].labels);
        Flush {
            group_key: route.group_key(&group_labels),
            group_labels,
            route,
            alerts,
            now,
        }
    }
}

fn key(notifier: &Notifier, flush: &Flush, index: usize) -> NotificationKey {
    NotificationKey {
        group_key: flush.group_key.clone(),
        receiver: flush.route.receiver.clone(),
        integration: notifier.webhooks(&flush.route.receiver)[index]
            .integration
            .clone(),
    }
}

#[derive(Debug)]
struct Request {
    head: String,
    body: Value,
}

impl Request {
    fn header(&self, wanted: &str) -> Option<&str> {
        self.headers(wanted).next()
    }

    fn headers(&self, wanted: &str) -> impl Iterator<Item = &str> {
        self.head.lines().filter_map(move |line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case(wanted).then(|| value.trim())
        })
    }
}

struct Reply {
    status: u16,
    headers: String,
    body: String,
    delay: Duration,
}

impl From<u16> for Reply {
    fn from(status: u16) -> Self {
        Self {
            status,
            headers: String::new(),
            body: String::new(),
            delay: Duration::ZERO,
        }
    }
}

struct Server {
    address: SocketAddr,
    requests: mpsc::UnboundedReceiver<Request>,
    task: JoinHandle<()>,
}

impl Server {
    async fn start(reply: impl FnMut(usize) -> Reply + Send + 'static) -> Self {
        Self::listen(TcpListener::bind("127.0.0.1:0").await.unwrap(), reply)
    }

    fn listen(
        listener: TcpListener,
        mut reply: impl FnMut(usize) -> Reply + Send + 'static,
    ) -> Self {
        let address = listener.local_addr().unwrap();
        let (send, requests) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            let mut attempt = 0_usize;
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request = read_request(&mut stream).await.unwrap();
                send.send(request).unwrap();
                let reply = reply(attempt);
                attempt = attempt.saturating_add(1);
                if !reply.delay.is_zero() {
                    sleep(reply.delay).await;
                }
                let response = format!(
                    "HTTP/1.1 {} Test\r\nContent-Length: {}\r\nConnection: close\r\n{}\r\n{}",
                    reply.status,
                    reply.body.len(),
                    reply.headers,
                    reply.body,
                );
                // A test can deliberately let the client time out before writing.
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        Self {
            address,
            requests,
            task,
        }
    }

    fn url(&self) -> String {
        format!("http://{}/private-hook?key=secret-path", self.address)
    }

    async fn received(&mut self) -> Request {
        timeout(DEADLINE, self.requests.recv())
            .await
            .unwrap()
            .unwrap()
    }

    fn assert_idle(&mut self) {
        assert!(matches!(
            self.requests.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn read_request(stream: &mut TcpStream) -> io::Result<Request> {
    let mut buffer = BufReader::new(stream);
    let mut head = String::new();
    loop {
        let mut line = String::new();
        if buffer.read_line(&mut line).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        if line == "\r\n" {
            break;
        }
        head.push_str(&line);
    }
    let mut request = Request {
        head,
        body: Value::Null,
    };
    let length = request.header("content-length").unwrap().parse().unwrap();
    let mut body = vec![0; length];
    buffer.read_exact(&mut body).await?;
    request.body = serde_json::from_slice(&body)?;
    Ok(request)
}

async fn run(notifier: &Notifier, flush: Flush) -> Result<(), crate::notify::FlushError> {
    timeout(DEADLINE, notifier.flush(flush)).await.unwrap()
}

#[tokio::test]
async fn sends_and_deduplicates_across_notifiers_and_store_reopen() {
    let mut server = Server::start(|_| 204.into()).await;
    let config = format!("  - url: {}", server.url());
    let dir = tempfile::tempdir().unwrap();
    let open = || Arc::new(Store::open(dir.path()).unwrap());
    let fixture = Fixture::new(&config, "", dir.path(), open());
    let alerts = vec![alert("n1", -1, 30)];
    let flush = fixture.flush(alerts.clone(), at(0));
    let notifier = fixture.notifier();
    let key = key(&notifier, &flush, 0);
    run(&notifier, flush).await.unwrap();
    let request = server.received().await;
    assert!(
        request
            .head
            .starts_with("POST /private-hook?key=secret-path HTTP/1.1")
    );
    assert_eq!(request.header("content-type"), Some("application/json"));
    assert_eq!(
        request.header("user-agent"),
        Some(concat!("alertmanager-rs/", env!("CARGO_PKG_VERSION")))
    );
    assert_eq!(request.body["version"], "4");
    assert_eq!(request.body["receiver"], "shared/db");
    assert_eq!(request.body["externalURL"], URL);
    assert_eq!(request.body["alerts"][0]["labels"]["node"], "n1");
    let entry = fixture.store.notification(&key).unwrap();
    assert_eq!(entry.firing, fingerprints(&alerts));
    assert_eq!(entry.notified_at, at(0));
    assert_eq!(entry.updated_at, at(0));
    assert_eq!(entry.expires_at, at(50));

    run(&notifier, fixture.flush(alerts.clone(), at(1)))
        .await
        .unwrap();
    run(&fixture.notifier(), fixture.flush(alerts.clone(), at(2)))
        .await
        .unwrap();
    drop(notifier);
    drop(fixture);

    let reopened = Fixture::new(&config, "", dir.path(), open());
    run(&reopened.notifier(), reopened.flush(alerts, at(3)))
        .await
        .unwrap();
    server.assert_idle();
}

#[tokio::test]
async fn long_repeat_intervals_record_success_and_suppress_the_next_flush() {
    let mut server = Server::start(|_| 204.into()).await;
    let config = format!("  - url: {}", server.url());
    let max_expiry = DateTime::parse_from_rfc3339("9999-12-31T23:59:59.999Z").unwrap();
    for interval in ["5000y", "9999y", "500000000000y"] {
        let dir = tempfile::tempdir().unwrap();
        let fixture = Fixture::with_repeat_interval(
            &config,
            "",
            dir.path(),
            Arc::new(Store::open(dir.path()).unwrap()),
            interval,
        );
        let notifier = fixture.notifier();
        let alerts = vec![alert("n1", -1, 30)];
        let flush = fixture.flush(alerts.clone(), at(0));
        let key = key(&notifier, &flush, 0);
        run(&notifier, flush).await.unwrap();
        server.received().await;
        assert_eq!(
            fixture.store.notification(&key).unwrap().expires_at,
            max_expiry
        );

        run(&notifier, fixture.flush(alerts, at(1))).await.unwrap();
        server.assert_idle();
    }
}

#[tokio::test]
async fn configured_authorization_replaces_url_userinfo() {
    let mut server = Server::start(|_| 204.into()).await;
    let url = format!("http://u:p@{}/hook", server.address);
    for (http_config, expected) in [
        ("", "Basic dTpw"),
        (
            "\n    http_config:\n      authorization: {type: Bearer, credentials: tok}",
            "Bearer tok",
        ),
        (
            "\n    http_config:\n      basic_auth: {username: am, password: pass}",
            "Basic YW06cGFzcw==",
        ),
    ] {
        let fixture = Fixture::memory(&format!("  - url: {url}{http_config}"));
        run(
            &fixture.notifier(),
            fixture.flush(vec![alert("n1", -1, 30)], at(0)),
        )
        .await
        .unwrap();
        let request = server.received().await;
        assert_eq!(
            request.headers("authorization").collect::<Vec<_>>(),
            [expected]
        );
    }
}

#[tokio::test]
async fn retries_500_and_429_and_rereads_credential_file() {
    let dir = tempfile::tempdir().unwrap();
    let token_file = dir.path().join("token");
    let url_file = dir.path().join("url");
    fs::write(&token_file, " old-token\n").unwrap();
    let mut second =
        Server::start(|attempt| if attempt == 0 { 429.into() } else { 200.into() }).await;
    let next_url = second.url();
    let rotate_url = url_file.clone();
    let mut first = Server::start(move |_| {
        fs::write(&token_file, " new-token\n").unwrap();
        fs::write(&rotate_url, format!(" {next_url}\n")).unwrap();
        500.into()
    })
    .await;
    fs::write(&url_file, first.url()).unwrap();
    let fixture = Fixture::new(
        "  - url_file: url\n    http_config:\n      authorization: {type: Bearer, credentials_file: token}",
        "",
        dir.path(),
        Arc::new(Store::in_memory()),
    );
    run(
        &fixture.notifier(),
        fixture.flush(vec![alert("n1", -1, 30)], at(0)),
    )
    .await
    .unwrap();
    assert_eq!(
        first.received().await.header("authorization"),
        Some("Bearer old-token")
    );
    for _ in 0..2 {
        assert_eq!(
            second.received().await.header("authorization"),
            Some("Bearer new-token")
        );
    }
    first.assert_idle();
    second.assert_idle();
}

#[test]
fn client_initialization_accepts_a_matching_certificate_and_key() {
    let dir = tempfile::tempdir().unwrap();
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    fs::write(dir.path().join("client.pem"), identity.cert.pem()).unwrap();
    fs::write(
        dir.path().join("client.key"),
        identity.signing_key.serialize_pem(),
    )
    .unwrap();
    let fixture = Fixture::new(
        "  - url: https://localhost/hook\n    http_config:\n      tls_config: {cert_file: client.pem, key_file: client.key}",
        "",
        dir.path(),
        Arc::new(Store::in_memory()),
    );
    fixture.notifier();
}

#[test]
fn client_initialization_identifies_the_receiver_and_webhook() {
    let dir = tempfile::tempdir().unwrap();
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let other = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    fs::write(dir.path().join("client.pem"), cert.cert.pem()).unwrap();
    fs::write(
        dir.path().join("other.key"),
        other.signing_key.serialize_pem(),
    )
    .unwrap();
    let error = config::general_fixture("route: {name: fallback, receiver: db}\nreceivers:\n- name: db\n  webhook_configs:\n  - url: https://localhost/first\n  - url: https://localhost/second\n    http_config:\n      tls_config: {cert_file: client.pem, key_file: other.key}",dir.path()).unwrap_err();
    assert_eq!(
        error.problems[0].path,
        "receivers[0].webhook_configs[1].http_config.tls_config.key_file"
    );
    assert!(!error.to_string().contains("https://localhost/second"));
}

#[tokio::test]
async fn delayed_success_counts_retention_from_the_write() {
    let mut server = Server::start(|_| 200.into()).await;
    let mut fixture = Fixture::memory(&format!("  - url: {}", server.url()));
    fixture.clock = Arc::new(FixedClock(at(60)));
    let notifier = fixture.notifier();
    let alerts = vec![alert("n1", -1, 90)];
    let flush = fixture.flush(alerts.clone(), at(0));
    let key = key(&notifier, &flush, 0);
    run(&notifier, flush).await.unwrap();
    server.received().await;
    let stored = fixture.store.notification(&key).unwrap();
    assert_eq!(stored.notified_at, at(0));
    assert_eq!(stored.updated_at, at(60));
    assert_eq!(stored.expires_at, at(110));
}

#[tokio::test]
async fn one_failed_webhook_is_retried_on_the_next_flush() {
    let mut successful = Server::start(|_| 200.into()).await;
    let mut failed =
        Server::start(|attempt| if attempt == 0 { 400.into() } else { 200.into() }).await;
    let fixture = Fixture::memory(&format!(
        "  - url: {}\n  - url: {}\n    http_config:\n      basic_auth: {{username: am, password: pass}}",
        successful.url(),
        failed.url()
    ));
    let notifier = fixture.notifier();
    let alerts = vec![alert("n1", -1, 30)];
    let flush = fixture.flush(alerts.clone(), at(0));
    let failed_key = key(&notifier, &flush, 1);
    let successful_key = key(&notifier, &flush, 0);
    let error = run(&notifier, flush).await.unwrap_err();
    assert_eq!(
        error.failures,
        [("webhook[1]".into(), "HTTP 400 Bad Request".into())]
    );
    assert!(fixture.store.notification(&successful_key).is_some());
    assert!(fixture.store.notification(&failed_key).is_none());
    successful.received().await;
    assert_eq!(
        failed.received().await.header("authorization"),
        Some("Basic YW06cGFzcw==")
    );
    run(&notifier, fixture.flush(alerts, at(1))).await.unwrap();
    assert_eq!(
        fixture.store.notification(&failed_key).unwrap().notified_at,
        at(1)
    );
    assert_eq!(
        failed.received().await.header("authorization"),
        Some("Basic YW06cGFzcw==")
    );
    successful.assert_idle();
    failed.assert_idle();
}

#[tokio::test]
async fn redirects_fail_and_logs_omit_url_and_credentials() {
    let (log, _guard) = capture_logs();
    let mut destination = Server::start(|_| 200.into()).await;
    let location = destination.url();
    let mut redirect = Server::start(move |_| Reply {
        headers: format!("Location: {location}\r\n"),
        body: format!("Rejected {location} with private-token"),
        ..302.into()
    })
    .await;
    let secret_url = redirect.url();
    let fixture = Fixture::memory(&format!(
        "  - url: {secret_url}\n    http_config:\n      authorization: {{type: Bearer, credentials: private-token}}"
    ));
    let error = run(
        &fixture.notifier(),
        fixture.flush(vec![alert("n1", -1, 30)], at(0)),
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.failures,
        [("webhook[0]".into(), "HTTP 302 Found".into())]
    );
    redirect.received().await;
    redirect.assert_idle();
    destination.assert_idle();
    let captured = log.text();
    for expected in ["302", "db", "webhook[0]"] {
        assert!(captured.contains(expected), "{captured}");
    }
    for secret in [
        secret_url.as_str(),
        "private-hook",
        "secret-path",
        "private-token",
    ] {
        assert!(!captured.contains(secret), "{captured}");
    }
}

#[tokio::test]
async fn retries_after_one_attempt_times_out() {
    let mut server = Server::start(|attempt| Reply {
        delay: if attempt == 0 {
            Duration::from_millis(300)
        } else {
            Duration::ZERO
        },
        ..200.into()
    })
    .await;
    let fixture = Fixture::memory(&format!("  - url: {}\n    timeout: 100ms", server.url()));
    let (log, _guard) = capture_logs();
    run(
        &fixture.notifier(),
        fixture.flush(vec![alert("n1", -1, 30)], at(0)),
    )
    .await
    .unwrap();
    assert!(
        log.text().contains("webhook request timed out"),
        "{}",
        log.text()
    );
    server.received().await;
    server.received().await;
    server.assert_idle();
}

#[tokio::test]
async fn records_a_sibling_while_connection_is_refused_and_retrying() {
    let mut successful = Server::start(|_| 200.into()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let refused_address = listener.local_addr().unwrap();
    drop(listener);
    let (log, _guard) = capture_logs();
    let fixture = Fixture::memory(&format!(
        "  - url: http://{}/hook\n  - url: {}",
        refused_address,
        successful.url()
    ));
    let notifier = fixture.notifier();
    let flush = fixture.flush(vec![alert("n1", -1, 30)], at(0));
    let successful_key = key(&notifier, &flush, 1);
    let retrying_key = key(&notifier, &flush, 0);
    let send = run(&notifier, flush);
    tokio::pin!(send);

    let listen_after_failure = async {
        successful.received().await;
        while fixture.store.notification(&successful_key).is_none()
            || !log.text().contains("webhook connection failed")
        {
            sleep(Duration::from_millis(5)).await;
        }
        assert!(fixture.store.notification(&retrying_key).is_none());
        Server::listen(TcpListener::bind(refused_address).await.unwrap(), |_| {
            200.into()
        })
    };
    let (result, recovered) = tokio::join!(send, timeout(DEADLINE, listen_after_failure));
    result.unwrap();
    recovered.unwrap().received().await;
    assert!(fixture.store.notification(&retrying_key).is_some());
}

#[tokio::test]
async fn filters_muted_alerts_and_records_muted_resolutions() {
    let mut server = Server::start(|_| 200.into()).await;
    let mut fixture = Fixture::new(
        &format!("  - url: {}", server.url()),
        r#"inhibit_rules:
  - selector: 'source.labels.node == "source" && target.labels.node == "inhibited"'
time_intervals:
  - name: always
    time_intervals: [{}]"#,
        Path::new(""),
        Arc::new(Store::in_memory()),
    );
    config::add_test_team(
        Arc::get_mut(&mut fixture.config).unwrap(),
        r#"route:
  name: root
  routes:
    - name: scheduled
      selector: 'labels.node == "scheduled"'
      receiver: shared/db
      mute_time_intervals: [always]
"#,
    )
    .unwrap();
    let notifier = fixture.notifier();
    let firing = alert("silenced", -1, 5);
    let flush = fixture.flush(vec![firing], at(0));
    let key = key(&notifier, &flush, 0);
    run(&notifier, flush).await.unwrap();
    server.received().await;

    fixture
        .silences
        .set(SilenceInput {
            id: None,
            selector: r#"labels.node == "silenced""#.into(),
            starts_at: Some(at(0)),
            ends_at: at(15),
            created_by: "test".into(),
            comment: "muted".into(),
        })
        .await
        .unwrap();
    fixture.inhibitor.observe(&alert("source", -1, 30));

    let alerts = vec![alert("silenced", -1, 5), alert("inhibited", -1, 30)];
    run(&notifier, fixture.flush(alerts, at(6))).await.unwrap();
    let entry = fixture.store.notification(&key).unwrap();
    assert!(entry.firing.is_empty());
    assert_eq!(entry.notified_at, at(0));
    assert_eq!(entry.updated_at, at(0) + TimeDelta::milliseconds(1));
    assert_eq!(entry.expires_at, at(56));
    let flush = fixture.flush(vec![alert("scheduled", -1, 30)], at(6));
    assert_eq!(
        flush
            .route
            .mute_time_intervals
            .iter()
            .map(|t| t.name())
            .collect::<Vec<_>>(),
        ["always"]
    );
    run(&notifier, flush).await.unwrap();
    server.assert_idle();

    let alerts = vec![
        alert("silenced", 6, 30),
        alert("inhibited", -1, 30),
        alert("visible", -1, 30),
    ];
    run(&notifier, fixture.flush(alerts, at(7))).await.unwrap();
    let payload = server.received().await.body;
    assert_eq!(payload["alerts"].as_array().unwrap().len(), 1);
    assert_eq!(payload["alerts"][0]["labels"]["node"], "visible");
}

#[tokio::test]
async fn url_rotation_at_the_same_index_notifies_the_new_destination_once() {
    let mut first = Server::start(|_| 204.into()).await;
    let mut second = Server::start(|_| 204.into()).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("url");
    let store = Arc::new(Store::in_memory());
    let fixture = Fixture::new("  - url_file: url", "", dir.path(), store.clone());
    let notifier = fixture.notifier();
    let alerts = vec![alert("n1", -1, 60)];
    for (time, url) in [(0, first.url()), (1, second.url()), (2, second.url())] {
        fs::write(&file, url).unwrap();
        run(&notifier, fixture.flush(alerts.clone(), at(time)))
            .await
            .unwrap();
    }
    first.received().await;
    second.received().await;
    first.assert_idle();
    second.assert_idle();
    let inline = Fixture::new(&format!("  - url: {}", first.url()), "", dir.path(), store);
    run(&inline.notifier(), inline.flush(alerts, at(3)))
        .await
        .unwrap();
    first.received().await;
}

#[tokio::test]
async fn upgrade_with_a_non_normalized_path_preserves_owed_resolutions() {
    use sha2::{Digest, Sha256};
    let mut server = Server::start(|_| 204.into()).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("./url");
    fs::write(&path, server.url()).unwrap();
    let fixture = Fixture::new(
        "  - url_file: ./url",
        "",
        dir.path(),
        Arc::new(Store::in_memory()),
    );
    let notifier = fixture.notifier();
    let alerts = vec![alert("ended", -1, 1)];
    let flush = fixture.flush(alerts.clone(), at(2));
    let current = key(&notifier, &flush, 0);
    let digest = Sha256::new()
        .chain_update(b"file:")
        .chain_update(path.as_os_str().as_encoded_bytes())
        .finalize();
    let mut legacy = super::entry(fingerprints(&alerts), at(0));
    legacy.key = NotificationKey {
        integration: format!(
            "webhook/{}/0",
            digest
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        ),
        ..current.clone()
    };
    assert_ne!(legacy.key, current);
    legacy.destination = Some(Sha256::digest(server.url().as_bytes()).into());
    fixture
        .store
        .merge(crate::store::Record::Notification(legacy), at(0))
        .await
        .unwrap();
    run(&notifier, flush).await.unwrap();
    assert_eq!(server.received().await.body["status"], "resolved");
    assert!(
        fixture
            .store
            .notification(&current)
            .unwrap()
            .firing
            .is_empty()
    );
    run(&notifier, fixture.flush(alerts, at(3))).await.unwrap();
    server.assert_idle();
}

#[tokio::test]
async fn pre_digest_history_preserves_resolutions_and_refreshes_firing_once() {
    let mut server = Server::start(|_| 204.into()).await;
    let fixture = Fixture::memory(&format!(
        "  - url: {}\n    send_resolved: true",
        server.url()
    ));
    let notifier = fixture.notifier();
    let alerts = vec![alert("n1", -1, 60), alert("n2", -1, 1)];
    let flush = fixture.flush(alerts.clone(), at(2));
    let key = key(&notifier, &flush, 0);
    let mut legacy = super::entry(fingerprints(&alerts), at(0));
    legacy.key = key.clone();
    legacy.destination = None;
    fixture
        .store
        .merge(crate::store::Record::Notification(legacy), at(0))
        .await
        .unwrap();
    run(&notifier, flush).await.unwrap();
    let payload = server.received().await.body;
    assert_eq!(payload["alerts"].as_array().unwrap().len(), 2);
    assert!(
        fixture
            .store
            .notification(&key)
            .unwrap()
            .destination
            .is_some()
    );
    run(&notifier, fixture.flush(alerts, at(3))).await.unwrap();
    server.assert_idle();
}

#[tokio::test]
async fn webhook_limit_applies_to_active_attempts() {
    let mut server = Server::start(|_| 204.into()).await;
    let mut fixture = Fixture::memory(&format!("  - url: {}", server.url()));
    Arc::get_mut(&mut fixture.config)
        .unwrap()
        .global
        .max_concurrent_webhooks = 1;
    let notifier = fixture.notifier();
    let permit = notifier.concurrency.acquire().await.unwrap();
    let flush = fixture.flush(vec![alert("node", -1, 60)], at(0));
    let send = run(&notifier, flush);
    tokio::pin!(send);
    assert!(timeout(Duration::from_millis(50), &mut send).await.is_err());
    server.assert_idle();
    drop(permit);
    send.await.unwrap();
    server.received().await;
}

#[tokio::test]
async fn history_of_ended_alert_is_cleared_even_when_endpoint_changes_across_restart() {
    let mut first = Server::start(|_| 204.into()).await;
    let mut other = Server::start(|_| 204.into()).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("url");
    for (time, url) in [(0, first.url()), (2, other.url()), (3, first.url())] {
        fs::write(&file, url).unwrap();
        let fixture = Fixture::new(
            "  - url_file: url",
            "",
            dir.path(),
            Arc::new(Store::open(dir.path()).unwrap()),
        );
        let a = if time == 3 {
            alert("n", 3, 50)
        } else {
            alert("n", -1, 1)
        };
        run(&fixture.notifier(), fixture.flush(vec![a], at(time)))
            .await
            .unwrap();
    }
    for _ in 0..2 {
        assert_eq!(first.received().await.body["status"], "firing");
    }
    other.assert_idle();
}

#[tokio::test]
async fn rotated_retry_rebuilds_payload_for_its_actual_destination() {
    for mixed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("url");
        let mut second = Server::start(|_| 204.into()).await;
        let other = second.url();
        let rotate = file.clone();
        let mut first = Server::start(move |attempt| {
            if attempt == 0 {
                return 204.into();
            }
            fs::write(&rotate, &other).unwrap();
            503.into()
        })
        .await;
        fs::write(&file, first.url()).unwrap();
        let fixture = Fixture::new(
            "  - url_file: url",
            "",
            dir.path(),
            Arc::new(Store::in_memory()),
        );
        let notifier = fixture.notifier();
        let mut alerts = vec![alert("old", -1, 1)];
        run(&notifier, fixture.flush(alerts.clone(), at(0)))
            .await
            .unwrap();
        if mixed {
            alerts.push(alert("new", 1, 60));
        }
        run(&notifier, fixture.flush(alerts, at(2))).await.unwrap();
        first.received().await;
        first.received().await;
        if mixed {
            let body = second.received().await.body;
            assert_eq!(body["alerts"].as_array().unwrap().len(), 1);
            assert_eq!(body["alerts"][0]["labels"]["node"], "new");
        }
        second.assert_idle();
    }
}

#[tokio::test]
async fn record_only_resolution_does_not_need_a_readable_destination() {
    for muted in [true, false] {
        let mut server = Server::start(|_| 204.into()).await;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("url");
        fs::write(&file, server.url()).unwrap();
        let fixture = Fixture::new(
            &format!("  - url_file: url\n    send_resolved: {muted}"),
            "",
            dir.path(),
            Arc::new(Store::in_memory()),
        );
        let notifier = fixture.notifier();
        let alerts = vec![alert("old", -1, 1)];
        let flush = fixture.flush(alerts.clone(), at(0));
        let id = key(&notifier, &flush, 0);
        run(&notifier, flush).await.unwrap();
        server.received().await;
        if muted {
            fixture
                .silences
                .set(SilenceInput {
                    id: None,
                    selector: r#"labels.node == "old""#.into(),
                    starts_at: None,
                    ends_at: at(30),
                    created_by: "test".into(),
                    comment: "quiet".into(),
                })
                .await
                .unwrap();
        }
        fs::write(file, "").unwrap();
        run(&notifier, fixture.flush(alerts, at(2))).await.unwrap();
        assert!(fixture.store.notification(&id).unwrap().firing.is_empty());
        server.assert_idle();
    }
}

#[test]
fn validate_inline_headers_without_reading_rotating_secrets() {
    let parse = |hook: &str| {
        config::general_fixture(
            &format!(
                "route: {{name: fallback, receiver: db}}\nreceivers:\n- name: db\n  webhook_configs:\n{hook}"
            ),
            Path::new(""),
        )
    };
    for (block, valid) in [("|", false), ("|-", true)] {
        let result = parse(&format!(
            "  - url: http://localhost\n    http_config:\n      authorization:\n        credentials: {block}\n          test-private-value\n"
        ));
        assert_eq!(result.is_ok(), valid);
        assert!(!format!("{result:?}").contains("test-private-value"));
    }
    assert!(parse("  - url_file: absent\n    http_config:\n      authorization: {type: 'bad scheme', credentials_file: absent}").is_err());
}

struct FailOnce {
    backing: Arc<dyn StateStore>,
    fail: std::sync::atomic::AtomicBool,
}
#[async_trait::async_trait]
impl crate::store::NotificationLog for FailOnce {
    fn notification(&self, key: &NotificationKey) -> Option<Arc<crate::store::NotificationEntry>> {
        self.backing.notification(key)
    }
    async fn write_notification(
        &self,
        entry: crate::store::NotificationEntry,
        now: DateTime<Utc>,
    ) -> Result<bool, crate::store::StoreError> {
        if entry.firing.is_empty() && self.fail.swap(false, std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::store::StoreError::Io(
                "injected resolution commit failure".into(),
            ));
        }
        self.backing.write_notification(entry, now).await
    }
}

#[tokio::test]
async fn accepted_resolution_then_log_failure_then_refire() {
    let mut server = Server::start(|_| 204.into()).await;
    let fixture = Fixture::memory(&format!("  - url: {}", server.url()));
    let mut notifier = fixture.notifier();
    notifier.store = Arc::new(FailOnce {
        backing: fixture.store.clone(),
        fail: true.into(),
    });
    run(&notifier, fixture.flush(vec![alert("n", -1, 1)], at(0)))
        .await
        .unwrap();
    assert_eq!(server.received().await.body["status"], "firing");
    run(&notifier, fixture.flush(vec![alert("n", -1, 1)], at(2)))
        .await
        .unwrap_err();

    assert_eq!(server.received().await.body["status"], "resolved");
    run(&notifier, fixture.flush(vec![alert("n", -1, 60)], at(4)))
        .await
        .unwrap();
    assert!(
        server.requests.try_recv().is_ok(),
        "refiring alert suppressed after log failure"
    );
}
#[tokio::test]
async fn disabled_resolutions_mixed_with_continuous_firing() {
    let mut server = Server::start(|_| 204.into()).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("url");
    fs::write(&file, server.url()).unwrap();
    let fixture = Fixture::new(
        "  - url_file: url\n    send_resolved: false",
        "",
        dir.path(),
        Arc::new(Store::in_memory()),
    );
    let notifier = fixture.notifier();
    let group = vec![alert("ended", -1, 1), alert("ongoing", -1, 60)];
    run(&notifier, fixture.flush(group.clone(), at(0)))
        .await
        .unwrap();
    assert_eq!(
        server.received().await.body["alerts"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    fs::write(&file, "").unwrap();
    assert!(
        timeout(
            Duration::from_millis(400),
            notifier.flush(fixture.flush(group, at(2)))
        )
        .await
        .is_err()
    );
    fs::write(&file, server.url()).unwrap();
    let group = vec![alert("ended", -1, 60), alert("ongoing", -1, 60)];
    run(&notifier, fixture.flush(group, at(4))).await.unwrap();
    assert!(
        server.requests.try_recv().is_ok(),
        "refiring alert suppressed after cancelled cleanup"
    );
}

#[tokio::test]
async fn reordered_webhooks_keep_independent_history_across_restart() {
    let mut first = Server::start(|_| 204.into()).await;
    let mut second = Server::start(|_| 204.into()).await;
    let dir = tempfile::tempdir().unwrap();
    let hooks = |a: &Server, b: &Server| format!("  - url: {}\n  - url: {}", a.url(), b.url());
    let alerts = vec![alert("n", -1, 1)];
    for (time, config) in [(0, hooks(&first, &second)), (2, hooks(&second, &first))] {
        let fixture = Fixture::new(
            &config,
            "",
            dir.path(),
            Arc::new(Store::open(dir.path()).unwrap()),
        );
        run(&fixture.notifier(), fixture.flush(alerts.clone(), at(time)))
            .await
            .unwrap();
        for server in [&mut first, &mut second] {
            assert_eq!(
                server.received().await.body["status"],
                if time == 0 { "firing" } else { "resolved" }
            );
        }
    }
}

#[tokio::test]
async fn incomplete_rotating_credentials_are_retried_before_sending() {
    let mut server = Server::start(|_| 204.into()).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    let fixture = Fixture::new(
        &format!(
            "  - url: {}\n    http_config:\n      authorization: {{credentials_file: token}}",
            server.url()
        ),
        "",
        dir.path(),
        Arc::new(Store::in_memory()),
    );
    let notifier = fixture.notifier();
    for (i, invalid) in ["", "first\nsecond"].iter().enumerate() {
        fs::write(&path, invalid).unwrap();
        let send = run(
            &notifier,
            fixture.flush(vec![alert(&i.to_string(), -1, 60)], at(0)),
        );
        tokio::pin!(send);
        assert!(
            timeout(Duration::from_millis(100), &mut send)
                .await
                .is_err()
        );
        fs::write(&path, "valid").unwrap();
        send.await.unwrap();
        assert_eq!(
            server.received().await.header("authorization"),
            Some("Bearer valid")
        );
    }
}

#[tokio::test]
async fn steady_state_deduplication_does_not_need_a_delivery_permit() {
    let mut server = Server::start(|_| 204.into()).await;
    let fixture = Fixture::memory(&format!("  - url: {}", server.url()));
    let notifier = fixture.notifier();
    let alerts = vec![alert("n", -1, 60)];
    run(&notifier, fixture.flush(alerts.clone(), at(0)))
        .await
        .unwrap();
    server.received().await;
    let permits = notifier.concurrency.available_permits() as u32;
    let _held = notifier.concurrency.acquire_many(permits).await.unwrap();
    timeout(
        Duration::from_millis(200),
        notifier.flush(fixture.flush(alerts, at(2))),
    )
    .await
    .unwrap()
    .unwrap();
    server.assert_idle();
}

#[tokio::test]
async fn url_file_deduplication_does_not_need_a_delivery_permit() {
    let mut server = Server::start(|_| 204.into()).await;
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("url"), server.url()).unwrap();
    let fixture = Fixture::new(
        "  - url_file: url",
        "",
        dir.path(),
        Arc::new(Store::in_memory()),
    );
    let notifier = fixture.notifier();
    let alerts = vec![alert("n", -1, 60)];
    run(&notifier, fixture.flush(alerts.clone(), at(0)))
        .await
        .unwrap();
    server.received().await;
    let permits = notifier.concurrency.available_permits() as u32;
    let _held = notifier.concurrency.acquire_many(permits).await.unwrap();
    timeout(
        Duration::from_millis(200),
        notifier.flush(fixture.flush(alerts, at(2))),
    )
    .await
    .unwrap()
    .unwrap();
    server.assert_idle();
}

#[tokio::test]
async fn recovered_url_lookup_counts_only_lookup_errors() {
    let mut server = Server::start(|_| 204.into()).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("url");
    fs::write(&file, server.url()).unwrap();
    let fixture = Fixture::new(
        "  - url_file: url",
        "",
        dir.path(),
        Arc::new(Store::in_memory()),
    );
    let metrics = crate::metrics::Metrics::new();
    let mut notifier = fixture.notifier();
    notifier.metrics = Some(metrics.deliveries.clone());
    let alerts = vec![alert("n", -1, 60)];
    run(&notifier, fixture.flush(alerts.clone(), at(0)))
        .await
        .unwrap();
    server.received().await;
    fs::write(&file, "").unwrap();
    let restore = async {
        sleep(Duration::from_millis(150)).await;
        fs::write(&file, server.url()).unwrap();
    };
    let (result, _) = tokio::join!(run(&notifier, fixture.flush(alerts, at(2))), restore);
    result.unwrap();
    server.assert_idle();
    let text = String::from_utf8(metrics.encode([0; 2], [0; 3], 0).unwrap()).unwrap();
    let failed = text
        .lines()
        .find(|s| s.starts_with("alertmanager_notifications_failed_total{"))
        .unwrap();
    assert!(failed.ends_with(" 0"), "{failed}");
    assert!(
        text.lines()
            .any(|line| line.starts_with("alertmanager_notifications_total{")
                && line.ends_with(" 1"))
    );
    assert!(text.lines().any(|line| {
        line.starts_with("alertmanager_webhook_url_lookup_errors_total{") && !line.ends_with(" 0")
    }));
}
