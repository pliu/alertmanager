mod process;

use std::fs::{self, OpenOptions};
use std::process::{Command, Stdio};
use std::time::Duration;

use axum::extract::OriginalUri;
use axum::routing::post;
use axum::{Json, Router};
use reqwest::{Client, RequestBuilder, Response, StatusCode};
use serde_json::Value;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use self::process::ServerProcess;

pub const ALERTS: &str = "/api/v2/alerts";
pub const SILENCE: &str = "/api/v2/silence";
pub const SILENCES: &str = "/api/v2/silences";
pub const GROUP_WAIT: Duration = Duration::from_millis(150);
pub const GROUP_INTERVAL: Duration = Duration::from_millis(200);
const LIMIT: Duration = Duration::from_secs(10);
const POLL_INTERVAL: Duration = Duration::from_millis(10);

#[derive(Debug)]
pub struct Delivery {
    pub path: String,
    pub body: Value,
}

pub struct Harness {
    child: Option<ServerProcess>,
    files: TempDir,
    client: Client,
    pub server_url: String,
    webhook_url: String,
    webhook: JoinHandle<()>,
    deliveries: mpsc::UnboundedReceiver<Delivery>,
}

impl Harness {
    pub async fn new() -> Self {
        let files = tempfile::tempdir().unwrap();
        let client = Client::builder().no_proxy().timeout(LIMIT).build().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let webhook_url = format!("http://{}", listener.local_addr().unwrap());
        let (send, deliveries) = mpsc::unbounded_channel();
        let route = post(
            move |OriginalUri(uri): OriginalUri, Json(body): Json<Value>| async move {
                send.send(Delivery {
                    path: uri.path().to_owned(),
                    body,
                })
                .unwrap();
                StatusCode::NO_CONTENT
            },
        );
        let router = Router::new().route("/{receiver}", route);
        let webhook = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self {
            child: None,
            files,
            client,
            server_url: String::new(),
            webhook_url,
            webhook,
            deliveries,
        }
    }

    pub fn configure(&self, receiver: &str, repeat_interval: Duration, extra: &str) {
        self.write_config(&format!(
            r#"teams_dir: teams
route:
  name: fallback
  receiver: {receiver}
  group_by: [alertname]
  group_wait: {}ms
  group_interval: {}ms
  repeat_interval: {}ms
receivers:
  - name: {receiver}
    webhook_configs:
      - url: "{}/{receiver}"
        send_resolved: true
{extra}
"#,
            GROUP_WAIT.as_millis(),
            GROUP_INTERVAL.as_millis(),
            repeat_interval.as_millis(),
            self.webhook_url()
        ));
        self.write_team(
            "test",
            &format!("route: {{name: root, routes: [{{name: main, selector: 'true', receiver: shared/{receiver}}}]}}"),
        );
    }

    pub fn data_dir(&self) -> std::path::PathBuf {
        self.files.path().join("data")
    }
    pub fn webhook_url(&self) -> &str {
        &self.webhook_url
    }

    pub fn write_team(&self, id: &str, yaml: &str) {
        self.write_team_file(id, "alertmanager.yml", yaml);
    }
    pub fn write_team_file(&self, id: &str, name: &str, yaml: &str) {
        let dir = self.files.path().join("teams").join(id);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(name), yaml).unwrap();
    }
    pub fn remove_team(&self, id: &str) {
        fs::remove_dir_all(self.files.path().join("teams").join(id)).unwrap();
    }

    pub fn write_config(&self, yaml: &str) {
        fs::write(self.files.path().join("alertmanager.yml"), yaml).unwrap();
    }

    pub async fn start(&mut self) {
        assert!(self.child.is_none(), "server is already running");
        let log_path = self.files.path().join("server.log");
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .unwrap();
        let log_offset = log.metadata().unwrap().len() as usize;
        self.child = Some(ServerProcess(
            Command::new(env!("CARGO_BIN_EXE_alertmanager"))
                .arg("--config-file")
                .arg(self.files.path().join("alertmanager.yml"))
                .arg("--data-dir")
                .arg(self.data_dir())
                // Bind directly to an OS-assigned port without a reservation race.
                .arg("--listen-address=127.0.0.1:0")
                .arg("--log-format=json")
                .env("TOKIO_WORKER_THREADS", "2")
                .env("NO_PROXY", "127.0.0.1")
                .env("no_proxy", "127.0.0.1")
                .stderr(Stdio::from(log))
                .spawn()
                .unwrap(),
        ));
        let address = timeout(LIMIT, async {
            loop {
                let bytes = fs::read(&log_path).unwrap();
                let new_log = String::from_utf8_lossy(&bytes[log_offset..]);
                if let Some(address) = new_log.lines().find_map(listening_address) {
                    return address;
                }
                let status = self.child.as_mut().unwrap().try_wait();
                assert!(
                    status.is_none(),
                    "server exited before readiness: {status:?}"
                );
                sleep(POLL_INTERVAL).await;
            }
        })
        .await
        .expect("server did not log its listening address");
        self.server_url = format!("http://{address}");
        expect_status(self.get("/-/ready"), StatusCode::OK).await;
    }

    #[cfg(unix)]
    pub async fn stop(&mut self) {
        let mut child = self.child.take().unwrap();
        child.signal("TERM");
        let status = child.wait(LIMIT).await;
        assert!(status.success(), "server exited with {status}");
    }

    pub fn get(&self, path: &str) -> RequestBuilder {
        self.client.get(format!("{}{path}", self.server_url))
    }

    pub fn post(&self, path: &str) -> RequestBuilder {
        self.client.post(format!("{}{path}", self.server_url))
    }

    pub fn delete(&self, path: &str) -> RequestBuilder {
        self.client.delete(format!("{}{path}", self.server_url))
    }

    pub async fn ingest(&self, alerts: &[Value]) {
        expect_status(self.post(ALERTS).json(alerts), StatusCode::OK).await;
    }

    pub async fn next_delivery(&mut self) -> Delivery {
        timeout(LIMIT, self.deliveries.recv())
            .await
            .expect("no webhook delivery before the deadline")
            .expect("webhook recorder stopped")
    }

    pub async fn expect_quiet(&mut self) {
        // Include the initial group wait and leave time for several flushes.
        let period = GROUP_WAIT + 3 * GROUP_INTERVAL;
        match timeout(period, self.deliveries.recv()).await {
            Err(_) => {}
            Ok(Some(delivery)) => panic!("unexpected webhook delivery: {delivery:?}"),
            Ok(None) => panic!("webhook recorder stopped"),
        }
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        drop(self.child.take());
        self.webhook.abort();
        if std::thread::panicking() {
            let path = self.files.path().join("server.log");
            match fs::read_to_string(path) {
                Ok(log) => eprintln!("Alertmanager server log:\n{log}"),
                Err(error) => eprintln!("Could not read Alertmanager server log: {error}"),
            }
        }
    }
}

fn listening_address(line: &str) -> Option<String> {
    let log: Value = serde_json::from_str(line).ok()?;
    let fields = &log["fields"];
    if fields["message"] != "HTTP server listening" {
        return None;
    }
    fields["address"].as_str().map(str::to_owned)
}

pub async fn expect_status(request: RequestBuilder, expected: StatusCode) -> Response {
    let response = request.send().await.unwrap();
    let status = response.status();
    if status != expected {
        let body = response.text().await.unwrap();
        panic!("expected HTTP {expected}, got {status}: {body}");
    }
    response
}
