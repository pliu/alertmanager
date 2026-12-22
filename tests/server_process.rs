#[cfg(unix)]
#[path = "support/process.rs"]
mod process;

use std::fs;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::time::Duration;

use alertmanager::store::Store;
use tempfile::TempDir;

const BINARY: &str = env!("CARGO_BIN_EXE_alertmanager");
const CONFIG: &str = "teams_dir: teams\nroute: {name: fallback, receivers: {}}\n";
const INVALID_CONFIG: &str = "route: {name: fallback, receivers: {}, group_interval: 0s}\n";

struct ProcessFiles {
    _dir: TempDir,
    config: PathBuf,
    data: PathBuf,
}

impl ProcessFiles {
    fn new(yaml: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("alertmanager.yml");
        fs::write(&config, yaml).unwrap();
        let team = dir.path().join("teams/data");
        fs::create_dir_all(&team).unwrap();
        fs::write(
            team.join("alertmanager.yml"),
            "route: {name: root, routes: [{name: main, selector: 'true', receivers: {}}]}",
        )
        .unwrap();
        let data = dir.path().join("data");
        Self {
            _dir: dir,
            config,
            data,
        }
    }

    fn command(&self, listen_address: &str) -> Command {
        let mut command = Command::new(BINARY);
        command
            .env("TOKIO_WORKER_THREADS", "2")
            .arg("--config-file")
            .arg(&self.config)
            .arg("--data-dir")
            .arg(&self.data)
            .arg("--listen-address")
            .arg(listen_address)
            .arg("--log-format")
            .arg("json");
        command
    }
}

fn assert_failed(output: Output, messages: &[&str]) {
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr).unwrap();
    for message in messages {
        assert!(stderr.contains(message), "{stderr}");
    }
}

#[test]
fn invalid_configuration_is_logged_and_exits_one() {
    let files = ProcessFiles::new(INVALID_CONFIG);
    assert_failed(
        files.command("127.0.0.1:0").output().unwrap(),
        &[
            "configuration startup failed",
            "teams_dir",
            "route.group_interval",
        ],
    );
    assert!(!files.data.exists());
}

#[test]
fn locked_store_is_logged_and_exits_one() {
    let files = ProcessFiles::new(CONFIG);
    let _store = Store::open(&files.data).unwrap();
    assert_failed(
        files.command("127.0.0.1:0").output().unwrap(),
        &["cannot open state store", "state file is already open"],
    );
}

#[test]
fn occupied_port_is_logged_and_exits_one() {
    let files = ProcessFiles::new(CONFIG);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addresses = listener.local_addr().unwrap().to_string();
    assert_failed(
        files.command(&addresses).output().unwrap(),
        &["cannot listen", &addresses],
    );
}

#[test]
fn invalid_flag_uses_clap_exit_code() {
    let output = Command::new(BINARY)
        .args(["--retention", "0"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("retention must be positive")
    );
}

#[cfg(unix)]
mod unix {
    use std::path::Path;
    use std::process::Stdio;

    use reqwest::{Client, StatusCode};
    use tokio::time::{sleep, timeout};

    use super::process::ServerProcess;
    use super::*;

    async fn wait_for_log(log: &Path, message: &str) -> String {
        timeout(Duration::from_secs(8), async {
            loop {
                let text = fs::read_to_string(log).unwrap();
                if let Some(line) = text.lines().find(|line| line.contains(message)) {
                    return line.to_owned();
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "missing log {message:?}: {}",
                fs::read_to_string(log).unwrap()
            )
        })
    }

    async fn start(files: &ProcessFiles) -> (ServerProcess, PathBuf, String) {
        let log = files.config.with_extension("log");
        let server = ServerProcess(
            files
                .command("127.0.0.1:0")
                .stdout(Stdio::piped())
                .stderr(Stdio::from(fs::File::create(&log).unwrap()))
                .spawn()
                .unwrap(),
        );
        let line = wait_for_log(&log, "HTTP server listening").await;
        (server, log, line)
    }

    #[tokio::test]
    async fn health_readiness_automatic_reload_and_clean_termination() {
        let files = ProcessFiles::new(CONFIG);
        let (mut server, log, line) = start(&files).await;
        let fields: serde_json::Value = serde_json::from_str(&line).unwrap();
        let address = fields["fields"]["address"].as_str().unwrap();
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap();
        let healthy = format!("http://{address}/-/healthy");
        let ready = format!("http://{address}/-/ready");
        assert_eq!(
            client.get(&healthy).send().await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(
            client.get(&ready).send().await.unwrap().status(),
            StatusCode::OK
        );

        fs::write(&files.config, INVALID_CONFIG).unwrap();
        wait_for_log(&log, "configuration reload failed").await;
        assert_eq!(
            client.get(&ready).send().await.unwrap().status(),
            StatusCode::OK
        );

        let bad = files._dir.path().join("teams/broken");
        fs::create_dir(&bad).unwrap();
        fs::write(&files.config, format!("{CONFIG}# general update\n")).unwrap();
        wait_for_log(&log, "configuration partially reloaded").await;
        let status: serde_json::Value = client
            .get(format!("http://{address}/api/v2/status"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            status["config"]["teams"]["skipped"],
            serde_json::json!(["broken"])
        );
        fs::remove_dir(bad).unwrap();
        fs::write(&files.config, CONFIG).unwrap();
        wait_for_log(&log, "configuration reloaded").await;
        assert_eq!(
            client.get(&ready).send().await.unwrap().status(),
            StatusCode::OK
        );

        server.signal("TERM");
        assert_eq!(server.wait(Duration::from_secs(8)).await.code(), Some(0));
        assert!(Store::open(&files.data).is_ok());
    }

    #[tokio::test]
    async fn broken_stdout_runs_shutdown_and_returns_failure() {
        let files = ProcessFiles::new(&CONFIG.replace("receivers: {}", "group_wait: 0s"));
        let (mut server, log, line) = start(&files).await;
        let fields: serde_json::Value = serde_json::from_str(&line).unwrap();
        let address = fields["fields"]["address"].as_str().unwrap();
        drop(server.0.stdout.take().unwrap());
        Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap()
            .post(format!("http://{address}/api/v2/alerts"))
            .json(&serde_json::json!([{"labels":{"alertname":"BrokenPipe"}}]))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert_eq!(server.wait(Duration::from_secs(8)).await.code(), Some(1));
        let logs = fs::read_to_string(log).unwrap();
        assert!(
            logs.contains("shutting down") && logs.contains("notification output failed"),
            "{logs}"
        );
        assert!(Store::open(&files.data).is_ok());
    }

    #[tokio::test]
    async fn closing_output_during_shutdown_does_not_cancel_inflight_http() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let files = ProcessFiles::new(CONFIG);
        let (mut server, log, line) = start(&files).await;
        let fields: serde_json::Value = serde_json::from_str(&line).unwrap();
        let address = fields["fields"]["address"].as_str().unwrap();
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(b"POST /api/v2/alerts HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\n").await.unwrap();
        let continued = b"HTTP/1.1 100 Continue\r\n\r\n";
        let mut buf = [0; 25];
        timeout(Duration::from_secs(3), socket.read_exact(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf, continued);
        socket.write_all(b"[").await.unwrap();
        server.signal("TERM");
        wait_for_log(&log, "shutting down").await;
        sleep(Duration::from_millis(100)).await;
        socket.write_all(b"]").await.unwrap();
        let mut response = String::new();
        timeout(Duration::from_secs(3), socket.read_to_string(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(response.starts_with("HTTP/1.1 503"), "{response}");
        assert!(server.wait(Duration::from_secs(8)).await.success());
    }

    #[tokio::test]
    async fn second_termination_signal_exits_during_shutdown() {
        let files = ProcessFiles::new(CONFIG);
        let (mut server, log, _) = start(&files).await;

        // Keep a configuration poll in progress by holding its configuration file open without EOF.
        fs::remove_file(&files.config).unwrap();
        assert!(
            Command::new("mkfifo")
                .arg(&files.config)
                .status()
                .unwrap()
                .success()
        );
        let opened = files.config.with_extension("opened");
        let _writer = ServerProcess(
            Command::new("sh")
                .args(["-c", "exec 3> \"$1\"; : > \"$2\"; read -r line", "writer"])
                .arg(&files.config)
                .arg(&opened)
                .stdin(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        timeout(Duration::from_secs(8), async {
            while !opened.exists() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("reload did not open the configuration");

        server.signal("TERM");
        wait_for_log(&log, "shutting down").await;
        assert!(server.try_wait().is_none());
        server.signal("INT");
        assert_eq!(server.wait(Duration::from_secs(8)).await.code(), Some(1));
    }
}

#[cfg(all(unix, feature = "alertmanager-mcp"))]
#[tokio::test]
async fn mcp_exits_on_sigterm_while_waiting_for_upstream() {
    let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut process = process::ServerProcess(
        Command::new(env!("CARGO_BIN_EXE_alertmanager-mcp"))
            .args(["--listen-address", "127.0.0.1:0", "--alertmanager-url"])
            .arg(format!("http://{}", upstream.local_addr().unwrap()))
            .spawn()
            .unwrap(),
    );
    // Hold the poller's first connection open without sending a response.
    let (_socket, _) = tokio::time::timeout(Duration::from_secs(5), upstream.accept())
        .await
        .unwrap()
        .unwrap();
    process.signal("TERM");
    assert!(process.wait(Duration::from_secs(3)).await.success());
}
