#[allow(dead_code)]
#[path = "support/harness.rs"]
mod harness;

use std::collections::{BTreeMap, HashSet};
use std::process::Command;

use harness::Harness;
use serde_json::Value;

const RUN: &str = "d4aa5faa-33b8-4152-8d32-356978ed215a";

fn load_test() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_load-test"));
    command.env("NO_PROXY", "*").env("no_proxy", "*");
    command
}

fn run(url: &str, extra: &[&str]) -> String {
    let result = load_test()
        .args(["--url", url, "--run-id", RUN])
        .args(extra)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout).unwrap()
}

async fn groups(server: &Harness) -> Vec<Value> {
    server
        .get("/api/v2/alerts/groups")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn example_server() -> Harness {
    let mut server = Harness::new();
    server.write_config(include_str!("../examples/alertmanager.yml"));
    server.write_team(
        "payments",
        include_str!("../examples/teams/payments/alertmanager.yml"),
    );
    server.write_team(
        "platform",
        include_str!("../examples/teams/platform/alertmanager.yml"),
    );
    server.start().await;
    server
}

#[tokio::test]
async fn dry_run_and_live_groups_agree_for_example_config() {
    let server = example_server().await;
    // Split quartets between batches and end with a partial batch and quartet.
    let args = [
        "--count=83",
        "--batch-size=19",
        "--clusters=2",
        "--interval=0",
    ];
    let preview = run(&server.server_url, &args);
    assert!(preview.contains("83 alerts in 5 requests"));
    assert!(preview.contains("Predicted 40 groups across 4 routes"));
    assert!(groups(&server).await.is_empty());
    let mut live_args = args.to_vec();
    live_args.push("--send");
    let live = run(&server.server_url, &live_args);
    let query = live
        .lines()
        .find_map(|line| line.split_once("/#/alerts?"))
        .unwrap()
        .1;
    let params: BTreeMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
    assert_eq!(params["synthetic"], "true");
    assert_eq!(params["filter"], format!(r#"labels.load_test == "{RUN}""#));
    let current = groups(&server).await;
    assert_eq!(current.len(), 40);
    let mut distinct = HashSet::new();
    let mut totals = BTreeMap::new();
    for group in &current {
        let node = group["node"].as_str().unwrap();
        let team = group["team"].as_str().unwrap_or("shared");
        let members = group["alerts"].as_array().unwrap();
        assert!(members.len() >= 2);
        *totals.entry(format!("{team}/{node}")).or_insert(0) += members.len();
        for alert in members {
            let labels = &alert["labels"];
            assert_eq!(labels["synthetic"], "true");
            assert_eq!(labels["load_test"], RUN);
            assert_eq!(labels["cluster"], group["labels"]["cluster"]);
            assert_eq!(labels["alertname"], group["labels"]["alertname"]);
            distinct.insert(alert["fingerprint"].as_str().unwrap());
        }
    }
    assert_eq!(distinct.len(), 83);
    for (route, count) in [
        ("payments/checkout", 42),
        ("payments/critical-checkout", 21),
        ("platform/critical", 42),
        ("shared/fallback", 20),
    ] {
        assert_eq!(totals[route], count);
        assert!(preview.contains(&format!("{route}  {count} alerts  10 groups")));
    }
}

#[test]
fn rejects_invalid_workloads_before_connecting() {
    for arg in [
        "--count=0",
        "--batch-size=0",
        "--batch-size=1001",
        "--clusters=0",
        "--ttl=0",
        "--interval=bad",
        "--url=file:///tmp",
        "--groups=0",
        "--groups=7",
        "--groups=100004",
        "--rounds=0",
        "--recovery=http://localhost:9090",
    ] {
        let output = load_test().arg(arg).output().unwrap();
        assert_eq!(output.status.code(), Some(2), "{arg}");
    }
}

#[tokio::test]
async fn group_target_and_refresh_preserve_distinct_alerts() {
    let server = example_server().await;
    let args = [
        "--count=80",
        "--groups=80",
        "--batch-size=17",
        "--interval=0",
    ];
    let preview = run(&server.server_url, &args);
    assert!(preview.contains("Predicted 80 groups across 4 routes"));
    let mut live = args.to_vec();
    live.extend(["--send", "--rounds=2", "--refresh-interval=300ms"]);
    let result = run(&server.server_url, &live);
    assert!(result.contains("Round 2/2"));
    let current = groups(&server).await;
    assert_eq!(current.len(), 80);
    let mut fingerprints = HashSet::new();
    for group in &current {
        for alert in group["alerts"].as_array().unwrap() {
            fingerprints.insert(alert["fingerprint"].as_str().unwrap());
            assert!(alert["updatedAt"].as_str().unwrap() > alert["startsAt"].as_str().unwrap());
        }
    }
    assert_eq!(fingerprints.len(), 80);
}

#[test]
fn rejects_conflicting_groups_and_impossible_refresh_schedules() {
    for args in [
        ["--clusters=1", "--groups=20"],
        ["--rounds=2", "--ttl=30s"],
        ["--rounds=2", "--interval=1s"],
    ] {
        assert_eq!(
            load_test().args(args).output().unwrap().status.code(),
            Some(2)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_checks_expiry_and_reads_kind_rss_samples() {
    use axum::{Json, Router, routing::get};
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    let server = example_server().await;
    let initial = Arc::new(Mutex::new(None));
    let endpoint = Router::new().route(
        "/prometheus/api/v1/query",
        get(move || async move {
            let now = chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
            let mut before = initial.lock().unwrap();
            let values = match *before {
                Some(t) => json!([[t + 0.10, "4194304"], [now, "2097152"]]),
                None => {
                    *before = Some(now);
                    json!([[now, "1048576"]])
                }
            };
            Json(json!({"data":{"result":[{"metric":{"id":"test"},"values":values}]}}))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/prometheus", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, endpoint).await.unwrap() });
    let result = run(
        &server.server_url,
        &[
            "--count=4",
            "--ttl=400ms",
            "--settle=50ms",
            "--send",
            "--recovery",
            &base,
        ],
    );
    task.abort();
    assert!(result.contains("Verified zero firing alerts"));
    assert!(result.contains("baseline 1.0  sampled peak 4.0  before final expiry 4.0  settled 2.0  change from baseline +1.0"));
    assert!(groups(&server).await.is_empty());
}
