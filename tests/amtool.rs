#[allow(dead_code)]
#[path = "support/harness.rs"]
mod harness;

use std::fs;
use std::process::{Command, Output, Stdio};
use std::time::Duration;

use axum::extract::OriginalUri;
use axum::http::header::LOCATION;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chrono::{SecondsFormat, TimeDelta, Utc};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use harness::{Harness, SILENCE, expect_status};

const CONFIG: &str = r#"
teams_dir: teams
route: {name: fallback, receivers: {shared/fallback: target}}
inhibit_rules:
  - name: critical-hides-warning
    selector: source.labels.severity == "critical" && target.labels.severity == "warning" && source.labels.team == target.labels.team
"#;
const TEAM: &str = r#"
route:
  name: root
  routes:
    - name: database
      selector: labels.team == "db"
      receivers: {data/db: target}
      continue: true
    - name: audit
      selector: labels.team == "db"
      receivers: {data/audit: target}
"#;

fn write_offline(path: &std::path::Path) {
    let team = path.parent().unwrap().join("teams/data");
    fs::create_dir_all(&team).unwrap();
    fs::write(team.join("alertmanager.yml"), TEAM).unwrap();
    fs::write(path, CONFIG).unwrap();
}

fn amtool() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_amtool"));
    command
        .env_remove("ALERTMANAGER_URL")
        .env_remove("USER")
        .env_remove("REQUEST_METHOD")
        .env("NO_PROXY", "*")
        .env("no_proxy", "*");
    command
}

fn stdout(result: &Output) -> &str {
    std::str::from_utf8(&result.stdout).unwrap()
}

fn stderr(result: &Output) -> &str {
    std::str::from_utf8(&result.stderr).unwrap()
}

fn check(result: Output, code: i32) -> Output {
    assert_eq!(
        result.status.code(),
        Some(code),
        "stdout: {}\nstderr: {}",
        stdout(&result),
        stderr(&result)
    );
    result
}

fn run(url: &str, args: &[&str]) -> Output {
    amtool().args(["--url", url]).args(args).output().unwrap()
}

fn json_output(result: &Output) -> Value {
    serde_json::from_slice(&result.stdout)
        .unwrap_or_else(|error| panic!("{error}: {}", stdout(result)))
}

async fn start_server() -> (Harness, String) {
    let mut server = Harness::new().await;
    server.write_config(CONFIG);
    server.write_team("data", TEAM);
    server.start().await;
    let url = server.server_url.clone();
    (server, url)
}

#[tokio::test]
async fn adds_and_queries_alerts_and_reports_status_and_config() {
    let (_server, url) = start_server().await;
    let now = Utc::now();
    let start = (now - TimeDelta::minutes(1)).to_rfc3339_opts(SecondsFormat::Millis, true);
    let end = (now + TimeDelta::minutes(5)).to_rfc3339_opts(SecondsFormat::Millis, true);
    let added = check(
        run(
            &url,
            &[
                "alert",
                "add",
                "alertname=DatabaseDown",
                "team=db",
                "severity=critical",
                "instance=a=b",
                "--annotation",
                "summary=primary = unavailable",
                "--start",
                &start,
                "--end",
                &end,
                "--generator-url",
                "https://example.invalid/source",
                "--output",
                "json",
            ],
        ),
        0,
    );
    assert!(added.stdout.is_empty() && added.stderr.is_empty());
    for (name, severity) in [("QuerySlow", "warning"), ("ServiceMuted", "info")] {
        check(
            run(
                &url,
                &[
                    "alert",
                    "add",
                    &format!("alertname={name}"),
                    "team=db",
                    &format!("severity={severity}"),
                ],
            ),
            0,
        );
    }
    check(
        run(
            &url,
            &[
                "silence",
                "add",
                "--team",
                "data",
                r#"labels.severity != "critical" && labels.team == "db""#,
                "--comment",
                "Maintenance",
                "--author",
                "sam",
            ],
        ),
        0,
    );

    let shared = check(
        run(
            &url,
            &["alert", "query", "--team", "shared", "--output", "json"],
        ),
        0,
    );
    assert_eq!(json_output(&shared), json!([]));
    let simple = check(run(&url, &["alert", "query", "--team", "data"]), 0);
    assert!(stdout(&simple).contains("DatabaseDown"));
    assert!(stdout(&simple).contains("active"));
    assert!(stdout(&simple).contains("primary = unavailable"));
    assert!(!stdout(&simple).contains("QuerySlow"));
    assert!(!stdout(&simple).contains("ServiceMuted"));

    let selected = check(
        run(
            &url,
            &[
                "--output",
                "json",
                "alert",
                "query",
                r#"labels.instance == "a=b""#,
                "--receiver",
                "data/(db|audit)",
            ],
        ),
        0,
    );
    let alerts = json_output(&selected);
    assert_eq!(alerts.as_array().unwrap().len(), 1);
    assert_eq!(alerts[0]["startsAt"], start);
    assert_eq!(alerts[0]["endsAt"], end);
    assert_eq!(alerts[0]["labels"]["instance"], "a=b");
    assert_eq!(alerts[0]["generatorURL"], "https://example.invalid/source");

    for (flag, expected) in [("--silenced", 3), ("--inhibited", 2)] {
        let result = check(run(&url, &["alert", "query", flag, "--output", "json"]), 0);
        let alerts = json_output(&result);
        assert_eq!(alerts.as_array().unwrap().len(), expected);
        assert!(alerts.as_array().unwrap().iter().any(|alert| {
            alert["labels"]["alertname"] == "QuerySlow" && alert["status"]["state"] == "suppressed"
        }));
    }
    let no_matches = ["alert", "query", "--receiver", "d"];
    assert!(check(run(&url, &no_matches), 0).stdout.is_empty());
    let empty_json = check(
        run(
            &url,
            &["--output", "json", "alert", "query", "--receiver", "d"],
        ),
        0,
    );
    assert_eq!(json_output(&empty_json), json!([]));

    let status = check(run(&url, &["status"]), 0);
    assert!(stdout(&status).contains("disabled"));
    assert!(stdout(&status).contains(env!("CARGO_PKG_VERSION")));
    let status = json_output(&check(run(&url, &["status", "--output", "json"]), 0));
    assert_eq!(status["cluster"]["status"], "disabled");
    assert!(status["uptime"].is_string());

    let shown = check(run(&url, &["config", "show"]), 0);
    assert!(stdout(&shown).contains("data/db: target"));
    assert_eq!(
        stdout(&shown).trim_end(),
        status["config"]["original"].as_str().unwrap().trim_end()
    );
    let shown = check(run(&url, &["config", "show", "--output", "json"]), 0);
    assert_eq!(json_output(&shown), status);
}

#[tokio::test]
async fn manages_silences_and_expires_all_ids_from_quiet_query() {
    let (server, url) = start_server().await;
    let active = check(
        amtool()
            .env("USER", "sam")
            .args([
                "--url",
                &url,
                "silence",
                "add",
                "--team",
                "data",
                r#"labels.team == "db""#,
                "--comment",
                "Active",
            ])
            .output()
            .unwrap(),
        0,
    );
    let active = stdout(&active).trim();
    let now = Utc::now();
    let start = (now + TimeDelta::hours(1)).to_rfc3339_opts(SecondsFormat::Millis, true);
    let end = (now + TimeDelta::hours(3)).to_rfc3339_opts(SecondsFormat::Millis, true);
    let pending = check(
        run(
            &url,
            &[
                "silence",
                "add",
                "--team",
                "data",
                r#"labels.team == "ops""#,
                "--comment",
                "Pending",
                "--start",
                &start,
                "--end",
                &end,
                "--author",
                "sam",
                "--output",
                "json",
            ],
        ),
        0,
    );
    let pending = json_output(&pending);
    let pending = pending["silenceID"].as_str().unwrap();
    let other = check(
        amtool()
            .env("USER", "sam")
            .args([
                "--url",
                &url,
                "silence",
                "add",
                "--team",
                "shared",
                r#"labels.team == "web""#,
                "--comment",
                "Other",
                "--author",
                "Sam",
            ])
            .output()
            .unwrap(),
        0,
    );
    let other = stdout(&other).trim();

    let simple = check(run(&url, &["silence", "query"]), 0);
    assert!(stdout(&simple).contains(active));
    assert!(stdout(&simple).contains(other));
    assert!(!stdout(&simple).contains(pending));

    let selected = check(
        run(&url, &["silence", "query", "--team", "shared", "--quiet"]),
        0,
    );
    assert_eq!(stdout(&selected).trim(), other);
    assert!(stdout(&simple).contains("data"));
    let get_silence = |id| server.get(&format!("{SILENCE}/{id}"));
    let before: Value = expect_status(get_silence(active), StatusCode::OK)
        .await
        .json()
        .await
        .unwrap();
    let active_start = before["startsAt"]
        .as_str()
        .unwrap()
        .parse::<chrono::DateTime<Utc>>()
        .unwrap();
    let active_end = before["endsAt"]
        .as_str()
        .unwrap()
        .parse::<chrono::DateTime<Utc>>()
        .unwrap();
    assert_eq!(before["createdBy"], "sam");
    assert!((TimeDelta::minutes(59)..=TimeDelta::hours(1)).contains(&(active_end - active_start)));

    let update_start = Utc::now();
    let changed = check(
        run(&url, &["silence", "update", active, "--duration", "3h"]),
        0,
    );
    assert_eq!(stdout(&changed).trim(), active);
    assert!(changed.stderr.is_empty());
    let updated: Value = expect_status(get_silence(active), StatusCode::OK)
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(updated["team"], "data");
    assert_eq!(updated["startsAt"], before["startsAt"]);
    assert_eq!(updated["comment"], "Active");
    let active_end = updated["endsAt"]
        .as_str()
        .unwrap()
        .parse::<chrono::DateTime<Utc>>()
        .unwrap();
    let duration = active_end - update_start;
    assert!(duration >= TimeDelta::hours(3) - TimeDelta::milliseconds(1));
    assert!(active_end <= Utc::now() + TimeDelta::hours(3));

    let updated = check(
        run(
            &url,
            &[
                "silence",
                "update",
                pending,
                "--duration",
                "4h",
                "--comment",
                "Changed",
                "--output",
                "json",
            ],
        ),
        0,
    );
    assert_eq!(json_output(&updated)["silenceID"], pending);
    assert!(updated.stderr.is_empty());
    let pending_record: Value = expect_status(get_silence(pending), StatusCode::OK)
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(pending_record["startsAt"], start);
    assert_eq!(
        pending_record["endsAt"],
        (now + TimeDelta::hours(5)).to_rfc3339_opts(SecondsFormat::Millis, true)
    );
    assert_eq!(pending_record["comment"], "Changed");

    let quiet = check(
        run(
            &url,
            &[
                "silence",
                "query",
                "--created-by",
                "sam",
                "--pending",
                "--quiet",
            ],
        ),
        0,
    );
    let ids: Vec<_> = stdout(&quiet).lines().collect();
    assert_eq!(ids, [active, pending]);
    let expired = check(
        run(
            &url,
            &[
                "silence", "expire", "bad-id", ids[0], "also-bad", ids[1], "--output", "json",
            ],
        ),
        1,
    );
    assert!(expired.stdout.is_empty());
    assert!(stderr(&expired).contains("bad-id:"));
    assert!(stderr(&expired).contains("also-bad:"));

    let listed = check(
        run(
            &url,
            &[
                "silence",
                "query",
                "--expired",
                "--created-by",
                "sam",
                "--quiet",
                "--output",
                "json",
            ],
        ),
        0,
    );
    let silences = json_output(&listed);
    assert_eq!(silences.as_array().unwrap().len(), 2);
    assert!(
        silences
            .as_array()
            .unwrap()
            .iter()
            .all(|silence| silence["status"]["state"] == "expired")
    );
    let result = check(run(&url, &["silence", "update", pending]), 1);
    assert!(stderr(&result).contains("Create a new silence"));
    assert!(result.stdout.is_empty());
    let success = check(run(&url, &["silence", "expire", other]), 0);
    assert!(success.stdout.is_empty());
    let empty = check(run(&url, &["silence", "query", "--output", "json"]), 0);
    assert_eq!(json_output(&empty), json!([]));
}

#[tokio::test]
async fn checks_all_files_and_tests_routes_offline_in_server_order() {
    let dir = tempfile::tempdir().unwrap();
    let valid = dir.path().join("valid.yml");
    let invalid = dir.path().join("invalid.yml");
    let warning = dir.path().join("warning.yml");
    write_offline(&valid);
    fs::write(
        &invalid,
        "route:\n  name: fallback\n  receiver: absent\n  routes:\n    - name: invalid\n",
    )
    .unwrap();
    fs::write(
        &warning,
        "teams_dir: teams\nroute: {name: fallback, repeat_interval: 1s}\n",
    )
    .unwrap();
    let checked = check(
        amtool()
            .args(["--url", "unusable", "--output", "json", "check-config"])
            .args([&invalid, &valid, &warning])
            .output()
            .unwrap(),
        1,
    );
    assert!(stdout(&checked).contains("3 route(s), 3 receiver(s), 1 inhibition rule(s)"));
    assert!(stdout(&checked).contains("warning.yml"));
    assert!(stderr(&checked).contains("invalid.yml:route.receiver"));
    assert!(stderr(&checked).contains("invalid.yml:route.routes"));
    assert!(stderr(&checked).contains("warning.yml: warning:"));
    let checked = check(
        amtool().arg("check-config").arg(&warning).output().unwrap(),
        0,
    );
    assert!(stderr(&checked).contains("shorter"));

    let (_server, url) = start_server().await;
    check(
        run(&url, &["alert", "add", "alertname=RoutingTest", "team=db"]),
        0,
    );
    let actual = json_output(&check(
        run(&url, &["alert", "query", "--output", "json"]),
        0,
    ));
    let routes = check(
        amtool()
            .args([
                "--url",
                "unusable",
                "config",
                "routes",
                "test",
                "--config-file",
            ])
            .arg(&valid)
            .args(["alertname=RoutingTest", "team=db"])
            .output()
            .unwrap(),
        0,
    );
    let actual_receivers: Vec<_> = actual[0]["receivers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|receiver| receiver["name"].as_str().unwrap())
        .collect();
    let lines: Vec<_> = stdout(&routes).lines().skip(1).collect();
    let test_receivers: Vec<_> = lines
        .iter()
        .map(|line| {
            line.split_whitespace()
                .nth(1)
                .unwrap()
                .split('"')
                .nth(1)
                .unwrap()
        })
        .collect();
    assert_eq!(test_receivers, actual_receivers);
    assert!(
        lines
            .iter()
            .all(|line| line.split_whitespace().next() == Some("data"))
    );
    let fallback = check(
        amtool()
            .args(["config", "routes", "test", "--config-file"])
            .arg(&valid)
            .arg("team=other")
            .output()
            .unwrap(),
        0,
    );
    assert_eq!(
        stdout(&fallback)
            .lines()
            .nth(1)
            .unwrap()
            .split_whitespace()
            .collect::<Vec<_>>(),
        [
            "(general)",
            r#"{"shared/fallback":"target"}"#,
            "fallback",
            "{}",
            "shared/fallback:{}",
            "shared/fallback"
        ]
    );
    assert!(stdout(&routes).contains("Group labels"));
    assert!(stdout(&routes).contains("Group key"));
    assert!(lines[1].contains(r#"team/data/audit:{}"#));
    assert_eq!(lines[0].split_whitespace().nth(2), Some("database"));
    assert_eq!(lines[1].split_whitespace().nth(2), Some("audit"));
    assert!(lines[0].ends_with("team/data/database"));
    assert!(lines[1].ends_with("team/data/audit"));
    check(
        amtool()
            .args(["config", "routes", "test", "--config-file"])
            .arg(&invalid)
            .arg("team=db")
            .output()
            .unwrap(),
        1,
    );
}

#[tokio::test]
async fn offline_predictions_match_the_live_dry_run_including_selector_errors() {
    let general = r#"
teams_dir: teams
route: {name: fallback, receivers: {shared/log: target}, group_by: [alertname]}
"#;
    let team = r#"
route:
  name: root
  routes:
    - name: high
      selector: 'int(labels.port) > 80'
      receivers: {shared/log: target}
      continue: true
      group_by: [cluster]
    - name: critical
      selector: 'labels.severity == "critical"'
      receivers: {shared/log: target}
"#;
    let mut server = Harness::new().await;
    server.write_config(general);
    for id in ["db", "ops"] {
        server.write_team(id, team);
    }
    let config = server.data_dir().with_file_name("alertmanager.yml");
    let offline = |format: &str, port: &str, severity: &str| {
        check(
            amtool()
                .args([
                    "--url",
                    "unusable",
                    "--output",
                    format,
                    "config",
                    "routes",
                    "test",
                    "--config-file",
                ])
                .arg(&config)
                .args([
                    "alertname=Down",
                    "cluster=east",
                    &format!("port={port}"),
                    &format!("severity={severity}"),
                ])
                .output()
                .unwrap(),
            0,
        )
    };
    // Exercise local formatting before starting any Alertmanager process.
    let table = offline("simple", "443", "critical");
    assert!(stdout(&table).contains(r#"{"cluster":"east"}"#));
    assert!(stdout(&table).contains(r#"team/db/high:{cluster="east"}"#));
    let errors = offline("simple", "invalid", "warning");
    assert!(stderr(&errors).contains("db/high"));
    assert!(stderr(&errors).contains("ops/high"));
    assert!(stdout(&errors).contains("(general)"));

    server.start().await;
    for (port, severity, groups, errors) in [
        ("443", "critical", 4, 0),
        ("80", "warning", 1, 0),
        ("invalid", "critical", 2, 2),
    ] {
        let local = json_output(&offline("json", port, severity));
        let input = json!([{"labels":{"alertname":"Down","cluster":"east","port":port,"severity":severity}}]);
        let live = expect_status(
            server.post("/api/v2/alerts/dry-run").json(&input),
            StatusCode::OK,
        )
        .await
        .json::<Value>()
        .await
        .unwrap();
        assert_eq!(local, live);
        assert_eq!(local[0]["groups"].as_array().unwrap().len(), groups);
        assert_eq!(local[0]["selectorErrors"].as_array().unwrap().len(), errors);
    }
}

#[test]
fn reports_usage_errors_and_shows_a_shell_quoted_example() {
    let example = check(
        amtool()
            .args(["silence", "add", "--help"])
            .output()
            .unwrap(),
        0,
    );
    assert!(stdout(&example).contains(
        r#"amtool silence add --team payments 'labels.cluster == "a" && labels.severity != "critical"' --comment "Upgrade" --duration 2h"#
    ));
    let help = check(amtool().arg("--help").output().unwrap(), 0);
    assert!(stdout(&help).contains("check-config"));
    for args in [
        &["alert", "add", "missing-equals"][..],
        &["alert", "add", "=empty-name"],
        &["alert", "add", "team=db", "--annotation", "bad"],
        &["alert", "add", "team=db", "--start", "yesterday"],
        &["silence", "expire"],
        &[
            "silence",
            "add",
            "--team",
            "data",
            "true",
            "--comment",
            "missing author",
        ],
        &[
            "silence",
            "add",
            "--team",
            "data",
            "true",
            "--comment",
            "Conflict",
            "--duration",
            "1h",
            "--end",
            "2099-01-01T00:00:00Z",
        ],
        &[
            "silence",
            "update",
            "id",
            "--duration",
            "1h",
            "--end",
            "2099-01-01T00:00:00Z",
        ],
    ] {
        let result = check(amtool().args(args).output().unwrap(), 2);
        assert!(result.stdout.is_empty());
        assert!(!result.stderr.is_empty());
        if args.contains(&"--duration") {
            assert!(stderr(&result).contains("--duration"));
            assert!(stderr(&result).contains("--end"));
        }
    }
}

async fn serve(router: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{address}")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resolves_server_url_in_order_and_preserves_base_paths() {
    let url = serve(
        Router::new()
            .route(
                "/proxy/api/v2/status",
                get(|| async { Json(json!({"source": "flag"})) }),
            )
            .route(
                "/env/api/v2/status",
                get(|| async { Json(json!({"source": "env"})) }),
            )
            .route(
                "/api/v2/status",
                get(|OriginalUri(uri): OriginalUri| async move {
                    Json(json!({"url": uri.to_string()}))
                }),
            ),
    )
    .await;
    for suffix in ["/proxy", "/proxy/"] {
        let result = check(
            amtool()
                .env("ALERTMANAGER_URL", format!("{url}/env"))
                .args([
                    "--url",
                    &format!("{url}{suffix}"),
                    "status",
                    "--output",
                    "json",
                ])
                .output()
                .unwrap(),
            0,
        );
        assert_eq!(json_output(&result)["source"], "flag");
    }
    let result = check(
        amtool()
            .env("ALERTMANAGER_URL", format!("{url}/env"))
            .args(["status", "--output", "json"])
            .output()
            .unwrap(),
        0,
    );
    assert_eq!(json_output(&result)["source"], "env");

    // Use a local proxy to observe the default without reserving port 9093.
    let result = check(
        amtool()
            .env("NO_PROXY", "")
            .env("no_proxy", "")
            .env("HTTP_PROXY", &url)
            .args(["status", "--output", "json"])
            .output()
            .unwrap(),
        0,
    );
    assert_eq!(
        json_output(&result)["url"],
        "http://localhost:9093/api/v2/status"
    );
}

#[tokio::test]
async fn reports_api_json_errors_as_unquoted_messages() {
    let (server, url) = start_server().await;
    let response = expect_status(
        server
            .get(harness::ALERTS)
            .query(&[("filter", r#"team="db""#)]),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let message: String = response.json().await.unwrap();
    let result = check(run(&url, &["alert", "query", r#"team="db""#]), 1);
    assert_eq!(stderr(&result).trim_end(), message);
    assert!(result.stdout.is_empty());

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let unavailable = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let result = check(run(&unavailable, &["--timeout", "1s", "status"]), 1);
    assert!(stderr(&result).contains("HTTP request failed"));
    assert!(result.stdout.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reports_non_json_and_timeouts_and_handles_closed_output() {
    let url = serve(
        Router::new()
            .route(
                "/fail/api/v2/status",
                get(|| async { (StatusCode::BAD_GATEWAY, "<html>Bad Gateway</html>") }),
            )
            .route("/non-json/api/v2/status", get(|| async { "not JSON" }))
            .route(
                "/slow/api/v2/status",
                get(|| async {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    Json(json!({}))
                }),
            )
            .route(
                "/api/v2/status",
                get(|| async { Json(json!({"config": {"original": "x".repeat(256 * 1024)}})) }),
            ),
    )
    .await;
    let result = check(run(&format!("{url}/fail"), &["status"]), 1);
    assert!(stderr(&result).contains("502"));
    assert!(!stderr(&result).contains("<html>"));
    let result = check(run(&format!("{url}/non-json"), &["status"]), 1);
    assert!(stderr(&result).contains("200"));
    let result = check(
        run(&format!("{url}/slow"), &["status", "--timeout", "25ms"]),
        1,
    );
    assert!(stderr(&result).contains("timed out"));

    let mut child = amtool()
        .args(["--url", &url, "status", "--output", "json"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    drop(child.stdout.take());
    let result = check(child.wait_with_output().unwrap(), 0);
    assert!(result.stderr.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn update_preserves_exact_start_and_id() {
    const START: &str = "2026-05-04T12:00:00.123456+09:00";
    let url = serve(
        Router::new()
            .route("/api/v2/silence/old-id", get(|| async {
                Json(json!({
                    "id": "old-id", "team": "data", "selector": "labels.team == 'db'", "startsAt": START,
                    "endsAt": "2099-01-01T00:00:00Z", "createdBy": "sam", "comment": "before",
                    "updatedAt": "2026-04-01T12:00:00Z", "status": {"state": "active"},
                }))
            }))
            .route("/api/v2/silences", post(|Json(request): Json<Value>| async move {
                let expected = json!({
                    "id": "old-id", "team": "data", "selector": "labels.team == 'db'", "startsAt": START,
                    "expectedUpdatedAt": "2026-04-01T12:00:00Z",
                    "endsAt": "2099-02-01T00:00:00+00:00", "createdBy": "sam", "comment": "after",
                });
                if request == expected {
                    (StatusCode::OK, Json(json!({"silenceID": "old-id"})))
                } else {
                    (StatusCode::BAD_REQUEST, Json(json!(format!("unexpected update: {request}"))))
                }
            })),
    ).await;
    let result = check(
        run(
            &url,
            &[
                "silence",
                "update",
                "old-id",
                "--end",
                "2099-02-01T00:00:00Z",
                "--comment",
                "after",
            ],
        ),
        0,
    );
    assert_eq!(stdout(&result), "old-id\n");
    assert!(result.stderr.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_fail_on_redirect_even_when_the_destination_returns_success() {
    let url = serve(
        Router::new()
            .route(
                "/api/v2/alerts",
                post(|| async {
                    (
                        StatusCode::MOVED_PERMANENTLY,
                        [(LOCATION, "/redirect-target")],
                    )
                }),
            )
            .route(
                "/api/v2/silences",
                post(|| async { (StatusCode::FOUND, [(LOCATION, "/redirect-target")]) }),
            )
            .route(
                "/api/v2/silence/id",
                delete(|| async { (StatusCode::SEE_OTHER, [(LOCATION, "/redirect-target")]) }),
            )
            .route(
                "/api/v2/status",
                get(|| async { (StatusCode::FOUND, [(LOCATION, "/redirect-target")]) }),
            )
            .route("/redirect-target", get(|| async { Json(json!([])) })),
    )
    .await;

    for (args, status) in [
        (&["alert", "add", "alertname=Redirected"][..], "301"),
        (
            &[
                "silence",
                "add",
                "--team",
                "data",
                r#"labels.team == "db""#,
                "--comment",
                "Redirected",
                "--author",
                "sam",
                "--output",
                "json",
            ],
            "302",
        ),
        (&["silence", "expire", "id"], "303"),
    ] {
        let result = check(run(&url, args), 1);
        assert!(result.stdout.is_empty());
        assert!(stderr(&result).contains(&format!("server returned HTTP {status}")));
    }

    let result = check(run(&url, &["status", "--output", "json"]), 0);
    assert_eq!(json_output(&result), json!([]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn silence_add_requires_an_id_before_printing_json() {
    let url =
        serve(Router::new().route("/api/v2/silences", post(|| async { Json(json!([])) }))).await;
    let result = check(
        run(
            &url,
            &[
                "silence",
                "add",
                "--team",
                "data",
                r#"labels.team == "db""#,
                "--comment",
                "Invalid response",
                "--author",
                "sam",
                "--output",
                "json",
            ],
        ),
        1,
    );
    assert!(result.stdout.is_empty());
    assert!(stderr(&result).contains("missing or invalid silenceID"));
}

#[test]
fn check_config_reports_every_invalid_file_with_stdout_closed() {
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("first-invalid.yml");
    let valid = dir.path().join("valid.yml");
    let last = dir.path().join("last-invalid.yml");
    write_offline(&valid);
    for path in [&first, &last] {
        fs::write(path, "route: {}\n").unwrap();
    }

    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let result = check(
        amtool()
            .arg("check-config")
            .args([&first, &valid, &last])
            .stdout(writer)
            .output()
            .unwrap(),
        1,
    );
    let errors = stderr(&result);
    assert!(errors.contains("first-invalid.yml:route.name"));
    assert!(errors.contains("last-invalid.yml:route.name"));
    assert!(!errors.contains("Broken pipe"));
}
