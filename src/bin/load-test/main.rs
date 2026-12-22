//! A finite, batched workload for the example Alertmanager routing trees.
mod recovery;

use std::collections::{BTreeMap, HashSet};
use std::process::ExitCode;
use std::time::Duration;

use alertmanager::api::model::AlertRequest;
use alertmanager::time::parse_duration;
use chrono::{DateTime, TimeDelta, Utc};
use clap::Parser;
use reqwest::{Client, StatusCode, Url, redirect::Policy};
use serde::Deserialize;
use tokio::time::{Instant, sleep, sleep_until};
use uuid::Uuid;

type Result<T, E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

#[derive(Parser)]
#[command(about = "Preview a synthetic alert workload, or send it to a development Alertmanager")]
struct Args {
    /// Alertmanager base URL, including any path prefix.
    #[arg(long, default_value = "http://127.0.0.1:9093", value_parser = base_url)]
    url: Url,
    /// Ingest real alerts and allow notifications. By default only preview routes.
    #[arg(long)]
    send: bool,
    /// Number of distinct alerts.
    #[arg(long, default_value_t = 100_000, value_parser = clap::value_parser!(u32).range(1..))]
    count: u32,
    /// Number of clusters to spread the five alert names across.
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u32).range(1..))]
    clusters: u32,
    /// Target this many groups with the example routes (multiple of four, up to count).
    #[arg(long, conflicts_with = "clusters")]
    groups: Option<u32>,
    /// Alerts per request, up to 1000.
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..=1000))]
    batch_size: u32,
    /// Pause between batches (100ms for one round, zero for repeated rounds).
    #[arg(long, value_parser = parse_duration)]
    interval: Option<Duration>,
    /// Total passes over the same fingerprints, including the initial submission.
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
    rounds: u32,
    /// Time between the starts of consecutive rounds.
    #[arg(long, default_value = "30s", value_parser = parse_duration)]
    refresh_interval: Duration,
    /// Measure kind Alertmanager RSS before, during and after expiry using Prometheus.
    #[arg(long, requires = "send", value_name = "PROMETHEUS_URL", value_parser = base_url)]
    recovery: Option<Url>,
    /// Allow this long for cleanup after the final batch expires.
    #[arg(long, requires = "recovery", default_value = "6m", value_parser = parse_duration)]
    settle: Duration,
    /// Time each batch stays firing, measured from submission (up to 24h).
    #[arg(long, default_value = "15m", value_parser = lifetime)]
    ttl: TimeDelta,
    /// Reuse a run UUID to reproduce the same labels. Defaults to a new UUID.
    #[arg(long)]
    run_id: Option<Uuid>,
}

fn base_url(text: &str) -> Result<Url, &'static str> {
    let mut url = alertmanager::parse_http_url(text)
        .filter(|u| u.username().is_empty() && u.password().is_none())
        .ok_or("expected an HTTP or HTTPS URL without credentials")?;
    url.set_query(None);
    url.set_fragment(None);
    url.path_segments_mut().unwrap().pop_if_empty().push("");
    Ok(url)
}

fn lifetime(text: &str) -> Result<TimeDelta, String> {
    let duration = parse_duration(text).map_err(|e| e.to_string())?;
    if duration.is_zero() || duration > Duration::from_hours(24) {
        return Err("expected a positive duration up to 24h".into());
    }
    TimeDelta::from_std(duration).map_err(|e| e.to_string())
}

const CASES: [(&str, &str); 4] = [
    ("checkout", "warning"),
    ("checkout", "critical"),
    ("search", "critical"),
    ("search", "warning"),
];
const NAMES: [&str; 5] = [
    "HighRequestLatency",
    "HighErrorRate",
    "InstanceDown",
    "QueueBacklog",
    "MemoryPressure",
];

fn alert(index: u32, keys: usize, run: &str, end: DateTime<Utc>) -> AlertRequest<DateTime<Utc>> {
    // Each quartet shares the example group_by labels. Once all keys have
    // been visited, new instances enlarge those groups across batch boundaries.
    let (service, severity) = CASES[index as usize % CASES.len()];
    let key = index as usize / CASES.len() % keys;
    let name = NAMES[key % NAMES.len()];
    let cluster = key / NAMES.len() + 1;
    let instance = format!("{service}-{:06}", index + 1);
    AlertRequest {
        labels: BTreeMap::from([
            ("alertname".into(), name.into()),
            ("cluster".into(), format!("load-{}-{cluster}", &run[..8])),
            ("instance".into(), instance.clone()),
            ("service".into(), service.into()),
            ("severity".into(), severity.into()),
            ("synthetic".into(), "true".into()),
            ("load_test".into(), run.into()),
        ]),
        annotations: BTreeMap::from([(
            "summary".into(),
            format!("Load test · {name} on {instance}"),
        )]),
        generator_url: String::new(),
        starts_at: None,
        ends_at: Some(end),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Preview {
    groups: Vec<Destination>,
    selector_errors: Vec<serde_json::Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Destination {
    team: Option<String>,
    node: String,
    group_key: String,
}

#[derive(Default)]
struct RouteStats {
    alerts: u64,
    groups: HashSet<String>,
}

struct Workload {
    args: Args,
    keys: usize,
    interval: Duration,
}

impl Workload {
    fn new(args: Args) -> Result<Self, String> {
        let keys = match args.groups {
            Some(n) if n > 0 && n.is_multiple_of(4) && n <= args.count => n as usize / 4,
            Some(_) => {
                return Err("--groups must be a positive multiple of four up to --count".into());
            }
            None => (args.clusters as usize).saturating_mul(NAMES.len()),
        };
        let interval = args.interval.unwrap_or(if args.rounds > 1 {
            Duration::ZERO
        } else {
            Duration::from_millis(100)
        });
        let pauses = args.count.div_ceil(args.batch_size) - 1;
        let minimum = interval.saturating_mul(pauses);
        if args.rounds > 1 {
            if minimum >= args.refresh_interval {
                return Err("batch pauses must fit inside --refresh-interval".into());
            }
            if args.refresh_interval >= args.ttl.to_std().unwrap() {
                return Err("--ttl must exceed --refresh-interval".into());
            }
        }
        if args.recovery.is_some() && minimum >= args.ttl.to_std().unwrap() {
            return Err("batch pauses must fit inside --ttl for memory recovery".into());
        }
        Ok(Self {
            args,
            keys,
            interval,
        })
    }
}

async fn run(workload: Workload) -> Result<()> {
    let args = &workload.args;
    let run = args.run_id.unwrap_or_else(Uuid::new_v4).to_string();
    let client = Client::builder()
        .redirect(Policy::none())
        .timeout(Duration::from_secs(30))
        .build()?;
    let endpoint = args.url.join(if args.send {
        "api/v2/alerts"
    } else {
        "api/v2/alerts/dry-run"
    })?;
    let mode = if args.send { "Live" } else { "Preview" };
    println!("{mode} run {run} at {endpoint}");
    let filter = format!(r#"labels.load_test == "{run}""#);
    if args.send {
        let mut ui = args.url.clone();
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("synthetic", "true")
            .append_pair("filter", &filter)
            .finish();
        ui.set_fragment(Some(&format!("/alerts?{query}")));
        println!("View alerts at {ui}");
    }

    let monitor = match &args.recovery {
        Some(url) => Some(recovery::Monitor::start(&client, url).await?),
        None => None,
    };
    let mut last_end = Utc::now();
    for pass in 1..=args.rounds {
        if args.rounds > 1 {
            println!("Round {pass}/{}", args.rounds);
        }
        let start = Instant::now();
        last_end = round(&workload, &client, &endpoint, &run, mode).await?;
        if pass < args.rounds {
            let next = start + args.refresh_interval;
            if Instant::now() >= next {
                return Err(
                    "round exceeded --refresh-interval, stopping without overlapping requests"
                        .into(),
                );
            }
            sleep_until(next).await;
        }
    }
    if !args.send {
        println!("No alerts ingested. To send these labels, add --send --run-id {run}");
    }
    if let Some(monitor) = monitor {
        monitor.finish(&client, args, &filter, last_end).await?;
    }
    Ok(())
}

async fn round(
    workload: &Workload,
    client: &Client,
    endpoint: &Url,
    run: &str,
    mode: &str,
) -> Result<DateTime<Utc>> {
    let args = &workload.args;
    let mut routes = BTreeMap::<String, RouteStats>::new();
    let mut end = Utc::now();
    let start = Instant::now();
    let mut last_progress = start;
    let mut sent = 0;
    let mut request_time = Duration::ZERO;
    let mut slowest = Duration::ZERO;
    while sent < args.count {
        if sent > 0 && !workload.interval.is_zero() {
            sleep(workload.interval).await;
        }
        let stop = sent.saturating_add(args.batch_size).min(args.count);
        end = Utc::now() + args.ttl;
        let batch: Vec<_> = (sent..stop)
            .map(|i| alert(i, workload.keys, run, end))
            .collect();
        let request = client.post(endpoint.clone()).json(&batch);
        let before = Instant::now();
        let response = request
            .send()
            .await
            .map_err(|e| format!("request failed after {sent} alerts: {e}"))?;
        if response.status() != StatusCode::OK {
            let status = response.status();
            let detail = response.json::<String>().await.unwrap_or_default();
            return Err(
                format!("alerts {}–{stop} returned HTTP {status} {detail}", sent + 1).into(),
            );
        }
        let body = response.bytes().await?;
        let latency = before.elapsed();
        request_time += latency;
        slowest = slowest.max(latency);
        if args.send {
            if !body.is_empty() {
                return Err("unexpected response body from alert ingestion, check --url".into());
            }
        } else {
            let previews: Vec<Preview> = serde_json::from_slice(&body)?;
            if previews.len() != batch.len() {
                return Err("unexpected preview count".into());
            }
            for preview in previews {
                if let Some(error) = preview.selector_errors.first() {
                    return Err(format!("route selector failed: {error}").into());
                }
                for group in preview.groups {
                    let team = group.team.as_deref().unwrap_or("shared");
                    let stats = routes.entry(format!("{team}/{}", group.node)).or_default();
                    stats.alerts += 1;
                    stats.groups.insert(group.group_key);
                }
            }
        }
        sent = stop;
        if sent < args.count && last_progress.elapsed() >= Duration::from_secs(5) {
            eprintln!("{mode}  {sent}/{} alerts", args.count);
            last_progress = Instant::now();
        }
    }
    let elapsed = start.elapsed().as_secs_f64();
    let requests = sent.div_ceil(args.batch_size);
    println!(
        "{sent} alerts in {requests} requests over {elapsed:.3}s ({:.1} alerts/s)",
        f64::from(sent) / elapsed
    );
    println!(
        "HTTP latency  mean {:.2?}  max {slowest:.2?}",
        request_time / requests
    );
    if !args.send {
        let groups: usize = routes.values().map(|stats| stats.groups.len()).sum();
        println!("Predicted {groups} groups across {} routes", routes.len());
        for (node, stats) in routes {
            println!(
                "{node}  {} alerts  {} groups",
                stats.alerts,
                stats.groups.len()
            );
        }
        if let Some(expected) = args.groups
            && groups != expected as usize
        {
            return Err(format!(
                "expected {expected} groups, preview returned {groups}. Check the active routes"
            )
            .into());
        }
    }
    Ok(end)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let workload = match Workload::new(Args::parse()) {
        Ok(workload) => workload,
        Err(error) => {
            eprintln!("load-test: {error}");
            return ExitCode::from(2);
        }
    };
    match run(workload).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("load-test: {error}");
            ExitCode::FAILURE
        }
    }
}
