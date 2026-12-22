//! Read raw cAdvisor samples from the kind cluster's Prometheus. The load
//! generator and the OAuth proxy must not contribute to Alertmanager RSS.
use super::{Args, Result};
use chrono::{DateTime, Utc};
use reqwest::{Client, Url};
use serde::Deserialize;
use tokio::time::sleep;

const RSS: &str = r#"container_memory_rss{job="kubernetes-nodes-cadvisor",namespace="monitoring",pod="rust-alertmanager-0",container="alertmanager"}"#;
const MIB: f64 = 1024.0 * 1024.0;

#[derive(Deserialize)]
struct Response {
    data: Matrix,
}

#[derive(Deserialize)]
struct Matrix {
    result: Vec<Series>,
}

#[derive(Deserialize)]
struct Series {
    metric: Container,
    values: Vec<(f64, String)>,
}

#[derive(Deserialize)]
struct Container {
    id: String,
}

fn now() -> f64 {
    Utc::now().timestamp_millis() as f64 / 1000.0
}

async fn samples(client: &Client, endpoint: &Url, seconds: u64) -> Result<Series> {
    let response = client
        .get(endpoint.clone())
        .query(&[("query", format!("{RSS}[{seconds}s]"))])
        .send()
        .await?
        .error_for_status()?
        .json::<Response>()
        .await?;
    let mut series = response.data.result;
    if series.len() != 1 {
        return Err("expected RSS samples for one kind Alertmanager container. Check Prometheus and pod restarts".into());
    }
    let series = series.pop().unwrap();
    if !matches!(series.values.last(), Some((time, _)) if (now() - time).abs() <= 60.0) {
        return Err("missing or stale Alertmanager RSS sample".into());
    }
    Ok(series)
}

pub(super) struct Monitor {
    endpoint: Url,
    id: String,
    start: f64,
    baseline: u64,
}

impl Monitor {
    pub(super) async fn start(client: &Client, url: &Url) -> Result<Self> {
        let endpoint = url.join("api/v1/query")?;
        let series = samples(client, &endpoint, 60).await?;
        let baseline = series.values.last().unwrap().1.parse()?;
        println!(
            "Baseline Alertmanager RSS  {:.1} MiB",
            baseline as f64 / MIB
        );
        Ok(Self {
            endpoint,
            id: series.metric.id,
            start: now(),
            baseline,
        })
    }

    pub(super) async fn finish(
        self,
        client: &Client,
        args: &Args,
        filter: &str,
        end: DateTime<Utc>,
    ) -> Result<()> {
        println!(
            "Last batch expires at {end}. Waiting another {:?} for cleanup.",
            args.settle
        );
        sleep((end - Utc::now()).to_std().unwrap_or_default()).await;
        sleep(args.settle).await;

        // Check only after expiry so a full alert response cannot distort the peak.
        let remaining = client
            .get(args.url.join("api/v2/alerts")?)
            .query(&[("filter", filter)])
            .send()
            .await?
            .error_for_status()?
            .json::<Vec<serde::de::IgnoredAny>>()
            .await?;
        if !remaining.is_empty() {
            return Err(
                format!("{} alerts from this run are still firing", remaining.len()).into(),
            );
        }

        let seconds = (now() - self.start).ceil() as u64 + 1;
        let series = samples(client, &self.endpoint, seconds).await?;
        if series.metric.id != self.id {
            return Err("Alertmanager restarted during recovery".into());
        }
        let expiry = end.timestamp_millis() as f64 / 1000.0;
        let mut peak = 0;
        let mut firing = None;
        let mut settled = None;
        for (time, value) in series.values {
            if time < self.start {
                continue;
            }
            let bytes = value.parse::<u64>()?;
            peak = peak.max(bytes);
            if time < expiry {
                firing = Some(bytes);
            } else {
                settled = Some(bytes);
            }
        }
        let firing = firing.ok_or("no samples during the workload. Increase --ttl")?;
        let settled = settled.ok_or("no samples after expiry. Increase --settle")?;
        println!("Verified zero firing alerts for this run");
        println!(
            "Alertmanager RSS (MiB)  baseline {:.1}  sampled peak {:.1}  before final expiry {:.1}  settled {:.1}  change from baseline {:+.1}",
            self.baseline as f64 / MIB,
            peak as f64 / MIB,
            firing as f64 / MIB,
            settled as f64 / MIB,
            (settled as f64 - self.baseline as f64) / MIB
        );
        Ok(())
    }
}
