//! Only this module can contact upstream services. Tool handlers get a read handle.
use alertmanager::api::model::snapshot::{AlertRow, GENERATION_HEADER, GroupRow, IndexFields};
use chrono::{DateTime, Utc};
use reqwest::{Client, Url, redirect::Policy};
use serde_json::{Value, value::RawValue};
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::time::{Instant, sleep_until};
use uuid::Uuid;

const FETCH_TIMEOUT: Duration = Duration::from_secs(3);
const MIB: usize = 1024 * 1024;
const MAX_BYTES: usize = 2 * MIB;
const MAX_AGE: Duration = Duration::from_secs(120);

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Source {
    Alerts,
    Groups,
    Silences,
    Status,
    Teams,
    Routes,
    Receivers,
    Canary,
}

impl Source {
    const ALL: [Self; 8] = [
        Self::Alerts,
        Self::Groups,
        Self::Silences,
        Self::Status,
        Self::Teams,
        Self::Routes,
        Self::Receivers,
        Self::Canary,
    ];

    pub fn path(self) -> &'static str {
        match self {
            Self::Alerts => "alerts",
            Self::Groups => "alerts/groups",
            Self::Silences => "silences",
            Self::Status => "status",
            Self::Teams => "teams",
            Self::Routes => "routes",
            Self::Receivers => "receivers",
            Self::Canary => "canary",
        }
    }

    fn period(self) -> Duration {
        Duration::from_secs(match self {
            Self::Alerts | Self::Groups => 5,
            Self::Canary => 10,
            Self::Silences => 15,
            Self::Status => 30,
            Self::Teams | Self::Routes | Self::Receivers => 60,
        })
    }

    fn valid(self, data: &Value) -> bool {
        match self {
            Self::Status => data["versionInfo"].is_object() && data["config"].is_object(),
            Self::Canary => data["health"].is_string() && data["scenarios"].is_array(),
            _ => data.as_array().is_some_and(|items| {
                items.iter().all(|item| match self {
                    Self::Alerts => item["labels"].is_object(),
                    Self::Groups => item["alerts"].is_array() && item["node"].is_string(),
                    Self::Silences => item["id"].is_string(),
                    Self::Teams | Self::Routes => item.is_string(),
                    Self::Receivers => item["name"].is_string(),
                    _ => unreachable!(),
                })
            }),
        }
    }
}

// Keep the original JSON for high-cardinality sources. Expanding every
// alert into serde_json::Value would multiply retained memory and peak RSS
// during refresh, when readers may still hold the previous generation.
pub enum Data {
    Json(Value),
    Rows {
        rows: Vec<Box<RawValue>>,
        total: usize,
        generation: Option<Uuid>,
        index: HashMap<u64, IndexedAlert>,
    },
}

impl Data {
    pub fn json(&self) -> Result<&Value, &'static str> {
        match self {
            Self::Json(value) => Ok(value),
            _ => Err("Expected JSON snapshot"),
        }
    }
}

#[derive(Clone, Copy)]
pub struct IndexedAlert {
    pub position: usize,
    pub synthetic: bool,
    pub revision: Option<u64>,
}

type FetchError = Box<dyn std::error::Error + Send + Sync>;

async fn read_rows(
    mut response: reqwest::Response,
    source: Source,
    budget: usize,
) -> Result<Data, FetchError> {
    let generation = response
        .headers()
        .get(GENERATION_HEADER)
        .map(|h| h.to_str()?.parse::<Uuid>().map_err(FetchError::from))
        .transpose()?;
    let total = response
        .headers()
        .get("x-total-count")
        .ok_or("missing snapshot total")?
        .to_str()?
        .parse::<usize>()?;
    let mut rows = Vec::new();
    let mut index = HashMap::new();
    let mut line = Vec::new();
    let mut remaining = budget;
    while let Some(chunk) = response.chunk().await? {
        for part in chunk.split_inclusive(|&b| b == b'\n') {
            if part.len() > remaining {
                if rows.len() >= total {
                    return Err("invalid snapshot total".into());
                }
                return Ok(Data::Rows {
                    rows,
                    total,
                    index,
                    generation,
                });
            }
            remaining -= part.len();
            line.extend_from_slice(part);
            if !line.ends_with(b"\n") {
                continue;
            }
            let raw: Box<RawValue> = serde_json::from_slice(&line)?;
            let valid = if source == Source::Alerts {
                let alert: AlertRow<IndexFields<'_>> = serde_json::from_str(raw.get())?;
                let id = u64::from_str_radix(alert.fields.fingerprint, 16)?;
                alert.snapshot_revision.is_some() == generation.is_some()
                    && index
                        .insert(
                            id,
                            IndexedAlert {
                                position: rows.len(),
                                synthetic: alert.fields.labels.synthetic.as_deref() == Some("true"),
                                revision: alert.snapshot_revision,
                            },
                        )
                        .is_none()
            } else {
                let group: GroupRow = serde_json::from_str(raw.get())?;
                group.valid(generation)
            };
            if !valid || rows.len() >= total {
                return Err("invalid snapshot row".into());
            }
            rows.push(raw);
            line.clear();
        }
    }
    if !line.is_empty() || rows.len() != total {
        return Err("incomplete snapshot stream".into());
    }
    Ok(Data::Rows {
        rows,
        total,
        index,
        generation,
    })
}

#[derive(Clone)]
pub struct Snapshot {
    pub data: Arc<Data>,
    pub captured: DateTime<Utc>,
    started: Instant,
    pub stale: bool,
}

#[derive(Clone, Default)]
pub struct Cache(Arc<RwLock<HashMap<Source, Snapshot>>>);

impl Cache {
    pub fn get(&self, source: Source) -> Result<Snapshot, &'static str> {
        let mut snap = self
            .0
            .read()
            .unwrap()
            .get(&source)
            .cloned()
            .ok_or("Snapshot unavailable. Wait for the next scheduled refresh.")?;
        let age = snap.started.elapsed();
        if age >= MAX_AGE {
            return Err("Snapshot expired. Current results are unknown.");
        }
        snap.stale |= age > source.period() + FETCH_TIMEOUT;
        Ok(snap)
    }

    fn publish(&self, source: Source, snapshot: Option<Snapshot>) {
        let mut entries = self.0.write().unwrap();
        if let Some(snapshot) = snapshot {
            let previous = entries.insert(source, snapshot);
            drop(entries);
            drop(previous);
        } else if let Some(last) = entries.get_mut(&source) {
            last.stale = true;
        }
    }
}

struct Job {
    source: Source,
    url: Url,
    budget: usize,
    next: Instant,
    delay: Duration,
}

pub struct Poller {
    client: Client,
    cache: Cache,
    jobs: Vec<Job>,
}

impl Poller {
    pub fn new(
        cache: Cache,
        base: Url,
        canary: Option<Url>,
        alerts_mib: u32,
        groups_mib: u32,
    ) -> Result<Self, reqwest::Error> {
        let client = Client::builder()
            .timeout(FETCH_TIMEOUT)
            .redirect(Policy::none())
            .build()?;
        let mut jobs = vec![];
        for source in Source::ALL {
            let mut url = if source == Source::Canary {
                let Some(url) = canary.clone() else { continue };
                url
            } else {
                base.clone()
            };
            url.path_segments_mut()
                .expect("HTTP base URL")
                .pop_if_empty()
                .extend(["api", "v2"])
                .extend(source.path().split('/'));
            let budget = match source {
                Source::Alerts | Source::Groups => {
                    url.query_pairs_mut().append_pair("format", "ndjson");
                    if source == Source::Groups {
                        groups_mib as usize * MIB
                    } else {
                        alerts_mib as usize * MIB
                    }
                }
                _ => MAX_BYTES,
            };
            jobs.push(Job {
                budget,
                source,
                url,
                next: Instant::now(),
                delay: source.period(),
            });
        }
        Ok(Self {
            client,
            cache,
            jobs,
        })
    }

    async fn fetch(&self, job: &Job) -> Result<Snapshot, FetchError> {
        let captured = Utc::now();
        let started = Instant::now();
        let mut response = self.client.get(job.url.clone()).send().await?;
        if !response.status().is_success() {
            return Err(format!("HTTP {}", response.status()).into());
        }
        let data = if matches!(job.source, Source::Alerts | Source::Groups)
            && response
                .headers()
                .get("content-type")
                .is_some_and(|v| v == "application/x-ndjson")
        {
            read_rows(response, job.source, job.budget).await?
        } else {
            // Older upstream versions can still return small unpaged arrays.
            let mut bytes = Vec::new();
            while let Some(chunk) = response.chunk().await? {
                if bytes.len() + chunk.len() > MAX_BYTES {
                    return Err("snapshot exceeds 2 MiB".into());
                }
                bytes.extend_from_slice(&chunk);
            }
            let data: Value = serde_json::from_slice(&bytes)?;
            if !job.source.valid(&data) {
                return Err("unexpected snapshot shape".into());
            }
            Data::Json(data)
        };
        Ok(Snapshot {
            data: Arc::new(data),
            captured,
            started,
            stale: false,
        })
    }

    // One scheduler for all sources. Schedule from completion, skipping missed ticks.
    async fn tick(&mut self) {
        let (index, job) = self
            .jobs
            .iter()
            .enumerate()
            .min_by_key(|(_, job)| job.next)
            .unwrap();
        sleep_until(job.next).await;
        let result = self.fetch(job).await;
        let job = &mut self.jobs[index];
        if let Err(error) = &result {
            eprintln!("MCP snapshot {} failed: {error}", job.source.path());
            job.delay = (job.delay * 2).min(Duration::from_secs(60));
        } else {
            job.delay = job.source.period();
        }
        self.cache.publish(job.source, result.ok());
        job.next = Instant::now() + job.delay;
    }

    pub async fn run(mut self) {
        loop {
            self.tick().await;
        }
    }
}

#[cfg(test)]
mod tests;
