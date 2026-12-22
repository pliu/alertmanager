//! Independent Alertmanager HTTP sender and Kafka verifier for the kind cluster.
mod monitor;
mod scenario;
#[path = "../support/shutdown.rs"]
mod shutdown;

use alertmanager::notification_event::Notification;
use axum::{Json, Router, routing::get};
use chrono::Utc;
use clap::Parser;
use confluent_kafka::{
    common::serialization::ByteArrayDeserializer,
    consumer::{Consumer, ConsumerConfig, KafkaConsumer},
};
use monitor::Monitor;
use scenario::{ALL, HOLD, Phase, Probe, Scenario};
use serde_json::Value;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::{Instant, sleep_until};

#[derive(Parser)]
struct Args {
    #[arg(long)]
    alertmanager_url: String,
    #[arg(long)]
    kafka_brokers: String,
}

type Shared = Arc<Mutex<Monitor>>;
const TOPIC: &str = "alertmanager.notifications";

async fn check_route(
    http: &reqwest::Client,
    url: &str,
    probe: Probe,
    payload: &Value,
) -> Result<(), &'static str> {
    let preview = http
        .post(format!("{url}/dry-run"))
        .json(payload)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|_| "Route preview failed")?
        .json::<Value>()
        .await
        .map_err(|_| "Invalid route preview")?;
    if !probe.safe_route(&preview, payload.as_array().unwrap().len()) {
        return Err("Unexpected routes or selector errors. Submission blocked");
    }
    Ok(())
}

async fn submit(
    http: &reqwest::Client,
    url: &str,
    probe: Probe,
    payload: &Value,
) -> Result<(), &'static str> {
    check_route(http, url, probe, payload).await?;
    let response = http
        .post(url)
        .json(payload)
        .send()
        .await
        .map_err(|_| "Could not reach Alertmanager")?;
    if !response.status().is_success() {
        return Err("Alertmanager rejected the submission");
    }
    Ok(())
}

async fn run(state: &Shared, http: &reqwest::Client, url: &str, scenario: Scenario) {
    let startup = Instant::now() + Duration::from_secs(90);
    while Instant::now() < startup {
        let assigned = state.lock().unwrap().assigned;
        let probe = Probe::new(scenario, Utc::now());
        if assigned
            && check_route(http, url, probe, &probe.payload(Phase::Firing, probe.start))
                .await
                .is_ok()
        {
            break;
        }
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
    loop {
        let start = Instant::now();
        let at = |seconds: i64| sleep_until(start + Duration::from_secs(seconds as u64));
        let probe = Probe::new(scenario, Utc::now());
        state.lock().unwrap().history(scenario).begin(probe);
        let firing = probe.payload(Phase::Firing, probe.start);
        let fail = |reason| {
            state.lock().unwrap().history(scenario).cycles[0]
                .error
                .get_or_insert(reason);
        };
        if let Err(reason) = submit(http, url, probe, &firing).await {
            fail(reason);
            at(scenario.period()).await;
            continue;
        }
        // Keep sending scheduled resolutions even if an intermediate check fails.
        if scenario == Scenario::Deduplication {
            for delay in [15, 30] {
                at(delay).await;
                if delay == 30
                    && !state.lock().unwrap().history(scenario).cycles[0].received_firing()
                {
                    fail("No firing record before the final refresh");
                }
                match submit(http, url, probe, &firing).await {
                    Ok(()) => state.lock().unwrap().history(scenario).cycles[0].refreshes += 1,
                    Err(reason) => fail(reason),
                }
            }
        }
        for (index, &phase) in scenario.phases().iter().enumerate().skip(1) {
            at(HOLD * index as i64).await;
            let now = Utc::now();
            state.lock().unwrap().history(scenario).cycles[0].sent(phase, now);
            if let Err(reason) = submit(http, url, probe, &probe.payload(phase, now)).await {
                fail(reason);
            }
        }
        at(scenario.period()).await;
    }
}

async fn send(state: Shared, http: reqwest::Client, base: String) {
    let url = format!("{}/api/v2/alerts", base.trim_end_matches('/'));
    futures_util::future::join_all(ALL.map(|scenario| run(&state, &http, &url, scenario))).await;
}

async fn consume(
    state: Shared,
    brokers: String,
    stop: &mut tokio::sync::watch::Receiver<()>,
) -> Result<(), confluent_kafka::common::Error> {
    let properties = [
        ("bootstrap.servers", brokers.as_str()),
        ("group.id", "alertmanager-canary"),
        ("group.protocol", "consumer"),
        ("auto.offset.reset", "earliest"),
        ("allow.auto.create.topics", "false"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect();
    let mut consumer: KafkaConsumer<Vec<u8>, Vec<u8>> = KafkaConsumer::new(
        ConsumerConfig::new(&properties)?,
        ByteArrayDeserializer::new(),
        ByteArrayDeserializer::new(),
    )?;
    let read = async {
        let partitions = consumer.partitions_for(TOPIC).await?.len();
        consumer
            .subscribe_with_topics(vec![TOPIC.to_owned()])
            .await?;
        loop {
            let records = consumer.poll(Duration::from_secs(1)).await?;
            let mut monitor = state.lock().unwrap();
            monitor.kafka_error = false;
            monitor.assigned = partitions > 0 && consumer.assignment().len() == partitions;
            for record in records {
                let Some(bytes) = record.value() else {
                    continue;
                };
                if let Ok(event) = serde_json::from_slice::<Notification>(bytes) {
                    monitor.record(record.key().map(Vec::as_slice), &event, Utc::now());
                }
            }
        }
    };
    let result = tokio::select! {
        _ = stop.changed() => Ok(()),
        result = read => result,
    };
    // Release assignments on SIGTERM instead of waiting for session expiry.
    consumer.close().await?;
    result
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let shutdown = shutdown::listen();
    let state = Shared::default();
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    // Closing this channel interrupts discovery, polling and reconnect delays.
    let (stop, mut stopped) = tokio::sync::watch::channel(());
    let reader = state.clone();
    let mut kafka = tokio::spawn(async move {
        while let Err(error) =
            consume(reader.clone(), args.kafka_brokers.clone(), &mut stopped).await
        {
            {
                let mut monitor = reader.lock().unwrap();
                monitor.assigned = false;
                monitor.kafka_error = true;
            }
            eprintln!("Kafka consumer failed: {error}");
            tokio::select! {
                _ = stopped.changed() => break,
                _ = tokio::time::sleep(Duration::from_secs(5)) => {}
            }
        }
    });
    let mut sender = tokio::spawn(send(state.clone(), http, args.alertmanager_url));
    let metrics = state.clone();
    let app = Router::new()
        .route(
            "/metrics",
            get(move || async move { metrics.lock().unwrap().metrics(Utc::now()) }),
        )
        .route(
            "/alertmanager/api/v2/canary",
            get(move || async move { Json(state.lock().unwrap().snapshot(Utc::now())) }),
        );
    let listener = tokio::net::TcpListener::bind("0.0.0.0:9095").await?;
    tokio::select! {
        result = axum::serve(listener,app) => result?,
        result = &mut kafka => result?,
        result = &mut sender => result?,
        _ = shutdown => {
            sender.abort();
            drop(stop);
            match tokio::time::timeout(Duration::from_secs(2), &mut kafka).await {
                Ok(result) => result?,
                Err(_) => kafka.abort(),
            }
        }
    }
    Ok(())
}
