//! Independent Alertmanager HTTP sender and Kafka verifier for the kind cluster.
mod monitor;

use alertmanager::notification_event::Notification;
use axum::{Json, Router, routing::get};
use chrono::Utc;
use clap::Parser;
use confluent_kafka::{
    common::serialization::ByteArrayDeserializer,
    consumer::{Consumer, ConsumerConfig, KafkaConsumer},
};
use monitor::{Cycle, HOLD, Monitor, PERIOD, safe_route};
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
    if !safe_route(&preview) {
        return Err("Expected only canary/heartbeat. Submission blocked");
    }
    Ok(())
}

async fn submit(http: &reqwest::Client, url: &str, payload: &Value) -> Result<(), &'static str> {
    check_route(http, url, payload).await?;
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

async fn send(state: Shared, http: reqwest::Client, base: String) {
    let url = format!("{}/api/v2/alerts", base.trim_end_matches('/'));
    // Wait for the route and partition handoff on rollout. Bound the wait
    // so a broken consumer or route still produces failed checks.
    let startup = Instant::now() + Duration::from_secs(90);
    while Instant::now() < startup {
        let assigned = state.lock().unwrap().assigned;
        if assigned
            && check_route(&http, &url, &Cycle::new(Utc::now()).payload())
                .await
                .is_ok()
        {
            break;
        }
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
    loop {
        let start = Instant::now();
        let cycle = Cycle::new(Utc::now());
        let firing = cycle.payload();
        state.lock().unwrap().begin(cycle);
        match submit(&http, &url, &firing).await {
            Ok(()) => {
                sleep_until(start + Duration::from_secs(HOLD as u64)).await;
                let resolved = {
                    let mut monitor = state.lock().unwrap();
                    let cycle = monitor.cycles.front_mut().unwrap();
                    cycle.resolve_at = Some(Utc::now());
                    cycle.payload()
                };
                if let Err(reason) = submit(&http, &url, &resolved).await {
                    state.lock().unwrap().cycles[0].error = Some(reason);
                }
            }
            Err(reason) => state.lock().unwrap().cycles[0].error = Some(reason),
        }
        sleep_until(start + Duration::from_secs(PERIOD as u64)).await;
    }
}

async fn shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).expect("register SIGTERM");
        tokio::select! {
            _ = terminate.recv() => {},
            _ = tokio::signal::ctrl_c() => {},
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

async fn consume(state: Shared, brokers: String) -> Result<(), confluent_kafka::common::Error> {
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
    let result = async {
        let partitions = consumer.partitions_for(TOPIC).await?.len();
        consumer
            .subscribe_with_topics(vec![TOPIC.to_owned()])
            .await?;
        let stop = shutdown();
        tokio::pin!(stop);
        loop {
            let records = tokio::select! {
                _ = &mut stop => return Ok(()),
                records = consumer.poll(Duration::from_secs(1)) => records?,
            };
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
    }
    .await;
    // Release assignments on SIGTERM instead of waiting for session expiry.
    consumer.close().await?;
    result
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let state = Shared::default();
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let reader = state.clone();
    let mut kafka = tokio::spawn(async move {
        while let Err(error) = consume(reader.clone(), args.kafka_brokers.clone()).await {
            {
                let mut monitor = reader.lock().unwrap();
                monitor.assigned = false;
                monitor.kafka_error = true;
            }
            eprintln!("Kafka consumer failed: {error}");
            tokio::time::sleep(Duration::from_secs(5)).await;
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
    }
    Ok(())
}
