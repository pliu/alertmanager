//! Publish the same immutable JSON snapshot on every outbox attempt.
use super::{Notification, NotificationQueue, PublishError};
use async_trait::async_trait;
use confluent_kafka::{
    common::{
        Error,
        serialization::{ByteArraySerializer, StringSerializer},
    },
    producer::{KafkaProducer, Producer, ProducerConfig, ProducerRecord},
};
use std::{sync::Arc, time::Duration};
use tokio::sync::OnceCell;

const REQUEST_BYTES: usize = 16 * 1024 * 1024;
// Leave room for the topic, request header, batch and record metadata.
const FRAMING_ALLOWANCE: usize = 1024;

type Client = KafkaProducer<String, Vec<u8>>;

pub struct KafkaQueue {
    brokers: String,
    topic: String,
    producer: OnceCell<Client>,
}

impl KafkaQueue {
    pub fn new(brokers: String, topic: String) -> Self {
        Self {
            brokers,
            topic,
            producer: OnceCell::new(),
        }
    }

    async fn connect(&self) -> Result<Client, PublishError> {
        // The constructor resolves bootstrap DNS synchronously. A headless
        // service may have no address until the first broker is ready.
        let brokers = self.brokers.clone();
        tokio::task::spawn_blocking(move || build_client(&brokers))
            .await
            .map_err(|error| {
                tracing::error!(%error, "Kafka initialization task failed");
                PublishError::Unavailable
            })?
            .map_err(|error| {
                tracing::warn!(%error, "Kafka initialization failed");
                PublishError::Unavailable
            })
    }

    /// The publisher has already drained or left unacknowledged work in redb.
    pub async fn close(&self) -> Result<(), Error> {
        if let Some(producer) = self.producer.get() {
            producer.close_with_timeout(Duration::ZERO).await?;
        }
        Ok(())
    }
}

fn build_client(brokers: &str) -> Result<Client, Error> {
    let max_request = REQUEST_BYTES.to_string();
    let properties = [
        ("bootstrap.servers", brokers),
        ("client.id", "alertmanager"),
        ("enable.idempotence", "true"),
        ("acks", "all"),
        // Preserve the existing CRC32 mapping for nonempty group keys.
        (
            "partitioner.type",
            ProducerConfig::CONSISTENT_RANDOM_PARTITIONER,
        ),
        // Metadata/buffer wait plus delivery fit the 30s publisher deadline.
        ("max.block.ms", "5000"),
        ("request.timeout.ms", "10000"),
        ("delivery.timeout.ms", "20000"),
        ("max.request.size", max_request.as_str()),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), value.to_owned()))
    .collect();
    Client::new(
        ProducerConfig::new(&properties)?,
        StringSerializer::new(),
        ByteArraySerializer::new(),
    )
}

#[async_trait]
impl NotificationQueue for KafkaQueue {
    fn record_budget(&self) -> Option<usize> {
        Some(REQUEST_BYTES - FRAMING_ALLOWANCE)
    }

    async fn publish(&self, event: Arc<Notification>) -> Result<(), PublishError> {
        let producer = self.producer.get_or_try_init(|| self.connect()).await?;
        deliver(producer, &self.topic, &event).await
    }
}

async fn deliver(
    producer: &impl Producer<String, Vec<u8>>,
    topic: &str,
    event: &Notification,
) -> Result<(), PublishError> {
    let payload = serde_json::to_vec(event).map_err(|_| PublishError::Rejected)?;
    let payload_bytes = payload.len();
    let record = ProducerRecord::with_key(
        topic.to_owned(),
        Some(event.group_key.clone()),
        Some(payload),
    );
    let failed = |error: Error| {
        tracing::warn!(
            %error, epoch = %event.id.epoch, sequence = event.id.sequence,
            team = event.team.as_deref().unwrap_or(crate::team::Scope::Shared.name()),
            node = %event.node, payload_bytes, key_bytes = event.group_key.len(),
            "Kafka delivery failed"
        );
        match error {
            Error::ProducerBufferExhausted(_) => PublishError::Full,
            Error::RecordTooLarge(_) | Error::RecordBatchTooLarge(_) => PublishError::TooLarge,
            _ => PublishError::Unknown,
        }
    };
    // send() only queues the record. The second await is the broker acknowledgement.
    let delivery = producer.send(record).await.map_err(failed)?;
    delivery.get().await.map_err(failed)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queue::Status;
    use confluent_kafka::{
        common::errors::{RecordBatchTooLargeError, RecordTooLargeError},
        producer::MockProducer,
    };

    #[tokio::test]
    async fn delivery_requires_broker_ack_and_retries_the_identical_record() {
        let producer = MockProducer::with_auto_complete(false);
        let event = Notification {
            version: Notification::VERSION,
            firing_count: 0,
            resolved_count: 0,
            truncated_alerts: 0,
            id: crate::queue::NotificationId {
                epoch: uuid::Uuid::new_v4(),
                sequence: 1,
            },
            created_at: chrono::Utc::now(),
            group_key: "team/payments/checkout:{}".into(),
            team: Some("payments".into()),
            node: "checkout".into(),
            status: Status::Firing,
            receivers: Default::default(),
            group_labels: Default::default(),
            common_labels: Default::default(),
            common_annotations: Default::default(),
            external_url: "http://localhost".into(),
            alerts: vec![],
        };
        for error in [
            Error::RecordTooLarge(RecordTooLargeError::new("record too large")),
            Error::RecordBatchTooLarge(RecordBatchTooLargeError::new("batch too large")),
        ] {
            let mut attempt = std::pin::pin!(deliver(&producer, "notifications", &event));
            assert!(futures_util::poll!(&mut attempt).is_pending());
            assert!(producer.error_next(error));
            assert_eq!(attempt.await, Err(PublishError::TooLarge));
        }
        let mut retry = std::pin::pin!(deliver(&producer, "notifications", &event));
        assert!(futures_util::poll!(&mut retry).is_pending());
        assert!(producer.complete_next());
        retry.await.unwrap();
        let records = producer.history();
        assert_eq!(records.len(), 3);
        for record in records {
            assert_eq!(record.topic(), "notifications");
            assert_eq!(record.key(), Some(&event.group_key));
            assert_eq!(
                record.value().unwrap(),
                &serde_json::to_vec(&event).unwrap()
            );
        }
    }
}
