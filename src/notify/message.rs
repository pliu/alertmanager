use std::{collections::BTreeMap, sync::Arc};

use chrono::{DateTime, Utc};
use serde::{Serialize, Serializer};

use crate::{
    alerts::{Alert, LabelSet},
    dispatch::Flush,
    time::rfc3339_millis,
};

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookMessage<'a> {
    version: &'static str,
    group_key: &'a str,
    truncated_alerts: usize,
    status: Status,
    receiver: &'a str,
    group_labels: &'a BTreeMap<String, String>,
    common_labels: BTreeMap<String, String>,
    common_annotations: BTreeMap<String, String>,
    #[serde(rename = "externalURL")]
    external_url: &'a str,
    alerts: Vec<WebhookAlert<'a>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
enum Status {
    Firing,
    Resolved,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WebhookAlert<'a> {
    status: Status,
    labels: &'a LabelSet,
    annotations: &'a BTreeMap<String, String>,
    #[serde(serialize_with = "rfc3339_millis::serialize")]
    starts_at: DateTime<Utc>,
    #[serde(serialize_with = "serialize_end")]
    ends_at: Option<DateTime<Utc>>,
    #[serde(rename = "generatorURL")]
    generator_url: &'a str,
    fingerprint: String,
}

impl<'a> WebhookMessage<'a> {
    /// Builds the version 4 payload from the alerts selected for this webhook.
    /// A limit of zero includes every selected alert.
    pub fn new(
        flush: &'a Flush,
        alerts: &'a [Arc<Alert>],
        external_url: &'a str,
        max_alerts: usize,
    ) -> Self {
        let mut ordered: Vec<_> = alerts
            .iter()
            .map(|alert| {
                let status = if alert.is_firing(flush.now) {
                    Status::Firing
                } else {
                    Status::Resolved
                };
                (status, alert)
            })
            .collect();
        ordered.sort_by_key(|(_, alert)| (alert.starts_at, alert.labels.fingerprint()));
        let truncated_alerts = if max_alerts == 0 {
            0
        } else {
            ordered.len().saturating_sub(max_alerts)
        };
        ordered.truncate(ordered.len() - truncated_alerts);

        let status = if ordered.iter().any(|(status, _)| *status == Status::Firing) {
            Status::Firing
        } else {
            Status::Resolved
        };
        let mut common_labels = BTreeMap::new();
        let mut common_annotations = BTreeMap::new();
        if let Some(((_, first), rest)) = ordered.split_first() {
            common_labels = first.labels.as_map().clone();
            common_annotations = first.annotations.clone();
            for (_, alert) in rest {
                common_labels.retain(|name, value| alert.labels.as_map().get(name) == Some(value));
                common_annotations.retain(|name, value| alert.annotations.get(name) == Some(value));
            }
        }

        Self {
            version: "4",
            group_key: &flush.group_key,
            truncated_alerts,
            status,
            receiver: &flush.route.receiver,
            group_labels: &flush.group_labels,
            common_labels,
            common_annotations,
            external_url,
            alerts: ordered
                .into_iter()
                .map(|(status, alert)| WebhookAlert {
                    status,
                    labels: &alert.labels,
                    annotations: &alert.annotations,
                    starts_at: alert.starts_at,
                    ends_at: (status == Status::Resolved).then_some(alert.ends_at),
                    generator_url: &alert.generator_url,
                    fingerprint: alert.labels.fingerprint().to_string(),
                })
                .collect(),
        }
    }
}

fn serialize_end<S: Serializer>(
    end: &Option<DateTime<Utc>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match end {
        Some(end) => rfc3339_millis::serialize(end, serializer),
        None => serializer.serialize_str("0001-01-01T00:00:00Z"),
    }
}
