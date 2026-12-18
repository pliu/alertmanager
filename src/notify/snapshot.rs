use std::{collections::BTreeMap, sync::Arc};

use crate::{
    alerts::Alert,
    dispatch::Flush,
    notification_event::{Notification, NotificationAlert, Status},
};

impl Notification {
    pub(crate) fn snapshot(flush: &Flush, alerts: &[Arc<Alert>], external_url: &str) -> Self {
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
            version: 1,
            id: uuid::Uuid::new_v4(),
            created_at: flush.now,
            team: flush.route.team.as_ref().map(ToString::to_string),
            node: flush.route.name.clone(),
            group_key: flush.group_key.clone(),
            status,
            receivers: flush.route.receivers.clone(),
            group_labels: flush.group_labels.clone(),
            common_labels,
            common_annotations,
            external_url: external_url.to_owned(),
            alerts: ordered
                .into_iter()
                .map(|(status, alert)| NotificationAlert {
                    status,
                    labels: alert.labels.as_map().clone(),
                    annotations: alert.annotations.clone(),
                    starts_at: alert.starts_at,
                    ends_at: alert.ends_at,
                    generator_url: alert.generator_url.clone(),
                    fingerprint: alert.labels.fingerprint().to_string(),
                })
                .collect(),
        }
    }
}
