//! Capture a consistent view of the incoming generation for each reader.
use super::{App, Pipeline};
use crate::alerts::Alert;
use crate::config::Config;
use crate::dispatch::{GroupView, ReceiverMap, Route};
use crate::suppression::Evaluation;
use chrono::{DateTime, Utc};
use std::sync::Arc;

pub(crate) struct Routed<T> {
    pub items: Vec<T>,
    pub receivers: ReceiverMap,
}

impl App {
    pub(crate) async fn incoming_config(&self) -> Arc<Config> {
        self.with_incoming_pipeline(|p| p.config.clone()).await
    }

    pub(crate) async fn preview_context(&self) -> (Arc<Pipeline>, DateTime<Utc>) {
        self.with_incoming_pipeline(|p| (p.clone(), self.now()))
            .await
    }

    pub(crate) async fn alert_snapshot(&self) -> (Routed<Arc<Alert>>, Evaluation<'_>) {
        self.snapshot(|pipeline, now| {
            let items = self.alerts().firing(now);
            let receivers = pipeline.dispatcher.receivers(items.iter());
            Routed { items, receivers }
        })
        .await
    }

    pub(crate) async fn group_snapshot(
        &self,
        matches: impl Fn(&Route) -> bool,
    ) -> (Routed<GroupView>, Evaluation<'_>) {
        self.snapshot(|pipeline, _| {
            let items = pipeline.dispatcher.groups_matching(matches);
            let receivers = pipeline
                .dispatcher
                .receivers(items.iter().flat_map(|g| &g.alerts));
            Routed { items, receivers }
        })
        .await
    }

    pub(crate) async fn metrics_snapshot(&self) -> ((Vec<Arc<Alert>>, usize), Evaluation<'_>) {
        self.snapshot(|pipeline, now| (self.alerts().firing(now), pipeline.group_count()))
            .await
    }

    // Pin receiver lists and inhibition alongside the alerts. GC can retire
    // their fingerprints while we await silences outside the publication lock.
    async fn snapshot<T>(
        &self,
        read: impl FnOnce(&Pipeline, DateTime<Utc>) -> T,
    ) -> (T, Evaluation<'_>) {
        let (data, now, sources) = self
            .with_incoming_pipeline(|pipeline| {
                let now = self.now();
                (read(pipeline, now), now, pipeline.dispatcher.sources())
            })
            .await;
        (data, Evaluation::new(self.silences(), now, sources).await)
    }
}
