//! Capture a consistent view of the incoming generation for each reader.
use super::{App, Pipeline};
use crate::alerts::Alert;
use crate::config::Config;
use crate::dispatch::{GroupView, MatchMap, Route};
use crate::suppression::{AlertState, Evaluation};
use chrono::{DateTime, Utc};
use std::sync::Arc;

pub(crate) struct Routed<T> {
    pub items: Vec<T>,
    pub matches_by_alert: MatchMap,
}

impl App {
    pub(crate) async fn incoming_config(&self) -> Arc<Config> {
        self.with_incoming_pipeline(|p| p.config.clone()).await
    }

    pub(crate) async fn preview_context(&self) -> (Arc<Pipeline>, DateTime<Utc>) {
        self.with_incoming_pipeline(|p| (p.clone(), self.now()))
            .await
    }

    fn routed_alerts(&self, pipeline: &Pipeline, now: DateTime<Utc>) -> Routed<Arc<Alert>> {
        let items = self.alerts().firing(now);
        let matches_by_alert = pipeline.dispatcher.matches_for(items.iter());
        Routed {
            items,
            matches_by_alert,
        }
    }

    pub(crate) async fn alert_snapshot(&self) -> (Routed<Arc<Alert>>, Evaluation<'_>) {
        self.snapshot(|pipeline, now| self.routed_alerts(pipeline, now))
            .await
    }

    pub(crate) async fn group_snapshot(
        &self,
        key: Option<&str>,
        matches: impl Fn(&Route) -> bool,
    ) -> (Routed<GroupView>, Evaluation<'_>) {
        self.snapshot(|pipeline, _| {
            let items = pipeline.dispatcher.groups_matching(key, matches);
            let matches_by_alert = pipeline
                .dispatcher
                .matches_for(items.iter().flat_map(|g| &g.alerts));
            Routed {
                items,
                matches_by_alert,
            }
        })
        .await
    }

    pub(crate) async fn metrics_snapshot(&self) -> crate::metrics::MetricsSnapshot {
        let ((firing, groups, config), evaluation) = self
            .snapshot(|pipeline, now| {
                (
                    self.routed_alerts(pipeline, now),
                    pipeline.group_count(),
                    pipeline.config.clone(),
                )
            })
            .await;
        let alerts = count_alerts(&firing.items, &firing.matches_by_alert, &evaluation).await;
        crate::metrics::MetricsSnapshot {
            alerts,
            groups,
            teams: config
                .teams
                .keys()
                .cloned()
                .map(crate::team::Scope::Team)
                .chain([crate::team::Scope::Shared])
                .collect(),
            silences: evaluation.silences.counts(),
            outbox: self.outbox_stats(),
            now: evaluation.now(),
        }
    }

    // Pin route matches and inhibition alongside the alerts. GC can retire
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

async fn count_alerts(
    alerts: &[Arc<Alert>],
    routes: &MatchMap,
    evaluation: &Evaluation<'_>,
) -> [i64; 2] {
    let mut counts = [0; 2];
    for (i, alert) in alerts.iter().enumerate() {
        if i > 0 && i % 64 == 0 {
            tokio::task::yield_now().await;
        }
        let Some(matches) = routes.get(&alert.labels.fingerprint()) else {
            continue;
        };
        let causes = evaluation
            .alert(&alert.labels)
            .causes(matches.teams().map(|team| team.scope));
        counts[usize::from(causes.state(&[]) == AlertState::Suppressed)] += 1;
    }
    counts
}
