use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use axum::Json;
use axum::extract::{RawQuery, Request, State};
use axum::http::StatusCode;
use chrono::{DateTime, Datelike, TimeDelta, Utc};
use serde_json::value::RawValue;

use crate::alerts::{Alert, LabelSet};
use crate::config::Config;
use crate::pipeline::{App, Pipeline};
use crate::suppression::{AlertState, Causes, Evaluation, muted_by_time};
use crate::time::rfc3339_millis;

use super::error::ApiError;
use super::query::AlertQuery;
use super::{Timestamp, read_json_body};

use super::model::{
    AlertRequest, AlertStatus, AlertView, DryRun, GroupMatch, GroupView, Receiver, RouteError,
};

impl AlertRequest<Timestamp> {
    fn parse(raw: &RawValue) -> Result<Self, String> {
        if !raw.get().starts_with('{') {
            return Err("expected an alert object".into());
        }
        serde_path_to_error::deserialize(&mut serde_json::Deserializer::from_str(raw.get()))
            .map_err(|error| error.to_string())
    }

    fn into_alert(mut self, config: &Config, now: DateTime<Utc>) -> Result<Alert, String> {
        let labels = LabelSet::new(self.labels).map_err(|error| error.to_string())?;
        let given = |t: Timestamp| (t.0.year() != 1).then_some(t.0);
        let start = self.starts_at.and_then(given);
        let end = self.ends_at.and_then(given);
        let starts_at = start.unwrap_or_else(|| end.map_or(now, |end| now.min(end)));
        let ends_at = match end {
            Some(end) => end,
            None => TimeDelta::from_std(config.global.resolve_timeout)
                .ok()
                .and_then(|timeout| now.checked_add_signed(timeout))
                .filter(|end| rfc3339_millis::validate_year(end).is_ok())
                .ok_or("default endsAt is out of range")?,
        };
        if ends_at < starts_at {
            return Err("endsAt is before startsAt".into());
        }
        self.annotations.retain(|_, value| !value.is_empty());
        Ok(Alert {
            labels: Arc::new(labels),
            annotations: self.annotations,
            generator_url: self.generator_url,
            starts_at,
            ends_at,
            ends_at_defaulted: end.is_none(),
            updated_at: now,
            revision: 0,
        })
    }
}

// Parse before ingestion registration, then validate timestamps using the
// configuration and reference time pinned for the entire batch.
struct AlertBatch(Vec<Result<AlertRequest<Timestamp>, String>>);

impl AlertBatch {
    async fn read(request: Request) -> Result<Self, ApiError> {
        let body = read_json_body(request).await?;
        let raw: Vec<&RawValue> = serde_json::from_slice(&body)
            .map_err(|error| ApiError::bad_request(format!("invalid alert array: {error}")))?;
        Ok(Self(raw.into_iter().map(AlertRequest::parse).collect()))
    }

    fn validate(self, config: &Config, now: DateTime<Utc>, errors: &mut Vec<String>) -> Vec<Alert> {
        let mut alerts = Vec::new();
        for (index, input) in self.0.into_iter().enumerate() {
            match input.and_then(|input| input.into_alert(config, now)) {
                Ok(alert) => alerts.push(alert),
                Err(reason) => errors.push(format!("alert[{index}]: {reason}")),
            }
        }
        alerts
    }
}

pub(super) async fn receive(
    State(app): State<Arc<App>>,
    request: Request,
) -> Result<StatusCode, ApiError> {
    if !app.is_ready() {
        return Err(ApiError::shutting_down());
    }
    let batch = AlertBatch::read(request).await?;
    let mut errors = Vec::new();
    let (mut firing, mut resolved) = (0, 0);
    app.ingest_with(|config, now| {
        let alerts = batch.validate(config, now, &mut errors);
        firing = alerts.iter().filter(|alert| alert.is_firing(now)).count();
        resolved = alerts.len() - firing;
        alerts
    })
    .await
    .map_err(|error| ApiError::new(StatusCode::SERVICE_UNAVAILABLE, error.to_string()))?;
    app.metrics()
        .alerts_received(firing as u64, resolved as u64, errors.len() as u64);
    if errors.is_empty() {
        Ok(StatusCode::OK)
    } else {
        Err(ApiError::bad_request(errors.join("\n")))
    }
}

impl GroupMatch {
    fn new(
        route: &crate::dispatch::Route,
        group_key: String,
        labels: BTreeMap<String, String>,
    ) -> Self {
        Self {
            team: route.team.clone(),
            node: route.name.clone(),
            group_key,
            labels,
            receiver: Receiver {
                name: route.receiver.clone(),
            },
        }
    }
}

impl DryRun {
    fn preview(pipeline: &Pipeline, labels: &LabelSet) -> Self {
        let mut selector_errors = Vec::new();
        let groups = pipeline
            .preview_routes(labels, |route, error| {
                selector_errors.push(RouteError {
                    team: route.team.clone(),
                    node: route.name.clone(),
                    message: error.to_string(),
                });
            })
            .into_iter()
            .map(|target| GroupMatch::new(&target.route, target.key, target.labels))
            .collect();
        Self {
            fingerprint: labels.fingerprint().to_string(),
            groups,
            selector_errors,
        }
    }
}

pub(super) async fn dry_run(
    State(app): State<Arc<App>>,
    request: Request,
) -> Result<Json<Vec<Arc<DryRun>>>, ApiError> {
    let batch = AlertBatch::read(request).await?;
    let (pipeline, now) = app.read_pipeline(|p| (Arc::clone(p), app.now())).await;
    crate::blocking::offload(move || {
        let mut errors = Vec::new();
        let alerts = batch.validate(&pipeline.config, now, &mut errors);
        if !errors.is_empty() {
            return Err(ApiError::bad_request(errors.join("\n")));
        }

        // Preserve input positions while routing each fingerprint only once.
        let mut previews = HashMap::new();
        let results = alerts
            .into_iter()
            .map(|alert| {
                previews
                    .entry(alert.labels.fingerprint())
                    .or_insert_with(|| Arc::new(DryRun::preview(&pipeline, &alert.labels)))
                    .clone()
            })
            .collect();
        Ok(Json(results))
    })
    .await
    .map_err(|_| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, "route evaluation failed"))?
}

pub(super) async fn list(
    State(app): State<Arc<App>>,
    RawQuery(query): RawQuery,
) -> Result<Json<Vec<AlertView>>, ApiError> {
    let query = AlertQuery::parse(query, false, app.filters.clone()).await?;
    let (pipeline, sources, alerts, routes, now) = app
        .read_pipeline(|pipeline| {
            let now = app.now();
            let alerts = app.alerts().firing(now);
            let routes = pipeline.receivers(alerts.iter());
            (
                Arc::clone(pipeline),
                pipeline.suppression.inhibitor.snapshot(),
                alerts,
                routes,
                now,
            )
        })
        .await;
    let evaluation = pipeline.suppression.with_sources(now, sources).await;
    let mut result = Vec::new();
    for (i, alert) in alerts.iter().enumerate() {
        if i > 0 && i % 64 == 0 {
            tokio::task::yield_now().await;
        }
        let Some(receivers) = routes.get(&alert.labels.fingerprint()) else {
            continue;
        };
        if receivers.iter().any(|name| query.matches_receiver(name))
            && let Some(common) = Common::evaluate(alert, receivers, &evaluation, &query)
            && let Some(view) = common.view(alert, &query, &[])
        {
            result.push(view);
        }
    }
    Ok(Json(result))
}

pub(super) async fn groups(
    State(app): State<Arc<App>>,
    RawQuery(query): RawQuery,
) -> Result<Json<Vec<GroupView>>, ApiError> {
    let query = AlertQuery::parse(query, true, app.filters.clone()).await?;
    let (pipeline, sources, mut groups, routes, now) = app
        .read_pipeline(|pipeline| {
            let now = app.now();
            let groups = pipeline.groups_matching(|route| query.matches_route(route));
            let routes = pipeline.receivers(groups.iter().flat_map(|group| &group.alerts));
            (
                Arc::clone(pipeline),
                pipeline.suppression.inhibitor.snapshot(),
                groups,
                routes,
                now,
            )
        })
        .await;
    let evaluation = pipeline.suppression.with_sources(now, sources).await;
    groups.sort_unstable_by(|a, b| {
        (&a.labels, &a.route.receiver, &a.key).cmp(&(&b.labels, &b.route.receiver, &b.key))
    });
    let mut result = Vec::new();
    // A single alert can appear in many team groups. Its suppression causes
    // and receiver list are common to every route in this response.
    let mut common = HashMap::new();
    let mut scanned = 0usize;
    for group in groups
        .into_iter()
        .filter(|group| query.matches_receiver(&group.route.receiver))
    {
        let muted_by = muted_by_time(&group.route, now);
        let mut alerts = Vec::new();
        for alert in &group.alerts {
            scanned += 1;
            if scanned.is_multiple_of(64) {
                tokio::task::yield_now().await;
            }
            if !alert.is_firing(now) {
                continue;
            }
            let fp = alert.labels.fingerprint();
            let alert_data = common
                .entry(fp)
                .or_insert_with(|| Common::evaluate(alert, routes.get(&fp)?, &evaluation, &query));
            if let Some(view) = alert_data
                .as_ref()
                .and_then(|data| data.view(alert, &query, &muted_by))
            {
                alerts.push(view);
            }
        }
        if alerts.is_empty()
            || (!query.muted && !alerts.iter().any(|a| a.status.state == AlertState::Active))
        {
            continue;
        }
        result.push(GroupView {
            destination: GroupMatch::new(&group.route, group.key, group.labels),
            route_labels: BTreeMap::new(),
            alerts,
        });
    }
    Ok(Json(result))
}

impl AlertStatus {
    fn new(causes: &Causes, muted_by: &[String]) -> Self {
        Self {
            state: causes.state(muted_by),
            silenced_by: causes.silenced_by.clone(),
            inhibited_by: causes
                .inhibited_by
                .into_iter()
                .map(|fp| fp.to_string())
                .collect(),
            muted_by: muted_by.to_vec(),
        }
    }

    fn included(&self, query: &AlertQuery) -> bool {
        (query.active || self.state != AlertState::Active)
            && (query.silenced || self.silenced_by.is_empty())
            && (query.inhibited || self.inhibited_by.is_empty())
    }
}

struct Common {
    causes: Causes,
    receivers: Arc<[Receiver]>,
}

impl Common {
    fn evaluate(
        alert: &Alert,
        receivers: &[String],
        evaluation: &Evaluation<'_>,
        query: &AlertQuery,
    ) -> Option<Self> {
        query.matches_labels(&alert.labels).then(|| Self {
            causes: evaluation.explain(&alert.labels),
            receivers: receivers
                .iter()
                .cloned()
                .map(|name| Receiver { name })
                .collect(),
        })
    }

    fn view(&self, alert: &Alert, query: &AlertQuery, muted_by: &[String]) -> Option<AlertView> {
        let status = AlertStatus::new(&self.causes, muted_by);
        status.included(query).then(|| AlertView {
            labels: alert.labels.as_map().clone(),
            annotations: alert.annotations.clone(),
            starts_at: rfc3339_millis::format(&alert.starts_at),
            ends_at: rfc3339_millis::format(&alert.ends_at),
            updated_at: rfc3339_millis::format(&alert.updated_at),
            generator_url: alert.generator_url.clone(),
            fingerprint: alert.labels.fingerprint().to_string(),
            receivers: self.receivers.clone(),
            status,
        })
    }
}
