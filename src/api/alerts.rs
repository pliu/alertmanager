use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use axum::Json;
use axum::extract::{RawQuery, Request, State};
use axum::http::StatusCode;
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::value::RawValue;

use crate::alerts::{Alert, Fingerprint, LabelSet};
use crate::config::Config;
use crate::dispatch::Matches;
use crate::pipeline::App;
use crate::suppression::{AlertState, Causes, Evaluation};
use crate::team::Scope;
use crate::time::{checked_add_rfc3339, rfc3339_millis, truncate_to_millis};

use super::error::ApiError;
use super::query::AlertQuery;
use super::read_json_body;

use super::model::{AlertRequest, AlertStatus, AlertView, DryRun, GroupMatch, GroupView, Receiver};

// Compare with Go's zero time before rounding an explicit instant to milliseconds.
#[derive(serde::Deserialize)]
struct AlertTimestamp(
    #[serde(deserialize_with = "rfc3339_millis::deserialize_exact")] DateTime<Utc>,
);

impl AlertTimestamp {
    fn given(self) -> Option<DateTime<Utc>> {
        const GO_ZERO: DateTime<Utc> = NaiveDate::from_ymd_opt(1, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        (self.0 != GO_ZERO).then(|| truncate_to_millis(self.0))
    }
}

impl AlertRequest<AlertTimestamp> {
    fn parse(raw: &RawValue) -> Result<Self, String> {
        if !raw.get().starts_with('{') {
            return Err("expected an alert object".into());
        }
        serde_path_to_error::deserialize(&mut serde_json::Deserializer::from_str(raw.get()))
            .map_err(|error| error.to_string())
    }

    fn into_alert(mut self, config: &Config, now: DateTime<Utc>) -> Result<Alert, String> {
        let labels = LabelSet::new(self.labels).map_err(|error| error.to_string())?;
        let start = self.starts_at.and_then(AlertTimestamp::given);
        let end = self.ends_at.and_then(AlertTimestamp::given);
        let starts_at = start.unwrap_or_else(|| end.map_or(now, |end| now.min(end)));
        let ends_at = match end {
            Some(end) => end,
            None => checked_add_rfc3339(now, config.global.resolve_timeout)
                .map_err(|_| "default endsAt is out of range")?,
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
struct AlertBatch(Vec<Result<AlertRequest<AlertTimestamp>, String>>);

impl AlertBatch {
    async fn read(request: Request) -> Result<Self, ApiError> {
        let body = read_json_body(request).await?;
        let raw: Vec<&RawValue> = serde_json::from_slice(&body)
            .map_err(|error| ApiError::bad_request(format!("invalid alert array: {error}")))?;
        Ok(Self(raw.into_iter().map(AlertRequest::parse).collect()))
    }

    fn validate(self, config: &Config, now: DateTime<Utc>, errors: &mut Vec<String>) -> Vec<Alert> {
        // Defaults must round-trip through the same representation as explicit
        // timestamps, including a resolution exactly at the displayed start.
        let now = truncate_to_millis(now);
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
    let reject = |reason: &str| app.metrics().rejected.with_label_values(&[reason]).inc();
    if !app.is_ready() {
        reject("shutdown");
        return Err(ApiError::shutting_down());
    }
    let batch = AlertBatch::read(request)
        .await
        .inspect_err(|_| reject("body"))?;
    let mut errors = Vec::new();
    let (mut firing, mut resolved) = (0, 0);
    app.ingest_with(|config, now| {
        let alerts = batch.validate(config, now, &mut errors);
        app.metrics().alerts_invalid.inc_by(errors.len() as u64);
        firing = alerts.iter().filter(|alert| alert.is_firing(now)).count();
        resolved = alerts.len() - firing;
        alerts
    })
    .await
    .map_err(|error| {
        use crate::pipeline::IngestError;
        reject(match error {
            IngestError::ShuttingDown => "shutdown",
            IngestError::Routing => "routing",
        });
        ApiError::new(StatusCode::SERVICE_UNAVAILABLE, error.to_string())
    })?;
    app.metrics()
        .alerts_received(firing as u64, resolved as u64);
    if errors.is_empty() {
        Ok(StatusCode::OK)
    } else {
        Err(ApiError::bad_request(errors.join("\n")))
    }
}

pub(super) async fn dry_run(
    State(app): State<Arc<App>>,
    request: Request,
) -> Result<Json<Vec<Arc<DryRun>>>, ApiError> {
    let batch = AlertBatch::read(request).await?;
    let (pipeline, now) = app.preview_context().await;
    crate::blocking::INTERACTIVE
        .run(move || {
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
                        .or_insert_with(|| {
                            Arc::new(DryRun::from(pipeline.preview_routes(&alert.labels)))
                        })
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
    let (snapshot, evaluation) = app.alert_snapshot().await;
    let mut result = Vec::new();
    for (i, alert) in snapshot.items.iter().enumerate() {
        if i > 0 && i % 64 == 0 {
            tokio::task::yield_now().await;
        }
        let Some(matches) = snapshot.matches_by_alert.get(&alert.labels.fingerprint()) else {
            continue;
        };
        let mut teams = matches
            .teams()
            .filter(|team| {
                query.team.matches(team.scope.team_id())
                    && query.matches_receivers(team.receiver_keys())
            })
            .map(|team| team.scope)
            .peekable();
        if teams.peek().is_some()
            && let Some(common) = Common::evaluate(alert, matches, &evaluation, &query)
            && let Some(view) = common.view(alert, &query, &evaluation, teams, &[])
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
    let (snapshot, evaluation) = app.group_snapshot(|route| query.matches_route(route)).await;
    let mut groups = snapshot.items;
    let now = evaluation.now();
    groups.sort_unstable_by(|a, b| (&a.labels, &a.key).cmp(&(&b.labels, &b.key)));
    let mut result = Vec::new();
    // Label filters and inhibition are global. Silences depend on the owner.
    let mut common = HashMap::new();
    let mut scanned = 0usize;
    for group in groups
        .into_iter()
        .filter(|group| query.matches_receivers(group.route.receivers.keys()))
    {
        let muted_by = group.route.muted_by_time(now);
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
            let alert_data = common.entry(fp).or_insert_with(|| {
                Common::evaluate(
                    alert,
                    snapshot.matches_by_alert.get(&fp)?,
                    &evaluation,
                    &query,
                )
            });
            if let Some(view) = alert_data.as_ref().and_then(|data| {
                data.view(
                    alert,
                    &query,
                    &evaluation,
                    std::iter::once(group.route.scope()),
                    &muted_by,
                )
            }) {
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
    fn new(causes: Causes, muted_by: &[String]) -> Self {
        Self {
            state: causes.state(muted_by),
            silenced_by: causes.silenced_by,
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
    inhibited_by: Option<Fingerprint>,
    receivers: Arc<[Receiver]>,
}

impl Common {
    fn evaluate(
        alert: &Alert,
        matches: &Matches,
        evaluation: &Evaluation<'_>,
        query: &AlertQuery,
    ) -> Option<Self> {
        query.matches_labels(&alert.labels).then(|| Self {
            inhibited_by: evaluation.inhibited_by(&alert.labels),
            receivers: {
                let mut seen = HashSet::new();
                matches
                    .teams()
                    .filter(|team| query.team.matches(team.scope.team_id()))
                    .flat_map(|team| team.receiver_keys())
                    .filter(|name| seen.insert(name.as_str()))
                    .map(|name| Receiver { name: name.clone() })
                    .collect()
            },
        })
    }

    fn view(
        &self,
        alert: &Alert,
        query: &AlertQuery,
        evaluation: &Evaluation<'_>,
        teams: impl Iterator<Item = Scope>,
        muted_by: &[String],
    ) -> Option<AlertView> {
        let causes = Causes {
            inhibited_by: self.inhibited_by,
            silenced_by: evaluation.silenced_by(&alert.labels, teams),
        };
        let status = AlertStatus::new(causes, muted_by);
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
