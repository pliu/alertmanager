mod pages;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use crate::selector::SelectorCache;
use axum::body::Body;
use axum::extract::{RawQuery, Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::value::RawValue;

use crate::alerts::Alert;
use crate::config::Config;
use crate::dispatch::Matches;
use crate::pipeline::App;
use crate::suppression::{AlertEvaluation, AlertState, Causes, Evaluation};
use crate::team::Scope;
use crate::time::{rfc3339_millis, truncate_to_millis};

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

    fn into_alert(self, config: &Config, now: DateTime<Utc>) -> Result<Alert, String> {
        Alert::from_input(
            self.labels,
            self.annotations,
            self.generator_url,
            self.starts_at.and_then(AlertTimestamp::given),
            self.ends_at.and_then(AlertTimestamp::given),
            now,
            config.global.resolve_timeout,
        )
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
    use crate::metrics::Rejection;
    if !app.is_ready() {
        app.metrics().rejected(Rejection::Shutdown);
        return Err(ApiError::shutting_down());
    }
    let batch = AlertBatch::read(request)
        .await
        .inspect_err(|_| app.metrics().rejected(Rejection::Body))?;
    let mut errors = Vec::new();
    let (mut firing, mut resolved) = (0, 0);
    app.ingest_with(|config, now| {
        let alerts = batch.validate(config, now, &mut errors);
        app.metrics().invalid_alerts(errors.len());
        firing = alerts.iter().filter(|alert| alert.is_firing(now)).count();
        resolved = alerts.len() - firing;
        alerts
    })
    .await
    .map_err(|error| {
        use crate::pipeline::IngestError;
        app.metrics().rejected(match error {
            IngestError::ShuttingDown => Rejection::Shutdown,
            IngestError::Routing => Rejection::Routing,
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
    Extension(filters): Extension<Arc<SelectorCache>>,
    RawQuery(query): RawQuery,
) -> Result<Response, ApiError> {
    let query = AlertQuery::parse(query, false, filters).await?;
    let (snapshot, evaluation) = app.alert_snapshot().await;
    let mut result = Vec::new();
    let mut total = 0;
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
        if teams.peek().is_some() && query.matches_labels(&alert.labels) {
            let causes = evaluation.alert(&alert.labels).causes(teams);
            let status = AlertStatus::new(causes, &[]);
            if status.included(&query) {
                if query.page.contains(total) {
                    result.push(AlertView {
                        fields: SharedFields::new(alert, matches, &query),
                        status,
                    });
                }
                total += 1;
            }
        }
    }
    if query.page.ndjson {
        return Ok(ndjson(result));
    }
    if query.page.limit.is_some() {
        return Ok(pages::response(result, total, query.page.offset, None));
    }
    Ok(json_array(result))
}

pub(super) async fn groups(
    State(app): State<Arc<App>>,
    Extension(filters): Extension<Arc<SelectorCache>>,
    RawQuery(query): RawQuery,
) -> Result<Response, ApiError> {
    let query = AlertQuery::parse(query, true, filters).await?;
    let (snapshot, evaluation) = app.group_snapshot(|route| query.matches_route(route)).await;
    let mut groups = snapshot.items;
    let now = evaluation.now();
    groups.retain(|group| {
        query.matches_receivers(group.route.receivers.keys())
            && query
                .page
                .group_key
                .as_ref()
                .is_none_or(|key| *key == group.key)
            && query
                .page
                .receiver_key
                .as_ref()
                .is_none_or(|key| group.route.receivers.contains_key(key))
    });
    groups.sort_unstable_by(|a, b| (&a.labels, &a.key).cmp(&(&b.labels, &b.key)));
    let mut result = Vec::new();
    if query.page.limit.is_some() || query.page.ndjson {
        return Ok(pages::groups(&query, &groups, &snapshot.matches_by_alert, &evaluation).await);
    }
    // Label filters and inhibition are global. Silences depend on the owner.
    let mut common = HashMap::new();
    let mut scanned = 0usize;
    for group in groups {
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
            if let Some(view) = alert_data
                .as_ref()
                .and_then(|data| data.view(&query, std::iter::once(group.route.scope()), &muted_by))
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
    Ok(json_array(result))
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
            && if query.page.either {
                (self.silenced_by.is_empty() && self.inhibited_by.is_empty())
                    || (query.silenced && !self.silenced_by.is_empty())
                    || (query.inhibited && !self.inhibited_by.is_empty())
            } else {
                (query.silenced || self.silenced_by.is_empty())
                    && (query.inhibited || self.inhibited_by.is_empty())
            }
    }
}

// Keep the pinned revision alive through serialization. The CLI deserializes
// the same wire fields into the owned AlertFields model.
#[derive(serde::Serialize)]
struct SharedFields {
    #[serde(flatten)]
    alert: Arc<Alert>,
    fingerprint: String,
    receivers: Vec<Receiver>,
}

impl SharedFields {
    fn new(alert: &Arc<Alert>, matches: &Matches, query: &AlertQuery) -> Arc<Self> {
        Arc::new(SharedFields {
            alert: Arc::clone(alert),
            fingerprint: alert.labels.fingerprint().to_string(),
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
}

struct Common<'a> {
    suppression: AlertEvaluation<'a>,
    fields: Arc<SharedFields>,
}

impl<'a> Common<'a> {
    fn evaluate(
        alert: &Arc<Alert>,
        matches: &Matches,
        evaluation: &'a Evaluation<'_>,
        query: &AlertQuery,
    ) -> Option<Self> {
        query.matches_labels(&alert.labels).then(|| Self {
            suppression: evaluation.alert(&alert.labels),
            fields: SharedFields::new(alert, matches, query),
        })
    }

    fn view(
        &self,
        query: &AlertQuery,
        teams: impl Iterator<Item = Scope>,
        muted_by: &[String],
    ) -> Option<AlertView<SharedFields>> {
        let causes = self.suppression.causes(teams);
        let status = AlertStatus::new(causes, muted_by);
        status.included(query).then(|| AlertView {
            fields: self.fields.clone(),
            status,
        })
    }
}

// The transport pulls chunks on demand. A slow or disconnected reader does
// not occupy a blocking worker or require a second, fully encoded snapshot.
fn json_array<T: serde::Serialize + Send + 'static>(rows: Vec<T>) -> Response {
    stream_rows(rows, false)
}

fn ndjson<T: serde::Serialize + Send + 'static>(rows: Vec<T>) -> Response {
    let total = rows.len();
    let mut response = stream_rows(rows, true);
    response.headers_mut().insert("x-total-count", total.into());
    response
}

fn stream_rows<T: serde::Serialize + Send + 'static>(rows: Vec<T>, lines: bool) -> Response {
    let stream = futures_util::stream::try_unfold(
        (rows.into_iter().peekable(), true),
        move |(mut rows, mut first)| async move {
            if !first && rows.peek().is_none() {
                return Ok::<_, serde_json::Error>(None);
            }
            let mut buf = Vec::new();
            if first && !lines {
                buf.push(b'[');
            }
            for row in rows.by_ref() {
                if !first && !lines {
                    buf.push(b',');
                }
                first = false;
                serde_json::to_writer(&mut buf, &row)?;
                if lines {
                    buf.push(b'\n');
                }
                if buf.len() >= 64 * 1024 {
                    break;
                }
            }
            if !lines && rows.peek().is_none() {
                buf.push(b']');
            }
            Ok(Some((buf, (rows, false))))
        },
    );
    (
        [(
            header::CONTENT_TYPE,
            if lines {
                "application/x-ndjson"
            } else {
                "application/json"
            },
        )],
        Body::from_stream(stream),
    )
        .into_response()
}
