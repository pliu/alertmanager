use std::env;
use std::io::Write;
use std::time::Duration;

use alertmanager::api::model::{SilenceRequest, SilenceView};
use alertmanager::silences::SilenceState;
use alertmanager::time::rfc3339_millis;
use chrono::{DateTime, TimeDelta, Utc};

use super::args::{Output, Silence};
use super::client::Api;
use super::{Error, Result, diagnostic, print_json, table};

const DEFAULT_DURATION: Duration = Duration::from_secs(3600);

pub(super) async fn run(
    api: &Api,
    output: Output,
    command: Silence,
    out: &mut impl Write,
) -> Result {
    match command {
        Silence::Query {
            pending,
            expired,
            created_by,
            quiet,
        } => {
            let query = [
                ("pending", if pending { "true" } else { "false" }),
                ("expired", if expired { "true" } else { "false" }),
            ];
            let mut silences: Vec<SilenceView> = api.get(&["silences"], &query).await?;
            if let Some(author) = created_by {
                silences.retain(|silence| silence.created_by == author);
            }
            match output {
                Output::Json => print_json(out, &silences)?,
                Output::Simple if quiet => {
                    for silence in silences {
                        writeln!(out, "{}", silence.id)?;
                    }
                }
                Output::Simple => table(
                    out,
                    [
                        "ID",
                        "State",
                        "Start time",
                        "End time",
                        "Author",
                        "Selector",
                        "Comment",
                    ],
                    silences.iter().map(|silence| {
                        [
                            silence.id.as_str(),
                            silence.status.state.as_str(),
                            silence.starts_at.as_str(),
                            silence.ends_at.as_str(),
                            silence.created_by.as_str(),
                            silence.selector.as_str(),
                            silence.comment.as_str(),
                        ]
                    }),
                )?,
            }
        }
        Silence::Add {
            selector,
            comment,
            duration,
            start,
            end,
            author,
        } => {
            let author = author
                .or_else(|| env::var("USER").ok())
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| {
                    Error::Usage("silence add requires --author when USER is unset".into())
                })?;
            let start = start.map(|time| time.to_utc());
            let end = match end {
                Some(end) => end.to_rfc3339(),
                None => end_after(
                    start.unwrap_or_else(Utc::now),
                    duration.unwrap_or(DEFAULT_DURATION),
                )?,
            };
            let result = api
                .post_silence(SilenceRequest {
                    id: None,
                    expected_updated_at: None,
                    selector,
                    starts_at: start.map(|time| time.to_rfc3339()),
                    ends_at: end,
                    created_by: author,
                    comment,
                })
                .await?;
            let id = result.id.as_str();
            match output {
                Output::Json => print_json(out, &result)?,
                Output::Simple => writeln!(out, "{id}")?,
            }
        }
        Silence::Update {
            id,
            duration,
            end,
            comment,
        } => {
            let silence: SilenceView = api.get(&["silence", &id], &[]).await?;
            let state = silence.status.state;
            if state == SilenceState::Expired {
                return Err(Error::Failed(format!(
                    "silence {id} has expired. Create a new silence with 'amtool silence add'."
                )));
            }
            let start = silence.starts_at.as_str();
            let end = match (end, duration) {
                (Some(end), _) => end.to_rfc3339(),
                (None, Some(duration)) => {
                    let base = if state == SilenceState::Pending {
                        DateTime::parse_from_rfc3339(start)
                            .map_err(|_| {
                                Error::Failed("invalid startsAt in server response".into())
                            })?
                            .to_utc()
                    } else {
                        Utc::now()
                    };
                    end_after(base, duration)?
                }
                (None, None) => silence.ends_at,
            };
            let comment = comment.unwrap_or(silence.comment);
            let result = api
                .post_silence(SilenceRequest {
                    id: Some(id.clone()),
                    expected_updated_at: Some(silence.updated_at),
                    selector: silence.selector,
                    starts_at: Some(start.into()),
                    ends_at: end,
                    created_by: silence.created_by,
                    comment,
                })
                .await?;
            let result_id = result.id.as_str();
            if result_id != silence.id.as_str() {
                diagnostic(format_args!("silence {id} was replaced by {result_id}"));
            }
            match output {
                Output::Json => print_json(out, &result)?,
                Output::Simple => writeln!(out, "{result_id}")?,
            }
        }
        Silence::Expire { ids } => {
            let mut failed = false;
            for id in ids {
                if let Err(error) = api.expire(&id).await {
                    diagnostic(format_args!("{id}: {error}"));
                    failed = true;
                }
            }
            if failed {
                return Err(Error::Reported);
            }
        }
    }
    Ok(())
}

fn end_after(start: DateTime<Utc>, duration: Duration) -> Result<String> {
    TimeDelta::from_std(duration)
        .ok()
        .and_then(|delta| start.checked_add_signed(delta))
        .filter(|end| rfc3339_millis::validate_year(end).is_ok())
        .map(|time| time.to_rfc3339())
        .ok_or_else(|| Error::Usage("duration puts the end time out of range".into()))
}
