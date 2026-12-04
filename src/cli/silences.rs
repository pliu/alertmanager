use std::env;
use std::io::Write;
use std::time::Duration;

use chrono::{DateTime, Datelike, TimeDelta, Utc};
use serde_json::json;

use super::args::{Output, Silence};
use super::client::Api;
use super::{Error, Result, cell, diagnostic, into_array, print_json, required_text, table};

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
            let mut silences = into_array(api.get(&["silences"], &query).await?)?;
            if let Some(author) = created_by {
                silences.retain(|silence| silence["createdBy"].as_str() == Some(&author));
            }
            match output {
                Output::Json => print_json(out, &json!(silences))?,
                Output::Simple if quiet => {
                    for silence in silences {
                        writeln!(out, "{}", required_text(&silence["id"], "id")?)?;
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
                            cell(&silence["id"]),
                            cell(&silence["status"]["state"]),
                            cell(&silence["startsAt"]),
                            cell(&silence["endsAt"]),
                            cell(&silence["createdBy"]),
                            cell(&silence["selector"]),
                            cell(&silence["comment"]),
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
            let author = author.or_else(|| env::var("USER").ok()).ok_or_else(|| {
                Error::Usage("silence add requires --author when USER is unset".into())
            })?;
            let start = start.map_or_else(Utc::now, |time| time.to_utc());
            let end = match end {
                Some(end) => end.to_rfc3339(),
                None => end_after(start, duration.unwrap_or(DEFAULT_DURATION))?,
            };
            let result = api
                .post_silence(json!({
                    "selector": selector,
                    "startsAt": start.to_rfc3339(),
                    "endsAt": end,
                    "createdBy": author,
                    "comment": comment,
                }))
                .await?;
            let id = required_text(&result["silenceID"], "silenceID")?;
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
            let silence = api.get(&["silence", &id], &[]).await?;
            let state = required_text(&silence["status"]["state"], "status.state")?;
            if state == "expired" {
                return Err(Error::Failed(format!(
                    "silence {id} has expired. Create a new silence with 'amtool silence add'."
                )));
            }
            let start = required_text(&silence["startsAt"], "startsAt")?;
            let end = match (end, duration) {
                (Some(end), _) => end.to_rfc3339(),
                (None, Some(duration)) => {
                    let base = if state == "pending" {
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
                (None, None) => required_text(&silence["endsAt"], "endsAt")?.into(),
            };
            let comment = match comment {
                Some(comment) => comment,
                None => required_text(&silence["comment"], "comment")?.into(),
            };
            let result = api
                .post_silence(json!({
                    "id": id,
                    "selector": required_text(&silence["selector"], "selector")?,
                    "startsAt": start,
                    "endsAt": end,
                    "createdBy": required_text(&silence["createdBy"], "createdBy")?,
                    "comment": comment,
                }))
                .await?;
            let result_id = required_text(&result["silenceID"], "silenceID")?;
            if result_id != id {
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
        .filter(|end| (0..=9999).contains(&end.year()))
        .map(|time| time.to_rfc3339())
        .ok_or_else(|| Error::Usage("duration puts the end time out of range".into()))
}
