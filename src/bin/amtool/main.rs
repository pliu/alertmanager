mod args;
mod client;
mod silences;

use std::io::{self, Write};
use std::path::Path;
use std::process::ExitCode;

use alertmanager::alerts::LabelSet;
use alertmanager::api::model::{AlertRequest, AlertView, DryRun};
use alertmanager::config::{self, Config as LoadedConfig};
use alertmanager::dispatch::{Prediction, Router};
use clap::Parser;
use serde_json::Value;

use self::args::{Alert, Args, Command, Config, Output, Routes};
use self::client::Api;

type Result<T = ()> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("{0}")]
    Usage(String),
    #[error("{0}")]
    Failed(String),
    #[error("HTTP request failed: {0}")]
    Http(String),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("command failed")]
    Reported,
}

impl From<reqwest::Error> for Error {
    fn from(error: reqwest::Error) -> Self {
        let message = if error.is_timeout() {
            "request timed out".into()
        } else if error.is_connect() {
            "could not connect to the server".into()
        } else {
            error.without_url().to_string()
        };
        Self::Http(message)
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args = match Args::try_parse() {
        Ok(args) => args,
        Err(error) => {
            let status = if error.use_stderr() { 2 } else { 0 };
            let _ = error.print();
            return ExitCode::from(status);
        }
    };

    let mut stdout = io::stdout().lock();
    let result = execute(args, &mut stdout).await;
    let flushed = stdout.flush();
    match result.and(flushed.map_err(Error::from)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(Error::Io(error)) if error.kind() == io::ErrorKind::BrokenPipe => ExitCode::SUCCESS,
        Err(Error::Reported) => ExitCode::FAILURE,
        Err(error) => {
            diagnostic(format_args!("{error}"));
            if matches!(error, Error::Usage(_)) {
                ExitCode::from(2)
            } else {
                ExitCode::FAILURE
            }
        }
    }
}

async fn execute(args: Args, out: &mut impl Write) -> Result {
    let connect = || Api::new(args.url, args.timeout);
    match args.command {
        Command::CheckConfig { files } => {
            let mut failed = false;
            let mut written = Ok(());
            for file in files {
                match load_config(&file) {
                    Ok(config) => {
                        written = written.and_then(|()| {
                            writeln!(
                                out,
                                "{}: {} route(s), {} receiver(s), {} inhibition rule(s)",
                                file.display(),
                                config.route_count(),
                                config.receiver_names().len(),
                                config.inhibit_rules.len()
                            )
                        });
                    }
                    Err(error) => {
                        report_config_error(error);
                        failed = true;
                    }
                }
            }
            if failed {
                return Err(Error::Reported);
            }
            written?;
        }
        Command::Config(Config::Routes(Routes::Test {
            config_file,
            labels,
        })) => {
            let config = load_config(&config_file).map_err(|error| {
                report_config_error(error);
                Error::Reported
            })?;
            let labels = LabelSet::new(labels.into_iter().collect())
                .map_err(|error| Error::Failed(error.to_string()))?;
            let prediction = Router::from_config(&config).predict(&labels);
            match args.output {
                Output::Simple => print_prediction(out, &prediction)?,
                Output::Json => print_json(out, &[DryRun::from(prediction)])?,
            }
        }
        Command::Alert(alert) => alerts(&connect()?, args.output, alert, out).await?,
        Command::Silence(silence) => silences::run(&connect()?, args.output, silence, out).await?,
        Command::Config(Config::Show) => {
            let status: Value = connect()?.get(&["status"], &[]).await?;
            if matches!(args.output, Output::Json) {
                print_json(out, &status)?;
            } else {
                let yaml = required_text(&status["config"]["original"], "config.original")?;
                write!(out, "{yaml}")?;
                if !yaml.is_empty() && !yaml.ends_with('\n') {
                    writeln!(out)?;
                }
            }
        }
        Command::Status => {
            let status: Value = connect()?.get(&["status"], &[]).await?;
            if matches!(args.output, Output::Json) {
                print_json(out, &status)?;
            } else {
                table(
                    out,
                    ["Version", "Revision", "Uptime", "Cluster"],
                    [[
                        cell(&status["versionInfo"]["version"]),
                        cell(&status["versionInfo"]["revision"]),
                        cell(&status["uptime"]),
                        cell(&status["cluster"]["status"]),
                    ]],
                )?;
            }
        }
    }
    Ok(())
}

async fn alerts(api: &Api, output: Output, command: Alert, out: &mut impl Write) -> Result {
    match command {
        Alert::Query {
            team,
            selector,
            receiver,
            silenced,
            inhibited,
        } => {
            // The API intersects exclusion filters. Include both kinds when either
            // is requested, then select the requested kinds, including overlaps.
            let mut query = Vec::new();
            if !silenced && !inhibited {
                query.extend([("silenced", "false"), ("inhibited", "false")]);
            }
            if let Some(team) = &team {
                query.push(("team", team.name()));
            }
            if let Some(selector) = &selector {
                query.push(("filter", selector));
            }
            if let Some(receiver) = &receiver {
                query.push(("receiver", receiver));
            }
            let mut alerts: Vec<AlertView> = api.get(&["alerts"], &query).await?;
            if silenced != inhibited {
                alerts.retain(|alert| {
                    let status = &alert.status;
                    status.state == alertmanager::suppression::AlertState::Active
                        || (silenced && !status.silenced_by.is_empty())
                        || (inhibited && !status.inhibited_by.is_empty())
                });
            }
            match output {
                Output::Json => print_json(out, &alerts)?,
                Output::Simple => table(
                    out,
                    ["Alert name", "Start time", "State", "Summary"],
                    alerts.iter().map(|alert| {
                        [
                            alert
                                .fields
                                .labels
                                .get("alertname")
                                .map_or("", String::as_str),
                            &alert.fields.starts_at,
                            alert.status.state.as_str(),
                            alert
                                .fields
                                .annotations
                                .get("summary")
                                .map_or("", String::as_str),
                        ]
                    }),
                )?,
            }
        }
        Alert::Add {
            labels,
            annotation,
            start,
            end,
            generator_url,
        } => {
            let alert = AlertRequest {
                labels: labels.into_iter().collect(),
                annotations: annotation.into_iter().collect(),
                starts_at: start.map(|time| time.to_rfc3339()),
                ends_at: end.map(|time| time.to_rfc3339()),
                generator_url: generator_url.unwrap_or_default(),
            };
            api.post_alerts(&[alert]).await?;
        }
    }
    Ok(())
}

fn print_prediction(out: &mut impl Write, prediction: &Prediction) -> io::Result<()> {
    fn owner(team: &Option<alertmanager::team::TeamId>) -> &str {
        team.as_ref()
            .map_or("(general)", alertmanager::team::TeamId::as_str)
    }
    for error in &prediction.selector_errors {
        diagnostic(format_args!(
            "warning: selector failed for {}/{}: {}",
            owner(&error.team),
            error.node,
            error.message
        ));
    }
    let labels = prediction
        .groups
        .iter()
        .map(|group| {
            Ok((
                serde_json::to_string(&group.labels)?,
                serde_json::to_string(&group.route.receivers)?,
            ))
        })
        .collect::<serde_json::Result<Vec<_>>>()
        .map_err(io::Error::from)?;
    table(
        out,
        [
            "Team",
            "Receivers",
            "Node",
            "Group labels",
            "Group key",
            "Route ID",
        ],
        prediction
            .groups
            .iter()
            .zip(&labels)
            .map(|(group, (labels, receivers))| {
                let route = &group.route;
                [
                    owner(&route.team),
                    receivers,
                    &route.name,
                    labels,
                    &group.key,
                    &route.id,
                ]
            }),
    )
}

fn load_config(path: &Path) -> std::result::Result<LoadedConfig, config::ConfigError> {
    let config = config::load(path)?;
    for warning in &config.warnings {
        diagnostic(format_args!("{}: warning: {warning}", path.display()));
    }
    Ok(config)
}

fn report_config_error(error: config::ConfigError) {
    for problem in error.problems {
        diagnostic(format_args!("{problem}"));
    }
}

fn diagnostic(message: std::fmt::Arguments<'_>) {
    let _ = writeln!(io::stderr().lock(), "{message}");
}

fn required_text<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value
        .as_str()
        .ok_or_else(|| Error::Failed(format!("missing or invalid {field} in server response")))
}

fn cell(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

fn print_json(out: &mut impl Write, value: &impl serde::Serialize) -> io::Result<()> {
    serde_json::to_writer_pretty(&mut *out, value).map_err(io::Error::from)?;
    writeln!(out)
}

fn table<'a, const N: usize>(
    out: &mut impl Write,
    headings: [&str; N],
    rows: impl IntoIterator<Item = [&'a str; N]>,
) -> io::Result<()> {
    let rows: Vec<_> = rows
        .into_iter()
        .map(|row| row.map(|cell| cell.replace(['\r', '\n', '\t'], " ")))
        .collect();
    if rows.is_empty() {
        return Ok(());
    }
    let mut widths = headings.map(|heading| heading.chars().count());
    for row in &rows {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.chars().count());
        }
    }
    for row in
        std::iter::once(headings).chain(rows.iter().map(|row| row.each_ref().map(String::as_str)))
    {
        for (index, cell) in row.iter().enumerate() {
            if index + 1 == N {
                writeln!(out, "{cell}")?;
            } else {
                write!(out, "{cell:<width$}  ", width = widths[index])?;
            }
        }
    }
    Ok(())
}
