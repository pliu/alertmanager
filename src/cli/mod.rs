mod args;
mod client;
mod silences;

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::Path;
use std::process::ExitCode;

use alertmanager::alerts::LabelSet;
use alertmanager::config::{self, Config as LoadedConfig, RouteConfig};
use alertmanager::dispatch::Router;
use clap::Parser;
use serde_json::{Value, json};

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

pub(super) async fn run() -> ExitCode {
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
                                route_count(&config.route),
                                config.receivers.len(),
                                config.inhibit_rules.len()
                            )
                        });
                    }
                    Err(error) => {
                        report_config_error(&file, error);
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
                report_config_error(&config_file, error);
                Error::Reported
            })?;
            let labels = LabelSet::new(labels.into_iter().collect())
                .map_err(|error| Error::Failed(error.to_string()))?;
            let routes = Router::new(&config.route).find(&labels);
            table(
                out,
                ["Receiver", "Route ID"],
                routes.iter().map(|route| [&*route.receiver, &*route.id]),
            )?;
        }
        Command::Alert(alert) => alerts(&connect()?, args.output, alert, out).await?,
        Command::Silence(silence) => silences::run(&connect()?, args.output, silence, out).await?,
        Command::Config(Config::Show) => {
            let status = connect()?.get(&["status"], &[]).await?;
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
            let status = connect()?.get(&["status"], &[]).await?;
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
            if let Some(selector) = &selector {
                query.push(("filter", selector));
            }
            if let Some(receiver) = &receiver {
                query.push(("receiver", receiver));
            }
            let alerts = api.get(&["alerts"], &query).await?;
            let mut alerts = into_array(alerts)?;
            if silenced != inhibited {
                let field = if silenced {
                    "silencedBy"
                } else {
                    "inhibitedBy"
                };
                alerts.retain(|alert| {
                    let status = &alert["status"];
                    status["state"] == "active"
                        || status[field].as_array().is_some_and(|ids| !ids.is_empty())
                });
            }
            match output {
                Output::Json => print_json(out, &Value::Array(alerts))?,
                Output::Simple => table(
                    out,
                    ["Alert name", "Start time", "State", "Summary"],
                    alerts.iter().map(|alert| {
                        [
                            cell(&alert["labels"]["alertname"]),
                            cell(&alert["startsAt"]),
                            cell(&alert["status"]["state"]),
                            cell(&alert["annotations"]["summary"]),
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
            let mut alert = json!({
                "labels": labels.into_iter().collect::<BTreeMap<_, _>>(),
                "annotations": annotation.into_iter().collect::<BTreeMap<_, _>>(),
                "startsAt": start.map(|time| time.to_rfc3339()),
                "endsAt": end.map(|time| time.to_rfc3339()),
            });
            if let Some(url) = generator_url {
                alert["generatorURL"] = json!(url);
            }
            api.post_alerts(json!([alert])).await?;
        }
    }
    Ok(())
}

fn load_config(path: &Path) -> std::result::Result<LoadedConfig, config::ConfigError> {
    let config = config::load(path)?;
    for warning in &config.warnings {
        diagnostic(format_args!("{}: warning: {warning}", path.display()));
    }
    Ok(config)
}

fn report_config_error(path: &Path, error: config::ConfigError) {
    for problem in error.problems {
        diagnostic(format_args!("{}: {problem}", path.display()));
    }
}

fn route_count(route: &RouteConfig) -> usize {
    1 + route.routes.iter().map(route_count).sum::<usize>()
}

fn diagnostic(message: std::fmt::Arguments<'_>) {
    let _ = writeln!(io::stderr().lock(), "{message}");
}

fn into_array(value: Value) -> Result<Vec<Value>> {
    match value {
        Value::Array(items) => Ok(items),
        _ => Err(Error::Failed("expected a JSON array from server".into())),
    }
}

fn required_text<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value
        .as_str()
        .ok_or_else(|| Error::Failed(format!("missing or invalid {field} in server response")))
}

fn cell(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

fn print_json(out: &mut impl Write, value: &Value) -> io::Result<()> {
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
