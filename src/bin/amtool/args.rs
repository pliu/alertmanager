use std::path::PathBuf;
use std::time::Duration;

use alertmanager::time::parse_duration;
use chrono::{DateTime, FixedOffset};
use clap::{Parser, Subcommand, ValueEnum};

#[derive(Parser)]
#[command(about = "Query Alertmanager, manage silences, and check configuration")]
pub(super) struct Args {
    /// Alertmanager URL (defaults to ALERTMANAGER_URL or http://localhost:9093)
    #[arg(long, global = true)]
    pub url: Option<String>,
    #[arg(long, global = true, value_enum, default_value = "simple")]
    pub output: Output,
    /// Timeout for each HTTP request
    #[arg(long, global = true, default_value = "30s", value_parser = positive_timeout)]
    pub timeout: Duration,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Clone, Copy, ValueEnum)]
pub(super) enum Output {
    Simple,
    Json,
}

fn positive_timeout(value: &str) -> Result<Duration, String> {
    let duration = parse_duration(value).map_err(|e| e.to_string())?;
    if duration.is_zero() {
        return Err("timeout must be positive".into());
    }
    Ok(duration)
}

type Assignment = (String, String);
type Timestamp = DateTime<FixedOffset>;

#[derive(Subcommand)]
pub(super) enum Command {
    #[command(subcommand)]
    Alert(Alert),
    #[command(subcommand)]
    Silence(Silence),
    CheckConfig {
        #[arg(required = true)]
        files: Vec<PathBuf>,
    },
    #[command(subcommand)]
    Config(Config),
    Status,
}

#[derive(Subcommand)]
pub(super) enum Alert {
    Query {
        #[arg(long)]
        team: Option<alertmanager::config::Scope>,
        selector: Option<String>,
        #[arg(long, value_name = "REGEX")]
        receiver: Option<String>,
        #[arg(long)]
        silenced: bool,
        #[arg(long)]
        inhibited: bool,
    },
    Add {
        #[arg(required = true, value_name = "NAME=VALUE", value_parser = assignment)]
        labels: Vec<Assignment>,
        #[arg(long, value_name = "NAME=VALUE", value_parser = assignment)]
        annotation: Vec<Assignment>,
        #[arg(long, value_name = "TIME", value_parser = DateTime::parse_from_rfc3339)]
        start: Option<Timestamp>,
        #[arg(long, value_name = "TIME", value_parser = DateTime::parse_from_rfc3339)]
        end: Option<Timestamp>,
        #[arg(long, value_name = "URL")]
        generator_url: Option<String>,
    },
}

#[derive(Subcommand)]
pub(super) enum Silence {
    Query {
        #[arg(long)]
        team: Option<alertmanager::config::Scope>,
        #[arg(long)]
        pending: bool,
        #[arg(long)]
        expired: bool,
        #[arg(long)]
        created_by: Option<String>,
        #[arg(long)]
        quiet: bool,
    },
    #[command(after_help = r#"Example:
  amtool silence add --team payments 'labels.cluster == "a" && labels.severity != "critical"' --comment "Upgrade" --duration 2h"#)]
    Add {
        #[arg(long)]
        team: alertmanager::config::Scope,
        selector: String,
        #[arg(long, value_name = "TEXT")]
        comment: String,
        /// Duration from the start time (defaults to 1h)
        #[arg(long, value_parser = parse_duration, conflicts_with = "end")]
        duration: Option<Duration>,
        #[arg(long, value_name = "TIME", value_parser = DateTime::parse_from_rfc3339)]
        start: Option<Timestamp>,
        #[arg(long, value_name = "TIME", value_parser = DateTime::parse_from_rfc3339)]
        end: Option<Timestamp>,
        #[arg(long)]
        author: Option<String>,
    },
    Update {
        id: String,
        /// Duration from now, or from the start time for a pending silence
        #[arg(long, value_parser = parse_duration, conflicts_with = "end")]
        duration: Option<Duration>,
        #[arg(long, value_name = "TIME", value_parser = DateTime::parse_from_rfc3339)]
        end: Option<Timestamp>,
        #[arg(long, value_name = "TEXT")]
        comment: Option<String>,
    },
    Expire {
        #[arg(required = true, value_name = "ID")]
        ids: Vec<String>,
    },
}

#[derive(Subcommand)]
pub(super) enum Config {
    Show,
    #[command(subcommand)]
    Routes(Routes),
}

#[derive(Subcommand)]
pub(super) enum Routes {
    /// Predict matching nodes, receivers and groups from local configuration files
    Test {
        #[arg(long, value_name = "FILE")]
        config_file: PathBuf,
        #[arg(required = true, value_name = "NAME=VALUE", value_parser = assignment)]
        labels: Vec<Assignment>,
    },
}

fn assignment(input: &str) -> Result<Assignment, &'static str> {
    match input.split_once('=') {
        Some((name, value)) if !name.is_empty() => Ok((name.into(), value.into())),
        _ => Err("expected NAME=VALUE with a nonempty name"),
    }
}
