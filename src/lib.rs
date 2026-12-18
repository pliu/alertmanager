// Shared HTTP fixtures also compile as integration tests.
#[cfg(test)]
extern crate self as alertmanager;

pub mod alerts;
pub mod api;
mod blocking;
pub mod config;
pub mod dispatch;
mod inhibition;
mod labels;
mod metrics;
pub mod notification_event;
mod notify;
pub mod pipeline;
mod publisher;
pub mod queue;
pub mod selector;
mod selector_diagnostics;
pub mod server;
pub mod silences;
pub mod store;
pub mod suppression;
pub mod team;
pub mod time;
mod ui;

/// Require an explicit HTTP authority before URL normalization can repair it.
pub fn parse_http_url(text: &str) -> Option<url::Url> {
    let (_, authority) = text.split_once("://")?;
    if authority.is_empty()
        || authority.starts_with(['/', '?', '#'])
        || text.contains(|ch: char| ch.is_whitespace() || ch.is_control() || ch == '\\')
    {
        return None;
    }
    url::Url::parse(text)
        .ok()
        .filter(|url| matches!(url.scheme(), "http" | "https") && url.has_host())
}
