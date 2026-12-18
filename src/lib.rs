// Shared HTTP fixtures also compile as integration tests.
#[cfg(test)]
extern crate self as alertmanager;

pub mod alerts;
pub mod api;
mod blocking;
pub mod config;
mod diagnostics;
pub mod dispatch;
pub mod inhibition;
mod labels;
mod metrics;
pub mod notification;
pub mod notify;
pub mod pipeline;
mod publisher;
pub mod queue;
pub mod selector;
pub mod server;
pub mod silences;
pub mod store;
pub mod suppression;
pub mod time;
mod ui;
