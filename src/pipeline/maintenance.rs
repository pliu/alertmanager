//! Periodic retention and removal from the current generation's indexes.
use super::{PipelineRuntime, lifecycle::wait_for_shutdown};
use std::{sync::Weak, time::Duration};
use tokio::{
    sync::watch,
    time::{Instant, MissedTickBehavior, interval_at},
};

const CLEANUP_INTERVAL: Duration = Duration::from_secs(60);
const PURGE_INTERVAL: Duration = Duration::from_secs(15 * 60);

pub(super) async fn maintain(
    runtime: Weak<PipelineRuntime>,
    mut stopping: watch::Receiver<bool>,
    started: Instant,
) {
    let mut cleanup = interval_at(started + CLEANUP_INTERVAL, CLEANUP_INTERVAL);
    let mut purge = interval_at(started + PURGE_INTERVAL, PURGE_INTERVAL);
    cleanup.set_missed_tick_behavior(MissedTickBehavior::Skip);
    purge.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        let purge_due = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut stopping) => break,
            _ = purge.tick() => true,
            _ = cleanup.tick() => false,
        };
        let Some(runtime) = runtime.upgrade() else {
            break;
        };
        if *stopping.borrow() {
            break;
        }
        let resources = &runtime.resources;
        if purge_due {
            if let Err(error) = resources.store.purge(resources.clock.now()).await {
                tracing::error!(%error, "failed to purge state store");
            }
        } else {
            runtime.collect_expired().await;
        }
    }
}

impl PipelineRuntime {
    pub(super) async fn collect_expired(&self) {
        let _generation = self.ingestion.exclusive().await;
        let resources = &self.resources;
        let existing = self
            .update_incoming(|pipeline| {
                let removed = resources.alerts.collect_garbage(resources.clock.now());
                let existing = resources.alerts.fingerprints();
                pipeline.dispatcher.collect(&removed, &existing);
                existing
            })
            .await;
        if let Some(existing) = existing {
            resources.silences.retain_cache(&existing);
        }
    }
}
