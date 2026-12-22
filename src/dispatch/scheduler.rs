//! Group timers, flush deadlines and cancellation.
use super::{DispatchMode, DispatchState, Dispatcher, Flush, Group};
use std::{collections::btree_map::Entry, future::pending, sync::Arc, time::Duration};
use tokio::sync::{Notify, watch};
use tokio::time::{Instant, sleep_until};

enum FlushResult {
    Completed,
    Failed,
    Interrupted,
}

impl Dispatcher {
    pub(super) fn start_group(&self, key: &str, group: &Group) {
        tokio::spawn(Arc::clone(&self.state).run_group(
            self.mode.subscribe(),
            key.to_owned(),
            group.next_flush,
            group.initial_wake.clone(),
        ));
    }
}

impl DispatchState {
    async fn run_group(
        self: Arc<Self>,
        mut shutdown: watch::Receiver<DispatchMode>,
        key: String,
        mut next_flush: Option<Instant>,
        mut initial_wake: Option<Arc<Notify>>,
    ) {
        loop {
            tokio::select! {
                biased;
                _ = stopping(&mut shutdown) => return,
                _ = wait_until(next_flush) => {},
                _ = wait_for_initial_wake(initial_wake.take()) => {},
            }

            let (started_at, flush) = {
                let mut groups = self.groups();
                // Share the lock with stop so a flush can only start while running.
                if !matches!(*shutdown.borrow(), DispatchMode::Running) {
                    return;
                }
                let group = groups.get_mut(&key).expect("active group");
                group.initial_wake = None;
                let started_at = Instant::now();
                let flush = Flush {
                    sources: self.inhibitor.snapshot(),
                    group_key: key.clone(),
                    group_labels: group.labels.clone(),
                    route: Arc::clone(&group.route),
                    alerts: group.alerts().cloned().collect(),
                    now: self.clock.now(),
                };
                (started_at, flush)
            };
            let resolved = flush
                .alerts
                .iter()
                .filter(|alert| !alert.is_firing(flush.now))
                .map(|alert| {
                    // Pin the observation before publishing. A clock rollback
                    // cannot reopen this revision on another branch or reload.
                    alert.expired.get_or_init(|| ());
                    (alert.labels.fingerprint(), alert.revision)
                })
                .collect::<Vec<_>>();
            let interval = flush.route.group_interval;
            next_flush = started_at.checked_add(interval);
            let deadline = started_at.checked_add(interval.max(Duration::from_secs(10)));
            let result = self.flush(flush, deadline, &mut shutdown).await;
            let mut groups = self.groups();
            let group = groups.get_mut(&key).expect("group has a running timer");
            if matches!(result, FlushResult::Interrupted) {
                group.next_flush = Some(Instant::now());
                return;
            }
            group.next_flush = next_flush;
            if matches!(result, FlushResult::Completed) {
                for (fingerprint, revision) in resolved {
                    if let Entry::Occupied(entry) = group.members.entry(fingerprint)
                        && entry.get().alert.revision == revision
                    {
                        entry.remove();
                    }
                }
                if group.members.is_empty() {
                    groups.remove(&key);
                    return;
                }
            }
        }
    }

    async fn flush(
        &self,
        flush: Flush,
        deadline: Option<Instant>,
        shutdown: &mut watch::Receiver<DispatchMode>,
    ) -> FlushResult {
        let key = flush.group_key.clone();
        let notifier = Arc::clone(&self.notifier);
        let mut task = tokio::spawn(async move { notifier.flush_until(flush, deadline).await });
        let grace_over = async {
            if let Some(DispatchMode::Stopping { deadline }) = stopping(shutdown).await {
                wait_until(deadline).await;
            }
        };
        let result = tokio::select! {
            biased;
            result = &mut task => result,
            _ = grace_over => {
                task.abort();
                match task.await {
                    Err(e) if e.is_cancelled() => return FlushResult::Interrupted,
                    result => result,
                }
            }
        };
        match result {
            Ok(Ok(())) => FlushResult::Completed,
            Ok(Err(reason)) => {
                tracing::warn!(%reason, "notification flush failed");
                FlushResult::Failed
            }
            Err(panic) => {
                if panic.is_panic() {
                    tracing::error!(group_key = %key, error = %panic, "flusher panicked");
                }
                FlushResult::Failed
            }
        }
    }
}

async fn stopping(shutdown: &mut watch::Receiver<DispatchMode>) -> Option<DispatchMode> {
    shutdown
        .wait_for(|state| matches!(state, DispatchMode::Stopping { .. }))
        .await
        .ok()
        .map(|state| *state)
}

async fn wait_for_initial_wake(wake: Option<Arc<Notify>>) {
    match wake {
        Some(wake) => wake.notified().await,
        None => pending().await,
    }
}

pub(super) async fn wait_until(deadline: Option<Instant>) {
    match deadline {
        // An elapsed deadline (including group_wait: 0s) is ready now.
        // Registering a timer can round it up to the next millisecond.
        Some(deadline) if deadline <= Instant::now() => (),
        Some(deadline) => sleep_until(deadline).await,
        None => pending().await,
    }
}
