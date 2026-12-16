//! Group timers, flush deadlines and cancellation.
use super::{DispatchMode, DispatchState, Dispatcher, Flush, Group, QueueWait};
use std::{collections::btree_map::Entry, future::pending, sync::Arc, time::Duration};
use tokio::sync::{Notify, watch};
use tokio::time::{Instant, sleep_until};

enum FlushResult {
    Delivered,
    Failed,
    Interrupted,
}

impl Dispatcher {
    pub(super) fn start_group(&self, key: &str, group: &Group) {
        tokio::spawn(Arc::clone(&self.state).run_group(
            self.mode.subscribe(),
            key.to_owned(),
            group.next_flush,
            group.wake.clone(),
        ));
    }
}

impl DispatchState {
    async fn run_group(
        self: Arc<Self>,
        mut shutdown: watch::Receiver<DispatchMode>,
        key: String,
        mut next_flush: Option<Instant>,
        wake: Arc<Notify>,
    ) {
        let mut waiting = true;
        loop {
            let early = tokio::select! {
                biased;
                _ = stopping(&mut shutdown) => return,
                _ = wait_until(next_flush) => false,
                _ = wake.notified(), if waiting => true,
            };

            let (started_at, mut flush, first) = {
                let mut groups = self.groups();
                // Share the lock with stop so a flush can only start while running.
                if !matches!(*shutdown.borrow(), DispatchMode::Running) {
                    return;
                }
                let group = groups.get_mut(&key).expect("active group");
                let first = std::mem::take(&mut group.first);
                waiting = false;
                let started_at = Instant::now();
                let flush = Flush {
                    group_key: key.clone(),
                    group_labels: group.labels.clone(),
                    route: Arc::clone(&group.route),
                    alerts: group.alerts.values().cloned().collect(),
                    now: self.clock.now(),
                };
                (started_at, flush, first)
            };
            flush
                .alerts
                .sort_unstable_by_key(|alert| (alert.starts_at, alert.labels.fingerprint()));
            let resolved = flush
                .alerts
                .iter()
                .filter(|alert| !alert.is_firing(flush.now))
                .map(|alert| (alert.labels.fingerprint(), alert.revision))
                .collect::<Vec<_>>();
            let interval = flush.route.group_interval;
            if !early || first {
                next_flush = started_at.checked_add(interval);
            }
            let deadline = started_at.checked_add(interval.max(Duration::from_secs(10)));
            let result = self.flush(flush, deadline, &mut shutdown).await;
            let mut groups = self.groups();
            let group = groups.get_mut(&key).expect("group has a running timer");
            if matches!(result, FlushResult::Interrupted) {
                group.next_flush = Some(Instant::now());
                return;
            }
            group.next_flush = next_flush;
            if matches!(result, FlushResult::Delivered) {
                for (fingerprint, revision) in resolved {
                    if let Entry::Occupied(entry) = group.alerts.entry(fingerprint)
                        && entry.get().revision == revision
                    {
                        entry.remove();
                    }
                }
                if group.alerts.is_empty() {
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
        let queue = Arc::new(QueueWait::default());
        let tracked = queue.clone();
        let mut task = tokio::spawn(async move {
            match notifier.flush_tracked(flush, &tracked).await {
                Ok(()) => true,
                Err(error) => {
                    for (integration, reason) in error.failures {
                        tracing::warn!(%integration, %reason, "notification flush failed");
                    }
                    false
                }
            }
        });
        let grace_over = async {
            if let Some(DispatchMode::Stopping { deadline }) = stopping(shutdown).await {
                wait_until(deadline).await;
            }
        };
        let result = tokio::select! {
            biased;
            result = &mut task => Ok(result),
            _ = grace_over => Err(FlushResult::Interrupted),
            _ = async {
                wait_until(deadline).await;
                if let Some(end) = deadline.and_then(|t| t.checked_add(queue.allowance())) {
                    wait_until(Some(end)).await;
                }
            } => Err(FlushResult::Failed),
        };
        let result = match result {
            Ok(result) => result,
            Err(cancelled) => {
                task.abort();
                match task.await {
                    Err(e) if e.is_cancelled() => return cancelled,
                    result => result,
                }
            }
        };
        match result {
            Ok(true) => FlushResult::Delivered,
            Ok(false) => FlushResult::Failed,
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

async fn wait_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => pending().await,
    }
}
