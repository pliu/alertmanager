use std::collections::{BTreeSet, VecDeque};
use std::future::pending;
use std::sync::Barrier;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use chrono::TimeDelta;
use tokio::sync::mpsc;
use tokio::time::{advance, sleep};

use super::*;
use crate::alerts::test_support::labels;
use crate::config::{GroupBy, RouteConfig};
use crate::selector::Selector;
use crate::selector_diagnostics::test_support::capture_logs;
use crate::time::TokioClock;

const EPOCH: DateTime<Utc> = DateTime::UNIX_EPOCH;

fn seconds(s: u64) -> Duration {
    Duration::from_secs(s)
}

pub(super) fn at(s: i64) -> DateTime<Utc> {
    EPOCH + TimeDelta::seconds(s)
}

pub(super) fn route(wait: u64, interval: u64) -> RouteConfig {
    RouteConfig {
        options: crate::config::RouteOptions {
            group_wait: seconds(wait),
            group_interval: seconds(interval),
            ..Default::default()
        },
        ..RouteConfig::default()
    }
}

pub(super) fn alert(name: &str, revision: u64, start: i64, end: i64) -> Arc<Alert> {
    Arc::new(Alert {
        labels: Arc::new(labels(&[("alertname", name)])),
        annotations: BTreeMap::new(),
        generator_url: String::new(),
        starts_at: at(start),
        ends_at: at(end),
        ends_at_defaulted: false,
        refired: false,
        expired: Default::default(),
        updated_at: EPOCH,
        revision,
    })
}

enum Step {
    SuccessAfter(u64),
    Fail,
    Hang,
    Panic,
    PanicOnCancel,
}

struct ScriptedFlusher {
    steps: Mutex<VecDeque<Step>>,
    started: mpsc::UnboundedSender<Flush>,
    active: AtomicUsize,
}

struct ActiveFlush<'a>(&'a AtomicUsize);

impl Drop for ActiveFlush<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct PanicOnDrop;

impl Drop for PanicOnDrop {
    fn drop(&mut self) {
        panic!("test flusher panicked on cancellation");
    }
}

#[async_trait]
impl Flusher for ScriptedFlusher {
    async fn try_flush(&self, flush: Flush) -> Result<FlushOutcome, FlushError> {
        assert_eq!(self.active.fetch_add(1, Ordering::SeqCst), 0);
        let _active = ActiveFlush(&self.active);
        self.started.send(flush).unwrap();
        let step = self.steps.lock().unwrap().pop_front();
        match step {
            Some(Step::SuccessAfter(s)) => sleep(seconds(s)).await,
            Some(Step::Fail) => {
                return Err(FlushError("failed".into()));
            }
            Some(Step::Hang) => pending::<()>().await,
            Some(Step::Panic) => panic!("test flusher panicked"),
            Some(Step::PanicOnCancel) => {
                let _panic_on_drop = PanicOnDrop;
                pending::<()>().await;
            }
            None => {}
        }
        Ok(FlushOutcome::Skipped)
    }
}

fn scripted(
    route: RouteConfig,
    steps: impl Into<VecDeque<Step>>,
) -> (
    Dispatcher,
    Arc<ScriptedFlusher>,
    mpsc::UnboundedReceiver<Flush>,
) {
    let result = staged(route, steps);
    result.0.activate(&Deadlines::new());
    result
}

fn staged(
    route: RouteConfig,
    steps: impl Into<VecDeque<Step>>,
) -> (
    Dispatcher,
    Arc<ScriptedFlusher>,
    mpsc::UnboundedReceiver<Flush>,
) {
    let (started, receiver) = mpsc::unbounded_channel();
    let flusher = Arc::new(ScriptedFlusher {
        steps: Mutex::new(steps.into()),
        started,
        active: AtomicUsize::new(0),
    });
    let dispatcher = Dispatcher::staged(
        Arc::new(Router::from_roots(
            &route,
            std::iter::empty(),
            Default::default(),
        )),
        flusher.clone(),
        Arc::new(TokioClock::new(EPOCH)),
        Inhibitor::new(vec![]),
    );
    (dispatcher, flusher, receiver)
}

async fn tick(s: u64) {
    advance(seconds(s)).await;
    tokio::task::yield_now().await;
}

#[tokio::test(start_paused = true)]
async fn zero_group_wait_does_not_round_up_to_the_next_timer_tick() {
    let (dispatcher, _, mut flushes) = scripted(route(0, 5), []);
    advance(Duration::from_micros(100)).await;
    let start = Instant::now();
    dispatcher.insert(alert("fresh", 1, 0, 500));
    flushes.recv().await.unwrap();
    assert_eq!(Instant::now(), start);
    dispatcher.stop(Duration::ZERO).await;
}

#[tokio::test(start_paused = true)]
async fn first_three_flushes_wait_from_group_creation_then_run_start_to_start() {
    let (dispatcher, _, mut flushes) = scripted(route(5, 8), [Step::SuccessAfter(3)]);
    dispatcher.insert(alert("fresh", 1, 0, 500));

    tick(4).await;
    assert!(flushes.try_recv().is_err());
    assert_eq!(flushes.recv().await.unwrap().now, at(5));
    assert_eq!(flushes.recv().await.unwrap().now, at(13));
    assert_eq!(flushes.recv().await.unwrap().now, at(21));
    assert_eq!(dispatcher.stop_and_collect(Duration::ZERO).await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn group_wait_preserves_durations_longer_than_tokio_sleep_caps() {
    const WAIT: u64 = 31 * 365 * 24 * 60 * 60;
    let (dispatcher, _, mut flushes) = scripted(route(WAIT, 1), []);
    dispatcher.insert(alert("resolved", 1, -2, 0));

    assert_eq!(flushes.recv().await.unwrap().now, at(WAIT as i64));
    assert!(dispatcher.stop_and_collect(seconds(1)).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn slow_flush_restarts_immediately_and_resets_the_schedule() {
    let (dispatcher, _, mut flushes) = scripted(route(1, 2), [Step::SuccessAfter(7)]);
    dispatcher.insert(alert("slow", 1, -1, 500));

    assert_eq!(flushes.recv().await.unwrap().now, at(1));
    assert_eq!(flushes.recv().await.unwrap().now, at(8));
    assert_eq!(flushes.recv().await.unwrap().now, at(10));
    assert_eq!(dispatcher.stop_and_collect(Duration::ZERO).await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn cancels_flush_after_the_longer_of_the_interval_and_ten_seconds() {
    for (interval, limit) in [(2, 10), (15, 15)] {
        let (dispatcher, flusher, mut flushes) = scripted(route(1, interval), [Step::Hang]);
        dispatcher.insert(alert("resolved", 1, -2, -1));

        assert_eq!(flushes.recv().await.unwrap().now, at(1));
        tick(limit as u64 - 1).await;
        assert!(flushes.try_recv().is_err());
        assert_eq!(flusher.active.load(Ordering::SeqCst), 1);
        let retried = flushes.recv().await.unwrap();
        assert_eq!(retried.now, at(1 + limit));
        assert_eq!(retried.alerts[0].revision, 1);
        assert!(dispatcher.groups().is_empty());
        assert!(dispatcher.stop_and_collect(Duration::ZERO).await.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn failed_flush_keeps_alerts_and_success_removes_only_unchanged_resolved_alerts() {
    let (dispatcher, _, mut flushes) = scripted(route(1, 5), [Step::Fail, Step::SuccessAfter(3)]);
    let resolved = alert("resolved", 1, -5, 0);
    let updating = alert("updating", 2, -5, 0);
    let expiring = alert("expiring", 3, -6, 7);
    for alert in [resolved, updating.clone(), expiring] {
        dispatcher.insert(alert);
    }
    let failed = flushes.recv().await.unwrap();
    let mut revisions = failed.alerts.iter().map(|a| a.revision).collect::<Vec<_>>();
    revisions.sort_unstable();
    assert_eq!(revisions, [1, 2, 3]);
    assert_eq!(dispatcher.groups()[0].alerts.len(), 3);

    let retry = flushes.recv().await.unwrap();
    assert_eq!(failed.now, at(0));
    assert_eq!(retry.now, at(5));
    assert_eq!(retry.alerts.len(), 3);
    dispatcher.insert(alert("updating", 4, -5, 500));
    dispatcher.insert(updating);
    tick(3).await;

    let mut remaining = dispatcher.groups()[0]
        .alerts
        .iter()
        .map(|alert| alert.revision)
        .collect::<Vec<_>>();
    remaining.sort_unstable();
    assert_eq!(remaining, [3, 4]);
    assert_eq!(flushes.recv().await.unwrap().now, at(10));
    let remaining = dispatcher.stop_and_collect(Duration::ZERO).await;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].revision, 4);
}

#[tokio::test(start_paused = true)]
async fn logs_flusher_panics_and_retries_the_group() {
    let (log, _guard) = capture_logs();
    for (step, retry, message) in [
        (
            Step::PanicOnCancel,
            11,
            "test flusher panicked on cancellation",
        ),
        (Step::Panic, 6, "test flusher panicked"),
    ] {
        let (dispatcher, _, mut flushes) = scripted(route(1, 5), [step]);
        dispatcher.insert(alert("resolved", 1, -2, 0));

        assert_eq!(flushes.recv().await.unwrap().now, at(1));
        assert_eq!(dispatcher.groups()[0].alerts.len(), 1);
        let retried = flushes.recv().await.unwrap();
        assert_eq!(retried.now, at(retry));
        assert_eq!(retried.alerts[0].revision, 1);
        let logged = log.text();
        assert!(logged.lines().last().unwrap().contains(message));
        assert!(dispatcher.groups().is_empty());
        assert!(dispatcher.stop_and_collect(Duration::ZERO).await.is_empty());
    }
    assert_eq!(log.text().matches("flusher panicked group_key=").count(), 2);
}

#[tokio::test(start_paused = true)]
async fn stop_keeps_the_result_of_a_flush_that_finishes_within_grace() {
    let (dispatcher, flusher, mut flushes) = scripted(route(1, 2), [Step::SuccessAfter(4)]);
    dispatcher.insert(alert("resolved", 1, -2, 0));
    dispatcher.insert(alert("firing", 2, 0, 500));
    assert_eq!(flushes.recv().await.unwrap().now, at(1));

    let start = Instant::now();
    let remaining = dispatcher.stop_and_collect(seconds(6)).await;
    assert_eq!(start.elapsed(), seconds(4));
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].revision, 2);
    assert_eq!(flusher.active.load(Ordering::SeqCst), 0);
    assert!(flushes.try_recv().is_err());
    assert!(dispatcher.groups().is_empty());
    dispatcher.insert(alert("ignored", 3, -1, 500));
    assert!(dispatcher.groups().is_empty());
    assert!(dispatcher.stop_and_collect(seconds(2)).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn stop_cancels_an_overdue_flush_at_the_shared_grace_deadline() {
    let (dispatcher, flusher, mut flushes) = scripted(route(1, 2), [Step::Hang]);
    dispatcher.insert(alert("resolved", 1, -2, 0));
    assert_eq!(flushes.recv().await.unwrap().now, at(1));

    let start = Instant::now();
    let remaining = dispatcher.stop_and_collect(seconds(3)).await;
    assert_eq!(start.elapsed(), seconds(3));
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].revision, 1);
    assert_eq!(flusher.active.load(Ordering::SeqCst), 0);
    assert!(flushes.try_recv().is_err());
    assert!(dispatcher.groups().is_empty());
}

#[tokio::test(start_paused = true)]
async fn routes_an_alert_to_two_groups_and_deduplicates_the_latest_revision_at_stop() {
    let mut root = route(10, 20);
    let first = RouteConfig {
        name: "by-name".into(),
        selector: Some(Selector::compile("true").unwrap()),
        continue_matching: true,
        options: crate::config::RouteOptions {
            group_by: GroupBy::All,
            ..route(10, 20).options
        },
        ..route(10, 20)
    };
    let second = RouteConfig {
        name: "all".into(),
        selector: Some(Selector::compile("true").unwrap()),
        ..route(10, 20)
    };
    root.routes = vec![first.into(), second.into()];
    let (dispatcher, _, mut flushes) = scripted(root, []);
    let latest = alert("both", 2, -2, 500);
    dispatcher.insert(latest.clone());
    dispatcher.insert(alert("both", 1, -2, 0));

    let groups = dispatcher.groups();
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].key, "shared/all:{}");
    assert!(groups[0].labels.is_empty());
    assert_eq!(groups[1].key, r#"shared/by-name:{alertname="both"}"#);
    assert_eq!(groups[1].labels["alertname"], "both");
    for group in groups {
        assert_eq!(group.alerts.len(), 1);
        assert!(Arc::ptr_eq(&group.alerts[0], &latest));
    }
    let remaining = dispatcher.stop_and_collect(seconds(30)).await;
    assert_eq!(remaining.len(), 1);
    assert!(Arc::ptr_eq(&remaining[0], &latest));
    tick(30).await;
    assert!(flushes.try_recv().is_err());
}

struct RacingFlusher {
    barrier: Arc<Barrier>,
    seen: mpsc::UnboundedSender<Fingerprint>,
    first: bool,
}

#[async_trait]
impl Flusher for Mutex<RacingFlusher> {
    async fn try_flush(&self, flush: Flush) -> Result<FlushOutcome, FlushError> {
        let mut state = self.lock().unwrap();
        if state.first {
            state.first = false;
            state.barrier.wait();
        }
        for alert in flush.alerts {
            state.seen.send(alert.labels.fingerprint()).unwrap();
        }
        Ok(FlushOutcome::Skipped)
    }
}

#[test]
fn concurrent_inserts_during_empty_group_removal_are_all_flushed() {
    const WRITERS: usize = 8;
    const GROUPS: usize = 64;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    let barrier = Arc::new(Barrier::new(WRITERS + 1));
    let (seen, mut flushed) = mpsc::unbounded_channel();
    let config = RouteConfig {
        options: crate::config::RouteOptions {
            group_by: GroupBy::Labels(BTreeSet::from(["cluster".into()])),
            ..route(1, 1).options
        },
        ..route(1, 1)
    };
    let with_cluster = |cluster: usize, name: &str| {
        let mut alert = (*alert(name, 1, -2, 0)).clone();
        alert.labels = Arc::new(labels(&[
            ("cluster", &cluster.to_string()),
            ("alertname", name),
        ]));
        Arc::new(alert)
    };

    let dispatcher = Arc::new(Dispatcher::new(
        Arc::new(Router::from_roots(
            &config,
            std::iter::empty(),
            Default::default(),
        )),
        Arc::new(Mutex::new(RacingFlusher {
            barrier: barrier.clone(),
            seen,
            first: true,
        })),
        {
            let _runtime = runtime.enter();
            Arc::new(TokioClock::new(EPOCH))
        },
    ));
    let expected = thread::scope(|scope| {
        let (done, mut writers_done) = mpsc::unbounded_channel();
        let mut expected = BTreeSet::new();
        for writer in 0..WRITERS {
            let alerts: Vec<_> = (0..GROUPS)
                .map(|cluster| with_cluster(cluster, &format!("writer-{writer}")))
                .collect();
            expected.extend(alerts.iter().map(|alert| alert.labels.fingerprint()));
            let barrier = &barrier;
            let dispatcher = &dispatcher;
            let handle = runtime.handle().clone();
            let done = done.clone();
            scope.spawn(move || {
                let _runtime = handle.enter();
                barrier.wait();
                for alert in alerts {
                    dispatcher.insert(alert);
                }
                done.send(()).unwrap();
            });
        }
        drop(done);

        runtime.block_on(async {
            for cluster in 0..GROUPS {
                let seed = with_cluster(cluster, "seed");
                expected.insert(seed.labels.fingerprint());
                dispatcher.insert(seed);
            }
            while writers_done.recv().await.is_some() {}
            sleep(seconds(4)).await;
        });
        expected
    });

    let mut observed = BTreeSet::new();
    while let Ok(fingerprint) = flushed.try_recv() {
        assert!(observed.insert(fingerprint));
    }
    assert_eq!(observed, expected);
    assert!(dispatcher.groups().is_empty());
    assert!(
        runtime
            .block_on(dispatcher.stop_and_collect(Duration::ZERO))
            .is_empty()
    );
}

#[tokio::test(start_paused = true)]
async fn repeated_reloads_cannot_postpone_first_notification() {
    let start = Instant::now();
    let (mut dispatcher, _, mut flushes) = scripted(route(10, 20), []);
    dispatcher.insert(alert("important", 1, 0, 11));
    for _ in 0..3 {
        tick(3).await;
        assert!(flushes.try_recv().is_err());
        let old = dispatcher;
        (dispatcher, _, flushes) = staged(route(10, 20), []);
        dispatcher.reload_from(&old, Duration::ZERO).await;
    }
    let flush = flushes.recv().await.unwrap();
    assert_eq!(start.elapsed(), seconds(10));
    assert!(flush.alerts[0].is_firing(flush.now));
    dispatcher.stop(Duration::ZERO).await;
}

#[tokio::test(start_paused = true)]
async fn aged_firing_member_skips_initial_wait_and_reload_keeps_the_interval() {
    let start = Instant::now();
    let (dispatcher, _, mut flushes) = scripted(route(5, 20), []);
    let alerts = vec![alert("fresh", 1, 0, 100), alert("old", 2, -60, 1)];
    dispatcher.publish(dispatcher.planner.route(alerts));
    let initial = flushes.recv().await.unwrap();
    assert_eq!(initial.now, at(0));
    assert_eq!(initial.alerts.len(), 2);
    assert!(initial.alerts[0].is_firing(initial.now));
    tick(2).await;
    let (next, _, mut flushes) = staged(route(5, 20), []);
    next.reload_from(&dispatcher, seconds(1)).await;
    let _ = flushes.recv().await.unwrap();
    assert_eq!(start.elapsed(), seconds(20));
    next.stop(Duration::ZERO).await;
}

#[tokio::test(start_paused = true)]
async fn later_aged_member_advances_only_the_initial_wait() {
    let (dispatcher, _, mut flushes) = scripted(route(10, 20), []);
    dispatcher.insert(alert("fresh", 1, 0, 90));
    tick(1).await;
    dispatcher.insert(alert("old", 2, -100, 3));
    let initial = flushes.recv().await.unwrap();
    assert_eq!(initial.now, at(1));
    assert_eq!(initial.alerts.len(), 2);
    dispatcher.insert(alert("another", 3, -60, 100));
    assert_eq!(flushes.recv().await.unwrap().now, at(21));
    dispatcher.stop(Duration::ZERO).await;
}

#[tokio::test(start_paused = true)]
async fn reload_retries_an_interrupted_flush_immediately() {
    let start = Instant::now();
    let (dispatcher, _, mut flushes) = scripted(route(0, 300), [Step::Hang]);
    dispatcher.insert(alert("page", 1, 0, 30));
    flushes.recv().await.unwrap();
    let (next, _, mut flushes) = staged(route(0, 300), []);
    next.reload_from(&dispatcher, seconds(5)).await;
    flushes.recv().await.unwrap();
    assert_eq!(start.elapsed(), seconds(5));
    next.stop(Duration::ZERO).await;
}

#[tokio::test(start_paused = true)]
async fn activation_keeps_members_that_expire_while_a_route_is_being_restored() {
    let (old, _, mut sent) = scripted(route(0, 30), [Step::SuccessAfter(3)]);
    old.insert(alert("other", 1, 0, 60));
    sent.recv().await.unwrap();
    let mut restored = route(0, 30);
    restored.name = "restored".into();
    let (next, _, mut flushes) = staged(restored, []);
    next.stage_from(&old, vec![alert("expires", 2, 0, 1)], EPOCH)
        .await
        .unwrap();
    old.begin_drain(seconds(5));
    next.activate(&old.finish_drain().await);
    let check = flushes.recv().await.unwrap();
    assert!(
        check
            .alerts
            .iter()
            .any(|a| a.revision == 2 && !a.is_firing(check.now))
    );
    next.stop(Duration::ZERO).await;
}

#[tokio::test(start_paused = true)]
async fn activation_discards_completed_resolutions_but_keeps_new_revisions() {
    let (old, _, mut sent) = scripted(route(0, 30), [Step::SuccessAfter(3)]);
    old.publish(
        old.planner
            .route([alert("done", 1, -5, 0), alert("updated", 2, -5, 0)]),
    );
    sent.recv().await.unwrap();
    let (next, _, mut flushes) = staged(route(0, 30), []);
    next.stage_from(&old, Vec::new(), EPOCH).await.unwrap();
    // An exact replay is already covered by the old flush. A metadata
    // correction is a new revision that the old dispatcher never saw.
    next.insert(alert("done", 3, -5, 0));
    let mut corrected = alert("updated", 4, -5, 0);
    Arc::make_mut(&mut corrected).generator_url = "corrected".into();
    next.insert(corrected);
    next.insert(alert("new", 5, -5, 0));
    // This member was last seen on a different branch before the drain.
    // Its stored revision predates both inherited members.
    next.insert(alert("replayed", 1, -5, 0));
    old.begin_drain(seconds(5));
    let after = old.finish_drain().await;
    assert!(after.is_empty());
    assert!(flushes.try_recv().is_err());
    next.activate(&after);
    let sent = flushes.recv().await.unwrap();
    let revisions: BTreeSet<_> = sent.alerts.iter().map(|a| a.revision).collect();
    assert_eq!(revisions, BTreeSet::from([1, 4, 5]));
    next.stop(Duration::ZERO).await;
}

#[tokio::test(start_paused = true)]
async fn staged_group_wait_starts_at_ingestion_and_elapsed_wait_fires_on_activation() {
    let (next, _, mut flushes) = staged(route(3, 30), []);
    let (old, _, _) = scripted(route(3, 30), []);
    next.stage_from(&old, vec![], EPOCH).await.unwrap();
    tick(1).await;
    next.insert(alert("fresh", 1, 1, 90));
    tick(5).await;
    assert!(flushes.try_recv().is_err());
    next.activate(&Deadlines::new());
    assert_eq!(flushes.recv().await.unwrap().now, at(6));
    next.stop(Duration::ZERO).await;
}

#[tokio::test]
async fn parallel_plans_preserve_input_order_and_reuse_cached_and_duplicate_matches() {
    let (mut dispatcher, _, _) = scripted(route(30, 60), []);
    let root = route(30, 60);
    let mut team = route(30, 60);
    let mut branch = route(30, 60);
    branch.selector = Some(Selector::compile(r#"labels.alertname.startsWith("match")"#).unwrap());
    branch.options.group_by = GroupBy::All;
    team.routes.push(branch.into());
    let ids: Vec<_> = (0..16)
        .map(|n| crate::team::TeamId::parse(&format!("t{n}")).unwrap())
        .collect();
    dispatcher.planner.router = Arc::new(Router::from_roots(
        &root,
        ids.iter().map(|id| (id, &team)),
        Default::default(),
    ));

    let cached = alert("match-cached", 0, 0, 60);
    let seeded = dispatcher.planner.route([cached.clone()]);
    dispatcher.planner.cache_routes(&seeded, EPOCH);
    let mut inputs = vec![(*cached).clone()];
    // Enough distinct labels to split the uncached work across workers.
    for n in 1..=513 {
        let prefix = if n % 2 == 0 { "match" } else { "fallback" };
        inputs.push((*alert(&format!("{prefix}-{n}"), n, 0, 60)).clone());
    }
    let mut duplicate = inputs[2].clone();
    duplicate.revision = 514;
    inputs.push(duplicate);
    let batch = dispatcher.planner.plan(inputs).await.unwrap();
    assert_eq!(batch.len(), 515);
    assert!(Arc::ptr_eq(&batch[0].1, &seeded[0].1));
    assert!(Arc::ptr_eq(&batch[2].1, &batch[514].1));
    for (index, (alert, matches)) in batch.iter().enumerate() {
        assert_eq!(alert.revision, index as u64);
        if index % 2 == 0 {
            assert_eq!(matches.targets.len(), ids.len());
            for (id, target) in ids.iter().zip(&matches.targets) {
                assert_eq!(target.route.team.as_ref(), Some(id));
                assert_eq!(target.labels["alertname"], alert.labels.get("alertname"));
            }
        } else {
            assert_eq!(matches.targets.len(), 1);
            assert!(matches.targets[0].route.team.is_none());
        }
    }
    assert_eq!(dispatcher.planner.cached_count(), 1);

    // The same workload through reload must select the
    // same branches, including fallback and repeated fingerprints.
    let (mut replacement, _, _) = staged(route(30, 60), []);
    replacement.planner.router = dispatcher.planner.router.clone();
    let live: Vec<_> = batch
        .iter()
        .map(|(alert, _)| Arc::new(alert.clone()))
        .collect();
    let expected: std::collections::BTreeSet<_> = batch
        .iter()
        .flat_map(|(a, m)| {
            m.targets
                .iter()
                .map(|t| (t.key.clone(), a.labels.fingerprint()))
        })
        .collect();
    replacement
        .stage_from(&dispatcher, live, EPOCH)
        .await
        .unwrap();
    let actual: std::collections::BTreeSet<_> = replacement
        .groups()
        .into_iter()
        .flat_map(|group| {
            group
                .alerts
                .into_iter()
                .map(move |a| (group.key.clone(), a.labels.fingerprint()))
        })
        .collect();
    assert_eq!(expected, actual);
}

#[tokio::test(start_paused = true)]
async fn changing_the_interval_never_restarts_the_initial_wait() {
    for (new_interval, expected) in [(5, 5), (60, 20)] {
        let start = Instant::now();
        let (old, _, mut sent) = scripted(route(1, 20), []);
        old.insert(alert("old", 1, -100, 100));
        sent.recv().await.unwrap();
        let (new, _, mut sent) = staged(route(1, new_interval), []);
        new.reload_from(&old, seconds(2)).await;
        sent.recv().await.unwrap();
        assert_eq!(start.elapsed(), seconds(expected));
        new.stop(Duration::ZERO).await;
    }
}

#[tokio::test(start_paused = true)]
async fn preflight_time_determines_which_routes_are_cached() {
    let mut root = route(30, 60);
    root.receivers.insert("slack".into(), "ops".into());
    let (old, _, _) = scripted(root.clone(), []);
    let (replacement, _, _) = staged(root, []);
    old.insert(alert("A", 1, 0, 1));
    // Preflight t=1 classified the alert as ended. The clock now reads t=0.
    replacement.stage_from(&old, vec![], at(1)).await.unwrap();
    assert_eq!(replacement.planner.cached_count(), 0);
}

impl Dispatcher {
    async fn reload_from(&self, old: &Self, grace: Duration) {
        self.stage_from(old, vec![], self.state.clock.now())
            .await
            .unwrap();
        old.begin_drain(grace);
        self.activate(&old.finish_drain().await);
    }
}

#[tokio::test]
async fn group_targets_are_shared_across_batches_and_retired_with_cached_routes() {
    let mut root = route(30, 60);
    root.options.group_by = GroupBy::Labels(Default::default());
    let (dispatcher, _, _) = scripted(root, []);
    let planner = &dispatcher.planner;
    let first = planner.route([alert("a", 1, 0, 60)]);
    planner.cache_routes(&first, EPOCH);
    let weak = Arc::downgrade(&first[0].1.targets[0]);
    drop(first);
    let second = planner.route([alert("b", 2, 0, 60)]);
    assert!(Arc::ptr_eq(
        &weak.upgrade().unwrap(),
        &second[0].1.targets[0]
    ));
    drop(second);
    planner.retain_routes(&Default::default());
    assert!(weak.upgrade().is_none());
}

#[tokio::test]
async fn cleanup_shrinks_sparse_route_and_target_caches_and_releases_empty_ones() {
    let mut root = route(30, 60);
    root.options.group_by = GroupBy::Labels(BTreeSet::from(["alertname".into()]));
    let (dispatcher, _, _) = staged(root, []);
    let planner = &dispatcher.planner;
    let alerts: Vec<_> = (1..=256).map(|n| alert(&n.to_string(), n, 0, 60)).collect();
    let batch = planner.route(alerts.iter().cloned());
    planner.cache_routes(&batch, EPOCH);
    let first = Arc::downgrade(&batch[0].1);
    drop(batch);

    let peak = planner.cache_capacities();
    let (live, expired) = alerts.split_at(8);
    let existing = live.iter().map(|a| a.labels.fingerprint()).collect();
    dispatcher.collect(expired, &existing);
    let reduced = planner.cache_capacities();
    for (before, after) in peak.into_iter().zip(reduced) {
        assert!(after < before);
        assert!(after >= 2 * live.len());
    }
    assert_eq!(planner.cached_count(), live.len());
    assert!(Arc::ptr_eq(
        &first.upgrade().unwrap(),
        &planner.route([live[0].clone()])[0].1
    ));

    dispatcher.collect(&[], &existing);
    assert_eq!(planner.cache_capacities(), reduced);
    dispatcher.collect(live, &Default::default());
    assert_eq!(planner.cache_capacities(), [0, 0]);
}
