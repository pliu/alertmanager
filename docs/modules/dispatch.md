# Dispatch

## Responsibility

Finds the routes of an alert, collects alerts into groups and decides when a group is flushed. It does not decide what is sent.

`prediction.rs` provides the read-only `Router::predict` operation used by offline `amtool config routes test` and live API dry runs. Both evaluate the same selectors in tree order and build the same group targets as ingestion. They collect selector failures for the caller without accessing live caches or notification history.

`planning.rs` caches route targets and inhibition source keys together and builds ordered batches. The pipeline publishes batches in registration order. It merges each update into the alert store in input order, then passes the final revision of each fingerprint and its routes to the dispatcher. A replayed resolution can recreate a group until its first flush. The notifier checks that group’s history before emitting a resolution. `mod.rs` maintains group membership and `scheduler.rs` runs timers and flushes.

`handoff.rs` captures the latest revision per fingerprint and the ended members of each pending branch for reload preflight. The dispatcher uses the same bounded parallel planner as ingestion for live alerts. It restores ended members directly into matching groups only when both the branch and group key still exist. These pending resolutions bypass the routing cache and inhibition index. Preflight holds exclusive access to the generation until the replacement is staged. A routing worker failure leaves the previous generation running and returns HTTP 503. During drain the replacement accepts updates with its timers stopped. Once the old timers exit, the final handoff copies deadlines and sorted fingerprints without retaining alert payloads. Reconciliation drops inherited resolutions that the old dispatcher has finished processing and preserves members added during drain, including replays that reuse a revision.

## Interface

```rust
pub struct Router;
impl Router {
    pub fn from_config(config: &Config) -> Router;
    /// Matching routes in tree order. Never empty.
    pub fn find(&self, labels: &LabelSet) -> Vec<Arc<Route>>;
    pub fn predict(&self, labels: &LabelSet) -> Prediction;
}

pub use crate::config::RouteConfig as Route;

pub(crate) struct Dispatcher;
impl Dispatcher {
    pub fn groups(&self) -> Vec<GroupView>;
    pub(crate) async fn stop(&self, grace: Duration);
}

pub struct GroupView {
    pub key: String,
    pub labels: BTreeMap<String, String>,
    pub route: Arc<Route>,
    pub alerts: Vec<Arc<Alert>>,
}

/// Implemented by notify. A trait, so that groups can be tested alone.
#[async_trait]
pub(crate) trait Flusher: Send + Sync {
    async fn try_flush(&self, flush: Flush) -> Result<FlushOutcome, FlushError>;
    fn started(&self, members: usize) {}
    fn finished(&self, outcome: FlushOutcome) {}
    async fn flush_until(&self, flush: Flush, deadline: Option<Instant>) -> Result<(), FlushError>;
}
pub(crate) struct Flush {
    pub sources: Snapshot,
    pub group_key: String,
    pub group_labels: BTreeMap<String, String>,
    pub route: Arc<Route>,
    pub alerts: Vec<Arc<Alert>>, // fingerprint order
    pub now: DateTime<Utc>,      // decides which alerts are firing in this flush
}
```

## Interactions

- `pipeline/snapshot.rs` pins cached routing matches and inhibition sources alongside the alert or group data under the publication lock. The API and metrics reuse matched nodes to identify distinct owners without evaluating routing selectors again.
- Groups call `notify` through `Flusher`. Its default `flush_until` enforces a deadline around `try_flush` and reports a typed outcome even on cancellation. The notifier forwards those observations to metrics. The scheduler handles cancellation when the shutdown or reload grace period ends.
- `cli` uses `Router` to test routes without a server.

## Behavior

### Routing

Evaluate every team in ID order. If no tree matches, use the general fallback once. Each tree tries its children in order.

- If a child matches, its subtree decides, and its results are collected.
- If that child does not have `continue: true`, the remaining siblings are skipped.
- If no child matches, a matched parent branch is the result. An unmatched team contributes nothing.

A selector that fails at runtime does not match.

### Routing plans and caching

Each dispatcher keeps an in-memory map from the fingerprint of the complete label set to the matching routes, grouping labels and group keys. Within a configuration generation, matching fingerprints share a group’s `Target` through a weak index. Grouping by every label skips the index because those groups are unique. Reloads get a fresh index. The API uses the matched teams to apply filters and derive distinct receiver keys in traversal order when building a response. Changing annotations or timestamps alone reuses the plan. Suppression and delivery decisions still use current state.

The dispatcher snapshots cached matches under a read lock and releases it before evaluating selectors. Each distinct missing fingerprint is evaluated once per batch. Large batches offload those fingerprints even on a single CPU. Routing and silence work share eight permits, separate from the eight for interactive queries. Both use the Tokio blocking pool. A worker traverses the trees in configuration order for each alert, so sibling stopping rules and the general fallback are unchanged. The dispatcher reassembles the results in input order, including repeated updates to one alert.

Only firing alerts populate the cache. Cleanup removes entries for alerts that leave the store. A reload builds a separate cache by routing the live alerts through the replacement configuration. A failed reload leaves the current cache intact. The cache is never written to disk.

### Route and group keys

The key of a group identifies it in the notification log, so it must be the same after a restart.

A delivery node’s ID is `team/<team>/<node>` or `shared/<fallback>`. Team roots only provide defaults. Node names escape `%` as `%25` and `{` as `%7B` to keep the start of the label set unambiguous.

A group key joins that ID and its sorted labels, for example `team/data/database:{alertname="Down", cluster="a"}`. Only present labels from `group_by` contribute, or all labels for `...`. Values use JSON string quoting, as do label names outside `[A-Za-z0-9_]+`.

Selector edits, sibling order and nesting leave keys unchanged for the same node and grouping labels. Renaming a node gives it a different key. A previously unused name starts with fresh history, so matching alerts can fire again.

### Groups

```mermaid
stateDiagram-v2
  [*] --> Waiting: first alert
  Waiting --> Flushing: group_wait over
  Flushing --> Idle: alerts left
  Idle --> Flushing: group_interval over
  Flushing --> [*]: no alerts left
```

- All groups are in one map behind a lock that is never held across an `await`. Each active group has a Tokio task for its timer. A staged dispatcher writes directly to its group map and starts timer tasks once the old dispatcher finishes its local flushes. It records the initial deadline at group creation, so elapsed wait time counts toward `group_wait`. `insert` adds the alert to the group of each matching route, and creates the group and its task if necessary.
- A group has at most one version of each alert. A version with a lower `revision` than the stored one is ignored, so concurrent requests cannot bring back an old state.
- The first flush waits `group_wait` from group creation unless a firing member has already been firing longer. A zero or elapsed wait starts the flush immediately. A later arrival can wake this initial wait. Subsequent intervals keep their cadence. An unchanged reload preserves a running interval. When the interval changes, an established group uses the earlier of its saved deadline and one new interval from activation. Pending first flushes keep the earlier deadline.
- Further flushes happen every `group_interval`, measured between the starts of flushes. If a flush takes longer, the next one follows immediately. Flushes of one group never overlap.
- A flush pins group membership, inhibition sources and `now` under the same lock. Only outgoing events are sorted by start time and fingerprint. Its flush budget is the longer of `group_interval` and 10 seconds. Reload and shutdown grace still take precedence. A late firing uses the original snapshot and the next flush checks for resolution.
- A notification flush succeeds once the outbox and history commit. Queue publication is independent of the timer. If the flush succeeds, alerts that were resolved at `now` and have not been updated since are removed. If it fails, all alerts stay and are tried again at the next flush.
- An empty group is removed. This is checked and done under the map lock, so that a simultaneous `insert` either reaches the group or creates a new one.

After `stop`, `insert` does nothing. The server makes sure that this does not lose alerts during a reload.
