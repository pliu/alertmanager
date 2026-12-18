# Dispatch

## Responsibility

Finds the routes of an alert, collects alerts into groups and decides when a group is flushed. It does not decide what is sent.

`prediction.rs` provides the read-only `Router::predict` operation used by offline `amtool config routes test` and live API dry runs. Both evaluate the same selectors in tree order and build the same group targets as ingestion. They collect selector failures for the caller without accessing live caches or notification history.

`planning.rs` owns the routing cache and builds ordered batches. The pipeline publishes batches in registration order. It merges each update into the alert store in input order, then passes the final revision of each fingerprint and its routes to the dispatcher. A replayed resolution can recreate a group until its first flush. The notifier checks that group’s history before emitting a resolution. `mod.rs` maintains group membership and `scheduler.rs` runs timers and flushes.

`handoff.rs` captures the latest revision per fingerprint and the ended members of each pending branch for reload preflight. The dispatcher uses the same bounded parallel planner as ingestion for live alerts. It restores ended members directly into matching groups only when both the branch and group key still exist. These pending resolutions bypass the routing cache and inhibition index. Preflight holds exclusive access to the generation until the replacement is staged. A routing worker failure leaves the previous generation running and returns HTTP 503. During drain the replacement accepts updates with its timers stopped. Once the old timers exit, the final handoff copies deadlines and sorted fingerprints without retaining alert payloads. Reconciliation drops inherited resolutions that the old dispatcher has finished processing and preserves newer submissions before timers start.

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
    async fn flush(&self, flush: Flush) -> Result<(), FlushError>;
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

- `pipeline/snapshot.rs` captures alert and group data, shared receiver lists and inhibition sources under the publication lock. Each query pins one receiver list per fingerprint, even across team groups. Silence refresh and HTTP formatting run after the lock is released. Metrics skip the receiver lookup.
- Groups call `notify` through `Flusher`.
- `cli` uses `Router` to test routes without a server.

## Behavior

### Routing

Evaluate every team in ID order. If no tree matches, use the general fallback once. Each tree tries its children in order.

- If a child matches, its subtree decides, and its results are collected.
- If that child does not have `continue: true`, the remaining siblings are skipped.
- If no child matches, a matched parent branch is the result. An unmatched team contributes nothing.

A selector that fails at runtime does not match.

### Routing plans and caching

Each dispatcher keeps an in-memory map from the fingerprint of the complete label set to the matching routes, grouping labels, group keys and unique receiver map keys. Changing annotations or timestamps alone reuses the plan. Suppression and delivery decisions still use current state.

The dispatcher snapshots cached matches under a read lock and releases it before evaluating selectors. Each distinct missing fingerprint is evaluated once per batch. Large batches split those fingerprints across bounded workers. A worker traverses the trees in configuration order for each alert, so sibling stopping rules and the general fallback are unchanged. The dispatcher reassembles the results in input order, including repeated updates to one alert.

Only firing alerts populate the cache. Cleanup removes entries for alerts that leave the store. A reload builds a separate cache by routing the live alerts through the replacement configuration. A failed reload leaves the current cache intact. The cache is never written to disk.

### Route and group keys

The key of a group identifies it in the notification log, so it must be the same after a restart.

- Team roots use `team/<id>/{}`. General fallback uses `shared/{}`. A child's ID is its parent's ID, `/`, and its selector text in braces, for example `team/data/{}/{labels.team == "db"}`.
- If siblings have the same selector text, the second and later ones get `#2`, `#3` and so on at the end.
- A group key is the route ID, `:` and the group labels in name order, for example `team/data/{}/{labels.team == "db"}:{alertname="Down", cluster="a"}`. Label values use JSON string quoting. Label names outside `[A-Za-z0-9_]+` use the same quoting. Selector text escapes `%` as `%25` and `}` as `%7D` before adding the path delimiters.

Changing a selector's text changes the key, so its current alerts are notified once more. The group labels are the labels named in `group_by` that the alert has, or all its labels for `...`.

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
