# Dispatch

## Responsibility

Finds the routes of an alert, collects alerts into groups and decides when a group is flushed. It does not decide what is sent.

## Interface

```rust
pub struct Router;
impl Router {
    pub fn new(root: &RouteConfig) -> Router;
    /// Matching routes in tree order. Never empty.
    pub fn find(&self, labels: &LabelSet) -> Vec<Arc<Route>>;
}

pub struct Route {
    pub id: String,
    pub receiver: String,
    pub group_by: GroupBy,
    pub group_wait: Duration,
    pub group_interval: Duration,
    pub repeat_interval: Duration,
    pub mute_time_intervals: Vec<String>,
    pub active_time_intervals: Vec<String>,
}

pub struct Dispatcher;
impl Dispatcher {
    pub fn new(router: Arc<Router>, notifier: Arc<dyn Flusher>, clock: Arc<dyn Clock>) -> Dispatcher;
    pub fn insert(&self, alert: Arc<Alert>);
    pub fn groups(&self) -> Vec<GroupView>;
    /// Stops all timers, waits up to `grace` for running flushes, cancels the
    /// rest, and returns the alerts still held by groups, each one once.
    pub async fn stop(&self, grace: Duration) -> Vec<Arc<Alert>>;
}

pub struct GroupView {
    pub key: String,
    pub labels: BTreeMap<String, String>,
    pub route: Arc<Route>,
    pub alerts: Vec<Arc<Alert>>,
}

/// Implemented by notify. A trait, so that groups can be tested alone.
#[async_trait]
pub trait Flusher: Send + Sync {
    async fn flush(&self, flush: Flush) -> Result<(), FlushError>;
}
pub struct Flush {
    pub group_key: String,
    pub group_labels: BTreeMap<String, String>,
    pub route: Arc<Route>,
    pub alerts: Vec<Arc<Alert>>, // ordered by starts_at, then fingerprint
    pub now: DateTime<Utc>,      // decides which alerts are firing in this flush
}
```

## Interactions

- `server::ingest` calls `insert`. `api` uses `Router::find` to show an alert's receivers, and `groups` for the group list.
- Groups call `notify` through `Flusher`.
- `cli` uses `Router` to test routes without a server.

## Behavior

### Routing

Matching starts at the root, which accepts everything. At each route, the children are tried in order:

- If a child matches, its subtree decides, and its results are collected.
- If that child does not have `continue: true`, the remaining siblings are skipped.
- If no child matches, the route itself is the result.

A selector that fails at runtime does not match.

### Route and group keys

The key of a group identifies it in the notification log, so it must be the same after a restart.

- The ID of the root is `{}`. A child's ID is its parent's ID, `/`, and its selector text in braces, for example `{}/{labels.team == "db"}`.
- If siblings have the same selector text, the second and later ones get `#2`, `#3` and so on at the end.
- A group key is the route ID, `:` and the group labels in name order, for example `{}/{labels.team == "db"}:{alertname="Down", cluster="a"}`. Label values use JSON string quoting. Label names outside `[A-Za-z0-9_]+` use the same quoting. Selector text escapes `%` as `%25` and `}` as `%7D` before adding the path delimiters.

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

- All groups are in one map behind a lock that is never held across an `await`. Each group has a Tokio task for its timer. `insert` adds the alert to the group of each matching route, and creates the group and its task if necessary.
- A group has at most one version of each alert. A version with a lower `revision` than the stored one is ignored, so concurrent requests cannot bring back an old state.
- The first flush happens `group_wait` after the group was created, even for alerts that started long ago. Alerts arriving after a restart are still grouped. On a live reload a surviving key keeps its previous deadline if that is earlier.
- Further flushes happen every `group_interval`, measured between the starts of flushes. If a flush takes longer, the next one follows immediately. Flushes of one group never overlap.
- A flush takes a copy of the alerts and fixes `now`. It is cancelled after `group_interval`, or 10 seconds if that is longer.
- If the flush succeeds, alerts that were resolved at `now` and have not been updated since are removed. If it fails, all alerts stay and are tried again at the next flush.
- An empty group is removed. This is checked and done under the map lock, so that a simultaneous `insert` either reaches the group or creates a new one.

After `stop`, `insert` does nothing. The server makes sure that this does not lose alerts during a reload.
