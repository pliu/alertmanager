# Silences

## Responsibility

Creates, changes and ends silences, and finds the silences that apply to an alert.

## Interface

```rust
pub struct Silences;
impl Silences {
    pub fn new(store: Arc<dyn StateStore>, clock: Arc<dyn Clock>, retention: Duration) -> Silences;
    /// Creates a silence, or changes the one with the given ID. Returns the resulting ID.
    pub async fn set(&self, input: SilenceInput) -> Result<Uuid, SilenceError>;
    pub async fn expire(&self, id: Uuid) -> Result<(), SilenceError>;
    pub fn get(&self, id: Uuid) -> Option<Arc<Silence>>;
    pub fn list(&self) -> Vec<Arc<Silence>>;
    /// IDs of the active silences that match, in ascending order.
    pub fn silenced_by(&self, labels: &LabelSet, now: DateTime<Utc>) -> Vec<Uuid>;
    /// Drops cached results for alerts that no longer exist.
    pub fn retain_cache(&self, existing: &HashSet<Fingerprint>);
}

pub struct SilenceInput {
    pub id: Option<Uuid>,
    pub selector: String,
    pub starts_at: Option<DateTime<Utc>>, // default: now
    pub ends_at: DateTime<Utc>,
    pub created_by: String,
    pub comment: String,
}

pub enum SilenceState { Pending, Active, Expired }
pub fn state(silence: &Silence, now: DateTime<Utc>) -> SilenceState;

pub enum SilenceError { Invalid(String), NotFound, Store(StoreError) }
```

## Interactions

- `api` calls `set`, `expire`, `get` and `list`, and uses `silenced_by` for the status of alerts.
- `notify` calls `silenced_by` for every alert in a flush.
- Records are kept in [store](store.md). Selectors come from [selector](selector.md).

## Behavior

### States

```mermaid
stateDiagram-v2
  [*] --> Pending: starts later
  [*] --> Active: starts now
  Pending --> Active: start time reached
  Pending --> Expired: ended by user
  Active --> Expired: end time reached or ended by user
  Expired --> [*]: purged after retention
```

A silence is pending before `starts_at`, expired from `ends_at` on, and active in between. The state is always computed from the time and never stored. `expires_at` is `ends_at` plus the retention time.

### Validation

`set` fails with `Invalid` if:

- the selector does not compile
- the selector matches the empty label set. This prevents silencing everything by accident with `true` or `labels.env != "prod"`. The message explains that at least one condition must require a label.
- `ends_at` is not after `starts_at`, or is not in the future
- `created_by` or `comment` is empty after trimming

Changes are serialized by an async lock, so that two concurrent changes cannot mix.

### Creating and changing

Without an ID, a new silence gets a random version 4 UUID. A `starts_at` in the past is set to now.

With an ID, the silence must exist, otherwise the result is `NotFound`. It is changed in place, with the same ID, if its selector text is the same and:

| State | Condition |
|---|---|
| Active | `starts_at` is the same or not given |
| Pending | The new `starts_at` is not in the past, or not given. If not given, the old start is kept. |
| Expired | Never |

Otherwise, a new silence with a new ID is created first, and then the old one is ended if it had not expired. The old record stays as history. If ending the old one fails, the error is returned and both silences exist, which is visible and can be corrected. The selector of a given ID therefore never changes.

`expire` sets `ends_at` to now. For a pending silence, it also sets `starts_at` to now. Expiring an expired silence succeeds and changes nothing.

### Matching

- Each silence is compiled once and given the next local sequence number. Before matching, the module compares `silence_revision` with the last one it saw. If it differs, it compiles new silences and forgets purged ones. Silences that arrive by a direct store merge are thus noticed too.
- For each alert fingerprint, a cache holds the matching silence IDs and the highest sequence number checked. Only newer silences are evaluated. This is valid because neither an alert's labels nor a silence's selector can change.
- Cached IDs are then filtered by the silence's current state. Expired silences are not evaluated, because they cannot become active again.
- If a stored selector no longer compiles, for example after a change of version, the silence is still listed but matches nothing. This is logged once as an error.
- A runtime error counts as no match.
