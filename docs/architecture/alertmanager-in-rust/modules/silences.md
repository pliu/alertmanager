# Silences

## Responsibility

Creates, changes and ends silences, and finds the silences that apply to an alert.

## Interface

```rust
pub struct Silences;
impl Silences {
    pub fn new(store: Arc<dyn SilenceStore>, clock: Arc<dyn Clock>, retention: Duration) -> Silences;
    /// Creates a silence, or changes the one with the given ID. Returns the resulting ID.
    pub async fn set(&self, input: SilenceInput) -> Result<Uuid, SilenceError>;
    pub async fn expire(&self, id: Uuid) -> Result<(), SilenceError>;
    pub fn get(&self, id: Uuid) -> Option<Arc<Silence>>;
    pub fn list(&self) -> Vec<Arc<Silence>>;
    /// IDs of the active silences that match, in ascending order.
    pub(crate) async fn snapshot(&self, now: DateTime<Utc>) -> SilenceSnapshot<'_>;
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

pub enum SilenceError { Invalid(String), Conflict, NotFound, Store(StoreError) }
```

## Interactions

- `api` calls `set_if_current`, `expire`, `get` and `list`. A supplied `expectedUpdatedAt` must match a live record under the writer lock. A conflict leaves the original untouched.
- `suppression` takes one snapshot per query, scrape or notification batch. Cold compilation happens on a blocking worker.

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
- the selector matches the empty label set or both of two fixed, unrelated single-label samples. This catches accidental global silences such as `true`, `labels.env != "prod"`, `size(labels) > 0` and `labels.exists(k, true)`. The check is a heuristic. A selective expression can happen to match both samples, and passing the check does not guarantee the selector will exclude any of your actual alerts. Existing stored silences are unaffected.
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

Otherwise the store creates a silence with a new ID and ends the previous unexpired silence atomically. The old record stays as history. The selector of a given ID therefore never changes.

`expire` sets `ends_at` to now. For a pending silence, it also sets `starts_at` to now. Expiring an expired silence succeeds and changes nothing.

### Matching

- Readers share an immutable snapshot of pending and active silences. A revision change, expiry or clock rewind across an expiry triggers a refresh outside the shared write lock. Unchanged selectors retain their sequence numbers. New selectors and returning silences receive fresh numbers.
- For each alert fingerprint, a separate lock protects the matching sequence numbers and the highest sequence number checked. Only newer silences are evaluated. This is valid because neither an alert's labels nor a silence's selector can change.
- Each lookup filters cached matches by current state. Retained expired history stays out of the matching loop.
- If a stored selector no longer compiles, for example after a change of version, the silence is still listed but matches nothing. This is logged once as an error.
- A runtime error counts as no match.
