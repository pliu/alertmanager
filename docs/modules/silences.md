# Silences

## Responsibility

Creates, changes and ends silences, and finds the silences that apply to an alert.

The HTTP handler and `App::set_silence` use the same application write path. The HTTP handler supplies the ownership check for the authenticated principal. Creation requires an owner in the incoming configuration or the shared fallback. An edit keeps the original owner even if its team directory has since been removed. The silence index and store work independently of configuration discovery.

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
    /// Pins the silence index and evaluation time for a reader.
    pub(crate) async fn snapshot(&self, now: DateTime<Utc>) -> SilenceSnapshot<'_>;
    /// Drops cached results for alerts that no longer exist.
    pub fn retain_cache(&self, existing: &HashSet<Fingerprint>);
}

pub struct SilenceInput<T = DateTime<Utc>> {
    pub team: Scope,
    pub id: Option<Uuid>,
    pub selector: String,
    pub starts_at: Option<DateTime<Utc>>, // default: now
    pub ends_at: T,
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
- the selector matches the empty label set, as `true` and `labels.env != "prod"` do
- `ends_at` is not after `starts_at`, or is not in the future
- `created_by` or `comment` is empty after trimming

Every valid alert has at least one label. Selectors such as `size(labels) > 0` and `labels.exists(k, true)` pass the empty-label check and silence every matching destination within the selected team while active.

Changes are serialized by an async lock, so that two concurrent changes cannot mix.

### Creating and changing

The HTTP API checks the owner against the configuration accepting alerts when the request arrives. `shared` means only the fallback. The store retains records independently of configuration reloads, so removing a team leaves existing records accessible and restoring its ID resumes matching.

Without an ID, a new silence gets a random version 4 UUID. A `starts_at` in the past is set to now.

Edits retain the ID, team, selector, start and creator. Only the comment and end time can change. An omitted start keeps the original time. Both active and pending silences follow these rules. Missing IDs return `NotFound`. Expired records and stale versions return `Conflict`.

Create a separate silence for a different team, selector, start time or creator. Creating it leaves the old silence untouched. Expire the old one separately if it is no longer needed.

`expire` sets `ends_at` to now. For a pending silence, it also sets `starts_at` to now. Expiring an expired silence succeeds and changes nothing.

### Matching

- Readers share an immutable snapshot of pending and active silences. A revision change, expiry or clock rewind across an expiry triggers a refresh. A blocking worker builds the snapshot outside the cache write lock. Only the caller holding the refresh lock can publish it, so a cancelled refresh cannot overwrite a newer snapshot. Unchanged selectors retain their sequence numbers. New selectors and returning silences receive fresh numbers.
- The snapshot partitions selectors by owner. Owners without any live or pending silences have no alert cache. Removing the last live or pending record releases that partition when pinned readers finish.
- For each team and alert fingerprint, a separate lock protects the matching sequence numbers and the highest sequence number checked. Only newer silences are evaluated. This is valid because neither an alert's labels nor a silence's selector can change.
- Each lookup filters cached matches by current state. Retained expired history stays out of the matching loop.
- If a stored selector no longer compiles, for example after a change of version, the silence is still listed but matches nothing. This is logged once as an error.
- A runtime error counts as no match.
