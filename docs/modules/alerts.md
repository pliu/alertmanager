# Alerts

## Responsibility

Defines labels, fingerprints and alerts, and holds the current alerts in memory.

## Interface

```rust
pub struct LabelSet { /* BTreeMap<String, String>, labels::LabelMap, fingerprint */ }
impl LabelSet {
    /// Drops labels with empty values. Fails if a name is empty or no label is left.
    pub fn new(labels: BTreeMap<String, String>) -> Result<LabelSet, LabelError>;
    /// The empty set, used for selector checks.
    pub fn empty() -> LabelSet;
    /// "" if the label is missing.
    pub fn get(&self, name: &str) -> &str;
    pub fn fingerprint(&self) -> Fingerprint;
}

/// Displayed as 16 lowercase hexadecimal digits.
pub struct Fingerprint(pub u64);

pub struct Alert {
    pub labels: Arc<LabelSet>,
    pub annotations: BTreeMap<String, String>,
    pub generator_url: String,
    pub starts_at: DateTime<Utc>,
    pub ends_at: DateTime<Utc>,
    /// True if the stored deadline came from resolve_timeout.
    pub ends_at_defaulted: bool,
    pub updated_at: DateTime<Utc>,
    /// Set by the store, higher for every accepted change in the process.
    pub revision: u64,
}
impl Alert {
    pub fn is_firing(&self, now: DateTime<Utc>) -> bool; // ends_at > now
}

pub struct AlertStore;
impl AlertStore {
    pub(crate) fn put_batch<T>(&self, batch: Vec<(Alert, T)>, now: DateTime<Utc>) -> Vec<(Arc<Alert>, T)>;
    pub fn get(&self, fp: Fingerprint) -> Option<Arc<Alert>>;
    /// Firing alerts, ordered by fingerprint.
    pub fn firing(&self, now: DateTime<Utc>) -> Vec<Arc<Alert>>;
    /// Removes resolved alerts and returns them.
    pub(crate) fn collect_garbage(&self, now: DateTime<Utc>) -> Vec<Arc<Alert>>;
    pub fn fingerprints(&self) -> HashSet<Fingerprint>;
}
```

`LabelSet` serializes as a JSON object. Label names may be any non-empty UTF-8 text, as in Prometheus 3.

## Interactions

- `Alert::from_input` applies the same defaults to alert ingestion and dry runs. Ingestion passes alerts and their planned routes to `put_batch`. The store returns each fingerprint’s final revision and the metadata of its last occurrence. The dispatcher publishes these revisions to groups and the inhibitor.
- `api` lists alerts with `firing`.
- `server` calls `collect_garbage` every minute and passes the result on to `inhibition`. It gives the remaining fingerprints to `silences` for cache cleanup.

## Behavior

### Fingerprint

The fingerprint is the same as in Prometheus, so that values agree between systems. It is a 64-bit FNV-1a hash (offset `14695981039346656037`, prime `1099511628211`). For each label in byte order of its name, it covers the name, a byte `0xff`, the value and another `0xff`.

Two label sets with the same fingerprint are treated as the same alert. The original does the same, and collisions are negligible.

### Storing an alert

The store is a map from fingerprint to `Arc<Alert>` behind one lock, which is never held while waiting for anything. `put_batch` holds that lock once while applying all inputs in order. Each accepted change receives `updated_at` and the next `revision`. If the store already has the alert, it merges:

| Existing alert | New alert | Result |
|---|---|---|
| Resolved | Firing | Start a new firing. |
| Resolved | Resolved | Ignore an older end or an unchanged replay. For the same end preserve the earlier start and allow corrected annotations or URL. |
| Firing | Firing | Use the earlier `starts_at`. A defaulted deadline accepts the incoming deadline. An explicit deadline stays in effect until a later deadline replaces it. |
| Firing | Resolved | Ignore a resolution ending strictly before the current start. Otherwise use the new alert with the earlier `starts_at`. |

The chosen deadline keeps its source. An explicit deadline wins a tie. Repeated refreshes without `endsAt` can extend an explicit deadline but cannot shorten it. An accepted resolution takes effect immediately. An ignored replay preserves the original metadata and revision.

An alert becomes resolved simply when its `ends_at` passes. A clock rollback cannot reopen an alert that ended by the time it was registered. There is no separate timer event for expiry. Whoever looks at an alert decides with one fixed `now`.

### Garbage collection

Resolved alerts can be removed at once, because groups hold their own `Arc<Alert>` until they have sent the resolved notification. A resolved alert that arrives for an unknown fingerprint is stored and dispatched as usual. After a restart, this is how a pending resolved notification is still sent.
