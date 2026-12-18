# Store

## Responsibility

Keeps silences, group notification history and the local outbox durably, and defines how two versions of a record are merged. This is the part that a cluster would share. It does not decide what a silence or record means.

## Interface

```rust
pub struct Silence {
    pub id: Uuid,
    pub selector: String,
    pub starts_at: DateTime<Utc>,
    pub ends_at: DateTime<Utc>,
    pub created_by: String,
    pub comment: String,
    pub updated_at: DateTime<Utc>,
    /// When the record may be deleted.
    pub expires_at: DateTime<Utc>,
}

pub struct NotificationKey { pub group_key: String, /* private disk format fields */ }
impl NotificationKey {
    pub fn for_group(group_key: String) -> Self;
}

pub struct NotificationEntry {
    pub key: NotificationKey,
    /// Firing members committed to the outbox.
    pub firing: BTreeSet<Fingerprint>,
    pub muted: BTreeSet<Fingerprint>,
    pub unseen_until_ms: BTreeMap<Fingerprint, i64>,
    /// Flush time of the last committed notification.
    pub notified_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

pub enum Record { Silence(Silence), Notification(NotificationEntry) }

#[async_trait]
pub trait SilenceStore: Send + Sync {
    fn silence(&self, id: Uuid) -> Option<Arc<Silence>>;
    fn silences(&self) -> Vec<Arc<Silence>>;
    /// Increases whenever any silence changes or is purged.
    fn silence_revision(&self) -> u64;
    async fn expire_silence(&self, id: Uuid, now: DateTime<Utc>, expires_at: DateTime<Utc>) -> Result<bool, StoreError>;
    async fn commit_silence(&self, previous: Option<Arc<Silence>>, ended: Option<Silence>, new: Silence, now: DateTime<Utc>) -> Result<bool, StoreError>;
}
#[async_trait]
pub trait NotificationLog: Send + Sync {
    async fn settle_notifications(&self) -> Result<(), StoreError>;
    async fn commit_notification(&self, previous: Option<Arc<NotificationEntry>>, entry: NotificationEntry, event: Option<Notification>) -> Result<(), StoreError>;
    fn notification(&self, key: &NotificationKey) -> Option<Arc<NotificationEntry>>;
}
#[async_trait]
pub trait StateStore: SilenceStore + NotificationLog {
    fn outbox(&self) -> Arc<dyn Outbox>;
    async fn purge(&self, now: DateTime<Utc>) -> Result<usize, StoreError>;
}

#[async_trait]
pub trait RecordExchange: Send + Sync {
    /// Merges one record. Returns whether it replaced the stored version.
    async fn merge(&self, record: Record, now: DateTime<Utc>) -> Result<bool, StoreError>;
    /// All records, for a full exchange between instances.
    fn snapshot(&self) -> Vec<Record>;
}

pub struct Store;
impl Store {
    pub fn open(data_dir: &Path) -> Result<Store, StoreError>;
    pub fn in_memory() -> Store;
}

pub enum StoreError { StaleNotification, Locked, UnsupportedVersion(u32), Corrupt(String), Io(String) }
```

## Interactions

- `silences` reads and writes `Silence` records. `notify` reads and writes `NotificationEntry` records.
- `server` opens the store after validating the configuration. Pipeline maintenance calls `purge` every 15 minutes.
- Only backends that exchange records need `RecordExchange`. A later clustering layer can wrap `Store`. It would forward each record merged locally to its peers and call `merge` on the inner store for received ones. Callers would not change.

## Behavior

### Merge rule

A record replaces the stored one with the same ID or key if its `updated_at` is later. If the times are equal, the record whose JSON encoding is greater in byte order wins. The result therefore does not depend on the order or number of merges. Identical records change nothing.

Expiration by silence ID recovers any ambiguous write and checks the latest end time under the same writer lock. Even a successful no-op expiration checks recovered state.

A record whose `expires_at` has passed is ignored, so that an old copy cannot bring back a purged record.

Notification decisions check both the record deadline and each unseen member’s recovery deadline, including legacy records. An expired version may still supply the previous `updated_at` for monotonic writes. Only `purge` physically deletes records. Ending a silence is an update of `ends_at`.

Local writers must set `updated_at` to the later of the current time and the stored `updated_at` plus one millisecond. This keeps updates effective if the system clock goes back.

### Persistence

The file is `<data_dir>/state.redb`, and the folder is created if necessary. It has these tables:

| Table | Key | Value |
|---|---|---|
| `meta` | `"version"` | Format version, currently 2 |
| `silences` | ID as text | Record as JSON |
| `notifications` | JSON array `[groupKey, "", "queue/v1"]`. The last two fields keep legacy keys readable while queue history varies only by group | Record as JSON |
| `outbox` | Unsigned 64-bit sequence ordering pending events | Immutable notification JSON including the stable event ID |

- On first open, a valid version 1 database gains an empty outbox and advances to version 2 in one transaction. A version 1 binary will reject this file. Back up before upgrading.
- Startup reads each pending event to rebuild the ordered index. Only metadata stays in memory between publication attempts. The publisher loads complete group heads from disk. The in-memory test store holds complete events.
- Before skipping an eligible firing or resolution, the notifier calls `settle_notifications` and rereads history. With a group limit, admission also calls it for any batch containing resolutions. It waits on the writer lock for selected transactions, including those whose callers were cancelled, and recovers ambiguous commits. The normal check requires no additional disk write.
- `commit_notification` compares the previous history against recovered state before committing. A stale decision fails without appending an event. Notification history and any new event are committed in one transaction. The publisher removes a row only after a matching acknowledgement. Group history expiry, silence expiry and configuration reload never delete pending events.
- An idle writer starts a notification transaction immediately. Under load it takes up to 128 waiting decisions and acknowledgements together. It checks each decision against recovered history and earlier accepted changes in the batch. A stale decision fails independently. Duplicate acknowledgements remove the matching group head at most once.
- The writer uses immediate durability and two-phase commit for the entire batch. It publishes all accepted history and outbox changes under one cache write lock after commit. Cancelling a waiting request removes it from the queue. Once selected, the blocking worker finishes the transaction even if callers cancel.
- `snapshot` and `merge` cover silences and history. Outbox rows are local and excluded from state exchange. A full database backup includes them.
- `commit_silence` compares the previously read silence with the recovered version under the writer lock. A changed or expired version rejects the edit before either record is written.
- When replacing a silence, `commit_silence` checks both records, commits them in one transaction and publishes the pair under one cache write lock. A failed comparison changes neither record.
- `merge` is serialized by one async lock. It compares, commits a durable transaction on a blocking thread, then updates memory. When it returns, the change survives a crash.
- If a commit returns an I/O error, the writer marks its handle for recovery and wakes the publisher. The next serialized operation reopens the database to resolve an ambiguous commit before proceeding. Surviving group heads keep their retry deadlines by event ID. Recovery errors reach every caller in the selected batch.
- If another process has the file open, `open` returns `Locked`. Ordinary file access and read failures return `Io`. Malformed headers, truncated files and invalid records return `Corrupt`. An unknown version or unreadable record also prevents startup. The server never discards state by itself.
