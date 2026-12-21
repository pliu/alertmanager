# Store

## Responsibility

Keeps silences, group notification history and the outbox in one local store. The store checks for conflicting writes and commits each notification decision together with its event.

## Interface

```rust
pub struct Silence {
    pub team: Scope,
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

pub struct FiringMember {
    pub starts_at_ms: i64,
    pub expires_at_ms: i64,
    /// Announce this member on its next eligible firing even before repeat_interval.
    pub needs_announcement: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotificationEntry {
    pub group_key: String,
    pub firing: BTreeMap<Fingerprint, FiringMember>,
    /// Flush time of the last committed notification.
    pub notified_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

#[async_trait]
pub trait SilenceStore: Send + Sync {
    /// Wait for in-flight writes and recover uncertain commits before validating an edit.
    async fn silence_for_update(&self, id: Uuid) -> Result<Option<Arc<Silence>>, StoreError>;
    fn silence(&self, id: Uuid) -> Option<Arc<Silence>>;
    fn silences(&self) -> Vec<Arc<Silence>>;
    /// Increases whenever any silence changes or is purged.
    fn silence_revision(&self) -> u64;
    async fn expire_silence(&self, id: Uuid, now: DateTime<Utc>, expires_at: DateTime<Utc>) -> Result<bool, StoreError>;
    async fn commit_silence(&self, previous: Option<Arc<Silence>>, new: Silence, now: DateTime<Utc>) -> Result<bool, StoreError>;
}
#[async_trait]
pub trait NotificationLog: Send + Sync {
    async fn settle_notifications(&self) -> Result<(), StoreError>;
    async fn commit_notification(&self, previous: Option<Arc<NotificationEntry>>, entry: NotificationEntry, event: Option<Notification>) -> Result<(), StoreError>;
    fn notification(&self, key: &str) -> Option<Arc<NotificationEntry>>;
}
#[async_trait]
pub trait StateStore: SilenceStore + NotificationLog {
    fn outbox(&self) -> Arc<dyn Outbox>;
    async fn purge(&self, now: DateTime<Utc>) -> Result<usize, StoreError>;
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

## Behavior

### Local updates

Silences use a single-record write. Creates require an unused ID. Edits require the same unexpired version and a later `updated_at`. Notification history requires the exact previous record and a strictly later `updated_at` at millisecond precision.

Expiration by silence ID recovers any ambiguous write and checks the latest end time under the same writer lock. Even a successful no-op expiration checks recovered state.

Silence writes reject records whose `expires_at` has passed.

Notification decisions check both the record deadline and each unseen member’s recovery deadline. An expired version may still supply the previous `updated_at` for monotonic writes. Only `purge` physically deletes records. Ending a silence is an update of `ends_at`.

Local writers must set `updated_at` to the later of the current time and the stored `updated_at` plus one millisecond. This keeps updates effective if the system clock goes back.

### Persistence

The file is `<data_dir>/state.redb`, and the folder is created if necessary. It has these tables:

| Table | Key | Value |
|---|---|---|
| `meta` | `"version"` | Format version, currently 6 |
| `producer` | `"cursor"` | Database epoch (UUID stored as `u128`) and last issued `u64` sequence |
| `silences` | ID as text | Record as JSON |
| `notifications` | Group key as text | Record as JSON |
| `outbox` | Unsigned 64-bit sequence ordering pending events | Immutable notification JSON including `epoch` and `sequence` |

- Only format 6 is supported. Opening another version fails without migrating or overwriting it.
- A new database gets a random epoch and a cursor of zero. Reopening the same file loads that cursor even after all events have been acknowledged and history has expired. Startup rejects a missing cursor or a pending event with the wrong epoch, a mismatched row key or a sequence outside the issued range.
- Restoring an older file also restores its epoch and cursor. The store cannot detect that rollback or distinguish it from an ordinary restart.
- Startup reads each pending event to rebuild the ordered index. Only metadata stays in memory between publication attempts. The publisher reads and decodes group heads without taking the writer lock. If a concurrent acknowledgement removed a selected row or the handle needs recovery, the read repeats under the writer lock. Recovery replaces the handle and memory index together. Tests use the same tables, transactions and decoding through redb’s in-memory backend. File locking and crash recovery tests use temporary files.
- Before skipping an eligible firing or resolution, the notifier calls `settle_notifications` and rereads history. The call waits on the writer lock for selected transactions, including those whose callers were cancelled, and recovers ambiguous commits. The normal check requires no additional disk write.
- `commit_notification` compares the previous history against recovered state before committing. A stale decision fails without appending an event. Each accepted event takes the next global sequence in batch order. The last issued sequence, history and events commit in one transaction. Acknowledgements and history-only changes leave the cursor alone. The publisher removes a row only after a matching acknowledgement. Group history expiry, silence expiry and configuration reload never delete pending events.
- An idle writer starts a notification transaction immediately. Under load it takes up to 128 waiting decisions and acknowledgements together. It checks each decision against recovered history and earlier accepted changes in the batch. A stale decision fails independently. Duplicate acknowledgements remove the matching group head at most once.
- The writer uses immediate durability and two-phase commit for the entire batch. It publishes all accepted history and outbox changes under one cache write lock after commit. Cancelling a waiting request removes it from the queue. Once selected, the blocking worker finishes the transaction even if callers cancel.
- `silence_for_update` settles uncertain writes before edit validation. `commit_silence` compares the previously read silence with the recovered version under the writer lock. A changed or expired version rejects the edit before writing the update.
- If a commit returns an I/O error, the writer marks its handle for recovery and wakes the publisher. The next serialized operation reopens the database to resolve an ambiguous commit before proceeding. Surviving group heads keep their retry deadlines by event ID. Recovery errors reach every caller in the selected batch.
- If another process has the file open, `open` returns `Locked`. Ordinary file access and read failures return `Io`. Malformed headers, truncated files and invalid records return `Corrupt`. An unknown version or unreadable record also prevents startup. The server never discards state by itself.
