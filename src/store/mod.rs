mod batch;
mod disk;
mod outbox;
use crate::queue::Notification;
pub use outbox::{Outbox, OutboxStats};

#[cfg(test)]
pub(crate) mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::alerts::Fingerprint;
use crate::time::{rfc3339_millis, truncate_to_millis};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Silence {
    pub id: Uuid,
    pub selector: String,
    #[serde(with = "rfc3339_millis")]
    pub starts_at: DateTime<Utc>,
    #[serde(with = "rfc3339_millis")]
    pub ends_at: DateTime<Utc>,
    pub created_by: String,
    pub comment: String,
    #[serde(with = "rfc3339_millis")]
    pub updated_at: DateTime<Utc>,
    /// When the record may be deleted.
    #[serde(with = "rfc3339_millis")]
    pub expires_at: DateTime<Utc>,
}

impl Silence {
    pub(crate) fn ended(&self, now: DateTime<Utc>, expires_at: DateTime<Utc>) -> Self {
        Self {
            starts_at: self.starts_at.min(now),
            ends_at: now,
            updated_at: next_updated_at(now, Some(self.updated_at)),
            expires_at,
            ..self.clone()
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct NotificationKey {
    pub group_key: String,
    // Keep the legacy disk key readable so old entries can expire normally.
    receiver: String,
    integration: String,
}

impl NotificationKey {
    pub fn for_group(group_key: String) -> Self {
        Self {
            group_key,
            receiver: String::new(),
            integration: "queue/v1".into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotificationEntry {
    pub key: NotificationKey,
    /// Firing alerts committed to the outbox.
    pub firing: BTreeSet<Fingerprint>,
    /// Known firing members omitted from the last event due to suppression.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub muted: BTreeSet<Fingerprint>,
    /// Deadlines for unreplayed members of an incomplete group after restart.
    /// A subsequent delivery for another member must not extend these.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub unseen_until_ms: BTreeMap<Fingerprint, i64>,
    /// Decision time of the last committed event.
    #[serde(with = "rfc3339_millis")]
    pub notified_at: DateTime<Utc>,
    #[serde(with = "rfc3339_millis")]
    pub updated_at: DateTime<Utc>,
    #[serde(with = "rfc3339_millis")]
    pub expires_at: DateTime<Utc>,
}

impl NotificationEntry {
    fn truncate_timestamps(&mut self) -> DateTime<Utc> {
        self.notified_at = truncate_to_millis(self.notified_at);
        self.updated_at = truncate_to_millis(self.updated_at);
        self.expires_at = truncate_to_millis(self.expires_at);
        self.expires_at
    }

    pub(crate) fn knows(&self, fp: Fingerprint, now: DateTime<Utc>) -> bool {
        self.firing.contains(&fp) && self.valid_member(fp, now)
    }

    fn valid_member(&self, fp: Fingerprint, now: DateTime<Utc>) -> bool {
        self.expires_at > now
            && self
                .unseen_until_ms
                .get(&fp)
                .is_none_or(|until| *until > now.timestamp_millis())
    }

    pub(crate) fn valid_members(&self, now: DateTime<Utc>) -> BTreeSet<Fingerprint> {
        if self.expires_at <= now {
            return BTreeSet::new();
        }
        let mut members = self.firing.clone();
        // Only members missing after a restart can have earlier deadlines.
        for &fp in self.unseen_until_ms.keys() {
            if !self.valid_member(fp, now) {
                members.remove(&fp);
            }
        }
        members
    }
}

pub(crate) fn next_updated_at(now: DateTime<Utc>, stored: Option<DateTime<Utc>>) -> DateTime<Utc> {
    stored.map_or(now, |stored| now.max(stored + TimeDelta::milliseconds(1)))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Record {
    Silence(Silence),
    Notification(NotificationEntry),
}

impl Record {
    // Keep the in-memory record at the same precision as the persisted record.
    fn truncate_timestamps(&mut self) -> DateTime<Utc> {
        match self {
            Self::Silence(record) => {
                record.starts_at = truncate_to_millis(record.starts_at);
                record.ends_at = truncate_to_millis(record.ends_at);
                record.updated_at = truncate_to_millis(record.updated_at);
                record.expires_at = truncate_to_millis(record.expires_at);
                record.expires_at
            }
            Self::Notification(record) => record.truncate_timestamps(),
        }
    }
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum StoreError {
    #[error("notification history changed before commit")]
    StaleNotification,
    #[error("state file is already open")]
    Locked,
    #[error("unsupported state format version {0}")]
    UnsupportedVersion(u32),
    #[error("corrupt state: {0}")]
    Corrupt(String),
    #[error("state I/O error: {0}")]
    Io(String),
}

#[async_trait]
pub trait SilenceStore: Send + Sync {
    fn silence(&self, id: Uuid) -> Option<Arc<Silence>>;
    fn silences(&self) -> Vec<Arc<Silence>>;
    /// Increases whenever any silence changes or is purged.
    fn silence_revision(&self) -> u64;
    /// Expire by ID. Backends with deferred recovery must recover before even
    /// deciding that a delete is a no-op. False means the ID was absent.
    async fn expire_silence(
        &self,
        id: Uuid,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<bool, StoreError> {
        let Some(old) = self.silence(id) else {
            return Ok(false);
        };
        if old.ends_at > now
            && !self
                .commit_silence(Some(old.clone()), None, old.ended(now, expires_at), now)
                .await?
        {
            return Err(StoreError::Io("silence changed during expiration".into()));
        }
        Ok(true)
    }

    /// Compare with the recovered previous version and publish the edit atomically.
    async fn commit_silence(
        &self,
        previous: Option<Arc<Silence>>,
        ended: Option<Silence>,
        new: Silence,
        now: DateTime<Utc>,
    ) -> Result<bool, StoreError>;
    async fn write_silence(
        &self,
        silence: Silence,
        now: DateTime<Utc>,
    ) -> Result<bool, StoreError> {
        self.commit_silence(None, None, silence, now).await
    }
    async fn replace_silence(
        &self,
        ended: Silence,
        new: Silence,
        now: DateTime<Utc>,
    ) -> Result<bool, StoreError> {
        self.commit_silence(None, Some(ended), new, now).await
    }
}

#[async_trait]
pub trait NotificationLog: Send + Sync {
    /// Wait for selected writes and recover uncertain commits before
    /// discarding resolutions, including decisions that do not write.
    async fn settle_notifications(&self) -> Result<(), StoreError>;
    /// Commit a decision only if it still describes the history we read.
    /// History and the optional immutable event must become visible together.
    async fn commit_notification(
        &self,
        previous: Option<Arc<NotificationEntry>>,
        entry: NotificationEntry,
        event: Option<Notification>,
    ) -> Result<(), StoreError>;
    fn notification(&self, key: &NotificationKey) -> Option<Arc<NotificationEntry>>;
    async fn write_notification(
        &self,
        entry: NotificationEntry,
        now: DateTime<Utc>,
    ) -> Result<bool, StoreError>;
}

#[async_trait]
pub trait StateStore: SilenceStore + NotificationLog {
    fn outbox(&self) -> &dyn Outbox;
    async fn merge(&self, record: Record, now: DateTime<Utc>) -> Result<bool, StoreError> {
        match record {
            Record::Silence(silence) => self.write_silence(silence, now).await,
            Record::Notification(entry) => self.write_notification(entry, now).await,
        }
    }
    /// All records, for a full exchange between instances.
    fn snapshot(&self) -> Vec<Record>;
    async fn purge(&self, now: DateTime<Utc>) -> Result<usize, StoreError>;
}

/// Both backends share the same merge and publication logic.
#[derive(Debug, Default)]
pub struct Store {
    inner: Arc<StoreInner>,
}

impl Store {
    pub fn in_memory() -> Self {
        Self::default()
    }
    pub fn open(data_dir: &Path) -> Result<Self, StoreError> {
        let (disk, state) = disk::open(data_dir)?;
        Ok(Self {
            inner: Arc::new(StoreInner {
                state: RwLock::new(state),
                writer: Arc::new(Mutex::new(Some(disk))),
                ..StoreInner::default()
            }),
        })
    }
    async fn write(&self, mut record: Record, now: DateTime<Utc>) -> Result<bool, StoreError> {
        if record.truncate_timestamps() <= now {
            return Ok(false);
        }
        self.inner
            .update(move |store, database| store.merge(database, std::iter::once(record)))
            .await
    }
}

#[async_trait]
impl SilenceStore for Store {
    fn silence(&self, id: Uuid) -> Option<Arc<Silence>> {
        self.inner.state.read().unwrap().silences.get(&id).cloned()
    }

    fn silences(&self) -> Vec<Arc<Silence>> {
        self.inner
            .state
            .read()
            .unwrap()
            .silences
            .values()
            .cloned()
            .collect()
    }

    fn silence_revision(&self) -> u64 {
        self.inner.state.read().unwrap().silence_revision
    }

    async fn expire_silence(
        &self,
        id: Uuid,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<bool, StoreError> {
        self.inner
            .update(move |store, database| {
                let old = store.state.read().unwrap().silences.get(&id).cloned();
                let Some(old) = old else { return Ok(false) };
                if old.ends_at <= now {
                    return Ok(true);
                }
                let mut record = Record::Silence(old.ended(now, expires_at));
                if record.truncate_timestamps() <= now
                    || !store.merge(database, std::iter::once(record))?
                {
                    return Err(StoreError::Io("silence expiration was rejected".into()));
                }
                Ok(true)
            })
            .await
    }

    async fn commit_silence(
        &self,
        previous: Option<Arc<Silence>>,
        ended: Option<Silence>,
        new: Silence,
        now: DateTime<Utc>,
    ) -> Result<bool, StoreError> {
        if ended.as_ref().is_some_and(|old| old.id == new.id) {
            return Ok(false);
        }
        let mut records: Vec<_> = ended
            .into_iter()
            .chain([new])
            .map(Record::Silence)
            .collect();
        if records.iter_mut().any(|r| r.truncate_timestamps() <= now) {
            return Ok(false);
        }
        self.inner
            .update(move |store, database| {
                if let Some(old) = previous {
                    let state = store.state.read().unwrap();
                    if state.silences.get(&old.id) != Some(&old) || old.ends_at <= now {
                        return Ok(false);
                    }
                }
                store.merge(database, records.into_iter())
            })
            .await
    }
}

#[async_trait]
impl NotificationLog for Store {
    async fn settle_notifications(&self) -> Result<(), StoreError> {
        let guard = self.inner.writer.clone().lock_owned().await;
        if guard.as_ref().is_some_and(|disk| disk.needs_reopen) {
            self.inner
                .update_locked(guard, |_, db| db.map(|_| ()))
                .await?;
        }
        Ok(())
    }

    async fn commit_notification(
        &self,
        previous: Option<Arc<NotificationEntry>>,
        entry: NotificationEntry,
        event: Option<Notification>,
    ) -> Result<(), StoreError> {
        if event
            .as_ref()
            .is_some_and(|event| entry.key != NotificationKey::for_group(event.group_key.clone()))
        {
            return Err(StoreError::Corrupt(
                "notification group does not match history".into(),
            ));
        }
        self.inner
            .submit(batch::Write::Commit(Box::new(batch::Decision {
                previous,
                entry,
                event,
            })))
            .await
    }

    fn notification(&self, key: &NotificationKey) -> Option<Arc<NotificationEntry>> {
        self.inner
            .state
            .read()
            .unwrap()
            .notifications
            .get(key)
            .cloned()
    }

    async fn write_notification(
        &self,
        entry: NotificationEntry,
        now: DateTime<Utc>,
    ) -> Result<bool, StoreError> {
        self.write(Record::Notification(entry), now).await
    }
}

#[async_trait]
impl StateStore for Store {
    fn outbox(&self) -> &dyn Outbox {
        self
    }

    fn snapshot(&self) -> Vec<Record> {
        self.inner.state.read().unwrap().snapshot()
    }

    async fn purge(&self, now: DateTime<Utc>) -> Result<usize, StoreError> {
        self.inner
            .update(move |store, database| store.purge(database, now))
            .await
    }
}

#[derive(Debug, Default)]
struct State {
    outbox: outbox::Index,
    silences: BTreeMap<Uuid, Arc<Silence>>,
    notifications: BTreeMap<NotificationKey, Arc<NotificationEntry>>,
    silence_revision: u64,
}

impl State {
    fn apply(&mut self, writes: impl IntoIterator<Item = (Record, Vec<u8>)>) {
        for (record, _) in writes {
            match record {
                Record::Silence(record) => {
                    self.silences.insert(record.id, Arc::new(record));
                    self.silence_revision += 1;
                }
                Record::Notification(record) => {
                    self.notifications
                        .insert(record.key.clone(), Arc::new(record));
                }
            }
        }
    }

    fn reconcile(&mut self, mut persisted: Self) {
        let changed_or_removed = self
            .silences
            .iter()
            .filter(|(id, record)| persisted.silences.get(id) != Some(*record))
            .count();
        let added = persisted
            .silences
            .keys()
            .filter(|id| !self.silences.contains_key(id))
            .count();
        persisted.silence_revision = self.silence_revision + (changed_or_removed + added) as u64;
        persisted.outbox.restore_backoff(&self.outbox);
        *self = persisted;
    }

    fn snapshot(&self) -> Vec<Record> {
        self.silences
            .values()
            .map(|record| Record::Silence((**record).clone()))
            .chain(
                self.notifications
                    .values()
                    .map(|record| Record::Notification((**record).clone())),
            )
            .collect()
    }
}

#[derive(Debug, Default)]
struct StoreInner {
    batch: std::sync::Mutex<batch::Queue>,
    changed: tokio::sync::Notify,
    state: RwLock<State>,
    writer: Arc<Mutex<Option<disk::Disk>>>,
}

impl StoreInner {
    async fn update<T: Send + 'static>(
        self: &Arc<Self>,
        operation: impl FnOnce(&Self, Option<&redb::Database>) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let guard = self.writer.clone().lock_owned().await;
        self.update_locked(guard, move |store, db| operation(store, db?))
            .await
    }

    async fn update_locked<T: Send + 'static>(
        self: &Arc<Self>,
        guard: tokio::sync::OwnedMutexGuard<Option<disk::Disk>>,
        operation: impl FnOnce(
            &Self,
            Result<Option<&redb::Database>, StoreError>,
        ) -> Result<T, StoreError>
        + Send
        + 'static,
    ) -> Result<T, StoreError> {
        if guard.is_none() {
            let _guard = guard;
            return operation(self, Ok(None));
        }

        // Once scheduled, the blocking work owns the lock through both the
        // disk commit and memory update, even if the caller drops the future.
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            // Drop the worker's store reference before releasing the writer lock.
            let mut guard = guard;
            let store = store;
            let disk = guard.as_mut().expect("redb writer has a disk");
            let recovered = match disk.recover() {
                Ok(state) => state,
                Err(err) => return operation(&store, Err(err)),
            };
            if let Some(persisted) = recovered {
                // A failed commit may have reached disk. Read back its actual
                // outcome before evaluating the next merge or purge.
                store.state.write().unwrap().reconcile(persisted);
                store.changed.notify_one();
            }
            let database = disk.database.as_ref().expect("recovered database is open");
            let result = operation(&store, Ok(Some(database)));
            if matches!(&result, Err(StoreError::Io(_))) {
                disk.needs_reopen = true;
                store.changed.notify_one();
            }
            result
        })
        .await
        .map_err(|error| StoreError::Io(error.to_string()))?
    }

    fn merge(
        &self,
        database: Option<&redb::Database>,
        records: impl ExactSizeIterator<Item = Record>,
    ) -> Result<bool, StoreError> {
        let mut writes = Vec::with_capacity(records.len());
        for record in records {
            let state = self.state.read().unwrap();
            let json = match &record {
                Record::Silence(record) => winning_json(
                    record,
                    state.silences.get(&record.id).map(Arc::as_ref),
                    |record| record.updated_at,
                ),
                Record::Notification(record) => winning_json(
                    record,
                    state.notifications.get(&record.key).map(Arc::as_ref),
                    |record| record.updated_at,
                ),
            }?;
            let Some(json) = json else {
                return Ok(false);
            };
            writes.push((record, json));
        }
        if let Some(database) = database {
            disk::write(database, &writes, &[], std::iter::empty())?;
        }
        self.state.write().unwrap().apply(writes);
        Ok(true)
    }

    fn purge(
        &self,
        database: Option<&redb::Database>,
        now: DateTime<Utc>,
    ) -> Result<usize, StoreError> {
        let (silences, notifications) = {
            let state = self.state.read().unwrap();
            let silences: Vec<_> = state
                .silences
                .iter()
                .filter(|(_, record)| record.expires_at <= now)
                .map(|(id, _)| *id)
                .collect();
            let notifications: Vec<_> = state
                .notifications
                .iter()
                .filter(|(_, record)| record.expires_at <= now)
                .map(|(key, _)| key.clone())
                .collect();
            (silences, notifications)
        };
        let count = silences.len() + notifications.len();
        if count == 0 {
            return Ok(0);
        }
        if let Some(database) = database {
            disk::delete(database, &silences, &notifications)?;
        }
        let mut state = self.state.write().unwrap();
        state.silence_revision += silences.len() as u64;
        for id in silences {
            state.silences.remove(&id);
        }
        for key in notifications {
            state.notifications.remove(&key);
        }
        Ok(count)
    }
}

fn winning_json<T: Serialize>(
    incoming: &T,
    current: Option<&T>,
    updated_at: impl Fn(&T) -> DateTime<Utc>,
) -> Result<Option<Vec<u8>>, StoreError> {
    if let Some(current) = current {
        match updated_at(incoming).cmp(&updated_at(current)) {
            std::cmp::Ordering::Less => return Ok(None),
            std::cmp::Ordering::Equal => {
                let json = encode(incoming)?;
                return Ok((json > encode(current)?).then_some(json));
            }
            std::cmp::Ordering::Greater => {}
        }
    }
    encode(incoming).map(Some)
}

fn encode(record: &impl Serialize) -> Result<Vec<u8>, StoreError> {
    serde_json::to_vec(record).map_err(|error| StoreError::Corrupt(error.to_string()))
}
