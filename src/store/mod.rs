mod batch;
mod disk;
mod outbox;
use crate::notification_event::{Notification, NotificationId};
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
    pub team: crate::team::Scope,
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
    fn truncate_timestamps(&mut self) -> DateTime<Utc> {
        self.starts_at = truncate_to_millis(self.starts_at);
        self.ends_at = truncate_to_millis(self.ends_at);
        self.updated_at = truncate_to_millis(self.updated_at);
        self.expires_at = truncate_to_millis(self.expires_at);
        self.expires_at
    }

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotificationEntry {
    pub group_key: String,
    /// Firing alerts committed to the outbox.
    pub firing: BTreeSet<Fingerprint>,
    /// Known firing members omitted from the last event due to suppression.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub muted: BTreeSet<Fingerprint>,
    /// Per-member expiry overrides when a partial replay spans two retention
    /// windows.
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
    fn truncate_timestamps(&mut self) {
        self.notified_at = truncate_to_millis(self.notified_at);
        self.updated_at = truncate_to_millis(self.updated_at);
        self.expires_at = truncate_to_millis(self.expires_at);
    }
}

pub(crate) fn next_updated_at(now: DateTime<Utc>, stored: Option<DateTime<Utc>>) -> DateTime<Utc> {
    stored.map_or(now, |stored| now.max(stored + TimeDelta::milliseconds(1)))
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
    /// Wait for in-flight writes and recover uncertain commits before validating an edit.
    async fn silence_for_update(&self, id: Uuid) -> Result<Option<Arc<Silence>>, StoreError>;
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
    ) -> Result<bool, StoreError>;

    /// Insert if absent or atomically update the supplied live version.
    async fn commit_silence(
        &self,
        previous: Option<Arc<Silence>>,
        new: Silence,
        now: DateTime<Utc>,
    ) -> Result<bool, StoreError>;
}

#[async_trait]
pub trait NotificationLog: Send + Sync {
    /// Wait for selected writes and recover uncertain commits before
    /// discarding resolutions, including decisions that do not write.
    async fn settle_notifications(&self) -> Result<(), StoreError>;
    /// Commit a decision only if it still describes the history we read.
    /// updated_at must advance at millisecond precision.
    /// The writer assigns the event's epoch and sequence. The updated
    /// producer cursor, event and history must become visible together.
    async fn commit_notification(
        &self,
        previous: Option<Arc<NotificationEntry>>,
        entry: NotificationEntry,
        event: Option<Notification>,
    ) -> Result<(), StoreError>;
    fn notification(&self, key: &str) -> Option<Arc<NotificationEntry>>;
}

#[async_trait]
pub trait StateStore: SilenceStore + NotificationLog {
    fn outbox(&self) -> Arc<dyn Outbox>;
    async fn purge(&self, now: DateTime<Utc>) -> Result<usize, StoreError>;
}

#[derive(Clone, Debug, Default)]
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
                disk: Some(RwLock::new(disk)),
                ..StoreInner::default()
            }),
        })
    }
}

#[async_trait]
impl SilenceStore for Store {
    async fn silence_for_update(&self, id: Uuid) -> Result<Option<Arc<Silence>>, StoreError> {
        self.inner.settle().await?;
        Ok(self.silence(id))
    }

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
                let mut record = old.ended(now, expires_at);
                if record.truncate_timestamps() <= now {
                    return Err(StoreError::Io("silence expiration was rejected".into()));
                }
                store.write_silence(database, record)?;
                Ok(true)
            })
            .await
    }

    async fn commit_silence(
        &self,
        previous: Option<Arc<Silence>>,
        mut new: Silence,
        now: DateTime<Utc>,
    ) -> Result<bool, StoreError> {
        if new.truncate_timestamps() <= now {
            return Ok(false);
        }
        self.inner
            .update(move |store, database| {
                let current = store.state.read().unwrap().silences.get(&new.id).cloned();
                if current != previous
                    || current.is_some_and(|old| {
                        old.team != new.team
                            || old.ends_at <= now
                            || new.updated_at <= old.updated_at
                    })
                {
                    return Ok(false);
                }
                store.write_silence(database, new)?;
                Ok(true)
            })
            .await
    }
}

#[async_trait]
impl NotificationLog for Store {
    async fn settle_notifications(&self) -> Result<(), StoreError> {
        self.inner.settle().await
    }

    async fn commit_notification(
        &self,
        previous: Option<Arc<NotificationEntry>>,
        entry: NotificationEntry,
        event: Option<Notification>,
    ) -> Result<(), StoreError> {
        if event
            .as_ref()
            .is_some_and(|event| entry.group_key != event.group_key)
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

    fn notification(&self, key: &str) -> Option<Arc<NotificationEntry>> {
        self.inner
            .state
            .read()
            .unwrap()
            .notifications
            .get(key)
            .cloned()
    }
}

#[async_trait]
impl StateStore for Store {
    fn outbox(&self) -> Arc<dyn Outbox> {
        Arc::new(self.clone())
    }

    async fn purge(&self, now: DateTime<Utc>) -> Result<usize, StoreError> {
        self.inner
            .update(move |store, database| store.purge(database, now))
            .await
    }
}

#[derive(Debug)]
struct Producer {
    epoch: Uuid,
    last: u64,
}

impl Default for Producer {
    fn default() -> Self {
        Self {
            epoch: Uuid::new_v4(),
            last: 0,
        }
    }
}

impl Producer {
    fn next(&self, offset: usize) -> Result<NotificationId, StoreError> {
        let sequence = self
            .last
            .checked_add(1 + offset as u64)
            .ok_or_else(|| StoreError::Corrupt("notification sequence exhausted".into()))?;
        Ok(NotificationId {
            epoch: self.epoch,
            sequence,
        })
    }
}

#[derive(Debug, Default)]
struct State {
    producer: Producer,
    outbox: outbox::Index,
    silences: BTreeMap<Uuid, Arc<Silence>>,
    notifications: BTreeMap<String, Arc<NotificationEntry>>,
    silence_revision: u64,
}

impl State {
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
}

#[derive(Debug, Default)]
struct StoreInner {
    batch: std::sync::Mutex<batch::Queue>,
    changed: tokio::sync::Notify,
    state: RwLock<State>,
    writer: Arc<Mutex<()>>,
    // Ordinary redb reads and writes share the handle. Only recovery replaces it.
    disk: Option<RwLock<disk::Disk>>,
}

impl StoreInner {
    async fn settle(self: &Arc<Self>) -> Result<(), StoreError> {
        let guard = self.writer.clone().lock_owned().await;
        if self
            .disk
            .as_ref()
            .is_some_and(|slot| slot.read().unwrap().needs_reopen)
        {
            self.update_locked(guard, |_, db| db.map(|_| ())).await?;
        }
        Ok(())
    }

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
        guard: tokio::sync::OwnedMutexGuard<()>,
        operation: impl FnOnce(
            &Self,
            Result<Option<&redb::Database>, StoreError>,
        ) -> Result<T, StoreError>
        + Send
        + 'static,
    ) -> Result<T, StoreError> {
        if self.disk.is_none() {
            let _guard = guard;
            return operation(self, Ok(None));
        }

        // Once scheduled, the blocking work owns the lock through both the
        // disk commit and memory update, even if the caller drops the future.
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            // Drop the worker's store reference before releasing the writer lock.
            let _guard = guard;
            let store = store;
            let slot = store.disk.as_ref().unwrap();
            if slot.read().unwrap().needs_reopen {
                let mut disk = slot.write().unwrap();
                let persisted = match disk.recover() {
                    Ok(state) => state,
                    Err(err) => return operation(&store, Err(err)),
                };
                // Keep reads excluded until both the handle and index agree.
                store.state.write().unwrap().reconcile(persisted);
                store.changed.notify_one();
            }
            let disk = slot.read().unwrap();
            let database = disk.database.as_ref().expect("recovered database is open");
            let result = operation(&store, Ok(Some(database)));
            if matches!(&result, Err(StoreError::Io(_))) {
                drop(disk);
                slot.write().unwrap().needs_reopen = true;
                store.changed.notify_one();
            }
            result
        })
        .await
        .map_err(|error| StoreError::Io(error.to_string()))?
    }

    fn write_silence(
        &self,
        database: Option<&redb::Database>,
        record: Silence,
    ) -> Result<(), StoreError> {
        if let Some(database) = database {
            disk::write_silence(database, &record)?;
        }
        let mut state = self.state.write().unwrap();
        state.silences.insert(record.id, Arc::new(record));
        state.silence_revision += 1;
        Ok(())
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
