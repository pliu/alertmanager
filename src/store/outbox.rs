//! Only the index lives in memory on disk-backed deployments. A slow broker
//! must not keep every pending notification's alert payload in RAM.
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::{sync::Notify, time::Instant};
use uuid::Uuid;

use super::{Store, StoreError, disk};
use crate::queue::Notification;

#[derive(Debug, Default, Clone, Copy)]
pub struct OutboxStats {
    pub pending: usize,
    pub oldest: Option<DateTime<Utc>>,
}

#[async_trait]
pub trait Outbox: Send + Sync {
    fn stats(&self) -> OutboxStats;
    fn changed(&self) -> &Notify;
    /// Defer only this group. Retry timing is process-local.
    fn defer(&self, event: &Notification, until: Instant);
    /// Fetch at most one ready event per group and the next retry time.
    async fn heads(
        &self,
        skip: &HashSet<Uuid>,
        limit: usize,
    ) -> Result<(Vec<Arc<Notification>>, Option<Instant>), StoreError>;
    /// Remove only the acknowledged head. Repeated acknowledgements are harmless.
    async fn acknowledge(&self, event: &Notification) -> Result<(), StoreError>;
}

#[derive(Debug)]
struct Item {
    sequence: u64,
    ready: Instant,
    id: Uuid,
    created_at: DateTime<Utc>,
    memory: Option<Arc<Notification>>,
}

#[derive(Debug, Default)]
pub(super) struct Index {
    groups: BTreeMap<Arc<str>, VecDeque<Item>>,
    // Scheduling by time avoids rescanning the entire delayed backlog
    // on every failed delivery during a broker outage.
    heads: BTreeMap<(Instant, u64), Arc<str>>,
    last: u64,
    count: usize,
}

impl Index {
    pub(super) fn next(&self) -> Result<u64, StoreError> {
        self.last
            .checked_add(1)
            .ok_or_else(|| StoreError::Corrupt("outbox sequence exhausted".into()))
    }

    pub(super) fn push(&mut self, sequence: u64, event: Notification, memory: bool) {
        let key: Arc<str> = event.group_key.as_str().into();
        let group = self.groups.entry(key.clone()).or_default();
        let ready = Instant::now();
        if group.is_empty() {
            self.heads.insert((ready, sequence), key);
        }
        group.push_back(Item {
            sequence,
            ready,
            id: event.id,
            created_at: event.created_at,
            memory: memory.then(|| Arc::new(event)),
        });
        self.last = sequence;
        self.count += 1;
    }

    fn pop(&mut self, key: &str) {
        let group = self.groups.get_mut(key).unwrap();
        let item = group.pop_front().unwrap();
        let group_key = self.heads.remove(&(item.ready, item.sequence)).unwrap();
        if let Some(next) = group.front() {
            self.heads.insert((next.ready, next.sequence), group_key);
        } else {
            self.groups.remove(key);
        }
        self.count -= 1;
    }

    fn head(&self, key: &str) -> Option<&Item> {
        self.groups.get(key)?.front()
    }
}

#[async_trait]
impl Outbox for Store {
    fn stats(&self) -> OutboxStats {
        let state = self.inner.state.read().unwrap();
        let index = &state.outbox;
        OutboxStats {
            pending: index.count,
            oldest: index.groups.values().map(|group| group[0].created_at).min(),
        }
    }

    fn defer(&self, event: &Notification, until: Instant) {
        let mut state = self.inner.state.write().unwrap();
        let index = &mut state.outbox;
        let Some(head) = index
            .groups
            .get_mut(event.group_key.as_str())
            .and_then(|group| group.front_mut())
            .filter(|head| head.id == event.id)
        else {
            return;
        };
        let key = index.heads.remove(&(head.ready, head.sequence)).unwrap();
        head.ready = until;
        index.heads.insert((until, head.sequence), key);
    }

    fn changed(&self) -> &Notify {
        &self.inner.changed
    }

    async fn heads(
        &self,
        skip: &HashSet<Uuid>,
        limit: usize,
    ) -> Result<(Vec<Arc<Notification>>, Option<Instant>), StoreError> {
        let skip = skip.clone();
        self.inner
            .update(move |store, db| {
                let state = store.state.read().unwrap();
                let index = &state.outbox;
                let now = Instant::now();
                let mut wake = None;
                let selected = index
                    .heads
                    .values()
                    .map(|key| &index.groups[key][0])
                    .filter(|item| !skip.contains(&item.id))
                    .take_while(|item| {
                        if item.ready > now {
                            wake = Some(item.ready);
                            return false;
                        }
                        true
                    })
                    .take(limit);
                let events = match db {
                    Some(db) => {
                        let keys: Vec<_> = selected.map(|item| (item.sequence, item.id)).collect();
                        drop(state);
                        disk::read_events(db, keys.into_iter())?
                    }
                    None => selected.map(|item| item.memory.clone().unwrap()).collect(),
                };
                Ok((events, wake))
            })
            .await
    }

    async fn acknowledge(&self, event: &Notification) -> Result<(), StoreError> {
        let key = event.group_key.clone();
        let id = event.id;
        self.inner
            .update(move |store, db| {
                let sequence = {
                    let state = store.state.read().unwrap();
                    let Some(item) = state.outbox.head(&key).filter(|item| item.id == id) else {
                        return Ok(());
                    };
                    item.sequence
                };
                if let Some(db) = db {
                    disk::acknowledge(db, sequence)?;
                }
                store.state.write().unwrap().outbox.pop(&key);
                Ok(())
            })
            .await
    }
}
