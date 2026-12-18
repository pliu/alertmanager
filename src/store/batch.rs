//! Group concurrent outbox operations behind the existing store writer.
//! An idle writer starts immediately. There is no timer or background task.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use tokio::sync::oneshot;
use uuid::Uuid;

use super::{NotificationEntry, State, StoreError, StoreInner, disk, winning_json};
use crate::notification::Notification;

pub(super) const MAX_BATCH: usize = 128;
type Reply = oneshot::Sender<Result<(), StoreError>>;

#[derive(Debug)]
pub(super) struct Decision {
    pub previous: Option<Arc<NotificationEntry>>,
    pub entry: NotificationEntry,
    pub event: Option<Notification>,
}

#[derive(Debug)]
pub(super) enum Write {
    Commit(Box<Decision>),
    Ack { key: String, id: Uuid },
}

#[derive(Debug, Default)]
pub(super) struct Queue {
    next: u64,
    pending: BTreeMap<u64, (Write, Reply)>,
}

// A cancelled flush must not leave its payload queued for a later writer.
// Once selected, the blocking worker owns the operation through commit.
struct Ticket<'a> {
    queue: &'a Mutex<Queue>,
    id: u64,
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        self.queue.lock().unwrap().pending.remove(&self.id);
    }
}

impl StoreInner {
    pub(super) async fn submit(self: &Arc<Self>, write: Write) -> Result<(), StoreError> {
        let (send, mut reply) = oneshot::channel();
        let ticket = {
            let mut queue = self.batch.lock().unwrap();
            let id = queue.next;
            queue.next += 1;
            queue.pending.insert(id, (write, send));
            Ticket {
                queue: &self.batch,
                id,
            }
        };

        // The first waiter to acquire the writer takes responsibility for
        // its peers. A cancelled waiter never strands the rest of the queue.
        let guard = tokio::select! {
            biased;
            result = &mut reply => return result.map_err(writer_stopped)?,
            guard = self.writer.clone().lock_owned() => guard,
        };
        let requests = {
            let mut queue = self.batch.lock().unwrap();
            // The previous writer may have finished between the two polls.
            let Some(own) = queue.pending.remove(&ticket.id) else {
                return reply.try_recv().map_err(writer_stopped)?;
            };
            // Include our own request even if concurrent registrations raced
            // for the writer. Stage the selected requests in registration order.
            let mut selected = std::iter::from_fn(|| queue.pending.pop_first())
                .take(MAX_BATCH - 1)
                .collect::<Vec<_>>();
            let at = selected.partition_point(|(id, _)| *id < ticket.id);
            selected.insert(at, (ticket.id, own));
            selected
        };
        let result = self
            .update_locked(guard, move |store, db| {
                let requests = requests.into_iter().map(|(_, request)| request);
                match db {
                    Ok(db) => store.flush_batch(db, requests),
                    Err(error) => {
                        for (_, reply) in requests {
                            let _ = reply.send(Err(error.clone()));
                        }
                        Err(error)
                    }
                }
            })
            .await;
        reply
            .try_recv()
            .unwrap_or_else(|error| result.and(Err(writer_stopped(error))))
    }

    fn flush_batch(
        &self,
        db: Option<&redb::Database>,
        requests: impl Iterator<Item = (Write, Reply)>,
    ) -> Result<(), StoreError> {
        let mut batch = Batch::default();
        let mut accepted = Vec::new();
        {
            let state = self.state.read().unwrap();
            for (write, reply) in requests {
                match batch.stage(&state, write) {
                    Ok(()) => accepted.push(reply),
                    Err(error) => {
                        let _ = reply.send(Err(error));
                    }
                }
            }
        }
        let result = batch.commit(self, db);
        for reply in accepted {
            let _ = reply.send(result.clone());
        }
        result
    }
}

fn writer_stopped(error: impl std::fmt::Display) -> StoreError {
    StoreError::Io(format!(
        "outbox writer stopped before completing the batch: {error}"
    ))
}

#[derive(Default)]
struct Batch {
    histories: BTreeMap<String, (NotificationEntry, Vec<u8>)>,
    events: Vec<(u64, Notification)>,
    acknowledged: BTreeMap<String, u64>,
}

impl Batch {
    fn stage(&mut self, state: &State, write: Write) -> Result<(), StoreError> {
        match write {
            Write::Ack { key, id } => {
                if let Some(sequence) = state.outbox.head_sequence(&key, id) {
                    self.acknowledged.insert(key, sequence);
                }
            }
            Write::Commit(decision) => {
                let Decision {
                    previous,
                    mut entry,
                    event,
                } = *decision;
                entry.truncate_timestamps();
                // A second decision for the same group must see the first
                // one's history, even though neither is visible to readers yet.
                let current = match self.histories.get(&entry.group_key) {
                    Some((staged, _)) => Some(staged),
                    None => state.notifications.get(&entry.group_key).map(Arc::as_ref),
                };
                if current != previous.as_deref() {
                    return Err(StoreError::StaleNotification);
                }
                let json = winning_json(&entry, current, |entry| entry.updated_at)?
                    .ok_or(StoreError::StaleNotification)?;
                if let Some(event) = event {
                    let sequence = state.outbox.next(self.events.len())?;
                    self.events.push((sequence, event));
                }
                self.histories
                    .insert(entry.group_key.clone(), (entry, json));
            }
        }
        Ok(())
    }

    fn commit(self, store: &StoreInner, db: Option<&redb::Database>) -> Result<(), StoreError> {
        if self.histories.is_empty() && self.acknowledged.is_empty() {
            return Ok(());
        }
        if let Some(db) = db {
            disk::write(
                db,
                self.histories.values(),
                &self.events,
                self.acknowledged.values().copied(),
            )?;
        }
        let mut state = store.state.write().unwrap();
        for key in self.acknowledged.keys() {
            state.outbox.pop(key);
        }
        let changed = !self.events.is_empty();
        for (sequence, event) in self.events {
            state.outbox.push(sequence, event, db.is_none());
        }
        state.notifications.extend(
            self.histories
                .into_iter()
                .map(|(key, (entry, _))| (key, Arc::new(entry))),
        );
        if changed {
            store.changed.notify_one();
        }
        Ok(())
    }
}
