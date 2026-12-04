use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use thiserror::Error;
use tokio::sync::Mutex as AsyncMutex;
use uuid::Uuid;

use crate::alerts::{Fingerprint, LabelSet};
use crate::diagnostics::{SelectorKind, report_selector_error};
use crate::selector::Selector;
use crate::store::{Record, Silence, StateStore, StoreError, next_updated_at};
use crate::time::{Clock, rfc3339_millis, truncate_to_millis};

#[cfg(test)]
mod tests;

pub struct Silences {
    inner: Arc<Inner>,
}

struct Inner {
    store: Arc<dyn StateStore>,
    clock: Arc<dyn Clock>,
    retention: Duration,
    writer: AsyncMutex<()>,
    cache: Mutex<MatchCache>,
}

#[derive(Debug, Clone)]
pub struct SilenceInput {
    pub id: Option<Uuid>,
    pub selector: String,
    pub starts_at: Option<DateTime<Utc>>,
    pub ends_at: DateTime<Utc>,
    pub created_by: String,
    pub comment: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SilenceState {
    Pending,
    Active,
    Expired,
}

impl SilenceState {
    pub(crate) const ALL: [Self; 3] = [Self::Pending, Self::Active, Self::Expired];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Active => "active",
            Self::Expired => "expired",
        }
    }
}

pub fn state(silence: &Silence, now: DateTime<Utc>) -> SilenceState {
    if now >= silence.ends_at {
        SilenceState::Expired
    } else if now < silence.starts_at {
        SilenceState::Pending
    } else {
        SilenceState::Active
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SilenceError {
    #[error("{0}")]
    Invalid(String),
    #[error("silence not found")]
    NotFound,
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl Silences {
    pub fn new(store: Arc<dyn StateStore>, clock: Arc<dyn Clock>, retention: Duration) -> Self {
        Self {
            inner: Arc::new(Inner {
                store,
                clock,
                retention,
                writer: AsyncMutex::new(()),
                cache: Mutex::new(MatchCache::default()),
            }),
        }
    }

    pub async fn set(&self, input: SilenceInput) -> Result<Uuid, SilenceError> {
        let inner = self.inner.clone();
        finish_change(async move { inner.set(input).await }).await
    }

    pub async fn expire(&self, id: Uuid) -> Result<(), SilenceError> {
        let inner = self.inner.clone();
        finish_change(async move {
            let _guard = inner.writer.lock().await;
            let silence = inner.store.silence(id).ok_or(SilenceError::NotFound)?;
            inner
                .end(&silence, truncate_to_millis(inner.clock.now()))
                .await
        })
        .await
    }

    pub fn get(&self, id: Uuid) -> Option<Arc<Silence>> {
        self.inner.store.silence(id)
    }

    pub fn list(&self) -> Vec<Arc<Silence>> {
        self.inner.store.silences()
    }

    /// Returns matching active silence IDs in ascending order.
    pub fn silenced_by(&self, labels: &LabelSet, now: DateTime<Utc>) -> Vec<Uuid> {
        let mut cache = self.inner.cache.lock().unwrap();
        cache.refresh(self.inner.store.as_ref());
        cache.matches(labels, now)
    }

    /// Drops cached results for alerts that no longer exist.
    pub fn retain_cache(&self, existing: &HashSet<Fingerprint>) {
        self.inner
            .cache
            .lock()
            .unwrap()
            .alerts
            .retain(|fingerprint, _| existing.contains(fingerprint));
    }
}

async fn finish_change<T: Send + 'static>(
    change: impl Future<Output = Result<T, SilenceError>> + Send + 'static,
) -> Result<T, SilenceError> {
    // The spawned task owns the entire change, including the write lock.
    tokio::spawn(change)
        .await
        .map_err(|error| StoreError::Io(error.to_string()))?
}

impl Inner {
    async fn set(&self, input: SilenceInput) -> Result<Uuid, SilenceError> {
        let _guard = self.writer.lock().await;
        let now = truncate_to_millis(self.clock.now());
        let previous = match input.id {
            Some(id) => Some(self.store.silence(id).ok_or(SilenceError::NotFound)?),
            None => None,
        };

        let selector = Selector::compile(&input.selector)
            .map_err(|error| SilenceError::Invalid(format!("selector: {error}")))?;
        if selector.matches(&LabelSet::empty()).unwrap_or(false) {
            return Err(SilenceError::Invalid(
                "selector: at least one condition must require a label".into(),
            ));
        }
        if input.created_by.trim().is_empty() {
            return Err(SilenceError::Invalid("created_by must not be empty".into()));
        }
        if input.comment.trim().is_empty() {
            return Err(SilenceError::Invalid("comment must not be empty".into()));
        }

        let requested_start = input.starts_at.map(truncate_to_millis);
        let in_place = previous.as_deref().filter(|old| {
            old.selector == input.selector
                && match state(old, now) {
                    SilenceState::Active => requested_start
                        .is_none_or(|start| start == truncate_to_millis(old.starts_at)),
                    SilenceState::Pending => requested_start.is_none_or(|start| start >= now),
                    SilenceState::Expired => false,
                }
        });
        let (id, starts_at) = match in_place {
            Some(old) => (old.id, requested_start.unwrap_or(old.starts_at)),
            None => (Uuid::new_v4(), requested_start.unwrap_or(now).max(now)),
        };
        let ends_at = truncate_to_millis(input.ends_at);
        rfc3339_millis::validate_year(&ends_at)
            .map_err(|error| SilenceError::Invalid(format!("ends_at: {error}")))?;
        if ends_at <= starts_at || ends_at <= now {
            return Err(SilenceError::Invalid(
                "ends_at must be after starts_at and in the future".into(),
            ));
        }

        self.write(
            Silence {
                id,
                selector: input.selector,
                starts_at,
                ends_at,
                created_by: input.created_by,
                comment: input.comment,
                updated_at: next_updated_at(now, in_place.map(|old| old.updated_at)),
                expires_at: self.expires_at(ends_at)?,
            },
            now,
        )
        .await?;
        if let Some(old) = previous.filter(|old| old.id != id) {
            self.end(&old, now).await?;
        }
        Ok(id)
    }

    async fn end(&self, old: &Silence, now: DateTime<Utc>) -> Result<(), SilenceError> {
        let mut silence = old.clone();
        match state(old, now) {
            SilenceState::Expired => return Ok(()),
            SilenceState::Pending => silence.starts_at = now,
            SilenceState::Active => {}
        }
        silence.ends_at = now;
        silence.updated_at = next_updated_at(now, Some(old.updated_at));
        silence.expires_at = self.expires_at(now)?;
        self.write(silence, now).await
    }

    fn expires_at(&self, ends_at: DateTime<Utc>) -> Result<DateTime<Utc>, SilenceError> {
        let expires_at = TimeDelta::from_std(self.retention)
            .ok()
            .and_then(|retention| ends_at.checked_add_signed(retention))
            .ok_or_else(|| SilenceError::Invalid("expires_at is out of range".into()))?;
        rfc3339_millis::validate_year(&expires_at).map_err(|error| {
            SilenceError::Invalid(format!("expires_at after adding retention: {error}"))
        })?;
        Ok(expires_at)
    }

    async fn write(&self, silence: Silence, now: DateTime<Utc>) -> Result<(), SilenceError> {
        if !self.store.merge(Record::Silence(silence), now).await? {
            return Err(StoreError::Io("silence write was rejected by the store".into()).into());
        }
        Ok(())
    }
}

#[derive(Default)]
struct MatchCache {
    revision: Option<u64>,
    latest_sequence: u64,
    by_id: HashMap<Uuid, u64>,
    silences: BTreeMap<u64, CompiledSilence>,
    alerts: HashMap<Fingerprint, AlertMatches>,
}

struct CompiledSilence {
    record: Arc<Silence>,
    selector: Option<Selector>,
}

#[derive(Default)]
struct AlertMatches {
    checked_through: u64,
    matching: Vec<u64>,
    unchecked: Vec<u64>,
}

impl MatchCache {
    fn refresh(&mut self, store: &dyn StateStore) {
        let revision = store.silence_revision();
        if self.revision == Some(revision) {
            return;
        }

        // Read the revision first so a concurrent write cannot hide a newer snapshot.
        let mut previous = std::mem::take(&mut self.by_id);
        for record in store.silences() {
            let id = record.id;
            if let Some(sequence) = previous.remove(&id) {
                let compiled = self.silences.get_mut(&sequence).unwrap();
                if compiled.record.selector == record.selector {
                    compiled.record = record;
                    self.by_id.insert(id, sequence);
                    continue;
                }
                self.silences.remove(&sequence);
            }

            let selector = match Selector::compile(&record.selector) {
                Ok(selector) => Some(selector),
                Err(error) => {
                    tracing::error!(kind = "silence", %id, %error, "stored silence selector failed to compile");
                    None
                }
            };
            self.latest_sequence += 1;
            self.by_id.insert(id, self.latest_sequence);
            self.silences
                .insert(self.latest_sequence, CompiledSilence { record, selector });
        }
        for sequence in previous.into_values() {
            self.silences.remove(&sequence);
        }
        self.revision = Some(revision);
    }

    fn matches(&mut self, labels: &LabelSet, now: DateTime<Utc>) -> Vec<Uuid> {
        use std::ops::Bound::{Excluded, Unbounded};

        let alert = self.alerts.entry(labels.fingerprint()).or_default();
        alert.unchecked.extend(
            self.silences
                .range((Excluded(alert.checked_through), Unbounded))
                .map(|(&sequence, _)| sequence),
        );
        alert.checked_through = self.latest_sequence;

        alert.unchecked.retain(|sequence| {
            let Some(silence) = self.silences.get(sequence) else {
                return false;
            };
            let Some(selector) = &silence.selector else {
                return false;
            };
            // An update can extend a silence skipped at its previous end time.
            if now >= silence.record.ends_at {
                return true;
            }
            match selector.matches(labels) {
                Ok(true) => alert.matching.push(*sequence),
                Ok(false) => {}
                Err(error) => report_selector_error(
                    SelectorKind::Silence,
                    &silence.record.id.to_string(),
                    &error,
                ),
            }
            false
        });

        let mut active = Vec::new();
        alert.matching.retain(|sequence| {
            let Some(silence) = self.silences.get(sequence) else {
                return false;
            };
            if state(&silence.record, now) == SilenceState::Active {
                active.push(silence.record.id);
            }
            true
        });
        active.sort_unstable();
        active
    }
}
