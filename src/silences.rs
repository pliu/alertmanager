use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use thiserror::Error;
use tokio::sync::Mutex as AsyncMutex;
use uuid::Uuid;

use crate::alerts::{Fingerprint, LabelSet};
use crate::diagnostics::{Reporter, SelectorKind};
use crate::selector::Selector;
use crate::store::{Silence, SilenceStore, StoreError, next_updated_at};
use crate::time::{Clock, rfc3339_millis, truncate_to_millis};

#[cfg(test)]
mod tests;

pub struct Silences {
    reporter: Reporter,
    inner: Arc<Inner>,
}

struct Inner {
    store: Arc<dyn SilenceStore>,
    clock: Arc<dyn Clock>,
    retention: Duration,
    writer: AsyncMutex<()>,
    cache: RwLock<Arc<MatchCache>>,
    refreshing: AsyncMutex<()>,
    alerts: Mutex<HashMap<Fingerprint, Arc<Mutex<AlertMatches>>>>,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SilenceState {
    Pending,
    Active,
    Expired,
}

impl SilenceState {
    pub(crate) const ALL: [Self; 3] = [Self::Pending, Self::Active, Self::Expired];

    pub fn as_str(self) -> &'static str {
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
    #[error("This silence has changed or ended. Reload it before editing or create a new silence.")]
    Conflict,
    #[error("silence not found")]
    NotFound,
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl Silences {
    pub fn new(store: Arc<dyn SilenceStore>, clock: Arc<dyn Clock>, retention: Duration) -> Self {
        Self::with_reporter(store, clock, retention, Reporter::default())
    }

    pub(crate) fn with_reporter(
        store: Arc<dyn SilenceStore>,
        clock: Arc<dyn Clock>,
        retention: Duration,
        reporter: Reporter,
    ) -> Self {
        Self {
            reporter,
            inner: Arc::new(Inner {
                store,
                clock,
                retention,
                writer: AsyncMutex::new(()),
                cache: Default::default(),
                refreshing: Default::default(),
                alerts: Default::default(),
            }),
        }
    }

    pub async fn set(&self, input: SilenceInput) -> Result<Uuid, SilenceError> {
        self.set_if_current(input, None).await
    }

    pub async fn set_if_current(
        &self,
        input: SilenceInput,
        expected: Option<DateTime<Utc>>,
    ) -> Result<Uuid, SilenceError> {
        let inner = self.inner.clone();
        let source = input.selector.clone();
        let validation = crate::selector::offload(move || {
            let selector = Selector::cached(&source)
                .map_err(|error| SilenceError::Invalid(format!("selector: {error}")))?;
            if selector.matches(&LabelSet::empty()).unwrap_or(false) {
                return Err(SilenceError::Invalid(
                    "selector: at least one condition must require a label".into(),
                ));
            }
            Ok(())
        })
        .await
        .map_err(|error| StoreError::Io(error.to_string()))?;
        finish_change(async move { inner.set(input, expected, validation).await }).await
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
        SilenceSnapshot {
            owner: self,
            now,
            cache: self.inner.snapshot(now),
        }
        .matches(labels)
    }

    pub(crate) async fn snapshot(&self, now: DateTime<Utc>) -> SilenceSnapshot<'_> {
        let cache = if let Some(cache) = self.inner.current(now) {
            cache
        } else {
            let _refresh = self.inner.refreshing.lock().await;
            if let Some(cache) = self.inner.current(now) {
                return SilenceSnapshot {
                    owner: self,
                    now,
                    cache,
                };
            }
            let inner = self.inner.clone();
            crate::selector::offload(move || inner.snapshot(now))
                .await
                .expect("silence cache refresh failed")
        };
        SilenceSnapshot {
            owner: self,
            now,
            cache,
        }
    }

    /// Drops cached results for alerts that no longer exist.
    pub fn retain_cache(&self, existing: &HashSet<Fingerprint>) {
        self.inner
            .alerts
            .lock()
            .unwrap()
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

pub(crate) struct SilenceSnapshot<'a> {
    owner: &'a Silences,
    now: DateTime<Utc>,
    cache: Arc<MatchCache>,
}

impl SilenceSnapshot<'_> {
    pub(crate) fn matches(&self, labels: &LabelSet) -> Vec<Uuid> {
        let inner = &self.owner.inner;
        let per_alert = inner
            .alerts
            .lock()
            .unwrap()
            .entry(labels.fingerprint())
            .or_default()
            .clone();
        let mut alert = per_alert.lock().unwrap();
        // Late readers of a previous generation must not discard newer matches.
        if !Arc::ptr_eq(&self.cache, &inner.cache.read().unwrap()) {
            return self.cache.matches(
                &mut AlertMatches::default(),
                labels,
                self.now,
                &self.owner.reporter,
            );
        }
        self.cache
            .matches(&mut alert, labels, self.now, &self.owner.reporter)
    }
}

impl Inner {
    fn current(&self, now: DateTime<Utc>) -> Option<Arc<MatchCache>> {
        let cache = self.cache.read().unwrap().clone();
        cache
            .valid(self.store.silence_revision(), now)
            .then_some(cache)
    }

    fn snapshot(&self, now: DateTime<Utc>) -> Arc<MatchCache> {
        loop {
            let previous = self.cache.read().unwrap().clone();
            let revision = self.store.silence_revision();
            if previous.valid(revision, now) {
                return previous;
            }
            let next = Arc::new(previous.refresh(self.store.as_ref(), revision, now));
            let mut cache = self.cache.write().unwrap();
            if Arc::ptr_eq(&previous, &cache) {
                *cache = next.clone();
                return next;
            }
        }
    }
    async fn set(
        &self,
        input: SilenceInput,
        expected: Option<DateTime<Utc>>,
        validation: Result<(), SilenceError>,
    ) -> Result<Uuid, SilenceError> {
        let _guard = self.writer.lock().await;
        let now = truncate_to_millis(self.clock.now());
        let previous = match input.id {
            Some(id) => Some(self.store.silence(id).ok_or(SilenceError::NotFound)?),
            None => None,
        };

        if let Some(expected) = expected {
            let old = previous
                .as_ref()
                .ok_or_else(|| SilenceError::Invalid("expectedUpdatedAt requires an id".into()))?;
            if truncate_to_millis(old.updated_at) != expected
                || state(old, now) == SilenceState::Expired
            {
                return Err(SilenceError::Conflict);
            }
        }
        validation?;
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

        let new = Silence {
            id,
            selector: input.selector,
            starts_at,
            ends_at,
            created_by: input.created_by,
            comment: input.comment,
            updated_at: next_updated_at(now, in_place.map(|old| old.updated_at)),
            expires_at: self.expires_at(ends_at)?,
        };
        if let Some(old) =
            previous.filter(|old| old.id != id && state(old, now) != SilenceState::Expired)
        {
            let ended = self.ended(&old, now)?;
            if !self.store.replace_silence(ended, new, now).await? {
                return Err(
                    StoreError::Io("silence replacement was rejected by the store".into()).into(),
                );
            }
        } else {
            self.write(new, now).await?;
        }
        Ok(id)
    }

    async fn end(&self, old: &Silence, now: DateTime<Utc>) -> Result<(), SilenceError> {
        if state(old, now) == SilenceState::Expired {
            return Ok(());
        }
        self.write(self.ended(old, now)?, now).await
    }

    fn ended(&self, old: &Silence, now: DateTime<Utc>) -> Result<Silence, SilenceError> {
        let mut silence = old.clone();
        silence.starts_at = silence.starts_at.min(now);
        silence.ends_at = now;
        silence.updated_at = next_updated_at(now, Some(old.updated_at));
        silence.expires_at = self.expires_at(now)?;
        Ok(silence)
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
        if !self.store.write_silence(silence, now).await? {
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
    expired_through: Option<DateTime<Utc>>,
    next_expiry: Option<DateTime<Utc>>,
}

struct CompiledSilence {
    record: Arc<Silence>,
    selector: Option<Arc<Selector>>,
}

#[derive(Default)]
struct AlertMatches {
    checked_through: u64,
    matching: Vec<u64>,
}

impl MatchCache {
    fn valid(&self, revision: u64, now: DateTime<Utc>) -> bool {
        self.revision == Some(revision)
            && self.expired_through.is_none_or(|end| now >= end)
            && self.next_expiry.is_none_or(|end| now < end)
    }

    fn refresh(&self, store: &dyn SilenceStore, revision: u64, now: DateTime<Utc>) -> Self {
        let mut next = Self {
            revision: Some(revision),
            latest_sequence: self.latest_sequence,
            ..Self::default()
        };
        for record in store.silences() {
            if record.ends_at <= now {
                next.expired_through = next.expired_through.max(Some(record.ends_at));
                continue;
            }
            next.next_expiry = Some(
                next.next_expiry
                    .map_or(record.ends_at, |end| end.min(record.ends_at)),
            );
            let id = record.id;
            let existing = self
                .by_id
                .get(&id)
                .filter(|seq| self.silences[seq].record.selector == record.selector);
            let (sequence, selector) = if let Some(&sequence) = existing {
                (sequence, self.silences[&sequence].selector.clone())
            } else {
                let selector = Selector::cached(&record.selector).map_err(|error| {
                    tracing::error!(kind = "silence", %id, %error, "stored silence selector failed to compile");
                }).ok();
                next.latest_sequence += 1;
                (next.latest_sequence, selector)
            };
            next.by_id.insert(id, sequence);
            next.silences
                .insert(sequence, CompiledSilence { record, selector });
        }
        next
    }

    fn matches(
        &self,
        alert: &mut AlertMatches,
        labels: &LabelSet,
        now: DateTime<Utc>,
        reporter: &Reporter,
    ) -> Vec<Uuid> {
        use std::ops::Bound::{Excluded, Unbounded};
        for (&sequence, silence) in self
            .silences
            .range((Excluded(alert.checked_through), Unbounded))
        {
            let Some(selector) = &silence.selector else {
                continue;
            };
            match selector.matches(labels) {
                Ok(true) => alert.matching.push(sequence),
                Ok(false) => {}
                Err(error) => reporter.report(
                    SelectorKind::Silence,
                    &silence.record.id.to_string(),
                    &error,
                ),
            }
        }
        alert.checked_through = self.latest_sequence;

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
