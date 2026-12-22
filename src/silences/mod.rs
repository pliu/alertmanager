use std::collections::HashSet;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use chrono::{DateTime, Utc};
use thiserror::Error;
use tokio::sync::Mutex as AsyncMutex;
use uuid::Uuid;

use crate::alerts::{Fingerprint, LabelSet};
use crate::selector::SelectorCache;
use crate::selector_diagnostics::Reporter;
use crate::store::{Silence, SilenceStore, StoreError, next_updated_at};
use crate::team::Scope;
use crate::time::{Clock, checked_add_rfc3339, rfc3339_millis, truncate_to_millis};

mod cache;
use cache::{AlertMatches, MatchCache};
#[cfg(test)]
mod tests;

pub struct Silences {
    reporter: Reporter,
    inner: Arc<Inner>,
}

struct Inner {
    selectors: SelectorCache,
    store: Arc<dyn SilenceStore>,
    clock: Arc<dyn Clock>,
    retention: Duration,
    writer: AsyncMutex<()>,
    cache: RwLock<Arc<MatchCache>>,
    refreshing: AsyncMutex<()>,
}

pub enum SilenceEnd {
    At(DateTime<Utc>),
    After(Duration),
}

impl From<DateTime<Utc>> for SilenceEnd {
    fn from(t: DateTime<Utc>) -> Self {
        Self::At(t)
    }
}

#[derive(Debug, Clone)]
pub struct SilenceInput<T = DateTime<Utc>> {
    pub team: Scope,
    pub id: Option<Uuid>,
    pub selector: String,
    pub starts_at: Option<DateTime<Utc>>,
    pub ends_at: T,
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
    #[error("Forbidden")]
    Forbidden,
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
                selectors: Default::default(),
                store,
                clock,
                retention,
                writer: AsyncMutex::new(()),
                cache: Default::default(),
                refreshing: Default::default(),
            }),
        }
    }

    pub async fn set(&self, input: SilenceInput) -> Result<Uuid, SilenceError> {
        self.set_if_current(input, None).await
    }

    pub async fn set_if_current<T: Into<SilenceEnd> + Send + 'static>(
        &self,
        input: SilenceInput<T>,
        expected: Option<DateTime<Utc>>,
    ) -> Result<Uuid, SilenceError> {
        let inner = self.inner.clone();
        let source = input.selector.clone();
        let validator = inner.clone();
        let validation = crate::blocking::OPERATIONAL
            .run(move || {
                let selector = validator
                    .selectors
                    .compile(&source)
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
            let now = truncate_to_millis(inner.clock.now());
            if inner
                .store
                .expire_silence(id, now, inner.expires_at(now)?)
                .await?
            {
                Ok(())
            } else {
                Err(SilenceError::NotFound)
            }
        })
        .await
    }

    /// Ownership checks for mutations must see recovered writes, including
    /// an ambiguous create that is still missing from the memory snapshot.
    pub(crate) async fn get_for_update(&self, id: Uuid) -> Result<Arc<Silence>, SilenceError> {
        self.inner
            .store
            .silence_for_update(id)
            .await?
            .ok_or(SilenceError::NotFound)
    }

    pub fn get(&self, id: Uuid) -> Option<Arc<Silence>> {
        self.inner.store.silence(id)
    }

    pub fn list(&self) -> Vec<Arc<Silence>> {
        self.inner.store.silences()
    }

    pub(crate) async fn snapshot(&self, now: DateTime<Utc>) -> SilenceSnapshot<'_> {
        SilenceSnapshot {
            owner: self,
            now,
            cache: self.inner.snapshot(now).await,
        }
    }

    /// Drops cached results for alerts that no longer exist.
    pub fn retain_cache(&self, existing: &HashSet<Fingerprint>) {
        let cache = self.inner.cache.read().unwrap().clone();
        for team in cache.teams.values() {
            team.alerts
                .lock()
                .unwrap()
                .retain(|fp, _| existing.contains(fp));
        }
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
    pub(crate) fn counts(&self) -> std::collections::BTreeMap<Scope, [i64; 3]> {
        self.cache.counts(self.now)
    }

    pub(crate) fn matches(&self, scope: &Scope, labels: &LabelSet) -> Vec<Uuid> {
        let Some(team) = self.cache.teams.get(scope) else {
            return Vec::new();
        };
        let per_alert = team
            .alerts
            .lock()
            .unwrap()
            .entry(labels.fingerprint())
            .or_default()
            .clone();
        let mut alert = per_alert.lock().unwrap();
        // Late readers of a previous generation must not discard newer matches.
        if !Arc::ptr_eq(&self.cache, &self.owner.inner.cache.read().unwrap()) {
            return team.matches(
                &mut AlertMatches::default(),
                labels,
                self.now,
                &self.owner.reporter,
            );
        }
        team.matches(&mut alert, labels, self.now, &self.owner.reporter)
    }
}

impl Inner {
    async fn snapshot(self: &Arc<Self>, now: DateTime<Utc>) -> Arc<MatchCache> {
        let cached = self.cache.read().unwrap().clone();
        if cached.valid(self.store.silence_revision(), now) {
            return cached;
        }

        // Another reader may have refreshed while we waited.
        let _refresh = self.refreshing.lock().await;
        let previous = self.cache.read().unwrap().clone();
        let revision = self.store.silence_revision();
        if previous.valid(revision, now) {
            return previous;
        }

        // A cancelled caller can leave its worker running. Only the caller
        // holding the refresh lock can publish the result.
        let inner = self.clone();
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let next = crate::blocking::OPERATIONAL
            .run(move || {
                tracing::dispatcher::with_default(&dispatch, || {
                    previous.refresh(inner.store.as_ref(), &inner.selectors, revision, now)
                })
            })
            .await
            .expect("silence cache refresh failed");
        let next = Arc::new(next);
        *self.cache.write().unwrap() = next.clone();
        next
    }

    async fn set<T: Into<SilenceEnd>>(
        &self,
        input: SilenceInput<T>,
        expected: Option<DateTime<Utc>>,
        validation: Result<(), SilenceError>,
    ) -> Result<Uuid, SilenceError> {
        let _guard = self.writer.lock().await;
        let previous = match input.id {
            Some(id) => Some(
                self.store
                    .silence_for_update(id)
                    .await?
                    .ok_or(SilenceError::NotFound)?,
            ),
            None => None,
        };
        let now = truncate_to_millis(self.clock.now());

        let start = input.starts_at.map(truncate_to_millis);
        let (id, starts_at) = match previous.as_deref() {
            Some(old) => {
                if old.ends_at <= now || expected.is_some_and(|t| t != old.updated_at) {
                    return Err(SilenceError::Conflict);
                }
                if old.team != input.team
                    || old.selector != input.selector
                    || start.is_some_and(|t| t != old.starts_at)
                    || old.created_by != input.created_by
                {
                    return Err(SilenceError::Invalid(
                        "only endsAt and comment can change. Create a new silence to change team, selector, startsAt or createdBy".into()
                    ));
                }
                (old.id, old.starts_at)
            }
            None if expected.is_some() => {
                return Err(SilenceError::Invalid(
                    "expectedUpdatedAt requires an id".into(),
                ));
            }
            None => (Uuid::new_v4(), start.unwrap_or(now).max(now)),
        };
        validation?;
        if input.created_by.trim().is_empty() {
            return Err(SilenceError::Invalid("created_by must not be empty".into()));
        }
        if input.comment.trim().is_empty() {
            return Err(SilenceError::Invalid("comment must not be empty".into()));
        }

        let ends_at = match input.ends_at.into() {
            SilenceEnd::At(end) => truncate_to_millis(end),
            SilenceEnd::After(duration) if previous.is_none() && start.is_none() => {
                checked_add_rfc3339(now, duration).map_err(|_| {
                    SilenceError::Invalid("durationMs puts the end out of range".into())
                })?
            }
            SilenceEnd::After(_) => {
                return Err(SilenceError::Invalid(
                    "durationMs requires a new silence starting now".into(),
                ));
            }
        };
        rfc3339_millis::validate_year(&ends_at)
            .map_err(|error| SilenceError::Invalid(format!("ends_at: {error}")))?;
        if ends_at <= starts_at || ends_at <= now {
            return Err(SilenceError::Invalid(
                "ends_at must be after starts_at and in the future".into(),
            ));
        }

        let new = Silence {
            team: input.team,
            id,
            selector: input.selector,
            starts_at,
            ends_at,
            created_by: input.created_by,
            comment: input.comment,
            updated_at: next_updated_at(now, previous.as_ref().map(|old| old.updated_at)),
            expires_at: self.expires_at(ends_at)?,
        };
        let editing = previous.is_some();
        if !self.store.commit_silence(previous, new, now).await? {
            if editing {
                return Err(SilenceError::Conflict);
            }
            return Err(StoreError::Io("silence write was rejected by the store".into()).into());
        }
        Ok(id)
    }

    fn expires_at(&self, ends_at: DateTime<Utc>) -> Result<DateTime<Utc>, SilenceError> {
        checked_add_rfc3339(ends_at, self.retention).map_err(|error| {
            SilenceError::Invalid(format!("expires_at after adding retention: {error}"))
        })
    }
}
