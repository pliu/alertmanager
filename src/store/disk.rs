use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use redb::backends::FileBackend;
use redb::{
    Database, DatabaseError, Durability, ReadableDatabase, ReadableTable, StorageError,
    TableDefinition, WriteTransaction,
};
use serde::de::DeserializeOwned;
use uuid::Uuid;

use super::{NotificationEntry, Producer, Silence, State, StoreError};

use crate::notification_event::{Notification, NotificationId};

const VERSION: u32 = 6;
const PRODUCER: TableDefinition<&str, (u128, u64)> = TableDefinition::new("producer");
const OUTBOX: TableDefinition<u64, &[u8]> = TableDefinition::new("outbox");
pub(super) const META: TableDefinition<&str, u32> = TableDefinition::new("meta");
pub(super) const SILENCES: TableDefinition<&str, &[u8]> = TableDefinition::new("silences");
const NOTIFICATIONS: TableDefinition<&str, &[u8]> = TableDefinition::new("notifications");
pub(super) const INIT_PREFIX: &str = ".state.redb-init-";

#[derive(Debug)]
pub(super) struct Disk {
    path: Option<PathBuf>,
    pub(super) database: Option<Database>,
    pub(super) needs_reopen: bool,
}

impl Disk {
    pub(super) fn new(path: PathBuf, database: Database) -> Self {
        Self {
            path: Some(path),
            database: Some(database),
            needs_reopen: false,
        }
    }

    pub(super) fn recover(&mut self) -> Result<State, StoreError> {
        debug_assert!(self.needs_reopen);

        // Keep the file locked until the retry. If reopen fails, the next
        // writer retries recovery without using the poisoned handle.
        let Some(path) = &self.path else {
            // No file to reopen. A real backend error is terminal here.
            return Err(StoreError::Io("in-memory database failed".into()));
        };
        drop(self.database.take());
        let database = open_database(path).map_err(open_error)?;
        let state = load(&database)?;
        self.database = Some(database);
        self.needs_reopen = false;
        Ok(state)
    }
}

pub(super) fn in_memory() -> Result<(Disk, State), StoreError> {
    let database = Database::builder()
        .create_with_backend(redb::backends::InMemoryBackend::new())
        .map_err(io_error)?;
    initialize(&database)?;
    let state = load(&database)?;
    Ok((
        Disk {
            path: None,
            database: Some(database),
            needs_reopen: false,
        },
        state,
    ))
}

pub(super) fn open(data_dir: &Path) -> Result<(Disk, State), StoreError> {
    open_with_directory_sync(data_dir, |dir| fs::File::open(dir)?.sync_all())
}

fn open_with_directory_sync(
    data_dir: &Path,
    sync_dir: impl FnMut(&Path) -> std::io::Result<()>,
) -> Result<(Disk, State), StoreError> {
    let data_dir = std::path::absolute(data_dir).map_err(io_error)?;
    let created_parents = create_data_dir(&data_dir).map_err(io_error)?;
    let path = data_dir.join("state.redb");
    let database = match open_database(&path) {
        Ok(database) => database,
        Err(DatabaseError::Storage(StorageError::Io(error)))
            if error.kind() == ErrorKind::NotFound =>
        {
            publish_new_database(&data_dir, &path)?;
            open_database(&path).map_err(open_error)?
        }
        Err(error) => return Err(open_error(error)),
    };
    let state = load(&database)?;
    sync_directory_chain(&data_dir, &created_parents, sync_dir)?;
    Ok((Disk::new(path, database), state))
}

#[cfg(unix)]
fn create_data_dir(data_dir: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut missing = Vec::new();
    for dir in data_dir.ancestors() {
        match fs::metadata(dir) {
            Ok(metadata) if metadata.is_dir() => break,
            Ok(_) => return Err(ErrorKind::NotADirectory.into()),
            Err(error) if error.kind() == ErrorKind::NotFound => missing.push(dir),
            Err(error) => return Err(error),
        }
    }

    let mut created_parents = Vec::new();
    for dir in missing.into_iter().rev() {
        match fs::create_dir(dir) {
            Ok(()) => {
                if let Some(parent) = dir.parent() {
                    created_parents.push(parent.canonicalize()?);
                }
            }
            // Another caller may have created this directory in the meantime.
            Err(_) if dir.is_dir() => {}
            Err(error) => return Err(error),
        }
    }
    Ok(created_parents)
}

#[cfg(not(unix))]
fn create_data_dir(data_dir: &Path) -> std::io::Result<Vec<PathBuf>> {
    fs::create_dir_all(data_dir)?;
    Ok(Vec::new())
}

#[cfg(unix)]
fn sync_directory_chain(
    data_dir: &Path,
    created_parents: &[PathBuf],
    mut sync_dir: impl FnMut(&Path) -> std::io::Result<()>,
) -> Result<(), StoreError> {
    let data_dir = fs::canonicalize(data_dir).map_err(io_error)?;
    let mut sync = |dir: &Path, required: bool| {
        match sync_dir(dir) {
            Err(error)
                if !required
                    && matches!(
                        error.kind(),
                        ErrorKind::PermissionDenied
                            | ErrorKind::Unsupported
                            | ErrorKind::InvalidInput
                            | ErrorKind::ReadOnlyFilesystem
                    ) =>
            {
                return Ok(());
            }
            result => result,
        }
        .map_err(|error| io_error(format!("sync directory {}: {error}", dir.display())))
    };

    // Sync the file's entry and any directory entries this call created.
    // Try existing ancestors too, in case an earlier initializer was interrupted.
    for dir in data_dir.ancestors() {
        let required = dir == data_dir || created_parents.iter().any(|parent| parent == dir);
        sync(dir, required)?;
    }
    // A path containing ".." can create a directory outside the final chain.
    for parent in created_parents.iter().rev() {
        if !data_dir.starts_with(parent) {
            sync(parent, true)?;
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn sync_directory_chain(
    _: &Path,
    _: &[PathBuf],
    _: impl FnMut(&Path) -> std::io::Result<()>,
) -> Result<(), StoreError> {
    Ok(())
}

fn open_database(path: &Path) -> Result<Database, DatabaseError> {
    Database::builder()
        .set_check_integrity_on_open(true)
        .open(path)
}

fn publish_new_database(data_dir: &Path, path: &Path) -> Result<(), StoreError> {
    let temporary = tempfile::Builder::new()
        .prefix(INIT_PREFIX)
        .tempfile_in(data_dir)
        .map_err(io_error)?;
    let file = temporary.as_file().try_clone().map_err(io_error)?;
    let database = Database::builder()
        .create_with_backend(FileBackend::new(file))
        .map_err(io_error)?;
    initialize(&database)?;
    database.close().map_err(io_error)?;

    // Publish only a complete database. A concurrent initializer may have
    // published its file first, in which case open uses that file.
    match temporary.persist_noclobber(path) {
        Ok(_) => Ok(()),
        Err(error) if error.error.kind() == ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(io_error(error.error)),
    }
}

fn initialize(database: &Database) -> Result<(), StoreError> {
    let tx = begin_write(database)?;
    tx.open_table(META)
        .map_err(io_error)?
        .insert("version", VERSION)
        .map_err(io_error)?;
    write_producer(&tx, Uuid::new_v4(), 0)?;
    tx.open_table(SILENCES).map_err(io_error)?;
    tx.open_table(NOTIFICATIONS).map_err(io_error)?;
    tx.open_table(OUTBOX).map_err(io_error)?;
    tx.commit().map_err(io_error)
}

fn write_producer(tx: &WriteTransaction, epoch: Uuid, last: u64) -> Result<(), StoreError> {
    tx.open_table(PRODUCER)
        .map_err(io_error)?
        .insert("cursor", (epoch.as_u128(), last))
        .map_err(io_error)?;
    Ok(())
}

pub(super) fn load(database: &Database) -> Result<State, StoreError> {
    let tx = database.begin_read().map_err(read_error)?;
    let meta = tx.open_table(META).map_err(read_error)?;
    let version = meta
        .get("version")
        .map_err(read_error)?
        .ok_or_else(|| corrupt("missing state format version"))?
        .value();
    if version != VERSION {
        return Err(StoreError::UnsupportedVersion(version));
    }

    let (epoch, last) = tx
        .open_table(PRODUCER)
        .map_err(read_error)?
        .get("cursor")
        .map_err(read_error)?
        .ok_or_else(|| corrupt("missing notification producer cursor"))?
        .value();
    if epoch == 0 {
        return Err(corrupt("invalid notification epoch"));
    }
    let mut state = State {
        producer: Producer {
            epoch: Uuid::from_u128(epoch),
            last,
        },
        ..State::default()
    };
    let silences = tx.open_table(SILENCES).map_err(read_error)?;
    for entry in silences.iter().map_err(read_error)? {
        let (key, value) = entry.map_err(read_error)?;
        let record: Silence = decode(value.value(), "silences")?;
        if key.value() != record.id.to_string() {
            return Err(corrupt("silence ID does not match its table key"));
        }
        state.silences.insert(record.id, Arc::new(record));
    }

    let notifications = tx.open_table(NOTIFICATIONS).map_err(read_error)?;
    for entry in notifications.iter().map_err(read_error)? {
        let (key, value) = entry.map_err(read_error)?;
        let record: NotificationEntry = decode(value.value(), "notifications")?;
        if key.value() != record.group_key {
            return Err(corrupt("notification key does not match its table key"));
        }
        state
            .notifications
            .insert(record.group_key.clone(), Arc::new(record));
    }
    let events = tx.open_table(OUTBOX).map_err(read_error)?;
    for row in events.iter().map_err(read_error)? {
        let (sequence, value) = row.map_err(read_error)?;
        let event: Notification = decode(value.value(), "outbox")?;
        if event.id.sequence != sequence.value()
            || event.id.epoch != state.producer.epoch
            || sequence.value() == 0
            || sequence.value() > last
        {
            return Err(corrupt(
                "outbox identity inconsistent with sequence or producer cursor",
            ));
        }
        state.outbox.push(event);
    }
    Ok(state)
}

pub(super) fn read_events(
    database: &Database,
    keys: impl Iterator<Item = NotificationId>,
) -> Result<Vec<Arc<Notification>>, StoreError> {
    let tx = database.begin_read().map_err(read_error)?;
    let table = tx.open_table(OUTBOX).map_err(read_error)?;
    keys.map(|id| {
        let value = table
            .get(id.sequence)
            .map_err(read_error)?
            .ok_or_else(|| corrupt("missing outbox event"))?;
        let event: Notification = decode(value.value(), "outbox")?;
        if event.id != id {
            return Err(corrupt("outbox event ID mismatch"));
        }
        Ok(Arc::new(event))
    })
    .collect()
}

pub(super) fn write_silence(database: &Database, silence: &Silence) -> Result<(), StoreError> {
    let json = encode(silence)?;
    let tx = begin_write(database)?;
    tx.open_table(SILENCES)
        .map_err(io_error)?
        .insert(silence.id.to_string().as_str(), json.as_slice())
        .map_err(io_error)?;
    tx.commit().map_err(io_error)
}

pub(super) fn write<'a>(
    database: &Database,
    writes: impl ExactSizeIterator<Item = &'a NotificationEntry>,
    pending: &[Notification],
    acknowledged: impl ExactSizeIterator<Item = u64>,
) -> Result<(), StoreError> {
    let tx = begin_write(database)?;
    if writes.len() > 0 {
        let mut table = tx.open_table(NOTIFICATIONS).map_err(io_error)?;
        for record in writes {
            let json = encode(record)?;
            table
                .insert(record.group_key.as_str(), json.as_slice())
                .map_err(io_error)?;
        }
    }
    if !pending.is_empty() || acknowledged.len() > 0 {
        let mut outbox = tx.open_table(OUTBOX).map_err(io_error)?;
        for sequence in acknowledged {
            outbox.remove(sequence).map_err(io_error)?;
        }
        if let Some(event) = pending.last() {
            write_producer(&tx, event.id.epoch, event.id.sequence)?;
        }
        for event in pending {
            let bytes = encode(event)?;
            if outbox
                .insert(event.id.sequence, bytes.as_slice())
                .map_err(io_error)?
                .is_some()
            {
                return Err(corrupt("outbox sequence already exists"));
            }
        }
    }
    tx.commit().map_err(io_error)
}

pub(super) fn delete(
    database: &Database,
    silences: &[Uuid],
    notifications: &[String],
) -> Result<(), StoreError> {
    let tx = begin_write(database)?;
    if !silences.is_empty() {
        let mut table = tx.open_table(SILENCES).map_err(io_error)?;
        for id in silences {
            table.remove(id.to_string().as_str()).map_err(io_error)?;
        }
    }
    if !notifications.is_empty() {
        let mut table = tx.open_table(NOTIFICATIONS).map_err(io_error)?;
        for key in notifications {
            table.remove(key.as_str()).map_err(io_error)?;
        }
    }
    tx.commit().map_err(io_error)
}

fn begin_write(database: &Database) -> Result<WriteTransaction, StoreError> {
    let mut tx = database.begin_write().map_err(io_error)?;
    tx.set_durability(Durability::Immediate).map_err(io_error)?;
    tx.set_two_phase_commit(true);
    Ok(tx)
}

fn decode<T: DeserializeOwned>(value: &[u8], table: &str) -> Result<T, StoreError> {
    serde_json::from_slice(value).map_err(|error| corrupt(format!("{table} record: {error}")))
}

fn open_error(error: DatabaseError) -> StoreError {
    match error {
        DatabaseError::DatabaseAlreadyOpen | DatabaseError::LockProtocolMismatch => {
            StoreError::Locked
        }
        error => read_error(error),
    }
}

fn read_error(error: impl Into<redb::Error>) -> StoreError {
    match error.into() {
        // redb uses I/O errors for malformed headers and truncated files.
        redb::Error::Io(error)
            if matches!(
                error.kind(),
                ErrorKind::InvalidData | ErrorKind::UnexpectedEof
            ) =>
        {
            corrupt(error)
        }
        redb::Error::Io(error) => io_error(error),
        other => corrupt(other),
    }
}

fn corrupt(error: impl ToString) -> StoreError {
    StoreError::Corrupt(error.to_string())
}

fn io_error(error: impl ToString) -> StoreError {
    StoreError::Io(error.to_string())
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn open_and_load_distinguish_io_from_corruption() {
        let io = || StorageError::Io(std::io::ErrorKind::PermissionDenied.into());
        assert!(matches!(
            open_error(DatabaseError::Storage(io())),
            StoreError::Io(_)
        ));
        assert!(matches!(
            read_error(redb::TableError::Storage(io())),
            StoreError::Io(_)
        ));
    }

    #[test]
    fn startup_syncs_the_published_path_and_retries_an_interrupted_sync() {
        let root = tempfile::tempdir().unwrap();
        let existing_parent = root.path().canonicalize().unwrap();
        let data_dir = existing_parent.join("parent").join("data");
        let mut attempted = Vec::new();
        let result = open_with_directory_sync(&data_dir, |dir| {
            assert!(data_dir.join("state.redb").is_file());
            attempted.push(dir.to_owned());
            if dir == existing_parent {
                return Err(std::io::Error::new(
                    ErrorKind::PermissionDenied,
                    "injected failure opening a required parent",
                ));
            }
            fs::File::open(dir)?.sync_all()
        });
        assert!(matches!(
            result,
            Err(StoreError::Io(message)) if message.contains("injected failure opening a required parent")
        ));
        let canonical = data_dir.canonicalize().unwrap();
        assert_eq!(attempted, canonical.ancestors().take(3).collect::<Vec<_>>());

        let mut retried = Vec::new();
        let (_, state) = open_with_directory_sync(&data_dir, |dir| {
            retried.push(dir.to_owned());
            fs::File::open(dir)?.sync_all()
        })
        .unwrap();
        assert_eq!(retried, canonical.ancestors().collect::<Vec<_>>());
        assert!(state.is_empty());
    }

    #[test]
    fn startup_accepts_an_existing_search_only_ancestor() {
        let root = tempfile::tempdir().unwrap();
        let parent = root.path().canonicalize().unwrap().join("parent");
        let data_dir = parent.join("data");
        fs::create_dir_all(&data_dir).unwrap();
        fs::set_permissions(&parent, fs::Permissions::from_mode(0o111)).unwrap();

        let mut attempted = Vec::new();
        let first = open_with_directory_sync(&data_dir, |dir| {
            attempted.push(dir.to_owned());
            if dir == parent {
                // Exercise the permission error even when tests run as root.
                return Err(ErrorKind::PermissionDenied.into());
            }
            fs::File::open(dir)?.sync_all()
        });
        let first = first.map(|(_, state)| state);
        let reopened = open(&data_dir);
        fs::set_permissions(&parent, fs::Permissions::from_mode(0o700)).unwrap();

        assert!(first.unwrap().is_empty());
        assert!(reopened.unwrap().1.is_empty());
        assert_eq!(attempted, data_dir.ancestors().collect::<Vec<_>>());
    }

    #[test]
    fn unsupported_sync_on_an_existing_ancestor_is_optional() {
        let temp = tempfile::tempdir().unwrap();
        let parent = temp.path().canonicalize().unwrap();
        let data = parent.join("db");
        fs::create_dir(&data).unwrap();
        let sync = |dir: &Path| {
            if dir == parent {
                Err(ErrorKind::Unsupported.into())
            } else {
                fs::File::open(dir)?.sync_all()
            }
        };
        sync_directory_chain(&data, &[], sync).unwrap();
        assert!(sync_directory_chain(&data, std::slice::from_ref(&parent), sync).is_err());
    }

    #[test]
    fn startup_requires_a_readable_data_directory_for_syncing() {
        let data_dir = tempfile::tempdir().unwrap();
        let result = open_with_directory_sync(data_dir.path(), |_| {
            Err(std::io::Error::new(
                ErrorKind::PermissionDenied,
                "injected failure opening the data directory",
            ))
        });
        assert!(matches!(
            result,
            Err(StoreError::Io(message)) if message.contains("injected failure opening the data directory")
        ));
    }
}

fn encode(record: &impl serde::Serialize) -> Result<Vec<u8>, StoreError> {
    serde_json::to_vec(record).map_err(|error| StoreError::Corrupt(error.to_string()))
}
