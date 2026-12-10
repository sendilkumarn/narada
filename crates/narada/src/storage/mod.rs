//! Optional SQLite storage: migrations, catalog rows, persisted usage,
//! spend queries, the audit log, backup, and retention.
//!
//! See `docs/prompts/009-control-plane.md` and ADR-011.
//!
//! [`Storage`] is a synchronous API over one connection behind a mutex. Async
//! code calls it through [`Storage::run`], which moves the work to Tokio's
//! blocking pool, so the runtime never waits on SQLite. Usage events take a
//! separate path: [`usage::DatabaseRecorder`] queues them without waiting and
//! a writer inserts them in batches on its own connection, so persisting
//! usage never contends with management requests for the mutex.

pub(crate) mod audit;
pub(crate) mod catalog;
mod error;
pub(crate) mod query;
pub(crate) mod retention;
mod schema;
pub(crate) mod usage;

use std::{
    fmt,
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use rusqlite::{
    Connection, OpenFlags,
    backup::{Backup, StepResult},
};

pub(crate) use self::error::StorageError;

/// How long a statement waits for a lock held by another connection.
const DEFAULT_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
/// The default `storage.usage_queue_capacity`.
const DEFAULT_USAGE_QUEUE_CAPACITY: usize = 10_000;
/// Busy or locked backup steps retried before giving up.
const BACKUP_RETRIES: u32 = 50;
const BACKUP_RETRY_PAUSE: Duration = Duration::from_millis(100);

/// Storage settings, already validated by configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Settings {
    /// How long a statement waits for another connection's lock.
    pub(crate) busy_timeout: Duration,
    /// Usage events that may wait for the database writer.
    pub(crate) usage_queue_capacity: usize,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            busy_timeout: DEFAULT_BUSY_TIMEOUT,
            usage_queue_capacity: DEFAULT_USAGE_QUEUE_CAPACITY,
        }
    }
}

/// An open, migrated database. Cheap to clone; clones share the connection.
#[derive(Clone)]
pub(crate) struct Storage {
    inner: Arc<Inner>,
}

struct Inner {
    connection: Mutex<Connection>,
    /// Used only to open the usage writer's connection; never displayed.
    path: PathBuf,
    settings: Settings,
    schema_version: u32,
}

impl fmt::Debug for Storage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Leave the path out so that debug output cannot reveal it.
        formatter
            .debug_struct("Storage")
            .field("schema_version", &self.inner.schema_version)
            .finish_non_exhaustive()
    }
}

impl Storage {
    /// Opens the database at `path`, creating it if missing, and applies
    /// pending migrations.
    ///
    /// A new file is created with mode `0600` on Unix (checked after
    /// creation); the parent directory must exist. Existing files are opened
    /// as they are. The connection uses WAL, foreign keys, the busy timeout,
    /// and `synchronous = NORMAL`. Blocking: call at startup or through
    /// [`Storage::run`].
    ///
    /// # Errors
    /// [`StorageError::File`] if the file cannot be created or opened,
    /// [`StorageError::Permissions`] if a new file is not owner-only,
    /// [`StorageError::NewerSchema`] or [`StorageError::Unsupported`] for a
    /// database this binary cannot use, or a database error.
    pub(crate) fn open(path: &Path, settings: Settings) -> Result<Self, StorageError> {
        create_owner_only(path)?;
        let mut connection = connect(path, settings)?;
        let schema_version = schema::migrate(&mut connection)?;
        Ok(Self {
            inner: Arc::new(Inner {
                connection: Mutex::new(connection),
                path: path.to_owned(),
                settings,
                schema_version,
            }),
        })
    }

    /// The schema version of the open database (always [`schema::SCHEMA_VERSION`]).
    pub(crate) fn schema_version(&self) -> u32 {
        self.inner.schema_version
    }

    pub(crate) fn settings(&self) -> Settings {
        self.inner.settings
    }

    /// Runs blocking storage work on Tokio's blocking pool and waits for it
    /// without blocking the runtime. Every async caller goes through here.
    ///
    /// # Errors
    /// The work's error, or [`StorageError::Task`] if it panicked or the
    /// runtime is shutting down.
    pub(crate) async fn run<T, F>(&self, work: F) -> Result<T, StorageError>
    where
        F: FnOnce(&Self) -> Result<T, StorageError> + Send + 'static,
        T: Send + 'static,
    {
        let storage = self.clone();
        tokio::task::spawn_blocking(move || work(&storage))
            .await
            .map_err(|_| StorageError::Task)?
    }

    /// Writes a consistent copy of the database to `destination` with
    /// SQLite's online backup, creating it with mode `0600` on Unix. The copy
    /// opens with [`Storage::open`]. Blocking. A failed backup removes the
    /// partial copy.
    ///
    /// # Errors
    /// [`StorageError::DestinationExists`] if `destination` exists (it is
    /// never overwritten), [`StorageError::File`] if it cannot be created, or
    /// a database error.
    pub(crate) fn backup_to(&self, destination: &Path) -> Result<(), StorageError> {
        let file = match new_owner_only(destination) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                return Err(StorageError::DestinationExists);
            }
            Err(error) => return Err(StorageError::File(error)),
        };
        let result = check_owner_only(&file).and_then(|()| {
            drop(file);
            self.copy_to(destination)
        });
        if result.is_err() {
            fs::remove_file(destination).ok();
        }
        result
    }

    fn copy_to(&self, destination: &Path) -> Result<(), StorageError> {
        let mut target = Connection::open_with_flags(destination, open_flags())?;
        let source = self.connection();
        let backup = Backup::new(&source, &mut target)?;
        let mut retries = 0;
        loop {
            // A negative page count copies everything in one step, under one
            // read transaction, so the copy is consistent.
            match backup.step(-1)? {
                StepResult::Done => return Ok(()),
                StepResult::More => {}
                StepResult::Busy | StepResult::Locked => {
                    retries += 1;
                    if retries > BACKUP_RETRIES {
                        return Err(StorageError::Database(None));
                    }
                    std::thread::sleep(BACKUP_RETRY_PAUSE);
                }
                _ => return Err(StorageError::Database(None)),
            }
        }
    }

    /// Opens another connection to the same database, for the usage writer.
    fn connect_again(&self) -> Result<Connection, StorageError> {
        let connection = connect(&self.inner.path, self.inner.settings)?;
        if schema::version(&connection)? != i64::from(self.inner.schema_version) {
            return Err(StorageError::Unsupported);
        }
        Ok(connection)
    }

    /// The shared connection. A panic while it was held rolled back any open
    /// transaction (the guard's drop), so a poisoned lock is still usable.
    fn connection(&self) -> MutexGuard<'_, Connection> {
        self.inner
            .connection
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

fn open_flags() -> OpenFlags {
    // No `SQLITE_OPEN_CREATE`: files are created by `create_owner_only` with
    // the right mode, never by SQLite. No URI parsing of the path either.
    OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX
}

fn connect(path: &Path, settings: Settings) -> Result<Connection, StorageError> {
    let connection = Connection::open_with_flags(path, open_flags())?;
    connection.busy_timeout(settings.busy_timeout)?;
    let mode: String =
        connection.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))?;
    if !mode.eq_ignore_ascii_case("wal") {
        return Err(StorageError::Unsupported);
    }
    connection.pragma_update(None, "synchronous", "NORMAL")?;
    connection.pragma_update(None, "foreign_keys", true)?;
    let foreign_keys: bool =
        connection.pragma_query_value(None, "foreign_keys", |row| row.get(0))?;
    if !foreign_keys {
        return Err(StorageError::Unsupported);
    }
    Ok(connection)
}

/// Creates an empty owner-only file at `path` unless one exists. SQLite
/// gives its `-wal` and `-shm` files the database file's permissions.
fn create_owner_only(path: &Path) -> Result<(), StorageError> {
    match new_owner_only(path) {
        Ok(file) => {
            let checked = check_owner_only(&file);
            if checked.is_err() {
                drop(file);
                fs::remove_file(path).ok();
            }
            checked
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(StorageError::File(error)),
    }
}

fn new_owner_only(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

/// Checks that a file this module created is owner-only (`0600`); the
/// process umask can only remove bits from the requested mode.
fn check_owner_only(file: &File) -> Result<(), StorageError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let mode = file
            .metadata()
            .map_err(StorageError::File)?
            .permissions()
            .mode();
        if mode & 0o777 != 0o600 {
            return Err(StorageError::Permissions);
        }
    }
    #[cfg(not(unix))]
    let _ = file;
    Ok(())
}

/// Milliseconds since the Unix epoch; earlier times count as the epoch and
/// times past `i64::MAX` milliseconds saturate.
pub(crate) fn millis(time: SystemTime) -> i64 {
    let since_epoch = time.duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO);
    i64::try_from(since_epoch.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
pub(crate) mod testing {
    //! Per-test temporary databases.

    use std::{fs, path::PathBuf};

    use uuid::Uuid;

    use super::{Settings, Storage};

    /// A path segment that must never appear in errors or logs.
    pub(crate) const PATH_SENTINEL: &str = "storage-path-sentinel";

    /// A unique directory under the system temporary directory, removed on drop.
    pub(crate) struct TempDir(pub(crate) PathBuf);

    impl TempDir {
        pub(crate) fn new() -> Self {
            let path = std::env::temp_dir().join(format!("narada-storage-{}", Uuid::new_v4()));
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        pub(crate) fn file(&self, name: &str) -> PathBuf {
            self.0.join(format!("{PATH_SENTINEL}-{name}.db"))
        }

        pub(crate) fn open(&self) -> Storage {
            Storage::open(&self.file("narada"), Settings::default()).unwrap()
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).ok();
        }
    }

    /// The error and all of its sources, as displayed.
    pub(crate) fn error_chain(error: &(dyn std::error::Error + 'static)) -> String {
        let mut text = error.to_string();
        let mut source = error.source();
        while let Some(next) = source {
            text.push_str(": ");
            text.push_str(&next.to_string());
            source = next.source();
        }
        text
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::{testing::*, *};

    #[test]
    fn opening_creates_and_migrates_an_empty_database() {
        let dir = TempDir::new();
        let path = dir.file("new");
        let storage = Storage::open(&path, Settings::default()).unwrap();
        assert_eq!(storage.schema_version(), schema::SCHEMA_VERSION);

        let connection = storage.connection();
        assert_eq!(schema::version(&connection).unwrap(), 1);
        let mode: String = connection
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
        let synchronous: i64 = connection
            .pragma_query_value(None, "synchronous", |row| row.get(0))
            .unwrap();
        assert_eq!(synchronous, 1);
        let tables: Vec<String> = connection
            .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            tables,
            [
                "audit_events",
                "model_aliases",
                "organizations",
                "pricing",
                "sqlite_sequence",
                "teams",
                "usage_events",
                "virtual_keys",
            ]
        );
    }

    #[test]
    fn reopening_is_idempotent_and_keeps_data() {
        let dir = TempDir::new();
        let path = dir.file("reopen");
        let storage = Storage::open(&path, Settings::default()).unwrap();
        storage
            .connection()
            .execute("INSERT INTO organizations VALUES ('acme', '{}', 1, 1)", [])
            .unwrap();
        drop(storage);

        let storage = Storage::open(&path, Settings::default()).unwrap();
        assert_eq!(storage.schema_version(), schema::SCHEMA_VERSION);
        let count: i64 = storage
            .connection()
            .query_row("SELECT count(*) FROM organizations", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn newer_schema_versions_are_refused() {
        let dir = TempDir::new();
        let path = dir.file("newer");
        drop(Storage::open(&path, Settings::default()).unwrap());
        let connection = Connection::open(&path).unwrap();
        connection.pragma_update(None, "user_version", 2).unwrap();
        drop(connection);

        let error = Storage::open(&path, Settings::default()).unwrap_err();
        assert!(matches!(
            error,
            StorageError::NewerSchema {
                found: 2,
                supported: 1
            }
        ));
        assert_eq!(
            error.to_string(),
            "database schema version 2 is newer than the supported version 1"
        );
    }

    #[test]
    fn foreign_databases_are_refused() {
        let dir = TempDir::new();
        let path = dir.file("foreign");
        let connection = Connection::open(&path).unwrap();
        connection.execute_batch("CREATE TABLE other (x)").unwrap();
        drop(connection);
        assert!(matches!(
            Storage::open(&path, Settings::default()),
            Err(StorageError::Unsupported)
        ));

        let path = dir.file("garbage");
        fs::write(&path, vec![0x5a; 8192]).unwrap();
        assert!(matches!(
            Storage::open(&path, Settings::default()),
            Err(StorageError::Unsupported)
        ));
    }

    #[test]
    fn a_missing_parent_directory_fails_without_the_path() {
        let dir = TempDir::new();
        let path = dir.0.join(PATH_SENTINEL).join("narada.db");
        let error = Storage::open(&path, Settings::default()).unwrap_err();
        let StorageError::File(source) = &error else {
            panic!("unexpected error {error:?}");
        };
        assert_eq!(source.kind(), io::ErrorKind::NotFound);
        assert!(!error_chain(&error).contains(PATH_SENTINEL));
        assert!(error.source().is_some());
    }

    #[cfg(unix)]
    #[test]
    fn database_files_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;

        let dir = TempDir::new();
        let storage = dir.open();
        storage
            .connection()
            .execute("INSERT INTO model_aliases VALUES ('m', '{}', 1, 1)", [])
            .unwrap();
        let mut files = 0;
        for entry in fs::read_dir(&dir.0).unwrap() {
            let metadata = entry.unwrap().metadata().unwrap();
            assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
            files += 1;
        }
        // The database, its WAL, and its shared-memory index.
        assert_eq!(files, 3);
    }

    #[test]
    fn backups_round_trip_and_never_overwrite() {
        let dir = TempDir::new();
        let storage = dir.open();
        storage
            .connection()
            .execute("INSERT INTO organizations VALUES ('acme', '{}', 1, 2)", [])
            .unwrap();

        let destination = dir.file("backup");
        storage.backup_to(&destination).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&destination).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }

        // Overwriting is refused and leaves the existing copy intact.
        let error = storage.backup_to(&destination).unwrap_err();
        assert!(matches!(error, StorageError::DestinationExists));
        assert!(!error_chain(&error).contains(PATH_SENTINEL));

        drop(storage);
        let copy = Storage::open(&destination, Settings::default()).unwrap();
        let row: (String, i64) = copy
            .connection()
            .query_row("SELECT id, updated_at FROM organizations", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .unwrap();
        assert_eq!(row, ("acme".to_owned(), 2));
    }

    #[test]
    fn a_backup_into_a_missing_directory_fails_without_the_path() {
        let dir = TempDir::new();
        let storage = dir.open();
        let error = storage
            .backup_to(&dir.0.join(PATH_SENTINEL).join("copy.db"))
            .unwrap_err();
        assert!(matches!(error, StorageError::File(_)));
        assert!(!error_chain(&error).contains(PATH_SENTINEL));
    }

    #[tokio::test]
    async fn run_moves_work_off_the_runtime() {
        let dir = TempDir::new();
        let storage = dir.open();
        let version = storage
            .run(|storage| schema::version(&storage.connection()))
            .await
            .unwrap();
        assert_eq!(version, 1);
        let error = storage
            .run(|_| -> Result<(), StorageError> { panic!("boom") })
            .await
            .unwrap_err();
        assert!(matches!(error, StorageError::Task));
    }

    #[test]
    fn millis_saturates() {
        assert_eq!(millis(UNIX_EPOCH), 0);
        assert_eq!(millis(UNIX_EPOCH - Duration::from_secs(1)), 0);
        assert_eq!(millis(UNIX_EPOCH + Duration::from_millis(1_234)), 1_234);
    }

    #[test]
    fn debug_output_omits_the_path() {
        let dir = TempDir::new();
        assert!(!format!("{:?}", dir.open()).contains(PATH_SENTINEL));
    }
}
