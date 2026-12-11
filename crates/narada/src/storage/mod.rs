//! Optional storage: the catalog, persisted usage, spend queries, the audit
//! log, and retention, in SQLite (Milestone 9) or PostgreSQL (Milestone 11).
//!
//! See `docs/prompts/009-control-plane.md`, `docs/prompts/011-distributed-deployment.md`,
//! ADR-011, and ADR-013.
//!
//! [`Storage`] is a facade over the two backends with the same async API and
//! the same semantics, so `control`, `admin`, `server`, and the CLI do not
//! depend on the backend. Backend-specific SQL stays in [`sqlite`] and
//! [`postgres`]. SQLite work runs on Tokio's blocking pool; PostgreSQL work
//! runs on a bounded connection pool whose waits and statements are bounded
//! in time. Failed operations are counted and, for PostgreSQL, logged by
//! [`observe`].

pub(crate) mod audit;
pub(crate) mod catalog;
pub(crate) mod copy;
mod error;
pub(crate) mod observe;
pub(crate) mod postgres;
pub(crate) mod query;
pub(crate) mod retention;
pub(crate) mod sqlite;
pub(crate) mod usage;

use std::{
    fmt,
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub(crate) use self::error::StorageError;
use self::{
    audit::{AuditEvent, AuditRecord},
    catalog::{Applied, CatalogRows, Change, StoredCatalog},
    observe::{Observer, Operation},
    postgres::Postgres,
    query::{Spend, UsageQuery, UsageSummary},
    sqlite::Sqlite,
};
use crate::{config::StorageBackend, limits::Scope, observability::metrics::Metrics};

/// How long a SQLite statement waits for a lock held by another connection.
const DEFAULT_BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// How much longer than the pool's connect timeout a PostgreSQL operation
/// may take: the 10 s statement timeout plus a margin. The statement timeout
/// is enforced by the server, so a server that stops responding without
/// closing connections would otherwise hold callers indefinitely.
pub(super) const POSTGRES_OPERATION_MARGIN: Duration = Duration::from_secs(15);

/// Bounds one PostgreSQL operation; a timeout is [`StorageError::Unavailable`].
pub(super) async fn bounded<T>(
    postgres: &postgres::Postgres,
    operation: impl Future<Output = Result<T, StorageError>>,
) -> Result<T, StorageError> {
    let limit = postgres.connect_timeout() + POSTGRES_OPERATION_MARGIN;
    tokio::time::timeout(limit, operation)
        .await
        .unwrap_or(Err(StorageError::Unavailable(None)))
}
/// The default `storage.usage_queue_capacity`.
const DEFAULT_USAGE_QUEUE_CAPACITY: usize = 10_000;

/// Storage settings, already validated by configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Settings {
    /// How long a SQLite statement waits for another connection's lock.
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

/// An open, migrated database. Cheap to clone; clones share connections.
#[derive(Clone)]
pub(crate) struct Storage {
    backend: Backend,
    observer: Arc<Observer>,
}

#[derive(Clone)]
enum Backend {
    Sqlite(Sqlite),
    Postgres(Postgres),
}

impl fmt::Debug for Storage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Leave the path and URL out so that debug output cannot reveal them.
        formatter
            .debug_struct("Storage")
            .field("backend", &self.kind())
            .field("schema_version", &self.schema_version())
            .finish_non_exhaustive()
    }
}

impl Storage {
    /// Opens the SQLite database at `path`, creating it if missing, and
    /// applies pending migrations. Blocking; see [`Sqlite::open`].
    ///
    /// # Errors
    /// The errors of [`Sqlite::open`].
    pub(crate) fn open(path: &Path, settings: Settings) -> Result<Self, StorageError> {
        Ok(Self::from_backend(Backend::Sqlite(Sqlite::open(
            path, settings,
        )?)))
    }

    /// Connects to PostgreSQL and applies pending migrations.
    ///
    /// # Errors
    /// The errors of [`Postgres::connect`].
    pub(crate) async fn connect(settings: postgres::Settings) -> Result<Self, StorageError> {
        Ok(Self::from_backend(Backend::Postgres(
            Postgres::connect(settings).await?,
        )))
    }

    fn from_backend(backend: Backend) -> Self {
        let kind = match &backend {
            Backend::Sqlite(_) => StorageBackend::Sqlite,
            Backend::Postgres(_) => StorageBackend::Postgres,
        };
        Self {
            backend,
            observer: Arc::new(Observer::new(kind, None)),
        }
    }

    /// Counts failed operations in `metrics`.
    pub(crate) fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.observer = Arc::new(Observer::new(self.kind(), Some(metrics)));
        self
    }

    pub(crate) fn kind(&self) -> StorageBackend {
        match &self.backend {
            Backend::Sqlite(_) => StorageBackend::Sqlite,
            Backend::Postgres(_) => StorageBackend::Postgres,
        }
    }

    /// The schema version of the open database.
    pub(crate) fn schema_version(&self) -> u32 {
        match &self.backend {
            Backend::Sqlite(sqlite) => sqlite.schema_version(),
            Backend::Postgres(postgres) => postgres.schema_version(),
        }
    }

    pub(crate) fn settings(&self) -> Settings {
        match &self.backend {
            Backend::Sqlite(sqlite) => sqlite.settings(),
            Backend::Postgres(postgres) => postgres.settings(),
        }
    }

    /// The SQLite backend, for tests that reach behind the facade.
    #[cfg(test)]
    pub(crate) fn sqlite(&self) -> Option<&Sqlite> {
        match &self.backend {
            Backend::Sqlite(sqlite) => Some(sqlite),
            Backend::Postgres(_) => None,
        }
    }

    /// The PostgreSQL backend, for the cluster.
    pub(crate) fn postgres(&self) -> Option<&Postgres> {
        match &self.backend {
            Backend::Postgres(postgres) => Some(postgres),
            Backend::Sqlite(_) => None,
        }
    }

    /// Counts `error` and, for PostgreSQL, logs it (rate-limited).
    pub(crate) fn report(&self, operation: Operation, error: &StorageError) {
        self.observer.report(operation, error);
    }

    /// Reports the error of `result`, if any, and returns it unchanged.
    fn observed<T>(
        &self,
        operation: Operation,
        result: Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        if let Err(error) = &result {
            self.report(operation, error);
        }
        result
    }

    /// Runs blocking SQLite work on Tokio's blocking pool.
    async fn blocking<T, F>(sqlite: &Sqlite, work: F) -> Result<T, StorageError>
    where
        F: FnOnce(&Sqlite) -> Result<T, StorageError> + Send + 'static,
        T: Send + 'static,
    {
        let sqlite = sqlite.clone();
        tokio::task::spawn_blocking(move || work(&sqlite))
            .await
            .map_err(|_| StorageError::Task)?
    }

    /// Every catalog row, and with PostgreSQL the catalog version, read
    /// consistently.
    ///
    /// # Errors
    /// A database error.
    pub(crate) async fn load_catalog(&self) -> Result<StoredCatalog, StorageError> {
        let result = match &self.backend {
            Backend::Sqlite(sqlite) => {
                Self::blocking(sqlite, |sqlite| {
                    Ok(StoredCatalog {
                        rows: sqlite.load_catalog()?,
                        version: None,
                    })
                })
                .await
            }
            Backend::Postgres(postgres) => bounded(postgres, postgres.load_catalog()).await,
        };
        self.observed(Operation::LoadCatalog, result)
    }

    /// The stored catalog version; `None` with SQLite, which has one writer.
    ///
    /// # Errors
    /// A database error.
    pub(crate) async fn catalog_version(&self) -> Result<Option<i64>, StorageError> {
        let result = match &self.backend {
            Backend::Sqlite(_) => Ok(None),
            Backend::Postgres(postgres) => bounded(postgres, postgres.catalog_version())
                .await
                .map(Some),
        };
        self.observed(Operation::CatalogVersion, result)
    }

    /// Whether the catalog has no rows at all.
    ///
    /// # Errors
    /// A database error.
    pub(crate) async fn catalog_is_empty(&self) -> Result<bool, StorageError> {
        let result = match &self.backend {
            Backend::Sqlite(sqlite) => Self::blocking(sqlite, Sqlite::catalog_is_empty).await,
            Backend::Postgres(postgres) => bounded(postgres, postgres.catalog_is_empty()).await,
        };
        self.observed(Operation::LoadCatalog, result)
    }

    /// Applies `changes` and appends `audit` in one transaction: either all
    /// of them commit or none does. With PostgreSQL the change commits only
    /// if the stored catalog version still equals `expected_version` (when
    /// given), then increments it and notifies other nodes.
    ///
    /// # Errors
    /// [`StorageError::Stale`] when the version moved on,
    /// [`StorageError::Conflict`] for a duplicate id or hash, or deleting a
    /// row that others still reference; [`StorageError::NotFound`] when an
    /// update or delete matches no row, or an insert names a missing parent;
    /// [`StorageError::Invalid`] for a spec that is not JSON or an audit
    /// record without a target; or a database error.
    pub(crate) async fn apply(
        &self,
        changes: Vec<Change>,
        audit: AuditRecord,
        expected_version: Option<i64>,
    ) -> Result<Applied, StorageError> {
        let result = match &self.backend {
            Backend::Sqlite(sqlite) => {
                Self::blocking(sqlite, move |sqlite| sqlite.apply(changes, audit)).await
            }
            Backend::Postgres(postgres) => {
                bounded(postgres, postgres.apply(&changes, &audit, expected_version)).await
            }
        };
        self.observed(Operation::ApplyChange, result)
    }

    /// Copies `rows` into an empty catalog and appends `audit`, in one
    /// transaction. Rows keep their own timestamps and pricing ids.
    ///
    /// # Errors
    /// [`StorageError::Conflict`] if the catalog already has rows or `rows`
    /// contains duplicates, [`StorageError::NotFound`] for a row whose parent
    /// is missing, or the errors of [`Storage::apply`].
    pub(crate) async fn import(
        &self,
        rows: CatalogRows,
        audit: AuditRecord,
    ) -> Result<i64, StorageError> {
        let result = match &self.backend {
            Backend::Sqlite(sqlite) => {
                Self::blocking(sqlite, move |sqlite| sqlite.import(rows, audit)).await
            }
            Backend::Postgres(postgres) => postgres.import(&rows, &audit).await,
        };
        self.observed(Operation::Import, result)
    }

    /// Audit events newest first: at most `limit` (1–500) with ids below
    /// `before`, if given.
    ///
    /// # Errors
    /// [`StorageError::Invalid`] for a limit outside 1–500,
    /// [`StorageError::InvalidData`] for an unreadable stored row, or a
    /// database error.
    pub(crate) async fn audit_page(
        &self,
        limit: u32,
        before: Option<i64>,
    ) -> Result<Vec<AuditEvent>, StorageError> {
        if !(1..=audit::MAX_PAGE).contains(&limit) {
            return Err(StorageError::Invalid);
        }
        let result = match &self.backend {
            Backend::Sqlite(sqlite) => {
                Self::blocking(sqlite, move |sqlite| sqlite.audit_page(limit, before)).await
            }
            Backend::Postgres(postgres) => {
                bounded(postgres, postgres.audit_page(limit, before)).await
            }
        };
        self.observed(Operation::AuditPage, result)
    }

    /// Aggregates usage per group.
    ///
    /// # Errors
    /// [`StorageError::Invalid`] unless `from_ms < to_ms`,
    /// [`StorageError::InvalidData`] for a negative stored counter, or a
    /// database error.
    pub(crate) async fn usage_summary(
        &self,
        query: UsageQuery,
    ) -> Result<UsageSummary, StorageError> {
        if query.from_ms >= query.to_ms {
            return Err(StorageError::Invalid);
        }
        let result = match &self.backend {
            Backend::Sqlite(sqlite) => {
                Self::blocking(sqlite, move |sqlite| sqlite.usage_summary(&query)).await
            }
            Backend::Postgres(postgres) => bounded(postgres, postgres.usage_summary(&query)).await,
        };
        self.observed(Operation::UsageSummary, result)
    }

    /// The stored spend of each scope, in order, over events at or after its
    /// `since` (all events when `None`), read consistently.
    ///
    /// # Errors
    /// [`StorageError::InvalidData`] for a negative stored counter, or a
    /// database error.
    pub(crate) async fn spend(
        &self,
        scopes: Vec<(Scope, Option<i64>)>,
    ) -> Result<Vec<Spend>, StorageError> {
        let result = match &self.backend {
            Backend::Sqlite(sqlite) => {
                Self::blocking(sqlite, move |sqlite| sqlite.spend(&scopes)).await
            }
            Backend::Postgres(postgres) => bounded(postgres, postgres.spend(&scopes)).await,
        };
        self.observed(Operation::Spend, result)
    }

    /// Deletes usage events with `timestamp < before_ms`, at most
    /// `batch_size` per statement, and returns how many were deleted. With
    /// PostgreSQL only one node prunes at a time; the others delete nothing.
    ///
    /// # Errors
    /// [`StorageError::Invalid`] for a zero batch size, or a database error
    /// (earlier batches stay deleted).
    pub(crate) async fn prune_usage(
        &self,
        before_ms: i64,
        batch_size: usize,
    ) -> Result<usize, StorageError> {
        if batch_size == 0 {
            return Err(StorageError::Invalid);
        }
        let result = match &self.backend {
            Backend::Sqlite(sqlite) => {
                Self::blocking(sqlite, move |sqlite| {
                    sqlite.prune_usage(before_ms, batch_size)
                })
                .await
            }
            Backend::Postgres(postgres) => {
                bounded(postgres, postgres.prune_usage(before_ms, batch_size)).await
            }
        };
        self.observed(Operation::Retention, result)
    }

    /// Inserts `events` in one transaction, ignoring stored attempt ids.
    #[cfg(test)]
    pub(crate) async fn insert_usage(
        &self,
        events: &[crate::metering::event::UsageEvent],
    ) -> Result<usize, StorageError> {
        match &self.backend {
            Backend::Sqlite(sqlite) => {
                let events = events.to_vec();
                Self::blocking(sqlite, move |sqlite| sqlite.insert_usage(&events)).await
            }
            Backend::Postgres(postgres) => {
                let records: Vec<_> = events.iter().map(usage::UsageRecord::from).collect();
                bounded(postgres, postgres.insert_usage(&records)).await
            }
        }
    }

    /// The number of stored usage events.
    #[cfg(test)]
    pub(crate) async fn usage_count(&self) -> u64 {
        match &self.backend {
            Backend::Sqlite(sqlite) => {
                let count: i64 = sqlite
                    .connection()
                    .query_row("SELECT count(*) FROM usage_events", [], |row| row.get(0))
                    .unwrap();
                u64::try_from(count).unwrap()
            }
            Backend::Postgres(postgres) => {
                let client = postgres.client().await.unwrap();
                let count: i64 = client
                    .query_one("SELECT count(*) FROM usage_events", &[])
                    .await
                    .unwrap()
                    .get(0);
                u64::try_from(count).unwrap()
            }
        }
    }
}

/// Milliseconds since the Unix epoch; earlier times count as the epoch and
/// times past `i64::MAX` milliseconds saturate.
pub(crate) fn millis(time: SystemTime) -> i64 {
    let since_epoch = time.duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO);
    i64::try_from(since_epoch.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
pub(crate) mod testing {
    //! Per-test temporary databases: SQLite files, and PostgreSQL schemas
    //! when `NARADA_TEST_POSTGRES_URL` is set.

    use std::{fmt, fs, path::PathBuf};

    use uuid::Uuid;

    use super::{Settings, Storage, postgres, sqlite::Sqlite};
    use crate::config::{PostgresTls, Secret};

    /// A path segment that must never appear in errors or logs.
    pub(crate) const PATH_SENTINEL: &str = "storage-path-sentinel";
    /// The variable naming a throwaway PostgreSQL database for tests.
    pub(crate) const POSTGRES_URL_VARIABLE: &str = "NARADA_TEST_POSTGRES_URL";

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

        /// The SQLite database `narada` in this directory, behind the facade.
        pub(crate) fn open(&self) -> Storage {
            Storage::open(&self.file("narada"), Settings::default()).unwrap()
        }

        /// The SQLite database `narada` in this directory.
        pub(crate) fn sqlite(&self) -> Sqlite {
            Sqlite::open(&self.file("narada"), Settings::default()).unwrap()
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).ok();
        }
    }

    /// The test PostgreSQL URL, or `None` (with a printed notice) to skip.
    pub(crate) fn postgres_url() -> Option<String> {
        match std::env::var(POSTGRES_URL_VARIABLE) {
            Ok(url) if !url.is_empty() => Some(url),
            _ => {
                eprintln!("skipping PostgreSQL tests: {POSTGRES_URL_VARIABLE} is not set");
                None
            }
        }
    }

    /// A PostgreSQL schema of its own, dropped with everything in it on
    /// drop. Every connection of the test sets its `search_path` to it.
    pub(crate) struct Schema {
        url: String,
        name: String,
    }

    impl Schema {
        /// Creates a new schema, or `None` when PostgreSQL tests are skipped.
        pub(crate) async fn create() -> Option<Self> {
            let url = postgres_url()?;
            let name = format!("narada_test_{}", Uuid::new_v4().simple());
            let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
                .await
                .unwrap();
            let task = tokio::spawn(connection);
            client
                .batch_execute(&format!("CREATE SCHEMA {name}"))
                .await
                .unwrap();
            drop(client);
            task.await.ok();
            Some(Self { url, name })
        }

        pub(crate) fn name(&self) -> &str {
            &self.name
        }

        /// Settings that connect to this schema without TLS.
        pub(crate) fn settings(&self, storage: Settings) -> postgres::Settings {
            postgres::Settings {
                url: Secret::new(self.url.clone()),
                tls: PostgresTls::Disable,
                pool_size: 4,
                connect_timeout: std::time::Duration::from_secs(5),
                storage,
                search_path: Some(self.name.clone()),
            }
        }

        /// Connects and migrates.
        pub(crate) async fn open(&self, storage: Settings) -> Storage {
            Storage::connect(self.settings(storage)).await.unwrap()
        }
    }

    impl Drop for Schema {
        fn drop(&mut self) {
            // Drop may run inside a runtime, so the cleanup gets a thread and
            // a runtime of its own.
            // Sessions of the test may still hold locks (a transaction's
            // rollback is sent asynchronously and this thread blocks the
            // test's runtime), so they are ended first.
            let url = self.url.clone();
            let statement = format!(
                "SET lock_timeout = '10s'; \
                 SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                 WHERE application_name = '{name}' AND pid <> pg_backend_pid(); \
                 DROP SCHEMA IF EXISTS {name} CASCADE",
                name = self.name
            );
            std::thread::spawn(move || {
                let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                else {
                    return;
                };
                runtime.block_on(async move {
                    if let Ok((client, connection)) =
                        tokio_postgres::connect(&url, tokio_postgres::NoTls).await
                    {
                        let task = tokio::spawn(connection);
                        client.batch_execute(&statement).await.ok();
                        drop(client);
                        task.await.ok();
                    }
                });
            })
            .join()
            .ok();
        }
    }

    /// A database for a backend-independent test.
    pub(crate) enum TestDatabase {
        Sqlite(TempDir),
        Postgres(Schema),
    }

    impl fmt::Debug for TestDatabase {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str(match self {
                Self::Sqlite(_) => "sqlite",
                Self::Postgres(_) => "postgres",
            })
        }
    }

    impl TestDatabase {
        /// A SQLite database and, when configured, a PostgreSQL schema.
        pub(crate) async fn all() -> Vec<Self> {
            let mut all = vec![Self::Sqlite(TempDir::new())];
            if let Some(schema) = Schema::create().await {
                all.push(Self::Postgres(schema));
            }
            all
        }

        pub(crate) async fn open(&self, settings: Settings) -> Storage {
            match self {
                Self::Sqlite(dir) => Storage::open(&dir.file("narada"), settings).unwrap(),
                Self::Postgres(schema) => schema.open(settings).await,
            }
        }

        /// Runs `sql` directly on the backend, behind the facade's back.
        pub(crate) async fn execute(&self, storage: &Storage, sql: &str) {
            match self {
                Self::Sqlite(_) => storage
                    .sqlite()
                    .unwrap()
                    .connection()
                    .execute_batch(sql)
                    .unwrap(),
                Self::Postgres(_) => storage
                    .postgres()
                    .unwrap()
                    .client()
                    .await
                    .unwrap()
                    .batch_execute(sql)
                    .await
                    .unwrap(),
            }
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
mod tests;
