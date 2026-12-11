//! The PostgreSQL backend (Milestone 11): the same tables and semantics as
//! SQLite, plus the catalog version and the cluster tables.
//!
//! See `docs/prompts/011-distributed-deployment.md` and ADR-013.
//!
//! One bounded `deadpool-postgres` pool serves every operation. Waiting for
//! a connection is bounded by `storage.postgres_connect_timeout_seconds`, as
//! are connecting and recycling, and every session sets a statement timeout
//! of 10 s, so no wait on the database is unbounded. TLS uses rustls with
//! the `ring` provider and the platform roots, as provider TLS does.
//!
//! The URL, its password, and its host never appear in errors or logs:
//! errors keep only SQLSTATE codes (see [`StorageError`]), and connection
//! tasks drop their errors silently (failures surface on the next use).

pub(crate) mod catalog;
pub(crate) mod queries;
pub(crate) mod schema;
mod tls;

use std::{fmt, future::Future, pin::Pin, sync::Arc, time::Duration};

use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod, Runtime};
use tokio_postgres::{Client, Connection, Socket, config::SslMode, tls::MakeTlsConnect};
use tokio_postgres_rustls::MakeRustlsConnect;

/// The TLS stream of a dedicated connection.
pub(crate) type TlsStream = <MakeRustlsConnect as MakeTlsConnect<Socket>>::Stream;

use super::{Settings as StorageSettings, StorageError};
use crate::config::{PostgresTls, Secret};

/// The longest any statement may run, per session.
pub(crate) const STATEMENT_TIMEOUT: Duration = Duration::from_secs(10);
/// The longest a session may sit idle inside a transaction.
const IDLE_IN_TRANSACTION_TIMEOUT: Duration = Duration::from_secs(60);
/// The NOTIFY channel of catalog changes; the payload is the new version.
pub(crate) const CATALOG_CHANNEL: &str = "narada_catalog";

/// PostgreSQL settings, already validated by configuration.
#[derive(Clone)]
pub(crate) struct Settings {
    /// The connection URL. Secret: never displayed.
    pub(crate) url: Secret,
    pub(crate) tls: PostgresTls,
    pub(crate) pool_size: usize,
    pub(crate) connect_timeout: Duration,
    pub(crate) storage: StorageSettings,
    /// A schema to use instead of the user's default (tests use their own).
    pub(crate) search_path: Option<String>,
}

/// A connected, migrated PostgreSQL database. Cheap to clone; clones share
/// the pool.
#[derive(Clone)]
pub(crate) struct Postgres {
    inner: Arc<Inner>,
}

struct Inner {
    pool: Pool,
    /// For dedicated connections (the catalog listener). Never displayed.
    config: tokio_postgres::Config,
    tls: MakeRustlsConnect,
    settings: StorageSettings,
    schema_version: u32,
    /// The bound on waiting for and creating a pooled connection.
    connect_timeout: Duration,
}

impl fmt::Debug for Postgres {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Postgres")
            .field("schema_version", &self.inner.schema_version)
            .finish_non_exhaustive()
    }
}

/// A SQL expression for the second key of this schema's advisory locks:
/// the schema's OID, so that schemas sharing a database do not contend.
pub(crate) fn advisory_key() -> &'static str {
    "(SELECT oid FROM pg_namespace WHERE nspname = current_schema())::int4"
}

impl Postgres {
    /// Builds the pool, connects, and applies pending migrations.
    ///
    /// # Errors
    /// [`StorageError::Invalid`] for a URL that does not parse,
    /// [`StorageError::Tls`] when no platform roots load for `verify-full`,
    /// [`StorageError::Unavailable`] when the server cannot be reached, the
    /// errors of [`schema::migrate`], or another database error.
    pub(crate) async fn connect(settings: Settings) -> Result<Self, StorageError> {
        let mut config: tokio_postgres::Config = settings
            .url
            .expose()
            .parse()
            .map_err(|_| StorageError::Invalid)?;
        config
            .ssl_mode(match settings.tls {
                PostgresTls::Disable => SslMode::Disable,
                PostgresTls::Require | PostgresTls::VerifyFull => SslMode::Require,
            })
            .connect_timeout(settings.connect_timeout)
            .keepalives(true)
            // Tests name their sessions after their schema, to end them.
            .application_name(settings.search_path.as_deref().unwrap_or("narada"));
        let mut options = config.get_options().unwrap_or_default().to_owned();
        options.push_str(&format!(
            " -c statement_timeout={} -c idle_in_transaction_session_timeout={}",
            STATEMENT_TIMEOUT.as_millis(),
            IDLE_IN_TRANSACTION_TIMEOUT.as_millis(),
        ));
        if let Some(schema) = &settings.search_path {
            options.push_str(&format!(" -c search_path={schema}"));
        }
        config.options(options.trim_start());
        let tls = tls::connector(settings.tls)?;
        let manager = Manager::from_connect(
            config.clone(),
            QuietConnect { tls: tls.clone() },
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        let pool = Pool::builder(manager)
            .max_size(settings.pool_size)
            .wait_timeout(Some(settings.connect_timeout))
            .create_timeout(Some(settings.connect_timeout))
            .recycle_timeout(Some(settings.connect_timeout))
            .runtime(Runtime::Tokio1)
            .build()
            .map_err(|_| StorageError::Postgres(None))?;
        let mut client = pool.get().await?;
        let migrate_timeout = settings.connect_timeout + super::POSTGRES_OPERATION_MARGIN;
        let schema_version =
            match tokio::time::timeout(migrate_timeout, schema::migrate(&mut client)).await {
                Ok(result) => result?,
                Err(_) => {
                    // Discard the stalled session instead of returning it to the pool.
                    drop(deadpool_postgres::Object::take(client));
                    return Err(StorageError::Unavailable(None));
                }
            };
        drop(client);
        Ok(Self {
            inner: Arc::new(Inner {
                pool,
                config,
                tls,
                settings: settings.storage,
                schema_version,
                connect_timeout: settings.connect_timeout,
            }),
        })
    }

    pub(crate) fn schema_version(&self) -> u32 {
        self.inner.schema_version
    }

    pub(crate) fn settings(&self) -> StorageSettings {
        self.inner.settings
    }

    /// The bound on waiting for and creating a pooled connection.
    pub(crate) fn connect_timeout(&self) -> Duration {
        self.inner.connect_timeout
    }

    /// The shared pool. Every wait for a connection is bounded.
    pub(crate) fn pool(&self) -> &Pool {
        &self.inner.pool
    }

    /// A pooled connection.
    ///
    /// # Errors
    /// [`StorageError::Unavailable`] if none became free in time or a new
    /// connection failed.
    pub(crate) async fn client(&self) -> Result<deadpool_postgres::Object, StorageError> {
        Ok(self.inner.pool.get().await?)
    }

    /// A connection outside the pool, for `LISTEN`. The caller must poll the
    /// returned connection. Connecting is bounded by the connect timeout.
    ///
    /// # Errors
    /// [`StorageError::Unavailable`] or another database error.
    pub(crate) async fn connect_dedicated(
        &self,
    ) -> Result<(Client, Connection<Socket, TlsStream>), StorageError> {
        Ok(self.inner.config.connect(self.inner.tls.clone()).await?)
    }
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Connects like `deadpool-postgres`'s default, but drops connection errors
/// without logging them: their text can name the host.
struct QuietConnect {
    tls: MakeRustlsConnect,
}

impl deadpool_postgres::Connect for QuietConnect {
    fn connect(
        &self,
        config: &tokio_postgres::Config,
    ) -> BoxFuture<'_, Result<(Client, tokio::task::JoinHandle<()>), tokio_postgres::Error>> {
        let tls = self.tls.clone();
        let config = config.clone();
        Box::pin(async move {
            let (client, connection) = config.connect(tls).await?;
            let task = tokio::spawn(async move {
                connection.await.ok();
            });
            Ok((client, task))
        })
    }
}

#[cfg(test)]
mod tests;
