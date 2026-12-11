//! Embedded forward-only PostgreSQL migrations, tracked in `narada_schema`.
//!
//! Every pending migration is applied in order in one transaction that
//! holds a transaction-level advisory lock, so nodes starting at the same
//! time migrate once. A database whose schema is newer than this binary is
//! refused.
//!
//! To add a migration, add `NNNN_name.sql` under `migrations/` and one line
//! to [`MIGRATIONS`] with the next number. Migrations are additive within a
//! milestone so that old and new nodes can run side by side during a
//! rolling upgrade.

use super::advisory_key;
use crate::storage::StorageError;

/// Every migration, numbered from 1 without gaps, in order.
pub(crate) const MIGRATIONS: &[(u32, &str)] = &[
    (1, include_str!("migrations/0001_initial.sql")),
    (2, include_str!("migrations/0002_cluster_limits.sql")),
    (3, include_str!("migrations/0003_usage_rule.sql")),
];

/// The schema version this binary creates and reads.
pub(crate) const SCHEMA_VERSION: u32 = MIGRATIONS[MIGRATIONS.len() - 1].0;

const _: () = {
    let mut index = 0;
    while index < MIGRATIONS.len() {
        assert!(MIGRATIONS[index].0 as usize == index + 1);
        index += 1;
    }
};

/// The advisory lock class of migrations (the second key is the schema).
const MIGRATION_LOCK: i32 = 0x4e41_0001;

/// Applies every pending migration and returns the resulting version.
///
/// # Errors
/// [`StorageError::NewerSchema`] when the database is newer than this
/// binary, [`StorageError::Unsupported`] when the schema holds tables of
/// another application, or a database error (nothing is applied then).
pub(crate) async fn migrate(client: &mut deadpool_postgres::Object) -> Result<u32, StorageError> {
    let transaction = client.transaction().await?;
    transaction
        .execute(
            &format!("SELECT pg_advisory_xact_lock($1, {})", advisory_key()),
            &[&MIGRATION_LOCK],
        )
        .await?;
    let tracked: bool = transaction
        .query_one("SELECT to_regclass('narada_schema') IS NOT NULL", &[])
        .await?
        .get(0);
    let found = if tracked {
        let found: Option<i32> = transaction
            .query_one("SELECT max(version) FROM narada_schema", &[])
            .await?
            .get(0);
        i64::from(found.unwrap_or(0))
    } else {
        // An untracked schema must not hold another application's tables.
        let foreign: bool = transaction
            .query_one(
                "SELECT to_regclass('organizations') IS NOT NULL \
                 OR to_regclass('usage_events') IS NOT NULL",
                &[],
            )
            .await?
            .get(0);
        if foreign {
            return Err(StorageError::Unsupported);
        }
        transaction
            .batch_execute(
                "CREATE TABLE narada_schema (\
                 version INTEGER NOT NULL PRIMARY KEY, \
                 applied_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            )
            .await?;
        0
    };
    if found > i64::from(SCHEMA_VERSION) {
        return Err(StorageError::NewerSchema {
            found,
            supported: SCHEMA_VERSION,
        });
    }
    let current = u32::try_from(found).map_err(|_| StorageError::Unsupported)?;
    for (version, sql) in MIGRATIONS.iter().filter(|(version, _)| *version > current) {
        transaction.batch_execute(sql).await?;
        let version = i32::try_from(*version).map_err(|_| StorageError::Unsupported)?;
        transaction
            .execute(
                "INSERT INTO narada_schema (version) VALUES ($1)",
                &[&version],
            )
            .await?;
    }
    transaction.commit().await?;
    Ok(SCHEMA_VERSION)
}
