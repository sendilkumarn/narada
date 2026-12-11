//! Embedded forward-only migrations keyed by `PRAGMA user_version`.

use rusqlite::{Connection, TransactionBehavior};

use crate::storage::StorageError;

/// Migration `n` (0-based) moves the schema from version `n` to `n + 1`.
const MIGRATIONS: &[&str] = &[V1, V2];

/// The schema version this binary creates and reads.
pub(crate) const SCHEMA_VERSION: u32 = 2;

const _: () = assert!(MIGRATIONS.len() == SCHEMA_VERSION as usize);

/// Schema version 1.
///
/// Catalog entities keep their validated JSON in `spec`, which storage does
/// not interpret; the relational columns hold only what keys, uniqueness,
/// and integrity need. Times are integer milliseconds since the Unix epoch.
const V1: &str = "
CREATE TABLE organizations (
    id TEXT NOT NULL PRIMARY KEY,
    spec TEXT NOT NULL CHECK (json_valid(spec)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
) STRICT;

CREATE TABLE teams (
    organization_id TEXT NOT NULL
        REFERENCES organizations (id) ON DELETE RESTRICT,
    id TEXT NOT NULL,
    spec TEXT NOT NULL CHECK (json_valid(spec)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (organization_id, id)
) STRICT;

CREATE TABLE virtual_keys (
    id TEXT NOT NULL PRIMARY KEY,
    organization_id TEXT NOT NULL,
    team_id TEXT NOT NULL,
    sha256 TEXT NOT NULL UNIQUE,
    spec TEXT NOT NULL CHECK (json_valid(spec)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    FOREIGN KEY (organization_id, team_id)
        REFERENCES teams (organization_id, id) ON DELETE RESTRICT
) STRICT;

CREATE INDEX virtual_keys_team ON virtual_keys (organization_id, team_id);

CREATE TABLE model_aliases (
    name TEXT NOT NULL PRIMARY KEY,
    spec TEXT NOT NULL CHECK (json_valid(spec)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
) STRICT;

CREATE TABLE pricing (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    effective_from INTEGER NOT NULL,
    spec TEXT NOT NULL CHECK (json_valid(spec)),
    created_at INTEGER NOT NULL,
    UNIQUE (provider, model, effective_from)
) STRICT;

CREATE TABLE usage_events (
    id INTEGER PRIMARY KEY,
    attempt_id TEXT NOT NULL UNIQUE,
    request_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    timestamp INTEGER NOT NULL,
    key_id TEXT NOT NULL,
    organization_id TEXT,
    team_id TEXT,
    route TEXT NOT NULL,
    provider TEXT NOT NULL,
    mode TEXT NOT NULL,
    alias TEXT,
    deployment_model TEXT,
    model TEXT,
    status INTEGER NOT NULL,
    stream INTEGER NOT NULL,
    outcome TEXT NOT NULL,
    input_tokens INTEGER CHECK (input_tokens >= 0),
    output_tokens INTEGER CHECK (output_tokens >= 0),
    cache_read_tokens INTEGER CHECK (cache_read_tokens >= 0),
    cache_write_tokens INTEGER CHECK (cache_write_tokens >= 0),
    cost_picodollars INTEGER CHECK (cost_picodollars >= 0),
    pricing_version INTEGER
) STRICT;

CREATE INDEX usage_events_time ON usage_events (timestamp);
CREATE INDEX usage_events_organization_time
    ON usage_events (organization_id, timestamp);
CREATE INDEX usage_events_team_time
    ON usage_events (organization_id, team_id, timestamp);
CREATE INDEX usage_events_key_time ON usage_events (key_id, timestamp);

CREATE TABLE audit_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp INTEGER NOT NULL,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    target_type TEXT NOT NULL,
    target_id TEXT NOT NULL,
    fields TEXT NOT NULL CHECK (json_valid(fields) AND json_type(fields) = 'array')
) STRICT;
";

/// Schema version 2: the applied routing rule of routed usage events
/// (Milestone 12). Earlier rows keep `NULL`.
const V2: &str = "
ALTER TABLE usage_events ADD COLUMN rule INTEGER CHECK (rule >= 0);
";

/// Applies every pending migration in one transaction and returns the
/// resulting schema version.
///
/// # Errors
/// [`StorageError::NewerSchema`] when the database is newer than this binary,
/// or a database error (nothing is applied then).
pub(super) fn migrate(connection: &mut Connection) -> Result<u32, StorageError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let found: i64 = transaction.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if found > i64::from(SCHEMA_VERSION) {
        return Err(StorageError::NewerSchema {
            found,
            supported: SCHEMA_VERSION,
        });
    }
    let current = u32::try_from(found).map_err(|_| StorageError::Unsupported)?;
    if current == SCHEMA_VERSION {
        return Ok(current);
    }
    if current == 0 {
        // Version 0 must be an empty file, not another application's database.
        let objects: i64 =
            transaction.query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))?;
        if objects > 0 {
            return Err(StorageError::Unsupported);
        }
    }
    for migration in MIGRATIONS.iter().skip(current as usize) {
        transaction.execute_batch(migration)?;
    }
    transaction.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    transaction.commit()?;
    Ok(SCHEMA_VERSION)
}

/// The schema version stored in the database.
pub(super) fn version(connection: &Connection) -> Result<i64, StorageError> {
    Ok(connection.pragma_query_value(None, "user_version", |row| row.get(0))?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{Settings, sqlite::Sqlite, testing::TempDir};

    #[test]
    fn version_one_databases_gain_a_null_usage_rule() {
        let dir = TempDir::new();
        let path = dir.file("v1");
        {
            let connection = Connection::open(&path).unwrap();
            connection.execute_batch(V1).unwrap();
            connection.pragma_update(None, "user_version", 1).unwrap();
            connection
                .execute(
                    "INSERT INTO usage_events (attempt_id, request_id, attempt, timestamp, \
                     key_id, route, provider, mode, alias, status, stream, outcome) VALUES \
                     ('a', 'r', 1, 0, 'k', 'chat_completions', 'openai', 'native', 'fast', \
                     200, 0, 'completed')",
                    [],
                )
                .unwrap();
        }

        let storage = Sqlite::open(&path, Settings::default()).unwrap();
        assert_eq!(storage.schema_version(), 2);
        let connection = storage.connection();
        let rule: Option<i64> = connection
            .query_row("SELECT rule FROM usage_events", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rule, None);
        connection
            .execute(
                "UPDATE usage_events SET rule = 3 WHERE attempt_id = 'a'",
                [],
            )
            .unwrap();
        assert!(
            connection
                .execute("UPDATE usage_events SET rule = -1", [])
                .is_err()
        );
    }
}
