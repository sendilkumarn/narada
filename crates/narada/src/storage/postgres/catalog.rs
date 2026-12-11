//! PostgreSQL catalog rows, the catalog version, and audit inserts.
//!
//! Every catalog transaction first locks the `catalog_state` row, so
//! catalog changes are serialized across nodes. That lock also makes the
//! transactional id counters in `narada_sequences` safe, and lets a change
//! commit only if the version is still the one it was validated against
//! (optimistic concurrency). The transaction increments the version and
//! sends `NOTIFY narada_catalog` with it; notifications are delivered only
//! when it commits.

use tokio_postgres::{IsolationLevel, Row, Transaction, types::ToSql};

use super::{CATALOG_CHANNEL, Postgres};
use crate::storage::{
    StorageError,
    audit::AuditRecord,
    catalog::{
        Applied, CatalogRows, Change, KeyRow, ModelAliasRow, OrganizationRow, PricingRow,
        StoredCatalog, TeamRow,
    },
    error::sqlstate,
};

/// The kind of statement, which decides how a constraint failure maps.
#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Insert,
    Update,
    Delete,
}

/// Maps a failed statement of `kind` as SQLite's backend does.
pub(crate) fn constraint_error(error: tokio_postgres::Error, kind: Kind) -> StorageError {
    match (sqlstate(&error), kind) {
        (Some("23505"), _) => StorageError::Conflict,
        // An insert whose parent is missing.
        (Some("23503"), Kind::Insert) => StorageError::NotFound,
        // A restricted delete of a row others reference.
        (Some("23503"), Kind::Update | Kind::Delete) => StorageError::Conflict,
        // A failed check, or a spec that is not JSON.
        (Some("23514" | "22P02"), _) => StorageError::Invalid,
        _ => error.into(),
    }
}

async fn execute(
    transaction: &Transaction<'_>,
    sql: &str,
    params: &[&(dyn ToSql + Sync)],
    kind: Kind,
) -> Result<u64, StorageError> {
    transaction
        .execute(sql, params)
        .await
        .map_err(|error| constraint_error(error, kind))
}

async fn insert(
    transaction: &Transaction<'_>,
    sql: &str,
    params: &[&(dyn ToSql + Sync)],
) -> Result<(), StorageError> {
    execute(transaction, sql, params, Kind::Insert)
        .await
        .map(drop)
}

async fn update_or_delete(
    transaction: &Transaction<'_>,
    sql: &str,
    params: &[&(dyn ToSql + Sync)],
    kind: Kind,
) -> Result<(), StorageError> {
    match execute(transaction, sql, params, kind).await? {
        0 => Err(StorageError::NotFound),
        _ => Ok(()),
    }
}

/// Locks the catalog row and returns the stored version.
pub(crate) async fn lock_version(transaction: &Transaction<'_>) -> Result<i64, StorageError> {
    Ok(transaction
        .query_one(
            "SELECT version FROM catalog_state WHERE id = 1 FOR UPDATE",
            &[],
        )
        .await?
        .get(0))
}

/// Increments the version and notifies listeners at commit.
pub(crate) async fn bump_version(transaction: &Transaction<'_>) -> Result<i64, StorageError> {
    let version: i64 = transaction
        .query_one(
            "UPDATE catalog_state SET version = version + 1 WHERE id = 1 RETURNING version",
            &[],
        )
        .await?
        .get(0);
    transaction
        .execute(
            "SELECT pg_notify($1, $2)",
            &[&CATALOG_CHANNEL, &version.to_string()],
        )
        .await?;
    Ok(version)
}

/// The next id of the counter `name` (`pricing` or `audit_events`).
pub(crate) async fn next_id(
    transaction: &Transaction<'_>,
    name: &str,
) -> Result<i64, StorageError> {
    Ok(transaction
        .query_one(
            "UPDATE narada_sequences SET value = value + 1 WHERE name = $1 RETURNING value",
            &[&name],
        )
        .await?
        .get(0))
}

/// Raises the counter `name` to at least the largest id in `table`, after
/// rows were inserted with their own ids.
pub(crate) async fn raise_counter(
    transaction: &Transaction<'_>,
    name: &str,
    at_least: i64,
) -> Result<(), StorageError> {
    let table = match name {
        "pricing" => "pricing",
        "audit_events" => "audit_events",
        _ => return Err(StorageError::Invalid),
    };
    transaction
        .execute(
            &format!(
                "UPDATE narada_sequences SET value = greatest(value, $2, \
                 (SELECT coalesce(max(id), 0) FROM {table})) WHERE name = $1"
            ),
            &[&name, &at_least],
        )
        .await?;
    Ok(())
}

/// Appends `record` and returns its id. `pricing_id` is the last pricing
/// row the change inserted, for a record without a target id.
pub(crate) async fn insert_audit(
    transaction: &Transaction<'_>,
    record: &AuditRecord,
    pricing_id: Option<i64>,
) -> Result<i64, StorageError> {
    let target_id = match (&record.target_id, pricing_id) {
        (Some(id), _) => id.clone(),
        (None, Some(id)) => id.to_string(),
        (None, None) => return Err(StorageError::Invalid),
    };
    let fields = serde_json::to_string(&record.fields).map_err(|_| StorageError::Invalid)?;
    let id = next_id(transaction, "audit_events").await?;
    insert(
        transaction,
        "INSERT INTO audit_events \
         (id, \"timestamp\", actor, action, target_type, target_id, fields) \
         VALUES ($1, $2, $3, $4, $5, $6, ($7::text)::jsonb)",
        &[
            &id,
            &record.timestamp_ms,
            &record.actor,
            &record.action,
            &record.target_type,
            &target_id,
            &fields,
        ],
    )
    .await?;
    Ok(id)
}

/// Whether every catalog table is empty.
pub(crate) async fn is_empty(
    client: &impl tokio_postgres::GenericClient,
) -> Result<bool, StorageError> {
    let any = client
        .query_opt(
            "SELECT 1 FROM organizations UNION ALL SELECT 1 FROM teams \
             UNION ALL SELECT 1 FROM virtual_keys UNION ALL SELECT 1 FROM model_aliases \
             UNION ALL SELECT 1 FROM pricing LIMIT 1",
            &[],
        )
        .await?;
    Ok(any.is_none())
}

/// Inserts `rows` with their own timestamps and pricing ids.
pub(crate) async fn insert_rows(
    transaction: &Transaction<'_>,
    rows: &CatalogRows,
) -> Result<(), StorageError> {
    for row in &rows.organizations {
        insert(
            transaction,
            "INSERT INTO organizations (id, spec, created_at, updated_at) \
             VALUES ($1, $2, $3, $4)",
            &[&row.id, &row.spec, &row.created_at, &row.updated_at],
        )
        .await?;
    }
    for row in &rows.teams {
        insert(
            transaction,
            "INSERT INTO teams (organization_id, id, spec, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5)",
            &[
                &row.organization_id,
                &row.id,
                &row.spec,
                &row.created_at,
                &row.updated_at,
            ],
        )
        .await?;
    }
    for row in &rows.keys {
        insert(
            transaction,
            "INSERT INTO virtual_keys \
             (id, organization_id, team_id, sha256, spec, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
            &[
                &row.id,
                &row.organization_id,
                &row.team_id,
                &row.sha256,
                &row.spec,
                &row.created_at,
                &row.updated_at,
            ],
        )
        .await?;
    }
    for row in &rows.model_aliases {
        insert(
            transaction,
            "INSERT INTO model_aliases (name, spec, created_at, updated_at) \
             VALUES ($1, $2, $3, $4)",
            &[&row.name, &row.spec, &row.created_at, &row.updated_at],
        )
        .await?;
    }
    for row in &rows.pricing {
        insert(
            transaction,
            "INSERT INTO pricing (id, provider, model, effective_from, spec, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6)",
            &[
                &row.id,
                &row.provider,
                &row.model,
                &row.effective_from,
                &row.spec,
                &row.created_at,
            ],
        )
        .await?;
    }
    raise_counter(transaction, "pricing", 0).await
}

/// Applies one change; returns the new id of an inserted pricing row.
async fn apply_change(
    transaction: &Transaction<'_>,
    change: &Change,
    now: i64,
) -> Result<Option<i64>, StorageError> {
    match change {
        Change::InsertOrganization { id, spec } => {
            insert(
                transaction,
                "INSERT INTO organizations (id, spec, created_at, updated_at) \
                 VALUES ($1, $2, $3, $3)",
                &[id, spec, &now],
            )
            .await?;
        }
        Change::UpdateOrganization { id, spec } => {
            update_or_delete(
                transaction,
                "UPDATE organizations SET spec = $2, updated_at = $3 WHERE id = $1",
                &[id, spec, &now],
                Kind::Update,
            )
            .await?;
        }
        Change::DeleteOrganization { id } => {
            update_or_delete(
                transaction,
                "DELETE FROM organizations WHERE id = $1",
                &[id],
                Kind::Delete,
            )
            .await?;
        }
        Change::InsertTeam {
            organization_id,
            id,
            spec,
        } => {
            insert(
                transaction,
                "INSERT INTO teams (organization_id, id, spec, created_at, updated_at) \
                 VALUES ($1, $2, $3, $4, $4)",
                &[organization_id, id, spec, &now],
            )
            .await?;
        }
        Change::UpdateTeam {
            organization_id,
            id,
            spec,
        } => {
            update_or_delete(
                transaction,
                "UPDATE teams SET spec = $3, updated_at = $4 \
                 WHERE organization_id = $1 AND id = $2",
                &[organization_id, id, spec, &now],
                Kind::Update,
            )
            .await?;
        }
        Change::DeleteTeam {
            organization_id,
            id,
        } => {
            update_or_delete(
                transaction,
                "DELETE FROM teams WHERE organization_id = $1 AND id = $2",
                &[organization_id, id],
                Kind::Delete,
            )
            .await?;
        }
        Change::InsertKey {
            id,
            organization_id,
            team_id,
            sha256,
            spec,
        } => {
            insert(
                transaction,
                "INSERT INTO virtual_keys \
                 (id, organization_id, team_id, sha256, spec, created_at, updated_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $6)",
                &[id, organization_id, team_id, sha256, spec, &now],
            )
            .await?;
        }
        Change::UpdateKey { id, spec } => {
            update_or_delete(
                transaction,
                "UPDATE virtual_keys SET spec = $2, updated_at = $3 WHERE id = $1",
                &[id, spec, &now],
                Kind::Update,
            )
            .await?;
        }
        Change::DeleteKey { id } => {
            update_or_delete(
                transaction,
                "DELETE FROM virtual_keys WHERE id = $1",
                &[id],
                Kind::Delete,
            )
            .await?;
        }
        Change::PutModelAlias { name, spec } => {
            insert(
                transaction,
                "INSERT INTO model_aliases (name, spec, created_at, updated_at) \
                 VALUES ($1, $2, $3, $3) \
                 ON CONFLICT (name) DO UPDATE SET spec = excluded.spec, \
                 updated_at = excluded.updated_at",
                &[name, spec, &now],
            )
            .await?;
        }
        Change::DeleteModelAlias { name } => {
            update_or_delete(
                transaction,
                "DELETE FROM model_aliases WHERE name = $1",
                &[name],
                Kind::Delete,
            )
            .await?;
        }
        Change::InsertPricing {
            provider,
            model,
            effective_from,
            spec,
        } => {
            let id = next_id(transaction, "pricing").await?;
            insert(
                transaction,
                "INSERT INTO pricing (id, provider, model, effective_from, spec, created_at) \
                 VALUES ($1, $2, $3, $4, $5, $6)",
                &[&id, provider, model, effective_from, spec, &now],
            )
            .await?;
            return Ok(Some(id));
        }
        Change::DeletePricing { id } => {
            update_or_delete(
                transaction,
                "DELETE FROM pricing WHERE id = $1",
                &[id],
                Kind::Delete,
            )
            .await?;
        }
    }
    Ok(None)
}

fn organization(row: &Row) -> OrganizationRow {
    OrganizationRow {
        id: row.get(0),
        spec: row.get(1),
        created_at: row.get(2),
        updated_at: row.get(3),
    }
}

impl Postgres {
    /// Every catalog row and the version, in one repeatable read.
    pub(crate) async fn load_catalog(&self) -> Result<StoredCatalog, StorageError> {
        let mut client = self.client().await?;
        let transaction = client
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        let version: i64 = transaction
            .query_one("SELECT version FROM catalog_state WHERE id = 1", &[])
            .await?
            .get(0);
        // Byte order (`COLLATE "C"`), as SQLite orders text.
        let organizations = transaction
            .query(
                "SELECT id, spec, created_at, updated_at FROM organizations \
                 ORDER BY id COLLATE \"C\"",
                &[],
            )
            .await?
            .iter()
            .map(organization)
            .collect();
        let teams = transaction
            .query(
                "SELECT organization_id, id, spec, created_at, updated_at FROM teams \
                 ORDER BY organization_id COLLATE \"C\", id COLLATE \"C\"",
                &[],
            )
            .await?
            .iter()
            .map(|row| TeamRow {
                organization_id: row.get(0),
                id: row.get(1),
                spec: row.get(2),
                created_at: row.get(3),
                updated_at: row.get(4),
            })
            .collect();
        let keys = transaction
            .query(
                "SELECT id, organization_id, team_id, sha256, spec, created_at, \
                 updated_at FROM virtual_keys ORDER BY id COLLATE \"C\"",
                &[],
            )
            .await?
            .iter()
            .map(|row| KeyRow {
                id: row.get(0),
                organization_id: row.get(1),
                team_id: row.get(2),
                sha256: row.get(3),
                spec: row.get(4),
                created_at: row.get(5),
                updated_at: row.get(6),
            })
            .collect();
        let model_aliases = transaction
            .query(
                "SELECT name, spec, created_at, updated_at FROM model_aliases \
                 ORDER BY name COLLATE \"C\"",
                &[],
            )
            .await?
            .iter()
            .map(|row| ModelAliasRow {
                name: row.get(0),
                spec: row.get(1),
                created_at: row.get(2),
                updated_at: row.get(3),
            })
            .collect();
        let pricing = transaction
            .query(
                "SELECT id, provider, model, effective_from, spec, created_at \
                 FROM pricing ORDER BY id",
                &[],
            )
            .await?
            .iter()
            .map(|row| PricingRow {
                id: row.get(0),
                provider: row.get(1),
                model: row.get(2),
                effective_from: row.get(3),
                spec: row.get(4),
                created_at: row.get(5),
            })
            .collect();
        transaction.commit().await?;
        Ok(StoredCatalog {
            rows: CatalogRows {
                organizations,
                teams,
                keys,
                model_aliases,
                pricing,
            },
            version: Some(version),
        })
    }

    /// The stored catalog version.
    pub(crate) async fn catalog_version(&self) -> Result<i64, StorageError> {
        Ok(self
            .client()
            .await?
            .query_one("SELECT version FROM catalog_state WHERE id = 1", &[])
            .await?
            .get(0))
    }

    pub(crate) async fn catalog_is_empty(&self) -> Result<bool, StorageError> {
        is_empty(&**self.client().await?).await
    }

    /// See [`crate::storage::Storage::apply`].
    pub(crate) async fn apply(
        &self,
        changes: &[Change],
        audit: &AuditRecord,
        expected_version: Option<i64>,
    ) -> Result<Applied, StorageError> {
        let mut client = self.client().await?;
        let transaction = client.transaction().await?;
        let stored = lock_version(&transaction).await?;
        if expected_version.is_some_and(|expected| expected != stored) {
            return Err(StorageError::Stale);
        }
        let now = audit.timestamp_ms;
        let mut pricing_ids = Vec::new();
        for change in changes {
            if let Some(id) = apply_change(&transaction, change, now).await? {
                pricing_ids.push(id);
            }
        }
        let audit_id = insert_audit(&transaction, audit, pricing_ids.last().copied()).await?;
        let version = bump_version(&transaction).await?;
        transaction.commit().await?;
        Ok(Applied {
            pricing_ids,
            audit_id,
            version: Some(version),
        })
    }

    /// See [`crate::storage::Storage::import`].
    pub(crate) async fn import(
        &self,
        rows: &CatalogRows,
        audit: &AuditRecord,
    ) -> Result<i64, StorageError> {
        let mut client = self.client().await?;
        let transaction = client.transaction().await?;
        lock_version(&transaction).await?;
        if !is_empty(&*transaction).await? {
            return Err(StorageError::Conflict);
        }
        insert_rows(&transaction, rows).await?;
        let audit_id = insert_audit(&transaction, audit, None).await?;
        bump_version(&transaction).await?;
        transaction.commit().await?;
        Ok(audit_id)
    }
}
