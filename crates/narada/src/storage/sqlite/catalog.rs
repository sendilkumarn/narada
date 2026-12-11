//! SQLite catalog rows. See [`crate::storage::catalog`].

use rusqlite::{OptionalExtension, Transaction, TransactionBehavior, params};

use super::{Sqlite, audit};
use crate::storage::{
    StorageError,
    audit::AuditRecord,
    catalog::{
        Applied, CatalogRows, Change, KeyRow, ModelAliasRow, OrganizationRow, PricingRow, TeamRow,
    },
    error::{Constraint, constraint},
};

/// The kind of statement, which decides how a constraint failure maps.
#[derive(Clone, Copy)]
enum Kind {
    Insert,
    Update,
    Delete,
}

impl Sqlite {
    /// Every catalog row. Blocking.
    ///
    /// # Errors
    /// A database error.
    pub(crate) fn load_catalog(&self) -> Result<CatalogRows, StorageError> {
        let mut connection = self.connection();
        // One read transaction, so the lists are mutually consistent.
        let transaction = connection.transaction()?;
        let rows = CatalogRows {
            organizations: collect(
                &transaction,
                "SELECT id, spec, created_at, updated_at FROM organizations ORDER BY id",
                |row| {
                    Ok(OrganizationRow {
                        id: row.get(0)?,
                        spec: row.get(1)?,
                        created_at: row.get(2)?,
                        updated_at: row.get(3)?,
                    })
                },
            )?,
            teams: collect(
                &transaction,
                "SELECT organization_id, id, spec, created_at, updated_at FROM teams \
                 ORDER BY organization_id, id",
                |row| {
                    Ok(TeamRow {
                        organization_id: row.get(0)?,
                        id: row.get(1)?,
                        spec: row.get(2)?,
                        created_at: row.get(3)?,
                        updated_at: row.get(4)?,
                    })
                },
            )?,
            keys: collect(
                &transaction,
                "SELECT id, organization_id, team_id, sha256, spec, created_at, updated_at \
                 FROM virtual_keys ORDER BY id",
                |row| {
                    Ok(KeyRow {
                        id: row.get(0)?,
                        organization_id: row.get(1)?,
                        team_id: row.get(2)?,
                        sha256: row.get(3)?,
                        spec: row.get(4)?,
                        created_at: row.get(5)?,
                        updated_at: row.get(6)?,
                    })
                },
            )?,
            model_aliases: collect(
                &transaction,
                "SELECT name, spec, created_at, updated_at FROM model_aliases ORDER BY name",
                |row| {
                    Ok(ModelAliasRow {
                        name: row.get(0)?,
                        spec: row.get(1)?,
                        created_at: row.get(2)?,
                        updated_at: row.get(3)?,
                    })
                },
            )?,
            pricing: collect(
                &transaction,
                "SELECT id, provider, model, effective_from, spec, created_at FROM pricing \
                 ORDER BY id",
                |row| {
                    Ok(PricingRow {
                        id: row.get(0)?,
                        provider: row.get(1)?,
                        model: row.get(2)?,
                        effective_from: row.get(3)?,
                        spec: row.get(4)?,
                        created_at: row.get(5)?,
                    })
                },
            )?,
        };
        transaction.commit()?;
        Ok(rows)
    }

    /// Whether the catalog has no rows at all. Blocking.
    ///
    /// # Errors
    /// A database error.
    pub(crate) fn catalog_is_empty(&self) -> Result<bool, StorageError> {
        is_empty(&self.connection())
    }

    /// Applies `changes` and appends `audit` in one transaction: either all
    /// of them commit or none does. Blocking.
    ///
    /// # Errors
    /// [`StorageError::Conflict`] for a duplicate id or hash, or deleting a
    /// row that others still reference; [`StorageError::NotFound`] when an
    /// update or delete matches no row, or an insert names a missing parent;
    /// [`StorageError::Invalid`] for a spec that is not JSON or an audit
    /// record without a target; or a database error.
    pub(crate) fn apply(
        &self,
        changes: Vec<Change>,
        audit: AuditRecord,
    ) -> Result<Applied, StorageError> {
        let mut connection = self.connection();
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = audit.timestamp_ms;
        let mut pricing_ids = Vec::new();
        for change in &changes {
            if let Some(id) = apply_change(&transaction, change, now)? {
                pricing_ids.push(id);
            }
        }
        let audit_id = audit::insert(&transaction, &audit, pricing_ids.last().copied())?;
        transaction.commit()?;
        Ok(Applied {
            pricing_ids,
            audit_id,
            version: None,
        })
    }

    /// Copies `rows` into an empty catalog and appends `audit`, in one
    /// transaction. Rows keep their own timestamps and pricing ids. Blocking.
    ///
    /// # Errors
    /// [`StorageError::Conflict`] if the catalog already has rows or `rows`
    /// contains duplicates, [`StorageError::NotFound`] for a row whose parent
    /// is missing, or the errors of [`Sqlite::apply`].
    pub(crate) fn import(
        &self,
        rows: CatalogRows,
        audit: AuditRecord,
    ) -> Result<i64, StorageError> {
        let mut connection = self.connection();
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !is_empty(&transaction)? {
            return Err(StorageError::Conflict);
        }
        for row in &rows.organizations {
            insert(
                &transaction,
                "INSERT INTO organizations (id, spec, created_at, updated_at) \
                 VALUES (?1, ?2, ?3, ?4)",
                params![row.id, row.spec, row.created_at, row.updated_at],
            )?;
        }
        for row in &rows.teams {
            insert(
                &transaction,
                "INSERT INTO teams (organization_id, id, spec, created_at, updated_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    row.organization_id,
                    row.id,
                    row.spec,
                    row.created_at,
                    row.updated_at
                ],
            )?;
        }
        for row in &rows.keys {
            insert(
                &transaction,
                "INSERT INTO virtual_keys \
                 (id, organization_id, team_id, sha256, spec, created_at, updated_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    row.id,
                    row.organization_id,
                    row.team_id,
                    row.sha256,
                    row.spec,
                    row.created_at,
                    row.updated_at
                ],
            )?;
        }
        for row in &rows.model_aliases {
            insert(
                &transaction,
                "INSERT INTO model_aliases (name, spec, created_at, updated_at) \
                 VALUES (?1, ?2, ?3, ?4)",
                params![row.name, row.spec, row.created_at, row.updated_at],
            )?;
        }
        for row in &rows.pricing {
            insert(
                &transaction,
                "INSERT INTO pricing (id, provider, model, effective_from, spec, created_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    row.id,
                    row.provider,
                    row.model,
                    row.effective_from,
                    row.spec,
                    row.created_at
                ],
            )?;
        }
        let audit_id = audit::insert(&transaction, &audit, None)?;
        transaction.commit()?;
        Ok(audit_id)
    }
}

fn collect<T>(
    transaction: &Transaction<'_>,
    sql: &str,
    map: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>, StorageError> {
    let mut statement = transaction.prepare_cached(sql)?;
    let rows = statement.query_map([], map)?;
    Ok(rows.collect::<Result<_, _>>()?)
}

fn is_empty(connection: &rusqlite::Connection) -> Result<bool, StorageError> {
    let any: Option<i64> = connection
        .query_row(
            "SELECT 1 FROM organizations UNION ALL SELECT 1 FROM teams \
             UNION ALL SELECT 1 FROM virtual_keys UNION ALL SELECT 1 FROM model_aliases \
             UNION ALL SELECT 1 FROM pricing LIMIT 1",
            [],
            |row| row.get(0),
        )
        .optional()?;
    Ok(any.is_none())
}

/// Applies one change; returns the new id of an inserted pricing row.
fn apply_change(
    transaction: &Transaction<'_>,
    change: &Change,
    now: i64,
) -> Result<Option<i64>, StorageError> {
    match change {
        Change::InsertOrganization { id, spec } => insert(
            transaction,
            "INSERT INTO organizations (id, spec, created_at, updated_at) VALUES (?1, ?2, ?3, ?3)",
            params![id, spec, now],
        ),
        Change::UpdateOrganization { id, spec } => update(
            transaction,
            "UPDATE organizations SET spec = ?2, updated_at = ?3 WHERE id = ?1",
            params![id, spec, now],
        ),
        Change::DeleteOrganization { id } => delete(
            transaction,
            "DELETE FROM organizations WHERE id = ?1",
            params![id],
        ),
        Change::InsertTeam {
            organization_id,
            id,
            spec,
        } => insert(
            transaction,
            "INSERT INTO teams (organization_id, id, spec, created_at, updated_at) \
             VALUES (?1, ?2, ?3, ?4, ?4)",
            params![organization_id, id, spec, now],
        ),
        Change::UpdateTeam {
            organization_id,
            id,
            spec,
        } => update(
            transaction,
            "UPDATE teams SET spec = ?3, updated_at = ?4 WHERE organization_id = ?1 AND id = ?2",
            params![organization_id, id, spec, now],
        ),
        Change::DeleteTeam {
            organization_id,
            id,
        } => delete(
            transaction,
            "DELETE FROM teams WHERE organization_id = ?1 AND id = ?2",
            params![organization_id, id],
        ),
        Change::InsertKey {
            id,
            organization_id,
            team_id,
            sha256,
            spec,
        } => insert(
            transaction,
            "INSERT INTO virtual_keys \
             (id, organization_id, team_id, sha256, spec, created_at, updated_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)",
            params![id, organization_id, team_id, sha256, spec, now],
        ),
        Change::UpdateKey { id, spec } => update(
            transaction,
            "UPDATE virtual_keys SET spec = ?2, updated_at = ?3 WHERE id = ?1",
            params![id, spec, now],
        ),
        Change::DeleteKey { id } => delete(
            transaction,
            "DELETE FROM virtual_keys WHERE id = ?1",
            params![id],
        ),
        Change::PutModelAlias { name, spec } => insert(
            transaction,
            "INSERT INTO model_aliases (name, spec, created_at, updated_at) \
             VALUES (?1, ?2, ?3, ?3) \
             ON CONFLICT (name) DO UPDATE SET spec = excluded.spec, updated_at = excluded.updated_at",
            params![name, spec, now],
        ),
        Change::DeleteModelAlias { name } => delete(
            transaction,
            "DELETE FROM model_aliases WHERE name = ?1",
            params![name],
        ),
        Change::InsertPricing {
            provider,
            model,
            effective_from,
            spec,
        } => {
            insert(
                transaction,
                "INSERT INTO pricing (provider, model, effective_from, spec, created_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![provider, model, effective_from, spec, now],
            )?;
            return Ok(Some(transaction.last_insert_rowid()));
        }
        Change::DeletePricing { id } => delete(
            transaction,
            "DELETE FROM pricing WHERE id = ?1",
            params![id],
        ),
    }?;
    Ok(None)
}

fn insert(
    transaction: &Transaction<'_>,
    sql: &str,
    params: impl rusqlite::Params,
) -> Result<(), StorageError> {
    execute(transaction, sql, params, Kind::Insert).map(drop)
}

fn update(
    transaction: &Transaction<'_>,
    sql: &str,
    params: impl rusqlite::Params,
) -> Result<(), StorageError> {
    match execute(transaction, sql, params, Kind::Update)? {
        0 => Err(StorageError::NotFound),
        _ => Ok(()),
    }
}

fn delete(
    transaction: &Transaction<'_>,
    sql: &str,
    params: impl rusqlite::Params,
) -> Result<(), StorageError> {
    match execute(transaction, sql, params, Kind::Delete)? {
        0 => Err(StorageError::NotFound),
        _ => Ok(()),
    }
}

fn execute(
    transaction: &Transaction<'_>,
    sql: &str,
    params: impl rusqlite::Params,
    kind: Kind,
) -> Result<usize, StorageError> {
    let mut statement = transaction.prepare_cached(sql)?;
    statement.execute(params).map_err(|error| {
        match (constraint(&error), kind) {
            (Some(Constraint::Unique), _) => StorageError::Conflict,
            // An insert whose parent is missing.
            (Some(Constraint::ForeignKey), Kind::Insert) => StorageError::NotFound,
            // A restricted delete of a row others reference.
            (Some(Constraint::ForeignKey), Kind::Update | Kind::Delete) => StorageError::Conflict,
            (None, _) if is_check(&error) => StorageError::Invalid,
            (None, _) => StorageError::from(error),
        }
    })
}

fn is_check(error: &rusqlite::Error) -> bool {
    error.sqlite_extended_error_code() == Some(rusqlite::ffi::SQLITE_CONSTRAINT_CHECK)
}
