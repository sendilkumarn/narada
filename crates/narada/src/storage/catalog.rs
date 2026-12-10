//! Catalog rows: organizations, teams, virtual keys, model aliases, and
//! pricing, each with an opaque JSON `spec` that the control plane writes
//! and validates.
//!
//! Timestamps: storage sets `created_at` and `updated_at` from the
//! [`AuditRecord`]'s timestamp, so every row a change touches and its audit
//! row share one time. [`Storage::import`] instead keeps the timestamps of
//! the rows it is given.

use rusqlite::{OptionalExtension, Transaction, TransactionBehavior, params};

use super::{
    Storage, StorageError,
    audit::{self, AuditRecord},
    error::{Constraint, constraint},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OrganizationRow {
    pub(crate) id: String,
    pub(crate) spec: String,
    pub(crate) created_at: i64,
    pub(crate) updated_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TeamRow {
    pub(crate) organization_id: String,
    pub(crate) id: String,
    pub(crate) spec: String,
    pub(crate) created_at: i64,
    pub(crate) updated_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeyRow {
    pub(crate) id: String,
    pub(crate) organization_id: String,
    pub(crate) team_id: String,
    /// Lowercase hex SHA-256 of the key; unique and immutable.
    pub(crate) sha256: String,
    pub(crate) spec: String,
    pub(crate) created_at: i64,
    pub(crate) updated_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ModelAliasRow {
    pub(crate) name: String,
    pub(crate) spec: String,
    pub(crate) created_at: i64,
    pub(crate) updated_at: i64,
}

/// A price entry. Immutable: replaced by adding a newer `effective_from`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PricingRow {
    pub(crate) id: i64,
    pub(crate) provider: String,
    /// The model or prefix pattern.
    pub(crate) model: String,
    pub(crate) effective_from: i64,
    pub(crate) spec: String,
    pub(crate) created_at: i64,
}

/// Every catalog row, each list ordered by id (teams by organization, then
/// id; aliases by name).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct CatalogRows {
    pub(crate) organizations: Vec<OrganizationRow>,
    pub(crate) teams: Vec<TeamRow>,
    pub(crate) keys: Vec<KeyRow>,
    pub(crate) model_aliases: Vec<ModelAliasRow>,
    pub(crate) pricing: Vec<PricingRow>,
}

/// One catalog change. Ids, parents, and key hashes are immutable, so
/// updates replace only the spec (and set `updated_at`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Change {
    InsertOrganization {
        id: String,
        spec: String,
    },
    UpdateOrganization {
        id: String,
        spec: String,
    },
    DeleteOrganization {
        id: String,
    },
    InsertTeam {
        organization_id: String,
        id: String,
        spec: String,
    },
    UpdateTeam {
        organization_id: String,
        id: String,
        spec: String,
    },
    DeleteTeam {
        organization_id: String,
        id: String,
    },
    InsertKey {
        id: String,
        organization_id: String,
        team_id: String,
        sha256: String,
        spec: String,
    },
    UpdateKey {
        id: String,
        spec: String,
    },
    DeleteKey {
        id: String,
    },
    /// Creates the alias, or replaces its spec keeping `created_at`.
    PutModelAlias {
        name: String,
        spec: String,
    },
    DeleteModelAlias {
        name: String,
    },
    /// Its new id is returned in [`Applied::pricing_ids`].
    InsertPricing {
        provider: String,
        model: String,
        effective_from: i64,
        spec: String,
    },
    DeletePricing {
        id: i64,
    },
}

/// What [`Storage::apply`] assigned.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Applied {
    /// Ids of the pricing rows inserted, in change order.
    pub(crate) pricing_ids: Vec<i64>,
    /// The audit row's id.
    pub(crate) audit_id: i64,
}

/// The kind of statement, which decides how a constraint failure maps.
#[derive(Clone, Copy)]
enum Kind {
    Insert,
    Update,
    Delete,
}

impl Storage {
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
        })
    }

    /// Copies `rows` into an empty catalog and appends `audit`, in one
    /// transaction. Rows keep their own timestamps and pricing ids. Blocking.
    ///
    /// # Errors
    /// [`StorageError::Conflict`] if the catalog already has rows or `rows`
    /// contains duplicates, [`StorageError::NotFound`] for a row whose parent
    /// is missing, or the errors of [`Storage::apply`].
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{
        audit::AuditEvent,
        testing::{TempDir, error_chain},
    };

    const VALUE_SENTINEL: &str = "value-sentinel";

    fn audit(action: &str, target_type: &str, target_id: Option<&str>) -> AuditRecord {
        AuditRecord {
            timestamp_ms: 1_000,
            actor: "admin".to_owned(),
            action: action.to_owned(),
            target_type: target_type.to_owned(),
            target_id: target_id.map(str::to_owned),
            fields: vec!["limits".to_owned()],
        }
    }

    fn at(timestamp_ms: i64, mut record: AuditRecord) -> AuditRecord {
        record.timestamp_ms = timestamp_ms;
        record
    }

    fn org(id: &str) -> Change {
        Change::InsertOrganization {
            id: id.to_owned(),
            spec: format!(r#"{{"id":"{id}"}}"#),
        }
    }

    fn team(organization_id: &str, id: &str) -> Change {
        Change::InsertTeam {
            organization_id: organization_id.to_owned(),
            id: id.to_owned(),
            spec: "{}".to_owned(),
        }
    }

    fn key(id: &str, sha256: &str) -> Change {
        Change::InsertKey {
            id: id.to_owned(),
            organization_id: "acme".to_owned(),
            team_id: "search".to_owned(),
            sha256: sha256.to_owned(),
            spec: "{}".to_owned(),
        }
    }

    fn audit_rows(storage: &Storage) -> Vec<AuditEvent> {
        storage.audit_page(500, None).unwrap()
    }

    /// An organization `acme` with team `search` and key `k1`.
    fn seeded(dir: &TempDir) -> Storage {
        let storage = dir.open();
        storage
            .apply(
                vec![org("acme"), team("acme", "search"), key("k1", "aa")],
                audit("catalog.seed", "organization", Some("acme")),
            )
            .unwrap();
        storage
    }

    #[test]
    fn catalog_round_trips_with_timestamps() {
        let dir = TempDir::new();
        let storage = dir.open();
        assert!(storage.catalog_is_empty().unwrap());

        let applied = storage
            .apply(
                vec![
                    org("zeta"),
                    org("acme"),
                    team("acme", "search"),
                    key("k1", "aa"),
                    Change::PutModelAlias {
                        name: "fast".to_owned(),
                        spec: "{}".to_owned(),
                    },
                    Change::InsertPricing {
                        provider: "openai".to_owned(),
                        model: "gpt-*".to_owned(),
                        effective_from: 5,
                        spec: "{}".to_owned(),
                    },
                ],
                audit("catalog.import", "catalog", Some("catalog")),
            )
            .unwrap();
        assert_eq!(applied.pricing_ids, [1]);
        assert!(!storage.catalog_is_empty().unwrap());

        storage
            .apply(
                vec![Change::UpdateOrganization {
                    id: "acme".to_owned(),
                    spec: r#"{"id":"acme","limits":{}}"#.to_owned(),
                }],
                at(
                    2_000,
                    audit("organization.update", "organization", Some("acme")),
                ),
            )
            .unwrap();
        storage
            .apply(
                vec![Change::PutModelAlias {
                    name: "fast".to_owned(),
                    spec: r#"{"deployments":[]}"#.to_owned(),
                }],
                at(3_000, audit("model.put", "model", Some("fast"))),
            )
            .unwrap();

        let rows = storage.load_catalog().unwrap();
        let ids: Vec<_> = rows.organizations.iter().map(|row| &*row.id).collect();
        assert_eq!(ids, ["acme", "zeta"]);
        assert_eq!(
            rows.organizations[0],
            OrganizationRow {
                id: "acme".to_owned(),
                spec: r#"{"id":"acme","limits":{}}"#.to_owned(),
                created_at: 1_000,
                updated_at: 2_000,
            }
        );
        assert_eq!(rows.teams.len(), 1);
        assert_eq!(rows.keys[0].sha256, "aa");
        assert_eq!(
            rows.model_aliases[0],
            ModelAliasRow {
                name: "fast".to_owned(),
                spec: r#"{"deployments":[]}"#.to_owned(),
                created_at: 1_000,
                updated_at: 3_000,
            }
        );
        assert_eq!(
            rows.pricing[0],
            PricingRow {
                id: 1,
                provider: "openai".to_owned(),
                model: "gpt-*".to_owned(),
                effective_from: 5,
                spec: "{}".to_owned(),
                created_at: 1_000,
            }
        );
    }

    #[test]
    fn duplicates_conflict() {
        let dir = TempDir::new();
        let storage = seeded(&dir);
        let record = || audit("x.create", "x", Some("x"));
        for change in [
            org("acme"),
            team("acme", "search"),
            key("k1", "bb"),
            key("k2", "aa"),
        ] {
            assert!(matches!(
                storage.apply(vec![change], record()),
                Err(StorageError::Conflict)
            ));
        }
        let pricing = || Change::InsertPricing {
            provider: "openai".to_owned(),
            model: "gpt".to_owned(),
            effective_from: 1,
            spec: "{}".to_owned(),
        };
        storage.apply(vec![pricing()], record()).unwrap();
        assert!(matches!(
            storage.apply(vec![pricing()], record()),
            Err(StorageError::Conflict)
        ));
        // The same team id under another organization is fine.
        storage
            .apply(vec![org("beta"), team("beta", "search")], record())
            .unwrap();
    }

    #[test]
    fn missing_rows_and_parents_are_not_found() {
        let dir = TempDir::new();
        let storage = seeded(&dir);
        let missing = [
            Change::UpdateOrganization {
                id: "none".to_owned(),
                spec: "{}".to_owned(),
            },
            Change::DeleteOrganization {
                id: "none".to_owned(),
            },
            Change::UpdateTeam {
                organization_id: "acme".to_owned(),
                id: "none".to_owned(),
                spec: "{}".to_owned(),
            },
            Change::DeleteTeam {
                organization_id: "none".to_owned(),
                id: "search".to_owned(),
            },
            Change::UpdateKey {
                id: "none".to_owned(),
                spec: "{}".to_owned(),
            },
            Change::DeleteKey {
                id: "none".to_owned(),
            },
            Change::DeleteModelAlias {
                name: "none".to_owned(),
            },
            Change::DeletePricing { id: 7 },
            team("none", "search"),
            Change::InsertKey {
                id: "k9".to_owned(),
                organization_id: "acme".to_owned(),
                team_id: "none".to_owned(),
                sha256: "cc".to_owned(),
                spec: "{}".to_owned(),
            },
        ];
        for change in missing {
            assert!(
                matches!(
                    storage.apply(vec![change.clone()], audit("x", "x", Some("x"))),
                    Err(StorageError::NotFound)
                ),
                "{change:?}"
            );
        }
    }

    #[test]
    fn deleting_referenced_organizations_and_teams_conflicts() {
        let dir = TempDir::new();
        let storage = seeded(&dir);
        let record = || audit("x.delete", "x", Some("x"));
        let delete_org = || Change::DeleteOrganization {
            id: "acme".to_owned(),
        };
        let delete_team = || Change::DeleteTeam {
            organization_id: "acme".to_owned(),
            id: "search".to_owned(),
        };
        assert!(matches!(
            storage.apply(vec![delete_org()], record()),
            Err(StorageError::Conflict)
        ));
        assert!(matches!(
            storage.apply(vec![delete_team()], record()),
            Err(StorageError::Conflict)
        ));

        // Children first, in one transaction, succeeds.
        storage
            .apply(
                vec![
                    Change::DeleteKey {
                        id: "k1".to_owned(),
                    },
                    delete_team(),
                    delete_org(),
                ],
                record(),
            )
            .unwrap();
        assert!(storage.catalog_is_empty().unwrap());
    }

    #[test]
    fn a_failed_change_writes_nothing_and_no_audit_row() {
        let dir = TempDir::new();
        let storage = seeded(&dir);
        assert_eq!(audit_rows(&storage).len(), 1);

        let error = storage
            .apply(
                vec![org("beta"), org("acme")],
                audit("organization.create", "organization", Some("beta")),
            )
            .unwrap_err();
        assert!(matches!(error, StorageError::Conflict));
        assert_eq!(audit_rows(&storage).len(), 1);
        assert_eq!(storage.load_catalog().unwrap().organizations.len(), 1);

        // Invalid JSON specs are rejected as invalid, also atomically.
        let error = storage
            .apply(
                vec![Change::InsertOrganization {
                    id: "gamma".to_owned(),
                    spec: "not json".to_owned(),
                }],
                audit("organization.create", "organization", Some("gamma")),
            )
            .unwrap_err();
        assert!(matches!(error, StorageError::Invalid));
        assert_eq!(audit_rows(&storage).len(), 1);
    }

    #[test]
    fn pricing_audit_rows_default_to_the_inserted_id() {
        let dir = TempDir::new();
        let storage = dir.open();
        let applied = storage
            .apply(
                vec![Change::InsertPricing {
                    provider: "openai".to_owned(),
                    model: "gpt".to_owned(),
                    effective_from: 1,
                    spec: "{}".to_owned(),
                }],
                audit("pricing.create", "pricing", None),
            )
            .unwrap();
        let rows = audit_rows(&storage);
        assert_eq!(rows[0].id, applied.audit_id);
        assert_eq!(rows[0].target_id, applied.pricing_ids[0].to_string());

        // Without a pricing insert, a target id is required.
        let error = storage
            .apply(
                vec![org("acme")],
                audit("organization.create", "organization", None),
            )
            .unwrap_err();
        assert!(matches!(error, StorageError::Invalid));
        assert!(storage.load_catalog().unwrap().organizations.is_empty());
    }

    #[test]
    fn import_fills_an_empty_catalog_once() {
        let dir = TempDir::new();
        let storage = dir.open();
        let rows = CatalogRows {
            organizations: vec![OrganizationRow {
                id: "acme".to_owned(),
                spec: "{}".to_owned(),
                created_at: 10,
                updated_at: 11,
            }],
            teams: vec![TeamRow {
                organization_id: "acme".to_owned(),
                id: "search".to_owned(),
                spec: "{}".to_owned(),
                created_at: 10,
                updated_at: 10,
            }],
            keys: vec![KeyRow {
                id: "k1".to_owned(),
                organization_id: "acme".to_owned(),
                team_id: "search".to_owned(),
                sha256: "aa".to_owned(),
                spec: "{}".to_owned(),
                created_at: 10,
                updated_at: 10,
            }],
            model_aliases: vec![ModelAliasRow {
                name: "fast".to_owned(),
                spec: "{}".to_owned(),
                created_at: 10,
                updated_at: 10,
            }],
            pricing: vec![PricingRow {
                id: 4,
                provider: "openai".to_owned(),
                model: "gpt".to_owned(),
                effective_from: 3,
                spec: "{}".to_owned(),
                created_at: 10,
            }],
        };
        let record = || AuditRecord {
            fields: Vec::new(),
            ..audit("catalog.import", "catalog", Some("catalog"))
        };
        storage.import(rows.clone(), record()).unwrap();
        assert_eq!(storage.load_catalog().unwrap(), rows);

        let error = storage.import(rows, record()).unwrap_err();
        assert!(matches!(error, StorageError::Conflict));
        assert_eq!(audit_rows(&storage).len(), 1);

        // A later pricing insert continues after the imported id.
        let applied = storage
            .apply(
                vec![Change::InsertPricing {
                    provider: "openai".to_owned(),
                    model: "gpt".to_owned(),
                    effective_from: 4,
                    spec: "{}".to_owned(),
                }],
                audit("pricing.create", "pricing", None),
            )
            .unwrap();
        assert_eq!(applied.pricing_ids, [5]);
    }

    #[test]
    fn import_refuses_any_existing_row() {
        let dir = TempDir::new();
        let storage = dir.open();
        storage
            .apply(
                vec![Change::PutModelAlias {
                    name: "fast".to_owned(),
                    spec: "{}".to_owned(),
                }],
                audit("model.put", "model", Some("fast")),
            )
            .unwrap();
        let error = storage
            .import(
                CatalogRows::default(),
                audit("catalog.import", "catalog", Some("catalog")),
            )
            .unwrap_err();
        assert!(matches!(error, StorageError::Conflict));
    }

    #[test]
    fn errors_never_contain_values() {
        let dir = TempDir::new();
        let storage = seeded(&dir);
        let errors = [
            storage.apply(vec![org("acme")], audit("x", "x", Some(VALUE_SENTINEL))),
            storage.apply(
                vec![Change::InsertOrganization {
                    id: VALUE_SENTINEL.to_owned(),
                    spec: VALUE_SENTINEL.to_owned(),
                }],
                audit("x", "x", Some("x")),
            ),
            storage.apply(
                vec![Change::DeleteKey {
                    id: VALUE_SENTINEL.to_owned(),
                }],
                audit("x", "x", Some("x")),
            ),
            storage.apply(vec![key(VALUE_SENTINEL, "aa")], audit("x", "x", Some("x"))),
        ];
        for result in errors {
            let error = result.unwrap_err();
            let text = error_chain(&error);
            assert!(!text.contains(VALUE_SENTINEL), "{text}");
            assert!(!text.contains("aa"), "{text}");
        }
    }
}
