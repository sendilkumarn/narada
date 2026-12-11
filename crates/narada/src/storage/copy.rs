//! `narada db copy --from-sqlite`: copies a SQLite database's catalog,
//! usage events, and audit events into an empty PostgreSQL database in one
//! transaction.
//!
//! Usage and audit rows are read from SQLite in pages and inserted as they
//! are read, so memory stays bounded by one page. Catalog rows keep their
//! timestamps, pricing ids, and audit ids; the id counters continue after
//! the copied ids (pricing also after SQLite's `AUTOINCREMENT` sequence, so
//! deleted ids are never reused).

use super::{
    Storage, StorageError,
    observe::Operation,
    postgres::{
        Postgres,
        catalog::{bump_version, insert_rows, is_empty, lock_version, raise_counter},
        queries::insert_records,
    },
    sqlite::Sqlite,
};

/// Rows read from SQLite per page.
const PAGE: usize = 1_000;

/// What a copy wrote.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Copied {
    pub(crate) organizations: usize,
    pub(crate) teams: usize,
    pub(crate) keys: usize,
    pub(crate) model_aliases: usize,
    pub(crate) pricing: usize,
    pub(crate) usage_events: usize,
    pub(crate) audit_events: usize,
}

/// Copies `source` into `target`. SQLite reads block briefly; this runs in
/// the CLI only.
///
/// # Errors
/// [`StorageError::Conflict`] if the target has catalog, usage, or audit
/// rows (nothing is written), or a database error (nothing is written).
pub(crate) async fn copy_from_sqlite(
    source: &Sqlite,
    target: &Storage,
) -> Result<Copied, StorageError> {
    let Some(postgres) = target.postgres() else {
        return Err(StorageError::Invalid);
    };
    let result = copy(source, postgres).await;
    if let Err(error) = &result {
        target.report(Operation::Copy, error);
    }
    result
}

async fn copy(source: &Sqlite, target: &Postgres) -> Result<Copied, StorageError> {
    let catalog = source.load_catalog()?;
    let mut client = target.client().await?;
    let transaction = client.transaction().await?;
    lock_version(&transaction).await?;
    let has_events: bool = transaction
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM usage_events) OR EXISTS (SELECT 1 FROM audit_events)",
            &[],
        )
        .await?
        .get(0);
    if has_events || !is_empty(&*transaction).await? {
        return Err(StorageError::Conflict);
    }
    insert_rows(&transaction, &catalog).await?;
    raise_counter(&transaction, "pricing", source.sequence("pricing")?).await?;
    let mut copied = Copied {
        organizations: catalog.organizations.len(),
        teams: catalog.teams.len(),
        keys: catalog.keys.len(),
        model_aliases: catalog.model_aliases.len(),
        pricing: catalog.pricing.len(),
        ..Copied::default()
    };

    let mut after = 0;
    loop {
        let page = source.usage_page(after, PAGE)?;
        let Some(&(last, _)) = page.last() else {
            break;
        };
        after = last;
        let records: Vec<_> = page.into_iter().map(|(_, record)| record).collect();
        copied.usage_events += insert_records(&*transaction, &records).await?;
    }

    let mut after = 0;
    loop {
        let page = source.audit_after(after, PAGE)?;
        let Some(last) = page.last().map(|event| event.id) else {
            break;
        };
        after = last;
        for event in &page {
            let fields =
                serde_json::to_string(&event.fields).map_err(|_| StorageError::InvalidData)?;
            transaction
                .execute(
                    "INSERT INTO audit_events \
                     (id, \"timestamp\", actor, action, target_type, target_id, fields) \
                     VALUES ($1, $2, $3, $4, $5, $6, ($7::text)::jsonb)",
                    &[
                        &event.id,
                        &event.timestamp_ms,
                        &event.actor,
                        &event.action,
                        &event.target_type,
                        &event.target_id,
                        &fields,
                    ],
                )
                .await?;
        }
        copied.audit_events += page.len();
    }
    raise_counter(
        &transaction,
        "audit_events",
        source.sequence("audit_events")?,
    )
    .await?;
    bump_version(&transaction).await?;
    transaction.commit().await?;
    Ok(copied)
}
