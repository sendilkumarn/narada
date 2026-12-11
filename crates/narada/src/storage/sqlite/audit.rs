//! SQLite audit rows. See [`crate::storage::audit`].

use rusqlite::{Transaction, params};

use super::Sqlite;
use crate::storage::{
    StorageError,
    audit::{AuditEvent, AuditRecord, MAX_PAGE},
};

impl Sqlite {
    /// Audit events newest first: at most `limit` (1–500) with ids below
    /// `before`, if given. Blocking.
    ///
    /// # Errors
    /// [`StorageError::Invalid`] for a limit outside 1–500,
    /// [`StorageError::InvalidData`] for an unreadable stored row, or a
    /// database error.
    pub(crate) fn audit_page(
        &self,
        limit: u32,
        before: Option<i64>,
    ) -> Result<Vec<AuditEvent>, StorageError> {
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(StorageError::Invalid);
        }
        let connection = self.connection();
        let mut statement = connection.prepare_cached(
            "SELECT id, timestamp, actor, action, target_type, target_id, fields \
             FROM audit_events WHERE id < ?1 ORDER BY id DESC LIMIT ?2",
        )?;
        let rows = statement.query_map(params![before.unwrap_or(i64::MAX), limit], |row| {
            Ok((
                AuditEvent {
                    id: row.get(0)?,
                    timestamp_ms: row.get(1)?,
                    actor: row.get(2)?,
                    action: row.get(3)?,
                    target_type: row.get(4)?,
                    target_id: row.get(5)?,
                    fields: Vec::new(),
                },
                row.get::<_, String>(6)?,
            ))
        })?;
        rows.map(|row| {
            let (mut event, fields) = row?;
            event.fields = serde_json::from_str(&fields).map_err(|_| StorageError::InvalidData)?;
            Ok(event)
        })
        .collect()
    }

    /// Up to `limit` audit events with ids above `after`, oldest first, for
    /// `narada db copy`. Blocking.
    ///
    /// # Errors
    /// [`StorageError::InvalidData`] for an unreadable stored row, or a
    /// database error.
    pub(crate) fn audit_after(
        &self,
        after: i64,
        limit: usize,
    ) -> Result<Vec<AuditEvent>, StorageError> {
        let limit = i64::try_from(limit).map_err(|_| StorageError::Invalid)?;
        let connection = self.connection();
        let mut statement = connection.prepare_cached(
            "SELECT id, timestamp, actor, action, target_type, target_id, fields \
             FROM audit_events WHERE id > ?1 ORDER BY id LIMIT ?2",
        )?;
        let rows = statement.query_map(params![after, limit], |row| {
            Ok((
                AuditEvent {
                    id: row.get(0)?,
                    timestamp_ms: row.get(1)?,
                    actor: row.get(2)?,
                    action: row.get(3)?,
                    target_type: row.get(4)?,
                    target_id: row.get(5)?,
                    fields: Vec::new(),
                },
                row.get::<_, String>(6)?,
            ))
        })?;
        rows.map(|row| {
            let (mut event, fields) = row?;
            event.fields = serde_json::from_str(&fields).map_err(|_| StorageError::InvalidData)?;
            Ok(event)
        })
        .collect()
    }

    /// The `AUTOINCREMENT` sequence of `table`: the largest id it ever
    /// assigned (0 if none). Blocking.
    ///
    /// # Errors
    /// A database error.
    pub(crate) fn sequence(&self, table: &str) -> Result<i64, StorageError> {
        let value: Option<i64> = self.connection().query_row(
            "SELECT max(seq) FROM sqlite_sequence WHERE name = ?1",
            [table],
            |row| row.get(0),
        )?;
        Ok(value.unwrap_or(0))
    }
}

/// Appends `record` in `transaction` and returns its id. `pricing_id` is the
/// last pricing row the change inserted, for a record without a target id.
pub(super) fn insert(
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
    transaction
        .prepare_cached(
            "INSERT INTO audit_events (timestamp, actor, action, target_type, target_id, fields) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )?
        .execute(params![
            record.timestamp_ms,
            record.actor,
            record.action,
            record.target_type,
            target_id,
            fields
        ])?;
    Ok(transaction.last_insert_rowid())
}
