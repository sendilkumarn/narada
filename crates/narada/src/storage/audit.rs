//! The append-only audit log. Rows record who changed what and which
//! fields, never values, key material, or hashes.

use rusqlite::{Transaction, params};

use super::{Storage, StorageError};

/// The most audit events one page returns.
pub(crate) const MAX_PAGE: u32 = 500;

/// An audit row to append with a change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AuditRecord {
    /// Milliseconds since the epoch; also the changed rows' timestamps.
    pub(crate) timestamp_ms: i64,
    /// The admin key id, or `cli` for imports.
    pub(crate) actor: String,
    /// Such as `organization.create`.
    pub(crate) action: String,
    /// Such as `organization`.
    pub(crate) target_type: String,
    /// The target's id. `None` means the id of the last pricing row the same
    /// change inserted (known only once it is inserted).
    pub(crate) target_id: Option<String>,
    /// Names of the changed fields.
    pub(crate) fields: Vec<String>,
}

/// A stored audit row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AuditEvent {
    pub(crate) id: i64,
    pub(crate) timestamp_ms: i64,
    pub(crate) actor: String,
    pub(crate) action: String,
    pub(crate) target_type: String,
    pub(crate) target_id: String,
    pub(crate) fields: Vec<String>,
}

impl Storage {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{catalog::Change, testing::TempDir};

    fn record(index: i64) -> AuditRecord {
        AuditRecord {
            timestamp_ms: index * 10,
            actor: "ops".to_owned(),
            action: "model.put".to_owned(),
            target_type: "model".to_owned(),
            target_id: Some(format!("m{index}")),
            fields: vec!["deployments".to_owned(), "fallbacks".to_owned()],
        }
    }

    #[test]
    fn pages_are_newest_first_and_bounded() {
        let dir = TempDir::new();
        let storage = dir.open();
        for index in 1..=5 {
            storage
                .apply(
                    vec![Change::PutModelAlias {
                        name: format!("m{index}"),
                        spec: "{}".to_owned(),
                    }],
                    record(index),
                )
                .unwrap();
        }

        let page = storage.audit_page(2, None).unwrap();
        let ids: Vec<_> = page.iter().map(|event| event.id).collect();
        assert_eq!(ids, [5, 4]);
        assert_eq!(
            page[0],
            AuditEvent {
                id: 5,
                timestamp_ms: 50,
                actor: "ops".to_owned(),
                action: "model.put".to_owned(),
                target_type: "model".to_owned(),
                target_id: "m5".to_owned(),
                fields: vec!["deployments".to_owned(), "fallbacks".to_owned()],
            }
        );
        let ids: Vec<_> = storage
            .audit_page(2, Some(4))
            .unwrap()
            .iter()
            .map(|event| event.id)
            .collect();
        assert_eq!(ids, [3, 2]);
        assert_eq!(storage.audit_page(500, Some(1)).unwrap(), []);

        for limit in [0, 501] {
            assert!(matches!(
                storage.audit_page(limit, None),
                Err(StorageError::Invalid)
            ));
        }
    }
}
