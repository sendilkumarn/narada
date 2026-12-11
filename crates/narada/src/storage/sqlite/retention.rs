//! SQLite usage retention. The task lives in [`crate::storage::retention`].

use rusqlite::params;

use super::Sqlite;
use crate::storage::StorageError;

impl Sqlite {
    /// Deletes usage events with `timestamp < before_ms`, at most
    /// `batch_size` per statement, and returns how many were deleted.
    /// The connection is released between batches. Blocking.
    ///
    /// # Errors
    /// [`StorageError::Invalid`] for a zero batch size, or a database error
    /// (earlier batches stay deleted).
    pub(crate) fn prune_usage(
        &self,
        before_ms: i64,
        batch_size: usize,
    ) -> Result<usize, StorageError> {
        let limit = i64::try_from(batch_size).map_err(|_| StorageError::Invalid)?;
        if limit == 0 {
            return Err(StorageError::Invalid);
        }
        let mut total = 0;
        loop {
            let deleted = self
                .connection()
                .prepare_cached(
                    "DELETE FROM usage_events WHERE id IN \
                     (SELECT id FROM usage_events WHERE timestamp < ?1 LIMIT ?2)",
                )?
                .execute(params![before_ms, limit])?;
            total += deleted;
            if deleted < batch_size {
                return Ok(total);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{testing::TempDir, usage::tests::event};

    fn timestamps(storage: &Sqlite) -> Vec<i64> {
        storage
            .connection()
            .prepare("SELECT timestamp FROM usage_events ORDER BY timestamp")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    #[test]
    fn pruning_deletes_old_events_in_batches() {
        let dir = TempDir::new();
        let storage = dir.sqlite();
        let events: Vec<_> = (0..10)
            .map(|index| event(index, 1, index as u64 * 10))
            .collect();
        storage.insert_usage(&events).unwrap();

        // 7 events are older than 70: two full batches of 3, then one of 1.
        assert_eq!(storage.prune_usage(70, 3).unwrap(), 7);
        assert_eq!(timestamps(&storage), [70, 80, 90]);
        assert_eq!(storage.prune_usage(70, 3).unwrap(), 0);
        // An exact multiple of the batch size ends with an empty batch.
        assert_eq!(storage.prune_usage(90, 2).unwrap(), 2);
        assert_eq!(timestamps(&storage), [90]);
        assert!(matches!(
            storage.prune_usage(100, 0),
            Err(StorageError::Invalid)
        ));
    }
}
