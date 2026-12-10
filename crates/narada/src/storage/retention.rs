//! Usage retention: deletes old usage events in bounded batches, once at
//! startup and then hourly.

use std::time::{Duration, SystemTime};

use rusqlite::params;
use tokio::{sync::oneshot, task::JoinHandle, time::MissedTickBehavior};

use super::{Storage, StorageError, millis};

/// Time between retention passes.
const INTERVAL: Duration = Duration::from_secs(60 * 60);
/// Events deleted per statement by the retention task, so that each write
/// holds the database lock only briefly.
pub(crate) const BATCH: usize = 1_000;

/// Owns the retention task. Dropping it stops the task.
pub(crate) struct RetentionTask {
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl Storage {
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

    /// Spawns a task that deletes usage events older than `retention` now
    /// and then every hour, until [`RetentionTask::stop`] or drop. Must be
    /// called within a Tokio runtime.
    pub(crate) fn spawn_retention(&self, retention: Duration) -> RetentionTask {
        let (stop, mut stopped) = oneshot::channel();
        let storage = self.clone();
        let task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(INTERVAL);
            interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stopped => return,
                    // The first tick completes immediately: prune at startup.
                    _ = interval.tick() => {}
                }
                let cutoff = SystemTime::now()
                    .checked_sub(retention)
                    .map_or(i64::MIN, millis);
                match storage
                    .run(move |storage| storage.prune_usage(cutoff, BATCH))
                    .await
                {
                    Ok(0) => {}
                    Ok(deleted) => tracing::info!(deleted, "Usage events pruned"),
                    Err(error) => tracing::warn!(
                        error = %error,
                        code = error.sqlite_code(),
                        "Usage retention failed",
                    ),
                }
            }
        });
        RetentionTask {
            stop: Some(stop),
            task,
        }
    }
}

impl RetentionTask {
    /// Stops the task, waiting for a pass in progress to finish its batch.
    pub(crate) async fn stop(mut self) {
        if let Some(stop) = self.stop.take() {
            stop.send(()).ok();
        }
        (&mut self.task).await.ok();
    }
}

impl Drop for RetentionTask {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{testing::TempDir, usage::tests::event};

    fn timestamps(storage: &Storage) -> Vec<i64> {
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
        let storage = dir.open();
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

    #[tokio::test(start_paused = true)]
    async fn the_task_prunes_at_startup_and_hourly_until_stopped() {
        let dir = TempDir::new();
        let storage = dir.open();
        let now = u64::try_from(millis(SystemTime::now())).unwrap();
        let day = 86_400_000;
        storage
            .insert_usage(&[event(1, 1, now - 3 * day), event(2, 1, now)])
            .unwrap();

        let task = storage.spawn_retention(Duration::from_secs(2 * 86_400));
        // Paused time auto-advances only while every task is idle, so wait
        // for the blocking prune by polling the database.
        while timestamps(&storage).len() != 1 {
            tokio::task::yield_now().await;
        }
        // Wall-clock time drives the cutoff; a new old event goes at the next
        // hourly pass.
        storage.insert_usage(&[event(3, 1, now - 3 * day)]).unwrap();
        tokio::time::sleep(INTERVAL).await;
        while timestamps(&storage).len() != 1 {
            tokio::task::yield_now().await;
        }
        task.stop().await;

        // After stopping, nothing is pruned.
        storage.insert_usage(&[event(4, 1, now - 3 * day)]).unwrap();
        tokio::time::sleep(2 * INTERVAL).await;
        assert_eq!(timestamps(&storage).len(), 2);
    }
}
