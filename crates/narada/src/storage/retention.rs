//! Usage retention: deletes old usage events in bounded batches, once at
//! startup and then hourly. With PostgreSQL, one node prunes at a time
//! (`pg_try_advisory_lock`); the others skip the pass.

use std::time::{Duration, SystemTime};

use tokio::{sync::oneshot, task::JoinHandle, time::MissedTickBehavior};

use super::{Storage, millis};

/// Time between retention passes.
const INTERVAL: Duration = Duration::from_secs(60 * 60);
/// Events deleted per statement by the retention task, so that each write
/// holds locks only briefly.
pub(crate) const BATCH: usize = 1_000;

/// Owns the retention task. Dropping it stops the task.
pub(crate) struct RetentionTask {
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl Storage {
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
                match storage.prune_usage(cutoff, BATCH).await {
                    Ok(0) => {}
                    Ok(deleted) => tracing::info!(deleted, "Usage events pruned"),
                    Err(error) => tracing::warn!(
                        error = %error,
                        code = error.sqlite_code(),
                        sqlstate = error.sqlstate(),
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

    // Paused time and real sockets do not mix (pool timeouts would fire at
    // once), so this runs on SQLite; the PostgreSQL pass is tested in
    // `postgres::tests`.
    #[tokio::test(start_paused = true)]
    async fn the_task_prunes_at_startup_and_hourly_until_stopped() {
        {
            let dir = TempDir::new();
            let storage = dir.open();
            let now = u64::try_from(millis(SystemTime::now())).unwrap();
            let day = 86_400_000;
            storage
                .insert_usage(&[event(1, 1, now - 3 * day), event(2, 1, now)])
                .await
                .unwrap();

            let task = storage.spawn_retention(Duration::from_secs(2 * 86_400));
            // Paused time auto-advances only while every task is idle, so wait
            // for the prune by polling the database.
            while storage.usage_count().await != 1 {
                tokio::task::yield_now().await;
            }
            // Wall-clock time drives the cutoff; a new old event goes at the
            // next hourly pass.
            storage
                .insert_usage(&[event(3, 1, now - 3 * day)])
                .await
                .unwrap();
            tokio::time::sleep(INTERVAL).await;
            while storage.usage_count().await != 1 {
                tokio::task::yield_now().await;
            }
            task.stop().await;

            // After stopping, nothing is pruned.
            storage
                .insert_usage(&[event(4, 1, now - 3 * day)])
                .await
                .unwrap();
            tokio::time::sleep(2 * INTERVAL).await;
            assert_eq!(storage.usage_count().await, 2);
        }
    }
}
