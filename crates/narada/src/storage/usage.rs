//! Persisted usage events: a non-blocking recorder and a batching writer
//! shared by both backends.
//!
//! [`DatabaseRecorder::record`] runs on request paths and only offers the
//! event to a bounded queue. One writer task drains the queue and inserts
//! each batch in one transaction. With SQLite the batch runs on Tokio's
//! blocking pool on a connection of its own (see `sqlite::usage`); with
//! PostgreSQL it is one statement on a pooled connection, bounded by the
//! pool's wait timeout and the session's statement timeout. This mirrors
//! the usage file writer (`metering::sink`): shutdown stops the writer by a
//! deadline with `timeout_at`.

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use rusqlite::Connection;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

use super::{Backend, Storage, StorageError, millis, observe::Operation, postgres::Postgres};
use crate::{
    metering::{event::UsageEvent, sink::UsageRecorder},
    observability::metrics::{Metrics, UsageSinkKind},
};

/// Events the writer takes from the queue per transaction.
const BATCH: usize = 256;
/// Minimum time between `"Usage events dropped"` warnings.
const DROP_WARNING_INTERVAL: Duration = Duration::from_secs(60);

/// One stored usage event, with owned values: what PostgreSQL inserts and
/// what `narada db copy` reads from SQLite.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UsageRecord {
    pub(crate) attempt_id: String,
    pub(crate) request_id: String,
    pub(crate) attempt: i64,
    pub(crate) timestamp: i64,
    pub(crate) key_id: String,
    pub(crate) organization_id: Option<String>,
    pub(crate) team_id: Option<String>,
    pub(crate) route: String,
    pub(crate) provider: String,
    pub(crate) mode: String,
    pub(crate) alias: Option<String>,
    pub(crate) deployment_model: Option<String>,
    pub(crate) model: Option<String>,
    pub(crate) status: i64,
    pub(crate) stream: bool,
    pub(crate) outcome: String,
    pub(crate) input_tokens: Option<i64>,
    pub(crate) output_tokens: Option<i64>,
    pub(crate) cache_read_tokens: Option<i64>,
    pub(crate) cache_write_tokens: Option<i64>,
    pub(crate) cost_picodollars: Option<i64>,
    pub(crate) pricing_version: Option<i64>,
    /// The applied routing rule (Milestone 12); `None` when no rule applied
    /// or the event predates rules.
    pub(crate) rule: Option<i32>,
}

impl From<&UsageEvent> for UsageRecord {
    /// The same values SQLite stores: token counts beyond `i64::MAX`
    /// saturate and costs beyond it are stored as unknown.
    fn from(event: &UsageEvent) -> Self {
        let saturate = |tokens: u64| i64::try_from(tokens).unwrap_or(i64::MAX);
        let usage = event.usage;
        Self {
            attempt_id: event.attempt_id.to_string(),
            request_id: event.request_id.to_string(),
            attempt: i64::from(event.attempt),
            timestamp: millis(event.timestamp),
            key_id: event.key_id.to_string(),
            organization_id: event.organization.as_deref().map(str::to_owned),
            team_id: event.team.as_deref().map(str::to_owned),
            route: event.route.to_owned(),
            provider: event.provider.to_owned(),
            mode: event.mode.to_owned(),
            alias: event.alias.as_deref().map(str::to_owned),
            deployment_model: event.deployment_model.as_deref().map(str::to_owned),
            model: event.model.clone(),
            status: i64::from(event.status),
            stream: event.stream,
            outcome: event.outcome.as_str().to_owned(),
            input_tokens: usage.map(|usage| saturate(usage.input_tokens)),
            output_tokens: usage.map(|usage| saturate(usage.output_tokens)),
            cache_read_tokens: usage.map(|usage| saturate(usage.cache_read_tokens)),
            cache_write_tokens: usage.map(|usage| saturate(usage.cache_write_tokens)),
            cost_picodollars: event.cost.and_then(|cost| i64::try_from(cost).ok()),
            pricing_version: event.pricing_version.map(millis),
            // Rule indexes beyond `i32::MAX` cannot occur (rules are bounded
            // by configuration) and are stored as unknown.
            rule: event.rule.and_then(|rule| i32::try_from(rule).ok()),
        }
    }
}

/// Queues usage events for the database writer. Never blocks or waits.
pub(crate) struct DatabaseRecorder {
    sender: mpsc::Sender<UsageEvent>,
    drops: Arc<Mutex<Drops>>,
    metrics: Option<Arc<Metrics>>,
}

/// Owns the database usage writer task.
pub(crate) struct DatabaseWriter {
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
    drops: Arc<Mutex<Drops>>,
}

/// Where the writer inserts batches.
enum Sink {
    Sqlite(Connection),
    Postgres(Postgres),
}

impl Storage {
    /// Spawns the usage writer, whose queue holds `usage_queue_capacity`
    /// events. With SQLite this opens a connection for usage writes, which
    /// blocks briefly; call at startup within a Tokio runtime.
    ///
    /// # Errors
    /// The connection cannot be opened.
    pub(crate) fn spawn_usage_writer(
        &self,
    ) -> Result<(DatabaseRecorder, DatabaseWriter), StorageError> {
        let sink = match &self.backend {
            Backend::Sqlite(sqlite) => Sink::Sqlite(sqlite.connect_again()?),
            Backend::Postgres(postgres) => Sink::Postgres(postgres.clone()),
        };
        let (sender, receiver) = mpsc::channel(self.settings().usage_queue_capacity.max(1));
        let (stop, stopped) = oneshot::channel();
        let drops = Arc::default();
        let task = tokio::spawn(write_queue(receiver, stopped, sink, self.clone()));
        let recorder = DatabaseRecorder {
            sender,
            drops: Arc::clone(&drops),
            metrics: None,
        };
        Ok((recorder, DatabaseWriter { stop, task, drops }))
    }
}

impl DatabaseRecorder {
    /// Counts dropped events in `metrics`.
    pub(crate) fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }
}

impl UsageRecorder for DatabaseRecorder {
    /// Offers the event to the writer's queue; when the queue is full (or
    /// the writer stopped) the event is dropped and counted.
    fn record(&self, event: &UsageEvent) {
        if self.sender.try_send(event.clone()).is_err() {
            if let Some(metrics) = &self.metrics {
                metrics.usage_event_dropped(UsageSinkKind::Database);
            }
            let dropped = lock(&self.drops).record(Instant::now());
            if let Some(dropped) = dropped {
                tracing::warn!(dropped, sink = "database", "Usage events dropped");
            }
        }
    }
}

impl DatabaseWriter {
    /// Stops accepting events and drains the queue into the database,
    /// abandoning the writer at `deadline`.
    pub(crate) async fn shutdown(self, deadline: Instant) {
        // The task has ended already if the receiver is gone.
        self.stop.send(()).ok();
        let mut task = self.task;
        match timeout_at(deadline, &mut task).await {
            Ok(Ok(())) => tracing::info!("Usage database drained"),
            Ok(Err(_)) => tracing::warn!("Usage database writer failed"),
            Err(_) => {
                task.abort();
                tracing::warn!("Usage database drain deadline reached");
            }
        }
        let dropped = lock(&self.drops).take_pending();
        if let Some(dropped) = dropped {
            tracing::warn!(dropped, sink = "database", "Usage events dropped");
        }
    }
}

/// Counts dropped database events and rate-limits warnings about them (a
/// copy of the usage file sink's logic).
#[derive(Debug, Default)]
struct Drops {
    /// Drops not yet reported.
    pending: u64,
    last_warning: Option<Instant>,
}

impl Drops {
    /// Records one drop and returns the count to report, if a warning is due.
    fn record(&mut self, now: Instant) -> Option<u64> {
        self.pending = self.pending.saturating_add(1);
        let due = self
            .last_warning
            .is_none_or(|last| now.saturating_duration_since(last) >= DROP_WARNING_INTERVAL);
        if !due {
            return None;
        }
        self.last_warning = Some(now);
        self.take_pending()
    }

    /// Returns and clears the unreported drops, if any.
    fn take_pending(&mut self) -> Option<u64> {
        let pending = std::mem::take(&mut self.pending);
        (pending > 0).then_some(pending)
    }
}

fn lock(drops: &Mutex<Drops>) -> MutexGuard<'_, Drops> {
    drops.lock().unwrap_or_else(PoisonError::into_inner)
}

fn write_failed(error: &StorageError, dropped: usize) {
    // Neither the events nor the database's message: only the code.
    tracing::warn!(
        error = %error,
        code = error.sqlite_code(),
        sqlstate = error.sqlstate(),
        dropped,
        "Usage database write failed",
    );
}

async fn write_queue(
    mut receiver: mpsc::Receiver<UsageEvent>,
    mut stop: oneshot::Receiver<()>,
    mut sink: Sink,
    storage: Storage,
) {
    let mut batch = Vec::with_capacity(BATCH);
    let mut stopping = false;
    loop {
        let received = tokio::select! {
            biased;
            _ = &mut stop, if !stopping => {
                // Refuse new events but keep those already queued.
                stopping = true;
                receiver.close();
                continue;
            }
            received = receiver.recv_many(&mut batch, BATCH) => received,
        };
        if received == 0 {
            break;
        }
        let events = std::mem::take(&mut batch);
        match sink {
            Sink::Sqlite(connection) => {
                let written = tokio::task::spawn_blocking(move || {
                    let mut connection = connection;
                    let result = super::sqlite::usage::insert_events(&mut connection, &events);
                    (connection, events, result)
                })
                .await;
                match written {
                    Ok((returned, mut events, result)) => {
                        if let Err(error) = result {
                            storage.report(Operation::UsageInsert, &error);
                            write_failed(&error, events.len());
                        }
                        sink = Sink::Sqlite(returned);
                        events.clear();
                        batch = events;
                    }
                    Err(_) => {
                        tracing::warn!("Usage database writer failed");
                        return;
                    }
                }
            }
            Sink::Postgres(ref postgres) => {
                let records: Vec<UsageRecord> = events.iter().map(UsageRecord::from).collect();
                if let Err(error) = super::bounded(postgres, postgres.insert_usage(&records)).await
                {
                    storage.report(Operation::UsageInsert, &error);
                }
                let mut events = events;
                events.clear();
                batch = events;
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use serde_json::Value;
    use tracing::instrument::WithSubscriber;

    pub(crate) use super::super::sqlite::usage::tests::event;
    use super::*;
    use crate::{
        storage::{
            Settings,
            sqlite::usage::tests::MODEL_SENTINEL,
            testing::{TempDir, TestDatabase},
        },
        test_logs::{LogBuffer, is_isolated_child},
    };

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(5)
    }

    fn undrained(capacity: usize) -> (DatabaseRecorder, mpsc::Receiver<UsageEvent>) {
        let (sender, receiver) = mpsc::channel(capacity);
        let recorder = DatabaseRecorder {
            sender,
            drops: Arc::default(),
            metrics: None,
        };
        (recorder, receiver)
    }

    fn log_events(log: &LogBuffer, message: &str) -> Vec<Value> {
        log.text()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|event| event["fields"]["message"] == message)
            .collect()
    }

    async fn count(storage: &Storage) -> u64 {
        storage.usage_count().await
    }

    fn settings(usage_queue_capacity: usize) -> Settings {
        Settings {
            usage_queue_capacity,
            ..Settings::default()
        }
    }

    #[tokio::test]
    async fn shutdown_drains_the_queue() {
        for database in TestDatabase::all().await {
            let storage = database.open(settings(1_000)).await;
            let (recorder, writer) = storage.spawn_usage_writer().unwrap();
            // The current-thread runtime cannot run the writer until we await.
            for request in 1..=600 {
                recorder.record(&event(request, 1, 0));
            }
            writer.shutdown(deadline()).await;
            assert_eq!(count(&storage).await, 600, "{database:?}");

            // The writer accepts nothing after shutdown; recording still returns.
            recorder.record(&event(601, 1, 0));
            assert_eq!(count(&storage).await, 600);
        }
    }

    #[tokio::test]
    async fn a_full_queue_drops_events_without_blocking() {
        for database in TestDatabase::all().await {
            let storage = database.open(settings(2)).await;
            let metrics = Arc::new(crate::observability::metrics::Metrics::default());
            let (recorder, writer) = storage.spawn_usage_writer().unwrap();
            let recorder = recorder.with_metrics(Arc::clone(&metrics));
            for request in 1..=1_000 {
                recorder.record(&event(request, 1, 0));
            }
            writer.shutdown(deadline()).await;
            assert_eq!(count(&storage).await, 2);
            let text = metrics.render(|_| 0);
            assert_eq!(
                crate::observability::metrics::value(
                    &text,
                    r#"narada_usage_events_dropped_total{sink="database"}"#
                )
                .as_deref(),
                Some("998")
            );
        }

        let (recorder, mut receiver) = undrained(1);
        for request in 1..=1_000 {
            recorder.record(&event(request, 1, 0));
        }
        assert_eq!(receiver.try_recv().unwrap(), event(1, 1, 0));
        assert!(receiver.try_recv().is_err());
    }

    #[test]
    fn drop_warnings_are_rate_limited() {
        let start = Instant::now();
        let mut drops = Drops::default();
        assert_eq!(drops.take_pending(), None);
        assert_eq!(drops.record(start), Some(1));
        assert_eq!(drops.record(start + Duration::from_secs(1)), None);
        assert_eq!(drops.record(start + Duration::from_secs(59)), None);
        assert_eq!(drops.record(start + Duration::from_secs(60)), Some(3));
        assert_eq!(drops.record(start + Duration::from_secs(61)), None);
        assert_eq!(drops.take_pending(), Some(1));
        assert_eq!(drops.take_pending(), None);
        assert_eq!(drops.record(start + Duration::from_secs(119)), None);
        assert_eq!(drops.record(start + Duration::from_secs(120)), Some(2));
    }

    #[tokio::test(start_paused = true)]
    async fn dropped_events_are_logged_at_most_once_per_minute() {
        if !is_isolated_child(
            "storage::usage::tests::dropped_events_are_logged_at_most_once_per_minute",
        ) {
            return;
        }
        let log = LogBuffer::default();
        let (recorder, _receiver) = undrained(1);
        async {
            for request in 1..=4 {
                recorder.record(&event(request, 1, 0));
            }
            tokio::time::advance(Duration::from_secs(59)).await;
            recorder.record(&event(5, 1, 0));
            tokio::time::advance(Duration::from_secs(1)).await;
            recorder.record(&event(6, 1, 0));
            recorder.record(&event(7, 1, 0));
        }
        .with_subscriber(log.subscriber())
        .await;

        let counts: Vec<_> = log_events(&log, "Usage events dropped")
            .iter()
            .map(|warning| {
                assert_eq!(warning["level"], "WARN");
                assert_eq!(warning["fields"]["sink"], "database");
                warning["fields"]["dropped"].as_u64().unwrap()
            })
            .collect();
        assert_eq!(counts, [1, 4]);
    }

    #[tokio::test]
    async fn shutdown_reports_unreported_drops() {
        if !is_isolated_child("storage::usage::tests::shutdown_reports_unreported_drops") {
            return;
        }
        let dir = TempDir::new();
        let log = LogBuffer::default();
        async {
            let storage = Storage::open(&dir.file("drops"), settings(1)).unwrap();
            let (recorder, writer) = storage.spawn_usage_writer().unwrap();
            for request in 1..=3 {
                recorder.record(&event(request, 1, 0));
            }
            writer.shutdown(deadline()).await;
        }
        .with_subscriber(log.subscriber())
        .await;

        let counts: Vec<_> = log_events(&log, "Usage events dropped")
            .iter()
            .map(|warning| warning["fields"]["dropped"].as_u64().unwrap())
            .collect();
        assert_eq!(counts, [1, 1]);
        assert_eq!(log_events(&log, "Usage database drained").len(), 1);
    }

    #[tokio::test]
    async fn write_failures_are_logged_without_data() {
        if !is_isolated_child("storage::usage::tests::write_failures_are_logged_without_data") {
            return;
        }
        let log = LogBuffer::default();
        // The write is logged on a blocking-pool thread, which a scoped
        // subscriber does not reach; this child process runs only this test.
        tracing::dispatcher::set_global_default(log.subscriber()).unwrap();
        let mut has_postgres = false;
        for database in TestDatabase::all().await {
            let storage = database.open(Settings::default()).await;
            has_postgres |= storage.kind() == crate::config::StorageBackend::Postgres;
            let (recorder, writer) = storage.spawn_usage_writer().unwrap();
            // Break the table under the writer so that its inserts fail.
            database.execute(&storage, "DROP TABLE usage_events").await;
            recorder.record(&event(1, 1, 0));
            recorder.record(&event(2, 1, 0));
            writer.shutdown(deadline()).await;
        }

        // Only SQLite emits the per-batch warning; PostgreSQL reports through
        // the rate-limited storage observer.
        let warnings = log_events(&log, "Usage database write failed");
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0]["level"], "WARN");
        assert_eq!(warnings[0]["fields"]["dropped"], 2);
        if has_postgres {
            let observed = log_events(&log, "Storage operation failed");
            assert_eq!(observed.len(), 1);
            assert_eq!(observed[0]["level"], "WARN");
            assert_eq!(observed[0]["fields"]["operation"], "usage_insert");
        }
        let text = log.text();
        assert!(!text.contains(MODEL_SENTINEL));
        assert!(!text.contains("usage_events"));
        assert!(!text.contains(crate::storage::testing::PATH_SENTINEL));
        assert!(!text.contains("narada-test"), "{text}");
    }
}
