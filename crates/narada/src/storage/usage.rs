//! Persisted usage events: a non-blocking recorder and a batching writer.
//!
//! [`DatabaseRecorder::record`] runs on request paths and only offers the
//! event to a bounded queue. One writer task drains the queue and inserts
//! each batch in one transaction on Tokio's blocking pool, on a connection
//! of its own. This mirrors the usage file writer (`metering::sink`):
//! `spawn_blocking` per batch reuses the runtime's bounded blocking pool,
//! needs no thread lifecycle of its own, and lets shutdown stop the writer
//! by a deadline with `timeout_at`. Its own connection means usage writes
//! never wait for the shared connection's mutex; WAL lets them proceed
//! alongside readers, and the busy timeout covers the brief overlap with
//! management writes.

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use rusqlite::{Connection, TransactionBehavior, params};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

use super::{Storage, StorageError, millis};
use crate::{
    metering::{event::UsageEvent, sink::UsageRecorder},
    observability::metrics::{Metrics, UsageSinkKind},
};

/// Events the writer takes from the queue per transaction.
const BATCH: usize = 256;
/// Minimum time between `"Usage events dropped"` warnings.
const DROP_WARNING_INTERVAL: Duration = Duration::from_secs(60);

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

impl Storage {
    /// Opens a connection for usage writes and spawns the writer, whose
    /// queue holds `usage_queue_capacity` events. Opening the connection
    /// blocks briefly; call at startup within a Tokio runtime.
    ///
    /// # Errors
    /// The connection cannot be opened.
    pub(crate) fn spawn_usage_writer(
        &self,
    ) -> Result<(DatabaseRecorder, DatabaseWriter), StorageError> {
        let connection = self.connect_again()?;
        let (sender, receiver) = mpsc::channel(self.settings().usage_queue_capacity.max(1));
        let (stop, stopped) = oneshot::channel();
        let drops = Arc::default();
        let task = tokio::spawn(write_queue(receiver, stopped, connection));
        let recorder = DatabaseRecorder {
            sender,
            drops: Arc::clone(&drops),
            metrics: None,
        };
        Ok((recorder, DatabaseWriter { stop, task, drops }))
    }

    /// Inserts `events` in one transaction on the shared connection, ignoring
    /// any whose attempt id is already stored, and returns how many were
    /// inserted. Blocking.
    ///
    /// # Errors
    /// A database error; nothing is inserted then.
    #[cfg(test)]
    pub(crate) fn insert_usage(&self, events: &[UsageEvent]) -> Result<usize, StorageError> {
        insert_events(&mut self.connection(), events)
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

async fn write_queue(
    mut receiver: mpsc::Receiver<UsageEvent>,
    mut stop: oneshot::Receiver<()>,
    mut connection: Connection,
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
        let written = tokio::task::spawn_blocking(move || {
            if let Err(error) = insert_events(&mut connection, &events) {
                // Neither the events nor SQLite's message: only the code.
                tracing::warn!(
                    error = %error,
                    code = error.sqlite_code(),
                    dropped = events.len(),
                    "Usage database write failed",
                );
            }
            (connection, events)
        })
        .await;
        match written {
            Ok((returned, mut events)) => {
                connection = returned;
                events.clear();
                batch = events;
            }
            Err(_) => {
                tracing::warn!("Usage database writer failed");
                return;
            }
        }
    }
}

fn insert_events(
    connection: &mut Connection,
    events: &[UsageEvent],
) -> Result<usize, StorageError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut inserted = 0;
    {
        let mut statement = transaction.prepare_cached(
            "INSERT INTO usage_events (attempt_id, request_id, attempt, timestamp, key_id, \
             organization_id, team_id, route, provider, mode, alias, deployment_model, model, \
             status, stream, outcome, input_tokens, output_tokens, cache_read_tokens, \
             cache_write_tokens, cost_picodollars, pricing_version, rule) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, \
             ?17, ?18, ?19, ?20, ?21, ?22, ?23) \
             ON CONFLICT (attempt_id) DO NOTHING",
        )?;
        for event in events {
            let usage = event.usage;
            inserted += statement.execute(params![
                event.attempt_id.to_string(),
                event.request_id.to_string(),
                event.attempt,
                millis(event.timestamp),
                &*event.key_id,
                event.organization.as_deref(),
                event.team.as_deref(),
                event.route,
                event.provider,
                event.mode,
                event.alias.as_deref(),
                event.deployment_model.as_deref(),
                event.model.as_deref(),
                event.status,
                event.stream,
                event.outcome.as_str(),
                usage.map(|usage| saturate(usage.input_tokens)),
                usage.map(|usage| saturate(usage.output_tokens)),
                usage.map(|usage| saturate(usage.cache_read_tokens)),
                usage.map(|usage| saturate(usage.cache_write_tokens)),
                // Costs beyond `i64::MAX` picodollars (~9.2M USD) are stored as unknown.
                event.cost.and_then(|cost| i64::try_from(cost).ok()),
                event.pricing_version.map(millis),
                event.rule,
            ])?;
        }
    }
    transaction.commit()?;
    Ok(inserted)
}

/// Token counts beyond `i64::MAX` (never seen in practice) are stored as
/// `i64::MAX`.
fn saturate(tokens: u64) -> i64 {
    i64::try_from(tokens).unwrap_or(i64::MAX)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use serde_json::Value;
    use tracing::instrument::WithSubscriber;
    use uuid::Uuid;

    use super::*;
    use crate::{
        metering::{Outcome, Usage, pricing::Picodollars},
        storage::testing::TempDir,
        test_logs::{LogBuffer, is_isolated_child},
    };

    const MODEL_SENTINEL: &str = "model-sentinel";

    /// An event for attempt `attempt` of request `request` at `timestamp_ms`.
    pub(crate) fn event(request: u128, attempt: u32, timestamp_ms: u64) -> UsageEvent {
        UsageEvent {
            timestamp: UNIX_EPOCH + Duration::from_millis(timestamp_ms),
            request_id: Uuid::from_u128(request),
            attempt_id: Uuid::from_u128(request << 32 | u128::from(attempt)),
            attempt,
            key_id: Arc::from("k1"),
            organization: Some(Arc::from("acme")),
            team: Some(Arc::from("search")),
            route: "chat_completions",
            provider: "openai",
            mode: "native",
            alias: None,
            deployment_model: None,
            rule: None,
            model: Some(MODEL_SENTINEL.to_owned()),
            status: 200,
            stream: false,
            outcome: Outcome::Completed,
            usage: Some(Usage {
                input_tokens: 1,
                output_tokens: 2,
                cache_read_tokens: 3,
                cache_write_tokens: 4,
            }),
            cost_usd: None,
            cost: Some(10),
            pricing_version: Some(UNIX_EPOCH),
        }
    }

    fn count(storage: &Storage) -> i64 {
        storage
            .connection()
            .query_row("SELECT count(*) FROM usage_events", [], |row| row.get(0))
            .unwrap()
    }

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

    #[test]
    fn events_are_stored_once_per_attempt() {
        let dir = TempDir::new();
        let storage = dir.open();
        let mut full = event(1, 1, 1_234);
        full.alias = Some(Arc::from("fast"));
        full.deployment_model = Some(Arc::from("gpt"));
        full.rule = Some(4);
        full.stream = true;
        full.outcome = Outcome::Incomplete;
        full.status = 502;
        full.pricing_version = Some(SystemTime::UNIX_EPOCH + Duration::from_secs(7));
        let mut unknown = event(1, 2, 1_235);
        unknown.usage = None;
        unknown.cost = Some(Picodollars::from(u64::MAX));
        unknown.organization = None;
        unknown.team = None;
        unknown.model = None;
        unknown.pricing_version = None;

        assert_eq!(storage.insert_usage(&[full.clone(), unknown]).unwrap(), 2);
        // A duplicate attempt id is ignored, alone or within a batch.
        assert_eq!(
            storage
                .insert_usage(&[full.clone(), event(2, 1, 0)])
                .unwrap(),
            1
        );
        assert_eq!(count(&storage), 3);

        let connection = storage.connection();
        let rules: Vec<Option<i64>> = connection
            .prepare("SELECT rule FROM usage_events ORDER BY id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(rules, [Some(4), None, None]);
        let row: (
            String,
            String,
            i64,
            i64,
            String,
            bool,
            String,
            Option<String>,
            i64,
        ) = connection
            .query_row(
                "SELECT attempt_id, request_id, attempt, timestamp, alias, stream, outcome, \
                 deployment_model, pricing_version FROM usage_events WHERE attempt = 1 \
                 AND request_id = ?1",
                [full.request_id.to_string()],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                        row.get(8)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            row,
            (
                full.attempt_id.to_string(),
                full.request_id.to_string(),
                1,
                1_234,
                "fast".to_owned(),
                true,
                "incomplete".to_owned(),
                Some("gpt".to_owned()),
                7_000,
            )
        );
        let unknown: (Option<i64>, Option<i64>, Option<String>) = connection
            .query_row(
                "SELECT input_tokens, cost_picodollars, organization_id FROM usage_events \
                 WHERE attempt = 2",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(unknown, (None, None, None));
    }

    #[test]
    fn oversized_token_counts_saturate() {
        let dir = TempDir::new();
        let storage = dir.open();
        let mut huge = event(1, 1, 0);
        huge.usage = Some(Usage {
            input_tokens: u64::MAX,
            ..Usage::default()
        });
        huge.cost = Some(Picodollars::try_from(i64::MAX).unwrap());
        storage.insert_usage(&[huge]).unwrap();
        let row: (i64, i64) = storage
            .connection()
            .query_row(
                "SELECT input_tokens, cost_picodollars FROM usage_events",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(row, (i64::MAX, i64::MAX));
    }

    #[tokio::test]
    async fn shutdown_drains_the_queue() {
        let dir = TempDir::new();
        let storage = Storage::open(
            &dir.file("drain"),
            crate::storage::Settings {
                usage_queue_capacity: 1_000,
                ..crate::storage::Settings::default()
            },
        )
        .unwrap();
        let (recorder, writer) = storage.spawn_usage_writer().unwrap();
        // The current-thread runtime cannot run the writer until we await.
        for request in 1..=600 {
            recorder.record(&event(request, 1, 0));
        }
        writer.shutdown(deadline()).await;
        assert_eq!(count(&storage), 600);

        // The writer accepts nothing after shutdown; recording still returns.
        recorder.record(&event(601, 1, 0));
        assert_eq!(count(&storage), 600);
    }

    #[tokio::test]
    async fn a_full_queue_drops_events_without_blocking() {
        let dir = TempDir::new();
        let storage = Storage::open(
            &dir.file("full"),
            crate::storage::Settings {
                usage_queue_capacity: 2,
                ..crate::storage::Settings::default()
            },
        )
        .unwrap();
        let metrics = Arc::new(crate::observability::metrics::Metrics::default());
        let (recorder, writer) = storage.spawn_usage_writer().unwrap();
        let recorder = recorder.with_metrics(Arc::clone(&metrics));
        for request in 1..=1_000 {
            recorder.record(&event(request, 1, 0));
        }
        writer.shutdown(deadline()).await;
        assert_eq!(count(&storage), 2);
        let text = metrics.render(|_| 0);
        assert_eq!(
            crate::observability::metrics::value(
                &text,
                r#"narada_usage_events_dropped_total{sink="database"}"#
            )
            .as_deref(),
            Some("998")
        );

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
            let storage = Storage::open(
                &dir.file("drops"),
                crate::storage::Settings {
                    usage_queue_capacity: 1,
                    ..crate::storage::Settings::default()
                },
            )
            .unwrap();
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
        let dir = TempDir::new();
        let storage = dir.open();
        let log = LogBuffer::default();
        // The write is logged on a blocking-pool thread, which a scoped
        // subscriber does not reach; this child process runs only this test.
        tracing::dispatcher::set_global_default(log.subscriber()).unwrap();
        let (recorder, writer) = storage.spawn_usage_writer().unwrap();
        // Break the table under the writer so that its inserts fail.
        storage
            .connection()
            .execute_batch("DROP TABLE usage_events")
            .unwrap();
        recorder.record(&event(1, 1, 0));
        recorder.record(&event(2, 1, 0));
        writer.shutdown(deadline()).await;

        let warnings = log_events(&log, "Usage database write failed");
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0]["level"], "WARN");
        assert_eq!(warnings[0]["fields"]["dropped"], 2);
        let text = log.text();
        assert!(!text.contains(MODEL_SENTINEL));
        assert!(!text.contains("usage_events"));
        assert!(!text.contains(crate::storage::testing::PATH_SENTINEL));
    }
}
