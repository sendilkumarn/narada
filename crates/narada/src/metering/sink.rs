//! Usage event emission: structured logs and an optional rotating JSONL file.
//!
//! Requests hand events to [`UsageSink::emit`], which logs them and offers
//! the JSON line to a bounded queue without waiting. One writer task drains
//! the queue and performs blocking file IO on Tokio's blocking pool, one
//! batch at a time, so request paths never wait on the disk.

use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

use crate::{
    metering::event::UsageEvent,
    observability::metrics::{Metrics, UsageSinkKind},
};

/// Lines the writer takes from the queue per blocking write.
const BATCH: usize = 256;
/// Minimum time between `"Usage events dropped"` warnings.
const DROP_WARNING_INTERVAL: Duration = Duration::from_secs(60);

/// Usage file settings, already validated by configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FileSettings {
    pub(crate) path: PathBuf,
    /// Rotate before a write would make the file exceed this size.
    pub(crate) max_bytes: u64,
    /// Rotated files kept (`path.1` … `path.max_files`).
    pub(crate) max_files: u32,
    /// Events that may wait for the writer.
    pub(crate) queue_capacity: usize,
}

/// Another destination for usage events, such as the database (Milestone
/// 9). `record` runs on request paths: it must never block or wait.
pub(crate) trait UsageRecorder: Send + Sync {
    fn record(&self, event: &UsageEvent);
}

/// Where usage events go. Cheap to clone.
#[derive(Clone)]
pub(crate) struct UsageSink {
    file: Option<FileQueue>,
    recorders: Vec<Arc<dyn UsageRecorder>>,
    metrics: Option<Arc<Metrics>>,
}

#[derive(Clone)]
struct FileQueue {
    sender: mpsc::Sender<String>,
    drops: Arc<Mutex<Drops>>,
}

/// Owns the usage file writer task.
pub(crate) struct UsageWriter {
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
    drops: Arc<Mutex<Drops>>,
}

impl UsageSink {
    /// Logs events without a usage file.
    pub(crate) fn log_only() -> Self {
        Self {
            file: None,
            recorders: Vec::new(),
            metrics: None,
        }
    }

    /// Opens the usage file (create and append, mode `0600` on Unix) and
    /// spawns its writer task. Must be called within a Tokio runtime.
    ///
    /// # Errors
    /// Returns an error if the file cannot be opened.
    pub(crate) fn with_file(settings: FileSettings) -> io::Result<(Self, UsageWriter)> {
        let file = UsageFile::open(&settings)?;
        let (sender, receiver) = mpsc::channel(settings.queue_capacity.max(1));
        let (stop, stopped) = oneshot::channel();
        let drops = Arc::default();
        let task = tokio::spawn(write_queue(receiver, stopped, file));
        let sink = Self {
            file: Some(FileQueue {
                sender,
                drops: Arc::clone(&drops),
            }),
            recorders: Vec::new(),
            metrics: None,
        };
        Ok((sink, UsageWriter { stop, task, drops }))
    }

    /// Also hands every event to `recorder`, after any recorders added
    /// before it.
    pub(crate) fn with_recorder(mut self, recorder: Arc<dyn UsageRecorder>) -> Self {
        self.recorders.push(recorder);
        self
    }

    /// Counts dropped file events in `metrics`.
    pub(crate) fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Logs the event and, with a usage file, queues its JSON line. Never
    /// blocks or waits: when the queue is full the line is dropped and
    /// counted.
    pub(crate) fn emit(&self, event: &UsageEvent) {
        event.log();
        for recorder in &self.recorders {
            recorder.record(event);
        }
        let Some(file) = &self.file else {
            return;
        };
        let line = event.to_json_line();
        if line.is_empty() {
            return;
        }
        if file.sender.try_send(line).is_err() {
            if let Some(metrics) = &self.metrics {
                metrics.usage_event_dropped(UsageSinkKind::File);
            }
            let dropped = lock(&file.drops).record(Instant::now());
            if let Some(dropped) = dropped {
                tracing::warn!(dropped, "Usage events dropped");
            }
        }
    }
}

impl UsageWriter {
    /// Stops accepting events, drains the queue, and flushes the file,
    /// abandoning the writer at `deadline`.
    pub(crate) async fn shutdown(self, deadline: Instant) {
        // The task has ended already if the receiver is gone.
        self.stop.send(()).ok();
        let mut task = self.task;
        match timeout_at(deadline, &mut task).await {
            Ok(Ok(())) => tracing::info!("Usage file drained"),
            Ok(Err(_)) => tracing::warn!("Usage file writer failed"),
            Err(_) => {
                task.abort();
                tracing::warn!("Usage file drain deadline reached");
            }
        }
        let dropped = lock(&self.drops).take_pending();
        if let Some(dropped) = dropped {
            tracing::warn!(dropped, "Usage events dropped");
        }
    }
}

/// Counts dropped events and rate-limits warnings about them: at most one
/// warning per minute, each reporting the drops since the last one.
#[derive(Debug, Default)]
pub(crate) struct Drops {
    /// Drops not yet reported.
    pending: u64,
    last_warning: Option<Instant>,
}

impl Drops {
    /// Records one drop and returns the count to report, if a warning is due.
    pub(crate) fn record(&mut self, now: Instant) -> Option<u64> {
        self.record_many(1, now)
    }

    /// Records `count` drops and returns the count to report, if a warning
    /// is due.
    pub(crate) fn record_many(&mut self, count: u64, now: Instant) -> Option<u64> {
        self.pending = self.pending.saturating_add(count);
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
    pub(crate) fn take_pending(&mut self) -> Option<u64> {
        let pending = std::mem::take(&mut self.pending);
        (pending > 0).then_some(pending)
    }
}

fn lock(drops: &Mutex<Drops>) -> MutexGuard<'_, Drops> {
    drops.lock().unwrap_or_else(PoisonError::into_inner)
}

async fn write_queue(
    mut receiver: mpsc::Receiver<String>,
    mut stop: oneshot::Receiver<()>,
    mut file: UsageFile,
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
        let lines = std::mem::take(&mut batch);
        let written = tokio::task::spawn_blocking(move || {
            file.write_lines(&lines);
            (file, lines)
        })
        .await;
        match written {
            Ok((returned, mut lines)) => {
                file = returned;
                lines.clear();
                batch = lines;
            }
            Err(_) => {
                tracing::warn!("Usage file writer failed");
                return;
            }
        }
    }
    if tokio::task::spawn_blocking(move || file.flush())
        .await
        .is_err()
    {
        tracing::warn!("Usage file writer failed");
    }
}

/// The usage file and its rotation state; all IO here is blocking.
#[derive(Debug)]
struct UsageFile {
    path: PathBuf,
    /// `None` after rotation or a failed reopen; reopened on the next write.
    file: Option<File>,
    size: u64,
    max_bytes: u64,
    max_files: u32,
}

impl UsageFile {
    fn open(settings: &FileSettings) -> io::Result<Self> {
        let file = open_append(&settings.path)?;
        let size = file.metadata()?.len();
        Ok(Self {
            path: settings.path.clone(),
            file: Some(file),
            size,
            max_bytes: settings.max_bytes,
            max_files: settings.max_files.max(1),
        })
    }

    /// Appends the lines, rotating before a line would exceed the size limit.
    fn write_lines(&mut self, lines: &[String]) {
        let mut buffer = Vec::new();
        let mut buffered = 0;
        for line in lines {
            let pending = self.size.saturating_add(byte_len(buffer.len()));
            if pending > 0 && pending.saturating_add(byte_len(line.len())) > self.max_bytes {
                self.commit(&buffer, buffered);
                buffer.clear();
                buffered = 0;
                self.rotate();
            }
            buffer.extend_from_slice(line.as_bytes());
            buffered += 1;
        }
        self.commit(&buffer, buffered);
    }

    /// Writes buffered lines; on failure the lines are dropped.
    fn commit(&mut self, buffer: &[u8], lines: usize) {
        if buffer.is_empty() {
            return;
        }
        let file = match self.file.take() {
            Some(file) => file,
            None => match open_append(&self.path).and_then(|file| {
                let size = file.metadata()?.len();
                Ok((file, size))
            }) {
                Ok((file, size)) => {
                    self.size = size;
                    file
                }
                Err(error) => {
                    tracing::warn!(
                        error = %error.kind(),
                        dropped = lines,
                        "Usage file open failed",
                    );
                    return;
                }
            },
        };
        let mut file = file;
        match file.write_all(buffer) {
            Ok(()) => self.size = self.size.saturating_add(byte_len(buffer.len())),
            Err(error) => {
                tracing::warn!(
                    error = %error.kind(),
                    dropped = lines,
                    "Usage file write failed",
                );
                if let Ok(metadata) = file.metadata() {
                    self.size = metadata.len();
                }
            }
        }
        self.file = Some(file);
    }

    /// Shifts `path.(n-1)` → `path.n` … `path` → `path.1`, deleting the
    /// oldest beyond `max_files`. The next write reopens `path`.
    fn rotate(&mut self) {
        self.file = None;
        self.size = 0;
        if let Err(error) = self.shift() {
            tracing::warn!(error = %error.kind(), "Usage file rotation failed");
        }
    }

    fn shift(&self) -> io::Result<()> {
        ignore_missing(fs::remove_file(self.rotated(self.max_files)))?;
        for index in (1..self.max_files).rev() {
            ignore_missing(fs::rename(self.rotated(index), self.rotated(index + 1)))?;
        }
        fs::rename(&self.path, self.rotated(1))
    }

    fn rotated(&self, index: u32) -> PathBuf {
        let mut name = OsString::from(self.path.as_os_str());
        name.push(format!(".{index}"));
        PathBuf::from(name)
    }

    fn flush(mut self) {
        if let Some(file) = &mut self.file
            && let Err(error) = file.flush().and_then(|()| file.sync_data())
        {
            tracing::warn!(error = %error.kind(), "Usage file flush failed");
        }
    }
}

fn open_append(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

fn ignore_missing(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn byte_len(len: usize) -> u64 {
    u64::try_from(len).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::UNIX_EPOCH};

    use serde_json::Value;
    use tracing::instrument::WithSubscriber;
    use uuid::Uuid;

    use super::*;
    use crate::{
        metering::{Outcome, Usage},
        test_logs::{LogBuffer, is_isolated_child},
    };

    const PATH_SENTINEL: &str = "usage-path-sentinel";

    /// A unique directory under the system temporary directory, removed on drop.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!("narada-usage-{}", Uuid::new_v4()));
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn file(&self) -> PathBuf {
            self.0.join(format!("{PATH_SENTINEL}.jsonl"))
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).ok();
        }
    }

    fn event(attempt: u32) -> UsageEvent {
        UsageEvent {
            timestamp: UNIX_EPOCH,
            request_id: Uuid::nil(),
            attempt_id: Uuid::nil(),
            attempt,
            key_id: Arc::from("static"),
            organization: None,
            team: None,
            tag: None,
            route: "chat_completions",
            provider: "openai",
            mode: "native",
            alias: None,
            deployment_model: None,
            rule: None,
            model: Some("model-sentinel".to_owned()),
            status: 200,
            stream: false,
            outcome: Outcome::Completed,
            usage: Some(Usage::default()),
            cost_usd: None,
            cost: None,
            pricing_version: None,
        }
    }

    fn settings(path: PathBuf, max_bytes: u64, max_files: u32, capacity: usize) -> FileSettings {
        FileSettings {
            path,
            max_bytes,
            max_files,
            queue_capacity: capacity,
        }
    }

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(5)
    }

    fn lines(path: &Path) -> Vec<String> {
        fs::read_to_string(path)
            .unwrap()
            .split_inclusive('\n')
            .map(str::to_owned)
            .collect()
    }

    fn attempts(path: &Path) -> Vec<u64> {
        lines(path)
            .iter()
            .map(|line| {
                serde_json::from_str::<Value>(line).unwrap()["attempt"]
                    .as_u64()
                    .unwrap()
            })
            .collect()
    }

    /// A sink whose queue is never drained, for deterministic drop tests.
    fn undrained(capacity: usize) -> (UsageSink, mpsc::Receiver<String>) {
        let (sender, receiver) = mpsc::channel(capacity);
        let sink = UsageSink {
            file: Some(FileQueue {
                sender,
                drops: Arc::default(),
            }),
            recorders: Vec::new(),
            metrics: None,
        };
        (sink, receiver)
    }

    fn log_events(log: &LogBuffer, message: &str) -> Vec<Value> {
        log.text()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|event| event["fields"]["message"] == message)
            .collect()
    }

    #[tokio::test]
    async fn lines_are_appended_in_order() {
        let dir = TempDir::new();
        let path = dir.file();
        fs::write(&path, "existing\n").unwrap();

        let (sink, writer) = UsageSink::with_file(settings(path.clone(), 1 << 20, 2, 16)).unwrap();
        for attempt in 1..=3 {
            sink.clone().emit(&event(attempt));
        }
        writer.shutdown(deadline()).await;

        let written = lines(&path);
        assert_eq!(written.len(), 4);
        assert_eq!(written[0], "existing\n");
        for (line, attempt) in written[1..].iter().zip(1..) {
            assert_eq!(*line, event(attempt).to_json_line());
        }
    }

    #[tokio::test]
    async fn missing_directory_fails_to_open() {
        let dir = TempDir::new();
        let path = dir.0.join("missing").join("usage.jsonl");
        let error = UsageSink::with_file(settings(path, 1 << 20, 2, 16))
            .err()
            .unwrap();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn rotates_at_the_byte_limit_and_keeps_max_files() {
        let dir = TempDir::new();
        let path = dir.file();
        let line_len = byte_len(event(1).to_json_line().len());

        // Two lines fit; a third would exceed the limit.
        let (sink, writer) =
            UsageSink::with_file(settings(path.clone(), 2 * line_len, 2, 16)).unwrap();
        for attempt in 1..=7 {
            sink.emit(&event(attempt));
        }
        writer.shutdown(deadline()).await;

        let rotated = |index: u32| {
            let mut name = OsString::from(path.as_os_str());
            name.push(format!(".{index}"));
            PathBuf::from(name)
        };
        assert_eq!(attempts(&path), [7]);
        assert_eq!(attempts(&rotated(1)), [5, 6]);
        assert_eq!(attempts(&rotated(2)), [3, 4]);
        assert!(!rotated(3).exists());
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 3);
    }

    #[tokio::test]
    async fn exact_fit_does_not_rotate_and_oversized_lines_are_written() {
        let dir = TempDir::new();
        let path = dir.file();
        let line_len = byte_len(event(1).to_json_line().len());

        let (sink, writer) = UsageSink::with_file(settings(path.clone(), line_len, 1, 16)).unwrap();
        sink.emit(&event(1));
        sink.emit(&event(2));
        writer.shutdown(deadline()).await;

        let mut rotated = OsString::from(path.as_os_str());
        rotated.push(".1");
        assert_eq!(attempts(&path), [2]);
        assert_eq!(attempts(Path::new(&rotated)), [1]);

        // A line larger than the limit still goes into an empty file.
        let dir = TempDir::new();
        let path = dir.file();
        let (sink, writer) = UsageSink::with_file(settings(path.clone(), 1, 1, 16)).unwrap();
        sink.emit(&event(3));
        writer.shutdown(deadline()).await;
        assert_eq!(attempts(&path), [3]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn files_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;

        let dir = TempDir::new();
        let path = dir.file();
        let line_len = byte_len(event(1).to_json_line().len());
        let (sink, writer) = UsageSink::with_file(settings(path.clone(), line_len, 2, 16)).unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        sink.emit(&event(1));
        sink.emit(&event(2));
        writer.shutdown(deadline()).await;

        for entry in fs::read_dir(&dir.0).unwrap() {
            let metadata = entry.unwrap().metadata().unwrap();
            assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
        }
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 2);
    }

    #[tokio::test]
    async fn shutdown_drains_the_queue() {
        let dir = TempDir::new();
        let path = dir.file();
        let (sink, writer) =
            UsageSink::with_file(settings(path.clone(), 1 << 20, 2, 1_000)).unwrap();
        // The current-thread runtime cannot run the writer until we await.
        for attempt in 1..=600 {
            sink.emit(&event(attempt));
        }
        writer.shutdown(deadline()).await;

        assert_eq!(attempts(&path), (1..=600).collect::<Vec<_>>());
        // The writer accepts nothing after shutdown; emitting still returns.
        sink.emit(&event(601));
        assert_eq!(lines(&path).len(), 600);
    }

    #[tokio::test]
    async fn full_queue_drops_file_events_without_blocking() {
        let dir = TempDir::new();
        let path = dir.file();
        let metrics = Arc::new(Metrics::default());
        let (sink, writer) = UsageSink::with_file(settings(path.clone(), 1 << 20, 2, 2)).unwrap();
        let sink = sink.with_metrics(Arc::clone(&metrics));
        for attempt in 1..=1_000 {
            sink.emit(&event(attempt));
        }
        writer.shutdown(deadline()).await;
        assert_eq!(attempts(&path), [1, 2]);
        let text = metrics.render(|_| 0);
        for (series, expected) in [
            (r#"narada_usage_events_dropped_total{sink="file"}"#, "998"),
            (r#"narada_usage_events_dropped_total{sink="database"}"#, "0"),
        ] {
            assert_eq!(
                crate::observability::metrics::value(&text, series).as_deref(),
                Some(expected)
            );
        }

        let (sink, mut receiver) = undrained(1);
        for attempt in 1..=1_000 {
            sink.emit(&event(attempt));
        }
        assert_eq!(receiver.try_recv().unwrap(), event(1).to_json_line());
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
            "metering::sink::tests::dropped_events_are_logged_at_most_once_per_minute",
        ) {
            return;
        }
        let log = LogBuffer::default();
        let (sink, _receiver) = undrained(1);
        async {
            for attempt in 1..=4 {
                sink.emit(&event(attempt));
            }
            tokio::time::advance(Duration::from_secs(59)).await;
            sink.emit(&event(5));
            tokio::time::advance(Duration::from_secs(1)).await;
            sink.emit(&event(6));
            sink.emit(&event(7));
        }
        .with_subscriber(log.subscriber())
        .await;

        // Every event is logged even when the file drops it.
        assert_eq!(log_events(&log, "Usage recorded").len(), 7);
        let warnings = log_events(&log, "Usage events dropped");
        let counts: Vec<_> = warnings
            .iter()
            .map(|warning| {
                assert_eq!(warning["level"], "WARN");
                warning["fields"]["dropped"].as_u64().unwrap()
            })
            .collect();
        assert_eq!(counts, [1, 4]);
    }

    #[tokio::test]
    async fn shutdown_reports_unreported_drops() {
        if !is_isolated_child("metering::sink::tests::shutdown_reports_unreported_drops") {
            return;
        }
        let dir = TempDir::new();
        let log = LogBuffer::default();
        async {
            let (sink, writer) = UsageSink::with_file(settings(dir.file(), 1 << 20, 2, 1)).unwrap();
            for attempt in 1..=3 {
                sink.emit(&event(attempt));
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
        assert_eq!(log_events(&log, "Usage file drained").len(), 1);
        assert!(!log.text().contains(PATH_SENTINEL));
    }

    #[test]
    fn log_only_sink_logs_events() {
        if !is_isolated_child("metering::sink::tests::log_only_sink_logs_events") {
            return;
        }
        let log = LogBuffer::default();
        tracing::dispatcher::with_default(&log.subscriber(), || {
            UsageSink::log_only().emit(&event(1));
        });
        let events = log_events(&log, "Usage recorded");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["fields"]["attempt"], 1);
    }

    #[test]
    fn rotation_failure_is_logged_without_the_path_and_writing_continues() {
        if !is_isolated_child(
            "metering::sink::tests::rotation_failure_is_logged_without_the_path_and_writing_continues",
        ) {
            return;
        }
        let dir = TempDir::new();
        let path = dir.file();
        let line = event(1).to_json_line();
        let mut file =
            UsageFile::open(&settings(path.clone(), byte_len(line.len()), 1, 1)).unwrap();
        // A non-empty directory where the oldest rotated file goes cannot be removed.
        let mut blocked = OsString::from(path.as_os_str());
        blocked.push(".1");
        fs::create_dir(&blocked).unwrap();
        fs::write(Path::new(&blocked).join("keep"), "").unwrap();

        let log = LogBuffer::default();
        tracing::dispatcher::with_default(&log.subscriber(), || {
            file.write_lines(&[line.clone(), event(2).to_json_line()]);
            file.flush();
        });

        assert_eq!(attempts(&path), [1, 2]);
        let warnings = log_events(&log, "Usage file rotation failed");
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0]["level"], "WARN");
        assert!(!log.text().contains(PATH_SENTINEL));
    }

    #[test]
    fn write_after_failed_reopen_drops_lines() {
        if !is_isolated_child("metering::sink::tests::write_after_failed_reopen_drops_lines") {
            return;
        }
        let dir = TempDir::new();
        let path = dir.file();
        let mut file = UsageFile::open(&settings(path.clone(), 1 << 20, 1, 1)).unwrap();
        // Simulate a closed file whose path became unopenable.
        file.file = None;
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();

        let log = LogBuffer::default();
        tracing::dispatcher::with_default(&log.subscriber(), || {
            file.write_lines(&[event(1).to_json_line(), event(2).to_json_line()]);
        });

        let warnings = log_events(&log, "Usage file open failed");
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0]["fields"]["dropped"], 2);
        assert!(!log.text().contains(PATH_SENTINEL));
    }
}
