//! Webhook tests: batching, retries, and shutdown with an in-memory client
//! and paused time; signing and the full pipeline against a local receiver.

use std::{
    collections::VecDeque,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, Request, StatusCode},
};
use http_body_util::BodyExt;
use ring::hmac;
use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::Instant,
};
use tracing::instrument::WithSubscriber;
use uuid::Uuid;

use super::{
    delivery::{
        Client, ID_HEADER, Reply, SIGNATURE_HEADER, TIMESTAMP_HEADER, Worker, backoff, payload,
        retry_after, signature,
    },
    *,
};
use crate::{
    config::Secret,
    metering::{Outcome, Usage, event::UsageEvent, sink::UsageSink},
    observability::metrics::{Metrics, value},
    test_logs::{LogBuffer, is_isolated_child},
    transport::TransportError,
};

const SECRET: &str = "whsec-sentinel-0123456789abcdef0123456789abcdef";
const URL_SENTINEL: &str = "url-path-sentinel";

fn config(url: &str) -> WebhookConfig {
    WebhookConfig {
        name: Arc::from("billing"),
        url: url.parse().unwrap(),
        secret: Some(Secret::new(SECRET.to_owned())),
        events: vec![EventKind::Usage, EventKind::Audit],
        batch_max_events: 100,
        flush: Duration::from_secs(1),
        queue_capacity: 1000,
        max_retries: 5,
        timeout: Duration::from_secs(10),
    }
}

fn mock_config() -> WebhookConfig {
    config(&format!("http://127.0.0.1:9/{URL_SENTINEL}"))
}

fn event(kind: EventKind, n: usize) -> Event {
    Event {
        kind,
        json: Arc::from(format!(r#"{{"n":{n}}}"#)),
    }
}

fn usage(n: usize) -> Event {
    event(EventKind::Usage, n)
}

/// A request the mock received, and when.
struct Seen {
    at: Instant,
    headers: HeaderMap,
    body: Bytes,
}

impl Seen {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }

    /// The `n` of each event.
    fn numbers(&self) -> Vec<u64> {
        self.json()["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| event["n"].as_u64().unwrap())
            .collect()
    }

    fn header(&self, name: &str) -> String {
        self.headers[name].to_str().unwrap().to_owned()
    }
}

type Script = VecDeque<Result<Reply, TransportError>>;

/// An in-memory receiver answering from a script, then `200`.
#[derive(Clone, Default)]
struct Mock(Arc<Mutex<(Script, Vec<Seen>)>>);

impl Mock {
    fn replying(replies: impl IntoIterator<Item = Result<Reply, TransportError>>) -> Self {
        let mock = Self::default();
        mock.0.lock().unwrap().0.extend(replies);
        mock
    }

    fn count(&self) -> usize {
        self.0.lock().unwrap().1.len()
    }

    fn take(&self) -> Vec<Seen> {
        std::mem::take(&mut self.0.lock().unwrap().1)
    }

    /// Waits (in paused time, letting timers fire) for `count` requests.
    async fn wait_for(&self, count: usize) {
        for _ in 0..100_000 {
            if self.count() >= count {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("expected {count} requests, saw {}", self.count());
    }
}

impl Client for Mock {
    async fn send(&self, request: Request<Body>) -> Result<Reply, TransportError> {
        let (parts, body) = request.into_parts();
        let body = body.collect().await.unwrap().to_bytes();
        let mut state = self.0.lock().unwrap();
        state.1.push(Seen {
            at: Instant::now(),
            headers: parts.headers,
            body,
        });
        state.0.pop_front().unwrap_or(Ok(status(200)))
    }
}

fn status(code: u16) -> Reply {
    Reply {
        status: StatusCode::from_u16(code).unwrap(),
        retry_after: None,
    }
}

fn status_after(code: u16, seconds: u64) -> Reply {
    Reply {
        retry_after: Some(Duration::from_secs(seconds)),
        ..status(code)
    }
}

/// A worker over the mock, fed directly through its queue.
struct Harness {
    sender: mpsc::Sender<Event>,
    stop: Option<oneshot::Sender<Instant>>,
    task: JoinHandle<()>,
    mock: Mock,
    metrics: Metrics,
}

impl Harness {
    fn start(config: &WebhookConfig, mock: Mock) -> Self {
        let metrics = Metrics::default();
        let (sender, receiver) = mpsc::channel(config.queue_capacity);
        let (stop, stopped) = oneshot::channel();
        let worker = Worker::new(
            config,
            config.secret.as_ref().unwrap(),
            mock.clone(),
            metrics.webhook(&config.name),
            Arc::default(),
        );
        let task = tokio::spawn(worker.run(receiver, stopped));
        Self {
            sender,
            stop: Some(stop),
            task,
            mock,
            metrics,
        }
    }

    async fn send(&self, event: Event) {
        self.sender.send(event).await.unwrap();
    }

    /// Signals shutdown with `deadline` and waits for the worker.
    async fn shutdown(mut self, deadline: Instant) -> Self {
        self.stop.take().unwrap().send(deadline).unwrap();
        (&mut self.task).await.unwrap();
        self
    }

    fn metric(&self, series: &str) -> String {
        value(&self.metrics.render(|_| 0), series).unwrap()
    }

    fn deliveries(&self, result: &str) -> String {
        self.metric(&format!(
            r#"narada_webhook_deliveries_total{{webhook="billing",result="{result}"}}"#
        ))
    }

    fn dropped(&self) -> String {
        self.metric(r#"narada_webhook_events_dropped_total{webhook="billing"}"#)
    }
}

#[test]
fn payloads_wrap_the_events_of_one_kind() {
    let events = [Arc::from(r#"{"a":1}"#), Arc::from(r#"{"b":[2]}"#)];
    let body = payload(EventKind::Audit, &events);
    assert_eq!(
        &body[..],
        br#"{"type":"audit","events":[{"a":1},{"b":[2]}]}"#
    );
    let body = payload(EventKind::Usage, &events[..1]);
    assert_eq!(&body[..], br#"{"type":"usage","events":[{"a":1}]}"#);
}

#[test]
fn backoff_doubles_from_one_second_to_a_minute() {
    let delays: Vec<_> = (0..8).map(|retry| backoff(retry).as_secs()).collect();
    assert_eq!(delays, [1, 2, 4, 8, 16, 32, 60, 60]);
    assert_eq!(backoff(20), Duration::from_secs(60));
    assert_eq!(backoff(u32::MAX), Duration::from_secs(60));
}

#[test]
fn retry_after_reads_delta_seconds_only() {
    let mut headers = HeaderMap::new();
    assert_eq!(retry_after(&headers), None);
    headers.insert("retry-after", " 7 ".parse().unwrap());
    assert_eq!(retry_after(&headers), Some(Duration::from_secs(7)));
    headers.insert(
        "retry-after",
        "Wed, 21 Oct 2026 07:28:00 GMT".parse().unwrap(),
    );
    assert_eq!(retry_after(&headers), None);
    headers.insert("retry-after", "-1".parse().unwrap());
    assert_eq!(retry_after(&headers), None);
}

#[test]
fn signatures_match_an_independent_hmac() {
    let key = hmac::Key::new(hmac::HMAC_SHA256, SECRET.as_bytes());
    let signed = signature(&key, 1_796_904_000, b"{}");
    let expected = hmac::sign(&key, b"1796904000.{}");
    assert_eq!(signed, format!("v1={}", hex(expected.as_ref())));
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[tokio::test(start_paused = true)]
async fn batches_are_sent_when_full() {
    let mut config = mock_config();
    config.batch_max_events = 3;
    config.flush = Duration::from_secs(60);
    let harness = Harness::start(&config, Mock::default());
    let start = Instant::now();
    for n in 0..7 {
        harness.send(usage(n)).await;
    }
    harness.mock.wait_for(2).await;
    let seen = harness.mock.take();
    assert_eq!(seen[0].numbers(), [0, 1, 2]);
    assert_eq!(seen[1].numbers(), [3, 4, 5]);
    assert!(seen.iter().all(|seen| seen.at == start));
    // The rest waits for the flush interval from its first event.
    harness.mock.wait_for(1).await;
    let seen = harness.mock.take();
    assert_eq!(seen[0].numbers(), [6]);
    assert_eq!(seen[0].at - start, Duration::from_secs(60));
    assert_eq!(harness.deliveries("success"), "3");
}

#[tokio::test(start_paused = true)]
async fn batches_are_sent_after_the_flush_interval() {
    let harness = Harness::start(&mock_config(), Mock::default());
    harness.send(usage(1)).await;
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(500)).await;
    harness.send(usage(2)).await;
    tokio::time::advance(Duration::from_millis(499)).await;
    tokio::task::yield_now().await;
    assert_eq!(harness.mock.count(), 0);
    tokio::time::advance(Duration::from_millis(1)).await;
    harness.mock.wait_for(1).await;
    let seen = harness.mock.take();
    assert_eq!(seen[0].numbers(), [1, 2]);
    assert_eq!(seen[0].json()["type"], "usage");

    // A new batch starts its own interval.
    let start = Instant::now();
    harness.send(usage(3)).await;
    harness.mock.wait_for(1).await;
    let seen = harness.mock.take();
    assert_eq!(seen[0].numbers(), [3]);
    assert_eq!(seen[0].at - start, Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn order_is_kept_and_kinds_are_batched_separately() {
    let mut config = mock_config();
    config.batch_max_events = 4;
    let harness = Harness::start(&config, Mock::default());
    for event in [
        usage(0),
        usage(1),
        event(EventKind::Audit, 2),
        event(EventKind::Audit, 3),
        usage(4),
    ] {
        harness.send(event).await;
    }
    for n in 5..20 {
        harness.send(usage(n)).await;
    }
    harness.mock.wait_for(6).await;
    let seen = harness.mock.take();
    let batches: Vec<_> = seen
        .iter()
        .map(|seen| {
            (
                seen.json()["type"].as_str().unwrap().to_owned(),
                seen.numbers(),
            )
        })
        .collect();
    assert_eq!(
        batches,
        [
            ("usage".to_owned(), vec![0, 1]),
            ("audit".to_owned(), vec![2, 3]),
            ("usage".to_owned(), vec![4, 5, 6, 7]),
            ("usage".to_owned(), vec![8, 9, 10, 11]),
            ("usage".to_owned(), vec![12, 13, 14, 15]),
            ("usage".to_owned(), vec![16, 17, 18, 19]),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn retries_back_off_with_a_stable_delivery_id() {
    let mock = Mock::replying([
        Ok(status(500)),
        Err(TransportError::Connect),
        Err(TransportError::Timeout),
        Ok(status(503)),
        Ok(status(200)),
    ]);
    let mut config = mock_config();
    config.batch_max_events = 1;
    let harness = Harness::start(&config, mock);
    let start = Instant::now();
    harness.send(usage(1)).await;
    harness.mock.wait_for(5).await;
    let seen = harness.mock.take();
    let offsets: Vec<_> = seen
        .iter()
        .map(|seen| (seen.at - start).as_secs())
        .collect();
    assert_eq!(offsets, [0, 1, 3, 7, 15]);
    let id = seen[0].header(ID_HEADER);
    assert!(Uuid::parse_str(&id).is_ok());
    assert!(seen.iter().all(|seen| seen.header(ID_HEADER) == id));
    assert!(seen.iter().all(|other| other.body == seen[0].body));
    assert_eq!(harness.deliveries("retried"), "4");
    assert_eq!(harness.deliveries("success"), "1");
    assert_eq!(harness.dropped(), "0");

    // The next delivery has a new id.
    harness.send(usage(2)).await;
    harness.mock.wait_for(1).await;
    assert_ne!(harness.mock.take()[0].header(ID_HEADER), id);
}

#[tokio::test(start_paused = true)]
async fn retry_after_is_honored_up_to_the_cap() {
    let mock = Mock::replying([
        Ok(status_after(429, 5)),
        Ok(status_after(503, 600)),
        Ok(status_after(408, 0)),
        Ok(status(200)),
    ]);
    let mut config = mock_config();
    config.batch_max_events = 1;
    let harness = Harness::start(&config, mock);
    let start = Instant::now();
    harness.send(usage(1)).await;
    harness.mock.wait_for(4).await;
    let offsets: Vec<_> = harness
        .mock
        .take()
        .iter()
        .map(|seen| (seen.at - start).as_secs())
        .collect();
    // 5 s, then 600 s capped at 60 s, then 0 s.
    assert_eq!(offsets, [0, 5, 65, 65]);
    assert_eq!(harness.deliveries("success"), "1");
}

#[tokio::test(start_paused = true)]
async fn batches_are_dropped_after_max_retries() {
    let mock = Mock::replying((0..6).map(|_| Ok(status(500))));
    let mut config = mock_config();
    config.batch_max_events = 2;
    config.max_retries = 2;
    let harness = Harness::start(&config, mock);
    harness.send(usage(1)).await;
    harness.send(usage(2)).await;
    harness.mock.wait_for(3).await;
    // The next batch is sent only after the failed one is given up.
    harness.send(usage(3)).await;
    harness.send(usage(4)).await;
    harness.mock.wait_for(6).await;
    let seen = harness.mock.take();
    assert_eq!(seen[2].numbers(), [1, 2]);
    assert_eq!(seen[3].numbers(), [3, 4]);
    assert_eq!(harness.deliveries("retried"), "4");
    assert_eq!(harness.deliveries("failed"), "2");
    assert_eq!(harness.dropped(), "4");

    let mut config = mock_config();
    config.batch_max_events = 1;
    config.max_retries = 0;
    let harness = Harness::start(&config, Mock::replying([Ok(status(502))]));
    harness.send(usage(1)).await;
    harness.mock.wait_for(1).await;
    harness.send(usage(2)).await;
    harness.mock.wait_for(2).await;
    assert_eq!(harness.deliveries("retried"), "0");
    assert_eq!(harness.deliveries("failed"), "1");
    assert_eq!(harness.deliveries("success"), "1");
}

#[tokio::test(start_paused = true)]
async fn client_errors_other_than_408_and_429_are_permanent() {
    for code in [400, 401, 403, 404, 410, 413, 422, 499] {
        let mut config = mock_config();
        config.batch_max_events = 2;
        let harness = Harness::start(&config, Mock::replying([Ok(status_after(code, 1))]));
        harness.send(usage(1)).await;
        harness.send(usage(2)).await;
        harness.mock.wait_for(1).await;
        tokio::time::sleep(Duration::from_secs(120)).await;
        assert_eq!(harness.mock.count(), 1, "{code}");
        assert_eq!(harness.deliveries("rejected"), "1", "{code}");
        assert_eq!(harness.deliveries("retried"), "0", "{code}");
        assert_eq!(harness.dropped(), "2", "{code}");
    }
    for code in [408, 429, 500, 599, 302] {
        let mut config = mock_config();
        config.batch_max_events = 1;
        let harness = Harness::start(&config, Mock::replying([Ok(status(code))]));
        harness.send(usage(1)).await;
        harness.mock.wait_for(2).await;
        assert_eq!(harness.deliveries("retried"), "1", "{code}");
        assert_eq!(harness.deliveries("success"), "1", "{code}");
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_flushes_queued_events_immediately() {
    let mut config = mock_config();
    config.batch_max_events = 3;
    config.flush = Duration::from_secs(60);
    let harness = Harness::start(&config, Mock::default());
    for n in 0..5 {
        harness.send(usage(n)).await;
    }
    harness.send(event(EventKind::Audit, 5)).await;
    let start = Instant::now();
    let harness = harness.shutdown(start + Duration::from_secs(30)).await;
    assert_eq!(Instant::now(), start);
    let numbers: Vec<_> = harness.mock.take().iter().map(Seen::numbers).collect();
    assert_eq!(numbers, [vec![0, 1, 2], vec![3, 4], vec![5]]);
    // Nothing is accepted after shutdown.
    assert!(harness.sender.try_send(usage(6)).is_err());
}

#[tokio::test(start_paused = true)]
async fn shutdown_gives_up_at_the_deadline_and_counts_drops() {
    let mock = Mock::replying((0..100).map(|_| Ok(status(503))));
    let mut config = mock_config();
    config.batch_max_events = 2;
    let harness = Harness::start(&config, mock);
    let start = Instant::now();
    for n in 0..5 {
        harness.send(usage(n)).await;
    }
    harness.mock.wait_for(1).await;
    let harness = harness.shutdown(start + Duration::from_millis(2_500)).await;
    // Attempts continue until a retry would pass the deadline: the first
    // batch at 0 s and 1 s, the second at 1 s and 2 s, the third at 2 s.
    assert!(Instant::now() <= start + Duration::from_millis(2_500));
    let offsets: Vec<_> = harness
        .mock
        .take()
        .iter()
        .map(|seen| (seen.at - start).as_millis())
        .collect();
    assert_eq!(offsets, [0, 1_000, 1_000, 2_000, 2_000]);
    assert_eq!(harness.dropped(), "5");
    assert_eq!(harness.deliveries("failed"), "3");
}

#[tokio::test(start_paused = true)]
async fn a_full_queue_drops_and_counts_events_without_waiting() {
    let metrics = Metrics::default();
    let (sender, mut receiver) = mpsc::channel(2);
    let queue = Queue {
        name: Arc::from("billing"),
        sender,
        drops: Arc::default(),
        counters: metrics.webhook("billing"),
    };
    for n in 0..10 {
        queue.offer(usage(n));
    }
    assert_eq!(&*receiver.try_recv().unwrap().json, r#"{"n":0}"#);
    assert_eq!(&*receiver.try_recv().unwrap().json, r#"{"n":1}"#);
    assert!(receiver.try_recv().is_err());
    let text = metrics.render(|_| 0);
    assert_eq!(
        value(
            &text,
            r#"narada_webhook_events_dropped_total{webhook="billing"}"#
        )
        .as_deref(),
        Some("8")
    );
}

#[tokio::test(start_paused = true)]
async fn dropped_events_are_warned_at_most_once_per_minute() {
    if !is_isolated_child("webhooks::tests::dropped_events_are_warned_at_most_once_per_minute") {
        return;
    }
    let log = LogBuffer::default();
    let metrics = Metrics::default();
    let (sender, _receiver) = mpsc::channel(1);
    let queue = Queue {
        name: Arc::from("billing"),
        sender,
        drops: Arc::default(),
        counters: metrics.webhook("billing"),
    };
    async {
        for n in 0..5 {
            queue.offer(usage(n));
        }
        tokio::time::advance(Duration::from_secs(60)).await;
        queue.offer(usage(5));
    }
    .with_subscriber(log.subscriber())
    .await;
    let warnings: Vec<Value> = log
        .text()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|line: &Value| line["fields"]["message"] == "Webhook events dropped")
        .collect();
    assert_eq!(warnings.len(), 2);
    for (warning, dropped) in warnings.iter().zip([1, 4]) {
        assert_eq!(warning["level"], "WARN");
        assert_eq!(warning["fields"]["dropped"], dropped);
        assert_eq!(warning["fields"]["sink"], "webhook");
        assert_eq!(warning["fields"]["webhook"], "billing");
        assert_eq!(warning["fields"]["reason"], "queue_full");
    }
}

/// A local HTTP receiver: records each request's headers and raw body and
/// answers with the next scripted status (then `200`).
struct Receiver {
    address: SocketAddr,
    requests: mpsc::Receiver<(HeaderMap, Vec<u8>)>,
    task: JoinHandle<()>,
}

impl Receiver {
    async fn start(statuses: Vec<u16>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (sender, requests) = mpsc::channel(64);
        let statuses = Arc::new(Mutex::new(VecDeque::from(statuses)));
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let sender = sender.clone();
                let statuses = Arc::clone(&statuses);
                tokio::spawn(async move {
                    let mut stream = BufReader::new(stream);
                    let mut headers = HeaderMap::new();
                    let mut length = 0;
                    let mut line = String::new();
                    stream.read_line(&mut line).await.unwrap();
                    loop {
                        line.clear();
                        stream.read_line(&mut line).await.unwrap();
                        if line == "\r\n" {
                            break;
                        }
                        let (name, value) = line.trim_end().split_once(':').unwrap();
                        let name: axum::http::HeaderName = name.parse().unwrap();
                        if name == "content-length" {
                            length = value.trim().parse().unwrap();
                        }
                        headers.insert(name, value.trim().parse().unwrap());
                    }
                    let mut body = vec![0; length];
                    stream.read_exact(&mut body).await.unwrap();
                    sender.send((headers, body)).await.unwrap();
                    let status = statuses.lock().unwrap().pop_front().unwrap_or(200);
                    let reply = format!(
                        "HTTP/1.1 {status} X\r\nRetry-After: 0\r\nConnection: close\r\n\
                         Content-Length: 22\r\n\r\nbody-sentinel-response"
                    );
                    stream.get_mut().write_all(reply.as_bytes()).await.unwrap();
                    stream.get_mut().shutdown().await.ok();
                });
            }
        });
        Self {
            address,
            requests,
            task,
        }
    }

    fn url(&self) -> String {
        format!("http://{}/{URL_SENTINEL}", self.address)
    }

    async fn next(&mut self) -> (HeaderMap, Vec<u8>) {
        tokio::time::timeout(Duration::from_secs(10), self.requests.recv())
            .await
            .unwrap()
            .unwrap()
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn usage_event(attempt: u32) -> UsageEvent {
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
        rule: None,
        deployment_model: None,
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

/// Recomputes the signature from the raw bytes received, as a receiver
/// would, and checks that the timestamp is current.
fn verify(headers: &HeaderMap, body: &[u8]) {
    let timestamp = headers[TIMESTAMP_HEADER].to_str().unwrap();
    let seconds: u64 = timestamp.parse().unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    assert!(now.abs_diff(seconds) <= 60);
    let key = hmac::Key::new(hmac::HMAC_SHA256, SECRET.as_bytes());
    let mut message = format!("{timestamp}.").into_bytes();
    message.extend_from_slice(body);
    let expected = format!("v1={}", hex(hmac::sign(&key, &message).as_ref()));
    assert_eq!(headers[SIGNATURE_HEADER].to_str().unwrap(), expected);
    let key = hmac::Key::new(hmac::HMAC_SHA256, b"another-secret");
    let other = format!("v1={}", hex(hmac::sign(&key, &message).as_ref()));
    assert_ne!(headers[SIGNATURE_HEADER].to_str().unwrap(), other);
}

#[tokio::test]
async fn usage_and_audit_events_are_signed_and_delivered_over_http() {
    let mut receiver = Receiver::start(vec![503]).await;
    let mut config = config(&receiver.url());
    config.flush = Duration::from_millis(50);
    let metrics = Metrics::default();
    let webhooks = Webhooks::start(&[config], &metrics).unwrap();
    let sink = UsageSink::log_only().with_recorder(webhooks.usage_recorder().unwrap());
    sink.emit(&usage_event(1));
    sink.emit(&usage_event(2));

    let (first, first_body) = receiver.next().await;
    let (headers, body) = receiver.next().await;
    // The retry after the `503` sends the same delivery, signed again.
    assert_eq!(body, first_body);
    assert_eq!(headers[ID_HEADER], first[ID_HEADER]);
    for (headers, body) in [(&first, &first_body), (&headers, &body)] {
        assert_eq!(headers["content-type"], "application/json");
        verify(headers, body);
    }
    let expected = format!(
        r#"{{"type":"usage","events":[{},{}]}}"#,
        usage_event(1).to_json_line().trim_end(),
        usage_event(2).to_json_line().trim_end()
    );
    assert_eq!(String::from_utf8(body).unwrap(), expected);

    let audit = AuditEvent {
        id: 7,
        timestamp_ms: 1_796_904_000_123,
        actor: "ops".to_owned(),
        action: "model.put".to_owned(),
        target_type: "model".to_owned(),
        target_id: "fast".to_owned(),
        fields: vec!["deployments".to_owned()],
    };
    webhooks.audit_publisher().unwrap().publish(&audit);
    let (headers, body) = receiver.next().await;
    verify(&headers, &body);
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["type"], "audit");
    assert_eq!(body["events"][0], crate::admin::audit_json(&audit));
    assert_eq!(body["events"][0]["id"], 7);
    assert_eq!(body["events"][0]["timestamp"], "2026-12-10T12:00:00.123Z");

    webhooks
        .shutdown(Instant::now() + Duration::from_secs(5))
        .await;
    let text = metrics.render(|_| 0);
    for (series, expected) in [
        (
            r#"narada_webhook_deliveries_total{webhook="billing",result="success"}"#,
            "2",
        ),
        (
            r#"narada_webhook_deliveries_total{webhook="billing",result="retried"}"#,
            "1",
        ),
        (
            r#"narada_webhook_events_dropped_total{webhook="billing"}"#,
            "0",
        ),
    ] {
        assert_eq!(value(&text, series).as_deref(), Some(expected), "{series}");
    }
}

#[tokio::test]
async fn webhooks_subscribe_only_to_their_events() {
    let mut usage_only = config("https://usage.example.com/hook");
    usage_only.events = vec![EventKind::Usage];
    let metrics = Metrics::default();
    let webhooks = Webhooks::start(std::slice::from_ref(&usage_only), &metrics).unwrap();
    assert!(webhooks.usage_recorder().is_some());
    assert!(webhooks.audit_publisher().is_none());
    webhooks.shutdown(Instant::now()).await;

    let webhooks = Webhooks::start(&[], &metrics).unwrap();
    assert!(webhooks.usage_recorder().is_none());
    assert!(webhooks.audit_publisher().is_none());

    usage_only.secret = None;
    assert!(Webhooks::start(&[usage_only], &metrics).is_err());
}

#[test]
fn logs_never_hold_the_url_secret_or_response_bodies() {
    if !is_isolated_child("webhooks::tests::logs_never_hold_the_url_secret_or_response_bodies") {
        return;
    }
    let log = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_max_level(tracing::Level::TRACE)
        .with_writer({
            let log = log.clone();
            move || log.clone()
        })
        .finish();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dispatch = tracing::Dispatch::new(subscriber);
    // Spawned workers run on this thread and use its default subscriber.
    tracing::dispatcher::with_default(&dispatch, || {
        runtime.block_on(async {
            let mut receiver = Receiver::start(vec![500, 400]).await;
            let mut config = config(&receiver.url());
            config.batch_max_events = 1;
            let metrics = Metrics::default();
            let webhooks = Webhooks::start(&[config], &metrics).unwrap();
            let recorder = webhooks.usage_recorder().unwrap();
            recorder.record(&usage_event(1));
            receiver.next().await;
            receiver.next().await;
            webhooks
                .shutdown(Instant::now() + Duration::from_secs(5))
                .await;
        });
    });
    // Narada's own events; dependencies log at debug and trace only.
    let text: String = log
        .text()
        .lines()
        .filter(|line| line.contains(r#""target":"narada"#))
        .collect();
    assert!(text.contains("Webhook delivery rejected"), "{text}");
    assert!(text.contains("Webhook events dropped"), "{text}");
    for secret in [URL_SENTINEL, "127.0.0.1", SECRET, "body-sentinel-response"] {
        assert!(!text.contains(secret), "{secret} in {text}");
    }
}
