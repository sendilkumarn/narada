//! Batching, signing, and delivery for one webhook.
//!
//! One worker per webhook takes events from its queue into a batch of one
//! kind, sends the batch when it is full, when `flush_millis` has passed
//! since its first event, or when an event of the other kind arrives, and
//! waits for the delivery to end before taking more events. Each delivery
//! has one id; every attempt is signed with its own timestamp. Failed
//! attempts are retried after 1 s, doubling to at most 60 s (or after the
//! receiver's `retry-after` seconds, capped at 60 s), at most `max_retries`
//! times. A `4xx` other than `408` and `429` is permanent.

use std::{
    future::Future,
    pin::pin,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, HeaderValue, Method, Request, StatusCode, Uri, header},
};
use http_body_util::{BodyExt, Limited};
use ring::hmac;
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, sleep, sleep_until, timeout, timeout_at},
};
use uuid::Uuid;

use super::{Event, EventKind, WebhookConfig, record_drops};
use crate::{
    access::keys::to_hex,
    config::Secret,
    metering::sink::Drops,
    observability::metrics::{WebhookCounters, WebhookResult},
    transport::{Transport, TransportError},
};

/// The first retry delay; each later one doubles.
pub(super) const FIRST_BACKOFF: Duration = Duration::from_secs(1);
/// The longest wait between attempts, including `retry-after`.
pub(super) const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// How long before the shutdown deadline workers stop delivering, so that
/// they can count what they drop.
pub(super) const SHUTDOWN_MARGIN: Duration = Duration::from_millis(100);
/// Idle connections to a receiver are kept this long.
pub(super) const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(90);
/// Response body bytes read (and discarded) so that a connection can be
/// reused; larger bodies close it.
const MAX_DRAINED_BODY: usize = 64 * 1024;

pub(super) const ID_HEADER: &str = "narada-webhook-id";
pub(super) const TIMESTAMP_HEADER: &str = "narada-webhook-timestamp";
pub(super) const SIGNATURE_HEADER: &str = "narada-webhook-signature";

/// What a receiver answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Reply {
    pub(super) status: StatusCode,
    /// `retry-after` in delta seconds, if present and valid.
    pub(super) retry_after: Option<Duration>,
}

/// Sends one delivery attempt. Implemented over the shared transport, and
/// by tests in memory.
pub(super) trait Client: Send + Sync + 'static {
    fn send(
        &self,
        request: Request<Body>,
    ) -> impl Future<Output = Result<Reply, TransportError>> + Send;
}

/// The shared hyper/rustls transport, with the webhook's timeout covering
/// the whole attempt.
pub(super) struct HttpClient {
    transport: Transport,
    timeout: Duration,
}

impl HttpClient {
    pub(super) fn new(transport: Transport, timeout: Duration) -> Self {
        Self { transport, timeout }
    }
}

impl Client for HttpClient {
    async fn send(&self, request: Request<Body>) -> Result<Reply, TransportError> {
        let attempt = async {
            let response = self.transport.send(request).await?;
            let reply = Reply {
                status: response.status(),
                retry_after: retry_after(response.headers()),
            };
            // The body is never logged or kept; reading a small one lets the
            // connection return to the pool.
            Limited::new(response.into_body(), MAX_DRAINED_BODY)
                .collect()
                .await
                .ok();
            Ok(reply)
        };
        timeout(self.timeout, attempt)
            .await
            .unwrap_or(Err(TransportError::Timeout))
    }
}

/// `retry-after` as delta seconds; HTTP dates are ignored.
pub(super) fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let value = headers.get(header::RETRY_AFTER)?.to_str().ok()?;
    value.trim().parse().ok().map(Duration::from_secs)
}

/// The delay before retry number `retry` (zero-based): 1 s doubling,
/// capped at 60 s.
pub(super) fn backoff(retry: u32) -> Duration {
    FIRST_BACKOFF
        .checked_mul(2u32.saturating_pow(retry))
        .map_or(MAX_BACKOFF, |delay| delay.min(MAX_BACKOFF))
}

/// `v1=<hex HMAC-SHA256 of "<timestamp>.<body>">`.
pub(super) fn signature(key: &hmac::Key, timestamp: u64, body: &[u8]) -> String {
    let mut context = hmac::Context::with_key(key);
    context.update(timestamp.to_string().as_bytes());
    context.update(b".");
    context.update(body);
    let tag = context.sign();
    let mut digest = [0; 32];
    digest.copy_from_slice(tag.as_ref());
    format!("v1={}", to_hex(&digest))
}

/// `{"type":"<kind>","events":[…]}` from the events' JSON objects.
pub(super) fn payload(kind: EventKind, events: &[Arc<str>]) -> Bytes {
    let length = events.iter().map(|event| event.len() + 1).sum::<usize>() + 32;
    let mut body = String::with_capacity(length);
    body.push_str(r#"{"type":""#);
    body.push_str(kind.as_str());
    body.push_str(r#"","events":["#);
    for (index, event) in events.iter().enumerate() {
        if index > 0 {
            body.push(',');
        }
        body.push_str(event);
    }
    body.push_str("]}");
    Bytes::from(body)
}

fn permanent(status: StatusCode) -> bool {
    status.is_client_error()
        && status != StatusCode::REQUEST_TIMEOUT
        && status != StatusCode::TOO_MANY_REQUESTS
}

fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// The shutdown signal and, once it has arrived, the time to give up.
struct Shutdown {
    stop: oneshot::Receiver<Instant>,
    deadline: Option<Instant>,
}

impl Shutdown {
    fn begin(&mut self, stop: Result<Instant, oneshot::error::RecvError>) {
        // A dropped sender means stop now.
        self.deadline = Some(stop.unwrap_or_else(|_| Instant::now()));
    }

    fn passed(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    /// Runs `future` to completion, or until the deadline once shutdown
    /// has begun (possibly while it runs). `None` means the deadline came.
    async fn bounded<F: Future>(&mut self, future: F) -> Option<F::Output> {
        let mut future = pin!(future);
        loop {
            if let Some(deadline) = self.deadline {
                return timeout_at(deadline, future).await.ok();
            }
            tokio::select! {
                output = &mut future => return Some(output),
                stop = &mut self.stop => self.begin(stop),
            }
        }
    }
}

/// One webhook's batching and delivery loop.
pub(super) struct Worker<C> {
    name: Arc<str>,
    url: Uri,
    key: hmac::Key,
    client: C,
    batch_max_events: usize,
    flush: Duration,
    max_retries: u32,
    counters: Arc<WebhookCounters>,
    drops: Arc<Mutex<Drops>>,
}

impl<C: Client> Worker<C> {
    pub(super) fn new(
        config: &WebhookConfig,
        secret: &Secret,
        client: C,
        counters: Arc<WebhookCounters>,
        drops: Arc<Mutex<Drops>>,
    ) -> Self {
        Self {
            name: Arc::clone(&config.name),
            url: config.url.clone(),
            key: hmac::Key::new(hmac::HMAC_SHA256, secret.expose().as_bytes()),
            client,
            batch_max_events: config.batch_max_events.max(1),
            flush: config.flush,
            max_retries: config.max_retries,
            counters,
            drops,
        }
    }

    /// Delivers queued events until shutdown (`stop` carries the time to
    /// give up) or until every sender is gone and the queue is empty.
    pub(super) async fn run(
        self,
        mut receiver: mpsc::Receiver<Event>,
        stop: oneshot::Receiver<Instant>,
    ) {
        let mut shutdown = Shutdown {
            stop,
            deadline: None,
        };
        let mut batch: Vec<Arc<str>> = Vec::new();
        let mut kind = EventKind::Usage;
        let mut flush_at: Option<Instant> = None;
        let mut carried: Option<Event> = None;
        let mut closed = false;
        loop {
            if shutdown.deadline.is_some() && !closed {
                // Refuse new events but deliver those already queued.
                receiver.close();
                closed = true;
            }
            let next = if let Some(event) = carried.take() {
                Some(event)
            } else if shutdown.deadline.is_some() {
                receiver.recv().await
            } else {
                tokio::select! {
                    biased;
                    stop = &mut shutdown.stop => {
                        shutdown.begin(stop);
                        continue;
                    }
                    () = sleep_until(flush_at.unwrap_or_else(Instant::now)), if flush_at.is_some() => {
                        flush_at = None;
                        self.deliver(kind, std::mem::take(&mut batch), &mut shutdown).await;
                        continue;
                    }
                    event = receiver.recv() => event,
                }
            };
            let Some(event) = next else {
                if !batch.is_empty() {
                    self.deliver(kind, batch, &mut shutdown).await;
                }
                return;
            };
            if !batch.is_empty() && event.kind != kind {
                // Batches hold one kind; order across kinds is kept.
                carried = Some(event);
                flush_at = None;
                self.deliver(kind, std::mem::take(&mut batch), &mut shutdown)
                    .await;
                continue;
            }
            if batch.is_empty() {
                kind = event.kind;
                flush_at = Some(Instant::now() + self.flush);
            }
            batch.push(event.json);
            if batch.len() >= self.batch_max_events {
                flush_at = None;
                self.deliver(kind, std::mem::take(&mut batch), &mut shutdown)
                    .await;
            }
        }
    }

    fn request(&self, id: &str, timestamp: u64, body: &Bytes) -> Option<Request<Body>> {
        Request::builder()
            .method(Method::POST)
            .uri(self.url.clone())
            .header(header::CONTENT_TYPE, "application/json")
            .header(ID_HEADER, id)
            .header(TIMESTAMP_HEADER, timestamp)
            .header(
                SIGNATURE_HEADER,
                HeaderValue::from_str(&signature(&self.key, timestamp, body)).ok()?,
            )
            .body(Body::from(body.clone()))
            .ok()
    }

    /// Delivers one batch with retries; drops and counts it on failure.
    async fn deliver(&self, kind: EventKind, events: Vec<Arc<str>>, shutdown: &mut Shutdown) {
        if events.is_empty() {
            return;
        }
        let body = payload(kind, &events);
        let id = Uuid::new_v4().to_string();
        let mut retries = 0;
        loop {
            if shutdown.passed() {
                return self.drop_batch(events.len(), WebhookResult::Failed, "shutdown");
            }
            let Some(request) = self.request(&id, unix_seconds(), &body) else {
                return self.drop_batch(events.len(), WebhookResult::Failed, "invalid_request");
            };
            let sent = shutdown
                .bounded(self.client.send(request))
                .await
                .unwrap_or(Err(TransportError::Timeout));
            let retry_after = match sent {
                Ok(reply) if reply.status.is_success() => {
                    self.counters.delivery(WebhookResult::Success);
                    tracing::debug!(
                        webhook = %self.name,
                        events = events.len(),
                        retries,
                        "Webhook delivered"
                    );
                    return;
                }
                Ok(reply) if permanent(reply.status) => {
                    tracing::debug!(
                        webhook = %self.name,
                        status = reply.status.as_u16(),
                        "Webhook delivery rejected"
                    );
                    return self.drop_batch(events.len(), WebhookResult::Rejected, "rejected");
                }
                Ok(reply) => {
                    tracing::debug!(
                        webhook = %self.name,
                        status = reply.status.as_u16(),
                        "Webhook delivery attempt failed"
                    );
                    reply.retry_after
                }
                Err(error) => {
                    tracing::debug!(
                        webhook = %self.name,
                        error = %error,
                        "Webhook delivery attempt failed"
                    );
                    None
                }
            };
            if retries >= self.max_retries {
                return self.drop_batch(events.len(), WebhookResult::Failed, "retries_exhausted");
            }
            let delay = retry_after
                .unwrap_or_else(|| backoff(retries))
                .min(MAX_BACKOFF);
            if shutdown
                .deadline
                .is_some_and(|deadline| Instant::now() + delay >= deadline)
            {
                return self.drop_batch(events.len(), WebhookResult::Failed, "shutdown");
            }
            self.counters.delivery(WebhookResult::Retried);
            if shutdown.bounded(sleep(delay)).await.is_none() {
                return self.drop_batch(events.len(), WebhookResult::Failed, "shutdown");
            }
            retries += 1;
        }
    }

    fn drop_batch(&self, events: usize, result: WebhookResult, reason: &'static str) {
        self.counters.delivery(result);
        self.counters.dropped(events);
        record_drops(&self.drops, &self.name, events, reason);
    }
}
