//! A closed-loop HTTP/1 load generator.
//!
//! Each of `concurrency` workers owns one keep-alive connection and sends
//! one request at a time, starting the next as soon as the previous response
//! body has been read. Requests that start during the warmup are not
//! recorded; requests that start during the measured window are recorded
//! even if they finish after it.

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use clap::ValueEnum;
use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, Uri,
    body::Bytes,
    client::conn::http1::{self, SendRequest},
    header::{AUTHORIZATION, CONTENT_TYPE, HOST, HeaderValue},
};
use hyper_util::rt::TokioIo;
use serde::Serialize;
use serde_json::json;
use tokio::{net::TcpStream, time::timeout};

use crate::stats::{self, Summary};

/// The request a worker sends.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Shape {
    /// OpenAI Chat Completions to an OpenAI model (native passthrough).
    Openai,
    /// Anthropic Messages to an Anthropic model (native passthrough).
    Anthropic,
    /// OpenAI Chat Completions to an alias with an Anthropic deployment.
    Translated,
}

/// Models used by each request shape.
#[derive(Clone, Debug)]
pub struct Models {
    pub openai: String,
    pub anthropic: String,
    pub alias: String,
}

impl Default for Models {
    fn default() -> Self {
        Self {
            openai: "gpt-bench".to_owned(),
            anthropic: "claude-bench".to_owned(),
            alias: "bench-claude".to_owned(),
        }
    }
}

/// Load generator settings.
#[derive(Clone, Debug)]
pub struct LoadConfig {
    /// Base URL such as `http://127.0.0.1:4000`.
    pub target: String,
    pub key: String,
    pub shape: Shape,
    pub stream: bool,
    pub concurrency: usize,
    pub warmup: Duration,
    pub duration: Duration,
    pub seed: u64,
    pub models: Models,
    pub max_tokens: u32,
    /// Words in each generated user message.
    pub prompt_words: usize,
    pub request_timeout: Duration,
}

/// The result of one load run.
#[derive(Clone, Debug, Serialize)]
pub struct RunReport {
    pub target: String,
    pub shape: Shape,
    pub stream: bool,
    pub concurrency: usize,
    pub warmup_secs: f64,
    pub duration_secs: f64,
    pub seed: u64,
    /// Requests started in the measured window.
    pub requests: u64,
    pub successes: u64,
    pub errors: u64,
    /// Error counts by kind, such as `status_429`, `transport`, or `timeout`.
    pub error_kinds: BTreeMap<String, u64>,
    /// Successful requests per second of the measured window.
    pub throughput_rps: f64,
    pub response_bytes: u64,
    /// Time until the response body was fully read, for successful requests.
    pub latency_ms: Option<Summary>,
    /// Time until the first non-empty body chunk, for successful streams.
    pub ttfb_ms: Option<Summary>,
}

/// A small deterministic generator (SplitMix64).
#[derive(Clone, Debug)]
pub struct SplitMix64(u64);

impl SplitMix64 {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

const WORDS: [&str; 16] = [
    "gateway", "latency", "stream", "token", "model", "request", "budget", "route", "alias",
    "provider", "header", "metric", "trace", "limit", "usage", "price",
];

/// Builds a request body for `shape`, with a seeded user message.
pub fn request_body(config: &LoadConfig, rng: &mut SplitMix64) -> Bytes {
    let mut text = String::with_capacity(config.prompt_words * 8);
    for i in 0..config.prompt_words {
        if i > 0 {
            text.push(' ');
        }
        let index = usize::try_from(rng.next_u64() % WORDS.len() as u64).unwrap_or(0);
        text.push_str(WORDS[index]);
    }
    let model = match config.shape {
        Shape::Openai => &config.models.openai,
        Shape::Anthropic => &config.models.anthropic,
        Shape::Translated => &config.models.alias,
    };
    let body = json!({
        "model": model,
        "max_tokens": config.max_tokens,
        "stream": config.stream,
        "messages": [{"role": "user", "content": text}],
    });
    Bytes::from(body.to_string())
}

/// The parsed target: socket address, `Host` header, and path prefix.
#[derive(Clone, Debug)]
struct Target {
    addr: SocketAddr,
    host: HeaderValue,
    prefix: String,
}

async fn resolve(target: &str) -> Result<Target> {
    let uri: Uri = target.parse().context("target is not a valid URL")?;
    if uri.scheme_str() != Some("http") {
        bail!("target must be an http:// URL");
    }
    let authority = uri.authority().context("target has no host")?;
    let port = authority.port_u16().unwrap_or(80);
    let addr = tokio::net::lookup_host((authority.host(), port))
        .await
        .context("could not resolve the target host")?
        .next()
        .context("the target host has no address")?;
    let host = HeaderValue::from_str(authority.as_str()).context("invalid target host")?;
    let prefix = uri.path().trim_end_matches('/').to_owned();
    Ok(Target { addr, host, prefix })
}

async fn connect(addr: SocketAddr) -> Result<SendRequest<Full<Bytes>>> {
    let stream = TcpStream::connect(addr).await?;
    stream.set_nodelay(true)?;
    let (sender, connection) = http1::handshake(TokioIo::new(stream)).await?;
    // One connection task per worker; it ends when the sender is dropped.
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(sender)
}

fn build_request(
    config: &LoadConfig,
    target: &Target,
    body: Bytes,
) -> Result<Request<Full<Bytes>>> {
    let path = match config.shape {
        Shape::Openai | Shape::Translated => "/v1/chat/completions",
        Shape::Anthropic => "/v1/messages",
    };
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(format!("{}{path}", target.prefix))
        .header(HOST, target.host.clone())
        .header(CONTENT_TYPE, "application/json");
    builder = match config.shape {
        Shape::Openai | Shape::Translated => {
            builder.header(AUTHORIZATION, format!("Bearer {}", config.key))
        }
        Shape::Anthropic => builder
            .header("x-api-key", config.key.as_str())
            .header("anthropic-version", "2023-06-01"),
    };
    Ok(builder.body(Full::new(body))?)
}

/// What one request produced.
#[derive(Debug, PartialEq, Eq)]
pub struct Exchange {
    pub latency: Duration,
    pub ttfb: Option<Duration>,
    pub bytes: u64,
}

/// Why one request failed, and whether its connection is still usable.
#[derive(Debug, PartialEq, Eq)]
pub struct Failure {
    pub kind: String,
    pub reconnect: bool,
}

impl Failure {
    fn new(kind: impl Into<String>, reconnect: bool) -> Self {
        Self {
            kind: kind.into(),
            reconnect,
        }
    }
}

/// Checks that a successful body looks complete for its shape.
pub fn body_is_complete(shape: Shape, stream: bool, first: Option<u8>, tail: &[u8]) -> bool {
    let contains = |needle: &[u8]| tail.windows(needle.len()).any(|w| w == needle);
    match (stream, shape) {
        (false, _) => first == Some(b'{'),
        (true, Shape::Openai | Shape::Translated) => contains(b"[DONE]"),
        (true, Shape::Anthropic) => contains(b"message_stop"),
    }
}

const TAIL_BYTES: usize = 64;

async fn exchange(
    sender: &mut SendRequest<Full<Bytes>>,
    request: Request<Full<Bytes>>,
    config: &LoadConfig,
    started: Instant,
) -> Result<Exchange, Failure> {
    sender
        .ready()
        .await
        .map_err(|_| Failure::new("transport", true))?;
    let response = sender
        .send_request(request)
        .await
        .map_err(|_| Failure::new("transport", true))?;
    let status = response.status();
    let mut body = response.into_body();
    let mut ttfb = None;
    let mut bytes = 0u64;
    let mut first = None;
    let mut tail: Vec<u8> = Vec::with_capacity(TAIL_BYTES * 2);
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| Failure::new("body", true))?;
        if let Some(data) = frame.data_ref()
            && !data.is_empty()
        {
            ttfb.get_or_insert_with(|| started.elapsed());
            if first.is_none() {
                first = data.first().copied();
            }
            bytes += data.len() as u64;
            tail.extend_from_slice(&data[data.len().saturating_sub(TAIL_BYTES)..]);
            if tail.len() > TAIL_BYTES {
                tail.drain(..tail.len() - TAIL_BYTES);
            }
        }
    }
    let latency = started.elapsed();
    if !status.is_success() {
        return Err(Failure::new(format!("status_{}", status.as_u16()), false));
    }
    if !body_is_complete(config.shape, config.stream, first, &tail) {
        return Err(Failure::new("incomplete_body", false));
    }
    Ok(Exchange {
        latency,
        ttfb: config.stream.then_some(ttfb).flatten(),
        bytes,
    })
}

#[derive(Default)]
struct WorkerStats {
    requests: u64,
    latencies: Vec<u64>,
    ttfbs: Vec<u64>,
    bytes: u64,
    errors: BTreeMap<String, u64>,
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

async fn worker(
    id: u64,
    config: Arc<LoadConfig>,
    target: Arc<Target>,
    measure_start: Instant,
    end: Instant,
) -> WorkerStats {
    let mut rng = SplitMix64::new(config.seed ^ (id + 1).wrapping_mul(0xA076_1D64_78BD_642F));
    let mut stats = WorkerStats::default();
    let mut sender: Option<SendRequest<Full<Bytes>>> = None;
    loop {
        let now = Instant::now();
        if now >= end {
            break;
        }
        let measured = now >= measure_start;
        if sender.is_none() {
            match timeout(config.request_timeout, connect(target.addr)).await {
                Ok(Ok(connected)) => sender = Some(connected),
                Ok(Err(_)) | Err(_) => {
                    if measured {
                        stats.requests += 1;
                        *stats.errors.entry("connect".to_owned()).or_default() += 1;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    continue;
                }
            }
        }
        let Some(current) = sender.as_mut() else {
            continue;
        };
        let body = request_body(&config, &mut rng);
        let request = match build_request(&config, &target, body) {
            Ok(request) => request,
            Err(_) => {
                *stats.errors.entry("build".to_owned()).or_default() += 1;
                break;
            }
        };
        let started = Instant::now();
        let measured = started >= measure_start;
        let outcome = timeout(
            config.request_timeout,
            exchange(current, request, &config, started),
        )
        .await
        .unwrap_or_else(|_| Err(Failure::new("timeout", true)));
        let closed = current.is_closed();
        let reconnect = match outcome {
            Ok(exchange) => {
                if measured {
                    stats.requests += 1;
                    stats.latencies.push(micros(exchange.latency));
                    if let Some(ttfb) = exchange.ttfb {
                        stats.ttfbs.push(micros(ttfb));
                    }
                    stats.bytes += exchange.bytes;
                }
                false
            }
            Err(failure) => {
                if measured {
                    stats.requests += 1;
                    *stats.errors.entry(failure.kind).or_default() += 1;
                }
                failure.reconnect
            }
        };
        if reconnect || closed {
            sender = None;
        }
    }
    stats
}

/// Runs the load test and summarizes it.
///
/// # Errors
/// Returns an error if the target is invalid or a worker task fails.
pub async fn run(config: LoadConfig) -> Result<RunReport> {
    if config.concurrency == 0 {
        bail!("concurrency must be at least 1");
    }
    if config.duration.is_zero() {
        bail!("duration must be positive");
    }
    let target = Arc::new(resolve(&config.target).await?);
    let config = Arc::new(config);
    let start = Instant::now();
    let measure_start = start + config.warmup;
    let end = measure_start + config.duration;
    let mut handles = Vec::with_capacity(config.concurrency);
    for id in 0..config.concurrency as u64 {
        handles.push(tokio::spawn(worker(
            id,
            Arc::clone(&config),
            Arc::clone(&target),
            measure_start,
            end,
        )));
    }
    let mut total = WorkerStats::default();
    for handle in handles {
        let stats = handle.await.context("a load worker failed")?;
        total.requests += stats.requests;
        total.latencies.extend(stats.latencies);
        total.ttfbs.extend(stats.ttfbs);
        total.bytes += stats.bytes;
        for (kind, count) in stats.errors {
            *total.errors.entry(kind).or_default() += count;
        }
    }
    let successes = total.latencies.len() as u64;
    let errors: u64 = total.errors.values().sum();
    let duration_secs = config.duration.as_secs_f64();
    Ok(RunReport {
        target: config.target.clone(),
        shape: config.shape,
        stream: config.stream,
        concurrency: config.concurrency,
        warmup_secs: config.warmup.as_secs_f64(),
        duration_secs,
        seed: config.seed,
        requests: total.requests,
        successes,
        errors,
        error_kinds: total.errors,
        throughput_rps: stats::round3(successes as f64 / duration_secs),
        response_bytes: total.bytes,
        latency_ms: stats::summarize(&mut total.latencies),
        ttfb_ms: stats::summarize(&mut total.ttfbs),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(crate) fn sample_config(target: String, shape: Shape, stream: bool) -> LoadConfig {
        LoadConfig {
            target,
            key: "bench-test-key-0000".to_owned(),
            shape,
            stream,
            concurrency: 2,
            warmup: Duration::from_millis(50),
            duration: Duration::from_millis(250),
            seed: 7,
            models: Models::default(),
            max_tokens: 64,
            prompt_words: 8,
            request_timeout: Duration::from_secs(5),
        }
    }

    #[test]
    fn seeded_bodies_are_deterministic() {
        let config = sample_config("http://127.0.0.1:1".to_owned(), Shape::Translated, true);
        let mut a = SplitMix64::new(3);
        let mut b = SplitMix64::new(3);
        let first = request_body(&config, &mut a);
        assert_eq!(first, request_body(&config, &mut b));
        assert_ne!(first, request_body(&config, &mut a));
        let value: serde_json::Value = serde_json::from_slice(&first).expect("JSON");
        assert_eq!(value["model"], "bench-claude");
        assert_eq!(value["stream"], true);
        assert_eq!(value["max_tokens"], 64);
        let content = value["messages"][0]["content"].as_str().expect("text");
        assert_eq!(content.split(' ').count(), 8);
    }

    #[test]
    fn completeness_checks_match_shapes() {
        assert!(body_is_complete(Shape::Openai, false, Some(b'{'), b"}"));
        assert!(!body_is_complete(Shape::Openai, false, Some(b'<'), b">"));
        assert!(body_is_complete(
            Shape::Translated,
            true,
            Some(b'd'),
            b"data: [DONE]\n\n"
        ));
        assert!(!body_is_complete(
            Shape::Openai,
            true,
            Some(b'd'),
            b"data: {}\n\n"
        ));
        assert!(body_is_complete(
            Shape::Anthropic,
            true,
            Some(b'e'),
            b"event: message_stop\n"
        ));
    }

    #[test]
    fn report_json_shape() {
        let mut errors = BTreeMap::new();
        errors.insert("status_429".to_owned(), 2);
        let report = RunReport {
            target: "http://127.0.0.1:4000".to_owned(),
            shape: Shape::Translated,
            stream: true,
            concurrency: 4,
            warmup_secs: 1.0,
            duration_secs: 2.0,
            seed: 1,
            requests: 12,
            successes: 10,
            errors: 2,
            error_kinds: errors,
            throughput_rps: 5.0,
            response_bytes: 100,
            latency_ms: stats::summarize(&mut [1000, 2000]),
            ttfb_ms: None,
        };
        let value = serde_json::to_value(&report).expect("serializes");
        assert_eq!(value["shape"], "translated");
        assert_eq!(value["error_kinds"]["status_429"], 2);
        for field in ["samples", "mean", "p50", "p90", "p99", "max"] {
            assert!(value["latency_ms"][field].is_number(), "{field}");
        }
        assert!(value["ttfb_ms"].is_null());
        let keys: Vec<&String> = value.as_object().expect("object").keys().collect();
        assert_eq!(keys.len(), 15);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn runs_against_the_mock() {
        use crate::mock::{self, MockConfig};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("address");
        let mock_config = MockConfig {
            first_byte_latency: Duration::from_millis(1),
            chunks: 3,
            chunk_delay: Duration::from_millis(1),
            response_bytes: 64,
        };
        let server = tokio::spawn(mock::serve(listener, mock_config, 16));
        for (shape, stream) in [
            (Shape::Openai, false),
            (Shape::Openai, true),
            (Shape::Anthropic, false),
            (Shape::Anthropic, true),
        ] {
            let report = run(sample_config(format!("http://{addr}"), shape, stream))
                .await
                .expect("run");
            assert!(report.successes > 0, "{shape:?} {stream}");
            assert_eq!(report.errors, 0, "{:?}", report.error_kinds);
            assert_eq!(report.ttfb_ms.is_some(), stream);
            let latency = report.latency_ms.expect("latency");
            assert!(latency.p50 <= latency.p99 && latency.p99 <= latency.max);
        }
        server.abort();
    }
}
