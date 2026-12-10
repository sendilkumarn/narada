//! A mock OpenAI and Anthropic provider with configurable latency and
//! streaming.
//!
//! The mock serves `POST /v1/chat/completions` (OpenAI Chat Completions) and
//! `POST /v1/messages` (Anthropic Messages), as JSON or as server-sent events
//! when the request sets `"stream": true`. It sleeps for the first-byte
//! latency before sending response headers, then writes stream chunks with a
//! fixed delay between them. Usage is reported the way the real providers
//! report it, so Narada's metering sees realistic bodies.

use std::{
    collections::VecDeque,
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
    time::Duration,
};

use anyhow::Result;
use http_body_util::{BodyExt, Limited};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Body, Bytes, Frame, Incoming, SizeHint},
    header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, HeaderValue},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::Semaphore,
    time::{Sleep, sleep},
};

/// Largest request body the mock reads.
const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
/// Fixed `created` timestamp, so responses are deterministic.
const CREATED: u64 = 1_765_000_000;
const FILLER: &[u8] = b"Narada mock provider response text. ";

/// Response timing and size settings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MockConfig {
    /// Delay before response headers are sent.
    pub first_byte_latency: Duration,
    /// Number of content chunks in a streamed response (at least 1).
    pub chunks: usize,
    /// Delay between consecutive stream chunks.
    pub chunk_delay: Duration,
    /// Bytes of generated assistant text per response.
    pub response_bytes: usize,
}

/// The fields of a request the mock responds to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MockRequest {
    pub model: String,
    pub stream: bool,
    pub include_usage: bool,
    pub input_tokens: u64,
}

impl MockRequest {
    /// Extracts the relevant fields from a request body.
    ///
    /// # Errors
    /// Returns an error when the body is not a JSON object.
    pub fn parse(body: &[u8]) -> Result<Self, serde_json::Error> {
        let value: serde_json::Map<String, Value> = serde_json::from_slice(body)?;
        let model = value
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or("mock-model")
            .to_owned();
        let stream = value.get("stream").and_then(Value::as_bool) == Some(true);
        let include_usage = value
            .get("stream_options")
            .and_then(|o| o.get("include_usage"))
            .and_then(Value::as_bool)
            == Some(true);
        Ok(Self {
            model,
            stream,
            include_usage,
            input_tokens: tokens_for(body.len()),
        })
    }
}

/// Approximates tokens as one per four bytes, at least one.
fn tokens_for(bytes: usize) -> u64 {
    (bytes as u64).div_ceil(4).max(1)
}

/// Splits `total` bytes of filler text into `chunks` nearly equal pieces.
pub fn content_pieces(total: usize, chunks: usize) -> Vec<String> {
    let chunks = chunks.max(1);
    let text: String = FILLER
        .iter()
        .cycle()
        .take(total)
        .map(|&b| char::from(b))
        .collect();
    let base = total / chunks;
    let extra = total % chunks;
    let mut pieces = Vec::with_capacity(chunks);
    let mut offset = 0;
    for i in 0..chunks {
        let len = base + usize::from(i < extra);
        pieces.push(text[offset..offset + len].to_owned());
        offset += len;
    }
    pieces
}

/// Builds a non-streaming OpenAI Chat Completions response.
pub fn openai_json(request: &MockRequest, config: &MockConfig) -> Bytes {
    let text = content_pieces(config.response_bytes, 1).concat();
    let output = tokens_for(config.response_bytes);
    let body = json!({
        "id": "chatcmpl-mock",
        "object": "chat.completion",
        "created": CREATED,
        "model": request.model,
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": text, "refusal": null},
            "logprobs": null,
            "finish_reason": "stop",
        }],
        "usage": openai_usage(request.input_tokens, output),
        "system_fingerprint": null,
    });
    Bytes::from(body.to_string())
}

fn openai_usage(input: u64, output: u64) -> Value {
    json!({
        "prompt_tokens": input,
        "completion_tokens": output,
        "total_tokens": input + output,
        "prompt_tokens_details": {"cached_tokens": 0, "audio_tokens": 0},
        "completion_tokens_details": {"reasoning_tokens": 0, "audio_tokens": 0},
    })
}

fn openai_chunk(request: &MockRequest, delta: &Value, finish: Option<&str>) -> String {
    let mut chunk = json!({
        "id": "chatcmpl-mock",
        "object": "chat.completion.chunk",
        "created": CREATED,
        "model": request.model,
        "choices": [{"index": 0, "delta": delta, "logprobs": null, "finish_reason": finish}],
    });
    if request.include_usage
        && let Some(object) = chunk.as_object_mut()
    {
        object.insert("usage".to_owned(), Value::Null);
    }
    format!("data: {chunk}\n\n")
}

/// Builds the network writes of a streaming OpenAI Chat Completions response.
///
/// There is one write per content chunk: the first also carries the role
/// chunk, and the last also carries the finish chunk, the usage chunk when
/// `stream_options.include_usage` was set, and `data: [DONE]`.
pub fn openai_stream(request: &MockRequest, config: &MockConfig) -> Vec<Bytes> {
    let pieces = content_pieces(config.response_bytes, config.chunks);
    let last = pieces.len() - 1;
    let mut writes = Vec::with_capacity(pieces.len());
    for (i, piece) in pieces.iter().enumerate() {
        let mut write = String::new();
        if i == 0 {
            write.push_str(&openai_chunk(
                request,
                &json!({"role": "assistant", "content": ""}),
                None,
            ));
        }
        write.push_str(&openai_chunk(request, &json!({"content": piece}), None));
        if i == last {
            write.push_str(&openai_chunk(request, &json!({}), Some("stop")));
            if request.include_usage {
                let usage = json!({
                    "id": "chatcmpl-mock",
                    "object": "chat.completion.chunk",
                    "created": CREATED,
                    "model": request.model,
                    "choices": [],
                    "usage": openai_usage(
                        request.input_tokens,
                        tokens_for(config.response_bytes),
                    ),
                });
                write.push_str(&format!("data: {usage}\n\n"));
            }
            write.push_str("data: [DONE]\n\n");
        }
        writes.push(Bytes::from(write));
    }
    writes
}

fn anthropic_usage(input: u64, output: u64) -> Value {
    json!({
        "input_tokens": input,
        "output_tokens": output,
        "cache_creation_input_tokens": 0,
        "cache_read_input_tokens": 0,
    })
}

/// Builds a non-streaming Anthropic Messages response.
pub fn anthropic_json(request: &MockRequest, config: &MockConfig) -> Bytes {
    let text = content_pieces(config.response_bytes, 1).concat();
    let body = json!({
        "id": "msg_mock",
        "type": "message",
        "role": "assistant",
        "model": request.model,
        "content": [{"type": "text", "text": text}],
        "stop_reason": "end_turn",
        "stop_sequence": null,
        "usage": anthropic_usage(request.input_tokens, tokens_for(config.response_bytes)),
    });
    Bytes::from(body.to_string())
}

fn sse_event(event: &str, data: &Value) -> String {
    format!("event: {event}\ndata: {data}\n\n")
}

/// Builds the network writes of a streaming Anthropic Messages response.
///
/// There is one write per `content_block_delta`: the first also carries
/// `message_start`, `content_block_start`, and `ping`; the last also carries
/// `content_block_stop`, `message_delta` with the final usage, and
/// `message_stop`.
pub fn anthropic_stream(request: &MockRequest, config: &MockConfig) -> Vec<Bytes> {
    let pieces = content_pieces(config.response_bytes, config.chunks);
    let last = pieces.len() - 1;
    let mut writes = Vec::with_capacity(pieces.len());
    for (i, piece) in pieces.iter().enumerate() {
        let mut write = String::new();
        if i == 0 {
            let start = json!({
                "type": "message_start",
                "message": {
                    "id": "msg_mock",
                    "type": "message",
                    "role": "assistant",
                    "model": request.model,
                    "content": [],
                    "stop_reason": null,
                    "stop_sequence": null,
                    "usage": anthropic_usage(request.input_tokens, 1),
                },
            });
            write.push_str(&sse_event("message_start", &start));
            write.push_str(&sse_event(
                "content_block_start",
                &json!({"type": "content_block_start", "index": 0,
                        "content_block": {"type": "text", "text": ""}}),
            ));
            write.push_str(&sse_event("ping", &json!({"type": "ping"})));
        }
        write.push_str(&sse_event(
            "content_block_delta",
            &json!({"type": "content_block_delta", "index": 0,
                    "delta": {"type": "text_delta", "text": piece}}),
        ));
        if i == last {
            write.push_str(&sse_event(
                "content_block_stop",
                &json!({"type": "content_block_stop", "index": 0}),
            ));
            write.push_str(&sse_event(
                "message_delta",
                &json!({"type": "message_delta",
                        "delta": {"stop_reason": "end_turn", "stop_sequence": null},
                        "usage": {"output_tokens": tokens_for(config.response_bytes)}}),
            ));
            write.push_str(&sse_event("message_stop", &json!({"type": "message_stop"})));
        }
        writes.push(Bytes::from(write));
    }
    writes
}

/// A response body that writes its chunks with a fixed delay between them.
pub struct PacedBody {
    chunks: VecDeque<Bytes>,
    delay: Duration,
    sleep: Option<Pin<Box<Sleep>>>,
    started: bool,
}

impl PacedBody {
    pub fn new(chunks: Vec<Bytes>, delay: Duration) -> Self {
        Self {
            chunks: chunks.into(),
            delay,
            sleep: None,
            started: false,
        }
    }
}

impl Body for PacedBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let this = self.get_mut();
        if this.chunks.is_empty() {
            return Poll::Ready(None);
        }
        if this.started && !this.delay.is_zero() {
            let delay = this.delay;
            let pending = this.sleep.get_or_insert_with(|| Box::pin(sleep(delay)));
            ready!(pending.as_mut().poll(cx));
            this.sleep = None;
        }
        this.started = true;
        Poll::Ready(this.chunks.pop_front().map(|chunk| Ok(Frame::data(chunk))))
    }

    fn is_end_stream(&self) -> bool {
        self.chunks.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        match self.chunks.len() {
            0 => SizeHint::with_exact(0),
            1 => SizeHint::with_exact(self.chunks.iter().map(|c| c.len() as u64).sum()),
            _ => SizeHint::default(),
        }
    }
}

#[derive(Clone, Copy)]
enum Provider {
    OpenAi,
    Anthropic,
}

fn simple(status: StatusCode, body: &'static str) -> Response<PacedBody> {
    let mut response = Response::new(PacedBody::new(
        vec![Bytes::from_static(body.as_bytes())],
        Duration::ZERO,
    ));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

async fn handle(
    request: Request<Incoming>,
    config: Arc<MockConfig>,
) -> Result<Response<PacedBody>, Infallible> {
    let provider = match (request.method(), request.uri().path()) {
        (&Method::POST, "/v1/chat/completions") => Provider::OpenAi,
        (&Method::POST, "/v1/messages") => Provider::Anthropic,
        (&Method::GET, "/health") => return Ok(simple(StatusCode::OK, r#"{"status":"ok"}"#)),
        _ => {
            return Ok(simple(
                StatusCode::NOT_FOUND,
                r#"{"error":{"message":"not found"}}"#,
            ));
        }
    };
    let body = match Limited::new(request.into_body(), MAX_REQUEST_BYTES)
        .collect()
        .await
    {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            return Ok(simple(
                StatusCode::BAD_REQUEST,
                r#"{"error":{"message":"unreadable body"}}"#,
            ));
        }
    };
    let Ok(parsed) = MockRequest::parse(&body) else {
        return Ok(simple(
            StatusCode::BAD_REQUEST,
            r#"{"error":{"message":"invalid JSON"}}"#,
        ));
    };
    if !config.first_byte_latency.is_zero() {
        sleep(config.first_byte_latency).await;
    }
    let (chunks, delay) = match (provider, parsed.stream) {
        (Provider::OpenAi, false) => (vec![openai_json(&parsed, &config)], Duration::ZERO),
        (Provider::Anthropic, false) => (vec![anthropic_json(&parsed, &config)], Duration::ZERO),
        (Provider::OpenAi, true) => (openai_stream(&parsed, &config), config.chunk_delay),
        (Provider::Anthropic, true) => (anthropic_stream(&parsed, &config), config.chunk_delay),
    };
    let single_len = match chunks.as_slice() {
        [only] => Some(only.len()),
        _ => None,
    };
    let mut response = Response::new(PacedBody::new(chunks, delay));
    let headers = response.headers_mut();
    if parsed.stream {
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
        headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    } else {
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        if let Some(len) = single_len {
            headers.insert(CONTENT_LENGTH, HeaderValue::from(len));
        }
    }
    let id_header = match provider {
        Provider::OpenAi => "x-request-id",
        Provider::Anthropic => "request-id",
    };
    headers.insert(id_header, HeaderValue::from_static("req_mock"));
    Ok(response)
}

/// Serves the mock on `listener` until the process ends.
///
/// At most `max_connections` connections are served at once; further
/// connections wait in the listener backlog.
///
/// # Errors
/// Returns an error if the connection semaphore closes.
pub async fn serve(
    listener: TcpListener,
    config: MockConfig,
    max_connections: usize,
) -> Result<()> {
    let config = Arc::new(config);
    let permits = Arc::new(Semaphore::new(max_connections.max(1)));
    loop {
        let permit = Arc::clone(&permits).acquire_owned().await?;
        let (stream, _) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                eprintln!("narada-bench mock: accept failed: {error}");
                sleep(Duration::from_millis(10)).await;
                continue;
            }
        };
        // Best effort: latency measurements assume Nagle is off.
        let _ = stream.set_nodelay(true);
        let config = Arc::clone(&config);
        tokio::spawn(async move {
            let service = service_fn(move |request| handle(request, Arc::clone(&config)));
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await;
            drop(permit);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(chunks: usize, bytes: usize) -> MockConfig {
        MockConfig {
            first_byte_latency: Duration::ZERO,
            chunks,
            chunk_delay: Duration::ZERO,
            response_bytes: bytes,
        }
    }

    fn request(stream: bool, include_usage: bool) -> MockRequest {
        MockRequest {
            model: "gpt-bench".to_owned(),
            stream,
            include_usage,
            input_tokens: 10,
        }
    }

    /// Splits SSE text into the `data:` payloads of its events.
    fn sse_data(text: &str) -> Vec<String> {
        assert!(text.ends_with("\n\n"), "events end with a blank line");
        text.split("\n\n")
            .filter(|event| !event.is_empty())
            .map(|event| {
                event
                    .lines()
                    .find_map(|line| line.strip_prefix("data: "))
                    .expect("every event has data")
                    .to_owned()
            })
            .collect()
    }

    #[test]
    fn parses_request_fields() {
        let body = br#"{"model":"m","stream":true,"stream_options":{"include_usage":true}}"#;
        let parsed = MockRequest::parse(body).expect("valid");
        assert_eq!(parsed.model, "m");
        assert!(parsed.stream);
        assert!(parsed.include_usage);
        assert_eq!(parsed.input_tokens, (body.len() as u64).div_ceil(4));
        let plain = MockRequest::parse(br#"{"model":"m"}"#).expect("valid");
        assert!(!plain.stream && !plain.include_usage);
        assert!(MockRequest::parse(b"[1]").is_err());
    }

    #[test]
    fn content_is_split_evenly_and_exactly() {
        let pieces = content_pieces(10, 3);
        assert_eq!(
            pieces.iter().map(String::len).collect::<Vec<_>>(),
            [4, 3, 3]
        );
        assert_eq!(content_pieces(0, 0), vec![String::new()]);
        assert_eq!(content_pieces(2, 4).concat().len(), 2);
    }

    #[test]
    fn openai_json_reports_usage() {
        let body = openai_json(&request(false, false), &config(4, 100));
        let value: Value = serde_json::from_slice(&body).expect("JSON");
        assert_eq!(value["object"], "chat.completion");
        assert_eq!(value["model"], "gpt-bench");
        assert_eq!(
            value["choices"][0]["message"]["content"]
                .as_str()
                .map(str::len),
            Some(100)
        );
        assert_eq!(value["usage"]["prompt_tokens"], 10);
        assert_eq!(value["usage"]["completion_tokens"], 25);
        assert_eq!(value["usage"]["total_tokens"], 35);
        assert_eq!(value["usage"]["prompt_tokens_details"]["cached_tokens"], 0);
    }

    #[test]
    fn openai_stream_framing_with_usage() {
        let writes = openai_stream(&request(true, true), &config(4, 100));
        assert_eq!(writes.len(), 4, "one write per content chunk");
        let text: String = writes
            .iter()
            .map(|w| std::str::from_utf8(w).expect("UTF-8"))
            .collect();
        let data = sse_data(&text);
        // role, 4 content chunks, finish, usage, [DONE]
        assert_eq!(data.len(), 8);
        assert_eq!(data.last().map(String::as_str), Some("[DONE]"));
        let chunks: Vec<Value> = data[..7]
            .iter()
            .map(|d| serde_json::from_str(d).expect("chunk JSON"))
            .collect();
        assert_eq!(chunks[0]["choices"][0]["delta"]["role"], "assistant");
        let content: String = chunks[1..5]
            .iter()
            .map(|c| c["choices"][0]["delta"]["content"].as_str().expect("text"))
            .collect();
        assert_eq!(content.len(), 100);
        assert_eq!(chunks[5]["choices"][0]["finish_reason"], "stop");
        assert!(chunks[5]["usage"].is_null());
        assert_eq!(chunks[6]["choices"], json!([]));
        assert_eq!(chunks[6]["usage"]["completion_tokens"], 25);
        // Every write is a whole number of events.
        for write in &writes {
            assert!(write.ends_with(b"\n\n"));
        }
    }

    #[test]
    fn openai_stream_without_usage_has_no_usage_chunk() {
        let writes = openai_stream(&request(true, false), &config(2, 10));
        let text: String = writes
            .iter()
            .map(|w| std::str::from_utf8(w).expect("UTF-8"))
            .collect();
        assert!(!text.contains("\"usage\""));
        assert!(text.ends_with("data: [DONE]\n\n"));
    }

    #[test]
    fn anthropic_json_reports_usage() {
        let body = anthropic_json(&request(false, false), &config(1, 8));
        let value: Value = serde_json::from_slice(&body).expect("JSON");
        assert_eq!(value["type"], "message");
        assert_eq!(value["content"][0]["text"].as_str().map(str::len), Some(8));
        assert_eq!(value["usage"]["input_tokens"], 10);
        assert_eq!(value["usage"]["output_tokens"], 2);
        assert_eq!(value["usage"]["cache_read_input_tokens"], 0);
    }

    #[test]
    fn anthropic_stream_framing() {
        let writes = anthropic_stream(&request(true, false), &config(3, 30));
        assert_eq!(writes.len(), 3);
        let text: String = writes
            .iter()
            .map(|w| std::str::from_utf8(w).expect("UTF-8"))
            .collect();
        let events: Vec<(String, Value)> = text
            .split("\n\n")
            .filter(|e| !e.is_empty())
            .map(|e| {
                let mut lines = e.lines();
                let name = lines
                    .next()
                    .and_then(|l| l.strip_prefix("event: "))
                    .expect("event line");
                let data = lines
                    .next()
                    .and_then(|l| l.strip_prefix("data: "))
                    .expect("data line");
                let value: Value = serde_json::from_str(data).expect("event JSON");
                assert_eq!(value["type"], name, "event name matches type");
                (name.to_owned(), value)
            })
            .collect();
        let names: Vec<&str> = events.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(
            names,
            [
                "message_start",
                "content_block_start",
                "ping",
                "content_block_delta",
                "content_block_delta",
                "content_block_delta",
                "content_block_stop",
                "message_delta",
                "message_stop",
            ]
        );
        assert_eq!(events[0].1["message"]["usage"]["input_tokens"], 10);
        assert_eq!(events[7].1["usage"]["output_tokens"], 8);
    }

    #[tokio::test]
    async fn paced_body_yields_chunks_in_order() {
        let mut body = PacedBody::new(
            vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")],
            Duration::from_millis(1),
        );
        assert!(!body.is_end_stream());
        let mut seen = Vec::new();
        while let Some(frame) = body.frame().await {
            let frame = frame.expect("infallible");
            seen.extend_from_slice(frame.data_ref().expect("data frame"));
        }
        assert_eq!(seen, b"ab");
        assert!(body.is_end_stream());
    }
}
