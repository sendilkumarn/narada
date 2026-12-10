//! Usage events for direct, translated, and routed attempts, and the OpenAI
//! stream usage request.

use std::{path::PathBuf, time::UNIX_EPOCH};

use super::*;
use crate::{
    access::{
        keys::{VirtualKey, digest},
        policy::{Policy, Rules},
    },
    metering::{
        pricing::{Price, PriceEntry},
        sink::{FileSettings, UsageWriter},
    },
    routing::plan::DeploymentSpec,
};

const VIRTUAL_KEY: &str = "placeholder-virtual-key-sentinel";
const PROMPT: &str = "prompt-sentinel";
const CLIENT_MODEL: &str = "client-model-sentinel";
const OPENAI_MODEL: &str = "gpt-test-2026";
const ANTHROPIC_MODEL: &str = "claude-test";
const PRICING_VERSION: &str = "1970-01-01T00:00:01Z";
const ALIAS: &str = "fast";

const OPENAI_JSON: &str = concat!(
    r#"{"id":"chatcmpl-test","object":"chat.completion","model":"gpt-test-2026","#,
    r#""choices":[{"index":0,"message":{"role":"assistant","content":"completion-sentinel"},"finish_reason":"stop"}],"#,
    r#""usage":{"prompt_tokens":12,"completion_tokens":5,"total_tokens":17,"prompt_tokens_details":{"cached_tokens":2}}}"#,
);
const OPENAI_ROLE: &str = concat!(
    r#"data: {"id":"chatcmpl-test","object":"chat.completion.chunk","model":"gpt-test-2026","#,
    r#""choices":[{"index":0,"delta":{"role":"assistant","content":"completion-sentinel"},"finish_reason":null}],"usage":null}"#,
    "\n\n",
);
const OPENAI_STOP: &str = concat!(
    r#"data: {"id":"chatcmpl-test","object":"chat.completion.chunk","model":"gpt-test-2026","#,
    r#""choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":null}"#,
    "\n\n",
);
const OPENAI_USAGE: &str = concat!(
    r#"data: {"id":"chatcmpl-test","object":"chat.completion.chunk","model":"gpt-test-2026","choices":[],"#,
    r#""usage":{"prompt_tokens":12,"completion_tokens":5,"total_tokens":17,"prompt_tokens_details":{"cached_tokens":2}}}"#,
    "\n\n",
);
const OPENAI_DONE: &str = "data: [DONE]\n\n";

const ANTHROPIC_JSON: &str = concat!(
    r#"{"type":"message","id":"msg_test","role":"assistant","model":"claude-test","#,
    r#""content":[{"type":"text","text":"completion-sentinel"}],"stop_reason":"end_turn","#,
    r#""usage":{"input_tokens":3,"output_tokens":7,"cache_read_input_tokens":2,"cache_creation_input_tokens":1}}"#,
);
const ANTHROPIC_START: &str = concat!(
    "event: message_start\ndata: ",
    r#"{"type":"message_start","message":{"id":"msg_test","type":"message","role":"assistant","#,
    r#""model":"claude-test","content":[],"#,
    r#""usage":{"input_tokens":3,"output_tokens":1,"cache_read_input_tokens":2,"cache_creation_input_tokens":1}}}"#,
    "\n\n",
);
const ANTHROPIC_TEXT: &str = concat!(
    "event: content_block_start\ndata: ",
    r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
    "\n\nevent: content_block_delta\ndata: ",
    r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"completion-sentinel"}}"#,
    "\n\nevent: content_block_stop\ndata: ",
    r#"{"type":"content_block_stop","index":0}"#,
    "\n\n",
);
const ANTHROPIC_END: &str = concat!(
    "event: message_delta\ndata: ",
    r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":7}}"#,
    "\n\nevent: message_stop\ndata: ",
    r#"{"type":"message_stop"}"#,
    "\n\n",
);

/// A unique directory under the system temporary directory, removed on drop.
struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).ok();
    }
}

/// A meter with test prices whose events are written to a temporary file.
struct UsageFile {
    dir: TempDir,
    writer: Option<UsageWriter>,
    meter: Arc<Meter>,
}

fn price(provider: Provider, pattern: &str, seconds: u64, prices: [u64; 4]) -> PriceEntry {
    let [input, output, cache_read, cache_write] = prices;
    PriceEntry {
        provider,
        pattern: pattern.to_owned(),
        effective_from: UNIX_EPOCH + Duration::from_secs(seconds),
        price: Price {
            input,
            output,
            cache_read,
            cache_write,
        },
    }
}

impl UsageFile {
    fn new() -> Self {
        let dir =
            TempDir(std::env::temp_dir().join(format!("narada-route-usage-{}", Uuid::new_v4())));
        std::fs::create_dir(&dir.0).unwrap();
        let (sink, writer) = UsageSink::with_file(FileSettings {
            path: dir.0.join("usage.jsonl"),
            max_bytes: 1 << 20,
            max_files: 1,
            queue_capacity: 64,
        })
        .unwrap();
        // Entries not yet in effect never apply.
        let future = 13_000_000_000;
        let prices = PriceTable::new(vec![
            price(
                Provider::OpenAi,
                "gpt-test-*",
                1,
                [1_000_000, 2_000_000, 500_000, 0],
            ),
            price(Provider::OpenAi, "gpt-test-*", future, [9, 9, 9, 9]),
            price(
                Provider::Anthropic,
                ANTHROPIC_MODEL,
                1,
                [3_000_000, 15_000_000, 300_000, 3_750_000],
            ),
            price(Provider::Anthropic, ANTHROPIC_MODEL, future, [9, 9, 9, 9]),
        ]);
        Self {
            dir,
            writer: Some(writer),
            meter: Arc::new(Meter {
                prices: Arc::new(prices),
                sink,
                metrics: Arc::default(),
            }),
        }
    }

    /// Drains the writer and returns the file's text.
    async fn text(&mut self) -> String {
        if let Some(writer) = self.writer.take() {
            writer
                .shutdown(tokio::time::Instant::now() + DEADLINE)
                .await;
        }
        std::fs::read_to_string(self.dir.0.join("usage.jsonl")).unwrap()
    }

    /// Drains the writer and returns the recorded events.
    async fn events(&mut self) -> Vec<Value> {
        let text = self.text().await;
        assert!(!text.contains("sentinel"), "{text}");
        text.lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

struct Upstreams {
    openai: TcpListener,
    anthropic: TcpListener,
}

impl Upstreams {
    async fn new() -> Self {
        Self {
            openai: TcpListener::bind("127.0.0.1:0").await.unwrap(),
            anthropic: TcpListener::bind("127.0.0.1:0").await.unwrap(),
        }
    }

    /// A gateway for both providers with the alias `fast` (two OpenAI
    /// deployments), the static gateway key, and one virtual key.
    fn gateway(&self, meter: &Arc<Meter>) -> Router {
        let providers = [
            (Provider::OpenAi, self.openai.local_addr().unwrap()),
            (Provider::Anthropic, self.anthropic.local_addr().unwrap()),
        ];
        let deployments: Vec<DeploymentSpec> = ["gpt-test-first", "gpt-test-second"]
            .into_iter()
            .enumerate()
            .map(|(priority, model)| DeploymentSpec {
                provider: Provider::OpenAi,
                model: model.to_owned(),
                priority: u8::try_from(priority).unwrap(),
                weight: 1,
                tags: Vec::new(),
            })
            .collect();
        let aliases = AliasTable::new(
            vec![(ALIAS.to_owned(), deployments)],
            BreakerSettings {
                failure_threshold: 5,
                cooldown: Duration::from_secs(30),
            },
        );
        let key = VirtualKey {
            id: "search-prod".to_owned(),
            organization: "acme".to_owned(),
            team: "search".to_owned(),
            digest: digest(VIRTUAL_KEY.as_bytes()),
            expires_at: None,
            disabled: false,
            policy: Policy::new((0..3).map(|_| Rules::default()).collect()),
        };
        routes::router(
            Readiness::default(),
            4096,
            Some(Inference::new(
                GatewayKeys::new([GATEWAY_KEY]),
                KeyStore::new(vec![key]),
                upstreams(&providers, DEADLINE),
                123,
                aliases,
                3,
                Arc::clone(meter),
            )),
            &meter.metrics,
        )
    }
}

fn post(path: &str, key: &str, body: impl Into<Body>) -> Request {
    Request::post(path)
        .header(header::AUTHORIZATION, format!("Bearer {key}"))
        .body(body.into())
        .unwrap()
}

fn chat(model: &str, stream: bool) -> Value {
    json!({
        "model": model,
        "messages": [{"role": "user", "content": PROMPT}],
        "stream": stream,
    })
}

fn messages(stream: bool) -> Value {
    json!({
        "model": CLIENT_MODEL,
        "max_tokens": 16,
        "messages": [{"role": "user", "content": PROMPT}],
        "stream": stream,
    })
}

/// Accepts one request and returns its stream and upload.
async fn accept_upload(listener: &TcpListener) -> (TcpStream, Vec<u8>) {
    let (mut stream, head) = accept_request(listener).await;
    let upload = read_upload(&mut stream, &parse_headers(&head)).await;
    (stream.into_inner(), upload)
}

async fn write_head(stream: &mut TcpStream, status: u16, content_type: &str) {
    stream
        .write_all(
            format!(
                "HTTP/1.1 {status} Mock\r\nContent-Type: {content_type}\r\n\
                 Connection: close\r\nTransfer-Encoding: chunked\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
}

/// Answers one request with `parts` as chunks and returns its upload.
async fn respond(
    listener: &TcpListener,
    status: u16,
    content_type: &str,
    parts: &[&str],
) -> Vec<u8> {
    let (mut stream, upload) = accept_upload(listener).await;
    write_head(&mut stream, status, content_type).await;
    for part in parts {
        write_event(&mut stream, part).await;
    }
    stream.write_all(b"0\r\n\r\n").await.unwrap();
    upload
}

/// Sends `request` while `mock` answers it; returns the request ID, the
/// client body, and the mock's result.
async fn exchange<T>(
    gateway: &Router,
    request: Request,
    mock: impl Future<Output = T>,
) -> (String, StatusCode, Bytes, T) {
    timeout(DEADLINE, async {
        let (response, mocked) = tokio::join!(gateway.clone().oneshot(request), mock);
        let response = response.unwrap();
        let status = response.status();
        let request_id = response.headers()[REQUEST_ID_HEADER]
            .to_str()
            .unwrap()
            .to_owned();
        let body = to_bytes(response.into_body(), 1 << 16).await.unwrap();
        (request_id, status, body, mocked)
    })
    .await
    .unwrap()
}

fn tokens(input: u64, output: u64, cache_read: u64, cache_write: u64) -> Value {
    json!({
        "input_tokens": input,
        "output_tokens": output,
        "cache_read_tokens": cache_read,
        "cache_write_tokens": cache_write,
    })
}

fn static_key() -> Value {
    json!({"key_id": "static", "organization": null, "team": null})
}

fn virtual_key() -> Value {
    json!({"key_id": "search-prod", "organization": "acme", "team": "search"})
}

/// The completed event of an attempt answered with the OpenAI fixtures.
fn openai_event(stream: bool) -> Value {
    json!({
        "route": "chat_completions", "provider": "openai", "mode": "native",
        "model": OPENAI_MODEL, "status": 200, "stream": stream, "outcome": "completed",
        "usage": tokens(10, 5, 2, 0),
        // 10 × 1 + 5 × 2 + 2 × 0.5 microdollars
        "cost_usd": "0.000021", "pricing_version": PRICING_VERSION,
    })
}

/// The completed event of an attempt answered with the Anthropic fixtures.
fn anthropic_event(route: &str, mode: &str, stream: bool) -> Value {
    json!({
        "route": route, "provider": "anthropic", "mode": mode,
        "model": ANTHROPIC_MODEL, "status": 200, "stream": stream, "outcome": "completed",
        "usage": tokens(3, 7, 2, 1),
        // 3 × 3 + 7 × 15 + 2 × 0.3 + 1 × 3.75 microdollars
        "cost_usd": "0.00011835", "pricing_version": PRICING_VERSION,
    })
}

/// Checks an event's identifiers and returns its attempt ID, then compares
/// the remaining fields with `principal` merged with `expected`.
fn assert_event(
    event: &Value,
    request_id: &str,
    attempt: u32,
    principal: Value,
    expected: Value,
) -> String {
    let mut event = event.as_object().unwrap().clone();
    assert_eq!(event.remove("request_id").unwrap(), request_id);
    let attempt_id = event.remove("attempt_id").unwrap();
    let attempt_id = attempt_id.as_str().unwrap().to_owned();
    assert_eq!(Uuid::parse_str(&attempt_id).unwrap().get_version_num(), 4);
    let timestamp = event.remove("timestamp").unwrap();
    let timestamp = timestamp.as_str().unwrap();
    assert_eq!(timestamp.len(), "2026-12-10T12:00:00.123Z".len());
    assert!(timestamp.ends_with('Z'));

    let mut want = json!({"type": "usage", "version": 1, "attempt": attempt});
    for fields in [principal, expected] {
        want.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
    }
    assert_eq!(Value::Object(event), want);
    attempt_id
}

/// Each scenario returns its request ID and the attempt IDs of its events.
type Recorded = (String, Vec<String>);

async fn direct_openai_json(
    gateway: &Router,
    upstreams: &Upstreams,
    usage: &mut UsageFile,
) -> Recorded {
    let upload = format!(" {} ", chat(CLIENT_MODEL, false));
    let (request_id, status, body, received) = exchange(
        gateway,
        post(path(Provider::OpenAi), VIRTUAL_KEY, upload.clone()),
        respond(&upstreams.openai, 200, "application/json", &[OPENAI_JSON]),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    // Non-streaming bodies pass unchanged in both directions.
    assert_eq!(received, upload.as_bytes());
    assert_eq!(body, OPENAI_JSON);
    let events = usage.events().await;
    assert_eq!(events.len(), 1);
    let id = assert_event(
        &events[0],
        &request_id,
        1,
        virtual_key(),
        openai_event(false),
    );
    (request_id, vec![id])
}

async fn direct_openai_stream(
    gateway: &Router,
    upstreams: &Upstreams,
    usage: &mut UsageFile,
) -> Recorded {
    let (request_id, status, body, received) = exchange(
        gateway,
        post(
            path(Provider::OpenAi),
            GATEWAY_KEY,
            chat(CLIENT_MODEL, true).to_string(),
        ),
        respond(
            &upstreams.openai,
            200,
            "text/event-stream; charset=utf-8",
            &[OPENAI_ROLE, OPENAI_STOP, OPENAI_USAGE, OPENAI_DONE],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let mut expected = chat(CLIENT_MODEL, true);
    expected["stream_options"] = json!({"include_usage": true});
    assert_eq!(
        serde_json::from_slice::<Value>(&received).unwrap(),
        expected
    );
    // The client did not ask for usage, so the usage chunk is removed.
    assert_eq!(body, [OPENAI_ROLE, OPENAI_STOP, OPENAI_DONE].concat());
    let events = usage.events().await;
    assert_eq!(events.len(), 1);
    let id = assert_event(&events[0], &request_id, 1, static_key(), openai_event(true));
    (request_id, vec![id])
}

async fn direct_anthropic_stream(
    gateway: &Router,
    upstreams: &Upstreams,
    usage: &mut UsageFile,
) -> Recorded {
    let upload = messages(true).to_string();
    let wire = [ANTHROPIC_START, ANTHROPIC_TEXT, ANTHROPIC_END];
    let (request_id, status, body, received) = exchange(
        gateway,
        post(path(Provider::Anthropic), VIRTUAL_KEY, upload.clone()),
        respond(&upstreams.anthropic, 200, "text/event-stream", &wire),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(received, upload.as_bytes());
    assert_eq!(body, wire.concat());
    let events = usage.events().await;
    assert_eq!(events.len(), 1);
    let id = assert_event(
        &events[0],
        &request_id,
        1,
        virtual_key(),
        anthropic_event("messages", "native", true),
    );
    (request_id, vec![id])
}

async fn translated_stream(
    gateway: &Router,
    upstreams: &Upstreams,
    usage: &mut UsageFile,
) -> Recorded {
    let mock = async {
        let (mut stream, upload) = accept_upload(&upstreams.anthropic).await;
        write_head(&mut stream, 200, "text/event-stream").await;
        for part in [ANTHROPIC_START, ANTHROPIC_TEXT, ANTHROPIC_END] {
            write_event(&mut stream, part).await;
        }
        // The translator ends the client stream at message_stop, before the
        // upstream body itself ends.
        (stream, upload)
    };
    let (request_id, status, body, (stream, received)) = exchange(
        gateway,
        post(
            path(Provider::OpenAi),
            GATEWAY_KEY,
            chat(&format!("anthropic/{CLIENT_MODEL}"), true).to_string(),
        ),
        mock,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let received: Value = serde_json::from_slice(&received).unwrap();
    assert_eq!(received["model"], CLIENT_MODEL);
    assert!(
        std::str::from_utf8(&body)
            .unwrap()
            .ends_with("data: [DONE]\n\n")
    );
    let events = usage.events().await;
    drop(stream);
    assert_eq!(events.len(), 1);
    let id = assert_event(
        &events[0],
        &request_id,
        1,
        static_key(),
        anthropic_event("chat_completions", "translated", true),
    );
    (request_id, vec![id])
}

async fn routed_fallback(
    gateway: &Router,
    upstreams: &Upstreams,
    usage: &mut UsageFile,
) -> Recorded {
    let mock = async {
        let first = respond(
            &upstreams.openai,
            503,
            "application/json",
            &[r#"{"error":{"message":"overloaded-sentinel"}}"#],
        )
        .await;
        let second = respond(&upstreams.openai, 200, "application/json", &[OPENAI_JSON]).await;
        (first, second)
    };
    let (request_id, status, body, (first, second)) = exchange(
        gateway,
        post(
            path(Provider::OpenAi),
            VIRTUAL_KEY,
            chat(ALIAS, false).to_string(),
        ),
        mock,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, OPENAI_JSON);
    for (upload, model) in [(first, "gpt-test-first"), (second, "gpt-test-second")] {
        assert_eq!(
            serde_json::from_slice::<Value>(&upload).unwrap(),
            chat(model, false)
        );
    }
    let events = usage.events().await;
    assert_eq!(events.len(), 2);
    let first = assert_event(
        &events[0],
        &request_id,
        1,
        virtual_key(),
        json!({
            "route": "chat_completions", "provider": "openai", "mode": "native",
            "alias": ALIAS, "deployment_model": "gpt-test-first", "rule": null,
            "model": null, "status": 503, "stream": false, "outcome": "incomplete",
            "usage": null, "cost_usd": null, "pricing_version": null,
        }),
    );
    let mut completed = openai_event(false);
    completed["alias"] = json!(ALIAS);
    completed["deployment_model"] = json!("gpt-test-second");
    completed["rule"] = Value::Null;
    let second = assert_event(&events[1], &request_id, 2, virtual_key(), completed);
    assert_ne!(first, second);
    (request_id, vec![first, second])
}

#[tokio::test]
async fn direct_native_attempts_record_one_event_each() {
    let upstreams = Upstreams::new().await;
    for scenario in 0..3 {
        let mut usage = UsageFile::new();
        let gateway = upstreams.gateway(&usage.meter);
        match scenario {
            0 => direct_openai_json(&gateway, &upstreams, &mut usage).await,
            1 => direct_openai_stream(&gateway, &upstreams, &mut usage).await,
            _ => direct_anthropic_stream(&gateway, &upstreams, &mut usage).await,
        };
    }
}

#[tokio::test]
async fn direct_anthropic_json_records_its_usage_and_passes_through() {
    let upstreams = Upstreams::new().await;
    let mut usage = UsageFile::new();
    let gateway = upstreams.gateway(&usage.meter);
    let upload = messages(false).to_string();
    let (request_id, status, body, received) = exchange(
        &gateway,
        post(path(Provider::Anthropic), GATEWAY_KEY, upload.clone()),
        respond(
            &upstreams.anthropic,
            200,
            "application/json",
            &[ANTHROPIC_JSON],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(received, upload.as_bytes());
    assert_eq!(body, ANTHROPIC_JSON);
    let events = usage.events().await;
    assert_eq!(events.len(), 1);
    assert_event(
        &events[0],
        &request_id,
        1,
        static_key(),
        anthropic_event("messages", "native", false),
    );
}

#[tokio::test]
async fn translated_attempts_record_the_provider_usage_before_translation() {
    let upstreams = Upstreams::new().await;

    let mut usage = UsageFile::new();
    let gateway = upstreams.gateway(&usage.meter);
    let (request_id, status, body, _) = exchange(
        &gateway,
        post(
            path(Provider::OpenAi),
            VIRTUAL_KEY,
            chat(&format!("anthropic/{CLIENT_MODEL}"), false).to_string(),
        ),
        respond(
            &upstreams.anthropic,
            200,
            "application/json",
            &[ANTHROPIC_JSON],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["usage"]["prompt_tokens"], 6);
    let events = usage.events().await;
    assert_eq!(events.len(), 1);
    assert_event(
        &events[0],
        &request_id,
        1,
        virtual_key(),
        anthropic_event("chat_completions", "translated", false),
    );
    // Metrics count the same attempt, its tokens, and its exact cost.
    let text = usage.meter.metrics.render(|_| 0);
    for (series, expected) in [
        (
            r#"narada_upstream_attempts_total{provider="anthropic",mode="translated",result="2xx"}"#,
            "1",
        ),
        (
            r#"narada_upstream_attempts_total{provider="anthropic",mode="native",result="2xx"}"#,
            "0",
        ),
        (
            r#"narada_tokens_total{provider="anthropic",kind="input"}"#,
            "3",
        ),
        (
            r#"narada_tokens_total{provider="anthropic",kind="output"}"#,
            "7",
        ),
        (
            r#"narada_tokens_total{provider="anthropic",kind="cache_read"}"#,
            "2",
        ),
        (
            r#"narada_tokens_total{provider="anthropic",kind="cache_write"}"#,
            "1",
        ),
        (
            r#"narada_cost_usd_total{provider="anthropic"}"#,
            "0.00011835",
        ),
        (r#"narada_cost_usd_total{provider="openai"}"#, "0.0"),
    ] {
        assert_eq!(
            crate::observability::metrics::value(&text, series).as_deref(),
            Some(expected),
            "{series}"
        );
    }
    assert!(!text.contains(CLIENT_MODEL), "{text}");

    let mut usage = UsageFile::new();
    let gateway = upstreams.gateway(&usage.meter);
    translated_stream(&gateway, &upstreams, &mut usage).await;
}

#[tokio::test]
async fn routed_attempts_record_one_event_per_attempt() {
    let upstreams = Upstreams::new().await;
    let mut usage = UsageFile::new();
    let gateway = upstreams.gateway(&usage.meter);
    routed_fallback(&gateway, &upstreams, &mut usage).await;
}

#[tokio::test]
async fn openai_stream_usage_is_requested_and_hidden_only_when_unasked() {
    let upstreams = Upstreams::new().await;
    let wire = [OPENAI_ROLE, OPENAI_STOP, OPENAI_USAGE, OPENAI_DONE];

    // A client that asked keeps the usage chunk and its exact upload.
    let mut usage = UsageFile::new();
    let gateway = upstreams.gateway(&usage.meter);
    let mut payload = chat(CLIENT_MODEL, true);
    payload["stream_options"] = json!({"include_usage": true});
    let upload = format!("{payload}\n");
    let (request_id, _, body, received) = exchange(
        &gateway,
        post(path(Provider::OpenAi), GATEWAY_KEY, upload.clone()),
        respond(&upstreams.openai, 200, "text/event-stream", &wire),
    )
    .await;
    assert_eq!(received, upload.as_bytes());
    assert_eq!(body, wire.concat());
    let events = usage.events().await;
    assert_event(&events[0], &request_id, 1, static_key(), openai_event(true));

    // Other stream options are kept when usage is requested.
    let mut usage = UsageFile::new();
    let gateway = upstreams.gateway(&usage.meter);
    let mut payload = chat(CLIENT_MODEL, true);
    payload["stream_options"] = json!({"include_usage": false, "include_obfuscation": false});
    let (_, _, body, received) = exchange(
        &gateway,
        post(path(Provider::OpenAi), GATEWAY_KEY, payload.to_string()),
        respond(&upstreams.openai, 200, "text/event-stream", &wire),
    )
    .await;
    payload["stream_options"] = json!({"include_usage": true, "include_obfuscation": false});
    assert_eq!(serde_json::from_slice::<Value>(&received).unwrap(), payload);
    assert_eq!(body, [OPENAI_ROLE, OPENAI_STOP, OPENAI_DONE].concat());
    assert_eq!(usage.events().await.len(), 1);

    // A routed stream requests usage from its deployment too.
    let mut usage = UsageFile::new();
    let gateway = upstreams.gateway(&usage.meter);
    let (_, _, body, received) = exchange(
        &gateway,
        post(
            path(Provider::OpenAi),
            GATEWAY_KEY,
            chat(ALIAS, true).to_string(),
        ),
        respond(&upstreams.openai, 200, "text/event-stream", &wire),
    )
    .await;
    let mut expected = chat("gpt-test-first", true);
    expected["stream_options"] = json!({"include_usage": true});
    assert_eq!(
        serde_json::from_slice::<Value>(&received).unwrap(),
        expected
    );
    assert_eq!(body, [OPENAI_ROLE, OPENAI_STOP, OPENAI_DONE].concat());
    let events = usage.events().await;
    assert_eq!(events[0]["usage"], tokens(10, 5, 2, 0));
    assert_eq!(events[0]["alias"], ALIAS);

    // An error response to a streaming request is not an event stream and
    // passes through unchanged.
    let mut usage = UsageFile::new();
    let gateway = upstreams.gateway(&usage.meter);
    let error = r#"{"error":{"message":"invalid"}}"#;
    let (_, status, body, _) = exchange(
        &gateway,
        post(
            path(Provider::OpenAi),
            GATEWAY_KEY,
            chat(CLIENT_MODEL, true).to_string(),
        ),
        respond(&upstreams.openai, 400, "application/json", &[error]),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body, error);
    let events = usage.events().await;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["status"], 400);
    assert_eq!(events[0]["stream"], false);
    assert_eq!(events[0]["usage"], Value::Null);
}

#[tokio::test]
async fn a_client_disconnect_mid_stream_records_partial_usage_as_incomplete() {
    let upstreams = Upstreams::new().await;
    for translated in [false, true] {
        let mut usage = UsageFile::new();
        let gateway = upstreams.gateway(&usage.meter);
        let (path, payload) = if translated {
            (
                path(Provider::OpenAi),
                chat(&format!("anthropic/{CLIENT_MODEL}"), true),
            )
        } else {
            (path(Provider::Anthropic), messages(true))
        };
        let (release, released) = oneshot::channel::<()>();
        let mock = async {
            let (mut stream, _) = accept_upload(&upstreams.anthropic).await;
            write_head(&mut stream, 200, "text/event-stream").await;
            write_event(&mut stream, ANTHROPIC_START).await;
            released.await.unwrap();
            drop(stream);
        };
        let client = async {
            let response = gateway
                .clone()
                .oneshot(post(path, GATEWAY_KEY, payload.to_string()))
                .await
                .unwrap();
            let request_id = response.headers()[REQUEST_ID_HEADER]
                .to_str()
                .unwrap()
                .to_owned();
            let mut body = response.into_body();
            assert!(
                !body
                    .frame()
                    .await
                    .unwrap()
                    .unwrap()
                    .into_data()
                    .unwrap()
                    .is_empty()
            );
            drop(body);
            let events = usage.events().await;
            release.send(()).unwrap();
            (request_id, events)
        };
        let ((request_id, events), ()) = timeout(DEADLINE, async { tokio::join!(client, mock) })
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        let (route, mode) = if translated {
            ("chat_completions", "translated")
        } else {
            ("messages", "native")
        };
        let mut expected = anthropic_event(route, mode, true);
        expected["outcome"] = json!("incomplete");
        expected["usage"] = tokens(3, 1, 2, 1);
        // 3 × 3 + 1 × 15 + 2 × 0.3 + 1 × 3.75 microdollars
        expected["cost_usd"] = json!("0.00002835");
        assert_event(&events[0], &request_id, 1, static_key(), expected);
    }
}

#[tokio::test]
async fn usage_events_join_exchange_logs_and_hold_no_request_content() {
    if !is_isolated_child(
        "routes::inference::tests::metering::usage_events_join_exchange_logs_and_hold_no_request_content",
    ) {
        return;
    }
    let log = LogBuffer::default();
    let upstreams = Upstreams::new().await;
    let recorded = async {
        let mut recorded = Vec::new();
        for scenario in 0..5 {
            let mut usage = UsageFile::new();
            let gateway = upstreams.gateway(&usage.meter);
            recorded.push(match scenario {
                0 => direct_openai_json(&gateway, &upstreams, &mut usage).await,
                1 => direct_openai_stream(&gateway, &upstreams, &mut usage).await,
                2 => direct_anthropic_stream(&gateway, &upstreams, &mut usage).await,
                3 => translated_stream(&gateway, &upstreams, &mut usage).await,
                _ => routed_fallback(&gateway, &upstreams, &mut usage).await,
            });
        }
        recorded
    }
    .with_subscriber(log.subscriber())
    .await;

    let text = log.text();
    assert!(!text.contains("sentinel"), "{text}");
    let events: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["fields"].clone())
        .collect();
    let with_message = |message: &str| -> Vec<&Value> {
        events
            .iter()
            .filter(|fields| fields["message"] == message)
            .collect()
    };
    let exchanges = with_message("Upstream exchange completed");
    let usage_events = with_message("Usage recorded");
    let attempts: usize = recorded.iter().map(|(_, ids)| ids.len()).sum();
    assert_eq!(exchanges.len(), attempts, "{text}");
    assert_eq!(usage_events.len(), attempts, "{text}");
    for (request_id, attempt_ids) in recorded {
        for attempt_id in attempt_ids {
            let joined = |events: &[&Value]| {
                events
                    .iter()
                    .filter(|fields| {
                        fields["attempt_id"] == attempt_id.as_str()
                            && fields["request_id"] == request_id.as_str()
                    })
                    .count()
            };
            assert_eq!(joined(&exchanges), 1, "{text}");
            assert_eq!(joined(&usage_events), 1, "{text}");
        }
    }
}
