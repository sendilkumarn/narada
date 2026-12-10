//! Compatibility with the wire formats of the official OpenAI and Anthropic
//! SDKs (Milestone 10, section 8).
//!
//! Request fixtures were captured from the SDKs; response fixtures follow the
//! providers' documented formats. See `tests/fixtures/compat/README.md`.

use std::collections::BTreeMap;

use super::*;

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/compat");
/// The default `max_tokens` the harness configures for translation.
const DEFAULT_MAX_TOKENS: u64 = 123;
/// Upstream streams are written in chunks of this size, so that events
/// straddle chunk boundaries.
const UPSTREAM_CHUNK: usize = 37;
const TRANSLATED_MODEL: &str = "anthropic/claude-sonnet-4-5";

const OPENAI_FORWARDED: &[&str] = &[
    "content-type",
    "accept",
    "openai-organization",
    "openai-project",
    "openai-beta",
    "idempotency-key",
];
const ANTHROPIC_FORWARDED: &[&str] = &[
    "content-type",
    "accept",
    "anthropic-version",
    "anthropic-beta",
];

fn fixture(path: &str) -> Vec<u8> {
    std::fs::read(format!("{FIXTURES}/{path}")).unwrap_or_else(|error| panic!("{path}: {error}"))
}

/// One SDK request: its body bytes and the headers the SDK sent, without
/// the credential, which the test supplies in `credential_header`.
struct Case {
    name: String,
    credential_header: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

impl Case {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }

    fn streams(&self) -> bool {
        self.json()["stream"] == true
    }

    fn uses_tools(&self) -> bool {
        self.json().get("tools").is_some()
    }

    fn request(&self, provider: Provider, body: &[u8]) -> Request {
        let mut builder = Request::post(path(provider));
        for (name, value) in &self.headers {
            builder = builder.header(name, value);
        }
        let credential = match self.credential_header.as_str() {
            "authorization" => format!("Bearer {GATEWAY_KEY}"),
            "x-api-key" => GATEWAY_KEY.to_owned(),
            other => panic!("{}: unexpected credential header {other}", self.name),
        };
        builder
            .header(&self.credential_header, credential)
            .header(header::CONTENT_LENGTH, body.len())
            .body(Body::from(body.to_vec()))
            .unwrap()
    }
}

fn cases(provider: Provider) -> Vec<Case> {
    let directory = provider.name();
    let manifest: BTreeMap<String, Value> =
        serde_json::from_slice(&fixture(&format!("{directory}/requests.json"))).unwrap();
    assert!(!manifest.is_empty());
    manifest
        .into_iter()
        .map(|(name, entry)| {
            assert_eq!(entry["path"], path(provider), "{name}");
            let headers = entry["headers"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(name, value)| (name.clone(), value.as_str().unwrap().to_owned()))
                .collect();
            Case {
                body: fixture(&format!("{directory}/requests/{name}.json")),
                credential_header: entry["credential_header"].as_str().unwrap().to_owned(),
                headers,
                name,
            }
        })
        .collect()
}

/// What the mock upstream received.
struct Received {
    request_line: String,
    headers: HeaderMap,
    head: String,
    body: Vec<u8>,
}

/// What the mock upstream answers with.
struct Reply<'a> {
    status: u16,
    content_type: &'a str,
    id_header: &'a str,
    body: &'a [u8],
}

async fn read_body(stream: &mut BufReader<TcpStream>, headers: &HeaderMap) -> Vec<u8> {
    if headers.contains_key(header::CONTENT_LENGTH) {
        return read_upload(stream, headers).await;
    }
    assert_eq!(headers[header::TRANSFER_ENCODING], "chunked");
    let mut body = Vec::new();
    loop {
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        let size = usize::from_str_radix(line.trim(), 16).unwrap();
        let mut chunk = vec![0; size + 2];
        stream.read_exact(&mut chunk).await.unwrap();
        if size == 0 {
            return body;
        }
        body.extend_from_slice(&chunk[..size]);
    }
}

/// Accepts one request and answers it; event streams are chunked at
/// [`UPSTREAM_CHUNK`] bytes.
async fn serve_once(listener: &TcpListener, reply: Reply<'_>) -> Received {
    let (mut stream, head) = accept_request(listener).await;
    let headers = parse_headers(&head);
    let body = read_body(&mut stream, &headers).await;
    let Reply {
        status,
        content_type,
        id_header,
        body: content,
    } = reply;
    let mut response = format!(
        "HTTP/1.1 {status} Mock\r\nContent-Type: {content_type}\r\n{id_header}: req_placeholder\r\n\
         Connection: close\r\n"
    )
    .into_bytes();
    if content_type == "text/event-stream" {
        response.extend_from_slice(b"Transfer-Encoding: chunked\r\n\r\n");
        for chunk in content.chunks(UPSTREAM_CHUNK) {
            response.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
            response.extend_from_slice(chunk);
            response.extend_from_slice(b"\r\n");
        }
        response.extend_from_slice(b"0\r\n\r\n");
    } else {
        response.extend_from_slice(format!("Content-Length: {}\r\n\r\n", content.len()).as_bytes());
        response.extend_from_slice(content);
    }
    stream.get_mut().write_all(&response).await.unwrap();
    Received {
        request_line: head.lines().next().unwrap().to_owned(),
        headers,
        head,
        body,
    }
}

fn assert_no_connection(listener: TcpListener, case: &str) {
    let listener = listener.into_std().unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
        "{case} opened an upstream connection",
    );
}

/// Runs `request` through a gateway whose `providers` each listen on their
/// own mock; `target` answers with `reply`, the others must stay unused.
async fn exchange(
    providers: &[Provider],
    target: Option<Provider>,
    request: Request,
    reply: Reply<'_>,
    case: &str,
) -> (Response, Vec<u8>, Option<Received>) {
    let mut listeners = Vec::new();
    for &provider in providers {
        listeners.push((provider, TcpListener::bind("127.0.0.1:0").await.unwrap()));
    }
    let addresses: Vec<_> = listeners
        .iter()
        .map(|(provider, listener)| (*provider, listener.local_addr().unwrap()))
        .collect();
    let gateway = app_with_providers(&addresses, 1024 * 1024, DEADLINE);
    let (mut used, unused): (Vec<_>, Vec<_>) = listeners
        .into_iter()
        .partition(|(provider, _)| Some(*provider) == target);
    let mock = async {
        match used.pop() {
            Some((_, listener)) => Some(serve_once(&listener, reply).await),
            None => None,
        }
    };
    let client = async {
        let response = gateway.oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        let bytes = to_bytes(body, 1024 * 1024).await.unwrap().to_vec();
        (Response::from_parts(parts, Body::empty()), bytes)
    };
    let (received, (response, bytes)) = timeout(DEADLINE, async { tokio::join!(mock, client) })
        .await
        .unwrap_or_else(|_| panic!("{case} timed out"));
    for (_, listener) in unused {
        assert_no_connection(listener, case);
    }
    (response, bytes, received)
}

/// One dispatched server-sent event.
#[derive(Debug)]
struct SseEvent {
    event: Option<String>,
    data: String,
}

/// Parses a complete event stream as the SDKs' SSE decoders do (the WHATWG
/// algorithm), and requires that it ends at an event boundary.
fn parse_sse(bytes: &[u8]) -> Vec<SseEvent> {
    let text = std::str::from_utf8(bytes).unwrap();
    let mut events = Vec::new();
    let (mut event, mut data, mut pending) = (None, String::new(), false);
    let mut rest = text;
    while !rest.is_empty() {
        let end = rest.find(['\r', '\n']).expect("stream ends mid-line");
        let line = &rest[..end];
        let newline = if rest[end..].starts_with("\r\n") {
            2
        } else {
            1
        };
        rest = &rest[end + newline..];
        if line.is_empty() {
            if pending {
                data.pop();
                events.push(SseEvent {
                    event: event.take(),
                    data: std::mem::take(&mut data),
                });
            }
            event = None;
            pending = false;
            continue;
        }
        if line.starts_with(':') {
            continue;
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "event" => event = Some(value.to_owned()),
            "data" => {
                data.push_str(value);
                data.push('\n');
                pending = true;
            }
            _ => {}
        }
    }
    assert!(!pending, "stream ends inside an event");
    events
}

/// A Chat Completions stream as the OpenAI SDKs consume it.
#[derive(Debug, Default)]
struct ChatStream {
    content: String,
    /// `(id, name, arguments)` by tool-call index.
    tool_calls: BTreeMap<u64, (String, String, String)>,
    finish_reason: Option<String>,
    usage: Option<Value>,
    ids: Vec<String>,
    models: Vec<String>,
}

fn consume_chat_stream(bytes: &[u8]) -> ChatStream {
    let events = parse_sse(bytes);
    let (last, chunks) = events.split_last().expect("empty stream");
    assert_eq!(last.data, "[DONE]");
    let mut stream = ChatStream::default();
    for event in chunks {
        assert_eq!(event.event, None);
        let chunk: Value = serde_json::from_str(&event.data).unwrap();
        assert!(chunk.get("error").is_none(), "{chunk}");
        assert_eq!(chunk["object"], "chat.completion.chunk");
        stream.ids.push(chunk["id"].as_str().unwrap().to_owned());
        stream
            .models
            .push(chunk["model"].as_str().unwrap().to_owned());
        assert!(chunk["created"].is_u64());
        let choices = chunk["choices"].as_array().unwrap();
        if choices.is_empty() {
            assert!(stream.usage.is_none(), "two usage chunks");
            stream.usage = Some(chunk["usage"].clone());
            continue;
        }
        assert!(stream.usage.is_none(), "a choice after the usage chunk");
        let choice = &choices[0];
        assert_eq!(choice["index"], 0);
        let delta = &choice["delta"];
        if let Some(text) = delta["content"].as_str() {
            stream.content.push_str(text);
        }
        for call in delta["tool_calls"].as_array().into_iter().flatten() {
            let entry = stream
                .tool_calls
                .entry(call["index"].as_u64().unwrap())
                .or_default();
            if let Some(id) = call["id"].as_str() {
                entry.0 = id.to_owned();
            }
            if let Some(name) = call["function"]["name"].as_str() {
                entry.1 = name.to_owned();
            }
            if let Some(arguments) = call["function"]["arguments"].as_str() {
                entry.2.push_str(arguments);
            }
        }
        if let Some(reason) = choice["finish_reason"].as_str() {
            assert!(stream.finish_reason.is_none());
            stream.finish_reason = Some(reason.to_owned());
        }
    }
    stream
}

/// A Messages stream as the Anthropic SDKs consume it.
#[derive(Debug, Default)]
struct MessageStream {
    text: String,
    thinking: String,
    tool_inputs: Vec<Value>,
    stop_reason: Option<String>,
    output_tokens: Option<u64>,
}

fn consume_message_stream(bytes: &[u8]) -> MessageStream {
    let mut stream = MessageStream::default();
    let mut partial_json = BTreeMap::<u64, String>::new();
    let mut stopped = false;
    for event in parse_sse(bytes) {
        assert!(!stopped, "an event after message_stop");
        let name = event.event.expect("named event");
        let data: Value = serde_json::from_str(&event.data).unwrap();
        assert_eq!(data["type"], name.as_str());
        match name.as_str() {
            "ping" => {}
            "message_start" => assert_eq!(data["message"]["type"], "message"),
            "content_block_start" => {
                if data["content_block"]["type"] == "tool_use" {
                    partial_json.insert(data["index"].as_u64().unwrap(), String::new());
                }
            }
            "content_block_delta" => {
                let delta = &data["delta"];
                match delta["type"].as_str().unwrap() {
                    "text_delta" => stream.text.push_str(delta["text"].as_str().unwrap()),
                    "thinking_delta" => {
                        stream
                            .thinking
                            .push_str(delta["thinking"].as_str().unwrap());
                    }
                    "signature_delta" => {}
                    "input_json_delta" => partial_json
                        .get_mut(&data["index"].as_u64().unwrap())
                        .unwrap()
                        .push_str(delta["partial_json"].as_str().unwrap()),
                    other => panic!("unknown delta {other}"),
                }
            }
            "content_block_stop" => {
                if let Some(json) = partial_json.remove(&data["index"].as_u64().unwrap()) {
                    stream
                        .tool_inputs
                        .push(serde_json::from_str(&json).unwrap());
                }
            }
            "message_delta" => {
                stream.stop_reason = data["delta"]["stop_reason"].as_str().map(str::to_owned);
                stream.output_tokens = data["usage"]["output_tokens"].as_u64();
            }
            "message_stop" => stopped = true,
            other => panic!("unexpected event {other}"),
        }
    }
    assert!(stopped, "no message_stop");
    stream
}

/// Removes the usage-only chunk from a Chat Completions stream fixture.
fn without_usage_chunk(stream: &[u8]) -> Vec<u8> {
    let text = std::str::from_utf8(stream).unwrap();
    text.split_inclusive("\n\n")
        .filter(|event| !event.starts_with(r#"data: {"#) || !event.contains(r#""choices":[]"#))
        .collect::<String>()
        .into_bytes()
}

fn assert_headers(case: &Case, received: &HeaderMap, forwarded: &[&str]) {
    for (name, value) in &case.headers {
        if forwarded.contains(&name.as_str()) {
            assert_eq!(
                received[name.as_str()],
                value.as_str(),
                "{}: {name}",
                case.name
            );
        } else {
            assert!(
                !received.contains_key(name.as_str()),
                "{}: {name}",
                case.name
            );
        }
    }
}

fn openai_reply(stream: bool, tools: bool) -> (&'static str, Vec<u8>) {
    match (stream, tools) {
        (true, false) => (
            "text/event-stream",
            fixture("openai/responses/chat_stream.sse"),
        ),
        (true, true) => (
            "text/event-stream",
            fixture("openai/responses/chat_stream_tool_calls.sse"),
        ),
        (false, false) => (
            "application/json",
            fixture("openai/responses/chat_completion.json"),
        ),
        (false, true) => (
            "application/json",
            fixture("openai/responses/chat_completion_tool_calls.json"),
        ),
    }
}

fn anthropic_reply(stream: bool, tools: bool, thinking: bool) -> (&'static str, Vec<u8>) {
    match (stream, tools || thinking) {
        (true, _) if thinking => (
            "text/event-stream",
            fixture("anthropic/responses/message_stream_thinking.sse"),
        ),
        (true, false) => (
            "text/event-stream",
            fixture("anthropic/responses/message_stream.sse"),
        ),
        (true, true) => (
            "text/event-stream",
            fixture("anthropic/responses/message_stream_tool_use.sse"),
        ),
        (false, false) => (
            "application/json",
            fixture("anthropic/responses/message.json"),
        ),
        (false, true) => (
            "application/json",
            fixture("anthropic/responses/message_tool_use.json"),
        ),
    }
}

#[tokio::test]
async fn openai_sdk_requests_pass_through_natively() {
    let cases = cases(Provider::OpenAi);
    assert!(cases.len() >= 10);
    // With Anthropic enabled the chat route also parses the body to select
    // translation; native bodies must still pass through unchanged.
    for providers in [&[Provider::OpenAi][..], &PROVIDERS] {
        for case in &cases {
            let (streams, tools) = (case.streams(), case.uses_tools());
            let (content_type, upstream) = openai_reply(streams, tools);
            let (response, bytes, received) = exchange(
                providers,
                Some(Provider::OpenAi),
                case.request(Provider::OpenAi, &case.body),
                Reply {
                    status: 200,
                    content_type,
                    id_header: "x-request-id",
                    body: &upstream,
                },
                &case.name,
            )
            .await;
            let received = received.unwrap();
            let name = &case.name;

            assert_eq!(received.request_line, "POST /v1/chat/completions HTTP/1.1");
            assert_headers(case, &received.headers, OPENAI_FORWARDED);
            assert_eq!(
                received.headers[header::AUTHORIZATION],
                format!("Bearer {PROVIDER_KEY}")
            );
            assert!(!received.head.contains(GATEWAY_KEY), "{name}");
            let client_usage = case.json()["stream_options"]["include_usage"] == true;
            if streams && !client_usage {
                // The documented injection: only `include_usage` changes.
                let mut expected = case.json();
                expected["stream_options"]["include_usage"] = json!(true);
                let actual: Value = serde_json::from_slice(&received.body).unwrap();
                assert_eq!(actual, expected, "{name}");
            } else {
                assert_eq!(received.body, case.body, "{name}");
            }

            assert_eq!(response.status(), StatusCode::OK, "{name}");
            assert_eq!(response.headers()[header::CONTENT_TYPE], content_type);
            assert_eq!(
                response.headers()["x-upstream-request-id"],
                "req_placeholder"
            );
            if !streams {
                assert_eq!(bytes, upstream, "{name}");
                continue;
            }
            if client_usage {
                assert_eq!(bytes, upstream, "{name}");
            } else {
                assert_eq!(bytes, without_usage_chunk(&upstream), "{name}");
            }
            let stream = consume_chat_stream(&bytes);
            assert_eq!(stream.usage.is_some(), client_usage, "{name}");
            if tools {
                assert_eq!(stream.finish_reason.as_deref(), Some("tool_calls"));
                assert_eq!(stream.tool_calls[&1].2, r#"{"city":"Rome"}"#);
            } else {
                assert_eq!(stream.content, "Hello! How can I help?");
                assert_eq!(stream.finish_reason.as_deref(), Some("stop"));
            }
        }
    }
}

#[tokio::test]
async fn anthropic_sdk_requests_pass_through_natively() {
    let cases = cases(Provider::Anthropic);
    assert!(cases.len() >= 8);
    assert!(
        cases
            .iter()
            .any(|case| case.headers.contains_key("anthropic-beta"))
    );
    for providers in [&[Provider::Anthropic][..], &PROVIDERS] {
        for case in &cases {
            let json = case.json();
            let streams = case.streams();
            let thinking = json.get("thinking").is_some();
            let (content_type, upstream) = anthropic_reply(streams, case.uses_tools(), thinking);
            let (response, bytes, received) = exchange(
                providers,
                Some(Provider::Anthropic),
                case.request(Provider::Anthropic, &case.body),
                Reply {
                    status: 200,
                    content_type,
                    id_header: "request-id",
                    body: &upstream,
                },
                &case.name,
            )
            .await;
            let received = received.unwrap();
            let name = &case.name;

            assert_eq!(received.request_line, "POST /v1/messages HTTP/1.1");
            assert_eq!(received.body, case.body, "{name}");
            assert_headers(case, &received.headers, ANTHROPIC_FORWARDED);
            assert_eq!(
                received.headers["anthropic-version"],
                case.headers["anthropic-version"].as_str()
            );
            assert!(
                received
                    .headers
                    .get_all("x-api-key")
                    .iter()
                    .eq([ANTHROPIC_KEY]),
                "{name}"
            );
            assert!(
                !received.headers.contains_key(header::AUTHORIZATION),
                "{name}"
            );
            assert!(!received.head.contains(GATEWAY_KEY), "{name}");

            assert_eq!(response.status(), StatusCode::OK, "{name}");
            assert_eq!(response.headers()[header::CONTENT_TYPE], content_type);
            assert_eq!(
                response.headers()["x-upstream-request-id"],
                "req_placeholder"
            );
            assert_eq!(bytes, upstream, "{name}");
            if streams {
                let stream = consume_message_stream(&bytes);
                assert_eq!(stream.stop_reason.as_deref(), Some("end_turn"), "{name}");
                assert!(stream.output_tokens.is_some());
                assert_eq!(stream.thinking.is_empty(), !thinking, "{name}");
            }
        }
    }
}

#[tokio::test]
async fn native_provider_errors_pass_through_unchanged() {
    for (provider, status, error) in [
        (
            Provider::OpenAi,
            429,
            "openai/responses/error_rate_limit.json",
        ),
        (
            Provider::Anthropic,
            529,
            "anthropic/responses/error_overloaded.json",
        ),
    ] {
        let cases = cases(provider);
        let case = &cases[0];
        let upstream = fixture(error);
        let (response, bytes, _) = exchange(
            &PROVIDERS,
            Some(provider),
            case.request(provider, &case.body),
            Reply {
                status,
                content_type: "application/json",
                id_header: "request-id",
                body: &upstream,
            },
            &case.name,
        )
        .await;
        assert_eq!(response.status().as_u16(), status);
        assert_eq!(bytes, upstream);
    }
}

/// The Milestone 4 outcome of translating each OpenAI fixture: `None` when
/// it is accepted, otherwise the documented `code` and `param`.
fn translation_rejection(case: &str) -> Option<(&'static str, &'static str)> {
    match case {
        // Structured output is not translated (section 9).
        "chat_json_schema" => Some(("unsupported_feature", "response_format")),
        // `metadata` is not in the accepted field list (section 6).
        "chat_user_metadata" => Some(("unsupported_parameter", "metadata")),
        _ => None,
    }
}

/// The fixture body with its model replaced by an `anthropic/` model; the
/// rest of the SDK's bytes are kept.
fn translated_body(case: &Case) -> Vec<u8> {
    let model = format!(r#""model":"{}""#, case.json()["model"].as_str().unwrap());
    let body = std::str::from_utf8(&case.body).unwrap();
    assert_eq!(body.matches(&model).count(), 1, "{}", case.name);
    body.replacen(&model, &format!(r#""model":"{TRANSLATED_MODEL}""#), 1)
        .into_bytes()
}

fn assert_translated_upload(case: &Case, received: &Received) {
    let name = &case.name;
    assert_eq!(received.request_line, "POST /v1/messages HTTP/1.1");
    let headers = &received.headers;
    assert_eq!(headers["anthropic-version"], "2023-06-01");
    assert_eq!(headers[header::CONTENT_TYPE], "application/json");
    assert!(headers.get_all("x-api-key").iter().eq([ANTHROPIC_KEY]));
    for dropped in [
        "authorization",
        "user-agent",
        "x-stainless-lang",
        "anthropic-beta",
    ] {
        assert!(!headers.contains_key(dropped), "{name}: {dropped}");
    }
    assert!(!received.head.contains(GATEWAY_KEY));

    let client = case.json();
    let upload: Value = serde_json::from_slice(&received.body).unwrap();
    assert_eq!(upload["model"], "claude-sonnet-4-5", "{name}");
    let max_tokens = client["max_completion_tokens"]
        .as_u64()
        .or(client["max_tokens"].as_u64())
        .unwrap_or(DEFAULT_MAX_TOKENS);
    assert_eq!(upload["max_tokens"], max_tokens, "{name}");
    assert_eq!(upload["stream"] == true, case.streams(), "{name}");
    assert_eq!(upload["messages"][0]["role"], "user", "{name}");
    let hoisted = client["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|message| matches!(message["role"].as_str(), Some("system" | "developer")));
    assert_eq!(upload.get("system").is_some(), hoisted, "{name}");
    assert_eq!(
        upload["tools"].as_array().map(Vec::len),
        client["tools"].as_array().map(Vec::len),
        "{name}"
    );
    for (field, expected) in [
        ("temperature", client["temperature"].clone()),
        ("top_p", client["top_p"].clone()),
        ("stop_sequences", client["stop"].clone()),
    ] {
        if !expected.is_null() {
            assert_eq!(upload[field], expected, "{name}: {field}");
        }
    }
    let expected_tool_choice = match name.as_str() {
        "chat_tools" => json!({"type": "tool", "name": "get_weather"}),
        "chat_stream_tools" => json!({"type": "any"}),
        "chat_tool_result" => json!({"type": "auto"}),
        "chat_parallel_tool_calls" => json!({"type": "auto", "disable_parallel_tool_use": true}),
        _ => Value::Null,
    };
    assert_eq!(upload["tool_choice"], expected_tool_choice, "{name}");
    if let Some(user) = client["user"].as_str() {
        assert_eq!(upload["metadata"], json!({"user_id": user}));
    }
    if name == "chat_image" {
        let sources: Vec<_> = upload["messages"][0]["content"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|part| part["type"] == "image")
            .map(|part| part["source"]["type"].clone())
            .collect();
        assert_eq!(sources, [json!("base64"), json!("url")]);
    }
    if name == "chat_tool_result" {
        let content = &upload["messages"];
        assert_eq!(content[1]["content"][0]["type"], "tool_use");
        assert_eq!(content[1]["content"][0]["input"], json!({"city": "Paris"}));
        assert_eq!(content[2]["content"][0]["type"], "tool_result");
        assert_eq!(
            content[2]["content"][0]["tool_use_id"],
            "call_placeholder_1"
        );
    }
}

#[tokio::test]
async fn openai_sdk_requests_translate_as_documented() {
    for case in &cases(Provider::OpenAi) {
        let name = &case.name;
        let (streams, tools) = (case.streams(), case.uses_tools());
        let rejection = translation_rejection(name);
        let (content_type, upstream) = anthropic_reply(streams, tools, false);
        let (response, bytes, received) = exchange(
            &PROVIDERS,
            rejection.is_none().then_some(Provider::Anthropic),
            case.request(Provider::OpenAi, &translated_body(case)),
            Reply {
                status: 200,
                content_type,
                id_header: "request-id",
                body: &upstream,
            },
            name,
        )
        .await;

        if let Some((code, param)) = rejection {
            assert!(received.is_none());
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{name}");
            let error: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(error["error"]["code"], code, "{name}");
            assert_eq!(error["error"]["type"], "invalid_request_error", "{name}");
            assert_eq!(error["error"]["param"], param, "{name}");
            assert!(error["error"]["message"].is_string());
            continue;
        }
        assert_translated_upload(case, &received.unwrap());
        assert_eq!(response.status(), StatusCode::OK, "{name}");
        assert_eq!(
            response.headers()["x-upstream-request-id"],
            "req_placeholder"
        );

        if !streams {
            assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
            let completion: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(completion["object"], "chat.completion", "{name}");
            assert_eq!(completion["model"], TRANSLATED_MODEL);
            let message = &completion["choices"][0]["message"];
            assert_eq!(message["role"], "assistant");
            if tools {
                assert_eq!(completion["choices"][0]["finish_reason"], "tool_calls");
                let call = &message["tool_calls"][0];
                assert_eq!(call["function"]["name"], "get_weather");
                let arguments: Value =
                    serde_json::from_str(call["function"]["arguments"].as_str().unwrap()).unwrap();
                assert_eq!(arguments, json!({"city": "Paris"}));
            } else {
                assert_eq!(completion["choices"][0]["finish_reason"], "stop");
                assert_eq!(message["content"], "Hello! How can I help you today?");
            }
            assert_eq!(
                completion["usage"]["total_tokens"],
                completion["usage"]["prompt_tokens"].as_u64().unwrap()
                    + completion["usage"]["completion_tokens"].as_u64().unwrap()
            );
            continue;
        }

        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/event-stream"
        );
        let stream = consume_chat_stream(&bytes);
        assert!(stream.ids.iter().all(|id| *id == stream.ids[0]), "{name}");
        assert!(stream.models.iter().all(|model| model == TRANSLATED_MODEL));
        let include_usage = case.json()["stream_options"]["include_usage"] == true;
        assert_eq!(stream.usage.is_some(), include_usage, "{name}");
        if let Some(usage) = &stream.usage {
            assert_eq!(
                usage["completion_tokens"],
                if tools { 89 } else { 10 },
                "{name}"
            );
        }
        if tools {
            assert_eq!(stream.content, "Checking both cities.");
            assert_eq!(stream.finish_reason.as_deref(), Some("tool_calls"));
            let calls: Vec<_> = stream
                .tool_calls
                .values()
                .map(|(id, name, arguments)| {
                    (
                        id.as_str(),
                        name.as_str(),
                        serde_json::from_str::<Value>(arguments).unwrap(),
                    )
                })
                .collect();
            assert_eq!(
                calls,
                [
                    (
                        "toolu_placeholder_1",
                        "get_weather",
                        json!({"city": "Paris"})
                    ),
                    (
                        "toolu_placeholder_2",
                        "get_weather",
                        json!({"city": "Rome"})
                    ),
                ]
            );
        } else {
            assert_eq!(stream.content, "Hello! How can I help?");
            assert_eq!(stream.finish_reason.as_deref(), Some("stop"));
        }
    }
}

#[test]
fn the_sse_consumer_follows_the_event_stream_rules() {
    let events = parse_sse(
        b": comment\r\nevent: a\r\ndata: one\r\ndata:two\r\n\r\ndata: three\n\nevent: ignored\n\n",
    );
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].event.as_deref(), Some("a"));
    assert_eq!(events[0].data, "one\ntwo");
    assert_eq!(events[1].event, None);
    assert_eq!(events[1].data, "three");
}

#[test]
#[should_panic(expected = "stream ends inside an event")]
fn the_sse_consumer_rejects_a_truncated_event() {
    parse_sse(b"data: partial\n");
}

#[test]
fn fixtures_are_sanitized() {
    for provider in PROVIDERS {
        for case in cases(provider) {
            assert!(!case.headers.contains_key("authorization"), "{}", case.name);
            assert!(!case.headers.contains_key("x-api-key"), "{}", case.name);
            let body = String::from_utf8(case.body.clone()).unwrap();
            for secret in ["sk-", "Bearer"] {
                assert!(!body.contains(secret), "{}", case.name);
            }
        }
    }
}
