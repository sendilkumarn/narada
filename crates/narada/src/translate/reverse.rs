//! Reverse protocol translation: Anthropic Messages (`/v1/messages`) clients
//! routed to OpenAI Chat Completions deployments.
//!
//! Converts Anthropic Messages requests into [`ChatRequest`] IR, encodes them
//! as OpenAI Chat Completions JSON, and translates OpenAI JSON or SSE stream
//! responses back into native Anthropic Messages wire format.

use std::{
    collections::BTreeSet,
    pin::Pin,
    task::{Context, Poll, ready},
};

use axum::{
    BoxError,
    body::{Body, Bytes, HttpBody, to_bytes},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use hyper::body::Frame;
use serde_json::{Map, Value, json};

use crate::{
    error::{ErrorDialect, GatewayError},
    providers,
    translate::{
        ir::{
            ChatRequest, ChatResponse, Image, Message, OutputPart, Part, ProviderError, Role,
            StopReason, Tool, ToolChoice, Usage,
        },
        sse::{MAX_EVENT_BYTES, SseParser},
    },
};

const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
#[error("invalid Anthropic Messages request: {0}")]
pub(crate) struct ReverseRequestError(pub(crate) &'static str);

impl IntoResponse for ReverseRequestError {
    fn into_response(self) -> Response {
        (
            StatusCode::BAD_REQUEST,
            [(header::CONTENT_TYPE, "application/json")],
            json!({
                "type": "error",
                "error": {
                    "type": "invalid_request_error",
                    "message": self.0,
                }
            })
            .to_string(),
        )
            .into_response()
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid OpenAI Chat Completions response")]
pub(crate) struct ReverseDecodeError;

#[derive(Debug, thiserror::Error)]
#[error("provider SSE stream ended before a finish reason")]
struct TruncatedStream;

/// Decodes an Anthropic Messages JSON request into [`ChatRequest`] IR.
pub(crate) fn decode_anthropic_request(
    body: &[u8],
    default_max_tokens: u32,
) -> Result<ChatRequest, ReverseRequestError> {
    let value: Value = serde_json::from_slice(body)
        .map_err(|_| ReverseRequestError("Request body must be valid JSON"))?;
    let object = value
        .as_object()
        .ok_or(ReverseRequestError("Request body must be a JSON object"))?;

    let model = object
        .get("model")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or(ReverseRequestError(
            "Field 'model' must be a non-empty string",
        ))?
        .to_owned();

    let max_tokens = match object.get("max_tokens") {
        None | Some(Value::Null) => default_max_tokens,
        Some(v) => v
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .filter(|&n| n > 0)
            .ok_or(ReverseRequestError(
                "Field 'max_tokens' must be a positive integer",
            ))?,
    };

    let mut system = Vec::new();
    match object.get("system") {
        None | Some(Value::Null) => {}
        Some(Value::String(text)) => {
            if !text.is_empty() {
                system.push(text.clone());
            }
        }
        Some(Value::Array(blocks)) => {
            for block in blocks {
                if let Some(text) = block.get("text").and_then(Value::as_str)
                    && !text.is_empty()
                {
                    system.push(text.to_owned());
                }
            }
        }
        Some(_) => {
            return Err(ReverseRequestError(
                "Field 'system' must be a string or array of text blocks",
            ));
        }
    }

    let raw_messages = object
        .get("messages")
        .and_then(Value::as_array)
        .filter(|m| !m.is_empty())
        .ok_or(ReverseRequestError(
            "Field 'messages' must be a non-empty array",
        ))?;

    let mut messages = Vec::with_capacity(raw_messages.len());
    for raw in raw_messages {
        let msg_obj = raw
            .as_object()
            .ok_or(ReverseRequestError("Each message must be an object"))?;
        let role = match msg_obj.get("role").and_then(Value::as_str) {
            Some("user") => Role::User,
            Some("assistant") => Role::Assistant,
            _ => {
                return Err(ReverseRequestError(
                    "Message 'role' must be 'user' or 'assistant'",
                ));
            }
        };
        let content = match msg_obj.get("content") {
            Some(Value::String(text)) => vec![Part::Text(text.clone())],
            Some(Value::Array(blocks)) => {
                let mut parts = Vec::with_capacity(blocks.len());
                for block in blocks {
                    let b_obj = block
                        .as_object()
                        .ok_or(ReverseRequestError("Each content block must be an object"))?;
                    match b_obj.get("type").and_then(Value::as_str) {
                        Some("text") => {
                            let text = b_obj
                                .get("text")
                                .and_then(Value::as_str)
                                .ok_or(ReverseRequestError("Text block missing 'text'"))?;
                            parts.push(Part::Text(text.to_owned()));
                        }
                        Some("image") => {
                            let source = b_obj
                                .get("source")
                                .and_then(Value::as_object)
                                .ok_or(ReverseRequestError("Image block missing 'source'"))?;
                            match source.get("type").and_then(Value::as_str) {
                                Some("base64") => {
                                    let media_type = source
                                        .get("media_type")
                                        .and_then(Value::as_str)
                                        .ok_or(ReverseRequestError("Image missing 'media_type'"))?;
                                    let data = source
                                        .get("data")
                                        .and_then(Value::as_str)
                                        .ok_or(ReverseRequestError("Image missing 'data'"))?;
                                    parts.push(Part::Image(Image::Base64 {
                                        media_type: media_type.to_owned(),
                                        data: data.to_owned(),
                                    }));
                                }
                                Some("url") => {
                                    let url = source
                                        .get("url")
                                        .and_then(Value::as_str)
                                        .ok_or(ReverseRequestError("Image missing 'url'"))?;
                                    parts.push(Part::Image(Image::Url(url.to_owned())));
                                }
                                _ => {
                                    return Err(ReverseRequestError(
                                        "Unsupported image source type",
                                    ));
                                }
                            }
                        }
                        Some("tool_use") => {
                            let id = b_obj
                                .get("id")
                                .and_then(Value::as_str)
                                .ok_or(ReverseRequestError("tool_use missing 'id'"))?;
                            let name = b_obj
                                .get("name")
                                .and_then(Value::as_str)
                                .ok_or(ReverseRequestError("tool_use missing 'name'"))?;
                            let arguments = b_obj
                                .get("input")
                                .and_then(Value::as_object)
                                .cloned()
                                .unwrap_or_default();
                            parts.push(Part::ToolCall {
                                id: id.to_owned(),
                                name: name.to_owned(),
                                arguments,
                            });
                        }
                        Some("tool_result") => {
                            let call_id = b_obj
                                .get("tool_use_id")
                                .and_then(Value::as_str)
                                .ok_or(ReverseRequestError("tool_result missing 'tool_use_id'"))?;
                            let content = match b_obj.get("content") {
                                Some(Value::String(s)) => s.clone(),
                                Some(Value::Array(arr)) => arr
                                    .iter()
                                    .map(|item| item.get("text").and_then(Value::as_str))
                                    .collect::<Option<Vec<_>>>()
                                    .ok_or(ReverseRequestError(
                                        "tool_result content must be text for this model",
                                    ))?
                                    .join("\n"),
                                _ => String::new(),
                            };
                            parts.push(Part::ToolResult {
                                call_id: call_id.to_owned(),
                                content,
                            });
                        }
                        // Thinking from an earlier Anthropic-served turn has
                        // no Chat Completions counterpart.
                        Some("thinking" | "redacted_thinking") => {}
                        _ => {
                            return Err(ReverseRequestError("Unsupported content block type"));
                        }
                    }
                }
                parts
            }
            _ => {
                return Err(ReverseRequestError(
                    "Message 'content' must be a string or array",
                ));
            }
        };
        messages.push(Message { role, content });
    }

    let temperature = object.get("temperature").and_then(Value::as_f64);
    let top_p = object.get("top_p").and_then(Value::as_f64);
    let stop_sequences = object
        .get("stop_sequences")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let stream = object
        .get("stream")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let mut tools = Vec::new();
    if let Some(arr) = object.get("tools").and_then(Value::as_array) {
        for raw_tool in arr {
            let t_obj = raw_tool
                .as_object()
                .ok_or(ReverseRequestError("Each tool must be an object"))?;
            if !matches!(
                t_obj.get("type").and_then(Value::as_str),
                None | Some("custom")
            ) {
                return Err(ReverseRequestError(
                    "Anthropic-defined tools are not supported for this model",
                ));
            }
            let name = t_obj
                .get("name")
                .and_then(Value::as_str)
                .ok_or(ReverseRequestError("Tool missing 'name'"))?;
            let description = t_obj
                .get("description")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let parameters = t_obj
                .get("input_schema")
                .cloned()
                .unwrap_or_else(|| json!({"type": "object"}));
            tools.push(Tool {
                name: name.to_owned(),
                description,
                parameters,
            });
        }
    }

    let mut parallel_tool_calls = None;
    let tool_choice = if let Some(choice) = object.get("tool_choice").and_then(Value::as_object) {
        if choice
            .get("disable_parallel_tool_use")
            .and_then(Value::as_bool)
            == Some(true)
        {
            parallel_tool_calls = Some(false);
        }
        match choice.get("type").and_then(Value::as_str) {
            Some("auto") => Some(ToolChoice::Auto),
            Some("none") => Some(ToolChoice::None),
            Some("any") => Some(ToolChoice::Required),
            Some("tool") => {
                let name =
                    choice
                        .get("name")
                        .and_then(Value::as_str)
                        .ok_or(ReverseRequestError(
                            "tool_choice type 'tool' missing 'name'",
                        ))?;
                Some(ToolChoice::Named(name.to_owned()))
            }
            _ => None,
        }
    } else {
        None
    };

    let user = object
        .get("metadata")
        .and_then(Value::as_object)
        .and_then(|m| m.get("user_id"))
        .and_then(Value::as_str)
        .map(str::to_owned);

    Ok(ChatRequest {
        model,
        system,
        messages,
        max_tokens,
        temperature,
        top_p,
        stop_sequences,
        stream,
        include_usage: stream,
        tools,
        tool_choice,
        parallel_tool_calls,
        user,
        features: BTreeSet::new(),
    })
}

/// OpenAI rejects longer `user` values.
const MAX_USER_BYTES: usize = 64;

/// Encodes [`ChatRequest`] IR into an OpenAI Chat Completions JSON request.
///
/// `openai_api` is whether the target is OpenAI itself, whose reasoning models
/// accept only `max_completion_tokens`. Many compatible servers know only
/// `max_tokens`.
pub(crate) fn encode_openai_request(request: &ChatRequest, openai_api: bool) -> Vec<u8> {
    let mut openai_messages: Vec<Value> = Vec::new();

    for sys in &request.system {
        if !sys.is_empty() {
            openai_messages.push(json!({"role": "system", "content": sys}));
        }
    }

    for msg in &request.messages {
        match msg.role {
            Role::User => {
                // Separate tool_result parts into individual OpenAI `role: "tool"` messages.
                let mut user_parts: Vec<Value> = Vec::new();
                for part in &msg.content {
                    match part {
                        Part::ToolResult { call_id, content } => {
                            if !user_parts.is_empty() {
                                openai_messages.push(flush_user_parts(&mut user_parts));
                            }
                            openai_messages.push(json!({
                                "role": "tool",
                                "tool_call_id": call_id,
                                "content": content,
                            }));
                        }
                        Part::Text(text) => {
                            user_parts.push(json!({"type": "text", "text": text}));
                        }
                        Part::Image(Image::Base64 { media_type, data }) => {
                            user_parts.push(json!({
                                "type": "image_url",
                                "image_url": {"url": format!("data:{media_type};base64,{data}")},
                            }));
                        }
                        Part::Image(Image::Url(url)) => {
                            user_parts.push(json!({
                                "type": "image_url",
                                "image_url": {"url": url},
                            }));
                        }
                        Part::ToolCall { .. } => {}
                    }
                }
                if !user_parts.is_empty() {
                    openai_messages.push(flush_user_parts(&mut user_parts));
                }
            }
            Role::Assistant => {
                let mut text_buf = String::new();
                let mut tool_calls: Vec<Value> = Vec::new();
                for part in &msg.content {
                    match part {
                        Part::Text(text) => text_buf.push_str(text),
                        Part::ToolCall {
                            id,
                            name,
                            arguments,
                        } => {
                            tool_calls.push(json!({
                                "id": id,
                                "type": "function",
                                "function": {
                                    "name": name,
                                    "arguments": Value::Object(arguments.clone()).to_string(),
                                }
                            }));
                        }
                        _ => {}
                    }
                }
                let mut out = Map::new();
                out.insert("role".to_owned(), json!("assistant"));
                if !text_buf.is_empty() || tool_calls.is_empty() {
                    out.insert("content".to_owned(), json!(text_buf));
                } else {
                    out.insert("content".to_owned(), Value::Null);
                }
                if !tool_calls.is_empty() {
                    out.insert("tool_calls".to_owned(), Value::Array(tool_calls));
                }
                openai_messages.push(Value::Object(out));
            }
        }
    }

    let mut body = Map::new();
    body.insert("model".to_owned(), json!(request.model));
    body.insert("messages".to_owned(), Value::Array(openai_messages));
    let max_tokens = if openai_api {
        "max_completion_tokens"
    } else {
        "max_tokens"
    };
    body.insert(max_tokens.to_owned(), json!(request.max_tokens));
    if let Some(temperature) = request.temperature {
        body.insert("temperature".to_owned(), json!(temperature));
    }
    if let Some(top_p) = request.top_p {
        body.insert("top_p".to_owned(), json!(top_p));
    }
    if !request.stop_sequences.is_empty() {
        body.insert("stop".to_owned(), json!(request.stop_sequences));
    }
    if request.stream {
        body.insert("stream".to_owned(), json!(true));
        body.insert("stream_options".to_owned(), json!({"include_usage": true}));
    }
    if !request.tools.is_empty() {
        let tools: Vec<Value> = request
            .tools
            .iter()
            .map(|tool| {
                let mut func = Map::new();
                func.insert("name".to_owned(), json!(tool.name));
                if let Some(desc) = &tool.description {
                    func.insert("description".to_owned(), json!(desc));
                }
                func.insert("parameters".to_owned(), tool.parameters.clone());
                json!({"type": "function", "function": func})
            })
            .collect();
        body.insert("tools".to_owned(), Value::Array(tools));
    }
    if let Some(choice) = &request.tool_choice {
        let val = match choice {
            ToolChoice::Auto => json!("auto"),
            ToolChoice::None => json!("none"),
            ToolChoice::Required => json!("required"),
            ToolChoice::Named(name) => json!({"type": "function", "function": {"name": name}}),
        };
        body.insert("tool_choice".to_owned(), val);
    }
    if let Some(parallel) = request.parallel_tool_calls {
        body.insert("parallel_tool_calls".to_owned(), json!(parallel));
    }
    if let Some(user) = &request.user
        && user.len() <= MAX_USER_BYTES
    {
        body.insert("user".to_owned(), json!(user));
    }

    Value::Object(body).to_string().into_bytes()
}

fn flush_user_parts(parts: &mut Vec<Value>) -> Value {
    if parts.len() == 1
        && parts[0].get("type").and_then(Value::as_str) == Some("text")
        && let Some(text) = parts[0].get("text").and_then(Value::as_str)
    {
        let msg = json!({"role": "user", "content": text});
        parts.clear();
        return msg;
    }
    let taken = std::mem::take(parts);
    json!({"role": "user", "content": taken})
}

/// Decodes a non-streaming OpenAI Chat Completions JSON response into [`ChatResponse`].
pub(crate) fn decode_openai_response(bytes: &[u8]) -> Result<ChatResponse, ReverseDecodeError> {
    let value: Value = serde_json::from_slice(bytes).map_err(|_| ReverseDecodeError)?;
    let object = value.as_object().ok_or(ReverseDecodeError)?;
    let id = object
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or("openai")
        .to_owned();

    let mut output = Vec::new();
    let mut stop_reason = None;
    if let Some(choice) = object
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_object)
    {
        if let Some(msg) = choice.get("message").and_then(Value::as_object) {
            if let Some(text) = msg.get("content").and_then(Value::as_str)
                && !text.is_empty()
            {
                output.push(OutputPart::Text(text.to_owned()));
            }
            if let Some(calls) = msg.get("tool_calls").and_then(Value::as_array) {
                for (idx, call) in calls.iter().enumerate() {
                    let Some(c_obj) = call.as_object() else {
                        continue;
                    };
                    let call_id = c_obj
                        .get("id")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                        .unwrap_or_else(|| format!("toolu_{idx}"));
                    if let Some(func) = c_obj.get("function").and_then(Value::as_object)
                        && let Some(name) = func.get("name").and_then(Value::as_str)
                    {
                        let arguments = func
                            .get("arguments")
                            .and_then(Value::as_str)
                            .unwrap_or("{}")
                            .to_owned();
                        output.push(OutputPart::ToolCall {
                            id: call_id,
                            name: name.to_owned(),
                            arguments,
                        });
                    }
                }
            }
        }
        stop_reason = map_openai_finish_reason(choice.get("finish_reason").and_then(Value::as_str));
    }

    let usage = object
        .get("usage")
        .and_then(parse_openai_usage)
        .unwrap_or_default();

    Ok(ChatResponse {
        id,
        output,
        stop_reason,
        usage,
    })
}

/// Encodes [`ChatResponse`] as an Anthropic Messages JSON response.
pub(crate) fn encode_anthropic_response(model: &str, response: &ChatResponse) -> Vec<u8> {
    let mut content: Vec<Value> = Vec::new();
    for part in &response.output {
        match part {
            OutputPart::Text(text) => content.push(json!({"type": "text", "text": text})),
            OutputPart::ToolCall {
                id,
                name,
                arguments,
            } => {
                let input = serde_json::from_str::<Value>(arguments)
                    .ok()
                    .filter(Value::is_object)
                    .unwrap_or_else(|| Value::Object(Map::new()));
                content.push(json!({
                    "type": "tool_use",
                    "id": id,
                    "name": name,
                    "input": input,
                }));
            }
        }
    }
    let msg_id = if response.id.starts_with("msg_") {
        response.id.clone()
    } else {
        format!("msg_{}", response.id)
    };
    json!({
        "id": msg_id,
        "type": "message",
        "role": "assistant",
        "model": model,
        "content": content,
        "stop_reason": anthropic_stop_reason(response.stop_reason),
        "stop_sequence": null,
        "usage": {
            "input_tokens": response.usage.input_tokens,
            "output_tokens": response.usage.output_tokens,
            "cache_read_input_tokens": response.usage.cache_read_input_tokens,
            "cache_creation_input_tokens": response.usage.cache_creation_input_tokens,
        }
    })
    .to_string()
    .into_bytes()
}

pub(crate) fn decode_openai_error(bytes: &[u8]) -> Option<ProviderError> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    let err = value.get("error")?.as_object()?;
    let message = err.get("message")?.as_str()?.to_owned();
    let kind = err
        .get("type")
        .or_else(|| err.get("code"))
        .and_then(Value::as_str)
        .unwrap_or("api_error")
        .to_owned();
    Some(ProviderError { kind, message })
}

pub(crate) fn encode_anthropic_error(error: &ProviderError) -> Vec<u8> {
    json!({
        "type": "error",
        "error": {
            "type": error.kind,
            "message": error.message,
        }
    })
    .to_string()
    .into_bytes()
}

/// The Anthropic error type of an upstream error status.
fn anthropic_error_type(status: StatusCode) -> &'static str {
    match status.as_u16() {
        401 => "authentication_error",
        403 => "permission_error",
        404 => "not_found_error",
        413 => "request_too_large",
        429 => "rate_limit_error",
        400..=499 => "invalid_request_error",
        529 => "overloaded_error",
        _ => "api_error",
    }
}

fn parse_openai_usage(value: &Value) -> Option<Usage> {
    let obj = value.as_object()?;
    let prompt = obj
        .get("prompt_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cached = obj
        .get("prompt_tokens_details")
        .and_then(Value::as_object)
        .and_then(|d| d.get("cached_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let output = obj
        .get("completion_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    Some(Usage {
        input_tokens: prompt.saturating_sub(cached),
        output_tokens: output,
        cache_read_input_tokens: cached,
        cache_creation_input_tokens: 0,
    })
}

fn map_openai_finish_reason(reason: Option<&str>) -> Option<StopReason> {
    match reason? {
        "stop" => Some(StopReason::EndTurn),
        "length" => Some(StopReason::MaxTokens),
        "tool_calls" | "function_call" => Some(StopReason::ToolUse),
        "content_filter" => Some(StopReason::Refusal),
        _ => Some(StopReason::EndTurn),
    }
}

fn anthropic_stop_reason(reason: Option<StopReason>) -> Option<&'static str> {
    reason.map(|r| match r {
        StopReason::EndTurn => "end_turn",
        StopReason::StopSequence => "stop_sequence",
        StopReason::MaxTokens => "max_tokens",
        StopReason::ToolUse => "tool_use",
        StopReason::Refusal => "refusal",
    })
}

/// Translates an upstream OpenAI Chat Completions response into a native
/// Anthropic Messages response (JSON or SSE).
pub(crate) async fn response_with_model(
    upstream: axum::http::Response<Body>,
    request: &ChatRequest,
    model: String,
) -> Response {
    let (parts, body) = upstream.into_parts();
    let mut headers = providers::openai::response_headers(&parts.headers);
    headers.retain(|name, _| matches!(name.as_str(), "retry-after" | "x-upstream-request-id"));

    let mut response = if parts.status.is_success() && request.stream {
        (
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            translate_openai_to_anthropic_stream(body, model),
        )
            .into_response()
    } else if let Ok(bytes) = to_bytes(body, MAX_RESPONSE_BYTES).await {
        if parts.status.is_success() {
            match decode_openai_response(&bytes) {
                Ok(decoded) => (
                    [(header::CONTENT_TYPE, "application/json")],
                    encode_anthropic_response(&model, &decoded),
                )
                    .into_response(),
                Err(_) => GatewayError::UpstreamError.render(ErrorDialect::Anthropic),
            }
        } else if let Some(mut error) = decode_openai_error(&bytes) {
            error.kind = anthropic_error_type(parts.status).to_owned();
            (
                parts.status,
                [(header::CONTENT_TYPE, "application/json")],
                encode_anthropic_error(&error),
            )
                .into_response()
        } else {
            GatewayError::UpstreamError.render(ErrorDialect::Anthropic)
        }
    } else {
        GatewayError::UpstreamError.render(ErrorDialect::Anthropic)
    };
    response.headers_mut().extend(headers);
    response
}

/// Incremental SSE body adapter: OpenAI Chat Completions chunks -> Anthropic
/// Messages SSE events.
pub(crate) fn translate_openai_to_anthropic_stream<B>(upstream: B, model: String) -> Body
where
    B: HttpBody<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    Body::new(ReverseStreamBody {
        upstream: Some(Body::new(upstream)),
        parser: SseParser::new(MAX_EVENT_BYTES),
        state: ReverseStreamState::new(model),
        pending_error: None,
    })
}

struct ReverseStreamState {
    model: String,
    started: bool,
    finished: bool,
    text_block_index: Option<u32>,
    next_block_index: u32,
    open_block: Option<u32>,
    tool_blocks: Vec<(u32, u32)>,
    stop_reason: Option<StopReason>,
    usage: Usage,
}

impl ReverseStreamState {
    fn new(model: String) -> Self {
        Self {
            model,
            started: false,
            finished: false,
            text_block_index: None,
            next_block_index: 0,
            open_block: None,
            tool_blocks: Vec::new(),
            stop_reason: None,
            usage: Usage::default(),
        }
    }

    fn ensure_started(&mut self, id: &str, out: &mut Vec<u8>) {
        if self.started {
            return;
        }
        self.started = true;
        let msg_id = if id.starts_with("msg_") {
            id.to_owned()
        } else {
            format!("msg_{id}")
        };
        write_sse(
            out,
            "message_start",
            &json!({
                "type": "message_start",
                "message": {
                    "id": msg_id,
                    "type": "message",
                    "role": "assistant",
                    "model": self.model,
                    "content": [],
                    "stop_reason": null,
                    "stop_sequence": null,
                    "usage": {
                        "input_tokens": self.usage.input_tokens,
                        "output_tokens": 0,
                        "cache_read_input_tokens": self.usage.cache_read_input_tokens,
                        "cache_creation_input_tokens": 0,
                    }
                }
            }),
        );
    }

    fn handle_chunk(&mut self, data: &str, out: &mut Vec<u8>) -> Result<bool, ReverseDecodeError> {
        if data == "[DONE]" {
            self.finish(out);
            return Ok(true);
        }
        let value: Value = serde_json::from_str(data).map_err(|_| ReverseDecodeError)?;
        let obj = value.as_object().ok_or(ReverseDecodeError)?;

        if let Some(error) = obj.get("error").and_then(Value::as_object) {
            self.finished = true;
            let message = error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("Upstream error");
            write_sse(
                out,
                "error",
                &json!({"type": "error", "error": {"type": "api_error", "message": message}}),
            );
            return Ok(true);
        }

        if let Some(usage) = obj.get("usage").and_then(parse_openai_usage) {
            self.usage = usage;
        }

        let id = obj
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("openai");
        self.ensure_started(id, out);

        if let Some(choice) = obj
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(Value::as_object)
        {
            if let Some(delta) = choice.get("delta").and_then(Value::as_object) {
                if let Some(text) = delta.get("content").and_then(Value::as_str)
                    && !text.is_empty()
                {
                    let block_idx = match self.text_block_index {
                        Some(idx) => idx,
                        None => {
                            let idx = self.open_block(out);
                            self.text_block_index = Some(idx);
                            write_sse(
                                out,
                                "content_block_start",
                                &json!({
                                    "type": "content_block_start",
                                    "index": idx,
                                    "content_block": {"type": "text", "text": ""},
                                }),
                            );
                            idx
                        }
                    };
                    write_sse(
                        out,
                        "content_block_delta",
                        &json!({
                            "type": "content_block_delta",
                            "index": block_idx,
                            "delta": {"type": "text_delta", "text": text},
                        }),
                    );
                }
                if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
                    for call in calls {
                        let Some(c_obj) = call.as_object() else {
                            continue;
                        };
                        let tool_idx = c_obj
                            .get("index")
                            .and_then(Value::as_u64)
                            .and_then(|n| u32::try_from(n).ok())
                            .unwrap_or(0);
                        let block_idx = if let Some(&(_, idx)) =
                            self.tool_blocks.iter().find(|&&(t, _)| t == tool_idx)
                        {
                            idx
                        } else {
                            let idx = self.open_block(out);
                            self.tool_blocks.push((tool_idx, idx));
                            let call_id = c_obj
                                .get("id")
                                .and_then(Value::as_str)
                                .map(str::to_owned)
                                .unwrap_or_else(|| format!("toolu_{tool_idx}"));
                            let name = c_obj
                                .get("function")
                                .and_then(Value::as_object)
                                .and_then(|f| f.get("name"))
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            write_sse(
                                out,
                                "content_block_start",
                                &json!({
                                    "type": "content_block_start",
                                    "index": idx,
                                    "content_block": {
                                        "type": "tool_use",
                                        "id": call_id,
                                        "name": name,
                                        "input": {},
                                    }
                                }),
                            );
                            idx
                        };
                        if let Some(args) = c_obj
                            .get("function")
                            .and_then(Value::as_object)
                            .and_then(|f| f.get("arguments"))
                            .and_then(Value::as_str)
                            && !args.is_empty()
                        {
                            write_sse(
                                out,
                                "content_block_delta",
                                &json!({
                                    "type": "content_block_delta",
                                    "index": block_idx,
                                    "delta": {"type": "input_json_delta", "partial_json": args},
                                }),
                            );
                        }
                    }
                }
            }
            if let Some(reason) =
                map_openai_finish_reason(choice.get("finish_reason").and_then(Value::as_str))
            {
                self.stop_reason = Some(reason);
            }
        }
        Ok(false)
    }

    /// Closes the open block, as Messages streams one block at a time, and
    /// returns the index of the next.
    fn open_block(&mut self, out: &mut Vec<u8>) -> u32 {
        self.close_block(out);
        let index = self.next_block_index;
        self.next_block_index = index.saturating_add(1);
        self.open_block = Some(index);
        index
    }

    fn close_block(&mut self, out: &mut Vec<u8>) {
        self.text_block_index = None;
        if let Some(index) = self.open_block.take() {
            write_sse(
                out,
                "content_block_stop",
                &json!({"type": "content_block_stop", "index": index}),
            );
        }
    }

    fn finish(&mut self, out: &mut Vec<u8>) {
        if self.finished || !self.started {
            return;
        }
        self.finished = true;
        self.close_block(out);
        write_sse(
            out,
            "message_delta",
            &json!({
                "type": "message_delta",
                "delta": {
                    "stop_reason": anthropic_stop_reason(self.stop_reason.or(Some(StopReason::EndTurn))),
                    "stop_sequence": null,
                },
                "usage": {
                    "input_tokens": self.usage.input_tokens,
                    "output_tokens": self.usage.output_tokens,
                    "cache_read_input_tokens": self.usage.cache_read_input_tokens,
                    "cache_creation_input_tokens": 0,
                }
            }),
        );
        write_sse(out, "message_stop", &json!({"type": "message_stop"}));
    }
}

fn write_sse(out: &mut Vec<u8>, event: &str, data: &Value) {
    out.extend_from_slice(b"event: ");
    out.extend_from_slice(event.as_bytes());
    out.extend_from_slice(b"\ndata: ");
    out.extend_from_slice(data.to_string().as_bytes());
    out.extend_from_slice(b"\n\n");
}

struct ReverseStreamBody {
    upstream: Option<Body>,
    parser: SseParser,
    state: ReverseStreamState,
    pending_error: Option<BoxError>,
}

impl HttpBody for ReverseStreamBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if let Some(error) = self.pending_error.take() {
            return Poll::Ready(Some(Err(error)));
        }
        while let Some(upstream) = &mut self.upstream {
            match ready!(Pin::new(upstream).poll_frame(cx)) {
                Some(Ok(frame)) => {
                    let Ok(bytes) = frame.into_data() else {
                        continue;
                    };
                    let mut slice = bytes.as_ref();
                    let mut out = Vec::new();
                    let mut done = false;
                    let mut err: Option<BoxError> = None;
                    loop {
                        match self.parser.next_event(&mut slice) {
                            Ok(Some(ev)) => match self.state.handle_chunk(&ev.data, &mut out) {
                                Ok(true) => {
                                    done = true;
                                    break;
                                }
                                Ok(false) => {}
                                Err(e) => {
                                    err = Some(e.into());
                                    break;
                                }
                            },
                            Ok(None) => break,
                            Err(e) => {
                                err = Some(e.into());
                                break;
                            }
                        }
                    }
                    if done {
                        self.upstream = None;
                    } else if let Some(error) = err {
                        self.upstream = None;
                        if out.is_empty() {
                            return Poll::Ready(Some(Err(error)));
                        }
                        self.pending_error = Some(error);
                    }
                    if !out.is_empty() {
                        return Poll::Ready(Some(Ok(Frame::data(Bytes::from(out)))));
                    }
                }
                Some(Err(error)) => {
                    self.upstream = None;
                    return Poll::Ready(Some(Err(error.into())));
                }
                None => {
                    self.upstream = None;
                    // Some compatible servers omit `[DONE]`, but a stream
                    // without a finish reason was cut off.
                    if self.state.stop_reason.is_none() {
                        return Poll::Ready(Some(Err(TruncatedStream.into())));
                    }
                    let mut out = Vec::new();
                    self.state.finish(&mut out);
                    if !out.is_empty() {
                        return Poll::Ready(Some(Ok(Frame::data(Bytes::from(out)))));
                    }
                    return Poll::Ready(None);
                }
            }
        }
        Poll::Ready(None)
    }

    fn is_end_stream(&self) -> bool {
        self.upstream.is_none() && self.pending_error.is_none()
    }
}

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt;

    use super::*;

    #[test]
    fn translates_anthropic_request_with_tools_to_openai() {
        let input = json!({
            "model": "claude-alias",
            "max_tokens": 512,
            "system": [{"type": "text", "text": "Be brief."}],
            "messages": [
                {"role": "user", "content": "Weather in NYC?"},
                {
                    "role": "assistant",
                    "content": [{
                        "type": "tool_use",
                        "id": "toolu_1",
                        "name": "get_weather",
                        "input": {"city": "NYC"}
                    }]
                },
                {
                    "role": "user",
                    "content": [{
                        "type": "tool_result",
                        "tool_use_id": "toolu_1",
                        "content": "72F sunny"
                    }]
                }
            ],
            "tools": [{
                "name": "get_weather",
                "description": "Weather lookup",
                "input_schema": {"type": "object"}
            }],
            "tool_choice": {"type": "tool", "name": "get_weather"}
        });
        let ir = decode_anthropic_request(input.to_string().as_bytes(), 4096).unwrap();
        let encoded: Value = serde_json::from_slice(&encode_openai_request(&ir, false)).unwrap();
        assert_eq!(
            encoded["messages"][0],
            json!({"role": "system", "content": "Be brief."})
        );
        assert_eq!(encoded["messages"][2]["tool_calls"][0]["id"], "toolu_1");
        assert_eq!(
            encoded["messages"][3],
            json!({"role": "tool", "tool_call_id": "toolu_1", "content": "72F sunny"})
        );
        assert_eq!(
            encoded["tool_choice"],
            json!({"type": "function", "function": {"name": "get_weather"}})
        );
    }

    #[test]
    fn translates_openai_json_response_to_anthropic_message() {
        let resp = decode_openai_response(
            br#"{
                "id": "chatcmpl-123",
                "choices": [{
                    "message": {
                        "role": "assistant",
                        "content": "It is sunny.",
                        "tool_calls": [{
                            "id": "call_1",
                            "type": "function",
                            "function": {"name": "notify", "arguments": "{\"ok\":true}"}
                        }]
                    },
                    "finish_reason": "tool_calls"
                }],
                "usage": {
                    "prompt_tokens": 30,
                    "completion_tokens": 12,
                    "prompt_tokens_details": {"cached_tokens": 5}
                }
            }"#,
        )
        .unwrap();
        let encoded: Value =
            serde_json::from_slice(&encode_anthropic_response("claude-alias", &resp)).unwrap();
        assert_eq!(encoded["id"], "msg_chatcmpl-123");
        assert_eq!(encoded["type"], "message");
        assert_eq!(encoded["model"], "claude-alias");
        assert_eq!(encoded["stop_reason"], "tool_use");
        assert_eq!(
            encoded["content"][0],
            json!({"type": "text", "text": "It is sunny."})
        );
        assert_eq!(encoded["content"][1]["type"], "tool_use");
        assert_eq!(encoded["content"][1]["input"], json!({"ok": true}));
        assert_eq!(encoded["usage"]["input_tokens"], 25);
        assert_eq!(encoded["usage"]["cache_read_input_tokens"], 5);
        assert_eq!(encoded["usage"]["output_tokens"], 12);
    }

    #[tokio::test]
    async fn translates_openai_sse_stream_to_anthropic_events() {
        let sse = concat!(
            "data: {\"id\":\"chatcmpl-9\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Hello \"},\"finish_reason\":null}]}\n\n",
            "data: {\"id\":\"chatcmpl-9\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"world\"},\"finish_reason\":\"stop\"}]}\n\n",
            "data: {\"id\":\"chatcmpl-9\",\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":4}}\n\n",
            "data: [DONE]\n\n",
        );
        let body = translate_openai_to_anthropic_stream(
            Body::from(sse.to_owned()),
            "claude-alias".to_owned(),
        );
        let collected = body.collect().await.unwrap().to_bytes();
        let text = std::str::from_utf8(&collected).unwrap();
        assert!(text.contains("event: message_start\n"), "{text}");
        assert!(text.contains("event: content_block_start\n"), "{text}");
        assert!(text.contains("\"text\":\"Hello \""), "{text}");
        assert!(text.contains("\"text\":\"world\""), "{text}");
        assert!(text.contains("event: content_block_stop\n"), "{text}");
        assert!(text.contains("event: message_delta\n"), "{text}");
        assert!(text.contains("\"stop_reason\":\"end_turn\""), "{text}");
        assert!(text.contains("\"output_tokens\":4"), "{text}");
        assert!(text.contains("event: message_stop\n"), "{text}");
    }

    async fn stream(sse: &str) -> Result<String, String> {
        translate_openai_to_anthropic_stream(Body::from(sse.to_owned()), "alias".to_owned())
            .collect()
            .await
            .map(|body| String::from_utf8(body.to_bytes().to_vec()).unwrap())
            .map_err(|error| error.to_string())
    }

    #[tokio::test]
    async fn a_stream_cut_off_before_a_finish_reason_is_an_error() {
        let chunk = r#"data: {"id":"c","choices":[{"delta":{"content":"Hel"}}]}"#;
        assert!(stream(&format!("{chunk}\n\n")).await.is_err());
        assert!(stream("").await.is_err());
        // A finish reason without `[DONE]` still completes.
        let end = r#"data: {"id":"c","choices":[{"delta":{},"finish_reason":"stop"}]}"#;
        let text = stream(&format!("{chunk}\n\n{end}\n\n")).await.unwrap();
        assert!(text.contains("message_stop"), "{text}");
    }

    #[tokio::test]
    async fn a_stream_error_chunk_becomes_an_error_event() {
        let text = stream("data: {\"error\":{\"message\":\"overloaded\"}}\n\n")
            .await
            .unwrap();
        assert!(text.starts_with("event: error\n"), "{text}");
        assert!(!text.contains("message_stop"), "{text}");
    }

    #[tokio::test]
    async fn content_blocks_never_overlap() {
        let text = stream(concat!(
            r#"data: {"id":"c","choices":[{"delta":{"content":"Hi"}}]}"#,
            "\n\n",
            r#"data: {"id":"c","choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"f","arguments":"{}"}}]}}]}"#,
            "\n\n",
            r#"data: {"id":"c","choices":[{"delta":{"tool_calls":[{"index":1,"id":"b","function":{"name":"g","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}"#,
            "\n\ndata: [DONE]\n\n",
        ))
        .await
        .unwrap();
        let blocks: Vec<&str> = text
            .lines()
            .filter_map(|line| line.strip_prefix("event: content_block_"))
            .filter(|kind| *kind != "delta")
            .collect();
        assert_eq!(blocks, ["start", "stop", "start", "stop", "start", "stop"]);
    }

    #[test]
    fn requests_use_the_token_limit_field_the_target_accepts() {
        let body = json!({
            "model": "alias", "max_tokens": 9, "messages": [{"role": "user", "content": "Hi"}],
            "metadata": {"user_id": "u".repeat(65)},
        });
        let ir = decode_anthropic_request(body.to_string().as_bytes(), 1).unwrap();
        for (openai_api, present, absent) in [
            (true, "max_completion_tokens", "max_tokens"),
            (false, "max_tokens", "max_completion_tokens"),
        ] {
            let sent: Value =
                serde_json::from_slice(&encode_openai_request(&ir, openai_api)).unwrap();
            assert_eq!(sent[present], 9);
            assert!(sent.get(absent).is_none());
            assert!(sent.get("user").is_none(), "over OpenAI's length limit");
        }
    }

    #[test]
    fn content_that_cannot_be_translated_is_rejected_not_dropped() {
        let decode = |content: Value, tools: Value| {
            let body = json!({
                "model": "alias", "max_tokens": 9, "tools": tools,
                "messages": [{"role": "user", "content": content}],
            });
            decode_anthropic_request(body.to_string().as_bytes(), 1)
        };
        let image = json!([{"type": "tool_result", "tool_use_id": "t", "content": [
            {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "AA=="}}
        ]}]);
        assert!(decode(image, json!([])).is_err());
        let server_tool = json!([{"type": "web_search_20250305", "name": "web_search"}]);
        assert!(decode(json!("Hi"), server_tool).is_err());
        // Thinking from earlier Anthropic turns is not portable and is left out.
        let thinking = json!([
            {"type": "thinking", "thinking": "hm", "signature": "s"},
            {"type": "text", "text": "Hi"},
        ]);
        let ir = decode(thinking, json!([])).unwrap();
        assert_eq!(ir.messages[0].content, [Part::Text("Hi".to_owned())]);
    }
}
