//! Google Gemini `generateContent` / `streamGenerateContent` codec.

use std::collections::HashMap;

use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::translate::ir::{
    ChatRequest, ChatResponse, Image, OutputPart, Part, ProviderError, Role, StopReason,
    StreamEvent, ToolChoice, Usage,
};

#[derive(Debug, thiserror::Error)]
#[error("invalid Gemini response")]
pub(crate) struct GeminiDecodeError;

/// Encodes a provider-neutral [`ChatRequest`] as a Gemini `generateContent`
/// JSON request body.
pub(crate) fn encode_request(request: &ChatRequest) -> Vec<u8> {
    let mut body = Map::new();

    if !request.system.is_empty() {
        let parts: Vec<Value> = request
            .system
            .iter()
            .map(|text| json!({"text": text}))
            .collect();
        body.insert("systemInstruction".to_owned(), json!({"parts": parts}));
    }

    // Track tool call ID -> function name so ToolResult can emit Gemini's
    // `functionResponse.name`. Filled in conversation order, so a reused ID
    // resolves to the latest preceding call.
    let mut tool_names: HashMap<&str, &str> = HashMap::new();

    let contents: Vec<Value> = request
        .messages
        .iter()
        .map(|message| {
            let role = match message.role {
                Role::User => "user",
                Role::Assistant => "model",
            };
            let parts: Vec<Value> = message
                .content
                .iter()
                .map(|part| match part {
                    Part::Text(text) => json!({"text": text}),
                    Part::Image(Image::Base64 { media_type, data }) => json!({
                        "inlineData": {"mimeType": media_type, "data": data}
                    }),
                    Part::Image(Image::Url(url)) => json!({
                        "fileData": {"fileUri": url}
                    }),
                    Part::ToolCall {
                        id,
                        name,
                        arguments,
                    } => {
                        tool_names.insert(id.as_str(), name.as_str());
                        json!({
                            "functionCall": {"name": name, "args": arguments}
                        })
                    }
                    Part::ToolResult { call_id, content } => {
                        let name = tool_names
                            .get(call_id.as_str())
                            .copied()
                            .unwrap_or(call_id.as_str());
                        let response_val = serde_json::from_str::<Value>(content)
                            .ok()
                            .filter(Value::is_object)
                            .unwrap_or_else(|| json!({"result": content}));
                        json!({
                            "functionResponse": {
                                "name": name,
                                "response": response_val,
                            }
                        })
                    }
                })
                .collect();
            json!({"role": role, "parts": parts})
        })
        .collect();
    body.insert("contents".to_owned(), Value::Array(contents));

    let mut gen_config = Map::new();
    gen_config.insert("maxOutputTokens".to_owned(), json!(request.max_tokens));
    if let Some(temperature) = request.temperature {
        gen_config.insert("temperature".to_owned(), json!(temperature));
    }
    if let Some(top_p) = request.top_p {
        gen_config.insert("topP".to_owned(), json!(top_p));
    }
    if !request.stop_sequences.is_empty() {
        gen_config.insert("stopSequences".to_owned(), json!(request.stop_sequences));
    }
    body.insert("generationConfig".to_owned(), Value::Object(gen_config));

    if !request.tools.is_empty() {
        let decls: Vec<Value> = request
            .tools
            .iter()
            .map(|tool| {
                let mut decl = Map::new();
                decl.insert("name".to_owned(), json!(tool.name));
                if let Some(desc) = &tool.description {
                    decl.insert("description".to_owned(), json!(desc));
                }
                if !tool.parameters.is_null() {
                    // `parameters` accepts only an OpenAPI subset and rejects
                    // common keywords such as `additionalProperties`.
                    decl.insert("parametersJsonSchema".to_owned(), tool.parameters.clone());
                }
                Value::Object(decl)
            })
            .collect();
        body.insert("tools".to_owned(), json!([{"functionDeclarations": decls}]));
    }

    if let Some(choice) = &request.tool_choice {
        let config = match choice {
            ToolChoice::Auto => json!({"mode": "AUTO"}),
            ToolChoice::None => json!({"mode": "NONE"}),
            ToolChoice::Required => json!({"mode": "ANY"}),
            ToolChoice::Named(name) => json!({
                "mode": "ANY",
                "allowedFunctionNames": [name],
            }),
        };
        body.insert(
            "toolConfig".to_owned(),
            json!({"functionCallingConfig": config}),
        );
    }

    Value::Object(body).to_string().into_bytes()
}

/// Decodes a non-streaming Gemini `GenerateContentResponse` JSON payload.
pub(crate) fn decode_response(bytes: &[u8]) -> Result<ChatResponse, GeminiDecodeError> {
    let value: Value = serde_json::from_slice(bytes).map_err(|_| GeminiDecodeError)?;
    let object = value.as_object().ok_or(GeminiDecodeError)?;
    let id = response_id(object);

    let mut output = Vec::new();
    let mut blocked = prompt_blocked(object);
    let mut raw_finish: Option<&str> = None;
    let mut has_tool_calls = false;

    if let Some(candidate) = object
        .get("candidates")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_object)
    {
        blocked = false;
        raw_finish = candidate.get("finishReason").and_then(Value::as_str);
        if let Some(parts) = candidate
            .get("content")
            .and_then(Value::as_object)
            .and_then(|c| c.get("parts"))
            .and_then(Value::as_array)
        {
            let mut call_index = 0u32;
            for part in parts {
                let Some(part_obj) = part.as_object().filter(|part| !is_thought(part)) else {
                    continue;
                };
                if let Some(text) = part_obj.get("text").and_then(Value::as_str)
                    && !text.is_empty()
                {
                    output.push(OutputPart::Text(text.to_owned()));
                }
                if let Some(call) = part_obj.get("functionCall").and_then(Value::as_object)
                    && let Some(name) = call.get("name").and_then(Value::as_str)
                {
                    let args = call
                        .get("args")
                        .cloned()
                        .unwrap_or_else(|| Value::Object(Map::new()));
                    output.push(OutputPart::ToolCall {
                        id: tool_call_id(call, &id, call_index),
                        name: name.to_owned(),
                        arguments: args.to_string(),
                    });
                    call_index = call_index.saturating_add(1);
                    has_tool_calls = true;
                }
            }
        }
    }

    let stop_reason = if blocked {
        Some(StopReason::Refusal)
    } else {
        map_finish_reason(raw_finish, has_tool_calls)
    };
    let usage = object
        .get("usageMetadata")
        .and_then(parse_usage_metadata)
        .unwrap_or_default();

    Ok(ChatResponse {
        id,
        output,
        stop_reason,
        usage,
    })
}

/// Decodes a Gemini error response `{ "error": { "status", "message" } }`.
pub(crate) fn decode_error(bytes: &[u8]) -> Option<ProviderError> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    let err = value.get("error")?.as_object()?;
    let message = err.get("message")?.as_str()?.to_owned();
    let kind = err
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("api_error")
        .to_lowercase();
    Some(ProviderError { kind, message })
}

/// Whether the prompt itself was blocked; such responses have no candidates.
fn prompt_blocked(response: &Map<String, Value>) -> bool {
    response
        .get("promptFeedback")
        .and_then(|feedback| feedback.get("blockReason"))
        .is_some_and(Value::is_string)
}

/// Whether a part summarizes the model's thinking instead of its answer.
fn is_thought(part: &Map<String, Value>) -> bool {
    part.get("thought").and_then(Value::as_bool) == Some(true)
}

/// Gemini's own call ID, or one that is unique across the responses of a
/// conversation.
fn tool_call_id(call: &Map<String, Value>, response_id: &str, index: u32) -> String {
    match call.get("id").and_then(Value::as_str) {
        Some(id) if !id.is_empty() => id.to_owned(),
        _ => format!("call_{response_id}_{index}"),
    }
}

/// The response ID, or a random one when the response has none.
fn response_id(response: &Map<String, Value>) -> String {
    response
        .get("responseId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map_or_else(|| Uuid::new_v4().simple().to_string(), str::to_owned)
}

fn map_finish_reason(reason: Option<&str>, has_tool_calls: bool) -> Option<StopReason> {
    match reason? {
        "STOP" if has_tool_calls => Some(StopReason::ToolUse),
        "STOP" => Some(StopReason::EndTurn),
        "MAX_TOKENS" => Some(StopReason::MaxTokens),
        "SAFETY" | "RECITATION" | "BLOCKLIST" | "PROHIBITED_CONTENT" | "SPII" => {
            Some(StopReason::Refusal)
        }
        "STOP_SEQUENCE" => Some(StopReason::StopSequence),
        _ if has_tool_calls => Some(StopReason::ToolUse),
        _ => Some(StopReason::EndTurn),
    }
}

pub(crate) fn parse_usage_metadata(value: &Value) -> Option<Usage> {
    let obj = value.as_object()?;
    let prompt = obj
        .get("promptTokenCount")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cached = obj
        .get("cachedContentTokenCount")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let count = |key: &str| obj.get(key).and_then(Value::as_u64).unwrap_or(0);
    let output = count("candidatesTokenCount").saturating_add(count("thoughtsTokenCount"));
    Some(Usage {
        input_tokens: prompt.saturating_sub(cached),
        output_tokens: output,
        cache_read_input_tokens: cached,
        cache_creation_input_tokens: 0,
    })
}

/// Incremental decoder for Gemini `streamGenerateContent?alt=sse` JSON chunks.
#[derive(Default)]
pub(crate) struct GeminiStreamDecoder {
    id: String,
    started: bool,
    stopped: bool,
    has_tool_calls: bool,
    next_tool_index: u32,
    last_finish_reason: Option<StopReason>,
    usage: Usage,
}

impl GeminiStreamDecoder {
    pub(crate) fn decode_chunk(
        &mut self,
        data: &str,
    ) -> Result<Vec<StreamEvent>, GeminiDecodeError> {
        let value: Value = serde_json::from_str(data).map_err(|_| GeminiDecodeError)?;
        let object = value.as_object().ok_or(GeminiDecodeError)?;

        if let Some(err) = object.get("error").and_then(Value::as_object) {
            let message = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("Upstream error")
                .to_owned();
            let kind = err
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("api_error")
                .to_lowercase();
            self.stopped = true;
            return Ok(vec![StreamEvent::Error(ProviderError { kind, message })]);
        }

        if let Some(usage) = object.get("usageMetadata").and_then(parse_usage_metadata) {
            self.usage = usage;
        }

        let mut events = Vec::new();
        if !self.started {
            self.started = true;
            self.id = response_id(object);
            events.push(StreamEvent::Start {
                id: self.id.clone(),
                usage: self.usage,
            });
        }

        if let Some(candidate) = object
            .get("candidates")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(Value::as_object)
        {
            if let Some(parts) = candidate
                .get("content")
                .and_then(Value::as_object)
                .and_then(|c| c.get("parts"))
                .and_then(Value::as_array)
            {
                for part in parts {
                    let Some(part_obj) = part.as_object().filter(|part| !is_thought(part)) else {
                        continue;
                    };
                    if let Some(text) = part_obj.get("text").and_then(Value::as_str)
                        && !text.is_empty()
                    {
                        events.push(StreamEvent::TextDelta(text.to_owned()));
                    }
                    if let Some(call) = part_obj.get("functionCall").and_then(Value::as_object)
                        && let Some(name) = call.get("name").and_then(Value::as_str)
                    {
                        let idx = self.next_tool_index;
                        self.next_tool_index = self.next_tool_index.saturating_add(1);
                        self.has_tool_calls = true;
                        let args = call
                            .get("args")
                            .cloned()
                            .unwrap_or_else(|| Value::Object(Map::new()));
                        events.push(StreamEvent::ToolCallStart {
                            index: idx,
                            id: tool_call_id(call, &self.id, idx),
                            name: name.to_owned(),
                        });
                        events.push(StreamEvent::ToolCallDelta {
                            index: idx,
                            arguments: args.to_string(),
                        });
                    }
                }
            }
            if let Some(reason) = map_finish_reason(
                candidate.get("finishReason").and_then(Value::as_str),
                self.has_tool_calls,
            ) {
                self.last_finish_reason = Some(reason);
            }
        } else if prompt_blocked(object) {
            self.last_finish_reason = Some(StopReason::Refusal);
        }

        Ok(events)
    }

    /// Emits the final `Stop` and `End` events when the upstream SSE stream
    /// reaches EOF, or `None` when it ended before a finish reason.
    pub(crate) fn finish(&mut self) -> Option<Vec<StreamEvent>> {
        if self.stopped {
            return Some(Vec::new());
        }
        let reason = self.last_finish_reason?;
        self.stopped = true;
        Some(vec![
            StreamEvent::Stop {
                reason: Some(reason),
                usage: self.usage,
            },
            StreamEvent::End,
        ])
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::translate::ir::{Message, Tool};

    #[test]
    fn encodes_request_with_system_tools_and_tool_results() {
        let mut args = Map::new();
        args.insert("city".to_owned(), json!("Paris"));
        let req = ChatRequest {
            model: "gemini-2.5-flash".to_owned(),
            system: vec!["Be concise.".to_owned()],
            messages: vec![
                Message {
                    role: Role::User,
                    content: vec![Part::Text("Weather?".to_owned())],
                },
                Message {
                    role: Role::Assistant,
                    content: vec![Part::ToolCall {
                        id: "call_1".to_owned(),
                        name: "get_weather".to_owned(),
                        arguments: args,
                    }],
                },
                Message {
                    role: Role::User,
                    content: vec![Part::ToolResult {
                        call_id: "call_1".to_owned(),
                        content: r#"{"temp":20}"#.to_owned(),
                    }],
                },
            ],
            max_tokens: 256,
            temperature: Some(0.2),
            top_p: Some(0.9),
            stop_sequences: vec!["END".to_owned()],
            stream: false,
            include_usage: false,
            tools: vec![Tool {
                name: "get_weather".to_owned(),
                description: Some("Get weather".to_owned()),
                parameters: json!({"type": "object"}),
            }],
            tool_choice: Some(ToolChoice::Named("get_weather".to_owned())),
            parallel_tool_calls: None,
            user: None,
            features: BTreeSet::new(),
        };

        let encoded: Value = serde_json::from_slice(&encode_request(&req)).unwrap();
        assert_eq!(
            encoded["systemInstruction"]["parts"][0]["text"],
            "Be concise."
        );
        assert_eq!(encoded["contents"][1]["role"], "model");
        assert_eq!(
            encoded["contents"][1]["parts"][0]["functionCall"]["name"],
            "get_weather"
        );
        assert_eq!(
            encoded["contents"][2]["parts"][0]["functionResponse"]["name"],
            "get_weather"
        );
        assert_eq!(
            encoded["contents"][2]["parts"][0]["functionResponse"]["response"]["temp"],
            20
        );
        assert_eq!(encoded["generationConfig"]["maxOutputTokens"], 256);
        assert_eq!(
            encoded["toolConfig"]["functionCallingConfig"]["mode"],
            "ANY"
        );
        assert_eq!(
            encoded["toolConfig"]["functionCallingConfig"]["allowedFunctionNames"][0],
            "get_weather"
        );
    }

    #[test]
    fn decodes_response_usage_and_stream_chunks() {
        let resp = decode_response(
            br#"{
                "responseId": "resp-123",
                "candidates": [{
                    "content": {"role": "model", "parts": [{"text": "Hello!"}]},
                    "finishReason": "STOP"
                }],
                "usageMetadata": {
                    "promptTokenCount": 30,
                    "cachedContentTokenCount": 10,
                    "candidatesTokenCount": 12
                }
            }"#,
        )
        .unwrap();
        assert_eq!(resp.id, "resp-123");
        assert_eq!(resp.output, [OutputPart::Text("Hello!".to_owned())]);
        assert_eq!(resp.stop_reason, Some(StopReason::EndTurn));
        assert_eq!(resp.usage.input_tokens, 20);
        assert_eq!(resp.usage.cache_read_input_tokens, 10);
        assert_eq!(resp.usage.output_tokens, 12);

        let mut decoder = GeminiStreamDecoder::default();
        let e1 = decoder
            .decode_chunk(
                r#"{"responseId":"r1","candidates":[{"content":{"parts":[{"text":"Hi "}]}}],"usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":1}}"#,
            )
            .unwrap();
        assert!(matches!(e1[0], StreamEvent::Start { .. }));
        assert_eq!(e1[1], StreamEvent::TextDelta("Hi ".to_owned()));

        let e2 = decoder
            .decode_chunk(
                r#"{"candidates":[{"content":{"parts":[{"text":"there"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":4}}"#,
            )
            .unwrap();
        assert_eq!(e2, [StreamEvent::TextDelta("there".to_owned())]);

        let tail = decoder.finish().unwrap();
        assert_eq!(tail.len(), 2);
        assert!(matches!(
            tail[0],
            StreamEvent::Stop {
                reason: Some(StopReason::EndTurn),
                usage: Usage {
                    input_tokens: 5,
                    output_tokens: 4,
                    ..
                }
            }
        ));
        assert_eq!(tail[1], StreamEvent::End);
    }

    #[test]
    fn a_stream_without_a_finish_reason_is_truncated() {
        let mut decoder = GeminiStreamDecoder::default();
        assert!(decoder.finish().is_none());
        decoder
            .decode_chunk(r#"{"candidates":[{"content":{"parts":[{"text":"Hi"}]}}]}"#)
            .unwrap();
        assert!(decoder.finish().is_none());
    }

    #[test]
    fn thinking_is_billed_as_output_and_never_shown() {
        let response = decode_response(
            br#"{"responseId":"r","candidates":[{"content":{"parts":[
                {"text":"pondering","thought":true},{"text":"42"}]},"finishReason":"STOP"}],
                "usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":2,"thoughtsTokenCount":90}}"#,
        )
        .unwrap();
        assert_eq!(response.output, [OutputPart::Text("42".to_owned())]);
        assert_eq!(response.usage.output_tokens, 92);
    }

    #[test]
    fn a_blocked_prompt_is_a_refusal() {
        let blocked = r#"{"promptFeedback":{"blockReason":"SAFETY"}}"#;
        let response = decode_response(blocked.as_bytes()).unwrap();
        assert_eq!(response.stop_reason, Some(StopReason::Refusal));
        let mut decoder = GeminiStreamDecoder::default();
        decoder.decode_chunk(blocked).unwrap();
        assert!(matches!(
            decoder.finish().unwrap()[0],
            StreamEvent::Stop {
                reason: Some(StopReason::Refusal),
                ..
            }
        ));
    }

    #[test]
    fn tool_call_ids_are_unique_across_responses() {
        let id = |response: &str| {
            let body = format!(
                r#"{{"responseId":"{response}","candidates":[{{"content":{{"parts":[
                {{"functionCall":{{"name":"f","args":{{}}}}}}]}},"finishReason":"STOP"}}]}}"#
            );
            match decode_response(body.as_bytes()).unwrap().output.remove(0) {
                OutputPart::ToolCall { id, .. } => id,
                other => panic!("{other:?}"),
            }
        };
        assert_eq!(id("r1"), "call_r1_0");
        assert_ne!(id("r1"), id("r2"));
    }
}
