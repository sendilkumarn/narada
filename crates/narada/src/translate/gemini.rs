//! Google Gemini `generateContent` / `streamGenerateContent` codec.

use std::collections::HashMap;

use serde_json::{Map, Value, json};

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
    // `functionResponse.name`.
    let mut tool_names: HashMap<&str, &str> = HashMap::new();
    for message in &request.messages {
        for part in &message.content {
            if let Part::ToolCall { id, name, .. } = part {
                tool_names.insert(id.as_str(), name.as_str());
            }
        }
    }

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
                        name, arguments, ..
                    } => json!({
                        "functionCall": {"name": name, "args": arguments}
                    }),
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
                    decl.insert("parameters".to_owned(), tool.parameters.clone());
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
    let id = object
        .get("responseId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or("gemini")
        .to_owned();

    let mut output = Vec::new();
    let mut raw_finish: Option<&str> = None;
    let mut has_tool_calls = false;

    if let Some(candidate) = object
        .get("candidates")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_object)
    {
        raw_finish = candidate.get("finishReason").and_then(Value::as_str);
        if let Some(parts) = candidate
            .get("content")
            .and_then(Value::as_object)
            .and_then(|c| c.get("parts"))
            .and_then(Value::as_array)
        {
            let mut call_index = 0u32;
            for part in parts {
                let Some(part_obj) = part.as_object() else {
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
                        id: format!("call_{call_index}"),
                        name: name.to_owned(),
                        arguments: args.to_string(),
                    });
                    call_index = call_index.saturating_add(1);
                    has_tool_calls = true;
                }
            }
        }
    }

    let stop_reason = map_finish_reason(raw_finish, has_tool_calls);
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
    let output = obj
        .get("candidatesTokenCount")
        .and_then(Value::as_u64)
        .unwrap_or(0);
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
            let id = object
                .get("responseId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("gemini")
                .to_owned();
            events.push(StreamEvent::Start {
                id,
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
                    let Some(part_obj) = part.as_object() else {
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
                            id: format!("call_{idx}"),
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
        }

        Ok(events)
    }

    /// Emits the final `Stop` and `End` events when the upstream SSE stream
    /// reaches EOF cleanly.
    pub(crate) fn finish(&mut self) -> Vec<StreamEvent> {
        if self.stopped || !self.started {
            return Vec::new();
        }
        self.stopped = true;
        vec![
            StreamEvent::Stop {
                reason: self.last_finish_reason.or(Some(StopReason::EndTurn)),
                usage: self.usage,
            },
            StreamEvent::End,
        ]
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

        let tail = decoder.finish();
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
}
