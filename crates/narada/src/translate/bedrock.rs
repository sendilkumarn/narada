//! Amazon Bedrock Runtime `Converse` / `ConverseStream` codec.

use serde_json::{Map, Value, json};

use crate::translate::{
    eventstream::EventMessage,
    ir::{
        ChatRequest, ChatResponse, Image, OutputPart, Part, ProviderError, Role, StopReason,
        StreamEvent, ToolChoice, Usage,
    },
};

#[derive(Debug, thiserror::Error)]
#[error("invalid Bedrock Converse response")]
pub(crate) struct BedrockDecodeError;

/// Whether the request has an image given by URL. Converse accepts only image
/// bytes or S3 locations, and Narada never fetches client-supplied URLs.
pub(crate) fn has_image_url(request: &ChatRequest) -> bool {
    request
        .messages
        .iter()
        .flat_map(|message| &message.content)
        .any(|part| matches!(part, Part::Image(Image::Url(_))))
}

/// Encodes a provider-neutral [`ChatRequest`] as a Bedrock `Converse` JSON body.
pub(crate) fn encode_request(request: &ChatRequest) -> Vec<u8> {
    let mut body = Map::new();

    if !request.system.is_empty() {
        let system: Vec<Value> = request
            .system
            .iter()
            .map(|text| json!({"text": text}))
            .collect();
        body.insert("system".to_owned(), Value::Array(system));
    }

    let messages: Vec<Value> = request
        .messages
        .iter()
        .map(|message| {
            let role = match message.role {
                Role::User => "user",
                Role::Assistant => "assistant",
            };
            let content: Vec<Value> = message
                .content
                .iter()
                .map(|part| match part {
                    Part::Text(text) => json!({"text": text}),
                    Part::Image(Image::Base64 { media_type, data }) => {
                        let format = match media_type.as_str() {
                            "image/png" => "png",
                            "image/jpeg" | "image/jpg" => "jpeg",
                            "image/gif" => "gif",
                            "image/webp" => "webp",
                            _ => "png",
                        };
                        json!({
                            "image": {
                                "format": format,
                                "source": {"bytes": data},
                            }
                        })
                    }
                    // Callers reject URL images first (`has_image_url`).
                    Part::Image(Image::Url(url)) => json!({"text": url}),
                    Part::ToolCall {
                        id,
                        name,
                        arguments,
                    } => json!({
                        "toolUse": {
                            "toolUseId": id,
                            "name": name,
                            "input": arguments,
                        }
                    }),
                    Part::ToolResult { call_id, content } => json!({
                        "toolResult": {
                            "toolUseId": call_id,
                            "content": [{"text": content}],
                        }
                    }),
                })
                .collect();
            json!({"role": role, "content": content})
        })
        .collect();
    body.insert("messages".to_owned(), Value::Array(messages));

    let mut inference = Map::new();
    inference.insert("maxTokens".to_owned(), json!(request.max_tokens));
    if let Some(temperature) = request.temperature {
        inference.insert("temperature".to_owned(), json!(temperature));
    }
    if let Some(top_p) = request.top_p {
        inference.insert("topP".to_owned(), json!(top_p));
    }
    if !request.stop_sequences.is_empty() {
        inference.insert("stopSequences".to_owned(), json!(request.stop_sequences));
    }
    body.insert("inferenceConfig".to_owned(), Value::Object(inference));

    if !request.tools.is_empty() && request.tool_choice != Some(ToolChoice::None) {
        let tools: Vec<Value> = request
            .tools
            .iter()
            .map(|tool| {
                let mut spec = Map::new();
                spec.insert("name".to_owned(), json!(tool.name));
                if let Some(desc) = &tool.description {
                    spec.insert("description".to_owned(), json!(desc));
                }
                let schema = if tool.parameters.is_null() {
                    json!({"type": "object"})
                } else {
                    tool.parameters.clone()
                };
                spec.insert("inputSchema".to_owned(), json!({"json": schema}));
                json!({"toolSpec": spec})
            })
            .collect();
        let mut tool_config = Map::new();
        tool_config.insert("tools".to_owned(), Value::Array(tools));
        if let Some(choice) = &request.tool_choice {
            match choice {
                ToolChoice::Auto => {
                    tool_config.insert("toolChoice".to_owned(), json!({"auto": {}}));
                }
                ToolChoice::Required => {
                    tool_config.insert("toolChoice".to_owned(), json!({"any": {}}));
                }
                ToolChoice::Named(name) => {
                    tool_config.insert("toolChoice".to_owned(), json!({"tool": {"name": name}}));
                }
                ToolChoice::None => {}
            }
        }
        body.insert("toolConfig".to_owned(), Value::Object(tool_config));
    }

    Value::Object(body).to_string().into_bytes()
}

/// Decodes a non-streaming Bedrock `Converse` JSON response.
pub(crate) fn decode_response(
    bytes: &[u8],
    request_id: Option<&str>,
) -> Result<ChatResponse, BedrockDecodeError> {
    let value: Value = serde_json::from_slice(bytes).map_err(|_| BedrockDecodeError)?;
    let object = value.as_object().ok_or(BedrockDecodeError)?;

    let mut output = Vec::new();
    if let Some(blocks) = object
        .get("output")
        .and_then(Value::as_object)
        .and_then(|o| o.get("message"))
        .and_then(Value::as_object)
        .and_then(|m| m.get("content"))
        .and_then(Value::as_array)
    {
        for block in blocks {
            let Some(block_obj) = block.as_object() else {
                continue;
            };
            if let Some(text) = block_obj.get("text").and_then(Value::as_str)
                && !text.is_empty()
            {
                output.push(OutputPart::Text(text.to_owned()));
            }
            if let Some(tool) = block_obj.get("toolUse").and_then(Value::as_object)
                && let (Some(id), Some(name)) = (
                    tool.get("toolUseId").and_then(Value::as_str),
                    tool.get("name").and_then(Value::as_str),
                )
            {
                let input = tool
                    .get("input")
                    .cloned()
                    .unwrap_or_else(|| Value::Object(Map::new()));
                output.push(OutputPart::ToolCall {
                    id: id.to_owned(),
                    name: name.to_owned(),
                    arguments: input.to_string(),
                });
            }
        }
    }

    let stop_reason = map_stop_reason(object.get("stopReason").and_then(Value::as_str));
    let usage = object
        .get("usage")
        .and_then(parse_usage)
        .unwrap_or_default();

    Ok(ChatResponse {
        id: request_id.unwrap_or("bedrock").to_owned(),
        output,
        stop_reason,
        usage,
    })
}

pub(crate) fn decode_error(bytes: &[u8], error_type: Option<&str>) -> Option<ProviderError> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    let obj = value.as_object()?;
    let message = obj
        .get("message")
        .or_else(|| obj.get("Message"))
        .and_then(Value::as_str)?
        .to_owned();
    let kind = error_type
        .and_then(|raw| raw.split(':').next())
        .filter(|s| !s.is_empty())
        .unwrap_or("bedrock_error")
        .to_lowercase();
    Some(ProviderError { kind, message })
}

pub(crate) fn parse_usage(value: &Value) -> Option<Usage> {
    let obj = value.as_object()?;
    Some(Usage {
        input_tokens: obj.get("inputTokens").and_then(Value::as_u64).unwrap_or(0),
        output_tokens: obj.get("outputTokens").and_then(Value::as_u64).unwrap_or(0),
        cache_read_input_tokens: obj
            .get("cacheReadInputTokens")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        cache_creation_input_tokens: obj
            .get("cacheWriteInputTokens")
            .and_then(Value::as_u64)
            .unwrap_or(0),
    })
}

fn map_stop_reason(reason: Option<&str>) -> Option<StopReason> {
    match reason? {
        "end_turn" => Some(StopReason::EndTurn),
        "stop_sequence" => Some(StopReason::StopSequence),
        "max_tokens" => Some(StopReason::MaxTokens),
        "tool_use" => Some(StopReason::ToolUse),
        "content_filtered" | "guardrail_intervened" => Some(StopReason::Refusal),
        _ => Some(StopReason::EndTurn),
    }
}

/// Incremental decoder for Bedrock `ConverseStream` EventStream messages.
pub(crate) struct BedrockStreamDecoder {
    id: String,
    started: bool,
    stopped: bool,
    next_tool_index: u32,
    block_to_tool_index: Vec<(u32, u32)>,
    stop_reason: Option<StopReason>,
    usage: Usage,
}

impl BedrockStreamDecoder {
    pub(crate) fn new(id: String) -> Self {
        Self {
            id,
            started: false,
            stopped: false,
            next_tool_index: 0,
            block_to_tool_index: Vec::new(),
            stop_reason: None,
            usage: Usage::default(),
        }
    }

    pub(crate) fn decode_event(
        &mut self,
        message: &EventMessage,
    ) -> Result<Vec<StreamEvent>, BedrockDecodeError> {
        if message.message_type.as_deref() == Some("exception") {
            let kind = message
                .exception_type
                .as_deref()
                .unwrap_or("bedrock_error")
                .to_lowercase();
            let msg = serde_json::from_slice::<Value>(&message.payload)
                .ok()
                .and_then(|v| v.get("message").and_then(Value::as_str).map(str::to_owned))
                .unwrap_or_else(|| "Upstream stream error".to_owned());
            self.stopped = true;
            return Ok(vec![StreamEvent::Error(ProviderError {
                kind,
                message: msg,
            })]);
        }

        let Some(event_type) = message.event_type.as_deref() else {
            return Ok(Vec::new());
        };
        let payload: Value =
            serde_json::from_slice(&message.payload).map_err(|_| BedrockDecodeError)?;

        let mut events = Vec::new();
        match event_type {
            "messageStart" => {
                if !self.started {
                    self.started = true;
                    events.push(StreamEvent::Start {
                        id: self.id.clone(),
                        usage: self.usage,
                    });
                }
            }
            "contentBlockStart" => {
                if !self.started {
                    self.started = true;
                    events.push(StreamEvent::Start {
                        id: self.id.clone(),
                        usage: self.usage,
                    });
                }
                if let Some(tool) = payload
                    .get("start")
                    .and_then(|s| s.get("toolUse"))
                    .and_then(Value::as_object)
                    && let (Some(id), Some(name)) = (
                        tool.get("toolUseId").and_then(Value::as_str),
                        tool.get("name").and_then(Value::as_str),
                    )
                {
                    let block_idx = payload
                        .get("contentBlockIndex")
                        .and_then(Value::as_u64)
                        .and_then(|n| u32::try_from(n).ok())
                        .unwrap_or(0);
                    let tool_idx = self.next_tool_index;
                    self.next_tool_index = self.next_tool_index.saturating_add(1);
                    self.block_to_tool_index.push((block_idx, tool_idx));
                    events.push(StreamEvent::ToolCallStart {
                        index: tool_idx,
                        id: id.to_owned(),
                        name: name.to_owned(),
                    });
                }
            }
            "contentBlockDelta" => {
                if !self.started {
                    self.started = true;
                    events.push(StreamEvent::Start {
                        id: self.id.clone(),
                        usage: self.usage,
                    });
                }
                if let Some(delta) = payload.get("delta").and_then(Value::as_object) {
                    if let Some(text) = delta.get("text").and_then(Value::as_str)
                        && !text.is_empty()
                    {
                        events.push(StreamEvent::TextDelta(text.to_owned()));
                    }
                    if let Some(input) = delta
                        .get("toolUse")
                        .and_then(Value::as_object)
                        .and_then(|t| t.get("input"))
                        .and_then(Value::as_str)
                    {
                        let block_idx = payload
                            .get("contentBlockIndex")
                            .and_then(Value::as_u64)
                            .and_then(|n| u32::try_from(n).ok())
                            .unwrap_or(0);
                        if let Some(&(_, tool_idx)) = self
                            .block_to_tool_index
                            .iter()
                            .find(|&&(b, _)| b == block_idx)
                        {
                            events.push(StreamEvent::ToolCallDelta {
                                index: tool_idx,
                                arguments: input.to_owned(),
                            });
                        }
                    }
                }
            }
            "messageStop" => {
                self.stop_reason =
                    map_stop_reason(payload.get("stopReason").and_then(Value::as_str));
            }
            "metadata" => {
                if let Some(usage) = payload.get("usage").and_then(parse_usage) {
                    self.usage = usage;
                }
                if self.started && !self.stopped {
                    self.stopped = true;
                    events.push(StreamEvent::Stop {
                        reason: self.stop_reason.or(Some(StopReason::EndTurn)),
                        usage: self.usage,
                    });
                    events.push(StreamEvent::End);
                }
            }
            _ => {}
        }

        Ok(events)
    }

    /// The final events at EOF, or `None` when the stream ended before
    /// `messageStop`.
    pub(crate) fn finish(&mut self) -> Option<Vec<StreamEvent>> {
        if self.stopped {
            return Some(Vec::new());
        }
        let reason = self.stop_reason?;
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
    use crate::translate::{
        eventstream::{EventStreamDecoder, MAX_FRAME_BYTES, encode_frame},
        ir::{Message, Tool},
    };

    #[test]
    fn encodes_converse_request_with_system_and_tools() {
        let req = ChatRequest {
            model: "anthropic.claude-3-5-sonnet-20241022-v2:0".to_owned(),
            system: vec!["System rule".to_owned()],
            messages: vec![Message {
                role: Role::User,
                content: vec![Part::Text("Hello".to_owned())],
            }],
            max_tokens: 512,
            temperature: Some(0.1),
            top_p: None,
            stop_sequences: vec![],
            stream: false,
            include_usage: true,
            tools: vec![Tool {
                name: "lookup".to_owned(),
                description: Some("Lookup data".to_owned()),
                parameters: json!({"type": "object"}),
            }],
            tool_choice: Some(ToolChoice::Required),
            parallel_tool_calls: None,
            user: None,
            features: BTreeSet::new(),
        };
        let encoded: Value = serde_json::from_slice(&encode_request(&req)).unwrap();
        assert_eq!(encoded["system"][0]["text"], "System rule");
        assert_eq!(encoded["messages"][0]["content"][0]["text"], "Hello");
        assert_eq!(encoded["inferenceConfig"]["maxTokens"], 512);
        assert_eq!(
            encoded["toolConfig"]["tools"][0]["toolSpec"]["name"],
            "lookup"
        );
        assert_eq!(encoded["toolConfig"]["toolChoice"], json!({"any": {}}));
    }

    #[test]
    fn decodes_converse_json_and_eventstream_frames() {
        let resp = decode_response(
            br#"{
                "output": {"message": {"role": "assistant", "content": [{"text": "Done"}]}},
                "stopReason": "end_turn",
                "usage": {
                    "inputTokens": 12,
                    "outputTokens": 8,
                    "cacheReadInputTokens": 4,
                    "cacheWriteInputTokens": 2
                }
            }"#,
            Some("req-42"),
        )
        .unwrap();
        assert_eq!(resp.id, "req-42");
        assert_eq!(resp.output, [OutputPart::Text("Done".to_owned())]);
        assert_eq!(resp.stop_reason, Some(StopReason::EndTurn));
        assert_eq!(resp.usage.input_tokens, 12);
        assert_eq!(resp.usage.output_tokens, 8);
        assert_eq!(resp.usage.cache_read_input_tokens, 4);
        assert_eq!(resp.usage.cache_creation_input_tokens, 2);

        let mut wire = Vec::new();
        wire.extend(encode_frame(
            &[(":message-type", "event"), (":event-type", "messageStart")],
            br#"{"role":"assistant"}"#,
        ));
        wire.extend(encode_frame(
            &[
                (":message-type", "event"),
                (":event-type", "contentBlockDelta"),
            ],
            br#"{"contentBlockIndex":0,"delta":{"text":"Hi"}}"#,
        ));
        wire.extend(encode_frame(
            &[(":message-type", "event"), (":event-type", "messageStop")],
            br#"{"stopReason":"end_turn"}"#,
        ));
        wire.extend(encode_frame(
            &[(":message-type", "event"), (":event-type", "metadata")],
            br#"{"usage":{"inputTokens":9,"outputTokens":3}}"#,
        ));

        let mut es = EventStreamDecoder::new(MAX_FRAME_BYTES);
        let mut decoder = BedrockStreamDecoder::new("req-99".to_owned());
        let mut slice = wire.as_slice();
        let mut all_events = Vec::new();
        while let Some(msg) = es.next_message(&mut slice).unwrap() {
            all_events.extend(decoder.decode_event(&msg).unwrap());
        }
        assert!(matches!(all_events[0], StreamEvent::Start { .. }));
        assert_eq!(all_events[1], StreamEvent::TextDelta("Hi".to_owned()));
        assert!(matches!(
            all_events[2],
            StreamEvent::Stop {
                reason: Some(StopReason::EndTurn),
                usage: Usage {
                    input_tokens: 9,
                    output_tokens: 3,
                    ..
                }
            }
        ));
        assert_eq!(all_events[3], StreamEvent::End);
    }

    #[test]
    fn a_stream_without_message_stop_is_truncated() {
        let mut decoder = BedrockStreamDecoder::new("id".to_owned());
        assert!(decoder.finish().is_none());
        decoder
            .decode_event(&EventMessage {
                message_type: Some("event".to_owned()),
                event_type: Some("messageStop".to_owned()),
                exception_type: None,
                payload: br#"{"stopReason":"end_turn"}"#.to_vec(),
            })
            .unwrap();
        assert_eq!(decoder.finish().unwrap().len(), 2);
    }
}
