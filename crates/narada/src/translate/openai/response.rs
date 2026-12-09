//! Chat Completions response, chunk and error encoding (sections 7 and 8).

use serde_json::{Value, json};

use crate::translate::ir::{
    ChatResponse, OutputPart, ProviderError, StopReason, StreamEvent, Usage,
};

#[derive(Clone, Debug)]
pub(crate) struct ResponseContext {
    pub(crate) created: u64,
    pub(crate) model: String,
    pub(crate) include_usage: bool,
}

pub(crate) fn encode_response(ctx: &ResponseContext, response: &ChatResponse) -> Vec<u8> {
    let mut content = None;
    let mut tool_calls = Vec::new();
    for part in &response.output {
        match part {
            OutputPart::Text(text) => content.get_or_insert_with(String::new).push_str(text),
            OutputPart::ToolCall {
                id,
                name,
                arguments,
            } => tool_calls.push(json!({
                "id": id,
                "type": "function",
                "function": {"name": name, "arguments": arguments},
            })),
        }
    }

    let mut message = json!({"role": "assistant", "content": content});
    if !tool_calls.is_empty() {
        message["tool_calls"] = Value::Array(tool_calls);
    }
    json!({
        "id": format!("chatcmpl-{}", response.id),
        "object": "chat.completion",
        "created": ctx.created,
        "model": ctx.model,
        "choices": [{
            "index": 0,
            "message": message,
            "finish_reason": finish_reason(response.stop_reason),
        }],
        "usage": encode_usage(response.usage),
    })
    .to_string()
    .into_bytes()
}

pub(crate) fn encode_error(error: &ProviderError) -> Vec<u8> {
    json!({
        "error": {
            "code": error.kind,
            "message": error.message,
            "type": error.kind,
            "param": null,
        }
    })
    .to_string()
    .into_bytes()
}

fn finish_reason(reason: Option<StopReason>) -> Option<&'static str> {
    reason.map(|reason| match reason {
        StopReason::EndTurn | StopReason::StopSequence => "stop",
        StopReason::MaxTokens => "length",
        StopReason::ToolUse => "tool_calls",
        StopReason::Refusal => "content_filter",
    })
}

fn encode_usage(usage: Usage) -> Value {
    let prompt_tokens = usage
        .input_tokens
        .saturating_add(usage.cache_read_input_tokens)
        .saturating_add(usage.cache_creation_input_tokens);
    json!({
        "prompt_tokens": prompt_tokens,
        "completion_tokens": usage.output_tokens,
        "total_tokens": prompt_tokens.saturating_add(usage.output_tokens),
        "prompt_tokens_details": {"cached_tokens": usage.cache_read_input_tokens},
    })
}

pub(crate) struct ChunkEncoder {
    ctx: ResponseContext,
    id: String,
    usage: Usage,
}

impl ChunkEncoder {
    pub(crate) fn new(ctx: ResponseContext) -> Self {
        Self {
            ctx,
            id: "chatcmpl-".to_owned(),
            usage: Usage::default(),
        }
    }

    /// Encode one event as SSE bytes.
    pub(crate) fn encode(&mut self, event: &StreamEvent) -> Vec<u8> {
        let (delta, reason) = match event {
            StreamEvent::Start { id, usage } => {
                self.id = format!("chatcmpl-{id}");
                self.usage = *usage;
                (json!({"role": "assistant", "content": ""}), None)
            }
            StreamEvent::TextDelta(text) => (json!({"content": text}), None),
            StreamEvent::ToolCallStart { index, id, name } => (
                json!({"tool_calls": [{
                    "index": index,
                    "id": id,
                    "type": "function",
                    "function": {"name": name, "arguments": ""},
                }]}),
                None,
            ),
            StreamEvent::ToolCallDelta { index, arguments } => (
                json!({"tool_calls": [{"index": index, "function": {"arguments": arguments}}]}),
                None,
            ),
            StreamEvent::Stop { reason, usage } => {
                self.usage = *usage;
                (json!({}), finish_reason(*reason))
            }
            StreamEvent::End => {
                let mut output = Vec::new();
                if self.ctx.include_usage {
                    let mut chunk = self.chunk(json!([]));
                    chunk["usage"] = encode_usage(self.usage);
                    output = sse_data(chunk.to_string().as_bytes());
                }
                output.extend_from_slice(b"data: [DONE]\n\n");
                return output;
            }
            StreamEvent::Error(error) => return sse_data(&encode_error(error)),
        };

        let chunk = self.chunk(json!([{"index": 0, "delta": delta, "finish_reason": reason}]));
        sse_data(chunk.to_string().as_bytes())
    }

    fn chunk(&self, choices: Value) -> Value {
        json!({
            "id": self.id,
            "object": "chat.completion.chunk",
            "created": self.ctx.created,
            "model": self.ctx.model,
            "choices": choices,
        })
    }
}

fn sse_data(data: &[u8]) -> Vec<u8> {
    let mut output = Vec::with_capacity(data.len() + 8);
    output.extend_from_slice(b"data: ");
    output.extend_from_slice(data);
    output.extend_from_slice(b"\n\n");
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    fn context() -> ResponseContext {
        ResponseContext {
            created: 123,
            model: "anthropic/example".into(),
            include_usage: true,
        }
    }

    fn decode_json(bytes: &[u8]) -> Value {
        serde_json::from_slice(bytes).unwrap()
    }

    #[test]
    fn encodes_a_mixed_completion() {
        let response = ChatResponse {
            id: "msg_example".into(),
            output: vec![
                OutputPart::Text("Let me check. ".into()),
                OutputPart::ToolCall {
                    id: "call_example".into(),
                    name: "lookup".into(),
                    arguments: r#"{"city":"Oslo"}"#.into(),
                },
                OutputPart::Text("One moment.".into()),
            ],
            stop_reason: Some(StopReason::ToolUse),
            usage: Usage {
                input_tokens: 2,
                output_tokens: 3,
                cache_read_input_tokens: 5,
                cache_creation_input_tokens: 7,
            },
        };
        assert_eq!(
            decode_json(&encode_response(&context(), &response)),
            json!({
                "id": "chatcmpl-msg_example",
                "object": "chat.completion",
                "created": 123,
                "model": "anthropic/example",
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": "Let me check. One moment.",
                        "tool_calls": [{
                            "id": "call_example",
                            "type": "function",
                            "function": {"name": "lookup", "arguments": "{\"city\":\"Oslo\"}"},
                        }],
                    },
                    "finish_reason": "tool_calls",
                }],
                "usage": {
                    "prompt_tokens": 14,
                    "completion_tokens": 3,
                    "total_tokens": 17,
                    "prompt_tokens_details": {"cached_tokens": 5},
                },
            })
        );
    }

    #[test]
    fn encodes_absent_content_and_omits_empty_tool_lists() {
        let mut response = ChatResponse {
            id: "msg_example".into(),
            output: Vec::new(),
            stop_reason: None,
            usage: Usage::default(),
        };
        let empty = decode_json(&encode_response(&context(), &response));
        assert_eq!(
            empty["choices"],
            json!([{"index": 0, "message": {"role": "assistant", "content": null}, "finish_reason": null}])
        );
        response.output.push(OutputPart::Text(String::new()));
        response.stop_reason = Some(StopReason::MaxTokens);
        let text = decode_json(&encode_response(&context(), &response));
        assert_eq!(
            text["choices"],
            json!([{"index": 0, "message": {"role": "assistant", "content": ""}, "finish_reason": "length"}])
        );
        response.output = vec![OutputPart::ToolCall {
            id: "call_example".into(),
            name: "example".into(),
            arguments: "{}".into(),
        }];
        let tool = decode_json(&encode_response(&context(), &response));
        assert!(tool["choices"][0]["message"]["content"].is_null());
        assert_eq!(
            tool["choices"][0]["message"]["tool_calls"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn encodes_a_provider_error() {
        let error = ProviderError {
            kind: "overloaded_error".into(),
            message: "Try again\nsoon.".into(),
        };
        assert_eq!(
            decode_json(&encode_error(&error)),
            json!({"error": {
                "code": "overloaded_error", "message": "Try again\nsoon.",
                "type": "overloaded_error", "param": null,
            }})
        );
        let mut encoder = ChunkEncoder::new(context());
        assert_eq!(
            encoder.encode(&StreamEvent::Error(error)),
            br#"data: {"error":{"code":"overloaded_error","message":"Try again\nsoon.","param":null,"type":"overloaded_error"}}

"#
        );
    }

    #[test]
    fn maps_finish_reasons() {
        for (reason, expected) in [
            (None, None),
            (Some(StopReason::EndTurn), Some("stop")),
            (Some(StopReason::StopSequence), Some("stop")),
            (Some(StopReason::MaxTokens), Some("length")),
            (Some(StopReason::ToolUse), Some("tool_calls")),
            (Some(StopReason::Refusal), Some("content_filter")),
        ] {
            assert_eq!(finish_reason(reason), expected);
        }
    }
}
