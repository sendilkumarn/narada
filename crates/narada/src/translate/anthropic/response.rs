//! Anthropic response, error and stream-event decoding (sections 7 and 8).

use std::collections::BTreeMap;

use serde_json::Value;

use crate::translate::{
    ir::{ChatResponse, OutputPart, ProviderError, StopReason, StreamEvent, Usage},
    sse::SseEvent,
};

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("malformed provider response")]
pub(crate) struct DecodeError;

pub(crate) fn decode_response(body: &[u8]) -> Result<ChatResponse, DecodeError> {
    let message: Value = serde_json::from_slice(body).map_err(|_| DecodeError)?;
    if string(&message, "type")? != "message" {
        return Err(DecodeError);
    }
    let id = string(&message, "id")?.to_owned();
    string(&message, "role")?;
    let mut output = Vec::new();
    for block in message["content"].as_array().ok_or(DecodeError)? {
        match string(block, "type")? {
            "text" => output.push(OutputPart::Text(string(block, "text")?.to_owned())),
            "tool_use" => {
                let input = &block["input"];
                if !input.is_object() {
                    return Err(DecodeError);
                }
                output.push(OutputPart::ToolCall {
                    id: string(block, "id")?.to_owned(),
                    name: string(block, "name")?.to_owned(),
                    arguments: input.to_string(),
                });
            }
            _ => {}
        }
    }
    Ok(ChatResponse {
        id,
        output,
        stop_reason: stop_reason(&message)?,
        usage: merge_usage(&message["usage"], Usage::default())?,
    })
}

/// Decode a provider error envelope.
pub(crate) fn decode_error(body: &[u8]) -> Option<ProviderError> {
    let envelope: Value = serde_json::from_slice(body).ok()?;
    if string(&envelope, "type").ok()? != "error" {
        return None;
    }
    provider_error(&envelope["error"]).ok()
}

fn string<'a>(value: &'a Value, field: &str) -> Result<&'a str, DecodeError> {
    value[field].as_str().ok_or(DecodeError)
}

fn provider_error(error: &Value) -> Result<ProviderError, DecodeError> {
    Ok(ProviderError {
        kind: string(error, "type")?.to_owned(),
        message: string(error, "message")?.to_owned(),
    })
}

fn stop_reason(value: &Value) -> Result<Option<StopReason>, DecodeError> {
    match value.get("stop_reason") {
        Some(Value::Null) => Ok(None),
        Some(Value::String(reason)) => Ok(Some(match reason.as_str() {
            "stop_sequence" => StopReason::StopSequence,
            "max_tokens" => StopReason::MaxTokens,
            "tool_use" => StopReason::ToolUse,
            "refusal" => StopReason::Refusal,
            _ => StopReason::EndTurn,
        })),
        _ => Err(DecodeError),
    }
}

fn merge_usage(value: &Value, mut usage: Usage) -> Result<Usage, DecodeError> {
    let fields = value.as_object().ok_or(DecodeError)?;
    for (field, count) in [
        ("input_tokens", &mut usage.input_tokens),
        ("output_tokens", &mut usage.output_tokens),
        (
            "cache_read_input_tokens",
            &mut usage.cache_read_input_tokens,
        ),
        (
            "cache_creation_input_tokens",
            &mut usage.cache_creation_input_tokens,
        ),
    ] {
        if let Some(value) = fields.get(field) {
            *count = value.as_u64().ok_or(DecodeError)?;
        }
    }
    Ok(usage)
}

#[derive(Default)]
pub(crate) struct EventDecoder {
    usage: Usage,
    tool_indices: BTreeMap<u64, u32>,
    next_tool_index: u32,
}

impl EventDecoder {
    /// Translate one Anthropic SSE event; return no output for ignored events.
    pub(crate) fn decode(&mut self, event: &SseEvent) -> Result<Option<StreamEvent>, DecodeError> {
        let value: Value = serde_json::from_str(&event.data).map_err(|_| DecodeError)?;
        let translated = match string(&value, "type")? {
            "message_start" => {
                let message = &value["message"];
                let id = string(message, "id")?.to_owned();
                self.usage = merge_usage(&message["usage"], Usage::default())?;
                self.tool_indices.clear();
                self.next_tool_index = 0;
                StreamEvent::Start {
                    id,
                    usage: self.usage,
                }
            }
            "content_block_start" => {
                let block_index = block_index(&value)?;
                let block = &value["content_block"];
                if string(block, "type")? != "tool_use" {
                    return Ok(None);
                }
                let id = string(block, "id")?.to_owned();
                let name = string(block, "name")?.to_owned();
                let index = self.next_tool_index;
                self.next_tool_index = index.checked_add(1).ok_or(DecodeError)?;
                self.tool_indices.insert(block_index, index);
                StreamEvent::ToolCallStart { index, id, name }
            }
            "content_block_delta" => {
                let block_index = block_index(&value)?;
                let delta = &value["delta"];
                match string(delta, "type")? {
                    "text_delta" => StreamEvent::TextDelta(string(delta, "text")?.to_owned()),
                    "input_json_delta" => {
                        let arguments = string(delta, "partial_json")?;
                        let Some(&index) = self.tool_indices.get(&block_index) else {
                            return Ok(None);
                        };
                        if arguments.is_empty() {
                            return Ok(None);
                        }
                        StreamEvent::ToolCallDelta {
                            index,
                            arguments: arguments.to_owned(),
                        }
                    }
                    _ => return Ok(None),
                }
            }
            "content_block_stop" => {
                self.tool_indices.remove(&block_index(&value)?);
                return Ok(None);
            }
            "message_delta" => {
                let reason = stop_reason(&value["delta"])?;
                self.usage = merge_usage(&value["usage"], self.usage)?;
                StreamEvent::Stop {
                    reason,
                    usage: self.usage,
                }
            }
            "message_stop" => StreamEvent::End,
            "error" => StreamEvent::Error(provider_error(&value["error"])?),
            _ => return Ok(None),
        };
        Ok(Some(translated))
    }
}

fn block_index(value: &Value) -> Result<u64, DecodeError> {
    value["index"].as_u64().ok_or(DecodeError)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn message() -> Value {
        json!({
            "type": "message",
            "id": "msg_example",
            "role": "assistant",
            "content": [
                {"type": "text", "text": "Let me check. "},
                {"type": "thinking", "thinking": "ignored"},
                {"type": "redacted_thinking"},
                {"type": "server_tool_use"},
                {"type": "tool_use", "id": "call_example", "name": "lookup", "input": {"city": "Oslo"}},
                {"type": "text", "text": "One moment."},
            ],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 2, "output_tokens": 3, "cache_read_input_tokens": 5},
            "extra": true,
        })
    }

    #[test]
    fn decodes_mixed_content_and_usage() {
        assert_eq!(
            decode_response(message().to_string().as_bytes()),
            Ok(ChatResponse {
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
                    cache_creation_input_tokens: 0,
                },
            })
        );
    }

    #[test]
    fn maps_all_stop_reasons() {
        for (wire, expected) in [
            (Some("end_turn"), Some(StopReason::EndTurn)),
            (Some("pause_turn"), Some(StopReason::EndTurn)),
            (Some("stop_sequence"), Some(StopReason::StopSequence)),
            (Some("max_tokens"), Some(StopReason::MaxTokens)),
            (Some("tool_use"), Some(StopReason::ToolUse)),
            (Some("refusal"), Some(StopReason::Refusal)),
            (Some("future_reason"), Some(StopReason::EndTurn)),
            (None, None),
        ] {
            let mut message = message();
            message["stop_reason"] = json!(wire);
            let translated = decode_response(message.to_string().as_bytes()).unwrap();
            assert_eq!(translated.stop_reason, expected);
        }
    }

    #[test]
    fn rejects_missing_or_invalid_response_fields() {
        for field in ["type", "id", "role", "content", "stop_reason", "usage"] {
            let mut message = message();
            message.as_object_mut().unwrap().remove(field);
            assert_eq!(
                decode_response(message.to_string().as_bytes()),
                Err(DecodeError)
            );
        }
        let mut invalid_input = message();
        invalid_input["content"][4]["input"] = json!([]);
        assert_eq!(
            decode_response(invalid_input.to_string().as_bytes()),
            Err(DecodeError)
        );
        let mut invalid_usage = message();
        invalid_usage["usage"]["input_tokens"] = json!(-1);
        assert_eq!(
            decode_response(invalid_usage.to_string().as_bytes()),
            Err(DecodeError)
        );
    }

    #[test]
    fn decodes_only_valid_error_envelopes() {
        assert_eq!(
            decode_error(br#"{"type":"error","error":{"type":"overloaded_error","message":"Try again"},"request_id":"example"}"#),
            Some(ProviderError { kind: "overloaded_error".into(), message: "Try again".into() })
        );
        for body in [
            "service unavailable",
            r#"{"error":{"type":"api_error","message":"Try again"}}"#,
            r#"{"type":"error","error":{"type":"api_error","message":42}}"#,
            r#"{"type":"error","error":{"type":"api_error"}}"#,
        ] {
            assert_eq!(decode_error(body.as_bytes()), None);
        }
    }

    #[test]
    fn ignores_server_tool_arguments_and_validates_known_deltas() {
        let mut decoder = EventDecoder::default();
        for value in [
            json!({"type": "content_block_start", "index": 9, "content_block": {"type": "server_tool_use"}}),
            json!({"type": "content_block_delta", "index": 9, "delta": {"type": "input_json_delta", "partial_json": "{}"}}),
            json!({"type": "future_event"}),
        ] {
            assert_eq!(
                decoder.decode(&SseEvent {
                    event: None,
                    data: value.to_string()
                }),
                Ok(None)
            );
        }
        assert_eq!(
            decoder.decode(&SseEvent {
                event: None,
                data: json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":false}}).to_string(),
            }),
            Err(DecodeError)
        );
    }
}
