//! Usage extractors for native provider response bodies (section 5).

use serde::Deserialize;
use serde_json::{Map, Value};

use super::{Extract, Extracted, Usage};
use crate::translate::{
    eventstream::{EventStreamDecoder, MAX_FRAME_BYTES},
    sse::{MAX_EVENT_BYTES, SseParser},
};

/// JSON response bodies are observed up to this many bytes.
const MAX_JSON_BYTES: usize = 16 * 1024 * 1024;
const MAX_MODEL_BYTES: usize = 256;

/// The provider's native response format.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Format {
    OpenAiChat,
    OpenAiResponses,
    AnthropicMessages,
    GeminiGenerateContent,
    BedrockConverse,
}

/// An extractor for one response body.
///
/// `streaming` is whether the response is a streaming content type
/// (`text/event-stream` or `application/vnd.amazon.eventstream`).
pub(crate) fn extractor(format: Format, streaming: bool) -> Box<dyn Extract> {
    match (format, streaming) {
        (Format::OpenAiChat, true) => Box::new(SseExtractor::<OpenAiStream>::default()),
        (Format::OpenAiResponses, true) => {
            Box::new(SseExtractor::<OpenAiResponsesStream>::default())
        }
        (Format::AnthropicMessages, true) => Box::new(SseExtractor::<AnthropicStream>::default()),
        (Format::GeminiGenerateContent, true) => Box::new(SseExtractor::<GeminiStream>::default()),
        (Format::BedrockConverse, true) => Box::new(BedrockStreamExtractor::default()),
        (format, false) => Box::new(JsonExtractor::new(format, MAX_JSON_BYTES)),
    }
}

/// A usage object held a counter that is not a non-negative integer.
struct InvalidUsage;

/// A counter: `None` when absent or null.
fn counter(object: &Map<String, Value>, key: &str) -> Result<Option<u64>, InvalidUsage> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value.as_u64().map(Some).ok_or(InvalidUsage),
    }
}

fn openai_usage(value: &Value) -> Result<Usage, InvalidUsage> {
    let object = value.as_object().ok_or(InvalidUsage)?;
    let prompt = counter(object, "prompt_tokens")?.unwrap_or(0);
    let cached = match object.get("prompt_tokens_details") {
        None | Some(Value::Null) => 0,
        Some(Value::Object(details)) => counter(details, "cached_tokens")?.unwrap_or(0),
        Some(_) => return Err(InvalidUsage),
    };
    Ok(Usage {
        input_tokens: prompt.saturating_sub(cached),
        output_tokens: counter(object, "completion_tokens")?.unwrap_or(0),
        cache_read_tokens: cached,
        cache_write_tokens: 0,
    })
}

fn openai_responses_usage(value: &Value) -> Result<Usage, InvalidUsage> {
    let object = value.as_object().ok_or(InvalidUsage)?;
    let input = counter(object, "input_tokens")?.unwrap_or(0);
    let cached = match object.get("input_tokens_details") {
        None | Some(Value::Null) => 0,
        Some(Value::Object(details)) => counter(details, "cached_tokens")?.unwrap_or(0),
        Some(_) => return Err(InvalidUsage),
    };
    Ok(Usage {
        input_tokens: input.saturating_sub(cached),
        output_tokens: counter(object, "output_tokens")?.unwrap_or(0),
        cache_read_tokens: cached,
        cache_write_tokens: 0,
    })
}

/// Apply the Anthropic counters present in `value` to `usage`.
fn update_anthropic_usage(usage: &mut Usage, value: &Value) -> Result<(), InvalidUsage> {
    let object = value.as_object().ok_or(InvalidUsage)?;
    for (key, field) in [
        ("input_tokens", &mut usage.input_tokens),
        ("output_tokens", &mut usage.output_tokens),
        ("cache_read_input_tokens", &mut usage.cache_read_tokens),
        ("cache_creation_input_tokens", &mut usage.cache_write_tokens),
    ] {
        if let Some(count) = counter(object, key)? {
            *field = count;
        }
    }
    Ok(())
}

fn anthropic_usage(value: &Value) -> Result<Usage, InvalidUsage> {
    let mut usage = Usage::default();
    update_anthropic_usage(&mut usage, value)?;
    Ok(usage)
}

fn gemini_usage(value: &Value) -> Result<Usage, InvalidUsage> {
    let object = value.as_object().ok_or(InvalidUsage)?;
    let prompt = counter(object, "promptTokenCount")?.unwrap_or(0);
    let cached = counter(object, "cachedContentTokenCount")?.unwrap_or(0);
    // Thinking tokens are counted apart from the candidates and billed as output.
    let output = counter(object, "candidatesTokenCount")?
        .unwrap_or(0)
        .saturating_add(counter(object, "thoughtsTokenCount")?.unwrap_or(0));
    Ok(Usage {
        input_tokens: prompt.saturating_sub(cached),
        output_tokens: output,
        cache_read_tokens: cached,
        cache_write_tokens: 0,
    })
}

fn bedrock_usage(value: &Value) -> Result<Usage, InvalidUsage> {
    let object = value.as_object().ok_or(InvalidUsage)?;
    Ok(Usage {
        input_tokens: counter(object, "inputTokens")?.unwrap_or(0),
        output_tokens: counter(object, "outputTokens")?.unwrap_or(0),
        cache_read_tokens: counter(object, "cacheReadInputTokens")?.unwrap_or(0),
        cache_write_tokens: counter(object, "cacheWriteInputTokens")?.unwrap_or(0),
    })
}

/// The provider-reported model, if it is 1–256 visible ASCII.
fn reported_model(value: Option<&Value>) -> Option<String> {
    let model = value?.as_str()?;
    ((1..=MAX_MODEL_BYTES).contains(&model.len())
        && model.as_bytes().iter().all(u8::is_ascii_graphic))
    .then(|| model.to_owned())
}

struct JsonExtractor {
    format: Format,
    max_bytes: usize,
    body: Vec<u8>,
    oversized: bool,
}

impl JsonExtractor {
    fn new(format: Format, max_bytes: usize) -> Self {
        Self {
            format,
            max_bytes,
            body: Vec::new(),
            oversized: false,
        }
    }
}

impl Extract for JsonExtractor {
    fn push(&mut self, bytes: &[u8]) {
        if self.oversized {
            return;
        }
        if bytes.len() > self.max_bytes - self.body.len() {
            self.oversized = true;
            self.body = Vec::new();
            return;
        }
        self.body.extend_from_slice(bytes);
    }

    fn finish(self: Box<Self>) -> Extracted {
        if self.oversized {
            return Extracted::default();
        }

        #[derive(Deserialize)]
        struct Response {
            model: Option<Value>,
            #[serde(rename = "modelVersion")]
            model_version: Option<Value>,
            usage: Option<Value>,
            #[serde(rename = "usageMetadata")]
            usage_metadata: Option<Value>,
        }

        let Ok(response) = serde_json::from_slice::<Response>(&self.body) else {
            return Extracted::default();
        };
        let (usage, model) = match self.format {
            Format::OpenAiChat => (
                response.usage.as_ref().and_then(|u| openai_usage(u).ok()),
                reported_model(response.model.as_ref()),
            ),
            Format::OpenAiResponses => (
                response
                    .usage
                    .as_ref()
                    .and_then(|u| openai_responses_usage(u).ok()),
                reported_model(response.model.as_ref()),
            ),
            Format::AnthropicMessages => (
                response
                    .usage
                    .as_ref()
                    .and_then(|u| anthropic_usage(u).ok()),
                reported_model(response.model.as_ref()),
            ),
            Format::GeminiGenerateContent => (
                response
                    .usage_metadata
                    .as_ref()
                    .and_then(|u| gemini_usage(u).ok()),
                reported_model(response.model_version.as_ref()),
            ),
            Format::BedrockConverse => (
                response.usage.as_ref().and_then(|u| bedrock_usage(u).ok()),
                None,
            ),
        };
        Extracted { usage, model }
    }
}

/// Provider-specific handling of one parsed stream event.
trait StreamFormat: Default + Send + 'static {
    fn event(&mut self, data: &Value, extracted: &mut Extracted) -> Result<(), InvalidUsage>;
}

struct SseExtractor<F> {
    parser: SseParser,
    format: F,
    extracted: Extracted,
    stopped: bool,
}

impl<F: StreamFormat> Default for SseExtractor<F> {
    fn default() -> Self {
        Self {
            parser: SseParser::new(MAX_EVENT_BYTES),
            format: F::default(),
            extracted: Extracted::default(),
            stopped: false,
        }
    }
}

impl<F: StreamFormat> Extract for SseExtractor<F> {
    fn push(&mut self, mut bytes: &[u8]) {
        while !self.stopped {
            let event = match self.parser.next_event(&mut bytes) {
                Ok(Some(event)) => event,
                Ok(None) => return,
                // Past the event bound or on invalid UTF-8, usage is unknown.
                Err(_) => {
                    self.extracted.usage = None;
                    self.stopped = true;
                    return;
                }
            };
            if event.data == "[DONE]" {
                continue;
            }
            let Ok(data) = serde_json::from_str::<Value>(&event.data) else {
                self.extracted.usage = None;
                self.stopped = true;
                return;
            };
            if self.format.event(&data, &mut self.extracted).is_err() {
                self.extracted.usage = None;
                self.stopped = true;
            }
        }
    }

    fn finish(self: Box<Self>) -> Extracted {
        self.extracted
    }
}

/// Chat Completions chunks: the model from any chunk, usage from the chunk
/// carrying a non-null `usage`.
#[derive(Default)]
struct OpenAiStream;

impl StreamFormat for OpenAiStream {
    fn event(&mut self, data: &Value, extracted: &mut Extracted) -> Result<(), InvalidUsage> {
        if extracted.model.is_none() {
            extracted.model = reported_model(data.get("model"));
        }
        match data.get("usage") {
            None | Some(Value::Null) => {}
            Some(usage) => extracted.usage = Some(openai_usage(usage)?),
        }
        Ok(())
    }
}

/// Messages events: `message_start.message.usage`, then each cumulative
/// `message_delta.usage` replacing the fields it contains.
#[derive(Default)]
struct AnthropicStream;

impl StreamFormat for AnthropicStream {
    fn event(&mut self, data: &Value, extracted: &mut Extracted) -> Result<(), InvalidUsage> {
        match data.get("type").and_then(Value::as_str) {
            Some("message_start") => {
                let message = data.get("message");
                if extracted.model.is_none() {
                    extracted.model = reported_model(message.and_then(|m| m.get("model")));
                }
                match message.and_then(|m| m.get("usage")) {
                    None | Some(Value::Null) => {}
                    Some(usage) => extracted.usage = Some(anthropic_usage(usage)?),
                }
            }
            Some("message_delta") => match data.get("usage") {
                None | Some(Value::Null) => {}
                Some(usage) => {
                    let mut current = extracted.usage.unwrap_or_default();
                    update_anthropic_usage(&mut current, usage)?;
                    extracted.usage = Some(current);
                }
            },
            _ => {}
        }
        Ok(())
    }
}

/// OpenAI Responses SSE events: model and usage from `response.completed`
/// (or any event embedding a `response` object with `usage`).
#[derive(Default)]
struct OpenAiResponsesStream;

impl StreamFormat for OpenAiResponsesStream {
    fn event(&mut self, data: &Value, extracted: &mut Extracted) -> Result<(), InvalidUsage> {
        let target = data.get("response").unwrap_or(data);
        if extracted.model.is_none() {
            extracted.model = reported_model(target.get("model"));
        }
        match target.get("usage") {
            None | Some(Value::Null) => {}
            Some(usage) => extracted.usage = Some(openai_responses_usage(usage)?),
        }
        Ok(())
    }
}

/// Gemini `streamGenerateContent?alt=sse` chunks: latest `usageMetadata` and
/// optional `modelVersion`.
#[derive(Default)]
struct GeminiStream;

impl StreamFormat for GeminiStream {
    fn event(&mut self, data: &Value, extracted: &mut Extracted) -> Result<(), InvalidUsage> {
        if extracted.model.is_none() {
            extracted.model = reported_model(data.get("modelVersion"));
        }
        match data.get("usageMetadata") {
            None | Some(Value::Null) => {}
            Some(usage) => extracted.usage = Some(gemini_usage(usage)?),
        }
        Ok(())
    }
}

/// Amazon Bedrock `ConverseStream` binary EventStream extractor: reads the
/// `metadata` event's `usage` object.
struct BedrockStreamExtractor {
    decoder: EventStreamDecoder,
    extracted: Extracted,
    stopped: bool,
}

impl Default for BedrockStreamExtractor {
    fn default() -> Self {
        Self {
            decoder: EventStreamDecoder::new(MAX_FRAME_BYTES),
            extracted: Extracted::default(),
            stopped: false,
        }
    }
}

impl Extract for BedrockStreamExtractor {
    fn push(&mut self, mut bytes: &[u8]) {
        while !self.stopped {
            let msg = match self.decoder.next_message(&mut bytes) {
                Ok(Some(msg)) => msg,
                Ok(None) if bytes.is_empty() => return,
                Ok(None) => continue,
                Err(_) => {
                    self.extracted.usage = None;
                    self.stopped = true;
                    return;
                }
            };
            if msg.event_type.as_deref() == Some("metadata") {
                let Ok(value) = serde_json::from_slice::<Value>(&msg.payload) else {
                    self.extracted.usage = None;
                    self.stopped = true;
                    return;
                };
                if let Some(usage) = value.get("usage") {
                    match bedrock_usage(usage) {
                        Ok(parsed) => self.extracted.usage = Some(parsed),
                        Err(_) => {
                            self.extracted.usage = None;
                            self.stopped = true;
                        }
                    }
                }
            }
        }
    }

    fn finish(self: Box<Self>) -> Extracted {
        self.extracted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(mut extractor: Box<dyn Extract>, chunks: &[&[u8]]) -> Extracted {
        for chunk in chunks {
            extractor.push(chunk);
        }
        extractor.finish()
    }

    /// Feed `wire` whole, split at every two-chunk boundary, and byte by byte.
    fn assert_all_splits(format: Format, streaming: bool, wire: &[u8], expected: &Extracted) {
        assert_eq!(&run(extractor(format, streaming), &[wire]), expected);
        for split in 0..=wire.len() {
            let (first, second) = wire.split_at(split);
            assert_eq!(
                &run(extractor(format, streaming), &[first, second]),
                expected,
                "split at {split}"
            );
        }
        let bytes: Vec<&[u8]> = wire.chunks(1).collect();
        assert_eq!(&run(extractor(format, streaming), &bytes), expected);
    }

    fn usage(input: u64, output: u64, cache_read: u64, cache_write: u64) -> Usage {
        Usage {
            input_tokens: input,
            output_tokens: output,
            cache_read_tokens: cache_read,
            cache_write_tokens: cache_write,
        }
    }

    fn extracted(usage: Option<Usage>, model: Option<&str>) -> Extracted {
        Extracted {
            usage,
            model: model.map(str::to_owned),
        }
    }

    const OPENAI_JSON: &str = r#"{
        "id": "chatcmpl-example",
        "object": "chat.completion",
        "created": 1765368000,
        "model": "gpt-5-mini-2026-01-01",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": "Hello"},
                     "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 120, "completion_tokens": 40, "total_tokens": 160,
                  "prompt_tokens_details": {"cached_tokens": 100, "audio_tokens": 0},
                  "completion_tokens_details": {"reasoning_tokens": 0}}
    }"#;

    const OPENAI_SSE: &str = concat!(
        "data: {\"id\":\"chatcmpl-example\",\"object\":\"chat.completion.chunk\",",
        "\"model\":\"gpt-5-mini-2026-01-01\",\"choices\":[{\"index\":0,",
        "\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}],\"usage\":null}\n\n",
        "data: {\"id\":\"chatcmpl-example\",\"object\":\"chat.completion.chunk\",",
        "\"model\":\"gpt-5-mini-2026-01-01\",\"choices\":[{\"index\":0,",
        "\"delta\":{\"content\":\"Hello\"},\"finish_reason\":\"stop\"}],\"usage\":null}\n\n",
        "data: {\"id\":\"chatcmpl-example\",\"object\":\"chat.completion.chunk\",",
        "\"model\":\"gpt-5-mini-2026-01-01\",\"choices\":[],",
        "\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":40,\"total_tokens\":52,",
        "\"prompt_tokens_details\":{\"cached_tokens\":0}}}\n\n",
        "data: [DONE]\n\n",
    );

    const ANTHROPIC_JSON: &str = r#"{
        "id": "msg_example",
        "type": "message",
        "role": "assistant",
        "model": "claude-haiku-5-5",
        "content": [{"type": "text", "text": "Hello"}],
        "stop_reason": "end_turn",
        "stop_sequence": null,
        "usage": {"input_tokens": 12, "output_tokens": 40,
                  "cache_creation_input_tokens": 7, "cache_read_input_tokens": 300,
                  "service_tier": "standard"}
    }"#;

    const ANTHROPIC_SSE: &str = concat!(
        "event: message_start\r\n",
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_example\",",
        "\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-haiku-5-5\",",
        "\"content\":[],\"stop_reason\":null,\"usage\":{\"input_tokens\":12,",
        "\"cache_creation_input_tokens\":7,\"cache_read_input_tokens\":300,",
        "\"output_tokens\":1}}}\r\n\r\n",
        "event: ping\r\ndata: {\"type\":\"ping\"}\r\n\r\n",
        "event: content_block_start\r\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,",
        "\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\r\n\r\n",
        "event: content_block_delta\r\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,",
        "\"delta\":{\"type\":\"text_delta\",\"text\":\"Hello\"}}\r\n\r\n",
        "event: content_block_stop\r\ndata: {\"type\":\"content_block_stop\",\"index\":0}\r\n\r\n",
        "event: message_delta\r\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},",
        "\"usage\":{\"output_tokens\":20}}\r\n\r\n",
        "event: message_delta\r\n",
        "data: {\"type\":\"message_delta\",\"delta\":{},",
        "\"usage\":{\"output_tokens\":40,\"cache_read_input_tokens\":null}}\r\n\r\n",
        "event: message_stop\r\ndata: {\"type\":\"message_stop\"}\r\n\r\n",
    );

    #[test]
    fn extracts_openai_json_usage_and_model() {
        assert_all_splits(
            Format::OpenAiChat,
            false,
            OPENAI_JSON.as_bytes(),
            &extracted(Some(usage(20, 40, 100, 0)), Some("gpt-5-mini-2026-01-01")),
        );
    }

    #[test]
    fn extracts_openai_stream_usage_and_model() {
        assert_all_splits(
            Format::OpenAiChat,
            true,
            OPENAI_SSE.as_bytes(),
            &extracted(Some(usage(12, 40, 0, 0)), Some("gpt-5-mini-2026-01-01")),
        );
    }

    #[test]
    fn extracts_anthropic_json_usage_and_model() {
        assert_all_splits(
            Format::AnthropicMessages,
            false,
            ANTHROPIC_JSON.as_bytes(),
            &extracted(Some(usage(12, 40, 300, 7)), Some("claude-haiku-5-5")),
        );
    }

    #[test]
    fn extracts_anthropic_stream_usage_and_model() {
        assert_all_splits(
            Format::AnthropicMessages,
            true,
            ANTHROPIC_SSE.as_bytes(),
            &extracted(Some(usage(12, 40, 300, 7)), Some("claude-haiku-5-5")),
        );
    }

    #[test]
    fn openai_cached_tokens_saturate_and_cache_details_are_optional() {
        let body = br#"{"usage":{"prompt_tokens":5,"completion_tokens":1,
                        "prompt_tokens_details":{"cached_tokens":9}}}"#;
        assert_eq!(
            run(extractor(Format::OpenAiChat, false), &[body]),
            extracted(Some(usage(0, 1, 9, 0)), None)
        );
        let body = br#"{"usage":{"prompt_tokens":5,"completion_tokens":1,
                        "prompt_tokens_details":null}}"#;
        assert_eq!(
            run(extractor(Format::OpenAiChat, false), &[body]),
            extracted(Some(usage(5, 1, 0, 0)), None)
        );
    }

    #[test]
    fn partial_streams_report_what_was_seen() {
        // An Anthropic stream cut off after message_start.
        let cut = ANTHROPIC_SSE.find("event: ping").unwrap_or(0);
        assert!(cut > 0);
        assert_eq!(
            run(
                extractor(Format::AnthropicMessages, true),
                &[&ANTHROPIC_SSE.as_bytes()[..cut]]
            ),
            extracted(Some(usage(12, 1, 300, 7)), Some("claude-haiku-5-5"))
        );

        // An OpenAI stream cut off before the usage chunk.
        let cut = OPENAI_SSE.find("\"choices\":[]").unwrap_or(0);
        assert!(cut > 0);
        assert_eq!(
            run(
                extractor(Format::OpenAiChat, true),
                &[&OPENAI_SSE.as_bytes()[..cut]]
            ),
            extracted(None, Some("gpt-5-mini-2026-01-01"))
        );
    }

    #[test]
    fn error_bodies_have_no_usage() {
        let openai = br#"{"error":{"message":"Rate limit reached","type":"requests",
                          "param":null,"code":"rate_limit_exceeded"}}"#;
        assert_eq!(
            run(extractor(Format::OpenAiChat, false), &[openai]),
            Extracted::default()
        );
        let anthropic = br#"{"type":"error","error":{"type":"overloaded_error",
                             "message":"Overloaded"}}"#;
        assert_eq!(
            run(extractor(Format::AnthropicMessages, false), &[anthropic]),
            Extracted::default()
        );
        let stream = b"event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\"}}\n\n";
        assert_eq!(
            run(extractor(Format::AnthropicMessages, true), &[stream]),
            Extracted::default()
        );
        let stream = b"data: {\"error\":{\"message\":\"failed\"}}\n\n";
        assert_eq!(
            run(extractor(Format::OpenAiChat, true), &[stream]),
            Extracted::default()
        );
        for format in [Format::OpenAiChat, Format::AnthropicMessages] {
            for streaming in [false, true] {
                assert_eq!(run(extractor(format, streaming), &[]), Extracted::default());
                assert_eq!(
                    run(extractor(format, streaming), &[b"<html>Bad Gateway</html>"]),
                    Extracted::default()
                );
            }
        }
    }

    #[test]
    fn invalid_counters_discard_usage() {
        for usage in [
            r#"{"prompt_tokens":-1,"completion_tokens":1}"#,
            r#"{"prompt_tokens":1.5,"completion_tokens":1}"#,
            r#"{"prompt_tokens":"1","completion_tokens":1}"#,
            r#"{"prompt_tokens":1,"completion_tokens":1,"prompt_tokens_details":7}"#,
            r#"{"prompt_tokens":1,"prompt_tokens_details":{"cached_tokens":-2}}"#,
            r#"{"prompt_tokens":18446744073709551616}"#,
            r#"[1,2]"#,
        ] {
            let body = format!(r#"{{"model":"gpt-5","usage":{usage}}}"#);
            assert_eq!(
                run(extractor(Format::OpenAiChat, false), &[body.as_bytes()]),
                extracted(None, Some("gpt-5")),
                "{usage}"
            );
            let stream = format!("data: {{\"choices\":[],\"usage\":{usage}}}\n\n");
            assert_eq!(
                run(extractor(Format::OpenAiChat, true), &[stream.as_bytes()]),
                Extracted::default(),
                "{usage}"
            );
        }

        let body = br#"{"model":"claude-x","usage":{"input_tokens":1,"output_tokens":-3}}"#;
        assert_eq!(
            run(extractor(Format::AnthropicMessages, false), &[body]),
            extracted(None, Some("claude-x"))
        );
        // A later invalid delta discards the usage seen so far.
        let stream = concat!(
            "data: {\"type\":\"message_start\",\"message\":{\"model\":\"claude-x\",",
            "\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n",
            "data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":\"many\"}}\n\n",
            "data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":9}}\n\n",
        );
        assert_eq!(
            run(
                extractor(Format::AnthropicMessages, true),
                &[stream.as_bytes()]
            ),
            extracted(None, Some("claude-x"))
        );
    }

    #[test]
    fn oversized_json_bodies_are_not_parsed() {
        let body = ANTHROPIC_JSON.as_bytes();
        let exact = run(
            Box::new(JsonExtractor::new(Format::AnthropicMessages, body.len())),
            &[&body[..10], &body[10..]],
        );
        assert_eq!(exact.usage, Some(usage(12, 40, 300, 7)));

        let over = run(
            Box::new(JsonExtractor::new(
                Format::AnthropicMessages,
                body.len() - 1,
            )),
            &[&body[..10], &body[10..]],
        );
        assert_eq!(over, Extracted::default());

        // The real bound: a valid body padded with whitespace past 16 MiB.
        let mut extractor = extractor(Format::OpenAiChat, false);
        extractor.push(OPENAI_JSON.as_bytes());
        extractor.push(&vec![b' '; MAX_JSON_BYTES - OPENAI_JSON.len()]);
        extractor.push(b" ");
        extractor.push(b"}");
        assert_eq!(extractor.finish(), Extracted::default());

        let mut extractor = super::extractor(Format::OpenAiChat, false);
        extractor.push(OPENAI_JSON.as_bytes());
        extractor.push(&vec![b' '; MAX_JSON_BYTES - OPENAI_JSON.len()]);
        assert_eq!(
            extractor.finish().model.as_deref(),
            Some("gpt-5-mini-2026-01-01")
        );
    }

    #[test]
    fn malformed_streams_stop_extraction() {
        // Unparsable event data stops before the later usage chunk.
        let stream = concat!(
            "data: {\"model\":\"gpt-5\",\"choices\":[]}\n\n",
            "data: {not json\n\n",
            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":2}}\n\n",
        );
        assert_eq!(
            run(extractor(Format::OpenAiChat, true), &[stream.as_bytes()]),
            extracted(None, Some("gpt-5"))
        );

        // Unparsable event data after partial usage clears it and stops extraction.
        let start = ANTHROPIC_SSE.find("event: ping").unwrap_or(0);
        let mut wire = ANTHROPIC_SSE.as_bytes()[..start].to_vec();
        wire.extend_from_slice(
            b"data: {not json\n\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":5}}\n\n",
        );
        assert_eq!(
            run(extractor(Format::AnthropicMessages, true), &[&wire]),
            extracted(None, Some("claude-haiku-5-5"))
        );

        // Invalid UTF-8 after usage was seen clears it and stops extraction.
        let mut wire = OPENAI_SSE.replace("data: [DONE]\n\n", "").into_bytes();
        wire.extend_from_slice(b"data: \xff\n\n");
        wire.extend_from_slice(b"data: {\"usage\":{\"prompt_tokens\":999}}\n\n");
        assert_eq!(
            run(extractor(Format::OpenAiChat, true), &[&wire]),
            extracted(None, Some("gpt-5-mini-2026-01-01"))
        );

        // An event past the SSE bound clears partial usage and stops extraction.
        let start = ANTHROPIC_SSE.find("event: ping").unwrap_or(0);
        let mut wire = ANTHROPIC_SSE.as_bytes()[..start].to_vec();
        wire.extend_from_slice(b"data: ");
        wire.extend(std::iter::repeat_n(b'x', MAX_EVENT_BYTES));
        wire.extend_from_slice(
            b"\n\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":5}}\n\n",
        );
        assert_eq!(
            run(extractor(Format::AnthropicMessages, true), &[&wire]),
            extracted(None, Some("claude-haiku-5-5"))
        );
    }

    #[test]
    fn validates_reported_models() {
        let long = "m".repeat(MAX_MODEL_BYTES);
        let too_long = "m".repeat(MAX_MODEL_BYTES + 1);
        for (model, expected) in [
            (Value::from("gpt-5"), Some("gpt-5")),
            (Value::from(long.as_str()), Some(long.as_str())),
            (Value::from(too_long.as_str()), None),
            (Value::from(""), None),
            (Value::from("gpt 5"), None),
            (Value::from("gpt-5\n"), None),
            (Value::from("gpt-5é"), None),
            (Value::from(5), None),
            (Value::Null, None),
        ] {
            let body = serde_json::json!({ "model": model }).to_string();
            assert_eq!(
                run(extractor(Format::OpenAiChat, false), &[body.as_bytes()])
                    .model
                    .as_deref(),
                expected,
                "{model}"
            );
            let body = serde_json::json!({ "type": "message", "model": model }).to_string();
            assert_eq!(
                run(
                    extractor(Format::AnthropicMessages, false),
                    &[body.as_bytes()]
                )
                .model
                .as_deref(),
                expected
            );
            let event = serde_json::json!({
                "type": "message_start",
                "message": { "model": model, "usage": { "input_tokens": 1 } },
            });
            let stream = format!("event: message_start\ndata: {event}\n\n");
            assert_eq!(
                run(
                    extractor(Format::AnthropicMessages, true),
                    &[stream.as_bytes()]
                )
                .model
                .as_deref(),
                expected
            );
            let stream = format!("data: {}\n\n", serde_json::json!({ "model": model }));
            assert_eq!(
                run(extractor(Format::OpenAiChat, true), &[stream.as_bytes()])
                    .model
                    .as_deref(),
                expected
            );
        }
    }

    #[test]
    fn extracts_openai_responses_json_and_sse_usage() {
        let json_body = br#"{
            "id": "resp_1",
            "model": "gpt-5-mini",
            "usage": {
                "input_tokens": 30,
                "output_tokens": 14,
                "input_tokens_details": {"cached_tokens": 6}
            }
        }"#;
        let extracted = run(extractor(Format::OpenAiResponses, false), &[json_body]);
        assert_eq!(extracted.model.as_deref(), Some("gpt-5-mini"));
        assert_eq!(
            extracted.usage,
            Some(Usage {
                input_tokens: 24,
                output_tokens: 14,
                cache_read_tokens: 6,
                cache_write_tokens: 0,
            })
        );

        let sse = concat!(
            "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_2\",\"model\":\"gpt-5\"}}\n\n",
            "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_2\",\"model\":\"gpt-5\",\"usage\":{\"input_tokens\":19,\"output_tokens\":8,\"input_tokens_details\":{\"cached_tokens\":3}}}}\n\n",
        );
        let extracted = run(
            extractor(Format::OpenAiResponses, true),
            &[&sse.as_bytes()[..40], &sse.as_bytes()[40..]],
        );
        assert_eq!(extracted.model.as_deref(), Some("gpt-5"));
        assert_eq!(
            extracted.usage,
            Some(Usage {
                input_tokens: 16,
                output_tokens: 8,
                cache_read_tokens: 3,
                cache_write_tokens: 0,
            })
        );
    }

    #[test]
    fn extracts_gemini_json_and_sse_usage() {
        let json_body = br#"{
            "modelVersion": "gemini-2.5-flash",
            "usageMetadata": {
                "promptTokenCount": 50,
                "cachedContentTokenCount": 12,
                "candidatesTokenCount": 18
            }
        }"#;
        let extracted = run(
            extractor(Format::GeminiGenerateContent, false),
            &[json_body],
        );
        assert_eq!(extracted.model.as_deref(), Some("gemini-2.5-flash"));
        assert_eq!(
            extracted.usage,
            Some(Usage {
                input_tokens: 38,
                output_tokens: 18,
                cache_read_tokens: 12,
                cache_write_tokens: 0,
            })
        );

        let sse = concat!(
            "data: {\"modelVersion\":\"gemini-2.5-flash\",\"usageMetadata\":{\"promptTokenCount\":20,\"candidatesTokenCount\":2}}\n\n",
            "data: {\"usageMetadata\":{\"promptTokenCount\":20,\"cachedContentTokenCount\":5,\"candidatesTokenCount\":9}}\n\n",
        );
        let extracted = run(
            extractor(Format::GeminiGenerateContent, true),
            &[&sse.as_bytes()[..30], &sse.as_bytes()[30..]],
        );
        assert_eq!(extracted.model.as_deref(), Some("gemini-2.5-flash"));
        assert_eq!(
            extracted.usage,
            Some(Usage {
                input_tokens: 15,
                output_tokens: 9,
                cache_read_tokens: 5,
                cache_write_tokens: 0,
            })
        );
    }

    #[test]
    fn extracts_bedrock_json_and_eventstream_usage() {
        let json_body = br#"{
            "usage": {
                "inputTokens": 40,
                "outputTokens": 15,
                "cacheReadInputTokens": 10,
                "cacheWriteInputTokens": 4
            }
        }"#;
        let extracted = run(extractor(Format::BedrockConverse, false), &[json_body]);
        assert_eq!(
            extracted.usage,
            Some(Usage {
                input_tokens: 40,
                output_tokens: 15,
                cache_read_tokens: 10,
                cache_write_tokens: 4,
            })
        );

        let mut wire = crate::translate::eventstream::encode_frame(
            &[(":message-type", "event"), (":event-type", "messageStart")],
            br#"{"role":"assistant"}"#,
        );
        wire.extend(crate::translate::eventstream::encode_frame(
            &[(":message-type", "event"), (":event-type", "metadata")],
            br#"{"usage":{"inputTokens":21,"outputTokens":7,"cacheReadInputTokens":3,"cacheWriteInputTokens":1}}"#,
        ));
        let chunks: Vec<&[u8]> = wire.chunks(5).collect();
        let extracted = run(extractor(Format::BedrockConverse, true), &chunks);
        assert_eq!(
            extracted.usage,
            Some(Usage {
                input_tokens: 21,
                output_tokens: 7,
                cache_read_tokens: 3,
                cache_write_tokens: 1,
            })
        );
    }
}
