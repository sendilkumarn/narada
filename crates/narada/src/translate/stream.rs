//! Streaming body adapter: Anthropic events to Chat Completions chunks.

use std::{
    pin::Pin,
    task::{Context, Poll, ready},
};

use axum::{
    BoxError,
    body::{Body, Bytes, HttpBody},
};
use hyper::body::Frame;

use super::{
    anthropic::response::EventDecoder,
    bedrock::BedrockStreamDecoder,
    eventstream::{EventStreamDecoder, MAX_FRAME_BYTES},
    gemini::GeminiStreamDecoder,
    ir::StreamEvent,
    openai::response::{ChunkEncoder, ResponseContext},
    sse::{MAX_EVENT_BYTES, SseParser},
};

/// Adapt an upstream Anthropic SSE body into a Chat Completions SSE body.
pub(crate) fn translate_stream<B>(upstream: B, ctx: ResponseContext) -> Body
where
    B: HttpBody<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    Body::new(TranslatedBody {
        upstream: Some(Body::new(upstream)),
        parser: SseParser::new(MAX_EVENT_BYTES),
        decoder: EventDecoder::default(),
        encoder: ChunkEncoder::new(ctx),
        pending_error: None,
    })
}

#[derive(Debug, thiserror::Error)]
#[error("provider SSE stream ended before a terminal event")]
struct TruncatedStream;

struct TranslatedBody {
    upstream: Option<Body>,
    parser: SseParser,
    decoder: EventDecoder,
    encoder: ChunkEncoder,
    pending_error: Option<BoxError>,
}

impl TranslatedBody {
    fn encode_frame(&mut self, mut bytes: &[u8], output: &mut Vec<u8>) -> Result<bool, BoxError> {
        while let Some(event) = self.parser.next_event(&mut bytes)? {
            if let Some(event) = self.decoder.decode(&event)? {
                output.extend(self.encoder.encode(&event));
                if matches!(event, StreamEvent::End | StreamEvent::Error(_)) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

impl HttpBody for TranslatedBody {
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
                    let mut output = Vec::new();
                    match self.encode_frame(&bytes, &mut output) {
                        Ok(false) => {}
                        Ok(true) => self.upstream = None,
                        Err(error) => {
                            self.upstream = None;
                            if output.is_empty() {
                                return Poll::Ready(Some(Err(error)));
                            }
                            self.pending_error = Some(error);
                        }
                    }
                    if !output.is_empty() {
                        return Poll::Ready(Some(Ok(Frame::data(Bytes::from(output)))));
                    }
                }
                Some(Err(error)) => {
                    self.upstream = None;
                    return Poll::Ready(Some(Err(error.into())));
                }
                None => {
                    self.upstream = None;
                    return Poll::Ready(Some(Err(TruncatedStream.into())));
                }
            }
        }
        Poll::Ready(None)
    }

    fn is_end_stream(&self) -> bool {
        self.upstream.is_none() && self.pending_error.is_none()
    }
}

/// Adapt an upstream Gemini SSE body (`streamGenerateContent?alt=sse`) into a
/// Chat Completions SSE body.
pub(crate) fn translate_gemini_stream<B>(upstream: B, ctx: ResponseContext) -> Body
where
    B: HttpBody<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    Body::new(GeminiTranslatedBody {
        upstream: Some(Body::new(upstream)),
        parser: SseParser::new(MAX_EVENT_BYTES),
        decoder: GeminiStreamDecoder::default(),
        encoder: ChunkEncoder::new(ctx),
        pending_error: None,
    })
}

struct GeminiTranslatedBody {
    upstream: Option<Body>,
    parser: SseParser,
    decoder: GeminiStreamDecoder,
    encoder: ChunkEncoder,
    pending_error: Option<BoxError>,
}

impl GeminiTranslatedBody {
    fn encode_frame(&mut self, mut bytes: &[u8], output: &mut Vec<u8>) -> Result<bool, BoxError> {
        while let Some(event) = self.parser.next_event(&mut bytes)? {
            if event.data == "[DONE]" {
                for ev in self.decoder.finish().ok_or(TruncatedStream)? {
                    output.extend(self.encoder.encode(&ev));
                }
                return Ok(true);
            }
            for ev in self.decoder.decode_chunk(&event.data)? {
                let done = matches!(ev, StreamEvent::End | StreamEvent::Error(_));
                output.extend(self.encoder.encode(&ev));
                if done {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

impl HttpBody for GeminiTranslatedBody {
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
                    let mut output = Vec::new();
                    match self.encode_frame(&bytes, &mut output) {
                        Ok(false) => {}
                        Ok(true) => self.upstream = None,
                        Err(error) => {
                            self.upstream = None;
                            if output.is_empty() {
                                return Poll::Ready(Some(Err(error)));
                            }
                            self.pending_error = Some(error);
                        }
                    }
                    if !output.is_empty() {
                        return Poll::Ready(Some(Ok(Frame::data(Bytes::from(output)))));
                    }
                }
                Some(Err(error)) => {
                    self.upstream = None;
                    return Poll::Ready(Some(Err(error.into())));
                }
                None => {
                    self.upstream = None;
                    let Some(events) = self.decoder.finish() else {
                        return Poll::Ready(Some(Err(TruncatedStream.into())));
                    };
                    let mut output = Vec::new();
                    for ev in events {
                        output.extend(self.encoder.encode(&ev));
                    }
                    if !output.is_empty() {
                        return Poll::Ready(Some(Ok(Frame::data(Bytes::from(output)))));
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

/// Adapt an upstream Amazon Bedrock `ConverseStream` EventStream binary body
/// into a Chat Completions SSE body.
pub(crate) fn translate_bedrock_stream<B>(upstream: B, ctx: ResponseContext, id: String) -> Body
where
    B: HttpBody<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    Body::new(BedrockTranslatedBody {
        upstream: Some(Body::new(upstream)),
        framing: EventStreamDecoder::new(MAX_FRAME_BYTES),
        decoder: BedrockStreamDecoder::new(id),
        encoder: ChunkEncoder::new(ctx),
        pending_error: None,
    })
}

struct BedrockTranslatedBody {
    upstream: Option<Body>,
    framing: EventStreamDecoder,
    decoder: BedrockStreamDecoder,
    encoder: ChunkEncoder,
    pending_error: Option<BoxError>,
}

impl BedrockTranslatedBody {
    fn encode_frame(&mut self, mut bytes: &[u8], output: &mut Vec<u8>) -> Result<bool, BoxError> {
        loop {
            let Some(msg) = self.framing.next_message(&mut bytes)? else {
                if bytes.is_empty() {
                    return Ok(false);
                }
                continue;
            };
            for ev in self.decoder.decode_event(&msg)? {
                let done = matches!(ev, StreamEvent::End | StreamEvent::Error(_));
                output.extend(self.encoder.encode(&ev));
                if done {
                    return Ok(true);
                }
            }
        }
    }
}

impl HttpBody for BedrockTranslatedBody {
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
                    let mut output = Vec::new();
                    match self.encode_frame(&bytes, &mut output) {
                        Ok(false) => {}
                        Ok(true) => self.upstream = None,
                        Err(error) => {
                            self.upstream = None;
                            if output.is_empty() {
                                return Poll::Ready(Some(Err(error)));
                            }
                            self.pending_error = Some(error);
                        }
                    }
                    if !output.is_empty() {
                        return Poll::Ready(Some(Ok(Frame::data(Bytes::from(output)))));
                    }
                }
                Some(Err(error)) => {
                    self.upstream = None;
                    return Poll::Ready(Some(Err(error.into())));
                }
                None => {
                    self.upstream = None;
                    if !self.framing.is_empty() {
                        return Poll::Ready(Some(Err(TruncatedStream.into())));
                    }
                    let Some(events) = self.decoder.finish() else {
                        return Poll::Ready(Some(Err(TruncatedStream.into())));
                    };
                    let mut output = Vec::new();
                    for ev in events {
                        output.extend(self.encoder.encode(&ev));
                    }
                    if !output.is_empty() {
                        return Poll::Ready(Some(Ok(Frame::data(Bytes::from(output)))));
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
    use std::{collections::VecDeque, convert::Infallible};

    use http_body_util::BodyExt;
    use serde_json::{Value, json};
    use tokio::sync::mpsc;

    use super::*;

    const START: &str = concat!(
        "event: message_start\r\n",
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_example\",",
        "\"usage\":{\"input_tokens\":2,\"output_tokens\":1,\"cache_read_input_tokens\":3,",
        "\"cache_creation_input_tokens\":4}}}\r\n\r\n",
    );
    const END: &str = "event: message_stop\rdata: {\"type\":\"message_stop\"}\r\r";
    const DONE: &[u8] = b"data: [DONE]\n\n";

    struct MockUpstream(VecDeque<Bytes>);

    impl HttpBody for MockUpstream {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            Poll::Ready(self.0.pop_front().map(|bytes| Ok(Frame::data(bytes))))
        }
    }

    fn context(include_usage: bool) -> ResponseContext {
        ResponseContext {
            created: 123,
            model: "anthropic/example".into(),
            include_usage,
        }
    }

    fn fragmented(wire: &str, include_usage: bool) -> Body {
        let upstream = MockUpstream(
            wire.as_bytes()
                .chunks(7)
                .map(Bytes::copy_from_slice)
                .collect(),
        );
        translate_stream(upstream, context(include_usage))
    }

    fn json_event(value: Value) -> String {
        format!("data: {value}\n\n")
    }

    fn choice(delta: Value, finish_reason: Option<&str>) -> Value {
        json!({
            "id": "chatcmpl-msg_example",
            "object": "chat.completion.chunk",
            "created": 123,
            "model": "anthropic/example",
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
        })
    }

    fn chunks(bytes: &Bytes) -> Vec<Value> {
        std::str::from_utf8(bytes)
            .unwrap()
            .split_terminator("\n\n")
            .map(|event| {
                let payload = event.strip_prefix("data: ").unwrap();
                if payload == "[DONE]" {
                    json!("[DONE]")
                } else {
                    serde_json::from_str(payload).unwrap()
                }
            })
            .collect()
    }

    #[tokio::test]
    async fn translates_fragmented_text_with_optional_cumulative_usage() {
        let wire = [
            START.to_owned(),
            json_event(json!({"type": "ping"})),
            json_event(json!({"type": "content_block_start", "index": 0, "content_block": {"type": "thinking"}})),
            json_event(json!({"type": "content_block_delta", "index": 0, "delta": {"type": "thinking_delta", "thinking": "ignored"}})),
            json_event(json!({"type": "content_block_delta", "index": 0, "delta": {"type": "signature_delta"}})),
            json_event(json!({"type": "content_block_stop", "index": 0})),
            json_event(json!({"type": "content_block_start", "index": 1, "content_block": {"type": "text", "text": ""}})),
            json_event(json!({"type": "content_block_delta", "index": 1, "delta": {"type": "text_delta", "text": "Hi, "}})),
            json_event(json!({"type": "content_block_delta", "index": 1, "delta": {"type": "text_delta", "text": "世界"}})),
            json_event(json!({"type": "content_block_stop", "index": 1})),
            json_event(json!({"type": "message_delta", "delta": {"stop_reason": "stop_sequence"}, "usage": {"output_tokens": 6, "cache_read_input_tokens": 0}})),
            END.to_owned(),
        ].concat();
        for include_usage in [false, true] {
            let actual = fragmented(&wire, include_usage)
                .collect()
                .await
                .unwrap()
                .to_bytes();
            let mut expected = vec![
                choice(json!({"role": "assistant", "content": ""}), None),
                choice(json!({"content": "Hi, "}), None),
                choice(json!({"content": "世界"}), None),
                choice(json!({}), Some("stop")),
            ];
            if include_usage {
                expected.push(json!({
                    "id": "chatcmpl-msg_example",
                    "object": "chat.completion.chunk",
                    "created": 123,
                    "model": "anthropic/example",
                    "choices": [],
                    "usage": {
                        "prompt_tokens": 6,
                        "completion_tokens": 6,
                        "total_tokens": 12,
                        "prompt_tokens_details": {"cached_tokens": 0},
                    },
                }));
            }
            expected.push(json!("[DONE]"));
            assert_eq!(chunks(&actual), expected);
            assert!(actual.ends_with(DONE));
        }
    }

    #[tokio::test]
    async fn translates_two_tool_calls_with_dense_indices_and_argument_fragments() {
        let wire = [
            START.to_owned(),
            json_event(json!({"type": "content_block_start", "index": 2, "content_block": {"type": "tool_use", "id": "call_a", "name": "alpha", "input": {}}})),
            json_event(json!({"type": "content_block_delta", "index": 2, "delta": {"type": "input_json_delta", "partial_json": ""}})),
            json_event(json!({"type": "content_block_delta", "index": 2, "delta": {"type": "input_json_delta", "partial_json": "{\"x\":"}})),
            json_event(json!({"type": "content_block_delta", "index": 2, "delta": {"type": "input_json_delta", "partial_json": "1}"}})),
            json_event(json!({"type": "content_block_stop", "index": 2})),
            json_event(json!({"type": "content_block_start", "index": 7, "content_block": {"type": "tool_use", "id": "call_b", "name": "beta"}})),
            json_event(json!({"type": "content_block_delta", "index": 7, "delta": {"type": "input_json_delta", "partial_json": "{}"}})),
            json_event(json!({"type": "content_block_stop", "index": 7})),
            json_event(json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {"output_tokens": 5}})),
            END.to_owned(),
        ].concat();
        let actual = fragmented(&wire, false).collect().await.unwrap().to_bytes();
        assert_eq!(
            chunks(&actual),
            [
                choice(json!({"role": "assistant", "content": ""}), None),
                choice(
                    json!({"tool_calls": [{"index": 0, "id": "call_a", "type": "function", "function": {"name": "alpha", "arguments": ""}}]}),
                    None
                ),
                choice(
                    json!({"tool_calls": [{"index": 0, "function": {"arguments": "{\"x\":"}}]}),
                    None
                ),
                choice(
                    json!({"tool_calls": [{"index": 0, "function": {"arguments": "1}"}}]}),
                    None
                ),
                choice(
                    json!({"tool_calls": [{"index": 1, "id": "call_b", "type": "function", "function": {"name": "beta", "arguments": ""}}]}),
                    None
                ),
                choice(
                    json!({"tool_calls": [{"index": 1, "function": {"arguments": "{}"}}]}),
                    None
                ),
                choice(json!({}), Some("tool_calls")),
                json!("[DONE]"),
            ]
        );
    }

    #[tokio::test]
    async fn sends_one_frame_for_a_mid_stream_error_and_ignores_trailing_bytes() {
        let wire = [
            START.to_owned(),
            json_event(json!({"type": "error", "error": {"type": "overloaded_error", "message": "Try again"}})),
            "data: malformed\n\n".to_owned(),
        ].concat();
        let upstream = MockUpstream([Bytes::from(wire), Bytes::from_static(END.as_bytes())].into());
        let mut body = translate_stream(upstream, context(true));
        let frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(
            chunks(&frame),
            [
                choice(json!({"role": "assistant", "content": ""}), None),
                json!({"error": {"code": "overloaded_error", "message": "Try again", "type": "overloaded_error", "param": null}}),
            ]
        );
        assert!(body.frame().await.is_none());
    }

    #[tokio::test]
    async fn errors_on_truncated_or_malformed_streams_after_delivering_valid_events() {
        for (suffix, message) in [
            (
                "data: {\"type\":",
                "provider SSE stream ended before a terminal event",
            ),
            ("data: malformed\n\n", "malformed provider response"),
        ] {
            let bytes = Bytes::from(format!("{START}{suffix}"));
            let upstream = MockUpstream([bytes].into());
            let mut body = translate_stream(upstream, context(false));
            let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
            assert_eq!(
                chunks(&first),
                [choice(json!({"role": "assistant", "content": ""}), None)]
            );
            let error = body.frame().await.unwrap().unwrap_err();
            assert_eq!(error.to_string(), message);
            assert!(body.frame().await.is_none());
        }
    }

    #[tokio::test]
    async fn errors_on_an_oversize_event_before_its_first_newline() {
        let upstream = MockUpstream(
            [
                Bytes::from(vec![b'x'; MAX_EVENT_BYTES]),
                Bytes::from_static(b"x"),
            ]
            .into(),
        );
        let mut body = translate_stream(upstream, context(false));
        let error = body.frame().await.unwrap().unwrap_err();
        assert_eq!(
            error.to_string(),
            "provider SSE event exceeds the byte limit"
        );
        assert!(body.frame().await.is_none());
    }

    #[tokio::test]
    async fn forwards_an_upstream_body_error() {
        struct FailingUpstream;
        impl HttpBody for FailingUpstream {
            type Data = Bytes;
            type Error = std::io::Error;

            fn poll_frame(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
                Poll::Ready(Some(Err(std::io::Error::other("mock upstream failure"))))
            }
        }

        let upstream = FailingUpstream;
        let mut body = translate_stream(upstream, context(false));
        assert_eq!(
            body.frame().await.unwrap().unwrap_err().to_string(),
            "mock upstream failure"
        );
        assert!(body.frame().await.is_none());
    }

    struct ChannelUpstream(mpsc::Receiver<Bytes>);

    impl HttpBody for ChannelUpstream {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            self.0
                .poll_recv(cx)
                .map(|item| item.map(|data| Ok(Frame::data(data))))
        }
    }

    #[tokio::test]
    async fn delivers_the_first_chunk_before_upstream_finishes_and_drops_on_end() {
        let (sender, receiver) = mpsc::channel(1);
        sender
            .send(Bytes::from_static(START.as_bytes()))
            .await
            .unwrap();
        let mut body = translate_stream(ChannelUpstream(receiver), context(false));
        let first = std::future::poll_fn(|cx| {
            let Poll::Ready(frame) = Pin::new(&mut body).poll_frame(cx) else {
                panic!("first chunk should be ready while the upstream is still open");
            };
            Poll::Ready(frame)
        })
        .await
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
        assert_eq!(
            chunks(&first),
            [choice(json!({"role": "assistant", "content": ""}), None)]
        );
        assert!(!sender.is_closed());

        sender
            .send(Bytes::from_static(END.as_bytes()))
            .await
            .unwrap();
        let final_frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(final_frame, DONE);
        assert!(sender.is_closed());
        assert!(body.frame().await.is_none());
    }

    #[test]
    fn dropping_the_adapter_cancels_the_upstream_body() {
        let (sender, receiver) = mpsc::channel(1);
        let body = translate_stream(ChannelUpstream(receiver), context(false));
        drop(body);
        assert!(sender.is_closed());
    }
}
