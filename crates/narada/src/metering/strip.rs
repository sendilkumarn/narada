//! Removal of the OpenAI usage-only chunk from a Chat Completions stream.

use std::{
    mem,
    pin::Pin,
    task::{Context, Poll, ready},
};

use axum::{
    BoxError,
    body::{Body, Bytes, HttpBody},
};
use hyper::body::Frame;
use serde::{Deserialize, de::IgnoredAny};

/// Events larger than this are passed through unexamined.
const MAX_EVENT_BYTES: usize = 1024 * 1024;

/// Remove the OpenAI usage-only chunk (an SSE event whose data is a JSON
/// object with an empty `choices` array and a non-null `usage`) from an SSE
/// body. All other bytes pass through byte-for-byte, including comments,
/// `[DONE]`, and event framing. Events larger than 1 MiB are passed through
/// unexamined.
pub(crate) fn strip_usage_chunk<B>(body: B) -> Body
where
    B: HttpBody<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    Body::new(StrippedBody {
        inner: Some(Body::new(body)),
        splitter: EventSplitter::default(),
        pending: None,
    })
}

/// Splits raw SSE bytes into events at blank lines and filters them.
struct EventSplitter {
    /// The current partial event, unless it is being passed through.
    partial: Vec<u8>,
    /// The current event exceeded the bound and is passed through as-is.
    oversized: bool,
    /// The next byte starts a line.
    line_start: bool,
    /// The previous byte was a CR ending a line; a following LF belongs to it.
    after_cr: bool,
    /// The previous byte was a CR ending an event; a following LF belongs to
    /// that event and shares its fate (`true` = kept).
    event_cr: Option<bool>,
}

impl Default for EventSplitter {
    fn default() -> Self {
        Self {
            partial: Vec::new(),
            oversized: false,
            line_start: true,
            after_cr: false,
            event_cr: None,
        }
    }
}

impl EventSplitter {
    /// Feed `bytes`, appending what should reach the client to `output`.
    fn push(&mut self, bytes: &[u8], output: &mut Vec<u8>) {
        let mut start = 0;
        for (index, &byte) in bytes.iter().enumerate() {
            if let Some(keep) = self.event_cr.take()
                && byte == b'\n'
            {
                if keep {
                    output.push(byte);
                }
                start = index + 1;
                continue;
            }
            if mem::take(&mut self.after_cr) && byte == b'\n' {
                continue;
            }
            match byte {
                b'\n' | b'\r' if self.line_start => {
                    let keep = self.end_event(&bytes[start..=index], output);
                    if byte == b'\r' {
                        self.event_cr = Some(keep);
                    }
                    start = index + 1;
                }
                b'\n' | b'\r' => {
                    self.line_start = true;
                    self.after_cr = byte == b'\r';
                }
                _ => self.line_start = false,
            }
        }
        let rest = &bytes[start..];
        if self.oversized {
            output.extend_from_slice(rest);
        } else if self.partial.len() + rest.len() > MAX_EVENT_BYTES {
            output.append(&mut self.partial);
            output.extend_from_slice(rest);
            self.oversized = true;
        } else {
            self.partial.extend_from_slice(rest);
        }
    }

    /// Complete the current event with its final bytes; returns whether the
    /// event was kept.
    fn end_event(&mut self, tail: &[u8], output: &mut Vec<u8>) -> bool {
        if mem::take(&mut self.oversized) {
            output.extend_from_slice(tail);
            return true;
        }
        if self.partial.len() + tail.len() > MAX_EVENT_BYTES {
            output.append(&mut self.partial);
            output.extend_from_slice(tail);
            return true;
        }
        let event = if self.partial.is_empty() {
            tail
        } else {
            self.partial.extend_from_slice(tail);
            &self.partial
        };
        let keep = !is_usage_chunk(event);
        if keep {
            output.extend_from_slice(event);
        }
        self.partial.clear();
        keep
    }

    /// Take the trailing partial event, unchanged.
    fn take_partial(&mut self) -> Vec<u8> {
        mem::take(&mut self.partial)
    }
}

#[derive(Deserialize)]
struct UsageProbe {
    choices: Option<Vec<IgnoredAny>>,
    #[serde(default)]
    usage: Option<IgnoredAny>,
}

/// Whether a complete raw SSE event is the usage-only chunk.
fn is_usage_chunk(event: &[u8]) -> bool {
    let mut data = Vec::new();
    let mut has_data = false;
    for line in event.split(|&byte| byte == b'\n' || byte == b'\r') {
        let (field, value) = match line.iter().position(|&byte| byte == b':') {
            Some(0) => continue,
            Some(colon) => {
                let value = &line[colon + 1..];
                (&line[..colon], value.strip_prefix(b" ").unwrap_or(value))
            }
            None => (line, &[][..]),
        };
        if field == b"data" {
            if mem::replace(&mut has_data, true) {
                data.push(b'\n');
            }
            data.extend_from_slice(value);
        }
    }
    if !data.trim_ascii_start().starts_with(b"{") {
        return false;
    }
    serde_json::from_slice::<UsageProbe>(&data).is_ok_and(|probe| {
        probe.choices.is_some_and(|choices| choices.is_empty()) && probe.usage.is_some()
    })
}

struct StrippedBody {
    /// `None` once the inner body has ended or failed.
    inner: Option<Body>,
    splitter: EventSplitter,
    /// A frame or error to deliver after flushing the trailing partial event.
    pending: Option<Result<Frame<Bytes>, BoxError>>,
}

impl StrippedBody {
    /// Deliver the trailing partial event, if any, before `next`.
    fn flush_before(
        &mut self,
        next: Option<Result<Frame<Bytes>, BoxError>>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        let partial = self.splitter.take_partial();
        if partial.is_empty() {
            return Poll::Ready(next);
        }
        self.pending = next;
        Poll::Ready(Some(Ok(Frame::data(Bytes::from(partial)))))
    }
}

impl HttpBody for StrippedBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if let Some(next) = self.pending.take() {
            return Poll::Ready(Some(next));
        }
        while let Some(inner) = &mut self.inner {
            match ready!(Pin::new(inner).poll_frame(cx)) {
                Some(Ok(frame)) => match frame.into_data() {
                    Ok(bytes) => {
                        let mut output = Vec::new();
                        self.splitter.push(&bytes, &mut output);
                        if !output.is_empty() {
                            return Poll::Ready(Some(Ok(Frame::data(Bytes::from(output)))));
                        }
                    }
                    Err(frame) => return self.flush_before(Some(Ok(frame))),
                },
                Some(Err(error)) => {
                    self.inner = None;
                    return self.flush_before(Some(Err(error.into())));
                }
                None => {
                    self.inner = None;
                    return self.flush_before(None);
                }
            }
        }
        Poll::Ready(None)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.as_ref().is_none_or(Body::is_end_stream)
            && self.splitter.partial.is_empty()
            && self.pending.is_none()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use http_body_util::BodyExt;
    use hyper::HeaderMap;

    use super::*;

    const ROLE: &str = "data: {\"id\":\"chatcmpl-example\",\"object\":\"chat.completion.chunk\",\"model\":\"example-model\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}],\"usage\":null}";
    const TEXT: &str = "data: {\"id\":\"chatcmpl-example\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi\"},\"finish_reason\":null}],\"usage\":null}";
    const EMPTY_NULL: &str = "data: {\"id\":\"chatcmpl-example\",\"choices\":[],\"usage\":null}";
    const USAGE: &str = "data: {\"id\":\"chatcmpl-example\",\"object\":\"chat.completion.chunk\",\"model\":\"example-model\",\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}";
    const COMMENT: &str = ": keep-alive";
    const DONE: &str = "data: [DONE]";

    /// Joins events with `newline` line endings; returns (input, expected).
    fn fixture(newline: &str) -> (Vec<u8>, Vec<u8>) {
        let event = |lines: &[&str]| {
            let mut text = lines.join(newline);
            text.push_str(newline);
            text.push_str(newline);
            text
        };
        // The usage chunk split over two data lines, with an event field.
        let split_usage = event(&[
            "event: chunk",
            "data: {\"choices\":[],",
            "data:\"usage\":{\"prompt_tokens\":1}}",
        ]);
        let kept = [
            event(&[COMMENT]),
            event(&[ROLE]),
            event(&[TEXT]),
            event(&[EMPTY_NULL]),
            event(&["data: {\"choices\":[]}"]),
            event(&["data: [[], {\"x\":1}]"]),
            event(&["data: {\"choices\":[{}],\"usage\":{\"prompt_tokens\":1}}"]),
        ];
        let input = [kept.concat(), event(&[USAGE]), split_usage, event(&[DONE])].concat();
        let expected = [kept.concat(), event(&[DONE])].concat();
        (input.into_bytes(), expected.into_bytes())
    }

    struct MockUpstream(VecDeque<Result<Frame<Bytes>, std::io::Error>>);

    impl MockUpstream {
        fn chunks<'a>(chunks: impl IntoIterator<Item = &'a [u8]>) -> Self {
            Self(
                chunks
                    .into_iter()
                    .map(|chunk| Ok(Frame::data(Bytes::copy_from_slice(chunk))))
                    .collect(),
            )
        }
    }

    impl HttpBody for MockUpstream {
        type Data = Bytes;
        type Error = std::io::Error;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            Poll::Ready(self.0.pop_front())
        }
    }

    async fn strip<'a>(chunks: impl IntoIterator<Item = &'a [u8]>) -> Vec<u8> {
        strip_usage_chunk(MockUpstream::chunks(chunks))
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec()
    }

    #[tokio::test]
    async fn removes_only_the_usage_chunk_for_each_line_ending() {
        for newline in ["\n", "\r\n", "\r"] {
            let (input, expected) = fixture(newline);
            assert_eq!(strip([&input[..]]).await, expected, "{newline:?}");
        }
    }

    #[tokio::test]
    async fn every_two_chunk_split_matches_the_unsplit_output() {
        for newline in ["\n", "\r\n", "\r"] {
            let (input, expected) = fixture(newline);
            for split in 0..=input.len() {
                let (head, tail) = input.split_at(split);
                assert_eq!(strip([head, tail]).await, expected, "{newline:?} {split}");
            }
            assert_eq!(strip(input.chunks(1)).await, expected, "{newline:?}");
        }
    }

    #[tokio::test]
    async fn keeps_mixed_line_endings_and_drops_the_lf_after_a_cr_terminated_usage_chunk() {
        let input = format!("{TEXT}\r\n\n{USAGE}\r\r\n{DONE}\n\r\n");
        let expected = format!("{TEXT}\r\n\n{DONE}\n\r\n");
        let bytes = input.as_bytes();
        for split in 0..=bytes.len() {
            let (head, tail) = bytes.split_at(split);
            assert_eq!(strip([head, tail]).await, expected.as_bytes());
        }
    }

    #[tokio::test]
    async fn flushes_a_trailing_partial_event_unchanged() {
        let input = format!("{USAGE}\n\n{USAGE}\n");
        assert_eq!(
            strip([input.as_bytes()]).await,
            format!("{USAGE}\n").as_bytes()
        );
    }

    #[tokio::test]
    async fn passes_oversized_events_through_unexamined() {
        let padding = "x".repeat(MAX_EVENT_BYTES);
        let large_usage = format!(
            "data: {{\"id\":\"{padding}\",\"choices\":[],\"usage\":{{\"prompt_tokens\":1}}}}\n\n"
        );
        let input = format!("{large_usage}{USAGE}\n\n{large_usage}{DONE}\n\n");
        let expected = format!("{large_usage}{large_usage}{DONE}\n\n");
        assert_eq!(strip([input.as_bytes()]).await, expected.as_bytes());
        assert_eq!(
            strip(input.as_bytes().chunks(64 * 1024)).await,
            expected.as_bytes()
        );
        assert_eq!(
            strip(input.as_bytes().chunks(4093)).await,
            expected.as_bytes()
        );
    }

    #[tokio::test]
    async fn bounds_buffering_by_forwarding_an_oversized_partial_event() {
        let first = vec![b'x'; MAX_EVENT_BYTES + 1];
        let rest = format!("\n\n{USAGE}\n\n{DONE}\n\n");
        let upstream = MockUpstream::chunks([&first[..], rest.as_bytes()]);
        let mut body = strip_usage_chunk(upstream);
        let frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(frame, first);
        let frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(frame, format!("\n\n{DONE}\n\n"));
        assert!(body.frame().await.is_none());
    }

    #[tokio::test]
    async fn flushes_the_partial_event_then_propagates_an_error() {
        let upstream = MockUpstream(
            [
                Ok(Frame::data(Bytes::from(format!(
                    "{TEXT}\n\n{USAGE}\n\ndata: part"
                )))),
                Err(std::io::Error::other("mock upstream failure")),
            ]
            .into(),
        );
        let mut body = strip_usage_chunk(upstream);
        let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(first, format!("{TEXT}\n\n"));
        let partial = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(partial, "data: part");
        let error = body.frame().await.unwrap().unwrap_err();
        assert_eq!(error.to_string(), "mock upstream failure");
        assert!(body.frame().await.is_none());
        assert!(body.is_end_stream());
    }

    #[tokio::test]
    async fn preserves_trailers_after_the_partial_event() {
        let mut trailers = HeaderMap::new();
        trailers.insert("x-example", "1".parse().unwrap());
        let upstream = MockUpstream(
            [
                Ok(Frame::data(Bytes::from_static(b"data: part"))),
                Ok(Frame::trailers(trailers.clone())),
            ]
            .into(),
        );
        let mut body = strip_usage_chunk(upstream);
        let partial = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(partial, "data: part");
        let frame = body.frame().await.unwrap().unwrap();
        assert_eq!(frame.trailers_ref(), Some(&trailers));
        assert!(body.frame().await.is_none());
    }
}
