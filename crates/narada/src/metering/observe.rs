//! Response body wrapper that feeds a usage extractor and reports once.

use std::{
    pin::Pin,
    task::{Context, Poll, ready},
};

use axum::{
    BoxError,
    body::{Body, Bytes, HttpBody},
};
use hyper::body::{Frame, SizeHint};

use super::{Extract, Extracted, Outcome};

/// Called exactly once: on end of stream (`Outcome::Completed`), on a body
/// error or on drop before the end (`Outcome::Incomplete`).
pub(crate) type OnFinish = Box<dyn FnOnce(Extracted, Outcome) + Send>;

/// Wrap `body` so that every data frame is passed to `extractor.push` and
/// then forwarded unchanged (same frames, same order, trailers preserved).
pub(crate) fn observe<B>(body: B, extractor: Box<dyn Extract>, on_finish: OnFinish) -> Body
where
    B: HttpBody<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    Body::new(ObservedBody {
        inner: Some(Body::new(body)),
        pending: Some((extractor, on_finish)),
    })
}

struct ObservedBody {
    /// `None` once the inner body has ended or failed.
    inner: Option<Body>,
    /// `None` once the completion callback has run.
    pending: Option<(Box<dyn Extract>, OnFinish)>,
}

impl ObservedBody {
    fn finish(&mut self, outcome: Outcome) {
        if let Some((extractor, on_finish)) = self.pending.take() {
            on_finish(extractor.finish(), outcome);
        }
    }

    fn inner_ended(&self) -> bool {
        self.inner.as_ref().is_none_or(Body::is_end_stream)
    }
}

impl HttpBody for ObservedBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = &mut *self;
        let Some(inner) = &mut this.inner else {
            return Poll::Ready(None);
        };
        match ready!(Pin::new(inner).poll_frame(cx)) {
            Some(Ok(frame)) => {
                if let (Some(data), Some((extractor, _))) = (frame.data_ref(), &mut this.pending) {
                    extractor.push(data);
                }
                // A server may stop polling once the body reports its end.
                if this.inner_ended() {
                    this.inner = None;
                    this.finish(Outcome::Completed);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Some(Err(error)) => {
                this.inner = None;
                this.finish(Outcome::Incomplete);
                Poll::Ready(Some(Err(error.into())))
            }
            None => {
                this.inner = None;
                this.finish(Outcome::Completed);
                Poll::Ready(None)
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner_ended()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner
            .as_ref()
            .map_or_else(|| SizeHint::with_exact(0), Body::size_hint)
    }
}

impl Drop for ObservedBody {
    fn drop(&mut self) {
        let outcome = if self.inner_ended() {
            Outcome::Completed
        } else {
            Outcome::Incomplete
        };
        self.finish(outcome);
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };

    use http_body_util::BodyExt;
    use hyper::HeaderMap;

    use super::*;
    use crate::metering::Usage;

    /// Counts pushed bytes and reports them as output tokens.
    struct CountingExtractor {
        seen: Arc<Mutex<Vec<u8>>>,
        pushes: u64,
    }

    impl Extract for CountingExtractor {
        fn push(&mut self, bytes: &[u8]) {
            self.pushes += 1;
            self.seen.lock().unwrap().extend_from_slice(bytes);
        }

        fn finish(self: Box<Self>) -> Extracted {
            Extracted {
                usage: Some(Usage {
                    output_tokens: self.pushes,
                    ..Usage::default()
                }),
                model: None,
            }
        }
    }

    type Calls = Arc<Mutex<Vec<(Extracted, Outcome)>>>;

    struct Harness {
        seen: Arc<Mutex<Vec<u8>>>,
        calls: Calls,
    }

    impl Harness {
        fn wrap<B>(body: B) -> (Body, Self)
        where
            B: HttpBody<Data = Bytes> + Send + 'static,
            B::Error: Into<BoxError>,
        {
            let seen = Arc::new(Mutex::new(Vec::new()));
            let calls: Calls = Arc::default();
            let recorder = Arc::clone(&calls);
            let body = observe(
                body,
                Box::new(CountingExtractor {
                    seen: Arc::clone(&seen),
                    pushes: 0,
                }),
                Box::new(move |extracted, outcome| {
                    recorder.lock().unwrap().push((extracted, outcome));
                }),
            );
            (body, Self { seen, calls })
        }

        fn calls(&self) -> Vec<(Extracted, Outcome)> {
            self.calls.lock().unwrap().clone()
        }

        fn seen(&self) -> Vec<u8> {
            self.seen.lock().unwrap().clone()
        }
    }

    fn pushed(count: u64) -> Extracted {
        Extracted {
            usage: Some(Usage {
                output_tokens: count,
                ..Usage::default()
            }),
            model: None,
        }
    }

    /// Yields scripted frames; `None` entries mean "pending" (not ready).
    struct Scripted {
        frames: VecDeque<Option<Result<Frame<Bytes>, std::io::Error>>>,
    }

    impl Scripted {
        fn new(
            frames: impl IntoIterator<Item = Option<Result<Frame<Bytes>, std::io::Error>>>,
        ) -> Self {
            Self {
                frames: frames.into_iter().collect(),
            }
        }
    }

    impl HttpBody for Scripted {
        type Data = Bytes;
        type Error = std::io::Error;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            match self.frames.pop_front() {
                Some(Some(frame)) => Poll::Ready(Some(frame)),
                Some(None) => Poll::Pending,
                None => Poll::Ready(None),
            }
        }
    }

    fn data(bytes: &'static [u8]) -> Option<Result<Frame<Bytes>, std::io::Error>> {
        Some(Ok(Frame::data(Bytes::from_static(bytes))))
    }

    fn poll_once(body: &mut Body) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let waker = std::task::Waker::noop();
        Pin::new(body).poll_frame(&mut Context::from_waker(waker))
    }

    #[tokio::test]
    async fn forwards_identical_frames_and_trailers_and_completes_once() {
        let mut trailers = HeaderMap::new();
        trailers.insert("x-example", "1".parse().unwrap());
        let upstream = Scripted::new([
            data(b"first "),
            data(b""),
            data(b"second"),
            Some(Ok(Frame::trailers(trailers.clone()))),
        ]);
        let (mut body, harness) = Harness::wrap(upstream);

        let mut frames = Vec::new();
        while let Some(frame) = body.frame().await {
            frames.push(frame.unwrap());
            assert!(harness.calls().is_empty());
        }
        let datas: Vec<_> = frames
            .iter()
            .filter_map(|frame| frame.data_ref().cloned())
            .collect();
        assert_eq!(datas, ["first ", "", "second"]);
        assert_eq!(frames[3].trailers_ref(), Some(&trailers));
        assert_eq!(harness.seen(), b"first second");
        assert_eq!(harness.calls(), [(pushed(3), Outcome::Completed)]);

        assert!(body.frame().await.is_none());
        assert!(body.is_end_stream());
        drop(body);
        assert_eq!(harness.calls().len(), 1);
    }

    #[tokio::test]
    async fn completes_when_the_inner_body_reports_its_end() {
        let (mut body, harness) = Harness::wrap(String::from("whole body"));
        assert_eq!(body.size_hint().exact(), Some(10));
        assert!(!body.is_end_stream());
        let frame = body.frame().await.unwrap().unwrap();
        assert_eq!(frame.into_data().unwrap(), "whole body");
        assert!(body.is_end_stream());
        assert_eq!(harness.calls(), [(pushed(1), Outcome::Completed)]);
        // Servers stop polling a body that reports its end and drop it.
        drop(body);
        assert_eq!(harness.calls().len(), 1);
    }

    #[test]
    fn an_empty_body_dropped_unpolled_is_completed() {
        let (body, harness) = Harness::wrap(Body::empty());
        assert!(body.is_end_stream());
        drop(body);
        assert_eq!(harness.calls(), [(pushed(0), Outcome::Completed)]);
    }

    #[tokio::test]
    async fn propagates_an_inner_error_and_reports_incomplete_with_partial_usage() {
        let upstream = Scripted::new([
            data(b"partial"),
            Some(Err(std::io::Error::other("mock upstream failure"))),
            data(b"never"),
        ]);
        let (mut body, harness) = Harness::wrap(upstream);
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            "partial"
        );
        assert!(harness.calls().is_empty());
        let error = body.frame().await.unwrap().unwrap_err();
        assert_eq!(error.to_string(), "mock upstream failure");
        assert_eq!(harness.calls(), [(pushed(1), Outcome::Incomplete)]);
        assert!(body.frame().await.is_none());
        drop(body);
        assert_eq!(harness.calls().len(), 1);
        assert_eq!(harness.seen(), b"partial");
    }

    #[test]
    fn dropping_mid_stream_reports_incomplete_once() {
        let upstream = Scripted::new([data(b"chunk"), None, data(b"later")]);
        let (mut body, harness) = Harness::wrap(upstream);
        assert!(matches!(poll_once(&mut body), Poll::Ready(Some(Ok(_)))));
        assert!(poll_once(&mut body).is_pending());
        assert!(!body.is_end_stream());
        assert!(harness.calls().is_empty());
        drop(body);
        assert_eq!(harness.calls(), [(pushed(1), Outcome::Incomplete)]);
    }

    #[test]
    fn polls_the_inner_body_only_when_polled() {
        let upstream = Scripted::new([data(b"a"), data(b"b")]);
        let (mut body, harness) = Harness::wrap(upstream);
        assert!(harness.seen().is_empty());
        assert!(matches!(poll_once(&mut body), Poll::Ready(Some(Ok(_)))));
        assert_eq!(harness.seen(), b"a");
        assert!(matches!(poll_once(&mut body), Poll::Ready(Some(Ok(_)))));
        assert_eq!(harness.seen(), b"ab");
        assert!(matches!(poll_once(&mut body), Poll::Ready(None)));
        assert!(matches!(poll_once(&mut body), Poll::Ready(None)));
        assert_eq!(harness.calls(), [(pushed(2), Outcome::Completed)]);
    }
}
