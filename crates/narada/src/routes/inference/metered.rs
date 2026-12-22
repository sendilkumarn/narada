//! Usage metering of upstream attempts: observers, usage events, and the
//! OpenAI stream usage request (Milestone 7, sections 4–10).

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::SystemTime,
};

use axum::{
    BoxError,
    body::{Body, Bytes, HttpBody},
    http::{Response as HttpResponse, header},
    response::Response,
};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::{
    access::principal::Principal,
    metering::{
        Extract, Extracted, Outcome, Usage,
        event::UsageEvent,
        observe::observe,
        pricing::{Picodollars, PriceTable, format_usd},
        sink::UsageSink,
        strip::strip_usage_chunk,
        usage::{Format, extractor},
    },
    observability::{metrics::Metrics, tracing as traces},
    providers::capabilities::{Dialect, Operation, Provider},
    routing::stats::InFlight,
};

const EVENT_STREAM: &[u8] = b"text/event-stream";
const AWS_EVENT_STREAM: &[u8] = b"application/vnd.amazon.eventstream";

/// The prices of one request's snapshot and the destination of its usage
/// events. Cheap to clone.
#[derive(Clone)]
pub(crate) struct Meter {
    pub(crate) prices: Arc<PriceTable>,
    pub(crate) sink: UsageSink,
    pub(crate) metrics: Arc<Metrics>,
}

/// Called once per attempt when its usage event is emitted, with the
/// normalized usage, the cost, the upstream status, and the outcome.
pub(crate) type CompletionHook =
    Box<dyn FnOnce(Option<Usage>, Option<Picodollars>, u16, Outcome) + Send>;

/// The configured names of a routed attempt.
pub(super) struct RoutedAttempt {
    pub(super) alias: Arc<str>,
    pub(super) deployment_model: Arc<str>,
    /// The zero-based index of the applied routing rule.
    pub(super) rule: Option<u32>,
}

/// Everything a usage event needs that is known before the upstream answers.
pub(super) struct Attempt {
    pub(super) meter: Meter,
    pub(super) request_id: Uuid,
    pub(super) principal: Principal,
    /// Optional sanitized custom attribution tag (`x-narada-tag` / `x-narada-user`).
    pub(super) tag: Option<Arc<str>>,
    pub(super) operation: Operation,
    pub(super) provider: Provider,
    pub(super) mode: &'static str,
    /// 1 for direct requests.
    pub(super) number: u32,
    pub(super) routed: Option<RoutedAttempt>,
    /// Narada requested stream usage the client did not ask for, so the
    /// usage chunk is removed from the client's stream.
    pub(super) strip_usage: bool,
    /// Per-attempt completion callback (section 10) that reconciles the
    /// request's limits; none for requests no level limits.
    pub(super) hook: Option<CompletionHook>,
    /// The attempt's trace span, set when it is sent; it ends with the
    /// usage event.
    pub(super) span: tracing::Span,
    /// Counts a routed attempt in flight on its deployment until the
    /// attempt ends, and takes its response-header latency sample.
    pub(super) load: Option<InFlight>,
}

impl Attempt {
    /// The single attempt of a direct (unrouted) request.
    pub(super) fn direct(
        meter: Meter,
        request_id: Uuid,
        principal: Principal,
        operation: Operation,
        provider: Provider,
        mode: &'static str,
    ) -> Self {
        Self {
            meter,
            request_id,
            principal,
            tag: None,
            operation,
            provider,
            mode,
            number: 1,
            routed: None,
            strip_usage: false,
            hook: None,
            span: tracing::Span::none(),
            load: None,
        }
    }

    /// Wraps the upstream body so that its usage is reported once, when the
    /// body finishes, fails, or is dropped.
    pub(super) fn observe<B>(
        self,
        attempt_id: Uuid,
        started: SystemTime,
        upstream: HttpResponse<B>,
    ) -> Observed
    where
        B: HttpBody<Data = Bytes> + Send + 'static,
        B::Error: Into<BoxError>,
    {
        let content_type = upstream.headers().get(header::CONTENT_TYPE);
        let streaming = content_type.is_some_and(|value| {
            let bytes = value.as_bytes();
            let is_sse = bytes
                .get(..EVENT_STREAM.len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(EVENT_STREAM));
            let is_aws_es = bytes
                .get(..AWS_EVENT_STREAM.len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(AWS_EVENT_STREAM));
            is_sse || is_aws_es
        });
        // Native OpenAI chat/responses and translated providers are observed
        // before client translation.
        let format = match (self.provider.dialect(), self.operation) {
            (Dialect::OpenAi, Operation::Responses) => Format::OpenAiResponses,
            (Dialect::OpenAi, _) => Format::OpenAiChat,
            (Dialect::Anthropic, _) => Format::AnthropicMessages,
            (Dialect::Gemini, _) => Format::GeminiGenerateContent,
            (Dialect::Bedrock, _) => Format::BedrockConverse,
        };
        let strip = self.strip_usage && streaming;
        let report = Arc::new(Report {
            state: Mutex::new(State {
                draft: Some(Draft {
                    attempt: self,
                    attempt_id,
                    started,
                    status: upstream.status().as_u16(),
                    stream: streaming,
                }),
                upstream: None,
                client: Client::Unwatched,
                discarded: false,
            }),
        });
        let finished = Arc::clone(&report);
        let response = upstream.map(|body| {
            let body = observe(
                body,
                extractor(format, streaming),
                Box::new(move |extracted, outcome| finished.upstream_finished(extracted, outcome)),
            );
            if strip { strip_usage_chunk(body) } else { body }
        });
        Observed { response, report }
    }
}

/// An observed upstream response.
pub(super) struct Observed {
    pub(super) response: HttpResponse<Body>,
    report: Arc<Report>,
}

impl Observed {
    /// Drops a response that routing will not return. Its event is recorded
    /// as incomplete.
    pub(super) fn discard(self) {
        self.report.lock().discarded = true;
    }

    /// Splits off the report, to watch the translated client body with
    /// [`ClientWatch::watch`].
    pub(super) fn into_parts(self) -> (HttpResponse<Body>, ClientWatch) {
        (self.response, ClientWatch(self.report))
    }
}

/// Watches the body returned to the client for an attempt whose upstream
/// body may be dropped early by translation.
pub(super) struct ClientWatch(Arc<Report>);

impl ClientWatch {
    /// The stream translator drops its upstream at the terminal event, before
    /// the upstream body reports its end. Such an attempt is complete when
    /// the translated client body ends normally.
    pub(super) fn watch(self, response: Response) -> Response {
        let report = self.0;
        {
            let mut state = report.lock();
            if state.draft.is_none() {
                return response;
            }
            state.client = Client::Watching;
        }
        response.map(|body| {
            observe(
                body,
                Box::new(Unobserved),
                Box::new(move |_, outcome| report.client_finished(outcome)),
            )
        })
    }
}

/// Usage is extracted upstream; the client body only reports its outcome.
struct Unobserved;

impl Extract for Unobserved {
    fn push(&mut self, _: &[u8]) {}

    fn finish(self: Box<Self>) -> Extracted {
        Extracted::default()
    }
}

struct Report {
    state: Mutex<State>,
}

struct State {
    /// `None` once the event has been emitted.
    draft: Option<Draft>,
    upstream: Option<(Extracted, Outcome)>,
    client: Client,
    discarded: bool,
}

enum Client {
    Unwatched,
    Watching,
    Finished(Outcome),
}

struct Draft {
    attempt: Attempt,
    attempt_id: Uuid,
    started: SystemTime,
    status: u16,
    stream: bool,
}

impl Report {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn upstream_finished(&self, extracted: Extracted, outcome: Outcome) {
        let ready = {
            let mut state = self.lock();
            state.upstream = Some((extracted, outcome));
            state.take_ready()
        };
        if let Some((draft, extracted, outcome)) = ready {
            draft.emit(extracted, outcome);
        }
    }

    fn client_finished(&self, outcome: Outcome) {
        let ready = {
            let mut state = self.lock();
            state.client = Client::Finished(outcome);
            state.take_ready()
        };
        if let Some((draft, extracted, outcome)) = ready {
            draft.emit(extracted, outcome);
        }
    }
}

impl State {
    /// The event, once every watched body has finished.
    fn take_ready(&mut self) -> Option<(Draft, Extracted, Outcome)> {
        if matches!(self.client, Client::Watching) || self.upstream.is_none() {
            return None;
        }
        let draft = self.draft.take()?;
        let (extracted, upstream) = self.upstream.take()?;
        let outcome = match (self.discarded, upstream, &self.client) {
            (true, _, _) => Outcome::Incomplete,
            (false, Outcome::Incomplete, Client::Finished(client)) => *client,
            (false, upstream, _) => upstream,
        };
        Some((draft, extracted, outcome))
    }
}

impl Draft {
    fn emit(self, extracted: Extracted, outcome: Outcome) {
        let Self {
            attempt,
            attempt_id,
            started,
            status,
            stream,
        } = self;
        let prices = &attempt.meter.prices;
        // Bedrock responses never name a model, so price the deployment's.
        let priced_model = extracted.model.as_deref().or_else(|| {
            attempt
                .routed
                .as_ref()
                .filter(|_| attempt.provider.dialect() == Dialect::Bedrock)
                .map(|routed| &*routed.deployment_model)
        });
        let priced = extracted
            .usage
            .zip(priced_model)
            .filter(|_| !prices.is_empty())
            .and_then(|(usage, model)| prices.cost(attempt.provider, model, started, &usage));
        let principal = &attempt.principal;
        let event = UsageEvent {
            timestamp: SystemTime::now(),
            request_id: attempt.request_id,
            attempt_id,
            attempt: attempt.number,
            key_id: Arc::from(principal.key_id()),
            organization: principal.organization().map(Arc::from),
            team: principal.team().map(Arc::from),
            tag: attempt.tag,
            route: match attempt.operation {
                Operation::ChatCompletions => "chat_completions",
                Operation::Messages => "messages",
                Operation::Embeddings => "embeddings",
                Operation::Responses => "responses",
            },
            provider: attempt.provider.name(),
            mode: attempt.mode,
            alias: attempt
                .routed
                .as_ref()
                .map(|routed| Arc::clone(&routed.alias)),
            deployment_model: attempt
                .routed
                .as_ref()
                .map(|routed| Arc::clone(&routed.deployment_model)),
            rule: attempt.routed.as_ref().and_then(|routed| routed.rule),
            model: extracted.model,
            status,
            stream,
            outcome,
            usage: extracted.usage,
            cost_usd: priced.map(|priced| format_usd(priced.cost)),
            cost: priced.map(|priced| priced.cost),
            pricing_version: priced.map(|priced| priced.effective_from),
        };
        attempt.meter.sink.emit(&event);
        let cost = priced.map(|priced| priced.cost);
        attempt
            .meter
            .metrics
            .usage(attempt.provider, extracted.usage.as_ref(), cost);
        traces::record_usage(&attempt.span, extracted.usage.as_ref(), cost);
        if let Some(hook) = attempt.hook {
            hook(
                extracted.usage,
                priced.map(|priced| priced.cost),
                status,
                outcome,
            );
        }
    }
}

/// Requests usage on a streaming Chat Completions body (section 6).
///
/// Returns the rewritten body when the request streams and the client did
/// not set `stream_options.include_usage` to `true`; the usage chunk must
/// then be removed from the client's stream. Returns `None` when the body
/// should be sent unchanged: it does not stream, the client already asked
/// for usage, or it is not a JSON object with an object `stream_options`.
pub(super) fn request_stream_usage(body: &[u8]) -> Option<Vec<u8>> {
    let mut value: Value = serde_json::from_slice(body).ok()?;
    let object = value.as_object_mut()?;
    if object.get("stream") != Some(&Value::Bool(true)) {
        return None;
    }
    let options = object
        .entry("stream_options")
        .or_insert_with(|| Value::Object(Map::new()));
    if options.is_null() {
        *options = Value::Object(Map::new());
    }
    let options = options.as_object_mut()?;
    if options.get("include_usage") == Some(&Value::Bool(true)) {
        return None;
    }
    options.insert("include_usage".to_owned(), Value::Bool(true));
    Some(value.to_string().into_bytes())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn requested(body: &Value) -> Option<Value> {
        request_stream_usage(body.to_string().as_bytes())
            .map(|bytes| serde_json::from_slice(&bytes).unwrap())
    }

    #[test]
    fn stream_usage_is_requested_only_when_streaming_without_it() {
        let messages = json!([{"role": "user", "content": "prompt-sentinel"}]);
        assert_eq!(
            requested(&json!({"model": "m", "stream": true, "messages": messages})),
            Some(json!({
                "model": "m", "stream": true, "messages": messages,
                "stream_options": {"include_usage": true},
            }))
        );
        for options in [
            json!(null),
            json!({}),
            json!({"include_usage": false}),
            json!({"include_usage": null}),
            json!({"include_usage": "true"}),
        ] {
            assert_eq!(
                requested(&json!({"stream": true, "stream_options": options})),
                Some(json!({"stream": true, "stream_options": {"include_usage": true}})),
                "{options}"
            );
        }
        assert_eq!(
            requested(&json!({
                "stream": true,
                "stream_options": {"include_obfuscation": false},
            })),
            Some(json!({
                "stream": true,
                "stream_options": {"include_obfuscation": false, "include_usage": true},
            }))
        );

        for unchanged in [
            json!({"stream": true, "stream_options": {"include_usage": true}}),
            json!({"stream": false}),
            json!({"stream": "true"}),
            json!({"messages": []}),
            json!({"stream": true, "stream_options": "options"}),
            json!({"stream": true, "stream_options": []}),
            json!([{"stream": true}]),
        ] {
            assert_eq!(requested(&unchanged), None, "{unchanged}");
        }
        for invalid in [&b"{broken"[..], b"", b"null"] {
            assert_eq!(request_stream_usage(invalid), None);
        }
    }
}
