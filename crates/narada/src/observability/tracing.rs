//! Opt-in OpenTelemetry trace export over OTLP/HTTP (protobuf).
//!
//! When `telemetry.otlp_endpoint` is set, [`start`] builds a tracer
//! provider with a bounded batch processor and an exporter that sends
//! through Narada's own hyper and rustls transport. The `narada.request`
//! and `narada.upstream_attempt` spans are ordinary `tracing` spans; only
//! the OpenTelemetry layer ([`layer`]) records them, and the log layer
//! ignores spans. Without an endpoint no layer is installed and the spans
//! are disabled.
//!
//! Span attributes are fixed names with values from configuration, fixed
//! sets, ids, counts, and costs: never bodies, prompts, completions, URLs,
//! query strings, header values, keys, or client model strings.

use std::{
    collections::HashMap,
    fmt,
    future::Future,
    pin::Pin,
    sync::{Mutex, PoisonError},
    time::Duration,
};

use anyhow::{Context as _, Result};
use axum::{body::Body, http::HeaderMap};
use http_body_util::{BodyExt, Limited};
use opentelemetry::{propagation::TextMapPropagator, trace::TracerProvider as _};
use opentelemetry_http::{Bytes, HeaderExtractor, HttpClient, HttpError, Request, Response};
use opentelemetry_otlp::{Protocol, SpanExporter, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::{
    Resource,
    propagation::TraceContextPropagator,
    trace::{BatchConfigBuilder, BatchSpanProcessor, Sampler, SdkTracerProvider, Tracer},
};
use tokio::{
    runtime::Handle,
    time::{Instant, timeout_at},
};
use tracing::{Span, Subscriber, field::Empty};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::{Layer, filter, registry::LookupSpan};
use uuid::Uuid;

use super::metrics::AttemptResult;
use crate::{
    access::principal::Principal,
    config::TelemetryConfig,
    metering::{
        Usage,
        pricing::{Picodollars, format_usd},
    },
    providers::capabilities::Provider,
    transport::{Transport, TransportSettings},
};

/// Spans waiting for export; later spans are dropped while it is full.
const MAX_QUEUE_SIZE: usize = 2048;
/// Spans per export request.
const MAX_EXPORT_BATCH_SIZE: usize = 512;
const SCHEDULED_DELAY: Duration = Duration::from_secs(5);
/// The bound of one export request, including its response body.
const EXPORT_TIMEOUT: Duration = Duration::from_secs(10);
/// The largest collector response body read.
const MAX_RESPONSE_BYTES: usize = 64 * 1024;
/// Minimum time between export failure warnings.
const WARNING_INTERVAL: Duration = Duration::from_secs(60);

/// The span names; the OpenTelemetry layer records only these.
pub(crate) const REQUEST_SPAN: &str = "narada.request";
pub(crate) const ATTEMPT_SPAN: &str = "narada.upstream_attempt";

/// A running trace export pipeline.
pub(crate) struct Tracing {
    provider: SdkTracerProvider,
}

impl Tracing {
    /// The tracer for the OpenTelemetry layer.
    pub(crate) fn tracer(&self) -> Tracer {
        self.provider.tracer("narada")
    }

    /// Exports the queued spans and stops the pipeline by `deadline`.
    pub(crate) async fn shutdown(self, deadline: Instant) {
        let provider = self.provider;
        let remaining = deadline.saturating_duration_since(Instant::now());
        // Shutdown blocks until the batch thread has exported.
        let flushed =
            tokio::task::spawn_blocking(move || provider.shutdown_with_timeout(remaining));
        match timeout_at(deadline, flushed).await {
            Ok(Ok(Ok(()))) => tracing::info!("Traces flushed"),
            Ok(Ok(Err(_)) | Err(_)) => tracing::warn!("Trace flush failed"),
            Err(_) => tracing::warn!("Trace flush deadline reached"),
        }
    }
}

/// Starts trace export when `config` sets an endpoint. Exports run on
/// `runtime`.
///
/// # Errors
/// Returns an error if the exporter cannot be built. Messages never hold
/// the endpoint or headers.
pub(crate) fn start(config: &TelemetryConfig, runtime: Handle) -> Result<Option<Tracing>> {
    let Some(endpoint) = config.otlp_endpoint() else {
        return Ok(None);
    };
    let transport = Transport::new(&TransportSettings {
        connect_timeout: EXPORT_TIMEOUT,
        response_header_timeout: EXPORT_TIMEOUT,
        pool_idle_timeout: Duration::from_secs(90),
        pool_max_idle_per_host: 2,
    })
    .context("cannot initialize the trace export transport")?;
    let client = ExportClient {
        transport,
        runtime,
        warned: Mutex::new(None),
    };
    let headers: HashMap<_, _> = config.otlp_headers().into_iter().collect();
    let exporter = SpanExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary)
        .with_endpoint(endpoint)
        .with_timeout(EXPORT_TIMEOUT)
        .with_headers(headers)
        .with_http_client(client)
        .build()
        .ok()
        .context("cannot configure trace export from telemetry.otlp_endpoint")?;
    let processor = BatchSpanProcessor::builder(exporter)
        .with_batch_config(
            BatchConfigBuilder::default()
                .with_max_queue_size(MAX_QUEUE_SIZE)
                .with_max_export_batch_size(MAX_EXPORT_BATCH_SIZE)
                .with_scheduled_delay(SCHEDULED_DELAY)
                .build(),
        )
        .build();
    let provider = SdkTracerProvider::builder()
        .with_span_processor(processor)
        .with_sampler(sampler(config.sample_ratio()))
        .with_resource(resource(config.service_name()))
        .build();
    Ok(Some(Tracing { provider }))
}

/// Parent-based sampling: a remote or local parent decides; roots are
/// sampled with probability `ratio`.
pub(crate) fn sampler(ratio: f64) -> Sampler {
    Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(ratio)))
}

pub(crate) fn resource(service_name: &str) -> Resource {
    Resource::builder_empty()
        .with_service_name(service_name.to_owned())
        .build()
}

/// The OpenTelemetry layer, recording only Narada's spans and no events
/// (events are logs, which are not exported).
pub(crate) fn layer<S>(tracer: Tracer) -> impl Layer<S>
where
    S: Subscriber + for<'span> LookupSpan<'span>,
{
    tracing_opentelemetry::layer()
        .with_tracer(tracer)
        .with_location(false)
        .with_threads(false)
        .with_level(false)
        .with_target(false)
        .with_tracked_inactivity(false)
        .with_filter(filter::filter_fn(|metadata| {
            metadata.is_span() && matches!(metadata.name(), REQUEST_SPAN | ATTEMPT_SPAN)
        }))
}

/// Starts the server span of an inference request, parented by an
/// incoming W3C `traceparent`. The header itself is never forwarded:
/// providers receive only allowlisted headers.
pub(crate) fn request_span(
    method: &'static str,
    route: &str,
    request_id: Uuid,
    headers: &HeaderMap,
) -> Span {
    let span = tracing::info_span!(
        target: "narada::trace",
        "narada.request",
        otel.kind = "server",
        http.request.method = method,
        http.route = route,
        http.response.status_code = Empty,
        narada.request_id = %request_id,
        narada.key_id = Empty,
        narada.organization = Empty,
        narada.team = Empty,
    );
    if !span.is_disabled() {
        let mut parent_headers = HeaderMap::new();
        if let Some(value) = headers.get("traceparent") {
            parent_headers.insert("traceparent", value.clone());
        }
        let parent = TraceContextPropagator::new().extract(&HeaderExtractor(&parent_headers));
        // Fails only without the OpenTelemetry layer.
        let _ = span.set_parent(parent);
    }
    span
}

/// Records the response status and the authenticated principal.
pub(crate) fn record_response(span: &Span, status: u16, principal: Option<&Principal>) {
    span.record("http.response.status_code", i64::from(status));
    if let Some(principal) = principal {
        span.record("narada.key_id", principal.key_id());
        if let Some(organization) = principal.organization() {
            span.record("narada.organization", organization);
        }
        if let Some(team) = principal.team() {
            span.record("narada.team", team);
        }
    }
}

/// The configured names of a routed attempt.
pub(crate) struct Routed<'a> {
    pub(crate) alias: &'a str,
    pub(crate) deployment_model: &'a str,
}

/// Starts the span of one upstream attempt, a child of the current
/// request span.
pub(crate) fn attempt_span(
    attempt_id: Uuid,
    number: u32,
    provider: Provider,
    mode: &'static str,
    routed: Option<Routed<'_>>,
) -> Span {
    tracing::info_span!(
        target: "narada::trace",
        "narada.upstream_attempt",
        otel.kind = "client",
        narada.attempt_id = %attempt_id,
        narada.attempt = i64::from(number),
        narada.provider = provider.name(),
        narada.mode = mode,
        narada.alias = routed.as_ref().map(|routed| routed.alias),
        narada.deployment_model = routed.as_ref().map(|routed| routed.deployment_model),
        http.response.status_code = Empty,
        narada.result = Empty,
        narada.input_tokens = Empty,
        narada.output_tokens = Empty,
        narada.cache_read_tokens = Empty,
        narada.cache_write_tokens = Empty,
        narada.cost_usd = Empty,
    )
}

/// Records how an attempt ended, as far as its response headers.
pub(crate) fn record_attempt(span: &Span, result: AttemptResult) {
    if let AttemptResult::Status(status) = result {
        span.record("http.response.status_code", i64::from(status));
    }
    span.record("narada.result", result.as_str());
}

/// Records an attempt's metered usage and cost.
pub(crate) fn record_usage(span: &Span, usage: Option<&Usage>, cost: Option<Picodollars>) {
    // The OpenTelemetry layer records integers as `i64`.
    let tokens = |count: u64| i64::try_from(count).unwrap_or(i64::MAX);
    if let Some(usage) = usage {
        span.record("narada.input_tokens", tokens(usage.input_tokens));
        span.record("narada.output_tokens", tokens(usage.output_tokens));
        span.record("narada.cache_read_tokens", tokens(usage.cache_read_tokens));
        span.record(
            "narada.cache_write_tokens",
            tokens(usage.cache_write_tokens),
        );
    }
    if let Some(cost) = cost {
        span.record("narada.cost_usd", format_usd(cost).as_str());
    }
}

/// Sends export requests through Narada's transport on the server runtime.
/// The SDK's batch processor runs on its own thread, so each request is
/// spawned onto the runtime and awaited from there.
struct ExportClient {
    transport: Transport,
    runtime: Handle,
    warned: Mutex<Option<std::time::Instant>>,
}

impl fmt::Debug for ExportClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ExportClient")
            .finish_non_exhaustive()
    }
}

/// Why an export request failed. Never holds the endpoint or headers.
#[derive(Debug, thiserror::Error)]
enum ExportError {
    #[error("trace export failed")]
    Failed,
    #[error("trace export timed out")]
    Timeout,
}

impl ExportClient {
    /// Warns at most once per [`WARNING_INTERVAL`], with only fixed fields.
    fn warn(&self, error: &'static str, status: Option<u16>) {
        let mut warned = self.warned.lock().unwrap_or_else(PoisonError::into_inner);
        let now = std::time::Instant::now();
        if warned.is_some_and(|last| now.duration_since(last) < WARNING_INTERVAL) {
            return;
        }
        *warned = Some(now);
        tracing::warn!(error, status, "Trace export failed");
    }

    async fn send(&self, request: Request<Bytes>) -> Result<Response<Bytes>, HttpError> {
        let transport = self.transport.clone();
        let request = request.map(Body::from);
        let exchange = self.runtime.spawn(async move {
            let deadline = Instant::now() + EXPORT_TIMEOUT;
            let exchange = async {
                let response = transport.send(request).await.map_err(|error| match error {
                    crate::transport::TransportError::Timeout => ExportError::Timeout,
                    _ => ExportError::Failed,
                })?;
                let (parts, body) = response.into_parts();
                let body = Limited::new(body, MAX_RESPONSE_BYTES)
                    .collect()
                    .await
                    .map_err(|_| ExportError::Failed)?
                    .to_bytes();
                Ok::<_, ExportError>(Response::from_parts(parts, body))
            };
            timeout_at(deadline, exchange)
                .await
                .unwrap_or(Err(ExportError::Timeout))
        });
        let result = exchange.await.unwrap_or(Err(ExportError::Failed));
        match &result {
            Ok(response) if !response.status().is_success() => {
                self.warn("status", Some(response.status().as_u16()));
            }
            Ok(_) => {}
            Err(ExportError::Timeout) => self.warn("timeout", None),
            Err(ExportError::Failed) => self.warn("transport", None),
        }
        result.map_err(HttpError::from)
    }
}

impl HttpClient for ExportClient {
    fn send_bytes<'client, 'future>(
        &'client self,
        request: Request<Bytes>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<Bytes>, HttpError>> + Send + 'future>>
    where
        'client: 'future,
        Self: 'future,
    {
        Box::pin(self.send(request))
    }
}

#[cfg(test)]
pub(crate) mod testing {
    //! An in-memory exporter installed as a scoped subscriber.

    use opentelemetry_sdk::trace::{InMemorySpanExporter, SpanData};
    use tracing_subscriber::layer::SubscriberExt;

    use super::*;

    pub(crate) struct Captured {
        pub(crate) provider: SdkTracerProvider,
        pub(crate) exporter: InMemorySpanExporter,
        pub(crate) dispatch: tracing::Dispatch,
    }

    impl Captured {
        /// Records Narada's spans as production does, sampled at `ratio`.
        pub(crate) fn new(ratio: f64) -> Self {
            let exporter = InMemorySpanExporter::default();
            let provider = SdkTracerProvider::builder()
                .with_simple_exporter(exporter.clone())
                .with_sampler(sampler(ratio))
                .with_resource(resource("narada-test"))
                .build();
            let subscriber = tracing_subscriber::registry().with(layer(provider.tracer("narada")));
            Self {
                provider,
                exporter,
                dispatch: tracing::Dispatch::new(subscriber),
            }
        }

        pub(crate) fn spans(&self) -> Vec<SpanData> {
            let _ = self.provider.force_flush();
            self.exporter.get_finished_spans().unwrap_or_default()
        }
    }
}

#[cfg(test)]
mod tests {
    use opentelemetry::trace::Tracer as _;
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    use super::*;

    #[test]
    fn nothing_starts_without_an_endpoint() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        assert!(
            start(&TelemetryConfig::default(), runtime.handle().clone())
                .unwrap()
                .is_none()
        );
    }

    /// Accepts one export and answers `status`; returns its head and body
    /// length.
    async fn collect(listener: &TcpListener, status: &str) -> (String, usize) {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let mut head = String::new();
        loop {
            let mut line = String::new();
            assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
            head.push_str(&line);
            if line == "\r\n" {
                break;
            }
        }
        let length: usize = head
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .map(|value| value.trim().parse().unwrap())
            })
            .unwrap();
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        let response = format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\n\r\n");
        stream
            .get_mut()
            .write_all(response.as_bytes())
            .await
            .unwrap();
        (head, length)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn spans_are_exported_over_otlp_http_and_flushed_at_shutdown() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1/traces", listener.local_addr().unwrap());
        for status in ["200 OK", "500 Internal Server Error"] {
            let tracing = start(
                &TelemetryConfig::exporting(&endpoint, "x-collector-token=token-value"),
                Handle::current(),
            )
            .unwrap()
            .unwrap();
            tracing
                .provider
                .tracer("narada-test")
                .in_span("narada.request", |_| {});
            // Shutdown exports the queued span; a failed export is only
            // logged.
            let deadline = Instant::now() + Duration::from_secs(10);
            let ((head, length), ()) =
                tokio::join!(collect(&listener, status), tracing.shutdown(deadline));
            let head = head.to_ascii_lowercase();
            assert!(head.starts_with("post /v1/traces http/1.1\r\n"), "{head}");
            assert!(
                head.contains("content-type: application/x-protobuf\r\n"),
                "{head}"
            );
            assert!(
                head.contains("x-collector-token: token-value\r\n"),
                "{head}"
            );
            assert!(!head.contains("traceparent"), "{head}");
            assert!(length > 0);
            assert!(Instant::now() < deadline);
        }
    }
}
