//! Trace spans of inference requests, recorded with an in-memory exporter
//! (Milestone 10, section 5).

use opentelemetry::{Value as OtelValue, trace::SpanKind};
use opentelemetry_sdk::trace::SpanData;

use super::*;
use crate::{
    access::{
        keys::{VirtualKey, digest},
        policy::{Policy, Rules},
    },
    observability::tracing::testing::Captured,
};

const VIRTUAL_KEY: &str = "placeholder-virtual-key-sentinel";
const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT_ID: &str = "00f067aa0ba902b7";
const UPSTREAM_JSON: &str = concat!(
    r#"{"id":"chatcmpl-test","object":"chat.completion","model":"gpt-test","#,
    r#""choices":[{"index":0,"message":{"role":"assistant","content":"completion-sentinel"},"finish_reason":"stop"}],"#,
    r#""usage":{"prompt_tokens":12,"completion_tokens":5,"prompt_tokens_details":{"cached_tokens":2}}}"#,
);

fn traceparent(sampled: bool) -> String {
    format!("00-{TRACE_ID}-{PARENT_ID}-0{}", u8::from(sampled))
}

/// A gateway with one OpenAI upstream and one virtual key in acme/search.
fn gateway(address: SocketAddr) -> Router {
    let key = VirtualKey {
        id: "search-prod".to_owned(),
        organization: "acme".to_owned(),
        team: "search".to_owned(),
        digest: digest(VIRTUAL_KEY.as_bytes()),
        expires_at: None,
        disabled: false,
        policy: Policy::new((0..3).map(|_| Rules::default()).collect()),
    };
    let meter = log_only_meter();
    let metrics = Arc::clone(&meter.metrics);
    routes::router(
        Readiness::default(),
        4096,
        Some(Inference::new(
            GatewayKeys::new([GATEWAY_KEY]),
            KeyStore::new(vec![key]),
            upstreams(&[(Provider::OpenAi, address)], DEADLINE),
            123,
            AliasTable::new(
                Vec::<(String, crate::routing::plan::AliasSpec)>::new(),
                BreakerSettings {
                    failure_threshold: 5,
                    cooldown: Duration::from_secs(30),
                },
            ),
            3,
            meter,
        )),
        &metrics,
    )
}

fn chat(traceparent: Option<&str>) -> Request {
    let mut request = Request::post(Operation::ChatCompletions.path())
        .header(header::AUTHORIZATION, format!("Bearer {VIRTUAL_KEY}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("tracestate", "vendor=tracestate-sentinel");
    if let Some(traceparent) = traceparent {
        request = request.header("traceparent", traceparent);
    }
    request
        .body(Body::from(
            json!({
                "model": "client-model-sentinel",
                "messages": [{"role": "user", "content": "prompt-sentinel"}],
            })
            .to_string(),
        ))
        .unwrap()
}

/// Sends `request` while the upstream answers once; returns the request
/// id and the upstream request head.
async fn exchange(gateway: &Router, upstream: &TcpListener, request: Request) -> (String, String) {
    let serve = async {
        let (mut stream, head) = accept_request(upstream).await;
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
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{UPSTREAM_JSON}",
            UPSTREAM_JSON.len()
        );
        stream
            .get_mut()
            .write_all(response.as_bytes())
            .await
            .unwrap();
        head
    };
    let send = async {
        let response = gateway.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let id = response.headers()[REQUEST_ID_HEADER]
            .to_str()
            .unwrap()
            .to_owned();
        to_bytes(response.into_body(), 1 << 16).await.unwrap();
        id
    };
    timeout(DEADLINE, async { tokio::join!(send, serve) })
        .await
        .unwrap()
}

fn attribute(span: &SpanData, key: &str) -> Option<OtelValue> {
    span.attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == key)
        .map(|attribute| attribute.value.clone())
}

fn text(span: &SpanData, key: &str) -> Option<String> {
    attribute(span, key).map(|value| value.as_str().into_owned())
}

fn number(span: &SpanData, key: &str) -> Option<i64> {
    match attribute(span, key)? {
        OtelValue::I64(value) => Some(value),
        other => panic!("{key} is {other:?}"),
    }
}

fn named<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    let mut matching = spans.iter().filter(|span| span.name == name);
    let span = matching.next().unwrap_or_else(|| panic!("no {name} span"));
    assert!(matching.next().is_none(), "several {name} spans");
    span
}

#[tokio::test]
async fn spans_follow_traceparent_and_carry_only_safe_attributes() {
    if !is_isolated_child(
        "routes::inference::tests::spans::spans_follow_traceparent_and_carry_only_safe_attributes",
    ) {
        return;
    }
    let captured = Captured::new(1.0);
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway = gateway(upstream.local_addr().unwrap());
    let (request_id, head) = exchange(&gateway, &upstream, chat(Some(&traceparent(true))))
        .with_subscriber(captured.dispatch.clone())
        .await;
    // Trace context is never forwarded to the provider.
    let head = head.to_ascii_lowercase();
    assert!(!head.contains("traceparent"), "{head}");
    assert!(!head.contains("tracestate"), "{head}");

    let spans = captured.spans();
    assert_eq!(spans.len(), 2, "{spans:#?}");
    let request = named(&spans, "narada.request");
    let attempt = named(&spans, "narada.upstream_attempt");

    assert_eq!(
        format!("{:032x}", request.span_context.trace_id()),
        TRACE_ID
    );
    assert_eq!(format!("{:016x}", request.parent_span_id), PARENT_ID);
    assert!(request.parent_span_is_remote);
    assert_eq!(request.span_kind, SpanKind::Server);
    assert_eq!(
        attempt.span_context.trace_id(),
        request.span_context.trace_id()
    );
    assert_eq!(attempt.parent_span_id, request.span_context.span_id());
    assert_eq!(attempt.span_kind, SpanKind::Client);

    for (key, expected) in [
        ("http.request.method", "POST"),
        ("http.route", "/v1/chat/completions"),
        ("narada.request_id", request_id.as_str()),
        ("narada.key_id", "search-prod"),
        ("narada.organization", "acme"),
        ("narada.team", "search"),
    ] {
        assert_eq!(text(request, key).as_deref(), Some(expected), "{key}");
    }
    assert_eq!(number(request, "http.response.status_code"), Some(200));

    for (key, expected) in [
        ("narada.provider", "openai"),
        ("narada.mode", "native"),
        ("narada.result", "2xx"),
    ] {
        assert_eq!(text(attempt, key).as_deref(), Some(expected), "{key}");
    }
    assert!(Uuid::parse_str(&text(attempt, "narada.attempt_id").unwrap()).is_ok());
    for (key, expected) in [
        ("narada.attempt", 1),
        ("http.response.status_code", 200),
        ("narada.input_tokens", 10),
        ("narada.output_tokens", 5),
        ("narada.cache_read_tokens", 2),
        ("narada.cache_write_tokens", 0),
    ] {
        assert_eq!(number(attempt, key), Some(expected), "{key}");
    }
    // Direct attempts have no alias; unpriced attempts have no cost.
    assert_eq!(attribute(attempt, "narada.alias"), None);
    assert_eq!(attribute(attempt, "narada.cost_usd"), None);

    for span in &spans {
        assert!(span.events.is_empty(), "{span:#?}");
        for attribute in &span.attributes {
            let value = attribute.value.as_str();
            for secret in [
                "sentinel",
                "placeholder",
                "Bearer",
                "127.0.0.1",
                "gpt-test",
                "tracestate",
            ] {
                assert!(!value.contains(secret), "{attribute:?}");
            }
        }
        assert!(
            span.attributes
                .iter()
                .all(|attribute| !attribute.key.as_str().starts_with("code.")
                    && !attribute.key.as_str().starts_with("thread.")),
            "{span:#?}"
        );
    }
}

#[tokio::test]
async fn sampling_is_parent_based_with_the_ratio_for_roots() {
    if !is_isolated_child(
        "routes::inference::tests::spans::sampling_is_parent_based_with_the_ratio_for_roots",
    ) {
        return;
    }
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway = gateway(upstream.local_addr().unwrap());
    for (ratio, traceparent, exported) in [
        (0.0, None, 0),
        (1.0, None, 2),
        (0.0, Some(traceparent(true)), 2),
        (1.0, Some(traceparent(false)), 0),
    ] {
        let captured = Captured::new(ratio);
        exchange(&gateway, &upstream, chat(traceparent.as_deref()))
            .with_subscriber(captured.dispatch.clone())
            .await;
        let spans = captured.spans();
        assert_eq!(spans.len(), exported, "{ratio} {traceparent:?}");
        if traceparent.is_none() && exported > 0 {
            // A root trace starts here.
            let request = named(&spans, "narada.request");
            assert_ne!(
                format!("{:032x}", request.span_context.trace_id()),
                TRACE_ID
            );
            assert_eq!(
                request.parent_span_id,
                opentelemetry::trace::SpanId::INVALID
            );
        }
    }
}

#[tokio::test]
async fn without_the_exporter_spans_are_disabled_and_never_logged() {
    if !is_isolated_child(
        "routes::inference::tests::spans::without_the_exporter_spans_are_disabled_and_never_logged",
    ) {
        return;
    }
    let log = LogBuffer::default();
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway = gateway(upstream.local_addr().unwrap());
    let dispatch = crate::telemetry::test_dispatch(log.clone());
    let disabled = tracing::dispatcher::with_default(&dispatch, || {
        crate::observability::tracing::request_span(
            "POST",
            "/v1/chat/completions",
            Uuid::new_v4(),
            &HeaderMap::new(),
        )
        .is_disabled()
    });
    assert!(disabled);
    exchange(&gateway, &upstream, chat(Some(&traceparent(true))))
        .with_subscriber(dispatch)
        .await;
    let text = log.text();
    assert!(text.contains("HTTP request completed"), "{text}");
    for span_field in [
        "narada.request",
        "upstream_attempt",
        "\"spans\"",
        "\"span\"",
    ] {
        assert!(!text.contains(span_field), "{span_field}\n{text}");
    }
}
