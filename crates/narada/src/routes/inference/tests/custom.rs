//! Custom providers (Milestone 12): native passthrough in both dialects with
//! the provider's auth and static headers, translation to an Anthropic
//! dialect provider, pricing and metering under the custom name, and logs
//! without credentials or header values.

use axum::http::{HeaderName, HeaderValue};

use super::*;
use crate::{
    metering::pricing::{Price, PriceEntry},
    observability::metrics::value,
    providers::{Auth, Endpoint, registry::Registry},
    routing::plan::DeploymentSpec,
};

const ALIAS: &str = "fast";
const CUSTOM_KEY: &str = "placeholder-custom-key-sentinel";
const HEADER_VALUE: &str = "static-header-sentinel";
const UPSTREAM_MODEL: &str = "compatible-model";

fn registry() -> Registry {
    Registry::with_custom([("groq", Dialect::OpenAi), ("relay", Dialect::Anthropic)])
}

fn groq() -> Provider {
    registry().get("groq").unwrap()
}

fn relay() -> Provider {
    registry().get("relay").unwrap()
}

fn static_headers() -> Vec<(HeaderName, HeaderValue)> {
    vec![
        (
            HeaderName::from_static("x-team"),
            HeaderValue::from_static(HEADER_VALUE),
        ),
        // Replaces the client's value of a forwarded header.
        (
            HeaderName::from_static("idempotency-key"),
            HeaderValue::from_static("static-idempotency"),
        ),
    ]
}

/// The adapter and transport of a custom provider at `address`.
fn upstream(
    provider: Provider,
    address: SocketAddr,
    auth: Auth,
    headers: &[(HeaderName, HeaderValue)],
) -> (Adapter, Transport) {
    let base_url = match provider.dialect() {
        Dialect::OpenAi => format!("http://{address}/v1"),
        Dialect::Anthropic | Dialect::Gemini | Dialect::Bedrock => format!("http://{address}"),
    };
    let adapter = Adapter::new(&Endpoint {
        provider,
        base_url: &base_url,
        auth,
        api_key: (auth != Auth::None && auth != Auth::AwsSigV4).then_some(CUSTOM_KEY),
        aws_credentials: None,
        headers,
    })
    .unwrap();
    let transport = Transport::new(&TransportSettings {
        connect_timeout: DEADLINE,
        response_header_timeout: DEADLINE,
        pool_idle_timeout: DEADLINE,
        pool_max_idle_per_host: 0,
    })
    .unwrap();
    (adapter, transport)
}

/// A gateway with only `upstream` and the alias `fast` routed to it.
fn gateway(upstream: (Adapter, Transport), meter: Arc<Meter>) -> Router {
    let provider = upstream.0.provider();
    let aliases = AliasTable::new(
        vec![(
            ALIAS.to_owned(),
            vec![DeploymentSpec {
                provider,
                model: UPSTREAM_MODEL.to_owned(),
                priority: 0,
                weight: 1,
                tags: Vec::new(),
            }],
        )],
        BreakerSettings {
            failure_threshold: 5,
            cooldown: Duration::from_secs(30),
        },
    );
    let metrics = Arc::clone(&meter.metrics);
    routes::router(
        Readiness::default(),
        4096,
        Some(Inference::new(
            GatewayKeys::new([GATEWAY_KEY]),
            KeyStore::default(),
            vec![upstream],
            123,
            aliases,
            2,
            meter,
        )),
        &metrics,
    )
}

/// Accepts one request and answers it with `status` and the JSON `body`,
/// with the upstream request ID header `id_header`.
async fn respond(
    upstream: &TcpListener,
    id_header: &str,
    status: u16,
    body: &str,
) -> (String, HeaderMap, Value) {
    let (mut stream, head) = accept_request(upstream).await;
    let headers = parse_headers(&head);
    let upload = read_upload(&mut stream, &headers).await;
    stream
        .get_mut()
        .write_all(
            format!(
                "HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\n{id_header}: upstream-id\r\n\
                 Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let request_line = head.lines().next().unwrap().to_owned();
    (
        request_line,
        headers,
        serde_json::from_slice(&upload).unwrap(),
    )
}

fn alias_chat(stream: bool) -> Value {
    json!({
        "model": ALIAS,
        "messages": [{"role": "user", "content": "prompt-sentinel"}],
        "stream": stream,
    })
}

fn alias_messages() -> Value {
    json!({
        "model": ALIAS,
        "max_tokens": 16,
        "messages": [{"role": "user", "content": "prompt-sentinel"}],
    })
}

const OPENAI_JSON: &str = concat!(
    r#"{"id":"chatcmpl-test","object":"chat.completion","model":"compatible-model","#,
    r#""choices":[{"index":0,"message":{"role":"assistant","content":"completion-sentinel"},"finish_reason":"stop"}],"#,
    r#""usage":{"prompt_tokens":12,"completion_tokens":5,"total_tokens":17}}"#,
);

const ANTHROPIC_JSON: &str = concat!(
    r#"{"type":"message","id":"msg_test","role":"assistant","model":"compatible-model","#,
    r#""content":[{"type":"text","text":"completion-sentinel"}],"stop_reason":"end_turn","#,
    r#""usage":{"input_tokens":3,"output_tokens":7}}"#,
);

#[tokio::test]
async fn openai_dialect_passes_through_with_its_auth_and_static_headers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let gateway = gateway(
        upstream(groq(), address, Auth::ApiKey, &static_headers()),
        log_only_meter(),
    );
    let request = authorized_request(Provider::OpenAi, "?private=1", true)
        .header("idempotency-key", "client-idempotency")
        .header("openai-beta", "client-beta")
        .header("cookie", "dropped")
        .body(Body::from(alias_chat(false).to_string()))
        .unwrap();
    let (response, (request_line, headers, upload)) = timeout(DEADLINE, async {
        tokio::join!(
            gateway.oneshot(request),
            respond(&listener, "x-request-id", 200, OPENAI_JSON)
        )
    })
    .await
    .unwrap();
    let response = response.unwrap();

    assert_eq!(request_line, "POST /v1/chat/completions HTTP/1.1");
    assert_eq!(headers[header::HOST], address.to_string());
    assert!(headers.get_all("x-api-key").iter().eq([CUSTOM_KEY]));
    assert!(!headers.contains_key(header::AUTHORIZATION));
    assert_eq!(headers["x-team"], HEADER_VALUE);
    assert!(
        headers
            .get_all("idempotency-key")
            .iter()
            .eq(["static-idempotency"])
    );
    assert_eq!(headers["openai-beta"], "client-beta");
    assert!(!headers.contains_key("cookie"));
    assert_eq!(
        headers[REQUEST_ID_HEADER],
        response.headers()[REQUEST_ID_HEADER]
    );
    assert_eq!(upload["model"], UPSTREAM_MODEL);
    assert_eq!(upload["messages"], alias_chat(false)["messages"]);

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-upstream-request-id"], "upstream-id");
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(body, OPENAI_JSON.as_bytes());
}

#[tokio::test]
async fn openai_dialect_streams_request_usage_like_openai() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway = gateway(
        upstream(groq(), listener.local_addr().unwrap(), Auth::Bearer, &[]),
        log_only_meter(),
    );
    let request = request(Provider::OpenAi, alias_chat(true).to_string());
    let (response, (_, headers, upload)) = timeout(DEADLINE, async {
        tokio::join!(
            gateway.oneshot(request),
            respond(&listener, "x-request-id", 400, "{}")
        )
    })
    .await
    .unwrap();
    assert_eq!(response.unwrap().status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        headers[header::AUTHORIZATION],
        format!("Bearer {CUSTOM_KEY}")
    );
    assert!(!headers.contains_key("x-team"));
    assert_eq!(upload["stream_options"]["include_usage"], true);
}

#[tokio::test]
async fn anthropic_dialect_passes_messages_through_with_bearer_auth() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway = gateway(
        upstream(
            relay(),
            listener.local_addr().unwrap(),
            Auth::Bearer,
            &static_headers(),
        ),
        log_only_meter(),
    );
    let request = authorized_request(Provider::Anthropic, "", false)
        .header("anthropic-version", "2023-06-01")
        .header("anthropic-beta", "client-beta")
        .body(Body::from(alias_messages().to_string()))
        .unwrap();
    let (response, (request_line, headers, upload)) = timeout(DEADLINE, async {
        tokio::join!(
            gateway.oneshot(request),
            respond(&listener, "request-id", 200, ANTHROPIC_JSON)
        )
    })
    .await
    .unwrap();
    let response = response.unwrap();
    assert_eq!(request_line, "POST /v1/messages HTTP/1.1");
    assert_eq!(
        headers[header::AUTHORIZATION],
        format!("Bearer {CUSTOM_KEY}")
    );
    assert!(!headers.contains_key("x-api-key"));
    assert_eq!(headers["x-team"], HEADER_VALUE);
    assert_eq!(headers["anthropic-version"], "2023-06-01");
    assert_eq!(headers["anthropic-beta"], "client-beta");
    assert_eq!(upload["model"], UPSTREAM_MODEL);
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-upstream-request-id"], "upstream-id");
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(body, ANTHROPIC_JSON.as_bytes());
}

#[tokio::test]
async fn chat_requests_translate_for_an_anthropic_dialect_provider_without_auth() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway = gateway(
        upstream(
            relay(),
            listener.local_addr().unwrap(),
            Auth::None,
            &static_headers(),
        ),
        log_only_meter(),
    );
    let request = request(Provider::OpenAi, alias_chat(false).to_string());
    let (response, (request_line, headers, upload)) = timeout(DEADLINE, async {
        tokio::join!(
            gateway.oneshot(request),
            respond(&listener, "request-id", 200, ANTHROPIC_JSON)
        )
    })
    .await
    .unwrap();
    assert_eq!(request_line, "POST /v1/messages HTTP/1.1");
    assert!(!headers.contains_key(header::AUTHORIZATION));
    assert!(!headers.contains_key("x-api-key"));
    assert_eq!(headers["x-team"], HEADER_VALUE);
    assert_eq!(headers["anthropic-version"], "2023-06-01");
    assert_eq!(upload["model"], UPSTREAM_MODEL);
    assert_eq!(upload["max_tokens"], 123);
    assert_eq!(
        upload["messages"],
        json!([{"role": "user", "content": [{"type": "text", "text": "prompt-sentinel"}]}])
    );
    let response = response.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_response(response).await;
    assert_eq!(body["object"], "chat.completion");
    assert_eq!(body["model"], ALIAS);
    assert_eq!(
        body["choices"][0]["message"]["content"],
        "completion-sentinel"
    );
}

#[tokio::test]
async fn custom_providers_serve_only_aliases_of_their_dialect() {
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_gateway = gateway(
        upstream(
            relay(),
            relay_listener.local_addr().unwrap(),
            Auth::Bearer,
            &[],
        ),
        log_only_meter(),
    );
    // Embeddings cannot reach an Anthropic-dialect deployment, so without an
    // OpenAI-dialect provider it is not mounted.
    let response = relay_gateway
        .oneshot(
            Request::post(Operation::Embeddings.path())
                .header(header::AUTHORIZATION, format!("Bearer {GATEWAY_KEY}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({"model": ALIAS, "input": "hello"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_error(response, Provider::OpenAi, GatewayError::NotFound).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway = gateway(
        upstream(groq(), listener.local_addr().unwrap(), Auth::Bearer, &[]),
        log_only_meter(),
    );
    // A model that is not an alias never reaches a custom provider.
    let mut direct = alias_chat(false);
    direct["model"] = json!(UPSTREAM_MODEL);
    let response = gateway
        .oneshot(request(Provider::OpenAi, direct.to_string()))
        .await
        .unwrap();
    // As without any OpenAI provider: the model is not supported.
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        json_response(response).await["error"]["code"],
        "model_not_supported"
    );
    let listener = listener.into_std().unwrap();
    listener.set_nonblocking(true).unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn usage_is_priced_and_counted_under_the_custom_provider_name() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = groq();
    let metrics = Arc::new(Metrics::new(registry().iter()));
    let prices = PriceTable::new(vec![PriceEntry {
        provider,
        pattern: "compatible-*".to_owned(),
        effective_from: std::time::UNIX_EPOCH,
        price: Price {
            input: 1_000_000,
            output: 2_000_000,
            cache_read: 0,
            cache_write: 0,
        },
    }]);
    let meter = Arc::new(Meter {
        prices: Arc::new(prices),
        sink: UsageSink::log_only(),
        metrics: Arc::clone(&metrics),
    });
    let gateway = gateway(
        upstream(provider, listener.local_addr().unwrap(), Auth::Bearer, &[]),
        meter,
    );
    let log = LogBuffer::default();
    let response = timeout(
        DEADLINE,
        async {
            let (response, _) = tokio::join!(
                gateway.oneshot(request(Provider::OpenAi, alias_chat(false).to_string())),
                respond(&listener, "x-request-id", 200, OPENAI_JSON)
            );
            let response = response.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            to_bytes(response.into_body(), usize::MAX).await.unwrap()
        }
        .with_subscriber(log.subscriber()),
    )
    .await
    .unwrap();
    assert_eq!(response, OPENAI_JSON.as_bytes());

    let text = metrics.render(|_| 0);
    for (series, expected) in [
        (
            r#"narada_upstream_attempts_total{provider="groq",mode="native",result="2xx"}"#,
            "1",
        ),
        (r#"narada_tokens_total{provider="groq",kind="input"}"#, "12"),
        (r#"narada_tokens_total{provider="groq",kind="output"}"#, "5"),
        // 12 × 1 µUSD + 5 × 2 µUSD.
        (r#"narada_cost_usd_total{provider="groq"}"#, "0.000022"),
        (r#"narada_cost_usd_total{provider="openai"}"#, "0.0"),
        (r#"narada_circuit_breakers_open{provider="relay"}"#, "0"),
    ] {
        assert_eq!(value(&text, series).as_deref(), Some(expected), "{series}");
    }
}

#[tokio::test]
async fn logs_hold_neither_the_credential_nor_static_header_values() {
    if !is_isolated_child(
        "routes::inference::tests::custom::logs_hold_neither_the_credential_nor_static_header_values",
    ) {
        return;
    }
    let log = LogBuffer::default();
    timeout(
        DEADLINE,
        async {
            for (provider, auth) in [(groq(), Auth::ApiKey), (relay(), Auth::Bearer)] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let gateway = gateway(
                    upstream(
                        provider,
                        listener.local_addr().unwrap(),
                        auth,
                        &static_headers(),
                    ),
                    log_only_meter(),
                );
                let (response, _) = tokio::join!(
                    gateway.oneshot(request(Provider::OpenAi, alias_chat(false).to_string())),
                    async {
                        match provider.dialect() {
                            Dialect::OpenAi => {
                                respond(&listener, "x-request-id", 200, OPENAI_JSON).await
                            }
                            Dialect::Anthropic => {
                                respond(&listener, "request-id", 200, ANTHROPIC_JSON).await
                            }
                            Dialect::Gemini | Dialect::Bedrock => unreachable!(),
                        }
                    }
                );
                assert_eq!(response.unwrap().status(), StatusCode::OK);
            }
        }
        .with_subscriber(log.subscriber()),
    )
    .await
    .unwrap();
    let text = log.text();
    // The usage events name the custom providers.
    assert!(text.contains(r#""provider":"groq""#), "{text}");
    assert!(text.contains(r#""provider":"relay""#), "{text}");
    for secret in [CUSTOM_KEY, HEADER_VALUE, "static-idempotency", "sentinel"] {
        assert!(!text.contains(secret), "{secret} in {text}");
    }
}

#[tokio::test]
async fn swappable_catalog_mounts_messages_for_custom_anthropic_provider() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let meter = log_only_meter();
    let breakers = BreakerSettings {
        failure_threshold: 5,
        cooldown: Duration::from_secs(30),
    };
    let empty = Snapshot::from_parts(
        crate::catalog::Catalog::default(),
        KeyStore::default(),
        AliasTable::new(Vec::<(String, Vec<DeploymentSpec>)>::new(), breakers),
        PriceTable::default(),
        Arc::new(Limiter::new(Vec::new())),
    );
    let live = Live::swappable(empty);
    let inference = Inference::from_live(
        GatewayKeys::new([GATEWAY_KEY]),
        vec![upstream(relay(), address, Auth::Bearer, &[])],
        live.clone(),
        meter.sink.clone(),
        InferenceSettings {
            default_max_tokens: 123,
            max_attempts: 2,
            default_output_tokens: DEFAULT_OUTPUT_TOKENS,
        },
        Arc::clone(&meter.metrics),
    );
    let gateway = routes::router(Readiness::default(), 4096, Some(inference), &meter.metrics);

    // Before any alias exists, /v1/messages is mounted (400 model_not_supported,
    // not 404 not_found).
    let response = gateway
        .clone()
        .oneshot(
            authorized_request(Provider::Anthropic, "", false)
                .body(Body::from(alias_messages().to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_error(response, Provider::Anthropic, GatewayError::ModelNotOnRoute).await;

    // Swapping in an alias for the custom Anthropic provider routes through /v1/messages.
    let updated = Snapshot::from_parts(
        crate::catalog::Catalog::default(),
        KeyStore::default(),
        AliasTable::new(
            vec![(
                ALIAS.to_owned(),
                vec![DeploymentSpec {
                    provider: relay(),
                    model: UPSTREAM_MODEL.to_owned(),
                    priority: 0,
                    weight: 1,
                    tags: Vec::new(),
                }],
            )],
            breakers,
        ),
        PriceTable::default(),
        Arc::new(Limiter::new(Vec::new())),
    );
    live.swap(Arc::new(updated));

    let request = authorized_request(Provider::Anthropic, "", false)
        .header("anthropic-version", "2023-06-01")
        .body(Body::from(alias_messages().to_string()))
        .unwrap();
    let (response, (request_line, _headers, upload)) = timeout(DEADLINE, async {
        tokio::join!(
            gateway.oneshot(request),
            respond(&listener, "request-id", 200, ANTHROPIC_JSON)
        )
    })
    .await
    .unwrap();
    let response = response.unwrap();
    assert_eq!(request_line, "POST /v1/messages HTTP/1.1");
    assert_eq!(upload["model"], UPSTREAM_MODEL);
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(body, ANTHROPIC_JSON.as_bytes());
}
