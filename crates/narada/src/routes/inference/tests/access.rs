use std::time::SystemTime;

use super::*;
use crate::{
    access::{
        keys::{VirtualKey, digest, to_hex},
        policy::{ModelPattern, Policy, Rules},
    },
    routing::plan::DeploymentSpec,
};

const OPEN_KEY: &str = "placeholder-virtual-key-open";
const ROUTE_KEY: &str = "placeholder-virtual-key-route";
const CHAT_ONLY_KEY: &str = "placeholder-virtual-key-chat-only";
const ORG_MODELS_KEY: &str = "placeholder-virtual-key-org-models";
const TEAM_MODELS_KEY: &str = "placeholder-virtual-key-team-models";
const KEY_MODELS_KEY: &str = "placeholder-virtual-key-key-models";
const EXPIRING_KEY: &str = "placeholder-virtual-key-expiring";
const DISABLED_KEY: &str = "placeholder-virtual-key-disabled";
const UNKNOWN_KEY: &str = "placeholder-virtual-key-unknown";
const ALLOWED_MODEL: &str = "allowed-model";
const DENIED_MODEL: &str = "denied-model-sentinel";
const ALIAS: &str = "fast";
const EXPIRY_SECONDS: u64 = 1_000;

fn at(seconds: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(seconds)
}

fn before_expiry() -> SystemTime {
    at(EXPIRY_SECONDS) - Duration::from_nanos(1)
}

fn at_expiry() -> SystemTime {
    at(EXPIRY_SECONDS)
}

fn after_expiry() -> SystemTime {
    at(EXPIRY_SECONDS + 1)
}

fn rules(routes: Option<&[Operation]>, models: Option<&[&str]>) -> Rules {
    Rules {
        routes: routes.map(<[Operation]>::to_vec),
        models: models.map(|models| {
            models
                .iter()
                .map(|model| ModelPattern::parse(model).unwrap())
                .collect()
        }),
    }
}

fn unrestricted() -> Rules {
    Rules::default()
}

/// A key in `organization`/`team` whose policy levels are organization,
/// team, and key, in that order.
fn key(id: &str, organization: &str, team: &str, token: &str, levels: [Rules; 3]) -> VirtualKey {
    VirtualKey {
        id: id.to_owned(),
        organization: organization.to_owned(),
        team: team.to_owned(),
        digest: digest(token.as_bytes()),
        expires_at: None,
        disabled: false,
        policy: Policy::new(levels.into()),
    }
}

/// Keys with every kind of restriction; model restrictions make every
/// route buffer.
fn tenancy() -> Vec<VirtualKey> {
    let allowed: &[&str] = &["allowed-model*"];
    let mut expiring = key(
        "expiring",
        "acme",
        "search",
        EXPIRING_KEY,
        [unrestricted(), unrestricted(), unrestricted()],
    );
    expiring.expires_at = Some(at(EXPIRY_SECONDS));
    let mut disabled = key(
        "disabled",
        "acme",
        "search",
        DISABLED_KEY,
        [unrestricted(), unrestricted(), unrestricted()],
    );
    disabled.disabled = true;
    vec![
        key(
            "open",
            "acme",
            "search",
            OPEN_KEY,
            [unrestricted(), unrestricted(), unrestricted()],
        ),
        key(
            "messages-only",
            "acme",
            "messages-team",
            ROUTE_KEY,
            [
                unrestricted(),
                rules(Some(&[Operation::Messages]), None),
                unrestricted(),
            ],
        ),
        key(
            "chat-only",
            "chat-org",
            "chat-team",
            CHAT_ONLY_KEY,
            [
                rules(Some(&[Operation::ChatCompletions]), None),
                unrestricted(),
                unrestricted(),
            ],
        ),
        key(
            "org-models",
            "restricted-org",
            "any-team",
            ORG_MODELS_KEY,
            [rules(None, Some(allowed)), unrestricted(), unrestricted()],
        ),
        key(
            "team-models",
            "acme",
            "restricted-team",
            TEAM_MODELS_KEY,
            [
                unrestricted(),
                rules(None, Some(&[ALIAS, "anthropic/*", "allowed-model*"])),
                unrestricted(),
            ],
        ),
        key(
            "key-models",
            "acme",
            "search",
            KEY_MODELS_KEY,
            [unrestricted(), unrestricted(), rules(None, Some(allowed))],
        ),
        expiring,
        disabled,
    ]
}

fn no_aliases() -> AliasTable {
    AliasTable::new(
        Vec::<(String, crate::routing::plan::AliasSpec)>::new(),
        BreakerSettings {
            failure_threshold: 5,
            cooldown: Duration::from_secs(30),
        },
    )
}

fn gateway(
    providers: &[(Provider, SocketAddr)],
    aliases: AliasTable,
    keys: Vec<VirtualKey>,
    clock: fn() -> SystemTime,
) -> Router {
    routes::router(
        Readiness::default(),
        4096,
        Some(
            Inference::new(
                GatewayKeys::new([GATEWAY_KEY]),
                KeyStore::new(keys),
                upstreams(providers, DEADLINE),
                123,
                aliases,
                3,
                log_only_meter(),
            )
            .with_clock(clock),
        ),
        &Arc::default(),
    )
}

/// A gateway whose providers share a listener that must never be contacted.
fn unreachable_gateway(clock: fn() -> SystemTime) -> (Router, std::net::TcpListener) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let gateway = gateway(
        &[(Provider::OpenAi, address), (Provider::Anthropic, address)],
        no_aliases(),
        tenancy(),
        clock,
    );
    (gateway, listener)
}

fn assert_never_contacted(listener: &std::net::TcpListener) {
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

/// A request in `provider`'s dialect authenticated with `key`: bearer on
/// the OpenAI route and `x-api-key` on the Anthropic route.
fn keyed(provider: Provider, key: &str, body: impl Into<Body>) -> Request {
    let builder = Request::post(path(provider)).header(header::CONTENT_TYPE, "application/json");
    let builder = match provider.dialect() {
        Dialect::OpenAi => builder.header(header::AUTHORIZATION, format!("Bearer {key}")),
        Dialect::Anthropic => builder.header("x-api-key", key),
        Dialect::Gemini | Dialect::Bedrock => unreachable!(),
    };
    builder.body(body.into()).unwrap()
}

fn model_body(model: &str) -> String {
    json!({
        "model": model,
        "max_tokens": 16,
        "messages": [{"role": "user", "content": "prompt-sentinel"}],
    })
    .to_string()
}

async fn error_bytes(response: Response, provider: Provider, error: GatewayError) -> Bytes {
    assert_eq!(response.extensions().get::<GatewayError>(), Some(&error));
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
    assert_error_body(&bytes, provider, error);
    assert_eq!(
        status,
        match error {
            GatewayError::Unauthorized => StatusCode::UNAUTHORIZED,
            _ => StatusCode::FORBIDDEN,
        }
    );
    bytes
}

#[tokio::test]
async fn unknown_expired_and_disabled_keys_get_identical_401s() {
    for clock in [at_expiry as fn() -> SystemTime, after_expiry] {
        let (gateway, listener) = unreachable_gateway(clock);
        for provider in PROVIDERS {
            let mut bodies = Vec::new();
            for key in [UNKNOWN_KEY, EXPIRING_KEY, DISABLED_KEY] {
                let response = gateway
                    .clone()
                    .oneshot(keyed(provider, key, model_body(ALLOWED_MODEL)))
                    .await
                    .unwrap();
                assert_eq!(response.headers()[header::WWW_AUTHENTICATE], "Bearer");
                assert!(response.extensions().get::<Principal>().is_none());
                bodies.push(error_bytes(response, provider, GatewayError::Unauthorized).await);
            }
            assert!(bodies.windows(2).all(|pair| pair[0] == pair[1]));
        }
        assert_never_contacted(&listener);
    }
}

#[tokio::test]
async fn an_expiring_key_and_static_keys_authenticate_alongside_virtual_keys() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway = gateway(
        &[(Provider::OpenAi, upstream.local_addr().unwrap())],
        no_aliases(),
        tenancy(),
        before_expiry,
    );
    timeout(DEADLINE, async {
        for key in [EXPIRING_KEY, GATEWAY_KEY] {
            let mock = async {
                let (mut stream, head) = accept_request(&upstream).await;
                let headers = parse_headers(&head);
                let upload = read_upload(&mut stream, &headers).await;
                assert_eq!(
                    serde_json::from_slice::<Value>(&upload).unwrap()["model"],
                    ALLOWED_MODEL
                );
                assert!(!head.contains(key), "{head}");
                assert_eq!(
                    headers[header::AUTHORIZATION],
                    format!("Bearer {PROVIDER_KEY}")
                );
                stream
                    .get_mut()
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok",
                    )
                    .await
                    .unwrap();
            };
            let (response, ()) = tokio::join!(
                gateway
                    .clone()
                    .oneshot(keyed(Provider::OpenAi, key, model_body(ALLOWED_MODEL))),
                mock,
            );
            let response = response.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(to_bytes(response.into_body(), 1024).await.unwrap(), "ok");
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn route_denials_return_403_in_each_dialect_without_contacting_a_provider() {
    let (gateway, listener) = unreachable_gateway(before_expiry);
    for (provider, key) in [
        (Provider::OpenAi, ROUTE_KEY),
        (Provider::Anthropic, CHAT_ONLY_KEY),
    ] {
        let response = gateway
            .clone()
            .oneshot(keyed(provider, key, model_body(ALLOWED_MODEL)))
            .await
            .unwrap();
        error_bytes(response, provider, GatewayError::RouteNotPermitted).await;
    }
    assert_never_contacted(&listener);
}

#[tokio::test]
async fn model_denials_return_403_in_each_dialect_without_contacting_a_provider() {
    let (gateway, listener) = unreachable_gateway(before_expiry);
    for provider in PROVIDERS {
        for key in [ORG_MODELS_KEY, TEAM_MODELS_KEY, KEY_MODELS_KEY] {
            let denied = [
                model_body(DENIED_MODEL),
                // Prefix patterns do not match an infix.
                model_body(&format!("x-{ALLOWED_MODEL}")),
                json!({"messages": []}).to_string(),
                json!({"model": 5, "messages": []}).to_string(),
                json!({"model": null}).to_string(),
                json!([{"model": ALLOWED_MODEL}]).to_string(),
                "not json".to_owned(),
                String::new(),
            ];
            for body in denied {
                let response = gateway
                    .clone()
                    .oneshot(keyed(provider, key, body.clone()))
                    .await
                    .unwrap();
                assert_eq!(
                    response
                        .extensions()
                        .get::<Principal>()
                        .map(Principal::key_id),
                    Some(match key {
                        ORG_MODELS_KEY => "org-models",
                        TEAM_MODELS_KEY => "team-models",
                        _ => "key-models",
                    }),
                    "{body}"
                );
                error_bytes(response, provider, GatewayError::ModelNotPermitted).await;
            }
        }
    }
    assert_never_contacted(&listener);
}

/// Accepts one upstream request, checks that it carries no client
/// credentials, and answers with `response`. Returns the request head and body.
async fn serve_once(listener: &TcpListener, response: &str) -> (String, Value) {
    let (mut stream, head) = accept_request(listener).await;
    let headers = parse_headers(&head);
    let upload = read_upload(&mut stream, &headers).await;
    for key in [
        OPEN_KEY,
        TEAM_MODELS_KEY,
        ORG_MODELS_KEY,
        KEY_MODELS_KEY,
        GATEWAY_KEY,
    ] {
        assert!(!head.contains(key), "{head}");
    }
    stream
        .get_mut()
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{response}",
                response.len(),
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    (head, serde_json::from_slice(&upload).unwrap())
}

#[tokio::test]
async fn allowed_models_reach_the_provider_without_client_credentials() {
    const MESSAGE: &str = r#"{"type":"message","id":"msg_test","role":"assistant","content":[{"type":"text","text":"Hello"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":5}}"#;
    let openai = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let anthropic = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let aliases = AliasTable::new(
        vec![(
            ALIAS.to_owned(),
            vec![DeploymentSpec {
                provider: Provider::OpenAi,
                model: "deployment-model".to_owned(),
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
    let gateway = gateway(
        &[
            (Provider::OpenAi, openai.local_addr().unwrap()),
            (Provider::Anthropic, anthropic.local_addr().unwrap()),
        ],
        aliases,
        tenancy(),
        before_expiry,
    );

    timeout(DEADLINE, async {
        // An alias the team allows routes to its deployment.
        let (response, (head, upload)) = tokio::join!(
            gateway
                .clone()
                .oneshot(keyed(Provider::OpenAi, TEAM_MODELS_KEY, model_body(ALIAS))),
            serve_once(&openai, r#"{"served":"alias"}"#),
        );
        let response = response.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(json_response(response).await, json!({"served": "alias"}));
        assert!(head.starts_with("POST /v1/chat/completions HTTP/1.1\r\n"));
        assert!(head.contains(&format!("authorization: Bearer {PROVIDER_KEY}\r\n")));
        assert_eq!(upload["model"], "deployment-model");

        // An `anthropic/` model the team allows is translated.
        let (response, (head, upload)) = tokio::join!(
            gateway.clone().oneshot(keyed(
                Provider::OpenAi,
                TEAM_MODELS_KEY,
                model_body("anthropic/model-sentinel")
            )),
            serve_once(&anthropic, MESSAGE),
        );
        let response = response.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            json_response(response).await["choices"][0]["message"]["content"],
            "Hello"
        );
        assert!(head.starts_with("POST /v1/messages HTTP/1.1\r\n"));
        assert!(head.contains(&format!("x-api-key: {ANTHROPIC_KEY}\r\n")));
        assert!(!head.contains("authorization"));
        assert_eq!(upload["model"], "model-sentinel");

        // Native models matching each level's pattern are forwarded unchanged.
        for (provider, key, listener) in [
            (Provider::OpenAi, ORG_MODELS_KEY, &openai),
            (Provider::Anthropic, KEY_MODELS_KEY, &anthropic),
            (Provider::Anthropic, OPEN_KEY, &anthropic),
        ] {
            let model = format!("{ALLOWED_MODEL}-native");
            let (response, (head, upload)) = tokio::join!(
                gateway
                    .clone()
                    .oneshot(keyed(provider, key, model_body(&model))),
                serve_once(listener, r#"{"served":"native"}"#),
            );
            assert_eq!(response.unwrap().status(), StatusCode::OK);
            assert!(head.starts_with(&format!("POST {} HTTP/1.1\r\n", path(provider))));
            assert_eq!(upload["model"], model);
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn uploads_stream_unbuffered_when_no_level_restricts_models() {
    // The chat route always buffers its uploads to request stream usage.
    for provider in [Provider::Anthropic] {
        let path = path(provider);
        let (credential_header, key) = match provider.dialect() {
            Dialect::OpenAi => ("authorization", format!("Bearer {CHAT_ONLY_KEY}")),
            Dialect::Anthropic => ("x-api-key", ROUTE_KEY.to_owned()),
            Dialect::Gemini | Dialect::Bedrock => unreachable!(),
        };
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let routes_only = tenancy()
            .into_iter()
            .filter(|key| ["chat-only", "messages-only"].contains(&key.id.as_str()))
            .collect();
        let gateway = gateway(
            &[(provider, upstream.local_addr().unwrap())],
            no_aliases(),
            routes_only,
            before_expiry,
        );
        let (mut client, listener, _) = connection();
        let server = tokio::spawn(async move { axum::serve(listener, gateway).await });
        let (received, first_chunk_received) = oneshot::channel();
        let mock = async {
            let (mut stream, head) = accept_request(&upstream).await;
            assert!(head.contains("transfer-encoding: chunked\r\n"));
            assert!(!head.contains(CHAT_ONLY_KEY) && !head.contains(ROUTE_KEY));
            let mut first_chunk = [0; 7];
            stream.read_exact(&mut first_chunk).await.unwrap();
            assert_eq!(&first_chunk, b"2\r\n12\r\n");
            received.send(()).unwrap();
            let mut rest = [0; 13];
            stream.read_exact(&mut rest).await.unwrap();
            assert_eq!(&rest, b"3\r\n345\r\n0\r\n\r\n");
            stream
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
        };
        let client = async {
            client
                .write_all(
                    format!(
                        "POST {path} HTTP/1.1\r\nHost: narada.test\r\n{credential_header}: {key}\r\n\
                         Connection: close\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n12\r\n"
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            // The upstream sees the first chunk before the upload finishes.
            first_chunk_received.await.unwrap();
            client.write_all(b"3\r\n345\r\n0\r\n\r\n").await.unwrap();
            let mut response = String::new();
            client.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
            assert!(response.ends_with("\r\n\r\nok"), "{response}");
        };
        timeout(DEADLINE, async { tokio::join!(mock, client) })
            .await
            .unwrap();
        server.abort();
    }
}

#[tokio::test]
async fn request_logs_carry_the_principal_and_never_key_material_or_denied_models() {
    if !is_isolated_child(
        "routes::inference::tests::access::request_logs_carry_the_principal_and_never_key_material_or_denied_models",
    ) {
        return;
    }
    let log = LogBuffer::default();
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway = gateway(
        &[
            (Provider::OpenAi, upstream.local_addr().unwrap()),
            (Provider::Anthropic, upstream.local_addr().unwrap()),
        ],
        no_aliases(),
        tenancy(),
        before_expiry,
    );
    let id = |response: &Response| {
        response.headers()[REQUEST_ID_HEADER]
            .to_str()
            .unwrap()
            .to_owned()
    };
    let (allowed, static_key, route_denied, model_denied, unknown) = timeout(
        DEADLINE,
        async {
            let (allowed, _) = tokio::join!(
                gateway.clone().oneshot(keyed(
                    Provider::OpenAi,
                    TEAM_MODELS_KEY,
                    model_body(ALLOWED_MODEL)
                )),
                serve_once(&upstream, "{}"),
            );
            let (static_key, _) = tokio::join!(
                gateway.clone().oneshot(keyed(
                    Provider::Anthropic,
                    GATEWAY_KEY,
                    model_body(ALLOWED_MODEL)
                )),
                serve_once(&upstream, "{}"),
            );
            let route_denied = gateway
                .clone()
                .oneshot(keyed(Provider::OpenAi, ROUTE_KEY, model_body(DENIED_MODEL)))
                .await
                .unwrap();
            let model_denied = gateway
                .clone()
                .oneshot(keyed(
                    Provider::Anthropic,
                    KEY_MODELS_KEY,
                    model_body(DENIED_MODEL),
                ))
                .await
                .unwrap();
            let unknown = gateway
                .clone()
                .oneshot(keyed(
                    Provider::OpenAi,
                    UNKNOWN_KEY,
                    model_body(DENIED_MODEL),
                ))
                .await
                .unwrap();
            (
                id(&allowed.unwrap()),
                id(&static_key.unwrap()),
                id(&route_denied),
                id(&model_denied),
                id(&unknown),
            )
        }
        .with_subscriber(log.subscriber()),
    )
    .await
    .unwrap();

    let text = log.text();
    let events: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let completed = |request_id: &str| {
        events
            .iter()
            .map(|event| &event["fields"])
            .find(|fields| {
                fields["message"] == "HTTP request completed" && fields["request_id"] == request_id
            })
            .unwrap_or_else(|| panic!("{text}"))
    };
    for (request_id, status, principal) in [
        (
            &allowed,
            200,
            Some(("team-models", "acme", "restricted-team")),
        ),
        (&static_key, 200, None),
        (
            &route_denied,
            403,
            Some(("messages-only", "acme", "messages-team")),
        ),
        (&model_denied, 403, Some(("key-models", "acme", "search"))),
        (&unknown, 401, None),
    ] {
        let fields = completed(request_id);
        assert_eq!(fields["status"], status, "{text}");
        match principal {
            Some((key_id, organization, team)) => {
                assert_eq!(fields["key_id"], key_id);
                assert_eq!(fields["organization"], organization);
                assert_eq!(fields["team"], team);
            }
            None => {
                assert!(fields.get("organization").is_none(), "{text}");
                assert!(fields.get("team").is_none(), "{text}");
            }
        }
    }
    assert_eq!(completed(&static_key)["key_id"], "static");
    assert!(completed(&unknown).get("key_id").is_none(), "{text}");

    let denied: Vec<_> = events
        .iter()
        .filter(|event| event["fields"]["message"] == "Request denied")
        .collect();
    assert_eq!(denied.len(), 2, "{text}");
    for (event, request_id, key_id, reason) in [
        (denied[0], &route_denied, "messages-only", "route"),
        (denied[1], &model_denied, "key-models", "model"),
    ] {
        assert_eq!(event["level"], "INFO");
        let fields = &event["fields"];
        assert_eq!(fields["request_id"], request_id.as_str());
        assert_eq!(fields["key_id"], key_id);
        assert_eq!(fields["reason"], reason);
    }

    for secret in [
        TEAM_MODELS_KEY,
        ROUTE_KEY,
        KEY_MODELS_KEY,
        UNKNOWN_KEY,
        GATEWAY_KEY,
        PROVIDER_KEY,
        ANTHROPIC_KEY,
    ] {
        assert!(!text.contains(secret), "{text}");
        assert!(
            !text.contains(&to_hex(&digest(secret.as_bytes()))),
            "{text}"
        );
    }
    assert!(!text.contains(DENIED_MODEL), "{text}");
    assert!(!text.contains("prompt-sentinel"), "{text}");
}

#[tokio::test]
async fn auth_failures_and_denials_are_counted_without_request_data() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let meter = log_only_meter();
    let metrics = Arc::clone(&meter.metrics);
    let gateway = routes::router(
        Readiness::default(),
        4096,
        Some(Inference::new(
            GatewayKeys::new([GATEWAY_KEY]),
            KeyStore::new(tenancy()),
            upstreams(
                &[(Provider::OpenAi, address), (Provider::Anthropic, address)],
                DEADLINE,
            ),
            123,
            no_aliases(),
            3,
            meter,
        )),
        &metrics,
    );
    for (provider, key, model, status) in [
        (Provider::OpenAi, UNKNOWN_KEY, ALLOWED_MODEL, 401),
        (Provider::Anthropic, DISABLED_KEY, ALLOWED_MODEL, 401),
        (Provider::OpenAi, ROUTE_KEY, ALLOWED_MODEL, 403),
        (Provider::OpenAi, KEY_MODELS_KEY, DENIED_MODEL, 403),
        (Provider::Anthropic, KEY_MODELS_KEY, DENIED_MODEL, 403),
    ] {
        let response = gateway
            .clone()
            .oneshot(keyed(provider, key, model_body(model)))
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), status, "{key}");
        drop(to_bytes(response.into_body(), 1024).await.unwrap());
    }
    assert_never_contacted(&listener);

    let text = metrics.render(|_| 0);
    for (series, expected) in [
        (r#"narada_auth_failures_total{listener="inference"}"#, "2"),
        (r#"narada_auth_failures_total{listener="admin"}"#, "0"),
        (r#"narada_permission_denials_total{reason="route"}"#, "1"),
        (r#"narada_permission_denials_total{reason="model"}"#, "2"),
        (
            r#"narada_http_requests_total{listener="inference",route="/v1/chat/completions",method="POST",status_class="4xx"}"#,
            "3",
        ),
        (
            r#"narada_http_requests_total{listener="inference",route="/v1/messages",method="POST",status_class="4xx"}"#,
            "2",
        ),
        (
            r#"narada_http_requests_in_flight{listener="inference"}"#,
            "0",
        ),
    ] {
        assert_eq!(
            crate::observability::metrics::value(&text, series).as_deref(),
            Some(expected),
            "{series}\n{text}"
        );
    }
    // Labels never carry keys, models, or bodies.
    for request_data in ["sentinel", "placeholder", ALLOWED_MODEL, "messages-only"] {
        assert!(!text.contains(request_data), "{request_data}\n{text}");
    }
}
