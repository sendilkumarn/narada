use super::*;
use crate::routing::plan::DeploymentSpec;

const ALIAS: &str = "fast";
const FIRST_MODEL: &str = "first-model";
const SECOND_MODEL: &str = "second-model";

fn routing_app(
    providers: &[(Provider, SocketAddr)],
    aliases: &[(&str, &[(Provider, &str)])],
    max_attempts: u32,
    threshold: u32,
) -> Router {
    let aliases = aliases
        .iter()
        .map(|(alias, entries)| {
            let deployments = entries
                .iter()
                .enumerate()
                .map(|(priority, &(provider, model))| DeploymentSpec {
                    provider,
                    model: model.to_owned(),
                    priority: u8::try_from(priority).unwrap(),
                    weight: 1,
                })
                .collect();
            ((*alias).to_owned(), deployments)
        })
        .collect();
    app_with_aliases(
        providers,
        4096,
        DEADLINE,
        AliasTable::new(
            aliases,
            BreakerSettings {
                failure_threshold: threshold,
                cooldown: Duration::from_secs(30),
            },
        ),
        max_attempts,
    )
}

async fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

fn address(provider: Provider, listener: &TcpListener) -> (Provider, SocketAddr) {
    (provider, listener.local_addr().unwrap())
}

fn alias_payload(stream: bool) -> Value {
    let mut payload = chat_request(stream);
    payload["model"] = json!(ALIAS);
    payload
}

fn alias_request(provider: Provider, stream: bool) -> Request {
    authorized_request(provider, "", provider == Provider::OpenAi)
        .header("idempotency-key", "placeholder-idempotency-key")
        .header("anthropic-beta", "placeholder-anthropic-beta")
        .body(Body::from(alias_payload(stream).to_string()))
        .unwrap()
}

async fn receive_upload(
    upstream: &TcpListener,
    provider: Provider,
) -> (TcpStream, HeaderMap, Value) {
    let (mut stream, head) = accept_request(upstream).await;
    assert_eq!(
        head.lines().next().unwrap(),
        format!("POST {} HTTP/1.1", path(provider)),
    );
    let headers = parse_headers(&head);
    let bytes = read_upload(&mut stream, &headers).await;
    (
        stream.into_inner(),
        headers,
        serde_json::from_slice(&bytes).unwrap(),
    )
}

async fn mock_attempt(
    upstream: &TcpListener,
    provider: Provider,
    model: &str,
    status: u16,
    content: &str,
) -> (HeaderMap, Value) {
    let (mut stream, headers, body) = receive_upload(upstream, provider).await;
    assert_eq!(body["model"], model);
    stream.write_all(format!(
        "HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{content}",
        content.len(),
    ).as_bytes()).await.unwrap();
    (headers, body)
}

fn assert_no_connection(upstream: TcpListener) {
    let upstream = upstream.into_std().unwrap();
    assert_eq!(
        upstream.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
    );
}

#[tokio::test]
async fn native_alias_falls_back_in_priority_order_and_returns_the_last_outcome() {
    let openai = Provider::OpenAi;
    // Run each status against a fresh table so breaker state cannot affect the order.
    for (first_status, second_status) in [(503, 200), (429, 200), (503, 503)] {
        let upstream = listener().await;
        let gateway = routing_app(
            &[address(openai, &upstream)],
            &[(ALIAS, &[(openai, FIRST_MODEL), (openai, SECOND_MODEL)])],
            2,
            5,
        );
        let mock = async {
            for (model, status, content) in [
                (FIRST_MODEL, first_status, r#"{"response":"first"}"#),
                (
                    SECOND_MODEL,
                    second_status,
                    r#"{"response":"second","model":"native-response"}"#,
                ),
            ] {
                let (headers, received) =
                    mock_attempt(&upstream, openai, model, status, content).await;
                assert_eq!(headers["idempotency-key"], "placeholder-idempotency-key");
                let mut expected = alias_payload(false);
                expected["model"] = json!(model);
                assert_eq!(received, expected);
            }
        };
        let (response, ()) = timeout(DEADLINE, async {
            tokio::join!(gateway.oneshot(alias_request(openai, false)), mock)
        })
        .await
        .unwrap();
        let response = response.unwrap();
        assert_eq!(response.status(), second_status);
        assert_eq!(
            json_response(response).await,
            json!({"response":"second","model":"native-response"})
        );
        assert_no_connection(upstream);
    }
}

#[tokio::test]
async fn refused_connection_falls_back_to_the_next_provider() {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let upstream = listener().await;
    let (openai, anthropic) = (Provider::OpenAi, Provider::Anthropic);
    let gateway = routing_app(
        &[
            (anthropic, socket.local_addr().unwrap()),
            address(openai, &upstream),
        ],
        &[(ALIAS, &[(anthropic, FIRST_MODEL), (openai, SECOND_MODEL)])],
        2,
        5,
    );
    let (response, _) = timeout(DEADLINE, async {
        tokio::join!(
            gateway.oneshot(alias_request(openai, false)),
            mock_attempt(&upstream, openai, SECOND_MODEL, 200, "{}"),
        )
    })
    .await
    .unwrap();
    assert_eq!(response.unwrap().status(), 200);
}

#[tokio::test]
async fn upstream_400_finishes_the_plan() {
    let (openai, anthropic) = (Provider::OpenAi, Provider::Anthropic);
    let first = listener().await;
    let second = listener().await;
    let gateway = routing_app(
        &[address(openai, &first), address(anthropic, &second)],
        &[(ALIAS, &[(openai, FIRST_MODEL), (anthropic, SECOND_MODEL)])],
        2,
        5,
    );
    let (response, _) = timeout(DEADLINE, async {
        tokio::join!(
            gateway.oneshot(alias_request(openai, false)),
            mock_attempt(
                &first,
                openai,
                FIRST_MODEL,
                400,
                r#"{"error":"from-first"}"#
            ),
        )
    })
    .await
    .unwrap();
    let response = response.unwrap();
    assert_eq!(response.status(), 400);
    assert_eq!(json_response(response).await["error"], "from-first");
    assert_no_connection(second);
}

#[tokio::test]
async fn interrupted_upstream_stream_is_never_retried() {
    let (openai, anthropic) = (Provider::OpenAi, Provider::Anthropic);
    for (first_provider, second_provider) in [(openai, anthropic), (anthropic, openai)] {
        let first = listener().await;
        let second = listener().await;
        let gateway = routing_app(
            &[
                address(first_provider, &first),
                address(second_provider, &second),
            ],
            &[(
                ALIAS,
                &[
                    (first_provider, FIRST_MODEL),
                    (second_provider, SECOND_MODEL),
                ],
            )],
            2,
            5,
        );
        let (first_event_read, close_upstream) = oneshot::channel();
        let mock = async {
            let (mut stream, _, payload) = receive_upload(&first, first_provider).await;
            assert_eq!(payload["model"], FIRST_MODEL);
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n").await.unwrap();
            let event = if first_provider == anthropic {
                STREAM_START
            } else {
                FIRST_EVENT
            };
            write_event(&mut stream, event).await;
            close_upstream.await.unwrap();
        };
        let client = async {
            let response = gateway.oneshot(alias_request(openai, true)).await.unwrap();
            assert_eq!(response.status(), 200);
            let mut body = response.into_body();
            let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
            if first_provider == anthropic {
                let event = chunk(std::str::from_utf8(&first).unwrap());
                assert_eq!(event["model"], ALIAS);
                assert_eq!(event["choices"][0]["delta"]["role"], "assistant");
            } else {
                assert_eq!(first, FIRST_EVENT);
            }
            first_event_read.send(()).unwrap();
            assert!(body.frame().await.unwrap().is_err());
        };
        timeout(DEADLINE, async { tokio::join!(client, mock) })
            .await
            .unwrap();
        assert_no_connection(second);
    }
}

#[tokio::test(start_paused = true)]
async fn single_deployment_retries_with_backoff() {
    let openai = Provider::OpenAi;
    let upstream = listener().await;
    let gateway = routing_app(
        &[address(openai, &upstream)],
        &[(ALIAS, &[(openai, FIRST_MODEL)])],
        3,
        5,
    );
    let mock = async {
        let mut attempts = Vec::new();
        for status in [503, 503, 200] {
            mock_attempt(&upstream, openai, FIRST_MODEL, status, "{}").await;
            attempts.push(tokio::time::Instant::now());
        }
        attempts
    };
    let (response, attempts) = timeout(DEADLINE, async {
        tokio::join!(gateway.oneshot(alias_request(openai, false)), mock)
    })
    .await
    .unwrap();
    assert_eq!(response.unwrap().status(), 200);
    assert_eq!(attempts[1] - attempts[0], Duration::from_millis(250));
    assert_eq!(attempts[2] - attempts[1], Duration::from_millis(500));
    assert_no_connection(upstream);
}

#[tokio::test]
async fn chat_alias_falls_back_in_both_directions_between_providers() {
    let (openai, anthropic) = (Provider::OpenAi, Provider::Anthropic);
    for (first_provider, second_provider) in [(anthropic, openai), (openai, anthropic)] {
        let first = listener().await;
        let second = listener().await;
        let gateway = routing_app(
            &[
                address(first_provider, &first),
                address(second_provider, &second),
            ],
            &[(
                ALIAS,
                &[
                    (first_provider, FIRST_MODEL),
                    (second_provider, SECOND_MODEL),
                ],
            )],
            2,
            5,
        );
        let mock = async {
            for (upstream, provider, model, status, content) in [
                (&first, first_provider, FIRST_MODEL, 503, "{}"),
                (
                    &second,
                    second_provider,
                    SECOND_MODEL,
                    200,
                    r#"{"id":"msg_test","type":"message","role":"assistant","model":"native-response","content":[{"type":"text","text":"hello"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":1}}"#,
                ),
            ] {
                let (headers, body) =
                    mock_attempt(upstream, provider, model, status, content).await;
                if provider == anthropic {
                    assert_eq!(body["max_tokens"], 123);
                    assert_eq!(headers["anthropic-version"], "2023-06-01");
                    assert!(!headers.contains_key("anthropic-beta"));
                    assert!(!headers.contains_key("idempotency-key"));
                } else {
                    assert_eq!(headers["idempotency-key"], "placeholder-idempotency-key");
                    assert!(body.get("max_tokens").is_none());
                }
            }
        };
        let (response, ()) = timeout(DEADLINE, async {
            tokio::join!(gateway.oneshot(alias_request(openai, false)), mock)
        })
        .await
        .unwrap();
        let response = response.unwrap();
        assert_eq!(response.status(), 200);
        let body = json_response(response).await;
        if second_provider == anthropic {
            assert_eq!(body["model"], ALIAS);
            assert_eq!(body["choices"][0]["message"]["content"], "hello");
        } else {
            assert_eq!(body["model"], "native-response");
        }
    }
}

#[tokio::test]
async fn messages_aliases_use_anthropic_deployments_and_reject_openai_only_aliases() {
    let (openai, anthropic) = (Provider::OpenAi, Provider::Anthropic);
    let messages = listener().await;
    let chat = listener().await;
    let gateway = routing_app(
        &[address(anthropic, &messages), address(openai, &chat)],
        &[
            (
                ALIAS,
                &[(anthropic, FIRST_MODEL), (anthropic, SECOND_MODEL)],
            ),
            ("chat-only", &[(openai, "openai-model")]),
        ],
        2,
        1,
    );
    let mock = async {
        for (model, status) in [(FIRST_MODEL, 529), (SECOND_MODEL, 200)] {
            let (headers, payload) = mock_attempt(
                &messages,
                anthropic,
                model,
                status,
                r#"{"model":"native-response"}"#,
            )
            .await;
            assert_eq!(headers["anthropic-beta"], "placeholder-anthropic-beta");
            let mut expected = alias_payload(false);
            expected["model"] = json!(model);
            assert_eq!(payload, expected);
        }
    };
    let (response, ()) = timeout(DEADLINE, async {
        tokio::join!(
            gateway.clone().oneshot(alias_request(anthropic, false)),
            mock
        )
    })
    .await
    .unwrap();
    let response = response.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(json_response(response).await["model"], "native-response");

    let response = timeout(
        DEADLINE,
        gateway.oneshot(request(anthropic, r#"{"model":"chat-only"}"#)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_error(response, anthropic, GatewayError::ModelNotOnRoute).await;
    assert_no_connection(messages);
    assert_no_connection(chat);
}

#[tokio::test(start_paused = true)]
async fn an_open_breaker_skips_its_deployment_and_all_open_returns_503() {
    let openai = Provider::OpenAi;
    let upstream = listener().await;
    let gateway = routing_app(
        &[address(openai, &upstream)],
        &[(ALIAS, &[(openai, FIRST_MODEL), (openai, SECOND_MODEL)])],
        1,
        1,
    );
    for model in [FIRST_MODEL, SECOND_MODEL] {
        let (response, _) = timeout(DEADLINE, async {
            tokio::join!(
                gateway.clone().oneshot(alias_request(openai, false)),
                mock_attempt(&upstream, openai, model, 503, r#"{"error":"upstream"}"#),
            )
        })
        .await
        .unwrap();
        let response = response.unwrap();
        assert_eq!(response.status(), 503);
        assert_eq!(json_response(response).await["error"], "upstream");
    }
    let response = timeout(DEADLINE, gateway.oneshot(alias_request(openai, false)))
        .await
        .unwrap()
        .unwrap();
    assert_error(response, openai, GatewayError::NoAvailableDeployment).await;
    assert_no_connection(upstream);
}

#[tokio::test]
async fn messages_streams_its_upload_when_the_only_alias_is_openai() {
    let (openai, anthropic) = (Provider::OpenAi, Provider::Anthropic);
    let messages = listener().await;
    let chat = listener().await;
    let gateway = routing_app(
        &[address(anthropic, &messages), address(openai, &chat)],
        &[("chat-only", &[(openai, "openai-model")])],
        2,
        5,
    );
    let (mut client, incoming, _) = connection();
    let server = tokio::spawn(async move { axum::serve(incoming, gateway).await });
    let (received, first_chunk_received) = oneshot::channel();
    let mock = async {
        let (mut stream, head) = accept_request(&messages).await;
        assert!(head.contains("transfer-encoding: chunked\r\n"));
        let mut first_chunk = [0; 7];
        stream.read_exact(&mut first_chunk).await.unwrap();
        assert_eq!(&first_chunk, b"2\r\n12\r\n");
        received.send(()).unwrap();
        let mut last_chunk = [0; 5];
        stream.read_exact(&mut last_chunk).await.unwrap();
        assert_eq!(&last_chunk, b"0\r\n\r\n");
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            .await
            .unwrap();
    };
    let client = async {
        client.write_all(format!(
            "POST /v1/messages HTTP/1.1\r\nHost: narada.test\r\nx-api-key: {GATEWAY_KEY}\r\n\
             Connection: close\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n12\r\n",
        ).as_bytes()).await.unwrap();
        first_chunk_received.await.unwrap();
        client.write_all(b"0\r\n\r\n").await.unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        assert!(response.ends_with("\r\n\r\nok"), "{response}");
    };
    timeout(DEADLINE, async { tokio::join!(mock, client) })
        .await
        .unwrap();
    server.abort();
    assert_no_connection(chat);
}

#[tokio::test]
async fn routed_chunked_uploads_over_the_limit_are_rejected_before_upstream() {
    for provider in PROVIDERS {
        let upstream = listener().await;
        let gateway = routing_app(
            &[address(provider, &upstream)],
            &[(ALIAS, &[(provider, FIRST_MODEL)])],
            2,
            5,
        );
        let body = Body::new(UploadFrame(Some(Ok(Bytes::from(format!(
            r#"{{"model":"{ALIAS}","content":"{}"}}"#,
            "x".repeat(4096),
        ))))));
        let response = timeout(DEADLINE, gateway.oneshot(request(provider, body)))
            .await
            .unwrap()
            .unwrap();
        assert_error(response, provider, GatewayError::RequestBodyTooLarge).await;
        assert_no_connection(upstream);
    }
}

#[tokio::test]
async fn routed_exchange_logs_only_configured_model_names() {
    if !is_isolated_child(
        "routes::inference::tests::routed::routed_exchange_logs_only_configured_model_names",
    ) {
        return;
    }
    let log = LogBuffer::default();
    let openai = Provider::OpenAi;
    let upstream = listener().await;
    let gateway = routing_app(
        &[address(openai, &upstream)],
        &[(ALIAS, &[(openai, FIRST_MODEL), (openai, SECOND_MODEL)])],
        2,
        1,
    );
    let mock = async {
        for (model, status) in [
            (FIRST_MODEL, 503),
            (SECOND_MODEL, 200),
            ("unmatched-model-sentinel", 200),
        ] {
            mock_attempt(&upstream, openai, model, status, "{}").await;
        }
    };
    let client = async {
        let routed = gateway
            .clone()
            .oneshot(alias_request(openai, false))
            .await
            .unwrap();
        assert_eq!(routed.status(), 200);
        let unmatched = gateway
            .oneshot(request(
                openai,
                r#" {"model":"unmatched-model-sentinel","prompt":"body-sentinel"} "#,
            ))
            .await
            .unwrap();
        assert_eq!(unmatched.status(), 200);
    }
    .with_subscriber(log.subscriber());
    timeout(DEADLINE, async { tokio::join!(mock, client) })
        .await
        .unwrap();
    let text = log.text();
    let events: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let exchanges: Vec<_> = events
        .iter()
        .map(|event| &event["fields"])
        .filter(|fields| fields["message"] == "Upstream exchange completed")
        .collect();
    assert_eq!(exchanges.len(), 3, "{text}");
    for (index, model) in [FIRST_MODEL, SECOND_MODEL].into_iter().enumerate() {
        let fields = exchanges[index];
        assert_eq!(fields["alias"], ALIAS);
        assert_eq!(fields["deployment_model"], model);
        assert_eq!(fields["attempt"], index + 1);
        assert_eq!(fields["mode"], "native");
        assert_eq!(fields["provider"], "openai");
    }
    for field in ["alias", "deployment_model", "attempt"] {
        assert!(exchanges[2].get(field).is_none());
    }
    let opened = events
        .iter()
        .find(|event| event["fields"]["message"] == "Deployment circuit opened")
        .unwrap();
    assert_eq!(opened["level"], "WARN");
    assert_eq!(opened["fields"]["provider"], "openai");
    assert_eq!(opened["fields"]["deployment_model"], FIRST_MODEL);
    for sentinel in [
        "unmatched-model-sentinel",
        "body-sentinel",
        "prompt-sentinel",
        PROVIDER_KEY,
        GATEWAY_KEY,
    ] {
        assert!(!text.contains(sentinel), "{text}");
    }
}
