//! WebAssembly hooks through the inference routes, with mock upstreams.

use super::*;
use crate::{
    observability::metrics,
    plugins::testing::{ModuleFile, config, fixed, load_plugins, module},
    routing::plan::{AliasSpec, DeploymentSpec},
};

const ALLOW: &str = r#"{"action":"allow"}"#;
const DENY: &str =
    r#"{"action":"deny","status":403,"code":"policy_denied","message":"Not allowed here"}"#;
const REPLACED_REQUEST: &str =
    r#"{"model":"replaced-model","messages":[{"role":"user","content":"rewritten"}]}"#;
const REPLACED_RESPONSE: &str = r#"{"id":"replaced","object":"chat.completion"}"#;

fn breakers() -> BreakerSettings {
    BreakerSettings {
        failure_threshold: 5,
        cooldown: Duration::from_secs(30),
    }
}

fn plugin_app(
    provider: Provider,
    address: SocketAddr,
    plugins: Arc<Plugins>,
    aliases: AliasTable,
) -> Router {
    routes::router(
        Readiness::default(),
        4096,
        Some(
            Inference::new(
                GatewayKeys::new([GATEWAY_KEY]),
                KeyStore::default(),
                upstreams(&[(provider, address)], DEADLINE),
                123,
                aliases,
                2,
                log_only_meter(),
            )
            .with_plugins(Some(plugins)),
        ),
        &Arc::default(),
    )
}

fn plugins(
    request: Option<&str>,
    response: Option<&str>,
) -> (ModuleFile, Arc<Plugins>, Arc<Metrics>) {
    let file = ModuleFile::new(&fixed(request, response));
    let metrics = Arc::new(Metrics::default());
    let plugins = load_plugins(
        &[config(
            "policy",
            &file.path,
            request.is_some(),
            response.is_some(),
        )],
        &metrics,
    );
    (file, plugins, metrics)
}

/// Accepts one upstream request and answers with `content` and
/// `content_type`; returns the uploaded body.
async fn upstream_exchange(listener: &TcpListener, content_type: &str, content: &str) -> Value {
    let (mut stream, head) = accept_request(listener).await;
    let upload = read_upload(&mut stream, &parse_headers(&head)).await;
    stream
        .get_mut()
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nConnection: close\r\n\
                 Content-Length: {}\r\n\r\n{content}",
                content.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    serde_json::from_slice(&upload).unwrap()
}

fn assert_no_connection(upstream: TcpListener) {
    let upstream = upstream.into_std().unwrap();
    assert_eq!(
        upstream.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
    );
}

#[tokio::test]
async fn a_denying_request_hook_answers_before_any_upstream_connection() {
    for provider in PROVIDERS {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_file, plugins, _) = plugins(Some(DENY), None);
        let gateway = plugin_app(
            provider,
            upstream.local_addr().unwrap(),
            plugins,
            AliasTable::new(Vec::<(String, AliasSpec)>::new(), breakers()),
        );
        let response = timeout(
            DEADLINE,
            gateway.oneshot(request(provider, chat_request(false).to_string())),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let expected = match provider {
            Provider::OpenAi => {
                json!({"error": {"code": "policy_denied", "message": "Not allowed here"}})
            }
            _ => {
                json!({"type": "error", "error": {"type": "permission_error", "message": "Not allowed here"}})
            }
        };
        assert_eq!(json_response(response).await, expected);
        assert_no_connection(upstream);
    }
}

#[tokio::test]
async fn a_replaced_request_body_is_what_the_upstream_receives() {
    let replace = format!(r#"{{"action":"replace","body":{REPLACED_REQUEST}}}"#);
    for provider in PROVIDERS {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_file, plugins, metrics) = plugins(Some(&replace), None);
        let gateway = plugin_app(
            provider,
            upstream.local_addr().unwrap(),
            plugins,
            AliasTable::new(Vec::<(String, AliasSpec)>::new(), breakers()),
        );
        let mut original = chat_request(false);
        original["model"] = json!("original-model");
        let (response, upload) = timeout(DEADLINE, async {
            tokio::join!(
                gateway.oneshot(request(provider, original.to_string())),
                upstream_exchange(&upstream, "application/json", r#"{"id":"upstream"}"#)
            )
        })
        .await
        .unwrap();
        assert_eq!(
            upload,
            serde_json::from_str::<Value>(REPLACED_REQUEST).unwrap()
        );
        assert_eq!(json_response(response.unwrap()).await["id"], "upstream");
        assert_eq!(
            metrics::value(
                &metrics.render(|_| 0),
                r#"narada_plugin_calls_total{plugin="policy",hook="request",result="replace"}"#
            )
            .as_deref(),
            Some("1")
        );
    }
}

#[tokio::test]
async fn response_hooks_replace_json_responses_and_skip_streams() {
    let replace = format!(r#"{{"action":"replace","body":{REPLACED_RESPONSE}}}"#);
    for provider in PROVIDERS {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_file, plugins, metrics) = plugins(None, Some(&replace));
        let gateway = plugin_app(
            provider,
            upstream.local_addr().unwrap(),
            plugins,
            AliasTable::new(Vec::<(String, AliasSpec)>::new(), breakers()),
        );
        let (response, _) = timeout(DEADLINE, async {
            tokio::join!(
                gateway
                    .clone()
                    .oneshot(request(provider, chat_request(false).to_string())),
                upstream_exchange(
                    &upstream,
                    "application/json; charset=utf-8",
                    r#"{"id":"upstream","usage":{}}"#
                )
            )
        })
        .await
        .unwrap();
        let response = response.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            json_response(response).await,
            serde_json::from_str::<Value>(REPLACED_RESPONSE).unwrap()
        );

        // Event streams pass through untouched.
        let (response, _) = timeout(DEADLINE, async {
            tokio::join!(
                gateway.oneshot(request(provider, chat_request(true).to_string())),
                upstream_exchange(&upstream, "text/event-stream", LAST_EVENT)
            )
        })
        .await
        .unwrap();
        let body = to_bytes(response.unwrap().into_body(), 4096).await.unwrap();
        assert_ne!(body, REPLACED_RESPONSE.as_bytes());
        assert_eq!(
            metrics::value(
                &metrics.render(|_| 0),
                r#"narada_plugin_calls_total{plugin="policy",hook="response",result="replace"}"#
            )
            .as_deref(),
            Some("1")
        );
    }
}

#[tokio::test]
async fn a_failing_response_hook_renders_plugin_failed_in_the_route_dialect() {
    let file = ModuleFile::new(&module(1, &[], None, Some("unreachable")));
    for provider in PROVIDERS {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let plugins = load_plugins(
            &[config("trap", &file.path, false, true)],
            &Metrics::default(),
        );
        let gateway = plugin_app(
            provider,
            upstream.local_addr().unwrap(),
            plugins,
            AliasTable::new(Vec::<(String, AliasSpec)>::new(), breakers()),
        );
        let path = path(provider);
        let mut payload = chat_request(false);
        payload["model"] = json!("native-model");
        let (response, _) = timeout(DEADLINE, async {
            tokio::join!(
                gateway.oneshot(request(provider, payload.to_string())),
                upstream_exchange(&upstream, "application/json", r#"{"id":"upstream"}"#)
            )
        })
        .await
        .unwrap();
        let response = response.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY, "{path}");
        assert_error_body(
            &to_bytes(response.into_body(), 4096).await.unwrap(),
            provider,
            GatewayError::PluginFailed,
        );
    }
}

#[tokio::test]
async fn routed_response_hooks_see_only_the_returned_attempt() {
    let replace = format!(r#"{{"action":"replace","body":{REPLACED_RESPONSE}}}"#);
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_file, plugins, metrics) = plugins(Some(ALLOW), Some(&replace));
    let deployments: Vec<DeploymentSpec> = ["first", "second"]
        .iter()
        .enumerate()
        .map(|(priority, model)| DeploymentSpec {
            provider: Provider::OpenAi,
            model: (*model).to_owned(),
            priority: u8::try_from(priority).unwrap(),
            weight: 1,
            tags: Vec::new(),
        })
        .collect();
    let gateway = plugin_app(
        Provider::OpenAi,
        upstream.local_addr().unwrap(),
        plugins,
        AliasTable::new(vec![("fast".to_owned(), deployments)], breakers()),
    );
    let mut payload = chat_request(false);
    payload["model"] = json!("fast");
    let mock = async {
        let (mut stream, head) = accept_request(&upstream).await;
        read_upload(&mut stream, &parse_headers(&head)).await;
        let content = r#"{"error":"busy"}"#;
        stream
            .get_mut()
            .write_all(
                format!(
                    "HTTP/1.1 503 Busy\r\nContent-Type: application/json\r\nConnection: close\r\n\
                     Content-Length: {}\r\n\r\n{content}",
                    content.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        upstream_exchange(&upstream, "application/json", r#"{"id":"second"}"#).await
    };
    let (response, upload) = timeout(DEADLINE, async {
        tokio::join!(
            gateway.oneshot(request(Provider::OpenAi, payload.to_string())),
            mock
        )
    })
    .await
    .unwrap();
    assert_eq!(upload["model"], "second");
    assert_eq!(
        json_response(response.unwrap()).await,
        serde_json::from_str::<Value>(REPLACED_RESPONSE).unwrap()
    );
    let text = metrics.render(|_| 0);
    for (hook, result) in [("request", "allow"), ("response", "replace")] {
        assert_eq!(
            metrics::value(
                &text,
                &format!(
                    "narada_plugin_calls_total{{plugin=\"policy\",hook=\"{hook}\",result=\"{result}\"}}"
                )
            )
            .as_deref(),
            Some("1"),
            "{hook}"
        );
    }
}
