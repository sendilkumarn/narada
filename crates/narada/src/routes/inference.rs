use std::{
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Instant,
};

use axum::{
    Extension, Router,
    body::{Body, Bytes, HttpBody},
    extract::{Request, State},
    http::header,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::post,
};
use hyper::body::{Frame, SizeHint};
use uuid::Uuid;

use crate::{
    auth::{CredentialHeaders, GatewayAuth, GatewayKeys, require_gateway_key},
    error::{ErrorDialect, GatewayError, apply_dialect},
    providers::{Adapter, capabilities::Provider},
    transport::{Transport, TransportError},
};

pub(crate) struct Inference {
    keys: GatewayKeys,
    providers: Vec<(Adapter, Transport)>,
}

impl Inference {
    pub(crate) fn new(keys: GatewayKeys, providers: Vec<(Adapter, Transport)>) -> Self {
        Self { keys, providers }
    }

    pub(super) fn mount(self, mut app: Router, max_request_body_bytes: usize) -> Router {
        for (adapter, transport) in self.providers {
            let provider = adapter.provider();
            let (credentials, dialect) = route_policy(provider);
            let auth = middleware::from_fn_with_state(
                GatewayAuth::new(self.keys.clone(), credentials),
                require_gateway_key,
            );

            let mut router = Router::new();
            for operation in provider.capabilities().operations {
                router = router.route(operation.path(), post(forward).route_layer(auth.clone()));
            }
            let router = router
                .method_not_allowed_fallback(|| async { GatewayError::MethodNotAllowed })
                .with_state((adapter, transport));
            let router = super::with_body_limit(router, max_request_body_bytes).layer(
                middleware::from_fn_with_state(max_request_body_bytes, track_upload),
            );
            let router = match dialect {
                ErrorDialect::Narada => router,
                ErrorDialect::Anthropic => {
                    router.route_layer(middleware::from_fn_with_state(dialect, apply_dialect))
                }
            };
            app = app.merge(router);
        }
        app
    }
}

fn route_policy(provider: Provider) -> (CredentialHeaders, ErrorDialect) {
    match provider {
        Provider::OpenAi => (CredentialHeaders::Bearer, ErrorDialect::Narada),
        Provider::Anthropic => (CredentialHeaders::BearerOrApiKey, ErrorDialect::Anthropic),
    }
}

#[derive(Clone)]
pub(super) struct NativeResponse;

async fn forward(
    State((adapter, transport)): State<(Adapter, Transport)>,
    Extension(request_id): Extension<Uuid>,
    Extension(exceeded): Extension<UploadLimit>,
    request: Request,
) -> Result<Response, GatewayError> {
    let request = adapter.request(request);
    let started = Instant::now();
    let result = transport.send(request).await;
    let upstream_duration_ms = started.elapsed().as_secs_f64() * 1_000.0;
    let result = if exceeded.0.load(Ordering::Acquire) {
        Err(GatewayError::RequestBodyTooLarge)
    } else {
        result.map_err(|error| match error {
            TransportError::Connect => GatewayError::UpstreamUnavailable,
            TransportError::Timeout => GatewayError::UpstreamTimeout,
            TransportError::Protocol => GatewayError::UpstreamError,
        })
    };

    match result {
        Ok(upstream) => {
            tracing::info!(
                %request_id,
                provider = adapter.provider().name(),
                upstream_status = upstream.status().as_u16(),
                upstream_duration_ms,
                "Upstream exchange completed",
            );
            let (parts, incoming) = upstream.into_parts();
            let mut response = Response::new(Body::new(incoming));
            *response.status_mut() = parts.status;
            *response.headers_mut() = adapter.response_headers(&parts.headers);
            response.extensions_mut().insert(NativeResponse);
            Ok(response)
        }
        Err(error) => {
            tracing::info!(
                %request_id,
                provider = adapter.provider().name(),
                error = error.code(),
                upstream_duration_ms,
                "Upstream exchange failed",
            );
            Err(error)
        }
    }
}

#[derive(Clone, Default)]
struct UploadLimit(Arc<AtomicBool>);

async fn track_upload(State(limit): State<usize>, request: Request, next: Next) -> Response {
    if request.body().size_hint().lower() > limit as u64 {
        return GatewayError::RequestBodyTooLarge.into_response();
    }

    // Observe frames before the shared body limit rejects them. Hyper reports
    // that rejection as an upstream protocol error when streaming an upload.
    let remaining = request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok()?.parse::<usize>().ok())
        .map_or(limit, |declared| limit.min(declared));
    let exceeded = UploadLimit::default();
    let mut request = request.map(|body| {
        Body::new(TrackedUpload {
            body,
            remaining,
            exceeded: exceeded.clone(),
        })
    });
    request.extensions_mut().insert(exceeded);
    next.run(request).await
}

struct TrackedUpload {
    body: Body,
    remaining: usize,
    exceeded: UploadLimit,
}

impl HttpBody for TrackedUpload {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let frame = std::task::ready!(Pin::new(&mut self.body).poll_frame(cx));
        if let Some(Ok(frame)) = &frame
            && let Some(data) = frame.data_ref()
        {
            if data.len() > self.remaining {
                self.exceeded.0.store(true, Ordering::Release);
            }
            self.remaining = self.remaining.saturating_sub(data.len());
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use std::{net::SocketAddr, time::Duration};

    use axum::{
        body::to_bytes,
        http::{HeaderMap, StatusCode, request::Builder},
    };
    use http_body_util::BodyExt;
    use serde_json::{Value, json};
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::{TcpListener, TcpSocket, TcpStream},
        sync::{Notify, oneshot},
        time::timeout,
    };
    use tower::ServiceExt;
    use tracing::instrument::WithSubscriber;

    use super::*;
    use crate::{
        REQUEST_ID_HEADER,
        providers::{anthropic::Anthropic, capabilities::Operation, openai::OpenAi},
        routes::{self, Readiness},
        server::test_transport::connection,
        test_logs::{LogBuffer, is_isolated_child},
        transport::TransportSettings,
    };

    const DEADLINE: Duration = Duration::from_secs(5);
    const GATEWAY_KEY: &str = "placeholder-gateway-key-sentinel";
    const PROVIDER_KEY: &str = "placeholder-provider-key-sentinel";
    const ANTHROPIC_KEY: &str = "placeholder-anthropic-key-sentinel";
    const PROVIDERS: [Provider; 2] = [Provider::OpenAi, Provider::Anthropic];
    const FIRST_EVENT: &str = "data: first\n\n";
    const LAST_EVENT: &str = "data: [DONE]\n\n";

    fn app_with_providers(
        providers: &[(Provider, SocketAddr)],
        limit: usize,
        header_timeout: Duration,
    ) -> Router {
        let providers = providers
            .iter()
            .map(|(provider, address)| {
                let adapter = match provider {
                    Provider::OpenAi => Adapter::OpenAi(
                        OpenAi::new(&format!("http://{address}/v1"), PROVIDER_KEY).unwrap(),
                    ),
                    Provider::Anthropic => Adapter::Anthropic(
                        Anthropic::new(&format!("http://{address}"), ANTHROPIC_KEY).unwrap(),
                    ),
                };
                let transport = Transport::new(&TransportSettings {
                    connect_timeout: DEADLINE,
                    response_header_timeout: header_timeout,
                    pool_idle_timeout: DEADLINE,
                    pool_max_idle_per_host: 1,
                })
                .unwrap();
                (adapter, transport)
            })
            .collect();
        routes::router(
            Readiness::default(),
            limit,
            Some(Inference::new(GatewayKeys::new([GATEWAY_KEY]), providers)),
        )
    }

    fn app(
        provider: Provider,
        address: SocketAddr,
        limit: usize,
        header_timeout: Duration,
    ) -> Router {
        app_with_providers(&[(provider, address)], limit, header_timeout)
    }

    fn path(provider: Provider) -> &'static str {
        match provider {
            Provider::OpenAi => Operation::ChatCompletions.path(),
            Provider::Anthropic => Operation::Messages.path(),
        }
    }

    fn credential(bearer: bool) -> (&'static str, String) {
        if bearer {
            ("authorization", format!("Bearer {GATEWAY_KEY}"))
        } else {
            ("x-api-key", GATEWAY_KEY.to_owned())
        }
    }

    fn authorized_request(provider: Provider, suffix: &str, bearer: bool) -> Builder {
        let (header, value) = credential(bearer);
        Request::post(format!("{}{suffix}", path(provider))).header(header, value)
    }

    fn request(provider: Provider, body: impl Into<Body>) -> Request {
        authorized_request(provider, "", provider == Provider::OpenAi)
            .body(body.into())
            .unwrap()
    }

    async fn read_head(stream: &mut BufReader<TcpStream>) -> String {
        let mut head = String::new();
        loop {
            assert_ne!(stream.read_line(&mut head).await.unwrap(), 0);
            if head.ends_with("\r\n\r\n") {
                return head;
            }
        }
    }

    async fn accept_request(listener: &TcpListener) -> (BufReader<TcpStream>, String) {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let head = read_head(&mut stream).await;
        (stream, head)
    }

    async fn assert_error(response: Response, provider: Provider, error: GatewayError) {
        let status = match error {
            GatewayError::NotFound => StatusCode::NOT_FOUND,
            GatewayError::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            GatewayError::RequestBodyTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            GatewayError::Unauthorized => StatusCode::UNAUTHORIZED,
            GatewayError::UpstreamUnavailable | GatewayError::UpstreamError => {
                StatusCode::BAD_GATEWAY
            }
            GatewayError::UpstreamTimeout => StatusCode::GATEWAY_TIMEOUT,
        };
        assert_eq!(response.status(), status);
        if error == GatewayError::Unauthorized {
            assert_eq!(response.headers()[header::WWW_AUTHENTICATE], "Bearer");
        }
        if error == GatewayError::MethodNotAllowed {
            assert_eq!(response.headers()[header::ALLOW], "POST");
        }
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_error_body(&bytes, provider, error);
    }

    fn assert_error_body(bytes: &[u8], provider: Provider, error: GatewayError) {
        use GatewayError::*;
        let (code, kind, message) = match error {
            NotFound => ("not_found", "not_found_error", "Route not found"),
            MethodNotAllowed => (
                "method_not_allowed",
                "invalid_request_error",
                "Method not allowed for this route",
            ),
            RequestBodyTooLarge => (
                "request_body_too_large",
                "request_too_large",
                "Request body exceeds the configured limit",
            ),
            Unauthorized => (
                "unauthorized",
                "authentication_error",
                "Missing or invalid gateway API key",
            ),
            UpstreamUnavailable => (
                "upstream_unavailable",
                "api_error",
                "Upstream is unavailable",
            ),
            UpstreamError => ("upstream_error", "api_error", "Upstream protocol error"),
            UpstreamTimeout => (
                "upstream_timeout",
                "timeout_error",
                "Upstream response timed out",
            ),
        };
        let expected = match provider {
            Provider::OpenAi => json!({"error": {"code": code, "message": message}}),
            Provider::Anthropic => {
                json!({"type": "error", "error": {"type": kind, "message": message}})
            }
        };
        let body: Value = serde_json::from_slice(bytes).unwrap();
        assert_eq!(body, expected);
    }

    fn parse_headers(head: &str) -> HeaderMap {
        head.lines()
            .skip(1)
            .take_while(|line| !line.is_empty())
            .map(|line| {
                let (name, value) = line.split_once(':').unwrap();
                (
                    name.parse::<axum::http::HeaderName>().unwrap(),
                    value.trim().parse().unwrap(),
                )
            })
            .collect()
    }

    async fn passthrough(provider: Provider, upstream_status: StatusCode, bearer: bool) -> String {
        const UPLOAD: &[u8] = b"{ \"model\": \"request-body-sentinel\" }\n";
        let (payload, upstream_id_header, request_headers, response_headers) = match provider {
            Provider::OpenAi => (
                r#"{"error":{"message":"response-body-sentinel","type":"rate_limit_error"}}"#,
                "x-request-id",
                &[
                    ("openai-organization", "organization-header-sentinel"),
                    ("openai-project", "project-header-sentinel"),
                    ("openai-beta", "beta-header-sentinel"),
                    ("idempotency-key", "idempotency-header-sentinel"),
                ][..],
                &[
                    ("x-ratelimit-limit-requests", "60"),
                    ("x-ratelimit-reset-requests", "1s"),
                    ("openai-organization", "response-header-sentinel"),
                    ("openai-processing-ms", "17"),
                    ("openai-version", "2020-10-01"),
                ][..],
            ),
            Provider::Anthropic => (
                r#"{"type":"error","error":{"type":"overloaded_error","message":"response-body-sentinel"}}"#,
                "request-id",
                &[
                    ("anthropic-version", "2023-06-01"),
                    ("anthropic-beta", "beta-header-sentinel"),
                ][..],
                &[
                    ("x-should-retry", "true"),
                    ("anthropic-ratelimit-requests-limit", "60"),
                    (
                        "anthropic-ratelimit-requests-reset",
                        "reset-header-sentinel",
                    ),
                ][..],
            ),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mock = tokio::spawn(async move {
            let (mut stream, head) = accept_request(&listener).await;
            let mut body = vec![0; UPLOAD.len()];
            stream.read_exact(&mut body).await.unwrap();
            assert_eq!(body, UPLOAD);

            let mut response = format!(
                "HTTP/1.1 {upstream_status}\r\nContent-Type: application/json\r\nCache-Control: no-store\r\n\
                 Retry-After: 3\r\n{upstream_id_header}: upstream-id-sentinel\r\n\
                 Set-Cookie: response-cookie-sentinel\r\nAnthropic-Organization-ID: response-org-sentinel\r\n\
                 Connection: close\r\nContent-Length: {}\r\n",
                payload.len(),
            );
            for (name, value) in response_headers {
                response.push_str(&format!("{name}: {value}\r\n"));
            }
            response.push_str("\r\n");
            response.push_str(payload);
            stream
                .get_mut()
                .write_all(response.as_bytes())
                .await
                .unwrap();
            head
        });

        let expected_headers = [
            ("content-type", "application/json"),
            ("accept", "application/json"),
        ]
        .into_iter()
        .chain(request_headers.iter().copied());
        let mut builder = authorized_request(provider, "?query-sentinel=1", bearer)
            .header(header::HOST, "host-sentinel.test")
            .header(header::COOKIE, "cookie-sentinel")
            .header(REQUEST_ID_HEADER, "client-id-sentinel")
            .header("x-forwarded-for", "forwarded-header-sentinel")
            .header("x-stainless-lang", "stainless-lang-sentinel")
            .header("x-stainless-retry-count", "stainless-retry-sentinel");
        for (name, value) in expected_headers.clone() {
            builder = builder.header(name, value);
        }
        let request = builder.body(Body::from(UPLOAD)).unwrap();
        let response = app(provider, address, 1024, DEADLINE)
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), upstream_status);
        let headers = response.headers();
        let request_id = headers[REQUEST_ID_HEADER].to_str().unwrap().to_owned();
        assert_eq!(Uuid::parse_str(&request_id).unwrap().get_version_num(), 4);
        for (name, value) in [
            ("content-type", "application/json"),
            ("cache-control", "no-store"),
            ("retry-after", "3"),
            ("x-upstream-request-id", "upstream-id-sentinel"),
        ]
        .into_iter()
        .chain(response_headers.iter().copied())
        {
            assert_eq!(headers[name], value);
        }
        for dropped in [
            "set-cookie",
            "connection",
            "anthropic-organization-id",
            "request-id",
        ] {
            assert!(!headers.contains_key(dropped), "{dropped}");
        }
        assert_eq!(to_bytes(response.into_body(), 1024).await.unwrap(), payload);

        let head = mock.await.unwrap();
        assert_eq!(
            head.lines().next().unwrap(),
            format!("POST {} HTTP/1.1", path(provider))
        );
        let headers = parse_headers(&head);
        for (name, value) in expected_headers {
            assert_eq!(headers[name], value);
        }
        assert_eq!(headers[header::HOST], address.to_string());
        match provider {
            Provider::OpenAi => {
                assert_eq!(
                    headers[header::AUTHORIZATION],
                    format!("Bearer {PROVIDER_KEY}")
                );
                assert!(!headers.contains_key("x-api-key"));
            }
            Provider::Anthropic => {
                assert!(headers.get_all("x-api-key").iter().eq([ANTHROPIC_KEY]));
                assert!(!headers.contains_key(header::AUTHORIZATION));
            }
        }
        assert_eq!(headers[REQUEST_ID_HEADER], request_id);
        for dropped in [
            "cookie",
            "x-forwarded-for",
            "x-stainless-lang",
            "x-stainless-retry-count",
        ] {
            assert!(!headers.contains_key(dropped));
        }
        assert!(!head.contains(GATEWAY_KEY));
        request_id
    }

    #[tokio::test]
    async fn native_status_headers_and_bodies_pass_through() {
        timeout(DEADLINE, async {
            passthrough(Provider::OpenAi, StatusCode::TOO_MANY_REQUESTS, true).await;
            passthrough(Provider::OpenAi, StatusCode::PAYLOAD_TOO_LARGE, true).await;
            passthrough(
                Provider::Anthropic,
                StatusCode::from_u16(529).unwrap(),
                false,
            )
            .await;
            passthrough(Provider::Anthropic, StatusCode::PAYLOAD_TOO_LARGE, true).await;
            passthrough(Provider::Anthropic, StatusCode::UNAUTHORIZED, false).await;
        })
        .await
        .unwrap();
    }

    async fn refused_connection(provider: Provider) -> Response {
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        app(provider, socket.local_addr().unwrap(), 1024, DEADLINE)
            .oneshot(request(provider, Body::empty()))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn refused_connections_return_a_sanitized_502() {
        for provider in PROVIDERS {
            let response = timeout(DEADLINE, refused_connection(provider))
                .await
                .unwrap();
            assert_error(response, provider, GatewayError::UpstreamUnavailable).await;
        }
    }

    #[tokio::test]
    async fn malformed_response_headers_return_a_sanitized_502() {
        for provider in PROVIDERS {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let gateway = app(provider, listener.local_addr().unwrap(), 1024, DEADLINE);
            let mock = async {
                let (mut stream, _) = accept_request(&listener).await;
                stream
                    .get_mut()
                    .write_all(b"invalid HTTP\r\n\r\n")
                    .await
                    .unwrap();
            };
            let (response, ()) = timeout(DEADLINE, async {
                tokio::join!(gateway.oneshot(request(provider, Body::empty())), mock)
            })
            .await
            .unwrap();
            assert_error(response.unwrap(), provider, GatewayError::UpstreamError).await;
        }
    }

    #[tokio::test]
    async fn a_mock_that_withholds_headers_returns_a_504() {
        for provider in PROVIDERS {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let gateway = app(
                provider,
                listener.local_addr().unwrap(),
                1024,
                Duration::from_millis(500),
            );
            let (finish, held) = oneshot::channel();
            let mock = async {
                let (stream, _) = accept_request(&listener).await;
                held.await.unwrap();
                drop(stream);
            };
            let client = async {
                let response = gateway
                    .oneshot(request(provider, Body::empty()))
                    .await
                    .unwrap();
                finish.send(()).unwrap();
                assert_error(response, provider, GatewayError::UpstreamTimeout).await;
            };
            timeout(DEADLINE, async { tokio::join!(mock, client) })
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn ingress_rejections_never_open_an_upstream_connection() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let gateway = app_with_providers(
            &[(Provider::OpenAi, address), (Provider::Anthropic, address)],
            4,
            DEADLINE,
        );

        struct NeverRead;
        impl HttpBody for NeverRead {
            type Data = Bytes;
            type Error = std::io::Error;

            fn poll_frame(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
                panic!("unexpected body poll");
            }
        }

        for provider in PROVIDERS {
            let bad_key = Request::post(path(provider))
                .header(header::AUTHORIZATION, "Bearer placeholder-unknown-key")
                .body(Body::new(NeverRead))
                .unwrap();
            let mut declared = request(provider, Body::new(NeverRead));
            declared
                .headers_mut()
                .insert(header::CONTENT_LENGTH, "5".parse().unwrap());
            let wrong_method = Request::get(path(provider)).body(Body::empty()).unwrap();

            for (request, error) in [
                (bad_key, GatewayError::Unauthorized),
                (declared, GatewayError::RequestBodyTooLarge),
                (
                    request(provider, "12345"),
                    GatewayError::RequestBodyTooLarge,
                ),
                (wrong_method, GatewayError::MethodNotAllowed),
            ] {
                let response = gateway.clone().oneshot(request).await.unwrap();
                assert_error(response, provider, error).await;
            }
        }

        let api_key_only = authorized_request(Provider::OpenAi, "", false)
            .body(Body::new(NeverRead))
            .unwrap();
        let response = gateway.oneshot(api_key_only).await.unwrap();
        assert_error(response, Provider::OpenAi, GatewayError::Unauthorized).await;

        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[tokio::test]
    async fn disabled_inference_falls_back_to_not_found() {
        let gateway = routes::router(Readiness::default(), 1024, None);
        for provider in PROVIDERS {
            let response = gateway
                .clone()
                .oneshot(request(provider, Body::empty()))
                .await
                .unwrap();
            assert_error(response, Provider::OpenAi, GatewayError::NotFound).await;
        }
    }

    #[tokio::test]
    async fn each_enabled_provider_routes_to_its_own_upstream() {
        let openai = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let anthropic = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = app_with_providers(
            &[
                (Provider::OpenAi, openai.local_addr().unwrap()),
                (Provider::Anthropic, anthropic.local_addr().unwrap()),
            ],
            1024,
            DEADLINE,
        );

        timeout(DEADLINE, async {
            for (provider, listener) in
                [(Provider::OpenAi, openai), (Provider::Anthropic, anthropic)]
            {
                let mock = async {
                    let (mut stream, head) = accept_request(&listener).await;
                    assert_eq!(
                        head.lines().next().unwrap(),
                        format!("POST {} HTTP/1.1", path(provider))
                    );
                    let upstream = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                        provider.name().len(),
                        provider.name(),
                    );
                    stream
                        .get_mut()
                        .write_all(upstream.as_bytes())
                        .await
                        .unwrap();
                };
                let (response, ()) = tokio::join!(
                    gateway.clone().oneshot(request(provider, Body::empty())),
                    mock,
                );
                let response = response.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(
                    to_bytes(response.into_body(), 1024).await.unwrap(),
                    provider.name()
                );
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn only_declared_operations_of_enabled_providers_are_mounted() {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        for (enabled, disabled) in [
            (Provider::OpenAi, Provider::Anthropic),
            (Provider::Anthropic, Provider::OpenAi),
        ] {
            let gateway = app(enabled, upstream.local_addr().unwrap(), 1024, DEADLINE);
            for operation in enabled.capabilities().operations {
                let response = gateway
                    .clone()
                    .oneshot(Request::get(operation.path()).body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_error(response, enabled, GatewayError::MethodNotAllowed).await;
            }
            for path in [path(disabled), "/v1/messages/count_tokens", "/v1/models"] {
                let response = gateway
                    .clone()
                    .oneshot(Request::post(path).body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_error(response, Provider::OpenAi, GatewayError::NotFound).await;
            }
        }
    }

    #[tokio::test]
    async fn chunked_upload_streams_until_it_crosses_the_limit() {
        for provider in PROVIDERS {
            let path = path(provider);
            let (credential_header, key) = credential(provider == Provider::OpenAi);
            let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let gateway = app(provider, upstream.local_addr().unwrap(), 4, DEADLINE);
            let (mut client, listener, _) = connection();
            let server = tokio::spawn(async move { axum::serve(listener, gateway).await });
            let (received, first_chunk_received) = oneshot::channel();
            let mock = async {
                let (mut stream, head) = accept_request(&upstream).await;
                assert!(head.contains("transfer-encoding: chunked\r\n"));
                let mut first_chunk = [0; 7];
                stream.read_exact(&mut first_chunk).await.unwrap();
                assert_eq!(&first_chunk, b"2\r\n12\r\n");
                received.send(()).unwrap();
                assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
            };
            let client = async {
                client
                    .write_all(
                        format!(
                            "POST {path} HTTP/1.1\r\nHost: narada.test\r\n{credential_header}: {key}\r\n\
                             Connection: close\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n12\r\n"
                        ).as_bytes(),
                    )
                    .await
                    .unwrap();
                first_chunk_received.await.unwrap();
                client.write_all(b"3\r\n345\r\n0\r\n\r\n").await.unwrap();
                let mut response = String::new();
                client.read_to_string(&mut response).await.unwrap();
                assert!(response.starts_with("HTTP/1.1 413 "), "{response}");
                let (_, body) = response.split_once("\r\n\r\n").unwrap();
                assert_error_body(body.as_bytes(), provider, GatewayError::RequestBodyTooLarge);
            };
            timeout(DEADLINE, async { tokio::join!(mock, client) })
                .await
                .unwrap();
            server.abort();
        }
    }

    async fn write_event(stream: &mut TcpStream, event: &str) {
        let frame = format!("{:x}\r\n{event}\r\n", event.len());
        stream.write_all(frame.as_bytes()).await.unwrap();
    }

    async fn start_sse(listener: &TcpListener) -> BufReader<TcpStream> {
        let (mut stream, _) = accept_request(listener).await;
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
            .await
            .unwrap();
        write_event(stream.get_mut(), FIRST_EVENT).await;
        stream
    }

    #[tokio::test]
    async fn client_reads_the_first_event_before_upstream_finishes() {
        for provider in PROVIDERS {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let gateway = app(provider, listener.local_addr().unwrap(), 1024, DEADLINE);
            let release = Notify::new();
            let mock = async {
                let mut stream = start_sse(&listener).await;
                release.notified().await;
                write_event(stream.get_mut(), LAST_EVENT).await;
                stream.get_mut().write_all(b"0\r\n\r\n").await.unwrap();
            };
            let client = async {
                let response = gateway
                    .oneshot(request(provider, Body::empty()))
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(
                    response.headers()[header::CONTENT_TYPE],
                    "text/event-stream"
                );
                let mut body = response.into_body();
                let mut first = Vec::new();
                while first.len() < FIRST_EVENT.len() {
                    first.extend(body.frame().await.unwrap().unwrap().into_data().unwrap());
                }
                assert_eq!(first, FIRST_EVENT.as_bytes());
                release.notify_one();
                assert_eq!(to_bytes(body, 1024).await.unwrap(), LAST_EVENT);
            };
            timeout(DEADLINE, async { tokio::join!(mock, client) })
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn disconnected_client_closes_the_upstream_socket_mid_stream() {
        for provider in PROVIDERS {
            let path = path(provider);
            let (credential_header, key) = credential(provider == Provider::OpenAi);
            let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let gateway = app(provider, upstream.local_addr().unwrap(), 1024, DEADLINE);
            let (client, listener, _) = connection();
            let server = tokio::spawn(async move { axum::serve(listener, gateway).await });
            let (dropped, client_dropped) = oneshot::channel();
            let mock = async {
                let mut stream = start_sse(&upstream).await;
                client_dropped.await.unwrap();
                assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
            };
            let client = async {
                let mut client = BufReader::new(client);
                client.get_mut().write_all(format!(
                    "POST {path} HTTP/1.1\r\nHost: narada.test\r\n{credential_header}: {key}\r\nContent-Length: 0\r\n\r\n"
                ).as_bytes()).await.unwrap();
                let mut response = Vec::new();
                let last_line = format!("{FIRST_EVENT}\r\n");
                while !response.ends_with(last_line.as_bytes()) {
                    assert_ne!(client.read_until(b'\n', &mut response).await.unwrap(), 0);
                }
                assert!(response.starts_with(b"HTTP/1.1 200 "));
                drop(client);
                dropped.send(()).unwrap();
            };
            timeout(DEADLINE, async { tokio::join!(mock, client) })
                .await
                .unwrap();
            server.abort();
        }
    }

    #[tokio::test]
    async fn inference_logs_only_the_exchange_metadata() {
        if !is_isolated_child("routes::inference::tests::inference_logs_only_the_exchange_metadata")
        {
            return;
        }
        let log = LogBuffer::default();
        let statuses = [
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::from_u16(529).unwrap(),
        ];
        let exchanges = timeout(
            DEADLINE,
            async {
                let mut exchanges = Vec::new();
                for (provider, status) in PROVIDERS.into_iter().zip(statuses) {
                    let success_id =
                        passthrough(provider, status, provider == Provider::OpenAi).await;
                    let failure = refused_connection(provider).await;
                    let failure_id = failure.headers()[REQUEST_ID_HEADER]
                        .to_str()
                        .unwrap()
                        .to_owned();
                    exchanges.push((provider, status, success_id, failure_id));
                }
                exchanges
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
        for (provider, status, success_id, failure_id) in exchanges {
            let exchanges: Vec<_> = events
                .iter()
                .filter(|event| event["fields"]["provider"] == provider.name())
                .collect();
            assert_eq!(exchanges.len(), 2, "{text}");
            let success = &exchanges[0]["fields"];
            assert_eq!(success["request_id"], success_id);
            assert_eq!(success["upstream_status"], status.as_u16());
            assert!(success.get("error").is_none());
            let failure = &exchanges[1]["fields"];
            assert_eq!(failure["request_id"], failure_id);
            assert_eq!(failure["error"], "upstream_unavailable");
            assert!(failure.get("upstream_status").is_none());
            for event in exchanges {
                assert_eq!(event["level"], "INFO");
                assert!(event["fields"]["upstream_duration_ms"].as_f64().unwrap() >= 0.0);
            }
        }
        assert!(!text.contains("sentinel"), "{text}");
        assert!(!text.contains("127.0.0.1"), "{text}");
    }
}
