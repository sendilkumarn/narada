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
    auth::{GatewayKeys, require_gateway_key},
    error::GatewayError,
    providers::openai::{self, OpenAi},
    transport::{Transport, TransportError},
};

#[derive(Clone)]
pub(crate) struct Inference {
    adapter: OpenAi,
    transport: Transport,
    keys: GatewayKeys,
}

impl Inference {
    pub(crate) fn new(adapter: OpenAi, transport: Transport, keys: GatewayKeys) -> Self {
        Self {
            adapter,
            transport,
            keys,
        }
    }

    pub(super) fn router(self, max_request_body_bytes: usize) -> Router {
        let auth = middleware::from_fn_with_state(
            crate::auth::GatewayAuth::new(
                self.keys.clone(),
                crate::auth::CredentialHeaders::Bearer,
            ),
            require_gateway_key,
        );
        super::with_body_limit(
            Router::new()
                .route(
                    "/v1/chat/completions",
                    post(chat_completions).route_layer(auth),
                )
                .method_not_allowed_fallback(|| async { GatewayError::MethodNotAllowed })
                .with_state(self),
            max_request_body_bytes,
        )
        .layer(middleware::from_fn_with_state(
            max_request_body_bytes,
            track_upload,
        ))
    }
}

#[derive(Clone)]
pub(super) struct NativeResponse;

async fn chat_completions(
    State(inference): State<Inference>,
    Extension(request_id): Extension<Uuid>,
    Extension(exceeded): Extension<UploadLimit>,
    request: Request,
) -> Result<Response, GatewayError> {
    let request = inference.adapter.request(request);
    let started = Instant::now();
    let result = inference.transport.send(request).await;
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
                provider = "openai",
                upstream_status = upstream.status().as_u16(),
                upstream_duration_ms,
                "Upstream exchange completed",
            );
            let (parts, incoming) = upstream.into_parts();
            let mut response = Response::new(Body::new(incoming));
            *response.status_mut() = parts.status;
            *response.headers_mut() = openai::response_headers(&parts.headers);
            response.extensions_mut().insert(NativeResponse);
            Ok(response)
        }
        Err(error) => {
            tracing::info!(
                %request_id,
                provider = "openai",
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

    use axum::{body::to_bytes, http::StatusCode};
    use http_body_util::BodyExt;
    use serde_json::Value;
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::{TcpListener, TcpStream},
        sync::{Notify, oneshot},
        time::timeout,
    };
    use tower::ServiceExt;
    use tracing::instrument::WithSubscriber;

    use super::*;
    use crate::{
        REQUEST_ID_HEADER,
        routes::{self, Readiness},
        server::test_transport::connection,
        test_logs::{LogBuffer, is_isolated_child},
        transport::TransportSettings,
    };

    const DEADLINE: Duration = Duration::from_secs(5);
    const GATEWAY_KEY: &str = "placeholder-gateway-key-sentinel";
    const PROVIDER_KEY: &str = "placeholder-provider-key-sentinel";
    const PATH: &str = "/v1/chat/completions";
    const FIRST_EVENT: &str = "data: first\n\n";
    const LAST_EVENT: &str = "data: [DONE]\n\n";

    fn app(address: SocketAddr, limit: usize, header_timeout: Duration) -> Router {
        let adapter = OpenAi::new(&format!("http://{address}/v1"), PROVIDER_KEY).unwrap();
        let transport = Transport::new(&TransportSettings {
            connect_timeout: DEADLINE,
            response_header_timeout: header_timeout,
            pool_idle_timeout: DEADLINE,
            pool_max_idle_per_host: 1,
        })
        .unwrap();
        routes::router(
            Readiness::default(),
            limit,
            Some(Inference::new(
                adapter,
                transport,
                GatewayKeys::new([GATEWAY_KEY]),
            )),
        )
    }

    fn request(body: impl Into<Body>) -> Request {
        Request::post(PATH)
            .header(header::AUTHORIZATION, format!("Bearer {GATEWAY_KEY}"))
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

    async fn assert_error(response: Response, status: StatusCode, code: &str) {
        assert_eq!(response.status(), status);
        if status == StatusCode::UNAUTHORIZED {
            assert_eq!(response.headers()[header::WWW_AUTHENTICATE], "Bearer");
        }
        let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["code"], code);
    }

    async fn passthrough(upstream_status: StatusCode) -> String {
        const UPLOAD: &[u8] = b"{ \"model\": \"request-body-sentinel\" }\n";
        const RESPONSE: &str =
            r#"{"error":{"message":"response-body-sentinel","type":"rate_limit_error"}}"#;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mock = tokio::spawn(async move {
            let (mut stream, head) = accept_request(&listener).await;
            let mut body = vec![0; UPLOAD.len()];
            stream.read_exact(&mut body).await.unwrap();
            assert_eq!(body, UPLOAD);

            let response = format!(
                "HTTP/1.1 {}\r\nContent-Type: application/json\r\nCache-Control: no-store\r\n\
                 Retry-After: 3\r\nX-RateLimit-Limit-Requests: 60\r\nX-RateLimit-Reset-Requests: 1s\r\n\
                 OpenAI-Organization: response-header-sentinel\r\nOpenAI-Processing-Ms: 17\r\n\
                 OpenAI-Version: 2020-10-01\r\nX-Request-ID: upstream-id-sentinel\r\n\
                 Set-Cookie: response-cookie-sentinel\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{RESPONSE}",
                upstream_status,
                RESPONSE.len(),
            );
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
            ("openai-organization", "organization-header-sentinel"),
            ("openai-project", "project-header-sentinel"),
            ("openai-beta", "beta-header-sentinel"),
            ("idempotency-key", "idempotency-header-sentinel"),
        ];
        let mut builder = Request::post(format!("{PATH}?query-sentinel=1"))
            .header(header::AUTHORIZATION, format!("Bearer {GATEWAY_KEY}"))
            .header(header::HOST, "host-sentinel.test")
            .header(header::COOKIE, "cookie-sentinel")
            .header(REQUEST_ID_HEADER, "client-id-sentinel")
            .header("x-forwarded-for", "forwarded-header-sentinel");
        for (name, value) in expected_headers {
            builder = builder.header(name, value);
        }
        let request = builder.body(Body::from(UPLOAD)).unwrap();
        let response = app(address, 1024, DEADLINE).oneshot(request).await.unwrap();
        assert_eq!(response.status(), upstream_status);
        let headers = response.headers();
        let request_id = headers[REQUEST_ID_HEADER].to_str().unwrap().to_owned();
        assert_eq!(Uuid::parse_str(&request_id).unwrap().get_version_num(), 4);
        for (name, value) in [
            ("content-type", "application/json"),
            ("cache-control", "no-store"),
            ("retry-after", "3"),
            ("x-ratelimit-limit-requests", "60"),
            ("x-ratelimit-reset-requests", "1s"),
            ("openai-organization", "response-header-sentinel"),
            ("openai-processing-ms", "17"),
            ("openai-version", "2020-10-01"),
            ("x-upstream-request-id", "upstream-id-sentinel"),
        ] {
            assert_eq!(headers[name], value);
        }
        assert!(!headers.contains_key(header::SET_COOKIE));
        assert!(!headers.contains_key(header::CONNECTION));
        assert_eq!(
            to_bytes(response.into_body(), 1024).await.unwrap(),
            RESPONSE
        );

        let head = mock.await.unwrap();
        let mut lines = head.split("\r\n");
        assert_eq!(lines.next().unwrap(), "POST /v1/chat/completions HTTP/1.1");
        let headers: axum::http::HeaderMap = lines
            .take_while(|line| !line.is_empty())
            .map(|line| {
                let (name, value) = line.split_once(':').unwrap();
                (
                    name.parse::<axum::http::HeaderName>().unwrap(),
                    value.trim().parse().unwrap(),
                )
            })
            .collect();
        for (name, value) in expected_headers {
            assert_eq!(headers[name], value);
        }
        assert_eq!(headers[header::HOST], address.to_string());
        assert_eq!(
            headers[header::AUTHORIZATION],
            format!("Bearer {PROVIDER_KEY}")
        );
        assert_eq!(headers[REQUEST_ID_HEADER], request_id);
        for dropped in ["cookie", "x-forwarded-for"] {
            assert!(!headers.contains_key(dropped));
        }
        assert!(!head.contains(GATEWAY_KEY));
        request_id
    }

    #[tokio::test]
    async fn native_status_headers_and_bodies_pass_through() {
        timeout(DEADLINE, async {
            passthrough(StatusCode::TOO_MANY_REQUESTS).await;
            passthrough(StatusCode::PAYLOAD_TOO_LARGE).await;
        })
        .await
        .unwrap();
    }

    async fn refused_connection() -> Response {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        app(address, 1024, DEADLINE)
            .oneshot(request(Body::empty()))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn refused_connections_return_a_sanitized_502() {
        let response = timeout(DEADLINE, refused_connection()).await.unwrap();
        assert_error(response, StatusCode::BAD_GATEWAY, "upstream_unavailable").await;
    }

    #[tokio::test]
    async fn malformed_response_headers_return_a_sanitized_502() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = app(listener.local_addr().unwrap(), 1024, DEADLINE);
        let mock = async {
            let (mut stream, _) = accept_request(&listener).await;
            stream
                .get_mut()
                .write_all(b"invalid HTTP\r\n\r\n")
                .await
                .unwrap();
        };
        let (response, ()) = timeout(DEADLINE, async {
            tokio::join!(gateway.oneshot(request(Body::empty())), mock)
        })
        .await
        .unwrap();
        assert_error(response.unwrap(), StatusCode::BAD_GATEWAY, "upstream_error").await;
    }

    #[tokio::test]
    async fn a_mock_that_withholds_headers_returns_a_504() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = app(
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
            let response = gateway.oneshot(request(Body::empty())).await.unwrap();
            finish.send(()).unwrap();
            assert_error(response, StatusCode::GATEWAY_TIMEOUT, "upstream_timeout").await;
        };
        timeout(DEADLINE, async { tokio::join!(mock, client) })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn ingress_rejections_never_open_an_upstream_connection() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let gateway = app(listener.local_addr().unwrap(), 4, DEADLINE);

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

        let bad_key = Request::post(PATH)
            .header(header::AUTHORIZATION, "Bearer placeholder-unknown-key")
            .body(Body::new(NeverRead))
            .unwrap();
        let response = gateway.clone().oneshot(bad_key).await.unwrap();
        assert_error(response, StatusCode::UNAUTHORIZED, "unauthorized").await;

        let mut oversized = request("12345");
        oversized
            .headers_mut()
            .insert(header::CONTENT_LENGTH, "5".parse().unwrap());
        let response = gateway.oneshot(oversized).await.unwrap();
        assert_error(
            response,
            StatusCode::PAYLOAD_TOO_LARGE,
            "request_body_too_large",
        )
        .await;
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[tokio::test]
    async fn disabled_inference_falls_back_to_not_found() {
        let response = routes::router(Readiness::default(), 1024, None)
            .oneshot(request(Body::empty()))
            .await
            .unwrap();
        assert_error(response, StatusCode::NOT_FOUND, "not_found").await;
    }

    #[tokio::test]
    async fn chunked_upload_streams_until_it_crosses_the_limit() {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = app(upstream.local_addr().unwrap(), 4, DEADLINE);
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
                        "POST {PATH} HTTP/1.1\r\nHost: narada.test\r\nAuthorization: Bearer {GATEWAY_KEY}\r\n\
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
            assert!(response.contains("\"code\":\"request_body_too_large\""));
        };
        timeout(DEADLINE, async { tokio::join!(mock, client) })
            .await
            .unwrap();
        server.abort();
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
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = app(listener.local_addr().unwrap(), 1024, DEADLINE);
        let release = Notify::new();
        let mock = async {
            let mut stream = start_sse(&listener).await;
            release.notified().await;
            write_event(stream.get_mut(), LAST_EVENT).await;
            stream.get_mut().write_all(b"0\r\n\r\n").await.unwrap();
        };
        let client = async {
            let response = gateway.oneshot(request(Body::empty())).await.unwrap();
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

    #[tokio::test]
    async fn disconnected_client_closes_the_upstream_socket_mid_stream() {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = app(upstream.local_addr().unwrap(), 1024, DEADLINE);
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
                "POST {PATH} HTTP/1.1\r\nHost: narada.test\r\nAuthorization: Bearer {GATEWAY_KEY}\r\nContent-Length: 0\r\n\r\n"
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

    #[tokio::test]
    async fn inference_logs_only_the_exchange_metadata() {
        if !is_isolated_child("routes::inference::tests::inference_logs_only_the_exchange_metadata")
        {
            return;
        }
        let log = LogBuffer::default();
        let (success_id, failure_id) = timeout(
            DEADLINE,
            async {
                let success_id = passthrough(StatusCode::TOO_MANY_REQUESTS).await;
                let failure = refused_connection().await;
                let failure_id = failure.headers()[REQUEST_ID_HEADER]
                    .to_str()
                    .unwrap()
                    .to_owned();
                (success_id, failure_id)
            }
            .with_subscriber(log.subscriber()),
        )
        .await
        .unwrap();

        let text = log.text();
        let exchanges: Vec<_> = text
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|event| event["fields"]["provider"] == "openai")
            .collect();
        assert_eq!(exchanges.len(), 2, "{text}");
        let success = &exchanges[0]["fields"];
        assert_eq!(success["request_id"], success_id);
        assert_eq!(success["upstream_status"], 429);
        assert!(success.get("error").is_none());
        let failure = &exchanges[1]["fields"];
        assert_eq!(failure["request_id"], failure_id);
        assert_eq!(failure["error"], "upstream_unavailable");
        assert!(failure.get("upstream_status").is_none());
        for event in exchanges {
            assert_eq!(event["level"], "INFO");
            assert!(event["fields"]["upstream_duration_ms"].as_f64().unwrap() >= 0.0);
        }
        assert!(!text.contains("sentinel"), "{text}");
        assert!(!text.contains("127.0.0.1"), "{text}");
    }
}
