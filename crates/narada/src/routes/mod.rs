mod health;
mod inference;

pub(crate) use inference::{Inference, InferenceSettings};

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
    Router,
    body::{Body, Bytes, HttpBody},
    extract::{DefaultBodyLimit, MatchedPath, Request, State},
    http::{HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use hyper::body::{Frame, SizeHint};
use tower_http::limit::RequestBodyLimitLayer;
use tracing::{Instrument, Span};
use uuid::Uuid;

use crate::{
    REQUEST_ID_HEADER,
    access::principal::Principal,
    error::GatewayError,
    observability::{
        metrics::{Listener, Metrics, RequestGuard},
        tracing as traces,
    },
    providers::capabilities::Operation,
    server::BodyTimeout,
};

/// A condition readiness also requires, such as a recent cluster heartbeat.
type ReadinessCheck = Arc<dyn Fn() -> bool + Send + Sync>;

/// Whether `/ready` answers `200`: the server is serving and, with a
/// cluster, the node's last successful heartbeat is within its TTL.
#[derive(Clone, Default)]
pub(crate) struct Readiness {
    serving: Arc<AtomicBool>,
    check: Option<ReadinessCheck>,
}

impl Readiness {
    /// Readiness that also requires `check`.
    pub(crate) fn with_check(mut self, check: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        self.check = Some(Arc::new(check));
        self
    }

    pub(crate) fn set_ready(&self, ready: bool) {
        self.serving.store(ready, Ordering::Release);
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.serving.load(Ordering::Acquire) && self.check.as_ref().is_none_or(|check| check())
    }
}

pub(crate) fn router(
    readiness: Readiness,
    max_request_body_bytes: usize,
    inference: Option<Inference>,
    metrics: &Arc<Metrics>,
) -> Router {
    let mut app = with_body_limit(
        Router::new()
            .route("/health", get(health::health))
            .route("/ready", get(health::ready))
            .route("/version", get(health::version))
            .fallback(|| async { GatewayError::NotFound })
            .method_not_allowed_fallback(|| async { GatewayError::MethodNotAllowed })
            .with_state(readiness),
        max_request_body_bytes,
    );
    if let Some(inference) = inference {
        app = inference.mount(app, max_request_body_bytes);
    }
    app.layer(middleware::from_fn_with_state(
        Arc::clone(metrics),
        observe_request,
    ))
}

fn with_body_limit(router: Router, max_request_body_bytes: usize) -> Router {
    router
        // The limit also applies to streamed consumers and is the
        // configured bound for Axum extractors.
        .layer(DefaultBodyLimit::disable())
        .layer(RequestBodyLimitLayer::new(max_request_body_bytes))
        .layer(middleware::from_fn(normalize_body_limit))
}

/// Marks provider responses whose HTTP status must survive body-limit normalization.
#[derive(Clone)]
struct UpstreamResponse;

/// Renders body limit rejections, and failures to read a body that timed
/// out, as gateway errors.
async fn normalize_body_limit(request: Request, next: Next) -> Response {
    let body_timeout = request.extensions().get::<BodyTimeout>().cloned();
    let response = next.run(request).await;
    // Whatever the handler made of the failed read, the client was too slow.
    if body_timeout.is_some_and(|timeout| timeout.expired())
        && response.extensions().get::<UpstreamResponse>().is_none()
    {
        return GatewayError::RequestTimeout.into_response();
    }
    if response.status() == StatusCode::PAYLOAD_TOO_LARGE
        && response.extensions().get::<UpstreamResponse>().is_none()
        && response.extensions().get::<GatewayError>().is_none()
    {
        return GatewayError::RequestBodyTooLarge.into_response();
    }
    response
}

async fn observe_request(
    State(metrics): State<Arc<Metrics>>,
    request: Request,
    next: Next,
) -> Response {
    observe(Listener::Inference, &metrics, request, next).await
}

/// Middleware for the admin listener: like the inference listener's request
/// log, with `listener = "admin"`.
pub(crate) async fn observe_admin_request(
    State(metrics): State<Arc<Metrics>>,
    request: Request,
    next: Next,
) -> Response {
    observe(Listener::Admin, &metrics, request, next).await
}

/// Assigns the request id, logs the completed request, and records its
/// metrics and, for inference requests, its server span. Never logs paths,
/// query strings, headers, or bodies: only the matched route template.
async fn observe(
    listener: Listener,
    metrics: &Arc<Metrics>,
    mut request: Request,
    next: Next,
) -> Response {
    let started = Instant::now();
    let request_id = Uuid::new_v4();
    // The string representation of a UUID is always a valid header value.
    let request_id_header = HeaderValue::try_from(request_id.to_string()).ok();
    request.headers_mut().remove(REQUEST_ID_HEADER);
    if let Some(value) = &request_id_header {
        request
            .headers_mut()
            .insert(REQUEST_ID_HEADER, value.clone());
    }
    request.extensions_mut().insert(request_id);
    let method = match *request.method() {
        Method::GET => "GET",
        Method::HEAD => "HEAD",
        Method::POST => "POST",
        Method::PUT => "PUT",
        Method::PATCH => "PATCH",
        Method::DELETE => "DELETE",
        Method::OPTIONS => "OPTIONS",
        Method::CONNECT => "CONNECT",
        Method::TRACE => "TRACE",
        // Extension methods can contain client-supplied values.
        _ => "OTHER",
    };
    let route = request.extensions().get::<MatchedPath>().cloned();
    let template = route.as_ref().map(MatchedPath::as_str);
    let mut guard = metrics.start_request(listener, method, template);
    let span = match template {
        Some(template)
            if listener == Listener::Inference
                && [
                    Operation::ChatCompletions,
                    Operation::Messages,
                    Operation::Embeddings,
                    Operation::Responses,
                ]
                .iter()
                .any(|operation| operation.path() == template) =>
        {
            traces::request_span(method, template, request_id, request.headers())
        }
        _ => Span::none(),
    };

    let mut response = next.run(request).instrument(span.clone()).await;
    if let Some(value) = request_id_header {
        response.headers_mut().insert(REQUEST_ID_HEADER, value);
    }

    // Identifiers are configuration, not secrets; the principal holds no key material.
    let principal = response.extensions().get::<Principal>();
    let status = response.status().as_u16();
    guard.set_status(status);
    traces::record_response(&span, status, principal);
    tracing::info!(
        %request_id,
        listener = (listener == Listener::Admin).then_some("admin"),
        method,
        route = route.as_ref().map(MatchedPath::as_str).unwrap_or_default(),
        status = response.status().as_u16(),
        duration_ms = started.elapsed().as_secs_f64() * 1_000.0,
        key_id = principal.map(Principal::key_id),
        organization = principal.and_then(Principal::organization),
        team = principal.and_then(Principal::team),
        "HTTP request completed",
    );
    // The request ends with its response body.
    response.map(|body| {
        Body::new(Observed {
            body,
            _guard: guard,
            _span: span,
        })
    })
}

/// A response body that ends its request's metrics and span when it ends
/// or is dropped.
struct Observed {
    body: Body,
    _guard: RequestGuard,
    _span: Span,
}

impl HttpBody for Observed {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        Pin::new(&mut self.body).poll_frame(cx)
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
    use std::time::Duration;

    use axum::{
        Extension,
        body::{Body, Bytes, to_bytes},
        http::{HeaderMap, Request as HttpRequest, header},
        routing::post,
    };
    use serde_json::{Value, json};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        time::timeout,
    };
    use tower::ServiceExt;
    use tracing::instrument::WithSubscriber;

    use super::*;
    use crate::{
        server::test_transport::connection,
        test_logs::{LogBuffer, is_isolated_child},
    };

    async fn request(app: &Router, method: Method, path: &str) -> Response {
        let request = HttpRequest::builder()
            .method(method)
            .uri(path)
            .body(Body::empty())
            .unwrap();
        app.clone().oneshot(request).await.unwrap()
    }

    async fn json_body(response: Response) -> Value {
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    fn response_id(response: &Response) -> Uuid {
        let id = Uuid::parse_str(response.headers()[REQUEST_ID_HEADER].to_str().unwrap()).unwrap();
        assert_eq!(id.get_version_num(), 4);
        id
    }

    #[tokio::test]
    async fn probes_and_version_follow_their_contracts() {
        let readiness = Readiness::default();
        let app = router(readiness.clone(), 32, None, &Arc::default());

        for (path, status, body) in [
            ("/health", StatusCode::OK, json!({"status": "ok"})),
            (
                "/ready",
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"status": "not_ready"}),
            ),
            (
                "/version",
                StatusCode::OK,
                json!({
                    "name": env!("CARGO_PKG_NAME"), "version": env!("CARGO_PKG_VERSION")
                }),
            ),
        ] {
            let response = request(&app, Method::GET, path).await;
            assert_eq!(response.status(), status);
            response_id(&response);
            assert_eq!(json_body(response).await, body);
        }

        readiness.set_ready(true);
        let ready = request(&app, Method::GET, "/ready").await;
        assert_eq!(ready.status(), StatusCode::OK);
        assert_eq!(json_body(ready).await, json!({"status": "ready"}));
    }

    #[tokio::test]
    async fn readiness_follows_its_check_and_health_does_not() {
        let healthy = Arc::new(AtomicBool::new(false));
        let check = Arc::clone(&healthy);
        let readiness = Readiness::default().with_check(move || check.load(Ordering::Acquire));
        let app = router(readiness.clone(), 32, None, &Arc::default());
        readiness.set_ready(true);
        let not_ready = request(&app, Method::GET, "/ready").await;
        assert_eq!(not_ready.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            request(&app, Method::GET, "/health").await.status(),
            StatusCode::OK
        );
        healthy.store(true, Ordering::Release);
        assert_eq!(
            request(&app, Method::GET, "/ready").await.status(),
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn routing_errors_include_an_id_and_preserve_allowed_methods() {
        let app = router(Readiness::default(), 32, None, &Arc::default());

        let missing = request(&app, Method::GET, "/absent").await;
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        let missing_id = response_id(&missing);
        assert_eq!(json_body(missing).await["error"]["code"], "not_found");

        let wrong_method = request(&app, Method::POST, "/health").await;
        assert_eq!(wrong_method.status(), StatusCode::METHOD_NOT_ALLOWED);
        let allow = wrong_method.headers()[header::ALLOW].to_str().unwrap();
        let allowed: Vec<_> = allow.split(',').map(str::trim).collect();
        assert_eq!(allowed.len(), 2);
        assert!(allowed.contains(&"GET"));
        assert!(allowed.contains(&"HEAD"));
        assert_ne!(response_id(&wrong_method), missing_id);
        assert_eq!(
            json_body(wrong_method).await["error"]["code"],
            "method_not_allowed"
        );
    }

    #[tokio::test]
    async fn content_length_limit_applies_before_routing_fallbacks() {
        let app = router(Readiness::default(), 4, None, &Arc::default());
        for path in ["/health", "/absent"] {
            let request = HttpRequest::get(path)
                .header(header::CONTENT_LENGTH, "5")
                .body(Body::from("12345"))
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
            response_id(&response);
            assert_eq!(
                json_body(response).await["error"]["code"],
                "request_body_too_large"
            );
        }
    }

    #[tokio::test]
    async fn streamed_requests_enforce_the_configured_boundary() {
        async fn consume(_: Bytes) -> StatusCode {
            StatusCode::NO_CONTENT
        }

        let app = with_body_limit(Router::new().route("/consume", post(consume)), 4).layer(
            middleware::from_fn_with_state(Arc::<Metrics>::default(), observe_request),
        );
        for (chunks, expected_status) in [
            ("2\r\n12\r\n2\r\n34\r\n0\r\n\r\n", "204"),
            ("2\r\n12\r\n3\r\n345\r\n0\r\n\r\n", "413"),
        ] {
            let (mut client, listener, _) = connection();
            let app = app.clone();
            let server = tokio::spawn(async move { axum::serve(listener, app).await });
            let response = timeout(Duration::from_secs(5), async {
                client
                    .write_all(
                        concat!(
                            "POST /consume HTTP/1.1\r\nHost: narada.test\r\n",
                            "Connection: close\r\nTransfer-Encoding: chunked\r\n\r\n"
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                client.write_all(chunks.as_bytes()).await.unwrap();
                let mut response = String::new();
                client.read_to_string(&mut response).await.unwrap();
                response
            })
            .await
            .unwrap();
            server.abort();
            let _ = server.await;

            assert!(
                response.starts_with(&format!("HTTP/1.1 {expected_status} ")),
                "{response}"
            );
            assert!(response.contains("\r\nx-request-id: "));
            if expected_status == "413" {
                assert!(response.contains("\"code\":\"request_body_too_large\""));
            }
        }
    }

    #[tokio::test]
    async fn request_logs_use_generated_ids_and_matched_routes() {
        async fn route(Extension(id): Extension<Uuid>, headers: HeaderMap) -> &'static str {
            assert_eq!(headers[REQUEST_ID_HEADER].to_str().unwrap(), id.to_string());
            "response-body-sentinel"
        }

        if !is_isolated_child("routes::tests::request_logs_use_generated_ids_and_matched_routes") {
            return;
        }
        let log = LogBuffer::default();
        let app = with_body_limit(Router::new().route("/items/{item}", post(route)), 128).layer(
            middleware::from_fn_with_state(Arc::<Metrics>::default(), observe_request),
        );
        let request = HttpRequest::post("/items/path-sentinel?query-sentinel")
            .header(REQUEST_ID_HEADER, "request-id-sentinel")
            .header(header::AUTHORIZATION, "authorization-sentinel")
            .header("x-custom", "custom-header-sentinel")
            .body(Body::from("request-body-sentinel"))
            .unwrap();

        let extension_method = HttpRequest::builder()
            .method(Method::from_bytes(b"METHODSENTINEL").unwrap())
            .uri("/items/path-sentinel")
            .body(Body::empty())
            .unwrap();

        let (response, rejected) = async {
            let response = app.clone().oneshot(request).await.unwrap();
            let rejected = app.oneshot(extension_method).await.unwrap();
            (response, rejected)
        }
        .with_subscriber(log.subscriber())
        .await;
        let id = response_id(&response);
        let rejected_id = response_id(&rejected);
        let text = log.text();
        let events: Vec<Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(events.len(), 2, "{text}");

        let fields = &events[0]["fields"];
        assert_eq!(fields["request_id"], id.to_string());
        assert_eq!(fields["method"], "POST");
        assert_eq!(fields["route"], "/items/{item}");
        assert_eq!(fields["status"], 200);
        assert!(fields["duration_ms"].as_f64().unwrap() >= 0.0);

        let fields = &events[1]["fields"];
        assert_eq!(fields["request_id"], rejected_id.to_string());
        assert_eq!(fields["method"], "OTHER");
        assert_eq!(fields["status"], 405);
        assert!(!text.contains("sentinel"), "{text}");
    }

    #[tokio::test]
    async fn head_requests_to_probes_succeed_without_a_body() {
        let app = router(Readiness::default(), 32, None, &Arc::default());
        let response = request(&app, Method::HEAD, "/health").await;
        assert_eq!(response.status(), StatusCode::OK);
        response_id(&response);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert!(body.is_empty());
    }

    #[tokio::test]
    async fn client_request_ids_are_replaced_and_ids_are_unique() {
        async fn echo(headers: HeaderMap) -> String {
            headers[REQUEST_ID_HEADER].to_str().unwrap().to_owned()
        }

        let app = with_body_limit(Router::new().route("/echo", get(echo)), 32).layer(
            middleware::from_fn_with_state(Arc::<Metrics>::default(), observe_request),
        );
        let mut seen = std::collections::HashSet::new();
        for _ in 0..3 {
            let request = HttpRequest::get("/echo")
                .header(REQUEST_ID_HEADER, "client-chosen-id")
                .header(REQUEST_ID_HEADER, "second-client-id")
                .body(Body::empty())
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            let id = response_id(&response);
            assert_eq!(
                response.headers().get_all(REQUEST_ID_HEADER).iter().count(),
                1
            );
            let handler_saw = to_bytes(response.into_body(), 1024).await.unwrap();
            assert_eq!(handler_saw, id.to_string().as_bytes());
            assert!(seen.insert(id), "request IDs must be unique");
        }
    }

    #[tokio::test]
    async fn every_management_route_rejects_other_methods() {
        let app = router(Readiness::default(), 32, None, &Arc::default());
        for path in ["/health", "/ready", "/version"] {
            for method in [Method::POST, Method::PUT, Method::DELETE, Method::PATCH] {
                let response = request(&app, method.clone(), path).await;
                assert_eq!(
                    response.status(),
                    StatusCode::METHOD_NOT_ALLOWED,
                    "{method} {path}"
                );
                response_id(&response);
                assert_eq!(
                    json_body(response).await,
                    json!({"error": {
                        "code": "method_not_allowed",
                        "message": "Method not allowed for this route",
                    }})
                );
            }
        }
    }

    #[tokio::test]
    async fn unknown_paths_of_any_method_are_not_found() {
        let app = router(Readiness::default(), 32, None, &Arc::default());
        for (method, path) in [
            (Method::GET, "/"),
            (Method::GET, "/health/"),
            (Method::GET, "/HEALTH"),
            (Method::POST, "/v1/chat/completions"),
        ] {
            let response = request(&app, method.clone(), path).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {path}");
            assert_eq!(
                json_body(response).await,
                json!({"error": {"code": "not_found", "message": "Route not found"}})
            );
        }
    }

    #[tokio::test]
    async fn bodies_within_the_limit_are_accepted() {
        let app = router(Readiness::default(), 4, None, &Arc::default());
        let request = HttpRequest::get("/health")
            .header(header::CONTENT_LENGTH, "4")
            .body(Body::from("1234"))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn oversized_body_response_is_a_consistent_json_document() {
        let app = router(Readiness::default(), 4, None, &Arc::default());
        let request = HttpRequest::get("/health")
            .header(header::CONTENT_LENGTH, "5")
            .body(Body::from("12345"))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        // The replaced body must not inherit the original body's length.
        let declared_length = response
            .headers()
            .get(header::CONTENT_LENGTH)
            .map(|length| length.to_str().unwrap().parse::<usize>().unwrap());
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        if let Some(length) = declared_length {
            assert_eq!(length, body.len());
        }
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"error": {
                "code": "request_body_too_large",
                "message": "Request body exceeds the configured limit",
            }})
        );
    }

    #[test]
    fn readiness_starts_false_and_is_shared_between_clones() {
        let readiness = Readiness::default();
        let clone = readiness.clone();
        assert!(!readiness.is_ready());
        clone.set_ready(true);
        assert!(readiness.is_ready());
        readiness.set_ready(false);
        assert!(!clone.is_ready());
    }
}
