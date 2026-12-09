mod health;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

use axum::{
    Router,
    extract::{DefaultBodyLimit, MatchedPath, Request},
    http::{HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use tower_http::limit::RequestBodyLimitLayer;
use uuid::Uuid;

use crate::error::GatewayError;

const REQUEST_ID_HEADER: &str = "x-request-id";

#[derive(Clone, Default)]
pub(crate) struct Readiness(Arc<AtomicBool>);

impl Readiness {
    pub(crate) fn set_ready(&self, ready: bool) {
        self.0.store(ready, Ordering::Release);
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

pub(crate) fn router(readiness: Readiness, max_request_body_bytes: usize) -> Router {
    with_middleware(
        Router::new()
            .route("/health", get(health::health))
            .route("/ready", get(health::ready))
            .route("/version", get(health::version))
            .fallback(|| async { GatewayError::NotFound })
            .method_not_allowed_fallback(|| async { GatewayError::MethodNotAllowed })
            .with_state(readiness),
        max_request_body_bytes,
    )
}

fn with_middleware(router: Router, max_request_body_bytes: usize) -> Router {
    router
        // The global limit also applies to streamed consumers and is the
        // configured bound for Axum extractors.
        .layer(DefaultBodyLimit::disable())
        .layer(RequestBodyLimitLayer::new(max_request_body_bytes))
        .layer(middleware::from_fn(observe_request))
}

async fn observe_request(mut request: Request, next: Next) -> Response {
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

    let mut response = next.run(request).await;
    if response.status() == StatusCode::PAYLOAD_TOO_LARGE {
        *response.body_mut() = GatewayError::RequestBodyTooLarge
            .into_response()
            .into_body();
        response.headers_mut().remove(header::CONTENT_LENGTH);
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
    }
    if let Some(value) = request_id_header {
        response.headers_mut().insert(REQUEST_ID_HEADER, value);
    }

    tracing::info!(
        %request_id,
        method,
        route = route.as_ref().map(MatchedPath::as_str).unwrap_or_default(),
        status = response.status().as_u16(),
        duration_ms = started.elapsed().as_secs_f64() * 1_000.0,
        "HTTP request completed",
    );
    response
}

#[cfg(test)]
mod tests {
    use std::{
        io,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use axum::{
        Extension,
        body::{Body, Bytes, to_bytes},
        http::{HeaderMap, Request as HttpRequest},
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
    use crate::server::test_transport::connection;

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
        let app = router(readiness.clone(), 32);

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
    async fn routing_errors_include_an_id_and_preserve_allowed_methods() {
        let app = router(Readiness::default(), 32);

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
        let app = router(Readiness::default(), 4);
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

        let app = with_middleware(Router::new().route("/consume", post(consume)), 4);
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

    #[derive(Clone, Default)]
    struct LogBuffer(Arc<Mutex<Vec<u8>>>);

    impl io::Write for LogBuffer {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// Reruns the named test alone in a child test process and reports whether
    /// the caller is that child.
    ///
    /// Tracing caches callsite interest process-wide. While a test's scoped
    /// subscriber is the only registered dispatcher, a concurrent test thread
    /// that first reaches a callsite caches its interest from that thread's
    /// no-op default, which silently drops the scoped subscriber's events.
    fn is_isolated_child(test: &str) -> bool {
        const CHILD: &str = "NARADA_ISOLATED_TEST";
        if std::env::var_os(CHILD).is_some() {
            return true;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([test, "--exact", "--test-threads=1"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("test result: ok. 1 passed"),
            "isolated test failed\n{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        false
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
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(move || writer.clone())
            .finish();
        let app = with_middleware(Router::new().route("/items/{item}", post(route)), 128);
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
        let subscriber = tracing::Dispatch::new(subscriber);

        let (response, rejected) = async {
            let response = app.clone().oneshot(request).await.unwrap();
            let rejected = app.oneshot(extension_method).await.unwrap();
            (response, rejected)
        }
        .with_subscriber(subscriber)
        .await;
        let id = response_id(&response);
        let rejected_id = response_id(&rejected);
        let log = log.0.lock().unwrap();
        let text = std::str::from_utf8(&log).unwrap();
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
        let app = router(Readiness::default(), 32);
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

        let app = with_middleware(Router::new().route("/echo", get(echo)), 32);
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
        let app = router(Readiness::default(), 32);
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
        let app = router(Readiness::default(), 32);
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
        let app = router(Readiness::default(), 4);
        let request = HttpRequest::get("/health")
            .header(header::CONTENT_LENGTH, "4")
            .body(Body::from("1234"))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn oversized_body_response_is_a_consistent_json_document() {
        let app = router(Readiness::default(), 4);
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
