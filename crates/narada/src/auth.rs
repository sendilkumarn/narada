use std::{fmt, hint::black_box, sync::Arc};

use axum::{
    extract::{Request, State},
    http::header,
    middleware::Next,
    response::{IntoResponse, Response},
};

use crate::error::GatewayError;

/// The accepted gateway keys. Cheap to clone (`Arc` inside). `Debug` is redacted.
#[derive(Clone)]
pub(crate) struct GatewayKeys {
    keys: Arc<[Box<[u8]>]>,
}

impl GatewayKeys {
    pub(crate) fn new<I, K>(keys: I) -> Self
    where
        I: IntoIterator<Item = K>,
        K: AsRef<str>,
    {
        let keys = keys
            .into_iter()
            .map(|key| key.as_ref().as_bytes().to_vec().into_boxed_slice())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            keys: Arc::from(keys),
        }
    }

    /// Constant-time with respect to key contents; compares against every key.
    pub(crate) fn verify(&self, presented: &[u8]) -> bool {
        let mut matched = false;
        for key in self.keys.iter() {
            matched |= constant_time_eq(key, presented);
        }
        matched
    }
}

impl fmt::Debug for GatewayKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GatewayKeys")
            .field("count", &self.keys.len())
            .finish()
    }
}

/// Axum middleware for `middleware::from_fn_with_state(keys, require_gateway_key)`.
pub(crate) async fn require_gateway_key(
    State(keys): State<GatewayKeys>,
    mut request: Request,
    next: Next,
) -> Response {
    let mut auth_headers = request.headers().get_all(header::AUTHORIZATION).iter();
    let Some(header_value) = auth_headers.next() else {
        return GatewayError::Unauthorized.into_response();
    };
    if auth_headers.next().is_some() {
        return GatewayError::Unauthorized.into_response();
    }

    let Ok(header_str) = header_value.to_str() else {
        return GatewayError::Unauthorized.into_response();
    };
    let Some(token) = parse_bearer_token(header_str) else {
        return GatewayError::Unauthorized.into_response();
    };

    if !keys.verify(token.as_bytes()) {
        return GatewayError::Unauthorized.into_response();
    }

    request.headers_mut().remove(header::AUTHORIZATION);
    next.run(request).await
}

fn parse_bearer_token(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    if token.is_empty() || token.bytes().any(|byte| byte.is_ascii_whitespace()) {
        return None;
    }
    Some(token)
}

/// Compare two byte slices in constant time with respect to their contents.
///
/// The running time does not depend on where the first differing byte is:
/// every byte of `presented` is XORed against the corresponding byte of
/// `expected` (or `0` when out of bounds) and accumulated into `diff` without
/// early exit. Different lengths return `false`, while still iterating over
/// every byte of `presented`. `black_box` discourages the compiler from
/// short-circuiting the final check.
fn constant_time_eq(expected: &[u8], presented: &[u8]) -> bool {
    let mut diff = u8::from(expected.len() != presented.len());
    for (index, &byte) in presented.iter().enumerate() {
        let expected_byte = expected.get(index).copied().unwrap_or(0);
        diff |= byte ^ expected_byte;
    }
    black_box(diff) == 0
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::{
        Router,
        body::{Body, to_bytes},
        http::{HeaderValue, Request as HttpRequest, StatusCode},
        middleware,
        routing::post,
    };
    use serde_json::{Value, json};
    use tower::ServiceExt;

    use super::*;

    const FIRST_KEY: &str = "placeholder-gateway-key-0001";
    const SECOND_KEY: &str = "placeholder-gateway-key-0002";

    fn test_router(keys: GatewayKeys, hits: Arc<AtomicUsize>) -> Router {
        Router::new()
            .route(
                "/v1/chat/completions",
                post(move |request: Request| {
                    let hits = Arc::clone(&hits);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        assert!(
                            !request.headers().contains_key(header::AUTHORIZATION),
                            "authorization header must be stripped before reaching the handler"
                        );
                        StatusCode::OK
                    }
                }),
            )
            .route_layer(middleware::from_fn_with_state(keys, require_gateway_key))
    }

    async fn assert_unauthorized(response: Response) {
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            response.headers().get(header::WWW_AUTHENTICATE),
            Some(&HeaderValue::from_static("Bearer"))
        );
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            body,
            json!({
                "error": {
                    "code": "unauthorized",
                    "message": "Missing or invalid gateway API key"
                }
            })
        );
    }

    #[tokio::test]
    async fn valid_key_passes_and_strips_authorization_header() {
        let hits = Arc::new(AtomicUsize::new(0));
        let app = test_router(GatewayKeys::new([FIRST_KEY, SECOND_KEY]), Arc::clone(&hits));

        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header(header::AUTHORIZATION, format!("Bearer {FIRST_KEY}"))
            .body(Body::empty())
            .unwrap();

        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn second_of_several_keys_and_lowercase_scheme_are_accepted() {
        let hits = Arc::new(AtomicUsize::new(0));
        let app = test_router(GatewayKeys::new([FIRST_KEY, SECOND_KEY]), Arc::clone(&hits));

        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header(header::AUTHORIZATION, format!("bearer {SECOND_KEY}"))
            .body(Body::empty())
            .unwrap();

        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn invalid_authorization_headers_return_401_without_calling_handler() {
        let hits = Arc::new(AtomicUsize::new(0));
        let keys = GatewayKeys::new([FIRST_KEY, SECOND_KEY]);

        let invalid_values = [
            "Basic cGxhY2Vob2xkZXI=",
            "Bearer",
            "Bearer ",
            &format!("Bearer  {FIRST_KEY}"),
            &format!(" Bearer {FIRST_KEY}"),
            &format!("Bearer {FIRST_KEY} "),
            &format!("Bearer {FIRST_KEY} {SECOND_KEY}"),
            "Bearer placeholder-unknown-key-9999",
            &format!("Bearer {}", &FIRST_KEY[..FIRST_KEY.len() - 1]),
            &format!("Bearer {FIRST_KEY}x"),
        ];

        for value in invalid_values {
            let app = test_router(keys.clone(), Arc::clone(&hits));
            let request = HttpRequest::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::AUTHORIZATION, value)
                .body(Body::empty())
                .unwrap();

            let response = app.oneshot(request).await.unwrap();
            assert_unauthorized(response).await;
        }

        // Missing Authorization header.
        let app = test_router(keys.clone(), Arc::clone(&hits));
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .body(Body::empty())
            .unwrap();
        assert_unauthorized(app.oneshot(request).await.unwrap()).await;

        // Multiple Authorization headers.
        let app = test_router(keys.clone(), Arc::clone(&hits));
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header(header::AUTHORIZATION, format!("Bearer {FIRST_KEY}"))
            .header(header::AUTHORIZATION, format!("Bearer {SECOND_KEY}"))
            .body(Body::empty())
            .unwrap();
        assert_unauthorized(app.oneshot(request).await.unwrap()).await;

        // Non-UTF-8 Authorization header value.
        let app = test_router(keys, Arc::clone(&hits));
        let non_utf8 = HeaderValue::from_bytes(b"Bearer \xff\xfe").unwrap();
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header(header::AUTHORIZATION, non_utf8)
            .body(Body::empty())
            .unwrap();
        assert_unauthorized(app.oneshot(request).await.unwrap()).await;

        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn constant_time_eq_handles_equal_different_and_mismatched_lengths() {
        assert!(constant_time_eq(b"secret-key", b"secret-key"));
        assert!(constant_time_eq(b"", b""));
        assert!(!constant_time_eq(b"secret-key", b"Xecret-key"));
        assert!(!constant_time_eq(b"secret-key", b"secret-keX"));
        assert!(!constant_time_eq(b"secret-key", b"secret-ke"));
        assert!(!constant_time_eq(b"secret-key", b"secret-key-extra"));
        assert!(!constant_time_eq(b"secret-key", b""));
        assert!(!constant_time_eq(b"", b"secret-key"));
    }

    #[test]
    fn debug_of_gateway_keys_contains_no_key_material() {
        let keys = GatewayKeys::new([FIRST_KEY, SECOND_KEY]);
        let rendered = format!("{keys:?}");
        assert!(!rendered.contains(FIRST_KEY));
        assert!(!rendered.contains(SECOND_KEY));
        assert!(rendered.contains("GatewayKeys"));
    }
}
