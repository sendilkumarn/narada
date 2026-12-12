use std::{fmt, hint::black_box, sync::Arc, time::SystemTime};

use axum::{
    extract::{Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use uuid::Uuid;

use crate::{
    access::{keys::KeyStore, principal::Principal},
    control::snapshot::Snapshot,
    error::GatewayError,
    observability::metrics::{Denial, Listener, Metrics},
    providers::capabilities::Operation,
};

const X_API_KEY: HeaderName = HeaderName::from_static("x-api-key");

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

/// Static and virtual gateway keys and the clock used for key expiry.
/// Cheap to clone (`Arc` inside). `Debug` is redacted.
#[derive(Clone)]
pub(crate) struct Authenticator {
    static_keys: GatewayKeys,
    virtual_keys: Arc<KeyStore>,
    clock: fn() -> SystemTime,
}

impl Authenticator {
    pub(crate) fn new(static_keys: GatewayKeys, virtual_keys: KeyStore) -> Self {
        Self {
            static_keys,
            virtual_keys: Arc::new(virtual_keys),
            clock: SystemTime::now,
        }
    }

    /// Replaces the clock that decides key expiry.
    #[cfg(test)]
    pub(crate) fn with_clock(mut self, clock: fn() -> SystemTime) -> Self {
        self.clock = clock;
        self
    }

    /// Whether any virtual key's effective policy restricts models.
    #[cfg(test)]
    pub(crate) fn restricts_models(&self) -> bool {
        self.virtual_keys.restricts_models()
    }

    /// Returns the principal of `token` among this authenticator's keys.
    #[cfg(test)]
    fn authenticate(&self, token: &[u8]) -> Option<Principal> {
        self.authenticate_with(&self.virtual_keys, token)
    }

    /// Returns the principal of `token` among the static keys and
    /// `virtual_keys`. Both the virtual key lookup and the constant-time
    /// comparison against every static key always run; a static key is used
    /// only when no active virtual key matches.
    fn authenticate_with(&self, virtual_keys: &KeyStore, token: &[u8]) -> Option<Principal> {
        let virtual_key = virtual_keys.authenticate(token, (self.clock)());
        let static_key = self.static_keys.verify(token);
        match (virtual_key, static_key) {
            (Some(principal), _) => Some(principal),
            (None, true) => Some(Principal::static_key()),
            (None, false) => None,
        }
    }
}

impl fmt::Debug for Authenticator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Authenticator")
            .field("static_keys", &self.static_keys)
            .field("virtual_keys", &self.virtual_keys.len())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CredentialHeaders {
    /// `Authorization: Bearer <key>` only (OpenAI route).
    Bearer,
    /// `Authorization: Bearer <key>` or `x-api-key: <key>` (Anthropic route).
    BearerOrApiKey,
}

#[derive(Clone, Debug)]
pub(crate) struct GatewayAuth {
    authenticator: Authenticator,
    accepted: CredentialHeaders,
    operation: Option<Operation>,
    metrics: Arc<Metrics>,
}

impl GatewayAuth {
    pub(crate) fn new(
        authenticator: Authenticator,
        accepted: CredentialHeaders,
        operation: Operation,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            authenticator,
            accepted,
            operation: Some(operation),
            metrics,
        }
    }

    /// Authenticates any valid gateway key without requiring a specific
    /// inference route permission (used by `GET /v1/models`).
    pub(crate) fn any_route(
        authenticator: Authenticator,
        accepted: CredentialHeaders,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            authenticator,
            accepted,
            operation: None,
            metrics,
        }
    }
}

/// Axum middleware for `middleware::from_fn_with_state(auth, require_gateway_key)`.
///
/// Authenticates the request, checks the route against the principal's
/// policy before the body is read, strips the gateway credentials, and
/// carries the principal as a request and a response extension. Virtual
/// keys come from the request's [`Snapshot`] when it carries one, and from
/// the authenticator otherwise.
pub(crate) async fn require_gateway_key(
    State(auth): State<GatewayAuth>,
    mut request: Request,
    next: Next,
) -> Response {
    let snapshot = request.extensions().get::<Arc<Snapshot>>();
    let virtual_keys = snapshot.map_or(&*auth.authenticator.virtual_keys, |snapshot| {
        snapshot.virtual_keys()
    });
    let Some(principal) = extract_token(request.headers(), auth.accepted).and_then(|token| {
        auth.authenticator
            .authenticate_with(virtual_keys, token.as_bytes())
    }) else {
        auth.metrics.auth_failed(Listener::Inference);
        return GatewayError::Unauthorized.into_response();
    };

    let route_allowed = auth
        .operation
        .is_none_or(|operation| principal.policy().allows_route(operation));
    let mut response = if route_allowed {
        request.headers_mut().remove(header::AUTHORIZATION);
        request.headers_mut().remove(&X_API_KEY);
        request.extensions_mut().insert(principal.clone());
        next.run(request).await
    } else {
        log_denied(
            &auth.metrics,
            request.extensions().get::<Uuid>(),
            &principal,
            Denial::Route,
        );
        GatewayError::RouteNotPermitted.into_response()
    };
    response.extensions_mut().insert(principal);
    response
}

/// Logs and counts an authorization denial. The denied value itself is
/// never logged.
pub(crate) fn log_denied(
    metrics: &Metrics,
    request_id: Option<&Uuid>,
    principal: &Principal,
    reason: Denial,
) {
    metrics.permission_denied(reason);
    tracing::info!(
        request_id = request_id.map(tracing::field::display),
        key_id = principal.key_id(),
        reason = reason.as_str(),
        "Request denied",
    );
}

pub(crate) fn extract_token(headers: &HeaderMap, accepted: CredentialHeaders) -> Option<&str> {
    match accepted {
        CredentialHeaders::Bearer => {
            let value = single_header_opt(headers, &header::AUTHORIZATION)??;
            parse_bearer_token(value.to_str().ok()?)
        }
        CredentialHeaders::BearerOrApiKey => {
            let auth = single_header_opt(headers, &header::AUTHORIZATION)?;
            let api_key = single_header_opt(headers, &X_API_KEY)?;
            match (auth, api_key) {
                (Some(value), None) => parse_bearer_token(value.to_str().ok()?),
                (None, Some(value)) => parse_api_key(value.to_str().ok()?),
                (None, None) | (Some(_), Some(_)) => None,
            }
        }
    }
}

fn single_header_opt<'a>(
    headers: &'a HeaderMap,
    name: &HeaderName,
) -> Option<Option<&'a HeaderValue>> {
    let mut values = headers.get_all(name).iter();
    let first = values.next();
    if values.next().is_some() {
        return None;
    }
    Some(first)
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

fn parse_api_key(value: &str) -> Option<&str> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_graphic()) {
        return None;
    }
    Some(value)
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
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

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
    use crate::access::{
        keys::{VirtualKey, digest, to_hex},
        policy::{Policy, Rules},
    };

    const FIRST_KEY: &str = "placeholder-gateway-key-0001";
    const SECOND_KEY: &str = "placeholder-gateway-key-0002";

    fn test_router(
        keys: GatewayKeys,
        accepted: CredentialHeaders,
        hits: Arc<AtomicUsize>,
    ) -> Router {
        let auth = GatewayAuth::new(
            Authenticator::new(keys, KeyStore::default()),
            accepted,
            Operation::ChatCompletions,
            Arc::default(),
        );
        Router::new()
            .route(
                "/v1/inference",
                post(move |request: Request| {
                    let hits = Arc::clone(&hits);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        assert!(
                            !request.headers().contains_key(header::AUTHORIZATION),
                            "authorization header must be stripped before reaching the handler"
                        );
                        assert!(
                            !request.headers().contains_key(&X_API_KEY),
                            "x-api-key header must be stripped before reaching the handler"
                        );
                        StatusCode::OK
                    }
                }),
            )
            .route_layer(middleware::from_fn_with_state(auth, require_gateway_key))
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
        let app = test_router(
            GatewayKeys::new([FIRST_KEY, SECOND_KEY]),
            CredentialHeaders::Bearer,
            Arc::clone(&hits),
        );

        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/inference")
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
        let app = test_router(
            GatewayKeys::new([FIRST_KEY, SECOND_KEY]),
            CredentialHeaders::Bearer,
            Arc::clone(&hits),
        );

        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/inference")
            .header(header::AUTHORIZATION, format!("bearer {SECOND_KEY}"))
            .body(Body::empty())
            .unwrap();

        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn bearer_mode_rejects_x_api_key_alone_and_strips_it_when_bearer_succeeds() {
        let hits = Arc::new(AtomicUsize::new(0));
        let keys = GatewayKeys::new([FIRST_KEY, SECOND_KEY]);

        let app = test_router(keys.clone(), CredentialHeaders::Bearer, Arc::clone(&hits));
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/inference")
            .header("x-api-key", FIRST_KEY)
            .body(Body::empty())
            .unwrap();
        assert_unauthorized(app.oneshot(request).await.unwrap()).await;
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        let app = test_router(keys, CredentialHeaders::Bearer, Arc::clone(&hits));
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/inference")
            .header(header::AUTHORIZATION, format!("Bearer {FIRST_KEY}"))
            .header("x-api-key", "placeholder-ignored-header")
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
            let app = test_router(keys.clone(), CredentialHeaders::Bearer, Arc::clone(&hits));
            let request = HttpRequest::builder()
                .method("POST")
                .uri("/v1/inference")
                .header(header::AUTHORIZATION, value)
                .body(Body::empty())
                .unwrap();

            let response = app.oneshot(request).await.unwrap();
            assert_unauthorized(response).await;
        }

        // Missing Authorization header.
        let app = test_router(keys.clone(), CredentialHeaders::Bearer, Arc::clone(&hits));
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/inference")
            .body(Body::empty())
            .unwrap();
        assert_unauthorized(app.oneshot(request).await.unwrap()).await;

        // Multiple Authorization headers.
        let app = test_router(keys.clone(), CredentialHeaders::Bearer, Arc::clone(&hits));
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/inference")
            .header(header::AUTHORIZATION, format!("Bearer {FIRST_KEY}"))
            .header(header::AUTHORIZATION, format!("Bearer {SECOND_KEY}"))
            .body(Body::empty())
            .unwrap();
        assert_unauthorized(app.oneshot(request).await.unwrap()).await;

        // Non-UTF-8 Authorization header value.
        let app = test_router(keys, CredentialHeaders::Bearer, Arc::clone(&hits));
        let non_utf8 = HeaderValue::from_bytes(b"Bearer \xff\xfe").unwrap();
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/inference")
            .header(header::AUTHORIZATION, non_utf8)
            .body(Body::empty())
            .unwrap();
        assert_unauthorized(app.oneshot(request).await.unwrap()).await;

        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn bearer_or_api_key_accepts_x_api_key_and_bearer_and_strips_headers() {
        let hits = Arc::new(AtomicUsize::new(0));
        let keys = GatewayKeys::new([FIRST_KEY, SECOND_KEY]);

        for (header_name, header_value) in [
            ("x-api-key", FIRST_KEY.to_owned()),
            ("X-API-Key", SECOND_KEY.to_owned()),
            ("authorization", format!("Bearer {FIRST_KEY}")),
            ("authorization", format!("bearer {SECOND_KEY}")),
        ] {
            let app = test_router(
                keys.clone(),
                CredentialHeaders::BearerOrApiKey,
                Arc::clone(&hits),
            );
            let request = HttpRequest::builder()
                .method("POST")
                .uri("/v1/inference")
                .header(header_name, header_value)
                .body(Body::empty())
                .unwrap();

            let response = app.oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
        }

        assert_eq!(hits.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn bearer_or_api_key_rejects_ambiguous_and_invalid_credentials() {
        let hits = Arc::new(AtomicUsize::new(0));
        let keys = GatewayKeys::new([FIRST_KEY, SECOND_KEY]);

        // Missing both headers.
        let app = test_router(
            keys.clone(),
            CredentialHeaders::BearerOrApiKey,
            Arc::clone(&hits),
        );
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/inference")
            .body(Body::empty())
            .unwrap();
        assert_unauthorized(app.oneshot(request).await.unwrap()).await;

        // Two x-api-key headers.
        let app = test_router(
            keys.clone(),
            CredentialHeaders::BearerOrApiKey,
            Arc::clone(&hits),
        );
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/inference")
            .header("x-api-key", FIRST_KEY)
            .header("x-api-key", SECOND_KEY)
            .body(Body::empty())
            .unwrap();
        assert_unauthorized(app.oneshot(request).await.unwrap()).await;

        // Two Authorization headers.
        let app = test_router(
            keys.clone(),
            CredentialHeaders::BearerOrApiKey,
            Arc::clone(&hits),
        );
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/inference")
            .header(header::AUTHORIZATION, format!("Bearer {FIRST_KEY}"))
            .header(header::AUTHORIZATION, format!("Bearer {SECOND_KEY}"))
            .body(Body::empty())
            .unwrap();
        assert_unauthorized(app.oneshot(request).await.unwrap()).await;

        // Both Authorization and x-api-key present (even if both valid).
        let app = test_router(
            keys.clone(),
            CredentialHeaders::BearerOrApiKey,
            Arc::clone(&hits),
        );
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/inference")
            .header(header::AUTHORIZATION, format!("Bearer {FIRST_KEY}"))
            .header("x-api-key", FIRST_KEY)
            .body(Body::empty())
            .unwrap();
        assert_unauthorized(app.oneshot(request).await.unwrap()).await;

        // Invalid x-api-key values.
        let invalid_api_keys = [
            "",
            " ",
            "\t",
            &format!(" {FIRST_KEY}"),
            &format!("{FIRST_KEY} "),
            &format!("Bearer {FIRST_KEY}"),
            &format!("{FIRST_KEY} {SECOND_KEY}"),
            &format!("{FIRST_KEY}\t"),
            "placeholder-unknown-key-9999",
            &FIRST_KEY[..FIRST_KEY.len() - 1],
            &format!("{FIRST_KEY}x"),
        ];
        for value in invalid_api_keys {
            let app = test_router(
                keys.clone(),
                CredentialHeaders::BearerOrApiKey,
                Arc::clone(&hits),
            );
            let request = HttpRequest::builder()
                .method("POST")
                .uri("/v1/inference")
                .header("x-api-key", value)
                .body(Body::empty())
                .unwrap();
            assert_unauthorized(app.oneshot(request).await.unwrap()).await;
        }

        // Non-UTF-8 x-api-key header value.
        let app = test_router(
            keys.clone(),
            CredentialHeaders::BearerOrApiKey,
            Arc::clone(&hits),
        );
        let non_utf8 = HeaderValue::from_bytes(b"\xff\xfe").unwrap();
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/inference")
            .header("x-api-key", non_utf8)
            .body(Body::empty())
            .unwrap();
        assert_unauthorized(app.oneshot(request).await.unwrap()).await;

        // Non-visible ASCII in x-api-key.
        let app = test_router(keys, CredentialHeaders::BearerOrApiKey, Arc::clone(&hits));
        let with_tab = HeaderValue::from_bytes(b"placeholder\tkey").unwrap();
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/v1/inference")
            .header("x-api-key", with_tab)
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

        let virtual_keys = KeyStore::new(vec![virtual_key("search-prod", VIRTUAL_KEY)]);
        let auth = GatewayAuth::new(
            Authenticator::new(keys, virtual_keys),
            CredentialHeaders::BearerOrApiKey,
            Operation::Messages,
            Arc::default(),
        );
        let rendered_auth = format!("{auth:?}");
        assert!(!rendered_auth.contains(FIRST_KEY));
        assert!(!rendered_auth.contains(SECOND_KEY));
        assert!(!rendered_auth.contains(VIRTUAL_KEY));
        assert!(!rendered_auth.contains(&to_hex(&digest(VIRTUAL_KEY.as_bytes()))));
        assert!(rendered_auth.contains("GatewayAuth"));
    }

    const VIRTUAL_KEY: &str = "placeholder-virtual-key-0001";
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

    fn virtual_key(id: &str, token: &str) -> VirtualKey {
        VirtualKey {
            id: id.to_owned(),
            organization: "acme".to_owned(),
            team: "search".to_owned(),
            digest: digest(token.as_bytes()),
            expires_at: None,
            disabled: false,
            policy: Policy::unrestricted(),
        }
    }

    #[test]
    fn virtual_keys_win_and_static_keys_still_authenticate() {
        let mut restricted = virtual_key("search-prod", VIRTUAL_KEY);
        restricted.policy = Policy::new(vec![Rules {
            routes: Some(vec![Operation::Messages]),
            models: None,
        }]);
        // A static key with the same value as a virtual key resolves to the
        // virtual key, so its restrictions apply.
        let authenticator = Authenticator::new(
            GatewayKeys::new([FIRST_KEY, VIRTUAL_KEY]),
            KeyStore::new(vec![restricted]),
        );
        assert!(!authenticator.restricts_models());

        let principal = authenticator.authenticate(VIRTUAL_KEY.as_bytes()).unwrap();
        assert_eq!(principal.key_id(), "search-prod");
        assert_eq!(principal.organization(), Some("acme"));
        assert_eq!(principal.team(), Some("search"));
        assert!(!principal.policy().allows_route(Operation::ChatCompletions));

        let principal = authenticator.authenticate(FIRST_KEY.as_bytes()).unwrap();
        assert_eq!(principal.key_id(), "static");
        assert_eq!(principal.organization(), None);
        assert!(principal.policy().allows_route(Operation::ChatCompletions));

        assert!(authenticator.authenticate(SECOND_KEY.as_bytes()).is_none());
    }

    #[test]
    fn expired_and_disabled_virtual_keys_do_not_authenticate() {
        let mut expiring = virtual_key("expiring", VIRTUAL_KEY);
        expiring.expires_at = Some(at(EXPIRY_SECONDS));
        let mut disabled = virtual_key("disabled", SECOND_KEY);
        disabled.disabled = true;
        let authenticator = Authenticator::new(
            GatewayKeys::new([FIRST_KEY]),
            KeyStore::new(vec![expiring, disabled]),
        );

        let before = authenticator.clone().with_clock(before_expiry);
        assert_eq!(
            before
                .authenticate(VIRTUAL_KEY.as_bytes())
                .unwrap()
                .key_id(),
            "expiring"
        );
        assert!(before.authenticate(SECOND_KEY.as_bytes()).is_none());
        let expired = authenticator.with_clock(at_expiry);
        assert!(expired.authenticate(VIRTUAL_KEY.as_bytes()).is_none());
        assert!(expired.authenticate(SECOND_KEY.as_bytes()).is_none());
        assert!(expired.authenticate(FIRST_KEY.as_bytes()).is_some());
    }

    #[tokio::test]
    async fn route_denials_return_403_and_carry_the_principal() {
        let hits = Arc::new(AtomicUsize::new(0));
        let mut messages_only = virtual_key("messages-only", VIRTUAL_KEY);
        messages_only.policy = Policy::new(vec![
            Rules::default(),
            Rules {
                routes: Some(vec![Operation::Messages]),
                models: None,
            },
        ]);
        let authenticator = Authenticator::new(
            GatewayKeys::new([FIRST_KEY]),
            KeyStore::new(vec![messages_only]),
        );
        let app = |operation| {
            let hits = Arc::clone(&hits);
            Router::new()
                .route(
                    "/v1/inference",
                    post(move |request: Request| {
                        let hits = Arc::clone(&hits);
                        async move {
                            hits.fetch_add(1, Ordering::SeqCst);
                            let principal = request.extensions().get::<Principal>().unwrap();
                            principal.key_id().to_owned()
                        }
                    }),
                )
                .route_layer(middleware::from_fn_with_state(
                    GatewayAuth::new(
                        authenticator.clone(),
                        CredentialHeaders::BearerOrApiKey,
                        operation,
                        Arc::default(),
                    ),
                    require_gateway_key,
                ))
        };
        let request = |key: &str| {
            HttpRequest::builder()
                .method("POST")
                .uri("/v1/inference")
                .header("x-api-key", key)
                .body(Body::empty())
                .unwrap()
        };

        let denied = app(Operation::ChatCompletions)
            .oneshot(request(VIRTUAL_KEY))
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            denied.extensions().get::<GatewayError>(),
            Some(&GatewayError::RouteNotPermitted)
        );
        assert_eq!(
            denied.extensions().get::<Principal>().unwrap().key_id(),
            "messages-only"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        for (operation, key, key_id) in [
            (Operation::Messages, VIRTUAL_KEY, "messages-only"),
            (Operation::ChatCompletions, FIRST_KEY, "static"),
        ] {
            let response = app(operation).oneshot(request(key)).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.extensions().get::<Principal>().unwrap().key_id(),
                key_id
            );
            let body = to_bytes(response.into_body(), 1024).await.unwrap();
            assert_eq!(body, key_id.as_bytes());
        }
        assert_eq!(hits.load(Ordering::SeqCst), 2);

        let unknown = app(Operation::Messages)
            .oneshot(request(SECOND_KEY))
            .await
            .unwrap();
        assert!(unknown.extensions().get::<Principal>().is_none());
        assert_unauthorized(unknown).await;
    }
}
