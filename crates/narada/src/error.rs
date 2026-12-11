use axum::{
    Json,
    extract::{Request, State},
    http::{HeaderValue, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use serde::Serialize;

use crate::limits::Rejection;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GatewayError {
    NotFound,
    MethodNotAllowed,
    RequestBodyTooLarge,
    /// The client did not send the request body within
    /// `server.request_body_timeout_seconds`.
    RequestTimeout,
    Unauthorized,
    UpstreamUnavailable,
    UpstreamTimeout,
    UpstreamError,
    NoAvailableDeployment,
    /// A routing rule matched, but no deployment carries its tags.
    NoDeployment,
    ModelNotOnRoute,
    RouteNotPermitted,
    ModelNotPermitted,
    RateLimited {
        retry_after_seconds: u64,
    },
    ConcurrencyLimited,
    BudgetExceeded {
        retry_after_seconds: Option<u64>,
    },
    QuotaExceeded {
        retry_after_seconds: Option<u64>,
    },
    /// A request hook needs a JSON object body.
    #[cfg_attr(not(feature = "wasm"), allow(dead_code))]
    InvalidJsonBody,
    /// A plugin with `failure = "deny"` failed.
    #[cfg_attr(not(feature = "wasm"), allow(dead_code))]
    PluginFailed,
    /// A cluster limit needed the shared store, which failed.
    LimitsUnavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ErrorDialect {
    Narada,
    Anthropic,
}

#[derive(Serialize)]
struct ErrorEnvelope {
    error: ErrorDetails,
}

#[derive(Serialize)]
struct ErrorDetails {
    code: &'static str,
    message: &'static str,
}

#[derive(Serialize)]
struct AnthropicErrorEnvelope {
    #[serde(rename = "type")]
    kind: &'static str,
    error: AnthropicErrorDetails,
}

#[derive(Serialize)]
struct AnthropicErrorDetails {
    #[serde(rename = "type")]
    kind: &'static str,
    message: &'static str,
}

impl GatewayError {
    pub(crate) fn code(&self) -> &'static str {
        self.details().1
    }

    /// Renders the error in the given dialect. The response carries the
    /// `GatewayError` as an extension.
    pub(crate) fn render(self, dialect: ErrorDialect) -> Response {
        let (status, code, anthropic_type, message) = self.details();
        let mut response = match dialect {
            ErrorDialect::Narada => (
                status,
                Json(ErrorEnvelope {
                    error: ErrorDetails { code, message },
                }),
            )
                .into_response(),
            ErrorDialect::Anthropic => (
                status,
                Json(AnthropicErrorEnvelope {
                    kind: "error",
                    error: AnthropicErrorDetails {
                        kind: anthropic_type,
                        message,
                    },
                }),
            )
                .into_response(),
        };
        if matches!(self, Self::Unauthorized) {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        if let Some(seconds) = self.retry_after_seconds() {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from(seconds));
        }
        response.extensions_mut().insert(self);
        response
    }

    /// The `retry-after` value for limit rejections.
    fn retry_after_seconds(self) -> Option<u64> {
        match self {
            Self::RateLimited {
                retry_after_seconds,
            } => Some(retry_after_seconds),
            Self::ConcurrencyLimited => Some(1),
            Self::BudgetExceeded {
                retry_after_seconds,
            }
            | Self::QuotaExceeded {
                retry_after_seconds,
            } => retry_after_seconds,
            _ => None,
        }
    }

    fn details(&self) -> (StatusCode, &'static str, &'static str, &'static str) {
        match self {
            Self::NotFound => (
                StatusCode::NOT_FOUND,
                "not_found",
                "not_found_error",
                "Route not found",
            ),
            Self::MethodNotAllowed => (
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
                "invalid_request_error",
                "Method not allowed for this route",
            ),
            Self::RequestBodyTooLarge => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "request_body_too_large",
                "request_too_large",
                "Request body exceeds the configured limit",
            ),
            Self::RequestTimeout => (
                StatusCode::REQUEST_TIMEOUT,
                "request_timeout",
                "timeout_error",
                "Request body was not received in time",
            ),
            Self::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "authentication_error",
                "Missing or invalid gateway API key",
            ),
            Self::UpstreamUnavailable => (
                StatusCode::BAD_GATEWAY,
                "upstream_unavailable",
                "api_error",
                "Upstream is unavailable",
            ),
            Self::UpstreamTimeout => (
                StatusCode::GATEWAY_TIMEOUT,
                "upstream_timeout",
                "timeout_error",
                "Upstream response timed out",
            ),
            Self::UpstreamError => (
                StatusCode::BAD_GATEWAY,
                "upstream_error",
                "api_error",
                "Upstream protocol error",
            ),
            Self::NoAvailableDeployment => (
                StatusCode::SERVICE_UNAVAILABLE,
                "no_available_deployment",
                "overloaded_error",
                "No deployment is currently available",
            ),
            Self::NoDeployment => (
                StatusCode::SERVICE_UNAVAILABLE,
                "no_deployment",
                "overloaded_error",
                "No deployment matches the routing rules",
            ),
            Self::ModelNotOnRoute => (
                StatusCode::BAD_REQUEST,
                "model_not_supported",
                "invalid_request_error",
                "Model is not supported on this route",
            ),
            Self::RouteNotPermitted => (
                StatusCode::FORBIDDEN,
                "permission_denied",
                "permission_error",
                "API key is not permitted to use this route",
            ),
            Self::ModelNotPermitted => (
                StatusCode::FORBIDDEN,
                "permission_denied",
                "permission_error",
                "API key is not permitted to use this model",
            ),
            Self::RateLimited { .. } => (
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "rate_limit_error",
                "Rate limit exceeded",
            ),
            Self::ConcurrencyLimited => (
                StatusCode::TOO_MANY_REQUESTS,
                "concurrency_limited",
                "rate_limit_error",
                "Too many concurrent requests",
            ),
            Self::BudgetExceeded { .. } => (
                StatusCode::TOO_MANY_REQUESTS,
                "budget_exceeded",
                "rate_limit_error",
                "Budget exceeded",
            ),
            Self::QuotaExceeded { .. } => (
                StatusCode::TOO_MANY_REQUESTS,
                "quota_exceeded",
                "rate_limit_error",
                "Token quota exceeded",
            ),
            Self::InvalidJsonBody => (
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "invalid_request_error",
                "Request body must be a JSON object",
            ),
            Self::PluginFailed => (
                StatusCode::BAD_GATEWAY,
                "plugin_failed",
                "api_error",
                "A policy plugin failed",
            ),
            Self::LimitsUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "limits_unavailable",
                "api_error",
                "Limits cannot be checked",
            ),
        }
    }
}

impl From<Rejection> for GatewayError {
    fn from(rejection: Rejection) -> Self {
        match rejection {
            Rejection::RateLimited {
                retry_after_seconds,
            } => Self::RateLimited {
                retry_after_seconds,
            },
            Rejection::ConcurrencyLimited => Self::ConcurrencyLimited,
            Rejection::BudgetExceeded {
                retry_after_seconds,
            } => Self::BudgetExceeded {
                retry_after_seconds,
            },
            Rejection::QuotaExceeded {
                retry_after_seconds,
            } => Self::QuotaExceeded {
                retry_after_seconds,
            },
        }
    }
}

impl IntoResponse for GatewayError {
    fn into_response(self) -> Response {
        self.render(ErrorDialect::Narada)
    }
}

/// Axum middleware for `middleware::from_fn_with_state(dialect, apply_dialect)`:
/// re-renders any response that carries a `GatewayError` extension in `dialect`.
/// Responses without the extension (e.g. native upstream responses) are
/// returned untouched. A re-rendered response keeps the original's
/// extensions, such as the request principal.
pub(crate) async fn apply_dialect(
    State(dialect): State<ErrorDialect>,
    request: Request,
    next: Next,
) -> Response {
    let mut response = next.run(request).await;
    let Some(&error) = response.extensions().get::<GatewayError>() else {
        return response;
    };
    let mut rendered = error.render(dialect);
    rendered
        .extensions_mut()
        .extend(std::mem::take(response.extensions_mut()));
    for (name, value) in response.headers() {
        if name == header::CONTENT_TYPE
            || name == header::CONTENT_LENGTH
            || name == header::WWW_AUTHENTICATE
            || name == header::RETRY_AFTER
        {
            continue;
        }
        rendered.headers_mut().append(name.clone(), value.clone());
    }
    rendered
}

#[cfg(test)]
mod tests {
    use axum::{
        Router,
        body::{Body, to_bytes},
        http::{HeaderName, Request as HttpRequest, header},
        middleware,
        routing::get,
    };
    use serde_json::{Value, json};
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn every_error_has_a_stable_status_code_and_sanitized_message_in_both_dialects() {
        for (error, status, code, anthropic_type, message, www_authenticate, retry_after) in [
            (
                GatewayError::NotFound,
                StatusCode::NOT_FOUND,
                "not_found",
                "not_found_error",
                "Route not found",
                None,
                None,
            ),
            (
                GatewayError::MethodNotAllowed,
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
                "invalid_request_error",
                "Method not allowed for this route",
                None,
                None,
            ),
            (
                GatewayError::RequestBodyTooLarge,
                StatusCode::PAYLOAD_TOO_LARGE,
                "request_body_too_large",
                "request_too_large",
                "Request body exceeds the configured limit",
                None,
                None,
            ),
            (
                GatewayError::RequestTimeout,
                StatusCode::REQUEST_TIMEOUT,
                "request_timeout",
                "timeout_error",
                "Request body was not received in time",
                None,
                None,
            ),
            (
                GatewayError::Unauthorized,
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "authentication_error",
                "Missing or invalid gateway API key",
                Some("Bearer"),
                None,
            ),
            (
                GatewayError::UpstreamUnavailable,
                StatusCode::BAD_GATEWAY,
                "upstream_unavailable",
                "api_error",
                "Upstream is unavailable",
                None,
                None,
            ),
            (
                GatewayError::UpstreamTimeout,
                StatusCode::GATEWAY_TIMEOUT,
                "upstream_timeout",
                "timeout_error",
                "Upstream response timed out",
                None,
                None,
            ),
            (
                GatewayError::UpstreamError,
                StatusCode::BAD_GATEWAY,
                "upstream_error",
                "api_error",
                "Upstream protocol error",
                None,
                None,
            ),
            (
                GatewayError::NoAvailableDeployment,
                StatusCode::SERVICE_UNAVAILABLE,
                "no_available_deployment",
                "overloaded_error",
                "No deployment is currently available",
                None,
                None,
            ),
            (
                GatewayError::NoDeployment,
                StatusCode::SERVICE_UNAVAILABLE,
                "no_deployment",
                "overloaded_error",
                "No deployment matches the routing rules",
                None,
                None,
            ),
            (
                GatewayError::ModelNotOnRoute,
                StatusCode::BAD_REQUEST,
                "model_not_supported",
                "invalid_request_error",
                "Model is not supported on this route",
                None,
                None,
            ),
            (
                GatewayError::RouteNotPermitted,
                StatusCode::FORBIDDEN,
                "permission_denied",
                "permission_error",
                "API key is not permitted to use this route",
                None,
                None,
            ),
            (
                GatewayError::ModelNotPermitted,
                StatusCode::FORBIDDEN,
                "permission_denied",
                "permission_error",
                "API key is not permitted to use this model",
                None,
                None,
            ),
            (
                GatewayError::RateLimited {
                    retry_after_seconds: 17,
                },
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "rate_limit_error",
                "Rate limit exceeded",
                None,
                Some("17"),
            ),
            (
                GatewayError::ConcurrencyLimited,
                StatusCode::TOO_MANY_REQUESTS,
                "concurrency_limited",
                "rate_limit_error",
                "Too many concurrent requests",
                None,
                Some("1"),
            ),
            (
                GatewayError::BudgetExceeded {
                    retry_after_seconds: Some(86_400),
                },
                StatusCode::TOO_MANY_REQUESTS,
                "budget_exceeded",
                "rate_limit_error",
                "Budget exceeded",
                None,
                Some("86400"),
            ),
            (
                GatewayError::BudgetExceeded {
                    retry_after_seconds: None,
                },
                StatusCode::TOO_MANY_REQUESTS,
                "budget_exceeded",
                "rate_limit_error",
                "Budget exceeded",
                None,
                None,
            ),
            (
                GatewayError::QuotaExceeded {
                    retry_after_seconds: Some(5),
                },
                StatusCode::TOO_MANY_REQUESTS,
                "quota_exceeded",
                "rate_limit_error",
                "Token quota exceeded",
                None,
                Some("5"),
            ),
            (
                GatewayError::QuotaExceeded {
                    retry_after_seconds: None,
                },
                StatusCode::TOO_MANY_REQUESTS,
                "quota_exceeded",
                "rate_limit_error",
                "Token quota exceeded",
                None,
                None,
            ),
            (
                GatewayError::InvalidJsonBody,
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "invalid_request_error",
                "Request body must be a JSON object",
                None,
                None,
            ),
            (
                GatewayError::PluginFailed,
                StatusCode::BAD_GATEWAY,
                "plugin_failed",
                "api_error",
                "A policy plugin failed",
                None,
                None,
            ),
        ] {
            // Narada dialect via IntoResponse.
            let narada = error.into_response();
            assert_eq!(narada.status(), status);
            assert_eq!(narada.headers()[header::CONTENT_TYPE], "application/json");
            assert_eq!(
                narada
                    .headers()
                    .get(header::WWW_AUTHENTICATE)
                    .and_then(|value| value.to_str().ok()),
                www_authenticate
            );
            assert_eq!(
                narada
                    .headers()
                    .get(header::RETRY_AFTER)
                    .and_then(|value| value.to_str().ok()),
                retry_after
            );
            assert_eq!(narada.extensions().get::<GatewayError>(), Some(&error));
            let body = to_bytes(narada.into_body(), 1024).await.unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body, json!({"error": {"code": code, "message": message}}));

            // Anthropic dialect via render.
            let anthropic = error.render(ErrorDialect::Anthropic);
            assert_eq!(anthropic.status(), status);
            assert_eq!(
                anthropic.headers()[header::CONTENT_TYPE],
                "application/json"
            );
            assert_eq!(
                anthropic
                    .headers()
                    .get(header::WWW_AUTHENTICATE)
                    .and_then(|value| value.to_str().ok()),
                www_authenticate
            );
            assert_eq!(
                anthropic
                    .headers()
                    .get(header::RETRY_AFTER)
                    .and_then(|value| value.to_str().ok()),
                retry_after
            );
            assert_eq!(anthropic.extensions().get::<GatewayError>(), Some(&error));
            let body = to_bytes(anthropic.into_body(), 1024).await.unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(
                body,
                json!({
                    "type": "error",
                    "error": {
                        "type": anthropic_type,
                        "message": message
                    }
                })
            );
        }
    }

    #[tokio::test]
    async fn apply_dialect_rewrites_gateway_errors_and_preserves_unrelated_headers() {
        let app = Router::new()
            .route(
                "/unauthorized",
                get(|| async {
                    let mut response = GatewayError::Unauthorized.into_response();
                    response.headers_mut().insert(
                        HeaderName::from_static("x-preserved"),
                        HeaderValue::from_static("keep-me"),
                    );
                    response
                }),
            )
            .route(
                "/method-not-allowed",
                get(|| async {
                    let mut response = GatewayError::MethodNotAllowed.into_response();
                    response
                        .headers_mut()
                        .insert(header::ALLOW, HeaderValue::from_static("POST"));
                    response
                }),
            )
            .layer(middleware::from_fn_with_state(
                ErrorDialect::Anthropic,
                apply_dialect,
            ));

        let response = app
            .clone()
            .oneshot(
                HttpRequest::get("/unauthorized")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        assert_eq!(response.headers()[header::WWW_AUTHENTICATE], "Bearer");
        assert_eq!(response.headers()["x-preserved"], "keep-me");
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            body,
            json!({
                "type": "error",
                "error": {
                    "type": "authentication_error",
                    "message": "Missing or invalid gateway API key"
                }
            })
        );

        let response = app
            .oneshot(
                HttpRequest::get("/method-not-allowed")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        assert_eq!(response.headers()[header::ALLOW], "POST");
        assert!(!response.headers().contains_key(header::WWW_AUTHENTICATE));
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            body,
            json!({
                "type": "error",
                "error": {
                    "type": "invalid_request_error",
                    "message": "Method not allowed for this route"
                }
            })
        );
    }

    #[test]
    fn rejections_map_to_limit_errors() {
        for (rejection, error) in [
            (
                Rejection::RateLimited {
                    retry_after_seconds: 3,
                },
                GatewayError::RateLimited {
                    retry_after_seconds: 3,
                },
            ),
            (
                Rejection::ConcurrencyLimited,
                GatewayError::ConcurrencyLimited,
            ),
            (
                Rejection::BudgetExceeded {
                    retry_after_seconds: Some(9),
                },
                GatewayError::BudgetExceeded {
                    retry_after_seconds: Some(9),
                },
            ),
            (
                Rejection::QuotaExceeded {
                    retry_after_seconds: None,
                },
                GatewayError::QuotaExceeded {
                    retry_after_seconds: None,
                },
            ),
        ] {
            assert_eq!(GatewayError::from(rejection), error);
            assert_eq!(error.code(), rejection.code());
        }
    }

    #[tokio::test]
    async fn apply_dialect_keeps_a_single_retry_after_header() {
        let app = Router::new()
            .route(
                "/limited",
                get(|| async {
                    GatewayError::RateLimited {
                        retry_after_seconds: 42,
                    }
                    .into_response()
                }),
            )
            .layer(middleware::from_fn_with_state(
                ErrorDialect::Anthropic,
                apply_dialect,
            ));
        let response = app
            .oneshot(HttpRequest::get("/limited").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        let values: Vec<_> = response
            .headers()
            .get_all(header::RETRY_AFTER)
            .iter()
            .collect();
        assert_eq!(values, ["42"]);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            body,
            json!({
                "type": "error",
                "error": {"type": "rate_limit_error", "message": "Rate limit exceeded"}
            })
        );
    }

    #[tokio::test]
    async fn apply_dialect_leaves_responses_without_extension_untouched() {
        const NATIVE_413: &[u8] = b"raw-upstream-413-payload";
        const NATIVE_401: &[u8] = b"{\"custom\":\"upstream-401\"}";

        let app = Router::new()
            .route(
                "/native-413",
                get(|| async {
                    (
                        StatusCode::PAYLOAD_TOO_LARGE,
                        [(header::CONTENT_TYPE, "text/plain")],
                        NATIVE_413,
                    )
                }),
            )
            .route(
                "/native-401",
                get(|| async {
                    (
                        StatusCode::UNAUTHORIZED,
                        [
                            (header::CONTENT_TYPE, "application/json"),
                            (header::WWW_AUTHENTICATE, "Custom"),
                        ],
                        NATIVE_401,
                    )
                }),
            )
            .layer(middleware::from_fn_with_state(
                ErrorDialect::Anthropic,
                apply_dialect,
            ));

        let response = app
            .clone()
            .oneshot(HttpRequest::get("/native-413").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "text/plain");
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(body.as_ref(), NATIVE_413);

        let response = app
            .oneshot(HttpRequest::get("/native-401").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        assert_eq!(response.headers()[header::WWW_AUTHENTICATE], "Custom");
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(body.as_ref(), NATIVE_401);
    }
}
