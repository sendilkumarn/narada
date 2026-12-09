use axum::{
    Json,
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Serialize;

pub(crate) enum GatewayError {
    NotFound,
    MethodNotAllowed,
    RequestBodyTooLarge,
    Unauthorized,
    UpstreamUnavailable,
    UpstreamTimeout,
    UpstreamError,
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

impl GatewayError {
    pub(crate) fn code(&self) -> &'static str {
        self.details().1
    }

    fn details(&self) -> (StatusCode, &'static str, &'static str) {
        match self {
            Self::NotFound => (StatusCode::NOT_FOUND, "not_found", "Route not found"),
            Self::MethodNotAllowed => (
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
                "Method not allowed for this route",
            ),
            Self::RequestBodyTooLarge => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "request_body_too_large",
                "Request body exceeds the configured limit",
            ),
            Self::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "Missing or invalid gateway API key",
            ),
            Self::UpstreamUnavailable => (
                StatusCode::BAD_GATEWAY,
                "upstream_unavailable",
                "Upstream is unavailable",
            ),
            Self::UpstreamTimeout => (
                StatusCode::GATEWAY_TIMEOUT,
                "upstream_timeout",
                "Upstream response timed out",
            ),
            Self::UpstreamError => (
                StatusCode::BAD_GATEWAY,
                "upstream_error",
                "Upstream protocol error",
            ),
        }
    }
}

impl IntoResponse for GatewayError {
    fn into_response(self) -> Response {
        let (status, code, message) = self.details();
        let mut response = (
            status,
            Json(ErrorEnvelope {
                error: ErrorDetails { code, message },
            }),
        )
            .into_response();
        if matches!(self, Self::Unauthorized) {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        response
    }
}

#[cfg(test)]
mod tests {
    use axum::{body::to_bytes, http::header};
    use serde_json::{Value, json};

    use super::*;

    #[tokio::test]
    async fn every_error_has_a_stable_status_code_and_sanitized_message() {
        for (error, status, code, message, www_authenticate) in [
            (
                GatewayError::NotFound,
                StatusCode::NOT_FOUND,
                "not_found",
                "Route not found",
                None,
            ),
            (
                GatewayError::MethodNotAllowed,
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
                "Method not allowed for this route",
                None,
            ),
            (
                GatewayError::RequestBodyTooLarge,
                StatusCode::PAYLOAD_TOO_LARGE,
                "request_body_too_large",
                "Request body exceeds the configured limit",
                None,
            ),
            (
                GatewayError::Unauthorized,
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "Missing or invalid gateway API key",
                Some("Bearer"),
            ),
            (
                GatewayError::UpstreamUnavailable,
                StatusCode::BAD_GATEWAY,
                "upstream_unavailable",
                "Upstream is unavailable",
                None,
            ),
            (
                GatewayError::UpstreamTimeout,
                StatusCode::GATEWAY_TIMEOUT,
                "upstream_timeout",
                "Upstream response timed out",
                None,
            ),
            (
                GatewayError::UpstreamError,
                StatusCode::BAD_GATEWAY,
                "upstream_error",
                "Upstream protocol error",
                None,
            ),
        ] {
            let response = error.into_response();
            assert_eq!(response.status(), status);
            assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
            assert_eq!(
                response
                    .headers()
                    .get(header::WWW_AUTHENTICATE)
                    .and_then(|value| value.to_str().ok()),
                www_authenticate
            );
            let body = to_bytes(response.into_body(), 1024).await.unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body, json!({"error": {"code": code, "message": message}}));
        }
    }
}
