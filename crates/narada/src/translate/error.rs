//! Translation request errors and their client rendering (section 8).

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::json;
use thiserror::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TranslationErrorCode {
    InvalidRequest,
    UnsupportedParameter,
    UnsupportedFeature,
    ModelNotSupported,
}

impl TranslationErrorCode {
    fn details(self) -> (&'static str, &'static str) {
        match self {
            Self::InvalidRequest => ("invalid_request", "Invalid request"),
            Self::UnsupportedParameter => (
                "unsupported_parameter",
                "Parameter is not supported by the target provider",
            ),
            Self::UnsupportedFeature => (
                "unsupported_feature",
                "Feature is not supported by the target provider",
            ),
            Self::ModelNotSupported => (
                "model_not_supported",
                "Model is not supported by this gateway",
            ),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[error("{}", .code.details().1)]
pub(crate) struct TranslationError {
    code: TranslationErrorCode,
    param: Option<String>,
}

impl TranslationError {
    pub(crate) fn new(code: TranslationErrorCode, param: Option<String>) -> Self {
        Self { code, param }
    }

    pub(crate) fn code(&self) -> &'static str {
        self.code.details().0
    }

    pub(crate) fn param(&self) -> Option<&str> {
        self.param.as_deref()
    }
}

impl IntoResponse for TranslationError {
    fn into_response(self) -> Response {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": {
                    "code": self.code(),
                    "message": self.code.details().1,
                    "type": "invalid_request_error",
                    "param": self.param(),
                }
            })),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use axum::{body::to_bytes, http::header};
    use serde_json::Value;

    use super::*;

    #[tokio::test]
    async fn renders_exact_error_envelopes() {
        use TranslationErrorCode::*;

        for (error, code, message, param) in [
            (InvalidRequest, "invalid_request", "Invalid request", None),
            (
                UnsupportedParameter,
                "unsupported_parameter",
                "Parameter is not supported by the target provider",
                Some("tools[0].function.strict"),
            ),
            (
                UnsupportedFeature,
                "unsupported_feature",
                "Feature is not supported by the target provider",
                Some("reasoning_effort"),
            ),
            (
                ModelNotSupported,
                "model_not_supported",
                "Model is not supported by this gateway",
                Some("model"),
            ),
        ] {
            let response = TranslationError::new(error, param.map(str::to_owned)).into_response();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
            let body = to_bytes(response.into_body(), 1024).await.unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"error": {
                    "code": code,
                    "message": message,
                    "type": "invalid_request_error",
                    "param": param,
                }})
            );
        }
    }
}
