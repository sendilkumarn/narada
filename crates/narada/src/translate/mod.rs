//! Protocol translation between client and provider wire formats.
//!
//! See `docs/prompts/004-protocol-translation.md` and ADR-006.

pub(crate) mod anthropic;
pub(crate) mod error;
pub(crate) mod ir;
pub(crate) mod openai;
pub(crate) mod sse;
pub(crate) mod stream;

use std::time::{SystemTime, UNIX_EPOCH};

use axum::{
    Json,
    body::{Body, to_bytes},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use hyper::body::Incoming;
use serde_json::json;

use crate::{error::GatewayError, providers};

use self::{
    anthropic::response::{decode_error, decode_response},
    ir::ChatRequest,
    openai::{
        request::ANTHROPIC_MODEL_PREFIX,
        response::{ResponseContext, encode_error, encode_response},
    },
    stream::translate_stream,
};

const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

/// Translate the response while retaining only the allowed upstream headers.
pub(crate) async fn response(
    upstream: axum::http::Response<Incoming>,
    request: &ChatRequest,
    model: String,
) -> Response {
    response_with_model(
        upstream,
        request,
        format!("{ANTHROPIC_MODEL_PREFIX}{model}"),
    )
    .await
}

/// Translate the response with the client-facing model for a routed request.
pub(crate) async fn response_with_model(
    upstream: axum::http::Response<Incoming>,
    request: &ChatRequest,
    model: String,
) -> Response {
    let (parts, body) = upstream.into_parts();
    let mut headers = providers::anthropic::response_headers(&parts.headers);
    headers.retain(|name, _| matches!(name.as_str(), "retry-after" | "x-upstream-request-id"));

    let ctx = ResponseContext {
        created: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |time| time.as_secs()),
        model,
        include_usage: request.include_usage,
    };
    let mut response = if parts.status.is_success() && request.stream {
        (
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            translate_stream(body, ctx),
        )
            .into_response()
    } else if let Ok(bytes) = to_bytes(Body::new(body), MAX_RESPONSE_BYTES).await {
        if parts.status.is_success() {
            match decode_response(&bytes) {
                Ok(decoded) => (
                    [(header::CONTENT_TYPE, "application/json")],
                    encode_response(&ctx, &decoded),
                )
                    .into_response(),
                Err(_) => GatewayError::UpstreamError.into_response(),
            }
        } else if let Some(error) = decode_error(&bytes) {
            (
                parts.status,
                [(header::CONTENT_TYPE, "application/json")],
                encode_error(&error),
            )
                .into_response()
        } else {
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({"error": {
                    "code": "upstream_error",
                    "message": "Upstream protocol error",
                    "type": "api_error",
                    "param": null,
                }})),
            )
                .into_response()
        }
    } else {
        GatewayError::UpstreamError.into_response()
    };
    response.headers_mut().extend(headers);
    response
}
