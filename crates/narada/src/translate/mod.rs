//! Protocol translation between client and provider wire formats.
//!
//! See `docs/prompts/004-protocol-translation.md` and ADR-006.

pub(crate) mod anthropic;
pub(crate) mod bedrock;
pub(crate) mod error;
pub(crate) mod eventstream;
pub(crate) mod gemini;
pub(crate) mod ir;
pub(crate) mod openai;
pub(crate) mod reverse;
pub(crate) mod sse;
pub(crate) mod stream;

use std::time::{SystemTime, UNIX_EPOCH};

use axum::{
    Json,
    body::{Body, to_bytes},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::json;

use crate::{error::GatewayError, providers};

use self::{
    anthropic::response::{decode_error, decode_response},
    ir::ChatRequest,
    openai::{
        request::ANTHROPIC_MODEL_PREFIX,
        response::{ResponseContext, encode_error, encode_response},
    },
    stream::{translate_bedrock_stream, translate_gemini_stream, translate_stream},
};

const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

/// Translate the response while retaining only the allowed upstream headers.
pub(crate) async fn response(
    upstream: axum::http::Response<Body>,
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
    upstream: axum::http::Response<Body>,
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
    } else if let Ok(bytes) = to_bytes(body, MAX_RESPONSE_BYTES).await {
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

/// Translate a native Gemini `generateContent` / `streamGenerateContent`
/// response into an OpenAI Chat Completions response.
pub(crate) async fn gemini_response_with_model(
    upstream: axum::http::Response<Body>,
    request: &ChatRequest,
    model: String,
) -> Response {
    let (parts, body) = upstream.into_parts();
    let mut headers = providers::gemini::response_headers(&parts.headers);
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
            translate_gemini_stream(body, ctx),
        )
            .into_response()
    } else if let Ok(bytes) = to_bytes(body, MAX_RESPONSE_BYTES).await {
        if parts.status.is_success() {
            match gemini::decode_response(&bytes) {
                Ok(decoded) => (
                    [(header::CONTENT_TYPE, "application/json")],
                    encode_response(&ctx, &decoded),
                )
                    .into_response(),
                Err(_) => GatewayError::UpstreamError.into_response(),
            }
        } else if let Some(error) = gemini::decode_error(&bytes) {
            (
                parts.status,
                [(header::CONTENT_TYPE, "application/json")],
                encode_error(&error),
            )
                .into_response()
        } else {
            upstream_protocol_error_response()
        }
    } else {
        GatewayError::UpstreamError.into_response()
    };
    response.headers_mut().extend(headers);
    response
}

/// Translate a native Amazon Bedrock `Converse` / `ConverseStream` response
/// into an OpenAI Chat Completions response.
pub(crate) async fn bedrock_response_with_model(
    upstream: axum::http::Response<Body>,
    request: &ChatRequest,
    model: String,
) -> Response {
    let (parts, body) = upstream.into_parts();
    let mut headers = providers::bedrock::response_headers(&parts.headers);
    let error_type = parts
        .headers
        .get("x-amzn-errortype")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let upstream_req_id = parts
        .headers
        .get("x-amzn-requestid")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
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
            translate_bedrock_stream(
                body,
                ctx,
                upstream_req_id.unwrap_or_else(|| "bedrock".to_owned()),
            ),
        )
            .into_response()
    } else if let Ok(bytes) = to_bytes(body, MAX_RESPONSE_BYTES).await {
        if parts.status.is_success() {
            match bedrock::decode_response(&bytes, upstream_req_id.as_deref()) {
                Ok(decoded) => (
                    [(header::CONTENT_TYPE, "application/json")],
                    encode_response(&ctx, &decoded),
                )
                    .into_response(),
                Err(_) => GatewayError::UpstreamError.into_response(),
            }
        } else if let Some(error) = bedrock::decode_error(&bytes, error_type.as_deref()) {
            (
                parts.status,
                [(header::CONTENT_TYPE, "application/json")],
                encode_error(&error),
            )
                .into_response()
        } else {
            upstream_protocol_error_response()
        }
    } else {
        GatewayError::UpstreamError.into_response()
    };
    response.headers_mut().extend(headers);
    response
}

fn upstream_protocol_error_response() -> Response {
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
