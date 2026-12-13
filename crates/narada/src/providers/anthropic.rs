use std::sync::Arc;

use axum::{
    body::Body,
    http::{HeaderMap, HeaderName, HeaderValue, Method, Request, header},
};

use crate::REQUEST_ID_HEADER;

use super::{
    Auth, Endpoint, EndpointError, Upstream,
    capabilities::Provider,
    headers::{connection_headers, forward_headers, forward_response_headers},
};

#[cfg(test)]
const API_KEY_HEADER: &str = "x-api-key";
const ANTHROPIC_VERSION_HEADER: &str = "anthropic-version";
const ANTHROPIC_REQUEST_ID_HEADER: HeaderName = HeaderName::from_static("request-id");
pub(crate) const TRANSLATION_ANTHROPIC_VERSION: &str = "2023-06-01";
const REQUEST_HEADERS: &[&str] = &[
    "content-type",
    "accept",
    "anthropic-version",
    "anthropic-beta",
];
const RESPONSE_HEADERS: &[&str] = &[
    "content-type",
    "cache-control",
    "retry-after",
    "x-should-retry",
];

#[derive(Debug, thiserror::Error)]
pub(crate) enum AnthropicInitError {
    #[error("invalid Anthropic messages URL")]
    Url,
    #[error("invalid Anthropic API key header")]
    ApiKey,
}

#[derive(Clone)]
pub(crate) struct Anthropic(Arc<Upstream>);

impl Anthropic {
    /// The built-in Anthropic provider. `base_url` is the validated origin
    /// without `/v1` or a trailing slash.
    pub(crate) fn new(base_url: &str, api_key: &str) -> Result<Self, AnthropicInitError> {
        Self::with_endpoint(&Endpoint {
            provider: Provider::Anthropic,
            base_url,
            auth: Auth::ApiKey,
            api_key: Some(api_key),
            aws_credentials: None,
            headers: &[],
        })
        .map_err(|error| match error {
            EndpointError::Url => AnthropicInitError::Url,
            EndpointError::Credential => AnthropicInitError::ApiKey,
        })
    }

    /// Any provider of the Anthropic dialect; `base_url` excludes `/v1`.
    pub(crate) fn with_endpoint(endpoint: &Endpoint<'_>) -> Result<Self, EndpointError> {
        let uri = format!("{}/v1/messages", endpoint.base_url);
        Ok(Self(Arc::new(Upstream::new(endpoint, &uri)?)))
    }

    pub(crate) fn provider(&self) -> Provider {
        self.0.provider
    }

    pub(crate) fn request(&self, client: Request<Body>) -> Request<Body> {
        let (parts, body) = client.into_parts();
        let hop_by_hop = connection_headers(&parts.headers);
        let mut headers = forward_headers(&parts.headers, &hop_by_hop, |name| {
            REQUEST_HEADERS.contains(&name)
        });
        self.0.insert_static(&mut headers);
        self.0.insert_host_and_credential(&mut headers);
        // The request observer has already replaced any client-supplied ID.
        if let Some(id) = parts.headers.get(REQUEST_ID_HEADER) {
            headers.insert(REQUEST_ID_HEADER, id.clone());
        }

        let mut request = Request::new(body);
        *request.method_mut() = Method::POST;
        *request.uri_mut() = self.0.uri.clone();
        *request.headers_mut() = headers;
        request
    }

    /// Upstream request for a body produced by protocol translation.
    pub(crate) fn translated_request(
        &self,
        body: axum::body::Bytes,
        request_id: Option<&HeaderValue>,
    ) -> Request<Body> {
        let mut headers = HeaderMap::new();
        self.0.insert_host_and_credential(&mut headers);
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        headers.insert(header::ACCEPT, HeaderValue::from_static("application/json"));
        headers.insert(
            ANTHROPIC_VERSION_HEADER,
            HeaderValue::from_static(TRANSLATION_ANTHROPIC_VERSION),
        );
        self.0.insert_static(&mut headers);
        if let Some(id) = request_id {
            headers.insert(REQUEST_ID_HEADER, id.clone());
        }

        let mut request = Request::new(Body::from(body));
        *request.method_mut() = Method::POST;
        *request.uri_mut() = self.0.uri.clone();
        *request.headers_mut() = headers;
        request
    }
}

pub(crate) fn response_headers(upstream: &HeaderMap) -> HeaderMap {
    forward_response_headers(upstream, ANTHROPIC_REQUEST_ID_HEADER, |name| {
        RESPONSE_HEADERS.contains(&name) || name.starts_with("anthropic-ratelimit-")
    })
}

pub(crate) fn with_model(body: &[u8], model: &str) -> Option<Vec<u8>> {
    super::replace_model(body, model)
}

#[cfg(test)]
mod tests {
    use super::super::headers::{HOP_BY_HOP, UPSTREAM_REQUEST_ID_HEADER};
    use super::*;

    #[tokio::test]
    async fn builds_a_post_with_only_the_allowed_client_headers_and_generated_headers() {
        let adapter = Anthropic::new("http://[::1]:1234", "placeholder-provider-key").unwrap();
        let mut builder = Request::get("/v1/messages?ignored=true")
            .header("Host", "client.test")
            .header("Authorization", "Bearer placeholder-gateway-key")
            .header("X-Api-Key", "placeholder-client-key")
            .header("X-Request-ID", "narada-id");
        let allowed = [
            "Content-Type",
            "Accept",
            "Anthropic-Version",
            "Anthropic-Beta",
        ];
        for name in allowed {
            builder = builder.header(name, "first").header(name, "second");
        }
        for name in HOP_BY_HOP.iter().copied().chain([
            "cookie",
            "content-length",
            "x-forwarded-for",
            "x-forwarded-proto",
            "x-stainless-lang",
            "x-stainless-retry-count",
            "anthropic-organization-id",
            "x-upstream-request-id",
        ]) {
            builder = builder.header(name, "ignored");
        }
        let payload = "opaque request body";
        let request = adapter.request(builder.body(Body::from(payload)).unwrap());
        assert_eq!(request.method(), Method::POST);
        assert_eq!(request.uri(), "http://[::1]:1234/v1/messages");
        let headers = request.headers();
        assert_eq!(headers.keys().count(), allowed.len() + 3);
        for name in allowed {
            assert!(headers.get_all(name).iter().eq(["first", "second"]));
        }
        assert_eq!(headers[header::HOST], "[::1]:1234");
        assert!(
            headers
                .get_all(API_KEY_HEADER)
                .iter()
                .eq(["placeholder-provider-key"])
        );
        assert!(headers[API_KEY_HEADER].is_sensitive());
        assert_eq!(headers[REQUEST_ID_HEADER], "narada-id");
        let body = axum::body::to_bytes(request.into_body(), payload.len())
            .await
            .unwrap();
        assert_eq!(body, payload);
    }

    #[test]
    fn does_not_add_a_default_version() {
        let adapter = Anthropic::new("http://localhost", "placeholder-provider-key").unwrap();
        let request = adapter.request(Request::new(Body::empty()));
        assert!(!request.headers().contains_key("anthropic-version"));
    }

    #[test]
    fn filters_and_renames_response_headers_preserving_all_values() {
        let allowed = [
            "Content-Type",
            "Cache-Control",
            "Retry-After",
            "X-Should-Retry",
            "Anthropic-RateLimit-Requests-Limit",
            "ANTHROPIC-RATELIMIT-unrecognized",
        ];
        let mut builder = axum::http::Response::builder();
        for name in allowed.into_iter().chain(["Request-ID"]) {
            builder = builder.header(name, "first").header(name, "second");
        }
        for name in HOP_BY_HOP.iter().copied().chain([
            "anthropic-organization-id",
            "anthropic-ratelimit",
            "anthropic-ratelimiter-other",
            "content-length",
            "set-cookie",
            "x-api-key",
            "x-request-id",
            "x-upstream-request-id",
        ]) {
            builder = builder.header(name, "ignored");
        }
        let upstream = builder.body(()).unwrap();
        let headers = response_headers(upstream.headers());
        assert_eq!(headers.keys().count(), allowed.len() + 1);
        for name in allowed.into_iter().chain([UPSTREAM_REQUEST_ID_HEADER]) {
            assert!(headers.get_all(name).iter().eq(["first", "second"]));
        }
    }

    #[test]
    fn drops_allowlisted_fields_nominated_by_connection_headers() {
        let request = Request::post("/")
            .header("Connection", "Anthropic-Version, X-Request-ID")
            .header("Connection", "  Anthropic-Beta ")
            .header("Anthropic-Version", "ignored")
            .header("Anthropic-Beta", "ignored")
            .header("X-Request-ID", "narada-id")
            .header("Accept", "application/json")
            .body(Body::empty())
            .unwrap();
        let adapter = Anthropic::new("http://localhost", "placeholder-provider-key").unwrap();
        let request = adapter.request(request);
        assert!(!request.headers().contains_key("anthropic-version"));
        assert!(!request.headers().contains_key("anthropic-beta"));
        assert_eq!(request.headers()[REQUEST_ID_HEADER], "narada-id");
        assert_eq!(request.headers()["accept"], "application/json");

        let upstream = axum::http::Response::builder()
            .header("Connection", "Content-Type, Request-ID")
            .header("Connection", " AnthropIc-RateLimit-Requests-Limit ")
            .header("Content-Type", "application/json")
            .header("Anthropic-RateLimit-Requests-Limit", "10")
            .header("Request-ID", "ignored")
            .header("X-Should-Retry", "true")
            .body(())
            .unwrap();
        let headers = response_headers(upstream.headers());
        assert_eq!(headers.len(), 1);
        assert_eq!(headers["x-should-retry"], "true");
    }

    #[test]
    fn reports_invalid_upstream_values_with_fixed_messages() {
        let url = Anthropic::new("/placeholder", "placeholder-provider-key");
        assert!(matches!(url, Err(AnthropicInitError::Url)));
        assert_eq!(
            AnthropicInitError::Url.to_string(),
            "invalid Anthropic messages URL"
        );

        let key = Anthropic::new("http://localhost", "placeholder\nkey");
        assert!(matches!(key, Err(AnthropicInitError::ApiKey)));
        assert_eq!(
            AnthropicInitError::ApiKey.to_string(),
            "invalid Anthropic API key header"
        );
    }

    #[tokio::test]
    async fn translated_request_sets_exact_headers_and_preserves_body() {
        let adapter = Anthropic::new("http://[::1]:1234", "placeholder-provider-key").unwrap();
        let payload = axum::body::Bytes::from_static(br#"{"model":"claude","max_tokens":16}"#);
        let request_id = HeaderValue::from_static("narada-id");

        let with_id = adapter.translated_request(payload.clone(), Some(&request_id));
        assert_eq!(with_id.method(), Method::POST);
        assert_eq!(with_id.uri(), "http://[::1]:1234/v1/messages");
        let headers = with_id.headers();
        assert_eq!(headers.len(), 6);
        assert_eq!(headers[header::HOST], "[::1]:1234");
        assert_eq!(headers[API_KEY_HEADER], "placeholder-provider-key");
        assert!(headers[API_KEY_HEADER].is_sensitive());
        assert_eq!(headers[header::CONTENT_TYPE], "application/json");
        assert_eq!(headers[header::ACCEPT], "application/json");
        assert_eq!(
            headers[ANTHROPIC_VERSION_HEADER],
            TRANSLATION_ANTHROPIC_VERSION
        );
        assert_eq!(headers[REQUEST_ID_HEADER], "narada-id");
        let body = axum::body::to_bytes(with_id.into_body(), payload.len())
            .await
            .unwrap();
        assert_eq!(body, payload);

        let without_id = adapter.translated_request(payload.clone(), None);
        assert_eq!(without_id.method(), Method::POST);
        assert_eq!(without_id.uri(), "http://[::1]:1234/v1/messages");
        let headers = without_id.headers();
        assert_eq!(headers.len(), 5);
        assert_eq!(headers[header::HOST], "[::1]:1234");
        assert_eq!(headers[API_KEY_HEADER], "placeholder-provider-key");
        assert!(headers[API_KEY_HEADER].is_sensitive());
        assert_eq!(headers[header::CONTENT_TYPE], "application/json");
        assert_eq!(headers[header::ACCEPT], "application/json");
        assert_eq!(
            headers[ANTHROPIC_VERSION_HEADER],
            TRANSLATION_ANTHROPIC_VERSION
        );
        assert!(!headers.contains_key(REQUEST_ID_HEADER));
        let body = axum::body::to_bytes(without_id.into_body(), payload.len())
            .await
            .unwrap();
        assert_eq!(body, payload);
    }

    #[test]
    fn with_model_delegates_to_replace_model() {
        let rewritten = with_model(br#"{"model":"fast","max_tokens":16}"#, "claude-haiku-5-5")
            .expect("valid object");
        let parsed: serde_json::Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(
            parsed,
            serde_json::json!({"model": "claude-haiku-5-5", "max_tokens": 16})
        );
        assert_eq!(with_model(b"[]", "claude-haiku-5-5"), None);
    }
}
