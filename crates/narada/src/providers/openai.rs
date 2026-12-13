use std::sync::Arc;

use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Uri, header},
};

use crate::REQUEST_ID_HEADER;

use super::{
    Auth, Endpoint, EndpointError, Upstream,
    capabilities::{Operation, Provider},
    headers::{connection_headers, forward_headers, forward_response_headers},
};

const OPENAI_REQUEST_ID_HEADER: HeaderName = HeaderName::from_static(REQUEST_ID_HEADER);

const REQUEST_HEADERS: &[&str] = &[
    "content-type",
    "accept",
    "openai-organization",
    "openai-project",
    "openai-beta",
    "idempotency-key",
];

const RESPONSE_HEADERS: &[&str] = &[
    "content-type",
    "cache-control",
    "retry-after",
    "openai-organization",
    "openai-processing-ms",
    "openai-version",
];

#[derive(Debug, thiserror::Error)]
pub(crate) enum OpenAiInitError {
    #[error("invalid OpenAI completions URL")]
    Url,
    #[error("invalid OpenAI API key header")]
    Authorization,
}

struct OpenAiInner {
    upstream: Upstream,
    embeddings_uri: Uri,
    responses_uri: Uri,
}

#[derive(Clone)]
pub(crate) struct OpenAi(Arc<OpenAiInner>);

impl OpenAi {
    /// The built-in OpenAI provider.
    pub(crate) fn new(base_url: &str, api_key: &str) -> Result<Self, OpenAiInitError> {
        Self::with_endpoint(&Endpoint {
            provider: Provider::OpenAi,
            base_url,
            auth: Auth::Bearer,
            api_key: Some(api_key),
            aws_credentials: None,
            headers: &[],
        })
        .map_err(|error| match error {
            EndpointError::Url => OpenAiInitError::Url,
            EndpointError::Credential => OpenAiInitError::Authorization,
        })
    }

    /// Any provider of the OpenAI dialect; `base_url` includes the API
    /// version path.
    pub(crate) fn with_endpoint(endpoint: &Endpoint<'_>) -> Result<Self, EndpointError> {
        let chat_uri = format!("{}/chat/completions", endpoint.base_url);
        let embeddings_uri: Uri = format!("{}/embeddings", endpoint.base_url)
            .parse()
            .map_err(|_| EndpointError::Url)?;
        let responses_uri: Uri = format!("{}/responses", endpoint.base_url)
            .parse()
            .map_err(|_| EndpointError::Url)?;
        Ok(Self(Arc::new(OpenAiInner {
            upstream: Upstream::new(endpoint, &chat_uri)?,
            embeddings_uri,
            responses_uri,
        })))
    }

    pub(crate) fn provider(&self) -> Provider {
        self.0.upstream.provider
    }

    #[cfg(test)]
    pub(crate) fn request(&self, client: Request<Body>) -> Request<Body> {
        self.request_for(Operation::ChatCompletions, client)
    }

    pub(crate) fn request_for(&self, operation: Operation, client: Request<Body>) -> Request<Body> {
        let (parts, body) = client.into_parts();
        let hop_by_hop = connection_headers(&parts.headers);
        let mut headers = forward_headers(&parts.headers, &hop_by_hop, |name| {
            REQUEST_HEADERS.contains(&name)
        });
        self.0.upstream.insert_static(&mut headers);
        self.0.upstream.insert_host_and_credential(&mut headers);
        // The request observer has already replaced any client-supplied ID.
        if let Some(id) = parts.headers.get(REQUEST_ID_HEADER) {
            headers.insert(REQUEST_ID_HEADER, id.clone());
        }

        let uri = match operation {
            Operation::Embeddings => self.0.embeddings_uri.clone(),
            Operation::Responses => self.0.responses_uri.clone(),
            Operation::ChatCompletions | Operation::Messages => self.0.upstream.uri.clone(),
        };
        let mut request = Request::new(body);
        *request.method_mut() = Method::POST;
        *request.uri_mut() = uri;
        *request.headers_mut() = headers;
        request
    }

    /// Upstream Chat Completions request for a body produced by reverse
    /// protocol translation (`/v1/messages` -> `/v1/chat/completions`).
    pub(crate) fn translated_request(
        &self,
        body: Bytes,
        request_id: Option<&HeaderValue>,
    ) -> Request<Body> {
        let mut headers = HeaderMap::new();
        self.0.upstream.insert_host_and_credential(&mut headers);
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        headers.insert(header::ACCEPT, HeaderValue::from_static("application/json"));
        self.0.upstream.insert_static(&mut headers);
        if let Some(id) = request_id {
            headers.insert(REQUEST_ID_HEADER, id.clone());
        }

        let mut request = Request::new(Body::from(body));
        *request.method_mut() = Method::POST;
        *request.uri_mut() = self.0.upstream.uri.clone();
        *request.headers_mut() = headers;
        request
    }
}

pub(crate) fn response_headers(upstream: &HeaderMap) -> HeaderMap {
    forward_response_headers(upstream, OPENAI_REQUEST_ID_HEADER, |name| {
        RESPONSE_HEADERS.contains(&name) || name.starts_with("x-ratelimit-")
    })
}

pub(crate) fn with_model(body: &[u8], model: &str) -> Option<Vec<u8>> {
    super::replace_model(body, model)
}

#[cfg(test)]
mod tests {
    use axum::http::{StatusCode, header};

    use super::*;

    use super::super::headers::{HOP_BY_HOP, UPSTREAM_REQUEST_ID_HEADER};

    #[test]
    fn builds_a_post_with_only_the_allowed_client_headers_and_generated_headers() {
        let adapter = OpenAi::new("http://[::1]:1234/v1", "placeholder-provider-key").unwrap();
        let mut builder = Request::get("/v1/chat/completions?ignored=true")
            .header("Host", "client.test")
            .header("Authorization", "Bearer placeholder-gateway-key")
            .header("X-Request-ID", "narada-id");
        let allowed = [
            "Content-Type",
            "Accept",
            "OpenAI-Organization",
            "OpenAI-Project",
            "OpenAI-Beta",
            "Idempotency-Key",
        ];
        for name in allowed {
            builder = builder.header(name, "first").header(name, "second");
        }
        for name in HOP_BY_HOP.iter().copied().chain([
            "cookie",
            "content-length",
            "x-forwarded-for",
            "x-forwarded-proto",
            "user-agent",
            "retry-after",
            "x-ratelimit-requests",
            "x-upstream-request-id",
        ]) {
            builder = builder.header(name, "ignored");
        }
        let request = adapter.request(builder.body(Body::empty()).unwrap());
        assert_eq!(request.method(), Method::POST);
        assert_eq!(request.uri(), "http://[::1]:1234/v1/chat/completions");
        let headers = request.headers();
        assert_eq!(headers.keys().count(), allowed.len() + 3);
        for name in allowed {
            assert!(headers.get_all(name).iter().eq(["first", "second"]));
        }
        assert_eq!(headers[header::HOST], "[::1]:1234");
        assert_eq!(
            headers[header::AUTHORIZATION],
            "Bearer placeholder-provider-key"
        );
        assert!(headers[header::AUTHORIZATION].is_sensitive());
        assert_eq!(headers[REQUEST_ID_HEADER], "narada-id");
    }

    #[test]
    fn filters_and_renames_response_headers_preserving_all_values() {
        let allowed = [
            "Content-Type",
            "Cache-Control",
            "Retry-After",
            "OpenAI-Organization",
            "OpenAI-Processing-MS",
            "OpenAI-Version",
            "X-RateLimit-Limit-Requests",
            "X-RATELIMIT-unrecognized",
        ];
        let mut builder = axum::http::Response::builder().status(StatusCode::TOO_MANY_REQUESTS);
        for name in allowed.into_iter().chain(["X-Request-ID"]) {
            builder = builder.header(name, "first").header(name, "second");
        }
        for name in HOP_BY_HOP.iter().copied().chain([
            "content-length",
            "set-cookie",
            "x-ratelimit",
            "x-ratelimiter-other",
            "x-upstream-request-id",
            "openai-project",
            "authorization",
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
            .header("Connection", "Content-Type, X-Request-ID")
            .header("Connection", "  OpenAI-Beta ")
            .header("Content-Type", "application/json")
            .header("OpenAI-Beta", "ignored")
            .header("X-Request-ID", "narada-id")
            .header("Accept", "application/json")
            .body(Body::empty())
            .unwrap();
        let adapter = OpenAi::new("http://localhost", "placeholder-provider-key").unwrap();
        let request = adapter.request(request);
        assert!(!request.headers().contains_key("content-type"));
        assert!(!request.headers().contains_key("openai-beta"));
        assert_eq!(request.headers()[REQUEST_ID_HEADER], "narada-id");
        assert_eq!(request.headers()["accept"], "application/json");

        let upstream = axum::http::Response::builder()
            .header("Connection", "Content-Type, X-Request-ID")
            .header("Connection", " x-ratelimit-limit ")
            .header("Content-Type", "application/json")
            .header("X-RateLimit-Limit", "10")
            .header("X-Request-ID", "ignored")
            .header("Cache-Control", "no-cache")
            .body(())
            .unwrap();
        let headers = response_headers(upstream.headers());
        assert_eq!(headers.len(), 1);
        assert_eq!(headers["cache-control"], "no-cache");
    }

    #[test]
    fn with_model_delegates_to_replace_model() {
        let rewritten =
            with_model(br#"{"model":"fast","max_tokens":16}"#, "gpt-5-mini").expect("valid object");
        let parsed: serde_json::Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(
            parsed,
            serde_json::json!({"model": "gpt-5-mini", "max_tokens": 16})
        );
        assert_eq!(with_model(b"[]", "gpt-5-mini"), None);
    }
}
