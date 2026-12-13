//! Native Google Gemini (`generateContent` / `streamGenerateContent`) adapter.

use std::sync::Arc;

use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Uri, header},
};

use crate::REQUEST_ID_HEADER;

use super::{
    Endpoint, EndpointError, Upstream, capabilities::Provider, headers::forward_response_headers,
    sigv4::encode_path_segment,
};

const GEMINI_REQUEST_ID_HEADER: HeaderName = HeaderName::from_static("x-goog-request-id");
const RESPONSE_HEADERS: &[&str] = &["content-type", "cache-control", "retry-after"];

struct GeminiInner {
    upstream: Upstream,
    base_url: String,
}

#[derive(Clone)]
pub(crate) struct Gemini(Arc<GeminiInner>);

impl Gemini {
    pub(crate) fn with_endpoint(endpoint: &Endpoint<'_>) -> Result<Self, EndpointError> {
        let probe_uri = format!("{}/models", endpoint.base_url);
        let upstream = Upstream::new(endpoint, &probe_uri)?;
        Ok(Self(Arc::new(GeminiInner {
            upstream,
            base_url: endpoint.base_url.to_owned(),
        })))
    }

    pub(crate) fn provider(&self) -> Provider {
        self.0.upstream.provider
    }

    /// Builds an upstream Gemini `generateContent` or `streamGenerateContent`
    /// request for a translated body.
    pub(crate) fn translated_request(
        &self,
        model: &str,
        stream: bool,
        body: Bytes,
        request_id: Option<&HeaderValue>,
    ) -> Result<Request<Body>, EndpointError> {
        // Strip an optional leading `models/` prefix so callers may specify
        // either `gemini-2.5-flash` or `models/gemini-2.5-flash`.
        let bare_model = model.strip_prefix("models/").unwrap_or(model);
        let encoded_model = encode_path_segment(bare_model);
        let url = if stream {
            format!(
                "{}/models/{encoded_model}:streamGenerateContent?alt=sse",
                self.0.base_url
            )
        } else {
            format!("{}/models/{encoded_model}:generateContent", self.0.base_url)
        };
        let uri: Uri = url.parse().map_err(|_| EndpointError::Url)?;

        let mut headers = HeaderMap::new();
        self.0.upstream.insert_host_and_credential(&mut headers);
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        headers.insert(
            header::ACCEPT,
            HeaderValue::from_static(if stream {
                "text/event-stream"
            } else {
                "application/json"
            }),
        );
        self.0.upstream.insert_static(&mut headers);
        if let Some(id) = request_id {
            headers.insert(REQUEST_ID_HEADER, id.clone());
        }

        let mut request = Request::new(Body::from(body));
        *request.method_mut() = Method::POST;
        *request.uri_mut() = uri;
        *request.headers_mut() = headers;
        Ok(request)
    }
}

pub(crate) fn response_headers(upstream: &HeaderMap) -> HeaderMap {
    forward_response_headers(upstream, GEMINI_REQUEST_ID_HEADER, |name| {
        RESPONSE_HEADERS.contains(&name)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::{Auth, capabilities::Dialect, registry::Registry};

    #[test]
    fn builds_generate_and_stream_requests_with_goog_api_key() {
        let registry = Registry::with_custom([("gemini", Dialect::Gemini)]);
        let adapter = Gemini::with_endpoint(&Endpoint {
            provider: registry.get("gemini").unwrap(),
            base_url: "https://generativelanguage.googleapis.com/v1beta",
            auth: Auth::GoogApiKey,
            api_key: Some("placeholder-gemini-key"),
            aws_credentials: None,
            headers: &[],
        })
        .unwrap();

        let req = adapter
            .translated_request(
                "gemini-2.5-flash",
                false,
                Bytes::from_static(b"{}"),
                Some(&HeaderValue::from_static("req-1")),
            )
            .unwrap();
        assert_eq!(
            req.uri(),
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent"
        );
        assert_eq!(req.headers()["x-goog-api-key"], "placeholder-gemini-key");
        assert!(req.headers()["x-goog-api-key"].is_sensitive());
        assert_eq!(req.headers()[header::ACCEPT], "application/json");
        assert_eq!(req.headers()[REQUEST_ID_HEADER], "req-1");

        let stream_req = adapter
            .translated_request(
                "models/gemini-2.5-pro",
                true,
                Bytes::from_static(b"{}"),
                None,
            )
            .unwrap();
        assert_eq!(
            stream_req.uri(),
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse"
        );
        assert_eq!(stream_req.headers()[header::ACCEPT], "text/event-stream");
    }
}
