use std::{collections::HashSet, sync::Arc};

use axum::{
    body::Body,
    http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Uri, header},
};

use crate::REQUEST_ID_HEADER;

const UPSTREAM_REQUEST_ID_HEADER: &str = "x-upstream-request-id";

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

#[derive(Clone)]
pub(crate) struct OpenAi(Arc<Upstream>);

struct Upstream {
    uri: Uri,
    host: HeaderValue,
    authorization: HeaderValue,
}

impl OpenAi {
    pub(crate) fn new(base_url: &str, api_key: &str) -> Result<Self, OpenAiInitError> {
        let uri: Uri = format!("{base_url}/chat/completions")
            .parse()
            .map_err(|_| OpenAiInitError::Url)?;
        let authority = uri.authority().ok_or(OpenAiInitError::Url)?;
        let host = HeaderValue::from_str(authority.as_str()).map_err(|_| OpenAiInitError::Url)?;
        let mut authorization = HeaderValue::from_str(&format!("Bearer {api_key}"))
            .map_err(|_| OpenAiInitError::Authorization)?;
        authorization.set_sensitive(true);
        Ok(Self(Arc::new(Upstream {
            uri,
            host,
            authorization,
        })))
    }

    pub(crate) fn request(&self, client: Request<Body>) -> Request<Body> {
        let (parts, body) = client.into_parts();
        let hop_by_hop = connection_headers(&parts.headers);
        let mut headers = forward_headers(&parts.headers, &hop_by_hop, |name| {
            REQUEST_HEADERS.contains(&name)
        });
        headers.insert(header::HOST, self.0.host.clone());
        headers.insert(header::AUTHORIZATION, self.0.authorization.clone());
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
}

pub(crate) fn response_headers(upstream: &HeaderMap) -> HeaderMap {
    let hop_by_hop = connection_headers(upstream);
    let mut headers = forward_headers(upstream, &hop_by_hop, |name| {
        RESPONSE_HEADERS.contains(&name) || name.starts_with("x-ratelimit-")
    });
    if !hop_by_hop.contains(&HeaderName::from_static(REQUEST_ID_HEADER)) {
        for id in upstream.get_all(REQUEST_ID_HEADER) {
            headers.append(UPSTREAM_REQUEST_ID_HEADER, id.clone());
        }
    }
    headers
}

fn forward_headers(
    headers: &HeaderMap,
    hop_by_hop: &HashSet<HeaderName>,
    allowed: impl Fn(&str) -> bool,
) -> HeaderMap {
    let mut forwarded = HeaderMap::new();
    for (name, value) in headers {
        if allowed(name.as_str()) && !hop_by_hop.contains(name) {
            forwarded.append(name.clone(), value.clone());
        }
    }
    forwarded
}

fn connection_headers(headers: &HeaderMap) -> HashSet<HeaderName> {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .flat_map(|value| value.as_bytes().split(|byte| *byte == b','))
        .filter_map(|name| HeaderName::from_bytes(name.trim_ascii()).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;

    use super::*;

    const HOP_BY_HOP: &[&str] = &[
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ];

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
}
