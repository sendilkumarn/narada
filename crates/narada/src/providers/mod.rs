pub(crate) mod anthropic;
pub(crate) mod bedrock;
pub(crate) mod capabilities;
pub(crate) mod gemini;
mod headers;
pub(crate) mod openai;
pub(crate) mod registry;
pub(crate) mod sigv4;

use axum::{
    body::Body,
    http::{HeaderMap, HeaderName, HeaderValue, Request, Uri, header},
};

use self::capabilities::{Dialect, Operation, Provider};

/// The protocol module of one configured provider. A custom provider uses
/// the module of its dialect.
#[derive(Clone)]
pub(crate) enum Adapter {
    OpenAi(openai::OpenAi),
    Anthropic(anthropic::Anthropic),
    Gemini(gemini::Gemini),
    Bedrock(bedrock::Bedrock),
}

impl Adapter {
    /// The adapter of `endpoint`'s dialect.
    ///
    /// # Errors
    /// Returns an error if the URL or a header value is invalid. Messages
    /// hold no value.
    pub(crate) fn new(endpoint: &Endpoint<'_>) -> Result<Self, EndpointError> {
        Ok(match endpoint.provider.dialect() {
            Dialect::OpenAi => Self::OpenAi(openai::OpenAi::with_endpoint(endpoint)?),
            Dialect::Anthropic => Self::Anthropic(anthropic::Anthropic::with_endpoint(endpoint)?),
            Dialect::Gemini => Self::Gemini(gemini::Gemini::with_endpoint(endpoint)?),
            Dialect::Bedrock => Self::Bedrock(bedrock::Bedrock::with_endpoint(endpoint)?),
        })
    }

    pub(crate) fn provider(&self) -> Provider {
        match self {
            Self::OpenAi(adapter) => adapter.provider(),
            Self::Anthropic(adapter) => adapter.provider(),
            Self::Gemini(adapter) => adapter.provider(),
            Self::Bedrock(adapter) => adapter.provider(),
        }
    }

    #[cfg(test)]
    pub(crate) fn request(&self, client: Request<Body>) -> Request<Body> {
        match self {
            Self::OpenAi(adapter) => adapter.request(client),
            Self::Anthropic(adapter) => adapter.request(client),
            Self::Gemini(_) | Self::Bedrock(_) => client,
        }
    }

    pub(crate) fn request_for(&self, operation: Operation, client: Request<Body>) -> Request<Body> {
        match self {
            Self::OpenAi(adapter) => adapter.request_for(operation, client),
            Self::Anthropic(adapter) => adapter.request(client),
            Self::Gemini(_) | Self::Bedrock(_) => client,
        }
    }

    pub(crate) fn response_headers(&self, upstream: &HeaderMap) -> HeaderMap {
        match self {
            Self::OpenAi(_) => openai::response_headers(upstream),
            Self::Anthropic(_) => anthropic::response_headers(upstream),
            Self::Gemini(_) => gemini::response_headers(upstream),
            Self::Bedrock(_) => bedrock::response_headers(upstream),
        }
    }
}

/// How a provider authenticates to its upstream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Auth {
    /// `authorization: Bearer <key>`.
    Bearer,
    /// `x-api-key: <key>`.
    ApiKey,
    /// `x-goog-api-key: <key>`.
    GoogApiKey,
    /// AWS Signature Version 4 (`authorization: AWS4-HMAC-SHA256 ...`).
    AwsSigV4,
    /// No credential header.
    None,
}

/// The upstream of one provider: its identity, base URL, authentication,
/// and static headers. Static headers are validated configuration.
pub(crate) struct Endpoint<'a> {
    pub(crate) provider: Provider,
    pub(crate) base_url: &'a str,
    pub(crate) auth: Auth,
    /// Required for `Bearer`, `ApiKey`, and `GoogApiKey`.
    pub(crate) api_key: Option<&'a str>,
    /// Required for `AwsSigV4`.
    pub(crate) aws_credentials: Option<sigv4::AwsCredentials<'a>>,
    pub(crate) headers: &'a [(HeaderName, HeaderValue)],
}

/// An invalid endpoint. Messages hold no value.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum EndpointError {
    #[error("invalid upstream URL")]
    Url,
    #[error("invalid upstream credential")]
    Credential,
}

/// The headers that Narada generates for one provider's upstream requests.
pub(super) struct Upstream {
    provider: Provider,
    uri: Uri,
    host: HeaderValue,
    /// Marked sensitive.
    credential: Option<(HeaderName, HeaderValue)>,
    headers: Vec<(HeaderName, HeaderValue)>,
}

impl Upstream {
    /// `uri` is the endpoint's operation URL.
    fn new(endpoint: &Endpoint<'_>, uri: &str) -> Result<Self, EndpointError> {
        let uri: Uri = uri.parse().map_err(|_| EndpointError::Url)?;
        let authority = uri.authority().ok_or(EndpointError::Url)?;
        let host = HeaderValue::from_str(authority.as_str()).map_err(|_| EndpointError::Url)?;
        let credential = match (endpoint.auth, endpoint.api_key) {
            (Auth::None | Auth::AwsSigV4, _) => None,
            (_, None) => return Err(EndpointError::Credential),
            (Auth::Bearer, Some(key)) => Some((
                header::AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {key}")),
            )),
            (Auth::ApiKey, Some(key)) => Some((
                HeaderName::from_static("x-api-key"),
                HeaderValue::from_str(key),
            )),
            (Auth::GoogApiKey, Some(key)) => Some((
                HeaderName::from_static("x-goog-api-key"),
                HeaderValue::from_str(key),
            )),
        };
        let credential = match credential {
            Some((name, value)) => {
                let mut value = value.map_err(|_| EndpointError::Credential)?;
                value.set_sensitive(true);
                Some((name, value))
            }
            None => None,
        };
        Ok(Self {
            provider: endpoint.provider,
            uri,
            host,
            credential,
            headers: endpoint.headers.to_vec(),
        })
    }

    /// Sets the static headers, replacing any of the same name.
    fn insert_static(&self, headers: &mut HeaderMap) {
        for (name, value) in &self.headers {
            headers.insert(name.clone(), value.clone());
        }
    }

    /// Sets `host` and the credential.
    fn insert_host_and_credential(&self, headers: &mut HeaderMap) {
        headers.insert(header::HOST, self.host.clone());
        if let Some((name, value)) = &self.credential {
            headers.insert(name.clone(), value.clone());
        }
    }
}

pub(super) fn replace_model(body: &[u8], model: &str) -> Option<Vec<u8>> {
    let mut value: serde_json::Value = serde_json::from_slice(body).ok()?;
    let object = value.as_object_mut()?;
    object.insert(
        "model".to_owned(),
        serde_json::Value::String(model.to_owned()),
    );
    Some(value.to_string().into_bytes())
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    #[test]
    fn adapter_dispatches_to_the_native_provider() {
        let key = "placeholder-provider-key";
        let openai = Adapter::OpenAi(openai::OpenAi::new("http://localhost/v1", key).unwrap());
        let anthropic =
            Adapter::Anthropic(anthropic::Anthropic::new("http://localhost", key).unwrap());
        let mut upstream = HeaderMap::new();
        upstream.insert("x-request-id", HeaderValue::from_static("openai-id"));
        upstream.insert("request-id", HeaderValue::from_static("anthropic-id"));

        for (adapter, provider, operation, upstream_id) in [
            (
                openai,
                capabilities::Provider::OpenAi,
                capabilities::Operation::ChatCompletions,
                "openai-id",
            ),
            (
                anthropic,
                capabilities::Provider::Anthropic,
                capabilities::Operation::Messages,
                "anthropic-id",
            ),
        ] {
            assert_eq!(adapter.provider(), provider);
            let request = adapter.request(Request::new(Body::empty()));
            assert_eq!(request.uri().path(), operation.path());
            let headers = adapter.response_headers(&upstream);
            assert_eq!(headers.len(), 1);
            assert_eq!(headers[headers::UPSTREAM_REQUEST_ID_HEADER], upstream_id);
        }
    }

    #[tokio::test]
    async fn custom_endpoints_set_their_credential_and_static_headers_last() {
        let registry = registry::Registry::with_custom([
            ("groq", Dialect::OpenAi),
            ("relay", Dialect::Anthropic),
        ]);
        let headers = [
            (
                HeaderName::from_static("x-team"),
                HeaderValue::from_static("gateway"),
            ),
            (
                HeaderName::from_static("anthropic-version"),
                HeaderValue::from_static("2099-01-01"),
            ),
        ];
        let endpoint = |name, auth, api_key| Endpoint {
            provider: registry.get(name).unwrap(),
            base_url: "http://[::1]:1234/base",
            auth,
            api_key,
            aws_credentials: None,
            headers: &headers,
        };
        let key = Some("placeholder-provider-key");

        let groq = Adapter::new(&endpoint("groq", Auth::ApiKey, key)).unwrap();
        assert_eq!(groq.provider().name(), "groq");
        let request = groq.request(
            Request::post("/")
                .header("x-api-key", "client-key")
                .header("authorization", "Bearer client-key")
                .header("x-team", "client")
                .header("x-request-id", "narada-id")
                .body(Body::empty())
                .unwrap(),
        );
        assert_eq!(request.uri(), "http://[::1]:1234/base/chat/completions");
        let sent = request.headers();
        assert!(
            sent.get_all("x-api-key")
                .iter()
                .eq(["placeholder-provider-key"])
        );
        assert!(sent["x-api-key"].is_sensitive());
        assert!(!sent.contains_key(header::AUTHORIZATION));
        assert!(sent.get_all("x-team").iter().eq(["gateway"]));
        assert_eq!(sent[header::HOST], "[::1]:1234");
        assert_eq!(sent["x-request-id"], "narada-id");

        let relay = Adapter::new(&endpoint("relay", Auth::None, None)).unwrap();
        let Adapter::Anthropic(anthropic) = &relay else {
            panic!("expected the Anthropic dialect");
        };
        let request = anthropic.translated_request(axum::body::Bytes::from_static(b"{}"), None);
        assert_eq!(request.uri(), "http://[::1]:1234/base/v1/messages");
        let sent = request.headers();
        assert!(!sent.contains_key("x-api-key"));
        assert!(!sent.contains_key(header::AUTHORIZATION));
        assert_eq!(sent["x-team"], "gateway");
        // Static headers are the operator's choice, even over generated ones.
        assert_eq!(sent["anthropic-version"], "2099-01-01");

        let bearer = Adapter::new(&endpoint("relay", Auth::Bearer, key)).unwrap();
        let request = bearer.request(Request::new(Body::empty()));
        assert_eq!(
            request.headers()[header::AUTHORIZATION],
            "Bearer placeholder-provider-key"
        );
        assert!(request.headers()[header::AUTHORIZATION].is_sensitive());

        for (auth, api_key) in [(Auth::Bearer, None), (Auth::ApiKey, Some("bad\nkey"))] {
            assert!(matches!(
                Adapter::new(&endpoint("groq", auth, api_key)),
                Err(EndpointError::Credential)
            ));
        }
        let invalid = Endpoint {
            base_url: "/relative",
            ..endpoint("groq", Auth::None, None)
        };
        assert!(matches!(Adapter::new(&invalid), Err(EndpointError::Url)));
        assert_eq!(
            EndpointError::Credential.to_string(),
            "invalid upstream credential"
        );
    }

    #[test]
    fn replace_model_rewrites_only_top_level_model_and_preserves_other_fields() {
        let input = serde_json::json!({
            "model": "fast",
            "temperature": 0.5,
            "stream": true,
            "messages": [{"role": "user", "content": "hi", "model": "nested-keep"}],
            "metadata": {"model": "also-keep", "tag": "v1"}
        });
        let rewritten =
            replace_model(input.to_string().as_bytes(), "gpt-5-mini").expect("valid object");
        let parsed: serde_json::Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(
            parsed,
            serde_json::json!({
                "model": "gpt-5-mini",
                "temperature": 0.5,
                "stream": true,
                "messages": [{"role": "user", "content": "hi", "model": "nested-keep"}],
                "metadata": {"model": "also-keep", "tag": "v1"}
            })
        );
    }

    #[test]
    fn replace_model_inserts_when_absent_and_rejects_non_objects() {
        let rewritten =
            replace_model(br#"{"messages":[]}"#, "claude-haiku-5-5").expect("valid object");
        let parsed: serde_json::Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(
            parsed,
            serde_json::json!({"model": "claude-haiku-5-5", "messages": []})
        );

        for invalid in [
            b"[]" as &[u8],
            b"[{\"model\":\"a\"}]",
            b"\"string\"",
            b"123",
            b"null",
            b"{not json",
            b"",
        ] {
            assert_eq!(replace_model(invalid, "gpt-5-mini"), None);
        }
    }
}
