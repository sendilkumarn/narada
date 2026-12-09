#[allow(dead_code)] // Wired into the inference route in a later commit.
pub(crate) mod anthropic;
#[allow(dead_code)] // Wired into the inference route in a later commit.
pub(crate) mod capabilities;
mod headers;
pub(crate) mod openai;

use axum::{
    body::Body,
    http::{HeaderMap, Request},
};

#[allow(dead_code)] // Wired into the inference route in a later commit.
#[derive(Clone)]
pub(crate) enum Adapter {
    OpenAi(openai::OpenAi),
    Anthropic(anthropic::Anthropic),
}

#[allow(dead_code)] // Wired into the inference route in a later commit.
impl Adapter {
    pub(crate) fn provider(&self) -> capabilities::Provider {
        match self {
            Self::OpenAi(_) => capabilities::Provider::OpenAi,
            Self::Anthropic(_) => capabilities::Provider::Anthropic,
        }
    }

    pub(crate) fn request(&self, client: Request<Body>) -> Request<Body> {
        match self {
            Self::OpenAi(adapter) => adapter.request(client),
            Self::Anthropic(adapter) => adapter.request(client),
        }
    }

    pub(crate) fn response_headers(&self, upstream: &HeaderMap) -> HeaderMap {
        match self {
            Self::OpenAi(_) => openai::response_headers(upstream),
            Self::Anthropic(_) => anthropic::response_headers(upstream),
        }
    }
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
}
