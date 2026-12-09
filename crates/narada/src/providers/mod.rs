pub(crate) mod anthropic;
pub(crate) mod capabilities;
mod headers;
pub(crate) mod openai;

use axum::{
    body::Body,
    http::{HeaderMap, Request},
};

#[derive(Clone)]
pub(crate) enum Adapter {
    OpenAi(openai::OpenAi),
    Anthropic(anthropic::Anthropic),
}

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

#[allow(dead_code)] // Wired into the inference routes in a later commit.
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
