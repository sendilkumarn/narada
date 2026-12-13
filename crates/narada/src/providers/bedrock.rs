//! Native Amazon Bedrock Runtime (`Converse` / `ConverseStream`) adapter.

use std::{sync::Arc, time::SystemTime};

use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Uri, header},
};

use crate::REQUEST_ID_HEADER;

use super::{
    Auth, Endpoint, EndpointError, Upstream,
    capabilities::Provider,
    headers::forward_response_headers,
    sigv4::{OwnedAwsCredentials, encode_path_segment, sign_request},
};

const BEDROCK_REQUEST_ID_HEADER: HeaderName = HeaderName::from_static("x-amzn-requestid");
const RESPONSE_HEADERS: &[&str] = &[
    "content-type",
    "cache-control",
    "retry-after",
    "x-amzn-errortype",
];

struct BedrockInner {
    upstream: Upstream,
    base_url: String,
    aws_credentials: Option<OwnedAwsCredentials>,
}

#[derive(Clone)]
pub(crate) struct Bedrock(Arc<BedrockInner>);

impl Bedrock {
    pub(crate) fn with_endpoint(endpoint: &Endpoint<'_>) -> Result<Self, EndpointError> {
        let probe_uri = format!("{}/model", endpoint.base_url);
        let upstream = Upstream::new(endpoint, &probe_uri)?;
        let aws_credentials = match endpoint.auth {
            Auth::AwsSigV4 => {
                let creds = endpoint
                    .aws_credentials
                    .as_ref()
                    .ok_or(EndpointError::Credential)?;
                Some(OwnedAwsCredentials::from_borrowed(creds))
            }
            _ => None,
        };
        Ok(Self(Arc::new(BedrockInner {
            upstream,
            base_url: endpoint.base_url.to_owned(),
            aws_credentials,
        })))
    }

    pub(crate) fn provider(&self) -> Provider {
        self.0.upstream.provider
    }

    /// Builds an upstream Bedrock `Converse` or `ConverseStream` request for a
    /// translated JSON body, signing it with AWS SigV4 when configured.
    pub(crate) fn translated_request(
        &self,
        model: &str,
        stream: bool,
        body: Bytes,
        request_id: Option<&HeaderValue>,
    ) -> Result<Request<Body>, EndpointError> {
        self.translated_request_at(model, stream, body, request_id, SystemTime::now())
    }

    pub(crate) fn translated_request_at(
        &self,
        model: &str,
        stream: bool,
        body: Bytes,
        request_id: Option<&HeaderValue>,
        now: SystemTime,
    ) -> Result<Request<Body>, EndpointError> {
        let encoded_model = encode_path_segment(model);
        let action = if stream {
            "converse-stream"
        } else {
            "converse"
        };
        let url = format!("{}/model/{encoded_model}/{action}", self.0.base_url);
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
                "application/vnd.amazon.eventstream"
            } else {
                "application/json"
            }),
        );
        self.0.upstream.insert_static(&mut headers);
        if let Some(id) = request_id {
            headers.insert(REQUEST_ID_HEADER, id.clone());
        }
        if let Some(creds) = &self.0.aws_credentials {
            sign_request(
                &Method::POST,
                &uri,
                &mut headers,
                &body,
                creds,
                "bedrock",
                now,
            );
        }

        let mut request = Request::new(Body::from(body));
        *request.method_mut() = Method::POST;
        *request.uri_mut() = uri;
        *request.headers_mut() = headers;
        Ok(request)
    }
}

pub(crate) fn response_headers(upstream: &HeaderMap) -> HeaderMap {
    forward_response_headers(upstream, BEDROCK_REQUEST_ID_HEADER, |name| {
        RESPONSE_HEADERS.contains(&name)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::{capabilities::Dialect, registry::Registry, sigv4::AwsCredentials};

    #[test]
    fn signs_converse_and_converse_stream_requests_with_sigv4() {
        let registry = Registry::with_custom([("bedrock", Dialect::Bedrock)]);
        let adapter = Bedrock::with_endpoint(&Endpoint {
            provider: registry.get("bedrock").unwrap(),
            base_url: "https://bedrock-runtime.us-east-1.amazonaws.com",
            auth: Auth::AwsSigV4,
            api_key: None,
            aws_credentials: Some(AwsCredentials {
                access_key_id: "AKIAIOSFODNN7EXAMPLE",
                secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
                session_token: None,
                region: "us-east-1",
            }),
            headers: &[],
        })
        .unwrap();

        let req = adapter
            .translated_request(
                "anthropic.claude-3-5-sonnet-20241022-v2:0",
                false,
                Bytes::from_static(b"{}"),
                None,
            )
            .unwrap();
        assert_eq!(
            req.uri(),
            "https://bedrock-runtime.us-east-1.amazonaws.com/model/anthropic.claude-3-5-sonnet-20241022-v2%3A0/converse"
        );
        assert!(
            req.headers()[header::AUTHORIZATION]
                .to_str()
                .unwrap()
                .starts_with("AWS4-HMAC-SHA256 ")
        );
        assert!(req.headers().contains_key("x-amz-date"));
        assert!(req.headers().contains_key("x-amz-content-sha256"));
        assert_eq!(req.headers()[header::ACCEPT], "application/json");

        let stream_req = adapter
            .translated_request(
                "us.amazon.nova-pro-v1:0",
                true,
                Bytes::from_static(b"{}"),
                None,
            )
            .unwrap();
        assert_eq!(
            stream_req.uri(),
            "https://bedrock-runtime.us-east-1.amazonaws.com/model/us.amazon.nova-pro-v1%3A0/converse-stream"
        );
        assert_eq!(
            stream_req.headers()[header::ACCEPT],
            "application/vnd.amazon.eventstream"
        );
    }
}
