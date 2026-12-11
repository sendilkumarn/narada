use std::collections::HashSet;

use axum::http::{HeaderMap, HeaderName, header};

use crate::routing::rules::is_control_header;

pub(super) const UPSTREAM_REQUEST_ID_HEADER: &str = "x-upstream-request-id";

/// Copies the `allowed` headers that are not hop-by-hop. Narada control
/// headers (`x-narada-*`) are never copied, whatever `allowed` says.
pub(super) fn forward_headers(
    headers: &HeaderMap,
    hop_by_hop: &HashSet<HeaderName>,
    allowed: impl Fn(&str) -> bool,
) -> HeaderMap {
    let mut forwarded = HeaderMap::new();
    for (name, value) in headers {
        if allowed(name.as_str()) && !hop_by_hop.contains(name) && !is_control_header(name.as_str())
        {
            forwarded.append(name.clone(), value.clone());
        }
    }
    forwarded
}

pub(super) fn connection_headers(headers: &HeaderMap) -> HashSet<HeaderName> {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .flat_map(|value| value.as_bytes().split(|byte| *byte == b','))
        .filter_map(|name| HeaderName::from_bytes(name.trim_ascii()).ok())
        .collect()
}

pub(super) fn forward_response_headers(
    upstream: &HeaderMap,
    upstream_request_id: HeaderName,
    allowed: impl Fn(&str) -> bool,
) -> HeaderMap {
    let hop_by_hop = connection_headers(upstream);
    let mut headers = forward_headers(upstream, &hop_by_hop, allowed);
    if !hop_by_hop.contains(&upstream_request_id) {
        for id in upstream.get_all(upstream_request_id) {
            headers.append(UPSTREAM_REQUEST_ID_HEADER, id.clone());
        }
    }
    headers
}

#[cfg(test)]
pub(super) use tests::HOP_BY_HOP;

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    pub(in crate::providers) const HOP_BY_HOP: &[&str] = &[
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
    fn drops_allowlisted_fields_nominated_by_connection() {
        let mut headers = HeaderMap::new();
        headers.append(
            header::CONNECTION,
            HeaderValue::from_static(" Content-Type, , invalid name"),
        );
        headers.append(
            header::CONNECTION,
            HeaderValue::from_static("X-Example, CONTENT-TYPE"),
        );
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        headers.insert("x-example", HeaderValue::from_static("ignored"));
        headers.insert(header::ACCEPT, HeaderValue::from_static("application/json"));

        let hop_by_hop = connection_headers(&headers);
        assert_eq!(hop_by_hop.len(), 2);
        let forwarded = forward_headers(&headers, &hop_by_hop, |name| {
            matches!(name, "content-type" | "x-example" | "accept")
        });
        assert_eq!(forwarded.len(), 1);
        assert_eq!(forwarded[header::ACCEPT], "application/json");
    }

    #[test]
    fn never_copies_narada_control_headers() {
        let mut headers = HeaderMap::new();
        headers.insert("x-narada-route-tier", HeaderValue::from_static("gold"));
        headers.insert("x-narada-other", HeaderValue::from_static("value"));
        headers.insert(header::ACCEPT, HeaderValue::from_static("application/json"));
        let forwarded = forward_headers(&headers, &HashSet::new(), |_| true);
        assert_eq!(forwarded.len(), 1);
        assert_eq!(forwarded[header::ACCEPT], "application/json");
    }

    #[test]
    fn does_not_copy_a_connection_nominated_upstream_request_id() {
        let mut upstream = HeaderMap::new();
        upstream.insert(
            header::CONNECTION,
            HeaderValue::from_static("Provider-Request-ID"),
        );
        upstream.append("provider-request-id", HeaderValue::from_static("first"));
        upstream.append("provider-request-id", HeaderValue::from_static("second"));

        let id_header = HeaderName::from_static("provider-request-id");
        let forwarded = forward_response_headers(&upstream, id_header, |_| false);
        assert!(forwarded.is_empty());
    }
}
