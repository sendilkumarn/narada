//! AWS Signature Version 4 request signer for Amazon Bedrock Runtime.
//!
//! Built purely on `ring` (`SHA-256` and `HMAC-SHA256`) and `time` without
//! extra dependencies or unsafe code.

use std::{
    fmt::Write as _,
    time::{SystemTime, UNIX_EPOCH},
};

use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Uri, header};
use ring::{digest, hmac};

pub(crate) const AMZ_DATE_HEADER: HeaderName = HeaderName::from_static("x-amz-date");
pub(crate) const AMZ_CONTENT_SHA256_HEADER: HeaderName =
    HeaderName::from_static("x-amz-content-sha256");
pub(crate) const AMZ_SECURITY_TOKEN_HEADER: HeaderName =
    HeaderName::from_static("x-amz-security-token");

/// Validated AWS credentials and region for signing requests.
#[derive(Clone)]
pub(crate) struct AwsCredentials<'a> {
    pub(crate) access_key_id: &'a str,
    pub(crate) secret_access_key: &'a str,
    pub(crate) session_token: Option<&'a str>,
    pub(crate) region: &'a str,
}

/// Owned AWS credentials stored inside a provider adapter.
pub(crate) struct OwnedAwsCredentials {
    pub(crate) access_key_id: String,
    pub(crate) secret_access_key: String,
    pub(crate) session_token: Option<String>,
    pub(crate) region: String,
}

impl OwnedAwsCredentials {
    pub(crate) fn from_borrowed(creds: &AwsCredentials<'_>) -> Self {
        Self {
            access_key_id: creds.access_key_id.to_owned(),
            secret_access_key: creds.secret_access_key.to_owned(),
            session_token: creds.session_token.map(str::to_owned),
            region: creds.region.to_owned(),
        }
    }
}

/// Signs an HTTP request in place with AWS Signature Version 4.
///
/// Sets `x-amz-date`, `x-amz-content-sha256`, optional `x-amz-security-token`,
/// and a sensitive `authorization` header. Expects `host` to already be set in
/// `headers`.
pub(crate) fn sign_request(
    method: &Method,
    uri: &Uri,
    headers: &mut HeaderMap,
    payload: &[u8],
    creds: &OwnedAwsCredentials,
    service: &str,
    now: SystemTime,
) {
    let amz_date = format_amz_date(now);
    let date_stamp = &amz_date[..8];
    let payload_hash = sha256_hex(payload);

    if let Ok(val) = HeaderValue::from_str(&amz_date) {
        headers.insert(AMZ_DATE_HEADER, val);
    }
    if let Ok(val) = HeaderValue::from_str(&payload_hash) {
        headers.insert(AMZ_CONTENT_SHA256_HEADER, val);
    }
    if let Some(token) = &creds.session_token
        && let Ok(mut val) = HeaderValue::from_str(token)
    {
        val.set_sensitive(true);
        headers.insert(AMZ_SECURITY_TOKEN_HEADER, val);
    }

    // Collect canonical headers in sorted lowercase order.
    let mut signed_pairs: Vec<(&str, String)> = Vec::with_capacity(4);
    if let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) {
        signed_pairs.push(("host", normalize_header_value(host)));
    }
    signed_pairs.push(("x-amz-content-sha256", payload_hash.clone()));
    signed_pairs.push(("x-amz-date", amz_date.clone()));
    if let Some(token) = &creds.session_token {
        signed_pairs.push(("x-amz-security-token", normalize_header_value(token)));
    }
    signed_pairs.sort_by(|a, b| a.0.cmp(b.0));

    let mut canonical_headers = String::new();
    let mut signed_headers = String::new();
    for (idx, (name, value)) in signed_pairs.iter().enumerate() {
        let _ = writeln!(canonical_headers, "{name}:{value}");
        if idx > 0 {
            signed_headers.push(';');
        }
        signed_headers.push_str(name);
    }

    // AWS SigV4 requires double URI-encoding of path segments for all services
    // other than S3 (including `bedrock`).
    let canonical_uri = canonical_uri(uri.path(), service != "s3");
    let canonical_query = canonical_query_string(uri.query().unwrap_or(""));

    let canonical_request = format!(
        "{}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}",
        method.as_str()
    );

    let credential_scope = format!("{date_stamp}/{}/{service}/aws4_request", creds.region);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );

    let signature = compute_signature(
        &creds.secret_access_key,
        date_stamp,
        &creds.region,
        service,
        &string_to_sign,
    );

    let auth_value = format!(
        "AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
        creds.access_key_id
    );
    if let Ok(mut value) = HeaderValue::from_str(&auth_value) {
        value.set_sensitive(true);
        headers.insert(header::AUTHORIZATION, value);
    }
}

/// Percent-encodes a single URI path segment per RFC 3986 (unreserved chars
/// only). Suitable for embedding a Bedrock model ID (which may contain `:` or
/// `/`) into a request URL path.
pub(crate) fn encode_path_segment(input: &str) -> String {
    percent_encode(input.as_bytes())
}

fn canonical_uri(path: &str, double_encode: bool) -> String {
    if path.is_empty() {
        return "/".to_owned();
    }
    let mut out = String::with_capacity(path.len() + 8);
    for (idx, segment) in path.split('/').enumerate() {
        if idx > 0 {
            out.push('/');
        }
        if double_encode {
            out.push_str(&percent_encode(segment.as_bytes()));
        } else {
            out.push_str(segment);
        }
    }
    if out.is_empty() {
        out.push('/');
    }
    out
}

fn canonical_query_string(query: &str) -> String {
    if query.is_empty() {
        return String::new();
    }
    let mut pairs: Vec<(String, String)> = query
        .split('&')
        .filter(|part| !part.is_empty())
        .map(|part| match part.split_once('=') {
            Some((k, v)) => (
                percent_encode(&percent_decode(k)),
                percent_encode(&percent_decode(v)),
            ),
            None => (percent_encode(&percent_decode(part)), String::new()),
        })
        .collect();
    pairs.sort();
    let mut out = String::new();
    for (idx, (k, v)) in pairs.into_iter().enumerate() {
        if idx > 0 {
            out.push('&');
        }
        out.push_str(&k);
        out.push('=');
        out.push_str(&v);
    }
    out
}

fn percent_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len());
    for &b in bytes {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

fn percent_decode(input: &str) -> Vec<u8> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    out
}

const fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn normalize_header_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut in_space = false;
    for ch in value.trim().chars() {
        if ch.is_ascii_whitespace() {
            if !in_space {
                out.push(' ');
                in_space = true;
            }
        } else {
            out.push(ch);
            in_space = false;
        }
    }
    out
}

fn format_amz_date(now: SystemTime) -> String {
    let secs = now.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let days = (secs / 86_400) as i64;
    let secs_of_day = secs % 86_400;
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;

    // Howard Hinnant's civil-from-days algorithm (UTC).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(month <= 2);

    format!("{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}Z")
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex_lower(digest::digest(&digest::SHA256, bytes).as_ref())
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> hmac::Tag {
    let signing_key = hmac::Key::new(hmac::HMAC_SHA256, key);
    hmac::sign(&signing_key, data)
}

fn compute_signature(
    secret: &str,
    date_stamp: &str,
    region: &str,
    service: &str,
    string_to_sign: &str,
) -> String {
    let k_secret = format!("AWS4{secret}");
    let k_date = hmac_sha256(k_secret.as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(k_date.as_ref(), region.as_bytes());
    let k_service = hmac_sha256(k_region.as_ref(), service.as_bytes());
    let k_signing = hmac_sha256(k_service.as_ref(), b"aws4_request");
    let sig = hmac_sha256(k_signing.as_ref(), string_to_sign.as_bytes());
    hex_lower(sig.as_ref())
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn signs_bedrock_post_deterministically_with_double_encoded_colon() {
        // 2026-03-15T12:34:56Z in Unix seconds (verified: 20527 days * 86400 + 45296).
        let dt = UNIX_EPOCH + Duration::from_secs(1_773_578_096);
        let creds = OwnedAwsCredentials {
            access_key_id: "AKIAIOSFODNN7EXAMPLE".to_owned(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_owned(),
            session_token: Some("placeholder-session-token".to_owned()),
            region: "us-east-1".to_owned(),
        };
        let model = encode_path_segment("anthropic.claude-3-5-sonnet-20241022-v2:0");
        assert_eq!(model, "anthropic.claude-3-5-sonnet-20241022-v2%3A0");
        let uri: Uri =
            format!("https://bedrock-runtime.us-east-1.amazonaws.com/model/{model}/converse")
                .parse()
                .unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(
            header::HOST,
            HeaderValue::from_static("bedrock-runtime.us-east-1.amazonaws.com"),
        );
        let payload = br#"{"messages":[]}"#;

        sign_request(
            &Method::POST,
            &uri,
            &mut headers,
            payload,
            &creds,
            "bedrock",
            dt,
        );

        assert_eq!(headers[AMZ_DATE_HEADER], "20260315T123456Z");
        assert_eq!(headers[AMZ_CONTENT_SHA256_HEADER], sha256_hex(payload));
        assert_eq!(
            headers[AMZ_SECURITY_TOKEN_HEADER],
            "placeholder-session-token"
        );
        assert!(headers[AMZ_SECURITY_TOKEN_HEADER].is_sensitive());
        assert!(headers[header::AUTHORIZATION].is_sensitive());

        let auth = headers[header::AUTHORIZATION].to_str().unwrap();
        assert!(auth.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260315/us-east-1/bedrock/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, Signature="
        ));
        let sig = auth.rsplit("Signature=").next().unwrap();
        assert_eq!(sig.len(), 64);
        assert!(sig.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));

        // Canonical URI double-encodes `%3A` -> `%253A` for non-S3 services.
        assert_eq!(
            canonical_uri(uri.path(), true),
            "/model/anthropic.claude-3-5-sonnet-20241022-v2%253A0/converse"
        );
    }

    #[test]
    fn matches_aws_official_sigv4_derivation_vector() {
        // Official AWS SigV4 documentation example (`iam` GET example):
        // https://docs.aws.amazon.com/IAM/latest/UserGuide/create-signed-request.html
        let string_to_sign = concat!(
            "AWS4-HMAC-SHA256\n",
            "20150830T123600Z\n",
            "20150830/us-east-1/iam/aws4_request\n",
            "f536975d06c0309214f805bb90ccff089219ecd68b2577efef23edd43b7e1a59"
        );
        let sig = compute_signature(
            "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            "20150830",
            "us-east-1",
            "iam",
            string_to_sign,
        );
        assert_eq!(
            sig,
            "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"
        );
    }
}
