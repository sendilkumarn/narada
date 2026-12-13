//! The JSON documents exchanged with plugins (see `docs/plugins.md`).

use std::fmt::Write as _;

use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::{access::principal::Principal, providers::capabilities::Operation};

const CODE_MAX_BYTES: usize = 64;
const MESSAGE_MAX_BYTES: usize = 512;

/// What a hook decided.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Action {
    Allow,
    Deny(Denial),
    /// The serialized replacement body, a JSON object.
    Replace(Vec<u8>),
}

/// A plugin's denial, sent to the client.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Denial {
    pub(crate) status: StatusCode,
    pub(crate) code: String,
    pub(crate) message: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Output<'a> {
    #[serde(borrow)]
    action: &'a str,
    status: Option<u16>,
    code: Option<String>,
    message: Option<String>,
    #[serde(borrow)]
    body: Option<&'a RawValue>,
}

/// Parses a hook's output; `None` when it is not a valid output document.
pub(super) fn parse(output: &[u8]) -> Option<Action> {
    let output: Output<'_> = serde_json::from_slice(output).ok()?;
    match output {
        Output {
            action: "allow",
            status: None,
            code: None,
            message: None,
            body: None,
        } => Some(Action::Allow),
        Output {
            action: "deny",
            status: Some(status),
            code: Some(code),
            message: Some(message),
            body: None,
        } => {
            let valid = (400..=499).contains(&status)
                && (1..=CODE_MAX_BYTES).contains(&code.len())
                && code
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
                && message.len() <= MESSAGE_MAX_BYTES;
            valid.then_some(())?;
            Some(Action::Deny(Denial {
                status: StatusCode::from_u16(status).ok()?,
                code,
                message,
            }))
        }
        Output {
            action: "replace",
            status: None,
            code: None,
            message: None,
            body: Some(body),
        } if body.get().starts_with('{') => Some(Action::Replace(body.get().as_bytes().to_vec())),
        _ => None,
    }
}

/// The parts of an input document that precede the body: route, alias,
/// model, and principal, as an unterminated JSON object.
pub(super) fn context(
    operation: Operation,
    alias: Option<&str>,
    model: Option<&str>,
    principal: &Principal,
) -> String {
    let string = |value: Option<&str>| {
        value.map_or_else(
            || "null".to_owned(),
            |value| serde_json::Value::from(value).to_string(),
        )
    };
    let route = match operation {
        Operation::ChatCompletions => "chat_completions",
        Operation::Messages => "messages",
        Operation::Embeddings => "embeddings",
        Operation::Responses => "responses",
    };
    let mut out = String::with_capacity(256);
    let _ = write!(
        out,
        "{{\"route\":\"{route}\",\"alias\":{},\"model\":{},\"principal\":{{\"organization\":{},\"team\":{},\"key_id\":{}}}",
        string(alias),
        string(model),
        string(principal.organization()),
        string(principal.team()),
        string(Some(principal.key_id())),
    );
    out
}

/// A request hook input: the context and the request body.
pub(super) fn request_input(context: &str, body: &[u8]) -> Vec<u8> {
    let mut input = Vec::with_capacity(context.len() + body.len() + 16);
    input.extend_from_slice(context.as_bytes());
    input.extend_from_slice(b",\"body\":");
    input.extend_from_slice(body);
    input.push(b'}');
    input
}

/// A response hook input: the context, the upstream status and provider,
/// and the response body.
pub(super) fn response_input(context: &str, status: u16, provider: &str, body: &[u8]) -> Vec<u8> {
    let mut input = Vec::with_capacity(context.len() + body.len() + 64);
    input.extend_from_slice(context.as_bytes());
    let _ = write!(
        Writer(&mut input),
        ",\"status\":{status},\"provider\":{},\"body\":",
        serde_json::Value::from(provider)
    );
    input.extend_from_slice(body);
    input.push(b'}');
    input
}

struct Writer<'a>(&'a mut Vec<u8>);

impl std::fmt::Write for Writer<'_> {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        self.0.extend_from_slice(text.as_bytes());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    #[test]
    fn parses_each_action() {
        assert_eq!(parse(br#"{"action":"allow"}"#), Some(Action::Allow));
        assert_eq!(
            parse(br#" {"action":"deny","status":451,"code":"pii_found","message":"No PII"} "#),
            Some(Action::Deny(Denial {
                status: StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS,
                code: "pii_found".to_owned(),
                message: "No PII".to_owned(),
            }))
        );
        assert_eq!(
            parse(br#"{"action":"replace","body":{"z":1, "a":[2]}}"#),
            Some(Action::Replace(br#"{"z":1, "a":[2]}"#.to_vec()))
        );
        let longest = format!(
            r#"{{"action":"deny","status":400,"code":"{}","message":"{}"}}"#,
            "a".repeat(64),
            "m".repeat(512)
        );
        assert!(matches!(parse(longest.as_bytes()), Some(Action::Deny(_))));
    }

    #[test]
    fn rejects_invalid_outputs() {
        let long_code = format!(
            r#"{{"action":"deny","status":400,"code":"{}","message":""}}"#,
            "a".repeat(65)
        );
        let long_message = format!(
            r#"{{"action":"deny","status":400,"code":"c","message":"{}"}}"#,
            "m".repeat(513)
        );
        for invalid in [
            &b""[..],
            b"\xff",
            b"null",
            b"{}",
            br#"{"action":"ALLOW"}"#,
            br#"{"action":"block"}"#,
            br#"{"action":"allow","extra":1}"#,
            br#"{"action":"allow","body":{}}"#,
            br#"{"action":"deny","status":399,"code":"c","message":"m"}"#,
            br#"{"action":"deny","status":500,"code":"c","message":"m"}"#,
            br#"{"action":"deny","status":403,"code":"","message":"m"}"#,
            br#"{"action":"deny","status":403,"code":"Bad-Code","message":"m"}"#,
            br#"{"action":"deny","status":403,"code":"c"}"#,
            br#"{"action":"replace"}"#,
            br#"{"action":"replace","body":[1]}"#,
            br#"{"action":"replace","body":"text"}"#,
            br#"{"action":"replace","body":null}"#,
            br#"{"action":"allow"} trailing"#,
            long_code.as_bytes(),
            long_message.as_bytes(),
        ] {
            assert_eq!(parse(invalid), None, "{}", String::from_utf8_lossy(invalid));
        }
    }

    #[test]
    fn inputs_are_json_with_the_documented_fields() {
        let principal = Principal::virtual_key(
            "key-1".into(),
            "org\"1".into(),
            "t".into(),
            std::sync::Arc::new(crate::access::policy::Policy::unrestricted()),
        );
        let context = context(Operation::Messages, Some("fast"), Some("fast"), &principal);
        let request: Value =
            serde_json::from_slice(&request_input(&context, br#"{"model":"fast"}"#)).unwrap();
        assert_eq!(
            request,
            json!({
                "route": "messages",
                "alias": "fast",
                "model": "fast",
                "principal": {"organization": "org\"1", "team": "t", "key_id": "key-1"},
                "body": {"model": "fast"},
            })
        );
        let context = super::context(Operation::ChatCompletions, None, None, &principal);
        let response: Value =
            serde_json::from_slice(&response_input(&context, 200, "openai", br#"{"id":"r"}"#))
                .unwrap();
        assert_eq!(
            response,
            json!({
                "route": "chat_completions",
                "alias": null,
                "model": null,
                "principal": {"organization": "org\"1", "team": "t", "key_id": "key-1"},
                "status": 200,
                "provider": "openai",
                "body": {"id": "r"},
            })
        );
    }
}
