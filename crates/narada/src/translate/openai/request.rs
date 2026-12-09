//! Chat Completions request decoding and validation (section 6).

use std::collections::BTreeSet;

use axum::http::Uri;
use serde_json::{Map, Value, json};

use crate::{
    providers::capabilities::{Capabilities, Feature},
    translate::{
        error::{
            TranslationError,
            TranslationErrorCode::{InvalidRequest, UnsupportedFeature, UnsupportedParameter},
        },
        ir::{ChatRequest, Image, Message, Part, Role, Tool, ToolChoice},
    },
};

pub(crate) const ANTHROPIC_MODEL_PREFIX: &str = "anthropic/";

/// The upstream model for a Chat Completions body that selects translation.
pub(crate) fn translation_model(body: &[u8]) -> Option<String> {
    let value: Value = serde_json::from_slice(body).ok()?;
    upstream_model(value.as_object()?.get("model")?.as_str()?).map(str::to_owned)
}

fn upstream_model(model: &str) -> Option<&str> {
    model
        .strip_prefix(ANTHROPIC_MODEL_PREFIX)
        .filter(|model| !model.is_empty())
}

/// Decode and validate a Chat Completions body into the IR.
pub(crate) fn decode(
    body: &[u8],
    default_max_tokens: u32,
    provider: &Capabilities,
) -> Result<ChatRequest, TranslationError> {
    decode_with_model(body, default_max_tokens, provider, upstream_model)
}

/// Decode an aliased Chat Completions body. Routing supplies the upstream model.
pub(crate) fn decode_alias(
    body: &[u8],
    default_max_tokens: u32,
    provider: &Capabilities,
) -> Result<ChatRequest, TranslationError> {
    decode_with_model(body, default_max_tokens, provider, |model| Some(model))
}

fn decode_with_model(
    body: &[u8],
    default_max_tokens: u32,
    provider: &Capabilities,
    select_model: impl FnOnce(&str) -> Option<&str>,
) -> Result<ChatRequest, TranslationError> {
    let value: Value =
        serde_json::from_slice(body).map_err(|_| TranslationError::new(InvalidRequest, None))?;
    let request = Object::new(&value, "")?;
    request.check_fields(&[
        "model",
        "messages",
        "max_completion_tokens",
        "max_tokens",
        "temperature",
        "top_p",
        "stop",
        "stream",
        "stream_options",
        "tools",
        "tool_choice",
        "parallel_tool_calls",
        "user",
        "n",
        "logprobs",
        "presence_penalty",
        "frequency_penalty",
        "response_format",
        "modalities",
        "store",
        "reasoning_effort",
    ])?;

    let model = request.required("model", |value| select_model(value.as_str()?))?;
    let max_completion_tokens = request.optional("max_completion_tokens", positive_u32)?;
    let max_tokens = request.optional("max_tokens", positive_u32)?;
    let temperature = request.optional("temperature", unit_interval)?;
    let top_p = request.optional("top_p", unit_interval)?;
    let stop_sequences = decode_stop(request.field("stop"))?;
    let stream = request.optional("stream", Value::as_bool)?.unwrap_or(false);
    let include_usage = decode_stream_options(request.field("stream_options"), stream)?;
    let parallel_tool_calls = request.optional("parallel_tool_calls", Value::as_bool)?;
    let user = request.optional("user", Value::as_str)?.map(str::to_owned);
    check_default_parameters(&request)?;

    let mut features = RequestFeatures::default();
    if stream {
        features.record(Feature::Streaming, "stream");
    }
    let mut tools = Vec::new();
    if let Some(definitions) = request.optional("tools", Value::as_array)? {
        features.record(Feature::ToolUse, "tools");
        for (index, definition) in definitions.iter().enumerate() {
            tools.push(decode_tool(definition, format!("tools[{index}]"))?);
        }
    }
    let tool_choice = request
        .field("tool_choice")
        .map(decode_tool_choice)
        .transpose()?;
    if tool_choice.is_some() {
        features.record(Feature::ToolUse, "tool_choice");
    }
    if request.field("reasoning_effort").is_some() {
        features.record(Feature::Reasoning, "reasoning_effort");
    }
    if let Some(format) = request.field("response_format") {
        let format = Object::new(format, "response_format")?;
        if format.required("type", Value::as_str)? != "text" || format.fields.len() != 1 {
            features.record(Feature::StructuredOutput, "response_format");
        }
    }

    let mut system = Vec::new();
    let mut messages = Vec::new();
    for (index, message) in request
        .required("messages", Value::as_array)?
        .iter()
        .enumerate()
    {
        let message = Object::new(message, format!("messages[{index}]"))?;
        let Some(turn) = decode_message(message, &mut system, &mut features)? else {
            continue;
        };
        match messages.last_mut() {
            Some(Message { role, content }) if *role == turn.role => content.extend(turn.content),
            _ => messages.push(turn),
        }
    }
    let features = features.validate(provider)?;
    if !matches!(messages.first(), Some(message) if message.role == Role::User) {
        return Err(invalid("messages"));
    }

    Ok(ChatRequest {
        model: model.to_owned(),
        system,
        messages,
        max_tokens: max_completion_tokens
            .or(max_tokens)
            .unwrap_or(default_max_tokens),
        temperature,
        top_p,
        stop_sequences,
        stream,
        include_usage,
        tools,
        tool_choice,
        parallel_tool_calls,
        user,
        features,
    })
}

fn positive_u32(value: &Value) -> Option<u32> {
    u32::try_from(value.as_u64()?).ok().filter(|n| *n > 0)
}

fn unit_interval(value: &Value) -> Option<f64> {
    value.as_f64().filter(|n| (0.0..=1.0).contains(n))
}

fn decode_stop(value: Option<&Value>) -> Result<Vec<String>, TranslationError> {
    match value {
        None => Ok(Vec::new()),
        Some(Value::String(stop)) if !stop.is_empty() => Ok(vec![stop.clone()]),
        Some(Value::Array(stops)) if stops.len() <= 4 => stops
            .iter()
            .map(|stop| {
                stop.as_str()
                    .filter(|stop| !stop.is_empty())
                    .map(str::to_owned)
                    .ok_or_else(|| invalid("stop"))
            })
            .collect(),
        Some(_) => Err(invalid("stop")),
    }
}

fn decode_stream_options(value: Option<&Value>, stream: bool) -> Result<bool, TranslationError> {
    let Some(value) = value else {
        return Ok(false);
    };
    if !stream {
        return Err(invalid("stream_options"));
    }
    let options = Object::new(value, "stream_options")?;
    options.check_fields(&["include_usage"])?;
    Ok(options
        .optional("include_usage", Value::as_bool)?
        .unwrap_or(false))
}

fn check_default_parameters(request: &Object<'_>) -> Result<(), TranslationError> {
    if request
        .optional("n", |value| value.as_number().filter(|n| !n.is_f64()))?
        .is_some_and(|n| n.as_u64() != Some(1))
    {
        return Err(unsupported("n"));
    }
    for key in ["logprobs", "store"] {
        if request.optional(key, Value::as_bool)? == Some(true) {
            return Err(unsupported(key));
        }
    }
    for key in ["presence_penalty", "frequency_penalty"] {
        if request
            .optional(key, Value::as_f64)?
            .is_some_and(|n| n != 0.0)
        {
            return Err(unsupported(key));
        }
    }
    if let Some(modalities) = request.optional("modalities", Value::as_array)? {
        if modalities.iter().any(|mode| !mode.is_string()) {
            return Err(invalid("modalities"));
        }
        if modalities.as_slice() != ["text"] {
            return Err(unsupported("modalities"));
        }
    }
    Ok(())
}

fn decode_tool(value: &Value, path: String) -> Result<Tool, TranslationError> {
    let tool = Object::new(value, path)?;
    tool.check_fields(&["type", "function"])?;
    let function = function_object(&tool)?;
    function.check_fields(&["name", "description", "parameters", "strict"])?;
    if function.optional("strict", Value::as_bool)? == Some(true) {
        return Err(unsupported(function.path("strict")));
    }
    Ok(Tool {
        name: function.required("name", Value::as_str)?.to_owned(),
        description: function
            .optional("description", Value::as_str)?
            .map(str::to_owned),
        parameters: function
            .optional("parameters", Value::as_object)?
            .map_or_else(
                || json!({"type": "object"}),
                |schema| Value::Object(schema.clone()),
            ),
    })
}

fn decode_tool_choice(value: &Value) -> Result<ToolChoice, TranslationError> {
    if let Some(choice) = value.as_str() {
        return match choice {
            "auto" => Ok(ToolChoice::Auto),
            "none" => Ok(ToolChoice::None),
            "required" => Ok(ToolChoice::Required),
            _ => Err(invalid("tool_choice")),
        };
    }
    let choice = Object::new(value, "tool_choice")?;
    choice.check_fields(&["type", "function"])?;
    let function = function_object(&choice)?;
    function.check_fields(&["name"])?;
    Ok(ToolChoice::Named(
        function.required("name", Value::as_str)?.to_owned(),
    ))
}

fn function_object<'a>(object: &Object<'a>) -> Result<Object<'a>, TranslationError> {
    if object.required("type", Value::as_str)? != "function" {
        return Err(invalid(object.path("type")));
    }
    Object::new(object.required("function", Some)?, object.path("function"))
}

fn decode_message(
    message: Object<'_>,
    system: &mut Vec<String>,
    features: &mut RequestFeatures,
) -> Result<Option<Message>, TranslationError> {
    let role = message.required("role", Value::as_str)?;
    let fields: &[&str] = match role {
        "assistant" => &["role", "content", "name", "tool_calls", "refusal", "audio"],
        "tool" => &["role", "content", "name", "tool_call_id"],
        "system" | "developer" | "user" => &["role", "content", "name"],
        "function" => return Err(unsupported(message.path("role"))),
        _ => return Err(invalid(message.path("role"))),
    };
    message.check_fields(fields)?;
    for key in ["name", "refusal", "audio"] {
        if message.field(key).is_some() {
            return Err(unsupported(message.path(key)));
        }
    }

    let content_path = message.path("content");
    let (role, content) = match role {
        "system" | "developer" => {
            let value = message.required("content", Some)?;
            system.extend(decode_content(
                value,
                &content_path,
                features,
                str::to_owned,
                |part, kind, _| decode_text_part(part, kind),
            )?);
            return Ok(None);
        }
        "user" => {
            let value = message.required("content", Some)?;
            let content = decode_content(
                value,
                &content_path,
                features,
                text_part,
                |part, kind, features| {
                    if kind == "image_url" {
                        decode_image(part, features)
                    } else {
                        decode_text_part(part, kind).map(Part::Text)
                    }
                },
            )?;
            (Role::User, content)
        }
        "assistant" => {
            let mut content = Vec::new();
            if let Some(value) = message.field("content") {
                content = decode_content(
                    value,
                    &content_path,
                    features,
                    text_part,
                    |part, kind, _| decode_text_part(part, kind).map(Part::Text),
                )?;
            }
            if let Some(calls) = message.optional("tool_calls", Value::as_array)? {
                let path = message.path("tool_calls");
                features.record(Feature::ToolUse, &path);
                for (index, call) in calls.iter().enumerate() {
                    content.push(decode_tool_call(call, format!("{path}[{index}]"))?);
                }
            }
            (Role::Assistant, content)
        }
        "tool" => {
            features.record(Feature::ToolUse, message.path("role"));
            let call_id = message.required("tool_call_id", Value::as_str)?.to_owned();
            let value = message.required("content", Some)?;
            let content = decode_content(
                value,
                &content_path,
                features,
                str::to_owned,
                |part, kind, _| decode_text_part(part, kind),
            )?
            .concat();
            (Role::User, vec![Part::ToolResult { call_id, content }])
        }
        _ => return Err(invalid(message.path("role"))),
    };
    Ok(Some(Message { role, content }))
}

fn decode_content<T>(
    value: &Value,
    path: &str,
    features: &mut RequestFeatures,
    from_text: impl FnOnce(&str) -> T,
    mut from_part: impl FnMut(Object<'_>, &str, &mut RequestFeatures) -> Result<T, TranslationError>,
) -> Result<Vec<T>, TranslationError> {
    if let Some(text) = value.as_str() {
        return Ok(vec![from_text(text)]);
    }
    let parts = value.as_array().ok_or_else(|| invalid(path))?;
    let mut content = Vec::with_capacity(parts.len());
    for (index, part) in parts.iter().enumerate() {
        let part = Object::new(part, format!("{path}[{index}]"))?;
        let kind = part.required("type", Value::as_str)?;
        if kind == "file" {
            features.record(Feature::DocumentInput, part.path);
        } else {
            content.push(from_part(part, kind, features)?);
        }
    }
    Ok(content)
}

fn text_part(text: &str) -> Part {
    Part::Text(text.to_owned())
}

fn decode_text_part(part: Object<'_>, kind: &str) -> Result<String, TranslationError> {
    if kind != "text" {
        return Err(unsupported(part.path("type")));
    }
    part.check_fields(&["type", "text"])?;
    Ok(part.required("text", Value::as_str)?.to_owned())
}

fn decode_image(
    part: Object<'_>,
    features: &mut RequestFeatures,
) -> Result<Part, TranslationError> {
    part.check_fields(&["type", "image_url"])?;
    let image = Object::new(part.required("image_url", Some)?, part.path("image_url"))?;
    image.check_fields(&["url", "detail"])?;
    let url = image.required("url", Value::as_str)?;
    let source = if let Some((media_type, data)) = url
        .strip_prefix("data:")
        .and_then(|url| url.split_once(";base64,"))
    {
        if !matches!(
            media_type,
            "image/jpeg" | "image/png" | "image/gif" | "image/webp"
        ) || !valid_base64(data)
        {
            return Err(invalid(image.path("url")));
        }
        Image::Base64 {
            media_type: media_type.to_owned(),
            data: data.to_owned(),
        }
    } else if (url.starts_with("https://") || url.starts_with("http://"))
        && url
            .parse::<Uri>()
            .is_ok_and(|uri| !matches!(uri.host(), None | Some("" | "[]")))
    {
        Image::Url(url.to_owned())
    } else {
        return Err(invalid(image.path("url")));
    };
    features.record(Feature::ImageInput, image.path);
    Ok(Part::Image(source))
}

fn valid_base64(data: &str) -> bool {
    let payload = data.trim_end_matches('=');
    let padding = data.len() - payload.len();
    !payload.is_empty()
        && payload
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/'))
        && match padding {
            0 => payload.len() % 4 != 1,
            1 => payload.len() % 4 == 3,
            2 => payload.len() % 4 == 2,
            _ => false,
        }
}

fn decode_tool_call(value: &Value, path: String) -> Result<Part, TranslationError> {
    let call = Object::new(value, path)?;
    call.check_fields(&["id", "type", "function"])?;
    let function = function_object(&call)?;
    function.check_fields(&["name", "arguments"])?;
    let arguments = function.required("arguments", |value| {
        serde_json::from_str::<Map<String, Value>>(value.as_str()?).ok()
    })?;
    Ok(Part::ToolCall {
        id: call.required("id", Value::as_str)?.to_owned(),
        name: function.required("name", Value::as_str)?.to_owned(),
        arguments,
    })
}

#[derive(Default)]
struct RequestFeatures(Vec<(Feature, String)>);

impl RequestFeatures {
    fn record(&mut self, feature: Feature, path: impl Into<String>) {
        if !self.0.iter().any(|(recorded, _)| *recorded == feature) {
            self.0.push((feature, path.into()));
        }
    }

    fn validate(self, provider: &Capabilities) -> Result<BTreeSet<Feature>, TranslationError> {
        self.0
            .into_iter()
            .map(|(feature, path)| {
                if matches!(
                    feature,
                    Feature::Streaming | Feature::ToolUse | Feature::ImageInput
                ) && provider.supports_feature(feature)
                {
                    Ok(feature)
                } else {
                    Err(TranslationError::new(UnsupportedFeature, Some(path)))
                }
            })
            .collect()
    }
}

struct Object<'a> {
    fields: &'a Map<String, Value>,
    path: String,
}

impl<'a> Object<'a> {
    fn new(value: &'a Value, path: impl Into<String>) -> Result<Self, TranslationError> {
        let path = path.into();
        let fields = value.as_object().ok_or_else(|| invalid(path.clone()))?;
        Ok(Self { fields, path })
    }

    fn path(&self, key: &str) -> String {
        if self.path.is_empty() {
            key.to_owned()
        } else {
            format!("{}.{key}", self.path)
        }
    }

    fn check_fields(&self, allowed: &[&str]) -> Result<(), TranslationError> {
        if let Some(key) = self
            .fields
            .keys()
            .find(|key| !allowed.contains(&key.as_str()))
        {
            return Err(unsupported(self.path(key)));
        }
        Ok(())
    }

    fn field(&self, key: &str) -> Option<&'a Value> {
        self.fields.get(key).filter(|value| !value.is_null())
    }

    fn optional<T>(
        &self,
        key: &str,
        parse: impl FnOnce(&'a Value) -> Option<T>,
    ) -> Result<Option<T>, TranslationError> {
        self.field(key)
            .map(|value| parse(value).ok_or_else(|| invalid(self.path(key))))
            .transpose()
    }

    fn required<T>(
        &self,
        key: &str,
        parse: impl FnOnce(&'a Value) -> Option<T>,
    ) -> Result<T, TranslationError> {
        self.field(key)
            .and_then(parse)
            .ok_or_else(|| invalid(self.path(key)))
    }
}

fn invalid(path: impl Into<String>) -> TranslationError {
    let path = path.into();
    TranslationError::new(InvalidRequest, (!path.is_empty()).then_some(path))
}

fn unsupported(path: impl Into<String>) -> TranslationError {
    TranslationError::new(UnsupportedParameter, Some(path.into()))
}

/// The top-level `model` string of a JSON object body, if present.
pub(crate) fn alias_model(body: &[u8]) -> Option<String> {
    let value: Value = serde_json::from_slice(body).ok()?;
    value.as_object()?.get("model")?.as_str().map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use crate::providers::capabilities::Provider;

    use super::*;

    fn user_message() -> Value {
        json!({"role": "user", "content": "Hello"})
    }

    fn request() -> Value {
        json!({"model": "anthropic/example", "messages": [user_message()]})
    }

    fn decode_request(body: &Value) -> Result<ChatRequest, TranslationError> {
        decode(
            body.to_string().as_bytes(),
            4096,
            Provider::Anthropic.capabilities(),
        )
    }

    fn assert_error(
        result: Result<ChatRequest, TranslationError>,
        code: &str,
        param: Option<&str>,
    ) {
        let error = result.unwrap_err();
        assert_eq!((error.code(), error.param()), (code, param));
    }

    #[test]
    fn selects_only_prefixed_string_models_with_a_suffix() {
        for (body, expected) in [
            (
                r#"{"model":"anthropic/example/version"}"#,
                Some("example/version"),
            ),
            (r#"{"model":"anthropic/"}"#, None),
            (r#"{"model":"openai/example"}"#, None),
            (r#"{"model":42}"#, None),
            (r#"{"model":null}"#, None),
            (r#"{"nested":{"model":"anthropic/example"}}"#, None),
            (r#"[{"model":"anthropic/example"}]"#, None),
            (r#"{"model":"anthropic/example"} trailing"#, None),
            ("not JSON", None),
        ] {
            assert_eq!(
                translation_model(body.as_bytes()).as_deref(),
                expected,
                "{body}"
            );
        }
    }

    #[test]
    fn rejects_invalid_json_and_non_object_bodies() {
        for body in [b"broken".as_slice(), b"[]", b"null", b"42", &[255]] {
            let result = decode(body, 4096, Provider::Anthropic.capabilities());
            assert_error(result, "invalid_request", None);
        }
        assert_error(decode_request(&json!({})), "invalid_request", Some("model"));
        assert_error(
            decode_request(&json!({"model": "anthropic/example"})),
            "invalid_request",
            Some("messages"),
        );
    }

    #[test]
    fn rejects_invalid_or_unsupported_top_level_fields() {
        let invalid = "invalid_request";
        let unsupported = "unsupported_parameter";
        let feature = "unsupported_feature";
        for (field, value, code, param) in [
            ("extra", json!(true), unsupported, "extra"),
            ("extra", Value::Null, unsupported, "extra"),
            ("model", json!(42), invalid, "model"),
            ("model", Value::Null, invalid, "model"),
            ("model", json!("openai/example"), invalid, "model"),
            ("model", json!("anthropic/"), invalid, "model"),
            ("messages", json!({}), invalid, "messages"),
            ("messages", json!([]), invalid, "messages"),
            ("messages", Value::Null, invalid, "messages"),
            ("max_tokens", json!(0), invalid, "max_tokens"),
            ("max_tokens", json!(-1), invalid, "max_tokens"),
            ("max_tokens", json!(1.5), invalid, "max_tokens"),
            (
                "max_tokens",
                json!(4_294_967_296_u64),
                invalid,
                "max_tokens",
            ),
            (
                "max_completion_tokens",
                json!("1"),
                invalid,
                "max_completion_tokens",
            ),
            ("temperature", json!(1.1), invalid, "temperature"),
            ("temperature", json!("0"), invalid, "temperature"),
            ("top_p", json!(-0.1), invalid, "top_p"),
            ("top_p", json!(1.1), invalid, "top_p"),
            ("stop", json!(""), invalid, "stop"),
            ("stop", json!(false), invalid, "stop"),
            ("stop", json!(["a", ""]), invalid, "stop"),
            ("stop", json!([null]), invalid, "stop"),
            ("stop", json!(["a", "b", "c", "d", "e"]), invalid, "stop"),
            ("stream", json!(0), invalid, "stream"),
            ("stream_options", json!({}), invalid, "stream_options"),
            (
                "parallel_tool_calls",
                json!("false"),
                invalid,
                "parallel_tool_calls",
            ),
            ("user", json!({}), invalid, "user"),
            ("n", json!(2), unsupported, "n"),
            ("n", json!("1"), invalid, "n"),
            ("logprobs", json!(true), unsupported, "logprobs"),
            ("logprobs", json!(0), invalid, "logprobs"),
            (
                "presence_penalty",
                json!(0.1),
                unsupported,
                "presence_penalty",
            ),
            ("presence_penalty", json!([]), invalid, "presence_penalty"),
            (
                "frequency_penalty",
                json!(-1),
                unsupported,
                "frequency_penalty",
            ),
            (
                "frequency_penalty",
                json!("0"),
                invalid,
                "frequency_penalty",
            ),
            ("modalities", json!(["audio"]), unsupported, "modalities"),
            ("modalities", json!("text"), invalid, "modalities"),
            ("modalities", json!([1]), invalid, "modalities"),
            ("store", json!(true), unsupported, "store"),
            ("store", json!("false"), invalid, "store"),
            (
                "response_format",
                json!({"type": "json_object"}),
                feature,
                "response_format",
            ),
            (
                "response_format",
                json!({"type": "text", "extra": true}),
                feature,
                "response_format",
            ),
            ("response_format", json!("text"), invalid, "response_format"),
            (
                "response_format",
                json!({"type": 1}),
                invalid,
                "response_format.type",
            ),
            (
                "reasoning_effort",
                json!("low"),
                feature,
                "reasoning_effort",
            ),
        ] {
            let mut body = request();
            body[field] = value;
            assert_error(decode_request(&body), code, Some(param));
        }
    }

    #[test]
    fn validates_stream_options_and_both_token_limits() {
        for (options, code, param) in [
            (json!(false), "invalid_request", "stream_options"),
            (
                json!({"include_usage": 1}),
                "invalid_request",
                "stream_options.include_usage",
            ),
            (
                json!({"extra": true}),
                "unsupported_parameter",
                "stream_options.extra",
            ),
        ] {
            let mut body = request();
            body["stream"] = json!(true);
            body["stream_options"] = options;
            assert_error(decode_request(&body), code, Some(param));
        }
        let mut body = request();
        body["max_completion_tokens"] = json!(5);
        body["max_tokens"] = json!(-5);
        assert_error(decode_request(&body), "invalid_request", Some("max_tokens"));
    }

    #[test]
    fn rejects_invalid_or_unsupported_tool_definition_and_choice_fields() {
        let invalid = "invalid_request";
        let unsupported = "unsupported_parameter";
        for (field, value, code, param) in [
            ("tools", json!({}), invalid, "tools"),
            ("tools", json!([null]), invalid, "tools[0]"),
            (
                "tools",
                json!([{"type":"custom"}]),
                invalid,
                "tools[0].type",
            ),
            (
                "tools",
                json!([{"type":"function"}]),
                invalid,
                "tools[0].function",
            ),
            (
                "tools",
                json!([{"type":"function","function":{}}]),
                invalid,
                "tools[0].function.name",
            ),
            (
                "tools",
                json!([{"type":"function","function":{"name":"f","description":5}}]),
                invalid,
                "tools[0].function.description",
            ),
            (
                "tools",
                json!([{"type":"function","function":{"name":"f","parameters":[]}}]),
                invalid,
                "tools[0].function.parameters",
            ),
            (
                "tools",
                json!([{"type":"function","function":{"name":"f","strict":"true"}}]),
                invalid,
                "tools[0].function.strict",
            ),
            (
                "tools",
                json!([{"type":"function","function":{"name":"f","strict":true}}]),
                unsupported,
                "tools[0].function.strict",
            ),
            (
                "tools",
                json!([{"type":"function","function":{"name":"f","extra":5}}]),
                unsupported,
                "tools[0].function.extra",
            ),
            (
                "tools",
                json!([{"type":"function","function":{"name":"f"},"extra":5}]),
                unsupported,
                "tools[0].extra",
            ),
            ("tool_choice", json!(true), invalid, "tool_choice"),
            ("tool_choice", json!("any"), invalid, "tool_choice"),
            (
                "tool_choice",
                json!({"type":"tool","function":{"name":"f"}}),
                invalid,
                "tool_choice.type",
            ),
            (
                "tool_choice",
                json!({"type":"function","function":null}),
                invalid,
                "tool_choice.function",
            ),
            (
                "tool_choice",
                json!({"type":"function","function":{"name":1}}),
                invalid,
                "tool_choice.function.name",
            ),
            (
                "tool_choice",
                json!({"type":"function","function":{"name":"f","extra":5}}),
                unsupported,
                "tool_choice.function.extra",
            ),
        ] {
            let mut body = request();
            body[field] = value;
            assert_error(decode_request(&body), code, Some(param));
        }
    }

    #[test]
    fn rejects_invalid_or_unsupported_message_fields() {
        let invalid = "invalid_request";
        let unsupported = "unsupported_parameter";
        for (message, code, param) in [
            (json!(false), invalid, "messages[1]"),
            (json!({}), invalid, "messages[1].role"),
            (json!({"role":"unknown"}), invalid, "messages[1].role"),
            (
                json!({"role":"function","content":"legacy"}),
                unsupported,
                "messages[1].role",
            ),
            (
                json!({"role":"user","content":"hi","name":"example"}),
                unsupported,
                "messages[1].name",
            ),
            (
                json!({"role":"user","content":"hi","extra":true}),
                unsupported,
                "messages[1].extra",
            ),
            (
                json!({"role":"user","content":null}),
                invalid,
                "messages[1].content",
            ),
            (
                json!({"role":"developer","content":true}),
                invalid,
                "messages[1].content",
            ),
            (
                json!({"role":"user","content":[null]}),
                invalid,
                "messages[1].content[0]",
            ),
            (
                json!({"role":"user","content":[{}]}),
                invalid,
                "messages[1].content[0].type",
            ),
            (
                json!({"role":"user","content":[{"type":"input_audio"}]}),
                unsupported,
                "messages[1].content[0].type",
            ),
            (
                json!({"role":"user","content":[{"type":"text","text":false}]}),
                invalid,
                "messages[1].content[0].text",
            ),
            (
                json!({"role":"user","content":[{"type":"text","text":"hi","extra":false}]}),
                unsupported,
                "messages[1].content[0].extra",
            ),
            (
                json!({"role":"user","content":[{"type":"file","file":{"file_id":"example"}}]}),
                "unsupported_feature",
                "messages[1].content[0]",
            ),
            (
                json!({"role":"system","content":[{"type":"image_url"}]}),
                unsupported,
                "messages[1].content[0].type",
            ),
            (
                json!({"role":"assistant","content":1}),
                invalid,
                "messages[1].content",
            ),
            (
                json!({"role":"assistant","refusal":""}),
                unsupported,
                "messages[1].refusal",
            ),
            (
                json!({"role":"assistant","audio":{}}),
                unsupported,
                "messages[1].audio",
            ),
            (
                json!({"role":"assistant","tool_calls":{}}),
                invalid,
                "messages[1].tool_calls",
            ),
            (
                json!({"role":"assistant","tool_calls":[{}]}),
                invalid,
                "messages[1].tool_calls[0].type",
            ),
            (
                json!({"role":"assistant","tool_calls":[{"type":"function","function":{"name":"f","arguments":"{}"}}]}),
                invalid,
                "messages[1].tool_calls[0].id",
            ),
            (
                json!({"role":"assistant","tool_calls":[{"id":"call","type":"function","function":{"arguments":"{}"}}]}),
                invalid,
                "messages[1].tool_calls[0].function.name",
            ),
            (
                json!({"role":"tool","content":"result"}),
                invalid,
                "messages[1].tool_call_id",
            ),
            (
                json!({"role":"tool","tool_call_id":"call"}),
                invalid,
                "messages[1].content",
            ),
        ] {
            let mut body = request();
            body["messages"] = json!([user_message(), message]);
            assert_error(decode_request(&body), code, Some(param));
        }

        for messages in [
            json!([{"role":"system","content":"instructions"}]),
            json!([{"role":"system","content":"instructions"},{"role":"assistant","content":"hi"}]),
        ] {
            let mut body = request();
            body["messages"] = messages;
            assert_error(decode_request(&body), invalid, Some("messages"));
        }
    }

    #[test]
    fn rejects_invalid_image_urls_and_tool_arguments_with_nested_paths() {
        for url in [
            Value::Null,
            json!(1),
            json!("data:image/svg+xml;base64,AA=="),
            json!("data:image/png,AA=="),
            json!("data:image/png;base64,"),
            json!("data:image/png;base64,invalid!"),
            json!("ftp://example.test/image"),
            json!("https://"),
            json!("http://:80/image"),
        ] {
            let mut body = request();
            body["messages"][0]["content"] = json!([{"type":"image_url","image_url":{"url":url}}]);
            assert_error(
                decode_request(&body),
                "invalid_request",
                Some("messages[0].content[0].image_url.url"),
            );
        }

        for arguments in [
            json!("["),
            json!("[]"),
            json!("null"),
            json!("1"),
            json!({}),
        ] {
            let mut body = request();
            body["messages"] = json!([
                user_message(),
                {"role":"assistant","tool_calls":[{"id":"call","type":"function","function":{
                    "name":"f","arguments":arguments
                }}]}
            ]);
            assert_error(
                decode_request(&body),
                "invalid_request",
                Some("messages[1].tool_calls[0].function.arguments"),
            );
        }
    }

    #[test]
    fn treats_explicit_null_optional_fields_as_absent() {
        let expected = decode_request(&request()).unwrap();
        let mut body = request();
        for field in [
            "max_completion_tokens",
            "max_tokens",
            "temperature",
            "top_p",
            "stop",
            "stream",
            "stream_options",
            "tools",
            "tool_choice",
            "parallel_tool_calls",
            "user",
            "n",
            "logprobs",
            "presence_penalty",
            "frequency_penalty",
            "response_format",
            "modalities",
            "store",
            "reasoning_effort",
        ] {
            body[field] = Value::Null;
        }
        assert_eq!(decode_request(&body).unwrap(), expected);

        body["stream"] = json!(true);
        body["stream_options"] = json!({"include_usage":null});
        body["tools"] = json!([{
            "type":"function",
            "function":{"name":"f","description":null,"parameters":null,"strict":null}
        }]);
        body["messages"] = json!([
            user_message(),
            {"role":"assistant","content":null,"tool_calls":null,"audio":null,"refusal":null}
        ]);
        let request = decode_request(&body).unwrap();
        assert!(!request.include_usage);
        assert_eq!(request.tools[0].description, None);
        assert_eq!(request.tools[0].parameters, json!({"type":"object"}));
        assert!(request.messages[1].content.is_empty());
    }

    #[test]
    fn records_features_and_validates_each_against_provider_capabilities() {
        let mut body = request();
        body["stream"] = json!(true);
        body["stream_options"] = json!({"include_usage":true});
        body["tools"] = json!([{"type":"function","function":{"name":"f"}}]);
        body["tool_choice"] = json!("auto");
        body["messages"][0]["content"] = json!([
            {"type":"image_url","image_url":{"url":"https://example.test/one"}},
            {"type":"image_url","image_url":{"url":"https://example.test/two"}}
        ]);
        let translated = decode_request(&body).unwrap();
        assert!(translated.include_usage);
        assert_eq!(
            translated.features,
            BTreeSet::from([Feature::Streaming, Feature::ToolUse, Feature::ImageInput])
        );

        for (features, param) in [
            (&[Feature::ToolUse, Feature::ImageInput], "stream"),
            (&[Feature::Streaming, Feature::ImageInput], "tools"),
            (
                &[Feature::Streaming, Feature::ToolUse],
                "messages[0].content[0].image_url",
            ),
        ] {
            let provider = Capabilities {
                operations: &[],
                features,
            };
            assert_error(
                decode(body.to_string().as_bytes(), 4096, &provider),
                "unsupported_feature",
                Some(param),
            );
        }
    }

    #[test]
    fn tool_choice_and_tool_history_each_introduce_tool_use() {
        let provider = Capabilities {
            operations: &[],
            features: &[],
        };
        for (options, param) in [
            (json!({"tool_choice":"none"}), "tool_choice"),
            (
                json!({"messages":[user_message(),{"role":"assistant","tool_calls":[{
                    "id":"call","type":"function","function":{"name":"f","arguments":"{}"}
                }]}]}),
                "messages[1].tool_calls",
            ),
            (
                json!({"messages":[user_message(),{"role":"tool","tool_call_id":"call","content":"result"}]}),
                "messages[1].role",
            ),
        ] {
            let mut body = request();
            for (field, value) in options.as_object().unwrap() {
                body[field] = value.clone();
            }
            assert_error(
                decode(body.to_string().as_bytes(), 4096, &provider),
                "unsupported_feature",
                Some(param),
            );
        }
    }

    #[test]
    fn alias_model_extracts_any_top_level_model_string() {
        assert_eq!(alias_model(br#"{"model":"fast"}"#).as_deref(), Some("fast"));
        assert_eq!(
            alias_model(br#"{"model":"anthropic/claude-sonnet-4-5"}"#).as_deref(),
            Some("anthropic/claude-sonnet-4-5")
        );
        assert_eq!(alias_model(br#"{"model":""}"#).as_deref(), Some(""));

        for invalid in [
            br#"{}"# as &[u8],
            br#"{"model":null}"#,
            br#"{"model":42}"#,
            br#"{"model":["fast"]}"#,
            br#"{"nested":{"model":"fast"}}"#,
            br#"[]"#,
            br#""fast""#,
            br#"{not json"#,
            b"",
        ] {
            assert_eq!(alias_model(invalid), None);
        }
    }
}
