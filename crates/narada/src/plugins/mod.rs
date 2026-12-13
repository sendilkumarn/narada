//! WebAssembly request and response hooks (Milestone 12, section 6).
//!
//! Built with the `wasm` cargo feature. Without it, [`Plugins`] has no
//! values, configured plugins fail startup, and both hook points return
//! their input unchanged. The inference pipeline calls [`on_request`] after
//! authentication and [`ResponseHooks::on_response`] before metering.

#[cfg(feature = "wasm")]
mod protocol;
#[cfg(feature = "wasm")]
mod runtime;
#[cfg(all(test, feature = "wasm"))]
pub(crate) mod testing;
#[cfg(all(test, feature = "wasm"))]
mod tests;

use std::sync::Arc;

use axum::{body::Bytes, http::HeaderMap, response::Response};

use crate::{
    access::principal::Principal,
    config::PluginConfig,
    observability::metrics::Metrics,
    providers::capabilities::{Operation, Provider},
};

/// The upstream response bytes a response hook reads; larger bodies fail
/// as upstream errors.
pub(crate) const RESPONSE_BODY_LIMIT: usize = 16 * 1024 * 1024;

#[cfg(feature = "wasm")]
pub(crate) use runtime::Plugins;

/// Plugins are never loaded without the `wasm` feature.
#[cfg(not(feature = "wasm"))]
pub(crate) enum Plugins {}

/// Loads the configured plugins; `None` when there are none.
///
/// # Errors
/// Fails when plugins are configured without the `wasm` feature, or when a
/// module cannot be read, fails its `sha256` pin, has imports, or lacks a
/// required export. Errors name the plugin.
#[cfg_attr(not(feature = "wasm"), allow(unused_variables))]
pub(crate) fn load(
    configs: &[PluginConfig],
    request_body_limit: usize,
    metrics: &Metrics,
) -> anyhow::Result<Option<Arc<Plugins>>> {
    if configs.is_empty() {
        return Ok(None);
    }
    #[cfg(feature = "wasm")]
    {
        Plugins::load(configs, request_body_limit, metrics).map(|plugins| Some(Arc::new(plugins)))
    }
    #[cfg(not(feature = "wasm"))]
    {
        anyhow::bail!("plugins require the wasm feature")
    }
}

#[cfg(feature = "wasm")]
/// Whether `headers` describe a JSON body that response hooks apply to.
fn is_json(headers: &HeaderMap) -> bool {
    use axum::http::header;
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"))
}

/// The response hooks of one request, with the request facts they see.
#[derive(Clone, Default)]
pub(crate) struct ResponseHooks(#[cfg(feature = "wasm")] Option<Arc<Exchange>>);

impl std::fmt::Debug for ResponseHooks {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ResponseHooks")
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "wasm")]
struct Exchange {
    plugins: Arc<Plugins>,
    operation: Operation,
    /// The input document's context fields; see [`protocol::context`].
    context: String,
}

/// Runs the request hooks over `body` in configuration order. Returns the
/// body to serve, possibly replaced, and the request's response hooks; or
/// the response that ends the request.
#[cfg_attr(not(feature = "wasm"), allow(unused_variables, clippy::unused_async))]
pub(crate) async fn on_request(
    plugins: Option<&Arc<Plugins>>,
    operation: Operation,
    principal: &Principal,
    body: Bytes,
    is_alias: impl Fn(&str) -> bool,
) -> Result<(Bytes, ResponseHooks), Response> {
    #[cfg(feature = "wasm")]
    if let Some(plugins) = plugins {
        return hooks::on_request(plugins, operation, principal, body, is_alias).await;
    }
    Ok((body, ResponseHooks::default()))
}

impl ResponseHooks {
    /// Whether a response with `headers` goes through response hooks: any
    /// are configured and the body is JSON (so not an event stream).
    pub(crate) fn applies(&self, headers: &HeaderMap) -> bool {
        #[cfg(feature = "wasm")]
        if let Some(exchange) = &self.0 {
            return exchange.plugins.hooked(true).next().is_some() && is_json(headers);
        }
        let _ = headers;
        false
    }

    /// Runs the response hooks over a buffered upstream `body`. Returns the
    /// replacement body, if any, or the response that replaces the
    /// upstream's. A body that is not a JSON object skips the hooks.
    #[cfg_attr(not(feature = "wasm"), allow(unused_variables, clippy::unused_async))]
    pub(crate) async fn on_response(
        &self,
        provider: Provider,
        status: u16,
        body: &Bytes,
    ) -> Result<Option<Bytes>, Response> {
        #[cfg(feature = "wasm")]
        if let Some(exchange) = &self.0 {
            return hooks::on_response(exchange, provider, status, body).await;
        }
        Ok(None)
    }
}

#[cfg(feature = "wasm")]
mod hooks {
    use axum::{
        Json,
        response::{IntoResponse, Response},
    };
    use serde_json::{Map, Value, json};

    use super::{
        Arc, Bytes, Exchange, Operation, Plugins, Principal, Provider, RESPONSE_BODY_LIMIT,
        ResponseHooks,
        protocol::{self, Denial},
        runtime::Verdict,
    };
    use crate::{
        error::GatewayError,
        translate::error::{TranslationError, TranslationErrorCode},
    };

    /// Room for the output document around a replaced body.
    const OUTPUT_ENVELOPE_BYTES: usize = 4096;

    /// The model of a JSON object body; `Err` when the body is not one.
    fn model(body: &[u8]) -> Result<Option<String>, ()> {
        let object: Map<String, Value> = serde_json::from_slice(body).map_err(drop)?;
        Ok(object
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_owned))
    }

    fn context(
        operation: Operation,
        principal: &Principal,
        model: Option<&str>,
        is_alias: &impl Fn(&str) -> bool,
    ) -> String {
        let alias = model.filter(|model| is_alias(model));
        protocol::context(operation, alias, model, principal)
    }

    pub(super) async fn on_request(
        plugins: &Arc<Plugins>,
        operation: Operation,
        principal: &Principal,
        mut body: Bytes,
        is_alias: impl Fn(&str) -> bool,
    ) -> Result<(Bytes, ResponseHooks), Response> {
        let limit = plugins.request_body_limit;
        for plugin in plugins.hooked(false) {
            // Request hooks see JSON objects only; anything else is refused
            // rather than passed through unchecked.
            let Ok(model) = model(&body) else {
                return Err(invalid_body(operation));
            };
            let context = context(operation, principal, model.as_deref(), &is_alias);
            let input = protocol::request_input(&context, &body);
            match plugins
                .call(plugin, false, input, limit + OUTPUT_ENVELOPE_BYTES)
                .await
            {
                Verdict::Allow => {}
                Verdict::Deny(denial) => return Err(deny(operation, denial)),
                Verdict::Replace(replaced) => {
                    // The replacement is checked like a client body.
                    if replaced.len() > limit {
                        return Err(GatewayError::RequestBodyTooLarge.into_response());
                    }
                    body = Bytes::from(replaced);
                }
                Verdict::Failed => return Err(GatewayError::PluginFailed.into_response()),
            }
        }
        let hooks = if plugins.hooked(true).next().is_some() {
            let model = model(&body).ok().flatten();
            ResponseHooks(Some(Arc::new(Exchange {
                plugins: Arc::clone(plugins),
                operation,
                context: context(operation, principal, model.as_deref(), &is_alias),
            })))
        } else {
            ResponseHooks::default()
        };
        Ok((body, hooks))
    }

    pub(super) async fn on_response(
        exchange: &Exchange,
        provider: Provider,
        status: u16,
        body: &Bytes,
    ) -> Result<Option<Bytes>, Response> {
        if serde_json::from_slice::<Map<String, Value>>(body).is_err() {
            return Ok(None);
        }
        let mut replaced: Option<Bytes> = None;
        for plugin in exchange.plugins.hooked(true) {
            let current = replaced.as_ref().unwrap_or(body);
            let input =
                protocol::response_input(&exchange.context, status, provider.name(), current);
            match exchange
                .plugins
                .call(
                    plugin,
                    true,
                    input,
                    RESPONSE_BODY_LIMIT + OUTPUT_ENVELOPE_BYTES,
                )
                .await
            {
                Verdict::Allow => {}
                Verdict::Deny(denial) => return Err(deny(exchange.operation, denial)),
                Verdict::Replace(body) => replaced = Some(Bytes::from(body)),
                Verdict::Failed => return Err(GatewayError::PluginFailed.into_response()),
            }
        }
        Ok(replaced)
    }

    fn invalid_body(operation: Operation) -> Response {
        match operation {
            Operation::ChatCompletions | Operation::Embeddings | Operation::Responses => {
                TranslationError::new(TranslationErrorCode::InvalidRequest, None).into_response()
            }
            Operation::Messages => GatewayError::InvalidJsonBody.into_response(),
        }
    }

    /// Renders a plugin's denial in the route's error format.
    fn deny(operation: Operation, denial: Denial) -> Response {
        let Denial {
            status,
            code,
            message,
        } = denial;
        let body = match operation {
            Operation::ChatCompletions | Operation::Embeddings | Operation::Responses => {
                json!({"error": {"code": code, "message": message}})
            }
            Operation::Messages => {
                let kind = match status.as_u16() {
                    401 => "authentication_error",
                    403 => "permission_error",
                    404 => "not_found_error",
                    413 => "request_too_large",
                    429 => "rate_limit_error",
                    _ => "invalid_request_error",
                };
                json!({"type": "error", "error": {"type": kind, "message": message}})
            }
        };
        (status, Json(body)).into_response()
    }
}

#[cfg(all(test, not(feature = "wasm")))]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::config::FailurePolicy;

    #[test]
    fn configured_plugins_require_the_wasm_feature() {
        let config = PluginConfig {
            name: "p".to_owned(),
            path: "p.wasm".into(),
            sha256: None,
            request: true,
            response: false,
            failure: FailurePolicy::Deny,
            fuel: 1_000,
            max_memory_bytes: 65_536,
            timeout: Duration::from_millis(1),
        };
        let metrics = Metrics::default();
        let error = load(&[config], 4096, &metrics).err().unwrap();
        assert_eq!(error.to_string(), "plugins require the wasm feature");
        assert!(load(&[], 4096, &metrics).unwrap().is_none());
    }
}
