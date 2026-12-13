mod admitted;
mod estimate;
mod metered;
mod respond;
mod routed;

pub(crate) use metered::Meter;

use std::{
    error::Error,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::{Instant, SystemTime},
};

use axum::{
    Extension, Router,
    body::{Body, Bytes, HttpBody, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use http_body_util::LengthLimitError;
use hyper::body::{Frame, SizeHint};
use uuid::Uuid;

use crate::{
    REQUEST_ID_HEADER,
    access::{keys::KeyStore, principal::Principal},
    auth::{
        Authenticator, CredentialHeaders, GatewayAuth, GatewayKeys, log_denied, require_gateway_key,
    },
    cache::{CACHE_STATUS_HEADER, ResponseCache, extract_usage_tag},
    control::snapshot::{Live, Snapshot},
    error::{ErrorDialect, GatewayError, apply_dialect},
    limits::Estimate,
    metering::sink::UsageSink,
    observability::{
        metrics::{AttemptResult, Denial, Metrics},
        tracing::{self as traces, Routed},
    },
    plugins::{self, Plugins, ResponseHooks},
    providers::{
        Adapter,
        capabilities::{Dialect, Operation, Provider},
    },
    routing::{plan::NoDeployment, rules::Requester},
    translate::{
        self, anthropic,
        error::{TranslationError, TranslationErrorCode},
        openai::request::{alias_model, decode, translation_model},
    },
    transport::{Transport, TransportError},
};

#[cfg(test)]
use crate::{limits::admission::Limiter, routing::plan::AliasTable};

use self::{
    admitted::Admitted,
    metered::{Attempt, Observed, request_stream_usage},
    respond::Sent,
};

/// The output token estimate of an unlimited gateway; never used while no
/// level sets a token or cost limit.
#[cfg(test)]
const DEFAULT_OUTPUT_TOKENS: u32 = 4096;

pub(crate) struct Inference {
    authenticator: Authenticator,
    live: Live,
    providers: Vec<(Adapter, Transport)>,
    default_max_tokens: u32,
    max_attempts: u32,
    sink: UsageSink,
    default_output_tokens: u32,
    metrics: Arc<Metrics>,
    /// WebAssembly hooks; always `None` without the `wasm` feature.
    plugins: Option<Arc<Plugins>>,
    /// Opt-in bounded deterministic response cache.
    cache: Option<Arc<ResponseCache>>,
}

/// Inference settings that do not change while serving.
pub(crate) struct InferenceSettings {
    pub(crate) default_max_tokens: u32,
    pub(crate) max_attempts: u32,
    /// The output token estimate of requests without a positive limit of
    /// their own.
    pub(crate) default_output_tokens: u32,
}

impl Inference {
    /// Serves `providers` with the catalog of `live`. Each request reads the
    /// current snapshot at its start; static keys come from `static_keys`.
    pub(crate) fn from_live(
        static_keys: GatewayKeys,
        providers: Vec<(Adapter, Transport)>,
        live: Live,
        sink: UsageSink,
        settings: InferenceSettings,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            authenticator: Authenticator::new(static_keys, KeyStore::default()),
            live,
            providers,
            default_max_tokens: settings.default_max_tokens,
            max_attempts: settings.max_attempts,
            sink,
            default_output_tokens: settings.default_output_tokens,
            metrics,
            plugins: None,
            cache: None,
        }
    }

    /// Runs `plugins` at the request and response hook points. Plugins make
    /// every request buffered.
    pub(crate) fn with_plugins(mut self, plugins: Option<Arc<Plugins>>) -> Self {
        self.plugins = plugins;
        self
    }

    /// Enables the bounded deterministic response cache.
    pub(crate) fn with_cache(mut self, cache: Option<Arc<ResponseCache>>) -> Self {
        self.cache = cache;
        self
    }

    /// Serves a fixed snapshot of `virtual_keys` and `aliases` priced by
    /// `meter`, without limits.
    #[cfg(test)]
    pub(crate) fn new(
        static_keys: GatewayKeys,
        virtual_keys: KeyStore,
        providers: Vec<(Adapter, Transport)>,
        default_max_tokens: u32,
        aliases: AliasTable,
        max_attempts: u32,
        meter: Arc<Meter>,
    ) -> Self {
        let snapshot = Snapshot::from_parts(
            crate::catalog::Catalog::default(),
            virtual_keys,
            aliases,
            (*meter.prices).clone(),
            Arc::new(Limiter::new(Vec::new())),
        );
        Self::from_live(
            static_keys,
            providers,
            Live::fixed(snapshot),
            meter.sink.clone(),
            InferenceSettings {
                default_max_tokens,
                max_attempts,
                default_output_tokens: DEFAULT_OUTPUT_TOKENS,
            },
            Arc::clone(&meter.metrics),
        )
    }

    /// Enforces `limiter`, estimating `default_output_tokens` output tokens
    /// for requests without a positive limit of their own.
    #[cfg(test)]
    pub(crate) fn with_limits(mut self, limiter: Arc<Limiter>, default_output_tokens: u32) -> Self {
        self.live = Live::fixed(self.live.load().with_limiter(limiter));
        self.default_output_tokens = default_output_tokens;
        self
    }

    /// Replaces the clock that decides virtual key expiry.
    #[cfg(test)]
    pub(crate) fn with_clock(mut self, clock: fn() -> std::time::SystemTime) -> Self {
        self.authenticator = self.authenticator.with_clock(clock);
        self
    }

    fn provider(&self, provider: Provider) -> Option<&(Adapter, Transport)> {
        self.providers
            .iter()
            .find(|(adapter, _)| adapter.provider() == provider)
    }

    /// The prices of `snapshot` and the usage sink, for one request's attempts.
    fn meter(&self, snapshot: &Snapshot) -> Meter {
        Meter {
            prices: Arc::clone(snapshot.prices()),
            sink: self.sink.clone(),
            metrics: Arc::clone(&self.metrics),
        }
    }

    /// Estimates a buffered request (section 4), pricing it with every
    /// (provider, model) that could serve it at the current time.
    /// Aliased requests price the deployments the applied `rule` admits.
    fn estimate(
        &self,
        snapshot: &Snapshot,
        operation: Operation,
        body: &[u8],
        rule: Option<usize>,
    ) -> Estimate {
        let request = estimate::request(body, operation, self.default_output_tokens);
        let Some(model) = request.model.as_deref() else {
            return estimate::estimate(request.tokens, []);
        };
        let prices = snapshot.prices();
        let now = SystemTime::now();
        let price = |(provider, model): (Provider, &str)| {
            prices.price(provider, model, now).map(|(price, _)| price)
        };
        let aliases = snapshot.aliases();
        if aliases.contains(model) {
            return estimate::estimate(
                request.tokens,
                aliases
                    .eligible_models(model, rule, operation)
                    .filter_map(price),
            );
        }
        let translated = (operation == Operation::ChatCompletions
            && self.provider(Provider::Anthropic).is_some())
        .then(|| translation_model(body))
        .flatten();
        let target = match &translated {
            Some(upstream) => (Provider::Anthropic, upstream.as_str()),
            None => (native_provider(operation), model),
        };
        estimate::estimate(request.tokens, price(target))
    }

    pub(super) fn mount(self, mut app: Router, max_request_body_bytes: usize) -> Router {
        let inference = Arc::new(self);
        // Without management changes, the snapshot read here serves every
        // request, so the buffering decisions are made once.
        let snapshot = inference.live.load();
        let swappable = inference.live.is_swappable();
        for operation in [
            Operation::ChatCompletions,
            Operation::Messages,
            Operation::Embeddings,
            Operation::Responses,
        ] {
            let (credentials, dialect) = match operation {
                Operation::ChatCompletions | Operation::Embeddings | Operation::Responses => {
                    (CredentialHeaders::Bearer, ErrorDialect::Narada)
                }
                Operation::Messages => (CredentialHeaders::BearerOrApiKey, ErrorDialect::Anthropic),
            };
            // Custom providers serve only aliases.
            let native = inference.providers.iter().find(|(adapter, _)| {
                let provider = adapter.provider();
                provider.is_built_in() && provider.capabilities().supports_operation(operation)
            });
            let any_capable = inference.providers.iter().any(|(adapter, _)| {
                let provider = adapter.provider();
                (operation == Operation::Messages
                    && matches!(provider.dialect(), Dialect::Anthropic | Dialect::OpenAi))
                    || provider.capabilities().supports_operation(operation)
            });
            let buffered_state = BufferedInference {
                inference: Arc::clone(&inference),
                operation,
                max_request_body_bytes,
            };
            let route = match (operation, native) {
                // Streaming chat bodies may need stream usage requested.
                (Operation::ChatCompletions, _) => post(buffered).with_state(buffered_state),
                // Embeddings & Responses are mounted whenever OpenAI or an
                // OpenAI-dialect custom provider / alias is available.
                (Operation::Embeddings | Operation::Responses, native) => {
                    if native.is_some()
                        || snapshot.aliases().serves(operation)
                        || (swappable && any_capable)
                    {
                        post(buffered).with_state(buffered_state)
                    } else {
                        continue;
                    }
                }
                // Changes can add model allowlists, token and cost limits,
                // and aliases while serving, so each request decides.
                (Operation::Messages, Some(native)) if swappable => {
                    post(dispatch).with_state(DispatchInference {
                        buffered: buffered_state,
                        native: NativeInference {
                            upstream: native.clone(),
                            inference: Arc::clone(&inference),
                            operation,
                        },
                    })
                }
                // A custom provider or OpenAI reverse-translation alias can
                // serve Messages aliases added later through the management API.
                (Operation::Messages, None) if swappable && any_capable => {
                    post(buffered).with_state(buffered_state)
                }
                (Operation::Messages, native) => {
                    // Model allowlists are checked against the buffered
                    // body, from which token and cost limits also estimate.
                    let buffer = snapshot.aliases().serves(operation)
                        || ((snapshot.needs_body() || inference.plugins.is_some())
                            && native.is_some());
                    if buffer {
                        post(buffered).with_state(buffered_state)
                    } else if let Some(native) = native {
                        post(forward).with_state(NativeInference {
                            upstream: native.clone(),
                            inference: Arc::clone(&inference),
                            operation,
                        })
                    } else {
                        continue;
                    }
                }
            };
            let auth = middleware::from_fn_with_state(
                GatewayAuth::new(
                    inference.authenticator.clone(),
                    credentials,
                    operation,
                    Arc::clone(&inference.metrics),
                ),
                require_gateway_key,
            );
            // The snapshot is read once, before authentication, and used
            // for the whole request.
            let route = route
                .route_layer(auth)
                .route_layer(middleware::from_fn_with_state(
                    inference.live.clone(),
                    with_snapshot,
                ));
            let router = with_inference_limits(
                Router::new().route(operation.path(), route),
                max_request_body_bytes,
            );
            let router = match dialect {
                ErrorDialect::Narada => router,
                ErrorDialect::Anthropic => {
                    router.route_layer(middleware::from_fn_with_state(dialect, apply_dialect))
                }
            };
            app = app.merge(router);
        }
        let models_route = get(list_models)
            .route_layer(middleware::from_fn_with_state(
                GatewayAuth::any_route(
                    inference.authenticator.clone(),
                    CredentialHeaders::Bearer,
                    Arc::clone(&inference.metrics),
                ),
                require_gateway_key,
            ))
            .route_layer(middleware::from_fn_with_state(
                inference.live.clone(),
                with_snapshot,
            ));
        app = app.merge(
            Router::new()
                .route("/v1/models", models_route)
                .method_not_allowed_fallback(|| async { GatewayError::MethodNotAllowed }),
        );
        app
    }
}

/// Lists configured model aliases visible to the authenticated principal in
/// the OpenAI `/v1/models` format.
async fn list_models(
    Extension(snapshot): Extension<Arc<Snapshot>>,
    Extension(principal): Extension<Principal>,
) -> Response {
    let data: Vec<serde_json::Value> = snapshot
        .aliases()
        .names()
        .into_iter()
        .filter(|name| principal.policy().allows_model(Some(name)))
        .map(|id| {
            serde_json::json!({
                "id": id,
                "object": "model",
                "created": 0,
                "owned_by": "narada",
            })
        })
        .collect();
    axum::Json(serde_json::json!({
        "object": "list",
        "data": data,
    }))
    .into_response()
}

/// Carries the current snapshot as a request extension.
async fn with_snapshot(State(live): State<Live>, mut request: Request, next: Next) -> Response {
    request.extensions_mut().insert(live.load());
    next.run(request).await
}

/// The Messages route of a gateway whose catalog may change while serving.
#[derive(Clone)]
struct DispatchInference {
    buffered: BufferedInference,
    native: NativeInference,
}

/// Buffers the request when the request's snapshot needs its body, and
/// forwards it unbuffered otherwise, as a fixed gateway decides at startup.
async fn dispatch(
    State(state): State<DispatchInference>,
    Extension(snapshot): Extension<Arc<Snapshot>>,
    request_id: Extension<Uuid>,
    exceeded: Extension<UploadLimit>,
    request: Request,
) -> Response {
    if snapshot.aliases().serves(state.buffered.operation)
        || snapshot.needs_body()
        || state.buffered.inference.plugins.is_some()
    {
        buffered(
            State(state.buffered),
            Extension(snapshot),
            request_id,
            exceeded,
            request,
        )
        .await
    } else {
        forward(
            State(state.native),
            Extension(snapshot),
            request_id,
            exceeded,
            request,
        )
        .await
        .into_response()
    }
}

fn with_inference_limits(router: Router, max_request_body_bytes: usize) -> Router {
    let router = router.method_not_allowed_fallback(|| async { GatewayError::MethodNotAllowed });
    super::with_body_limit(router, max_request_body_bytes).layer(middleware::from_fn_with_state(
        max_request_body_bytes,
        track_upload,
    ))
}

#[derive(Clone)]
struct BufferedInference {
    inference: Arc<Inference>,
    operation: Operation,
    max_request_body_bytes: usize,
}

async fn buffered(
    State(state): State<BufferedInference>,
    Extension(snapshot): Extension<Arc<Snapshot>>,
    Extension(request_id): Extension<Uuid>,
    Extension(exceeded): Extension<UploadLimit>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let body = match to_bytes(body, state.max_request_body_bytes).await {
        Ok(body) => body,
        Err(error) => {
            if exceeded.0.load(Ordering::Acquire)
                || error
                    .source()
                    .is_some_and(|source| source.is::<LengthLimitError>())
            {
                return GatewayError::RequestBodyTooLarge.into_response();
            }
            return match state.operation {
                Operation::ChatCompletions | Operation::Embeddings | Operation::Responses => {
                    TranslationError::new(TranslationErrorCode::InvalidRequest, None)
                        .into_response()
                }
                Operation::Messages => GatewayError::UpstreamError.into_response(),
            };
        }
    };

    // Authentication inserts the principal before any inference handler
    // runs. Without one the handler was reached unauthenticated, so fail
    // closed rather than skip the model check.
    let Some(principal) = parts.extensions.get::<Principal>().cloned() else {
        return GatewayError::Unauthorized.into_response();
    };
    let inference = &state.inference;
    // Request hooks see the body before alias resolution and admission; a
    // replaced body goes through the checks below like a client's.
    let (body, hooks) = match plugins::on_request(
        inference.plugins.as_ref(),
        state.operation,
        &principal,
        body,
        |model| snapshot.aliases().contains(model),
    )
    .await
    {
        Ok(hooked) => hooked,
        Err(response) => return response,
    };
    let policy = principal.policy();
    // The client's model as sent, parsed once for the policy and alias routing.
    let model = (policy.restricts_models() || !snapshot.aliases().is_empty())
        .then(|| alias_model(&body))
        .flatten();
    if !policy.allows_model(model.as_deref()) {
        log_denied(
            &inference.metrics,
            Some(&request_id),
            &principal,
            Denial::Model,
        );
        return GatewayError::ModelNotPermitted.into_response();
    }

    // Routing rules apply before admission, so that a request no deployment
    // can serve reserves nothing.
    let alias = model.filter(|model| snapshot.aliases().contains(model));
    let rule = match &alias {
        Some(alias) => match snapshot
            .aliases()
            .select(alias, &requester(&principal, &parts.headers))
        {
            Ok(rule) => rule,
            Err(NoDeployment) => return GatewayError::NoDeployment.into_response(),
        },
        None => None,
    };

    let estimate = if snapshot.limiter().needs_estimate() {
        inference.estimate(&snapshot, state.operation, &body, rule)
    } else {
        Estimate::default()
    };
    let admitted = match Admitted::admit(
        &inference.metrics,
        snapshot.limiter(),
        request_id,
        &principal,
        estimate,
    )
    .await
    {
        Ok(admitted) => admitted,
        Err(error) => return error.into_response(),
    };
    let meter = inference.meter(&snapshot);
    let tag: Option<Arc<str>> = extract_usage_tag(&parts.headers).map(Arc::from);

    let cache_key = if state.operation == Operation::ChatCompletions
        && let Some(cache) = &inference.cache
    {
        match cache.cache_key(&principal, &parts.headers, &body) {
            Some(key) => {
                if let Some(cached) = cache.get(&key) {
                    inference.metrics.cache_lookup(true);
                    admitted.not_sent();
                    return (
                        StatusCode::OK,
                        [
                            (
                                header::CONTENT_TYPE,
                                HeaderValue::from_static("application/json"),
                            ),
                            (
                                header::HeaderName::from_static(CACHE_STATUS_HEADER),
                                HeaderValue::from_static("HIT"),
                            ),
                        ],
                        cached,
                    )
                        .into_response();
                }
                inference.metrics.cache_lookup(false);
                Some(key)
            }
            None => None,
        }
    } else {
        None
    };

    if let Some(alias) = alias {
        if exceeded.0.load(Ordering::Acquire) {
            admitted.not_sent();
            return GatewayError::RequestBodyTooLarge.into_response();
        }
        let caller = Caller {
            request_id,
            principal,
            tag,
            admitted,
            snapshot,
            meter,
            hooks,
        };
        let response = state
            .route_alias(alias, rule, parts.headers, body, &caller, &exceeded)
            .await;
        let response = maybe_store_cache(inference.cache.as_deref(), cache_key, response).await;
        return caller.admitted.hold(response);
    }

    if state.operation == Operation::ChatCompletions
        && let Some((Adapter::Anthropic(anthropic), transport)) =
            inference.provider(Provider::Anthropic)
        && let Some(model) = translation_model(&body)
    {
        let chat = match decode(
            &body,
            inference.default_max_tokens,
            Provider::Anthropic.capabilities(),
        ) {
            Ok(chat) => chat,
            Err(error) => {
                admitted.not_sent();
                return error.into_response();
            }
        };
        let request = anthropic.translated_request(
            anthropic::request::encode(&chat).into(),
            parts.headers.get(REQUEST_ID_HEADER),
        );
        let mut attempt = Attempt::direct(
            meter,
            request_id,
            principal.clone(),
            state.operation,
            Provider::Anthropic,
            "translated",
        );
        attempt.tag = tag;
        attempt.hook = admitted.hook();
        let sent = match send_upstream(transport, request, attempt, &exceeded).await {
            Ok(sent) => sent.respond(&hooks).await,
            Err(error) => return error.gateway_error().into_response(),
        };
        return match sent {
            Ok(observed) => {
                let watch = translation_streams(&observed, &chat);
                let (upstream, report) = observed.into_parts();
                let response = translate::response(upstream, &chat, model).await;
                let response = mark_upstream(if watch {
                    report.watch(response)
                } else {
                    response
                });
                let response =
                    maybe_store_cache(inference.cache.as_deref(), cache_key, response).await;
                admitted.hold(response)
            }
            Err(response) => admitted.hold(response),
        };
    }

    let native = native_provider(state.operation);
    let Some(upstream) = inference.provider(native) else {
        admitted.not_sent();
        return model_not_on_route(state.operation);
    };
    let mut attempt = Attempt::direct(
        meter,
        request_id,
        principal.clone(),
        state.operation,
        native,
        "native",
    );
    attempt.tag = tag;
    attempt.hook = admitted.hook();
    // Only OpenAI chat completions omit stream usage unless asked.
    let body = match request_stream_usage_for(state.operation, native, &body) {
        Some(rewritten) => {
            attempt.strip_usage = true;
            Bytes::from(rewritten)
        }
        None => body,
    };
    match forward_native(
        upstream,
        Request::from_parts(parts, Body::from(body)),
        attempt,
        &exceeded,
        &hooks,
    )
    .await
    {
        Ok(response) => {
            let response = maybe_store_cache(inference.cache.as_deref(), cache_key, response).await;
            admitted.hold(response)
        }
        Err(error) => error.into_response(),
    }
}

async fn maybe_store_cache(
    cache: Option<&ResponseCache>,
    key: Option<[u8; 32]>,
    response: Response,
) -> Response {
    let (Some(cache), Some(key)) = (cache, key) else {
        return response;
    };
    let is_json = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.to_ascii_lowercase().starts_with("application/json"));
    if response.status() != StatusCode::OK || !is_json {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    match to_bytes(body, 4 * 1024 * 1024).await {
        Ok(bytes) => {
            cache.insert(key, bytes.clone());
            parts.headers.insert(
                header::HeaderName::from_static(CACHE_STATUS_HEADER),
                HeaderValue::from_static("MISS"),
            );
            Response::from_parts(parts, Body::from(bytes))
        }
        Err(_) => GatewayError::UpstreamError.into_response(),
    }
}

/// An authenticated and admitted request.
struct Caller {
    request_id: Uuid,
    principal: Principal,
    tag: Option<Arc<str>>,
    admitted: Admitted,
    /// The snapshot read at the request's start.
    snapshot: Arc<Snapshot>,
    meter: Meter,
    /// The request's response hooks.
    hooks: ResponseHooks,
}

/// What routing rules match about a request: the virtual key's tenancy and
/// id (none for static keys) and the request headers.
fn requester<'a>(principal: &'a Principal, headers: &'a HeaderMap) -> Requester<'a> {
    let organization = principal.organization();
    Requester {
        organization,
        team: principal.team(),
        key_id: organization.map(|_| principal.key_id()),
        headers,
    }
}

/// The provider that serves `operation` natively.
fn native_provider(operation: Operation) -> Provider {
    match operation {
        Operation::ChatCompletions | Operation::Embeddings | Operation::Responses => {
            Provider::OpenAi
        }
        Operation::Messages => Provider::Anthropic,
    }
}

/// The rewritten body when Narada must request stream usage from `provider`.
fn request_stream_usage_for(
    operation: Operation,
    provider: Provider,
    body: &[u8],
) -> Option<Vec<u8>> {
    match (operation, provider.dialect()) {
        (Operation::ChatCompletions, Dialect::OpenAi) => request_stream_usage(body),
        _ => None,
    }
}

/// Whether the translated response streams, so that the translator may drop
/// the upstream body at its terminal event.
fn translation_streams(observed: &Observed, chat: &translate::ir::ChatRequest) -> bool {
    chat.stream && observed.response.status().is_success()
}

fn model_not_on_route(operation: Operation) -> Response {
    match operation {
        Operation::ChatCompletions | Operation::Embeddings | Operation::Responses => {
            TranslationError::new(
                TranslationErrorCode::ModelNotSupported,
                Some("model".to_owned()),
            )
            .into_response()
        }
        Operation::Messages => GatewayError::ModelNotOnRoute.into_response(),
    }
}

/// A route served by one provider without buffering the request body.
#[derive(Clone)]
struct NativeInference {
    upstream: (Adapter, Transport),
    inference: Arc<Inference>,
    operation: Operation,
}

async fn forward(
    State(native): State<NativeInference>,
    Extension(snapshot): Extension<Arc<Snapshot>>,
    Extension(request_id): Extension<Uuid>,
    Extension(exceeded): Extension<UploadLimit>,
    request: Request,
) -> Result<Response, GatewayError> {
    // Authentication inserts the principal before any inference handler runs.
    let Some(principal) = request.extensions().get::<Principal>().cloned() else {
        return Err(GatewayError::Unauthorized);
    };
    // Unbuffered routes have no token or cost limits to estimate for.
    let admitted = Admitted::admit(
        &native.inference.metrics,
        snapshot.limiter(),
        request_id,
        &principal,
        Estimate::default(),
    )
    .await?;
    let mut attempt = Attempt::direct(
        native.inference.meter(&snapshot),
        request_id,
        principal,
        native.operation,
        native.upstream.0.provider(),
        "native",
    );
    attempt.tag = extract_usage_tag(request.headers()).map(Arc::from);
    attempt.hook = admitted.hook();
    // Plugins make every request buffered, so none apply here.
    forward_native(
        &native.upstream,
        request,
        attempt,
        &exceeded,
        &ResponseHooks::default(),
    )
    .await
    .map(|response| admitted.hold(response))
}

async fn forward_native(
    (adapter, transport): &(Adapter, Transport),
    request: Request,
    attempt: Attempt,
    exceeded: &UploadLimit,
    hooks: &ResponseHooks,
) -> Result<Response, GatewayError> {
    let sent = send_upstream(
        transport,
        adapter.request_for(attempt.operation, request),
        attempt,
        exceeded,
    )
    .await
    .map_err(ExchangeError::gateway_error)?;
    // A hook's response replaces the upstream's after the attempt was sent.
    Ok(match sent.respond(hooks).await {
        Ok(observed) => native_response(adapter, observed.response),
        Err(response) => response,
    })
}

fn native_response(adapter: &Adapter, upstream: axum::http::Response<Body>) -> Response {
    let (parts, body) = upstream.into_parts();
    let mut response = Response::new(body);
    *response.status_mut() = parts.status;
    *response.headers_mut() = adapter.response_headers(&parts.headers);
    mark_upstream(response)
}

fn mark_upstream(mut response: Response) -> Response {
    response.extensions_mut().insert(super::UpstreamResponse);
    response
}

#[derive(Clone, Copy)]
enum ExchangeError {
    UploadLimit,
    Transport(TransportError),
}

impl ExchangeError {
    fn gateway_error(self) -> GatewayError {
        match self {
            Self::UploadLimit => GatewayError::RequestBodyTooLarge,
            Self::Transport(TransportError::Connect) => GatewayError::UpstreamUnavailable,
            Self::Transport(TransportError::Timeout) => GatewayError::UpstreamTimeout,
            Self::Transport(TransportError::Protocol) => GatewayError::UpstreamError,
        }
    }
}

/// Sends one upstream attempt. The response is observed for metering by
/// [`Sent::observe`] or [`Sent::respond`].
async fn send_upstream(
    transport: &Transport,
    request: Request,
    mut attempt: Attempt,
    exceeded: &UploadLimit,
) -> Result<Sent, ExchangeError> {
    let attempt_id = Uuid::new_v4();
    let span = traces::attempt_span(
        attempt_id,
        attempt.number,
        attempt.provider,
        attempt.mode,
        attempt.routed.as_ref().map(|routed| Routed {
            alias: &routed.alias,
            deployment_model: &routed.deployment_model,
        }),
    );
    let started_at = SystemTime::now();
    let started = Instant::now();
    let result = transport.send(request).await;
    let elapsed = started.elapsed();
    if result.is_ok()
        && let Some(load) = &attempt.load
    {
        load.record_latency(elapsed);
    }
    let upstream_duration_ms = elapsed.as_secs_f64() * 1_000.0;
    let attempt_result = match &result {
        Ok(upstream) => AttemptResult::Status(upstream.status().as_u16()),
        Err(error) => AttemptResult::Transport(*error),
    };
    attempt.meter.metrics.upstream_attempt(
        attempt.provider,
        attempt.mode,
        attempt_result,
        result.is_ok().then_some(elapsed),
    );
    traces::record_attempt(&span, attempt_result);
    // The span ends with the attempt's usage event, or here on failure.
    attempt.span = span;
    let result = if exceeded.0.load(Ordering::Acquire) {
        Err(ExchangeError::UploadLimit)
    } else {
        result.map_err(ExchangeError::Transport)
    };

    let request_id = attempt.request_id;
    let provider = attempt.provider;
    let mode = attempt.mode;
    let alias = attempt.routed.as_ref().map(|routed| &*routed.alias);
    let deployment_model = attempt
        .routed
        .as_ref()
        .map(|routed| &*routed.deployment_model);
    let number = attempt.routed.as_ref().map(|_| attempt.number);
    match &result {
        Ok(upstream) => tracing::info!(
            %request_id,
            %attempt_id,
            provider = provider.name(),
            mode,
            alias,
            deployment_model,
            attempt = number,
            upstream_status = upstream.status().as_u16(),
            upstream_duration_ms,
            "Upstream exchange completed",
        ),
        Err(error) => tracing::info!(
            %request_id,
            %attempt_id,
            provider = provider.name(),
            mode,
            alias,
            deployment_model,
            attempt = number,
            error = error.gateway_error().code(),
            upstream_duration_ms,
            "Upstream exchange failed",
        ),
    }
    result.map(|response| Sent {
        response,
        attempt,
        attempt_id,
        started_at,
        body_timeout: transport.response_header_timeout(),
    })
}

#[derive(Clone, Default)]
struct UploadLimit(Arc<AtomicBool>);

async fn track_upload(State(limit): State<usize>, request: Request, next: Next) -> Response {
    if request.body().size_hint().lower() > limit as u64 {
        return GatewayError::RequestBodyTooLarge.into_response();
    }

    // Observe frames before the shared body limit rejects them. Hyper reports
    // that rejection as an upstream protocol error when streaming an upload.
    let remaining = request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok()?.parse::<usize>().ok())
        .map_or(limit, |declared| limit.min(declared));
    let exceeded = UploadLimit::default();
    let mut request = request.map(|body| {
        Body::new(TrackedUpload {
            body,
            remaining,
            exceeded: exceeded.clone(),
        })
    });
    request.extensions_mut().insert(exceeded);
    next.run(request).await
}

struct TrackedUpload {
    body: Body,
    remaining: usize,
    exceeded: UploadLimit,
}

impl HttpBody for TrackedUpload {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let frame = std::task::ready!(Pin::new(&mut self.body).poll_frame(cx));
        if let Some(Ok(frame)) = &frame
            && let Some(data) = frame.data_ref()
        {
            if data.len() > self.remaining {
                self.exceeded.0.store(true, Ordering::Release);
            }
            self.remaining = self.remaining.saturating_sub(data.len());
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    mod access;
    mod compat;
    mod custom;
    mod limits;
    mod metering;
    #[cfg(feature = "wasm")]
    mod plugins;
    mod routed;
    mod spans;

    use std::{net::SocketAddr, time::Duration};

    use axum::{
        body::to_bytes,
        http::{HeaderMap, StatusCode, request::Builder},
    };
    use http_body_util::BodyExt;
    use serde_json::{Value, json};
    use tokio::{
        io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::{TcpListener, TcpStream},
        sync::{Notify, oneshot},
        time::timeout,
    };
    use tower::ServiceExt;
    use tracing::instrument::WithSubscriber;

    use super::*;
    use crate::{
        metering::{pricing::PriceTable, sink::UsageSink},
        providers::{anthropic::Anthropic, openai::OpenAi},
        routes::{self, Readiness},
        routing::breaker::BreakerSettings,
        server::test_transport::connection,
        test_logs::{LogBuffer, is_isolated_child},
        transport::TransportSettings,
    };

    const DEADLINE: Duration = Duration::from_secs(5);
    const GATEWAY_KEY: &str = "placeholder-gateway-key-sentinel";
    const PROVIDER_KEY: &str = "placeholder-provider-key-sentinel";
    const ANTHROPIC_KEY: &str = "placeholder-anthropic-key-sentinel";
    const PROVIDERS: [Provider; 2] = [Provider::OpenAi, Provider::Anthropic];
    const FIRST_EVENT: &str = "data: first\n\n";
    const LAST_EVENT: &str = "data: [DONE]\n\n";

    fn app_with_providers(
        providers: &[(Provider, SocketAddr)],
        limit: usize,
        header_timeout: Duration,
    ) -> Router {
        app_with_aliases(
            providers,
            limit,
            header_timeout,
            AliasTable::new(
                Vec::<(String, crate::routing::plan::AliasSpec)>::new(),
                BreakerSettings {
                    failure_threshold: 5,
                    cooldown: Duration::from_secs(30),
                },
            ),
            3,
        )
    }

    fn app_with_aliases(
        providers: &[(Provider, SocketAddr)],
        limit: usize,
        header_timeout: Duration,
        aliases: AliasTable,
        max_attempts: u32,
    ) -> Router {
        routes::router(
            Readiness::default(),
            limit,
            Some(Inference::new(
                GatewayKeys::new([GATEWAY_KEY]),
                KeyStore::default(),
                upstreams(providers, header_timeout),
                123,
                aliases,
                max_attempts,
                log_only_meter(),
            )),
            &Arc::default(),
        )
    }

    /// Logs usage events without prices or a usage file.
    fn log_only_meter() -> Arc<Meter> {
        Arc::new(Meter {
            prices: Arc::default(),
            sink: UsageSink::log_only(),
            metrics: Arc::default(),
        })
    }

    fn upstreams(
        providers: &[(Provider, SocketAddr)],
        header_timeout: Duration,
    ) -> Vec<(Adapter, Transport)> {
        providers
            .iter()
            .map(|(provider, address)| {
                let adapter = match provider.dialect() {
                    Dialect::OpenAi => Adapter::OpenAi(
                        OpenAi::new(&format!("http://{address}/v1"), PROVIDER_KEY).unwrap(),
                    ),
                    Dialect::Anthropic => Adapter::Anthropic(
                        Anthropic::new(&format!("http://{address}"), ANTHROPIC_KEY).unwrap(),
                    ),
                    Dialect::Gemini | Dialect::Bedrock => unreachable!(),
                };
                let transport = Transport::new(&TransportSettings {
                    connect_timeout: DEADLINE,
                    response_header_timeout: header_timeout,
                    pool_idle_timeout: DEADLINE,
                    pool_max_idle_per_host: 1,
                })
                .unwrap();
                (adapter, transport)
            })
            .collect()
    }

    fn app(
        provider: Provider,
        address: SocketAddr,
        limit: usize,
        header_timeout: Duration,
    ) -> Router {
        app_with_providers(&[(provider, address)], limit, header_timeout)
    }

    fn path(provider: Provider) -> &'static str {
        match provider.dialect() {
            Dialect::OpenAi => Operation::ChatCompletions.path(),
            Dialect::Anthropic => Operation::Messages.path(),
            Dialect::Gemini | Dialect::Bedrock => unreachable!(),
        }
    }

    fn credential(bearer: bool) -> (&'static str, String) {
        if bearer {
            ("authorization", format!("Bearer {GATEWAY_KEY}"))
        } else {
            ("x-api-key", GATEWAY_KEY.to_owned())
        }
    }

    fn authorized_request(provider: Provider, suffix: &str, bearer: bool) -> Builder {
        let (header, value) = credential(bearer);
        Request::post(format!("{}{suffix}", path(provider))).header(header, value)
    }

    fn request(provider: Provider, body: impl Into<Body>) -> Request {
        authorized_request(provider, "", provider == Provider::OpenAi)
            .body(body.into())
            .unwrap()
    }

    async fn read_head(stream: &mut (impl AsyncBufRead + Unpin)) -> String {
        let mut head = String::new();
        loop {
            assert_ne!(stream.read_line(&mut head).await.unwrap(), 0);
            if head.ends_with("\r\n\r\n") {
                return head;
            }
        }
    }

    async fn accept_request(listener: &TcpListener) -> (BufReader<TcpStream>, String) {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let head = read_head(&mut stream).await;
        (stream, head)
    }

    async fn assert_error(response: Response, provider: Provider, error: GatewayError) {
        let status = match error {
            GatewayError::NotFound => StatusCode::NOT_FOUND,
            GatewayError::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            GatewayError::RequestBodyTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            GatewayError::RequestTimeout => StatusCode::REQUEST_TIMEOUT,
            GatewayError::Unauthorized => StatusCode::UNAUTHORIZED,
            GatewayError::UpstreamUnavailable | GatewayError::UpstreamError => {
                StatusCode::BAD_GATEWAY
            }
            GatewayError::UpstreamTimeout => StatusCode::GATEWAY_TIMEOUT,
            GatewayError::NoAvailableDeployment
            | GatewayError::NoDeployment
            | GatewayError::LimitsUnavailable => StatusCode::SERVICE_UNAVAILABLE,
            GatewayError::ModelNotOnRoute | GatewayError::InvalidJsonBody => {
                StatusCode::BAD_REQUEST
            }
            GatewayError::PluginFailed => StatusCode::BAD_GATEWAY,
            GatewayError::RouteNotPermitted | GatewayError::ModelNotPermitted => {
                StatusCode::FORBIDDEN
            }
            GatewayError::RateLimited { .. }
            | GatewayError::ConcurrencyLimited
            | GatewayError::BudgetExceeded { .. }
            | GatewayError::QuotaExceeded { .. } => StatusCode::TOO_MANY_REQUESTS,
        };
        assert_eq!(response.status(), status);
        if error == GatewayError::Unauthorized {
            assert_eq!(response.headers()[header::WWW_AUTHENTICATE], "Bearer");
        }
        if error == GatewayError::MethodNotAllowed {
            assert_eq!(response.headers()[header::ALLOW], "POST");
        }
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_error_body(&bytes, provider, error);
    }

    fn assert_error_body(bytes: &[u8], provider: Provider, error: GatewayError) {
        use GatewayError::*;
        let (code, kind, message) = match error {
            NotFound => ("not_found", "not_found_error", "Route not found"),
            MethodNotAllowed => (
                "method_not_allowed",
                "invalid_request_error",
                "Method not allowed for this route",
            ),
            RequestBodyTooLarge => (
                "request_body_too_large",
                "request_too_large",
                "Request body exceeds the configured limit",
            ),
            RequestTimeout => (
                "request_timeout",
                "timeout_error",
                "Request body was not received in time",
            ),
            Unauthorized => (
                "unauthorized",
                "authentication_error",
                "Missing or invalid gateway API key",
            ),
            UpstreamUnavailable => (
                "upstream_unavailable",
                "api_error",
                "Upstream is unavailable",
            ),
            UpstreamError => ("upstream_error", "api_error", "Upstream protocol error"),
            UpstreamTimeout => (
                "upstream_timeout",
                "timeout_error",
                "Upstream response timed out",
            ),
            NoAvailableDeployment => (
                "no_available_deployment",
                "overloaded_error",
                "No deployment is currently available",
            ),
            NoDeployment => (
                "no_deployment",
                "overloaded_error",
                "No deployment matches the routing rules",
            ),
            ModelNotOnRoute => (
                "model_not_supported",
                "invalid_request_error",
                "Model is not supported on this route",
            ),
            RouteNotPermitted => (
                "permission_denied",
                "permission_error",
                "API key is not permitted to use this route",
            ),
            ModelNotPermitted => (
                "permission_denied",
                "permission_error",
                "API key is not permitted to use this model",
            ),
            RateLimited { .. } => ("rate_limited", "rate_limit_error", "Rate limit exceeded"),
            ConcurrencyLimited => (
                "concurrency_limited",
                "rate_limit_error",
                "Too many concurrent requests",
            ),
            BudgetExceeded { .. } => ("budget_exceeded", "rate_limit_error", "Budget exceeded"),
            LimitsUnavailable => (
                "limits_unavailable",
                "api_error",
                "Limits cannot be checked",
            ),
            QuotaExceeded { .. } => ("quota_exceeded", "rate_limit_error", "Token quota exceeded"),
            InvalidJsonBody => (
                "invalid_request",
                "invalid_request_error",
                "Request body must be a JSON object",
            ),
            PluginFailed => ("plugin_failed", "api_error", "A policy plugin failed"),
        };
        let expected = match provider.dialect() {
            Dialect::OpenAi => json!({"error": {"code": code, "message": message}}),
            Dialect::Anthropic => {
                json!({"type": "error", "error": {"type": kind, "message": message}})
            }
            Dialect::Gemini | Dialect::Bedrock => unreachable!(),
        };
        let body: Value = serde_json::from_slice(bytes).unwrap();
        assert_eq!(body, expected);
    }

    fn parse_headers(head: &str) -> HeaderMap {
        head.lines()
            .skip(1)
            .take_while(|line| !line.is_empty())
            .map(|line| {
                let (name, value) = line.split_once(':').unwrap();
                (
                    name.parse::<axum::http::HeaderName>().unwrap(),
                    value.trim().parse().unwrap(),
                )
            })
            .collect()
    }

    async fn passthrough(provider: Provider, upstream_status: StatusCode, bearer: bool) -> String {
        const UPLOAD: &[u8] = b"{ \"model\": \"request-body-sentinel\" }\n";
        let (payload, upstream_id_header, request_headers, response_headers) = match provider
            .dialect()
        {
            Dialect::OpenAi => (
                r#"{"error":{"message":"response-body-sentinel","type":"rate_limit_error"}}"#,
                "x-request-id",
                &[
                    ("openai-organization", "organization-header-sentinel"),
                    ("openai-project", "project-header-sentinel"),
                    ("openai-beta", "beta-header-sentinel"),
                    ("idempotency-key", "idempotency-header-sentinel"),
                ][..],
                &[
                    ("x-ratelimit-limit-requests", "60"),
                    ("x-ratelimit-reset-requests", "1s"),
                    ("openai-organization", "response-header-sentinel"),
                    ("openai-processing-ms", "17"),
                    ("openai-version", "2020-10-01"),
                ][..],
            ),
            Dialect::Anthropic => (
                r#"{"type":"error","error":{"type":"overloaded_error","message":"response-body-sentinel"}}"#,
                "request-id",
                &[
                    ("anthropic-version", "2023-06-01"),
                    ("anthropic-beta", "beta-header-sentinel"),
                ][..],
                &[
                    ("x-should-retry", "true"),
                    ("anthropic-ratelimit-requests-limit", "60"),
                    (
                        "anthropic-ratelimit-requests-reset",
                        "reset-header-sentinel",
                    ),
                ][..],
            ),
            Dialect::Gemini | Dialect::Bedrock => unreachable!(),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mock = tokio::spawn(async move {
            let (mut stream, head) = accept_request(&listener).await;
            let mut body = vec![0; UPLOAD.len()];
            stream.read_exact(&mut body).await.unwrap();
            assert_eq!(body, UPLOAD);

            let mut response = format!(
                "HTTP/1.1 {upstream_status}\r\nContent-Type: application/json\r\nCache-Control: no-store\r\n\
                 Retry-After: 3\r\n{upstream_id_header}: upstream-id-sentinel\r\n\
                 Set-Cookie: response-cookie-sentinel\r\nAnthropic-Organization-ID: response-org-sentinel\r\n\
                 Connection: close\r\nContent-Length: {}\r\n",
                payload.len(),
            );
            for (name, value) in response_headers {
                response.push_str(&format!("{name}: {value}\r\n"));
            }
            response.push_str("\r\n");
            response.push_str(payload);
            stream
                .get_mut()
                .write_all(response.as_bytes())
                .await
                .unwrap();
            head
        });

        let expected_headers = [
            ("content-type", "application/json"),
            ("accept", "application/json"),
        ]
        .into_iter()
        .chain(request_headers.iter().copied());
        let mut builder = authorized_request(provider, "?query-sentinel=1", bearer)
            .header(header::HOST, "host-sentinel.test")
            .header(header::COOKIE, "cookie-sentinel")
            .header(REQUEST_ID_HEADER, "client-id-sentinel")
            .header("x-forwarded-for", "forwarded-header-sentinel")
            .header("x-stainless-lang", "stainless-lang-sentinel")
            .header("x-stainless-retry-count", "stainless-retry-sentinel");
        for (name, value) in expected_headers.clone() {
            builder = builder.header(name, value);
        }
        let request = builder.body(Body::from(UPLOAD)).unwrap();
        let response = app(provider, address, 1024, DEADLINE)
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), upstream_status);
        let headers = response.headers();
        let request_id = headers[REQUEST_ID_HEADER].to_str().unwrap().to_owned();
        assert_eq!(Uuid::parse_str(&request_id).unwrap().get_version_num(), 4);
        for (name, value) in [
            ("content-type", "application/json"),
            ("cache-control", "no-store"),
            ("retry-after", "3"),
            ("x-upstream-request-id", "upstream-id-sentinel"),
        ]
        .into_iter()
        .chain(response_headers.iter().copied())
        {
            assert_eq!(headers[name], value);
        }
        for dropped in [
            "set-cookie",
            "connection",
            "anthropic-organization-id",
            "request-id",
        ] {
            assert!(!headers.contains_key(dropped), "{dropped}");
        }
        assert_eq!(to_bytes(response.into_body(), 1024).await.unwrap(), payload);

        let head = mock.await.unwrap();
        assert_eq!(
            head.lines().next().unwrap(),
            format!("POST {} HTTP/1.1", path(provider))
        );
        let headers = parse_headers(&head);
        for (name, value) in expected_headers {
            assert_eq!(headers[name], value);
        }
        assert_eq!(headers[header::HOST], address.to_string());
        match provider.dialect() {
            Dialect::OpenAi => {
                assert_eq!(
                    headers[header::AUTHORIZATION],
                    format!("Bearer {PROVIDER_KEY}")
                );
                assert!(!headers.contains_key("x-api-key"));
            }
            Dialect::Anthropic => {
                assert!(headers.get_all("x-api-key").iter().eq([ANTHROPIC_KEY]));
                assert!(!headers.contains_key(header::AUTHORIZATION));
            }
            Dialect::Gemini | Dialect::Bedrock => unreachable!(),
        }
        assert_eq!(headers[REQUEST_ID_HEADER], request_id);
        for dropped in [
            "cookie",
            "x-forwarded-for",
            "x-stainless-lang",
            "x-stainless-retry-count",
        ] {
            assert!(!headers.contains_key(dropped));
        }
        assert!(!head.contains(GATEWAY_KEY));
        request_id
    }

    #[tokio::test]
    async fn native_status_headers_and_bodies_pass_through() {
        timeout(DEADLINE, async {
            passthrough(Provider::OpenAi, StatusCode::TOO_MANY_REQUESTS, true).await;
            passthrough(Provider::OpenAi, StatusCode::PAYLOAD_TOO_LARGE, true).await;
            passthrough(
                Provider::Anthropic,
                StatusCode::from_u16(529).unwrap(),
                false,
            )
            .await;
            passthrough(Provider::Anthropic, StatusCode::PAYLOAD_TOO_LARGE, true).await;
            passthrough(Provider::Anthropic, StatusCode::UNAUTHORIZED, false).await;
        })
        .await
        .unwrap();
    }

    async fn refused_connection(provider: Provider) -> Response {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        app(provider, addr, 1024, DEADLINE)
            .oneshot(request(provider, Body::empty()))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn refused_connections_return_a_sanitized_502() {
        for provider in PROVIDERS {
            let response = timeout(DEADLINE, refused_connection(provider))
                .await
                .unwrap();
            assert_error(response, provider, GatewayError::UpstreamUnavailable).await;
        }
    }

    #[tokio::test]
    async fn malformed_response_headers_return_a_sanitized_502() {
        for provider in PROVIDERS {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let gateway = app(provider, listener.local_addr().unwrap(), 1024, DEADLINE);
            let mock = async {
                let (mut stream, _) = accept_request(&listener).await;
                stream
                    .get_mut()
                    .write_all(b"invalid HTTP\r\n\r\n")
                    .await
                    .unwrap();
            };
            let (response, ()) = timeout(DEADLINE, async {
                tokio::join!(gateway.oneshot(request(provider, Body::empty())), mock)
            })
            .await
            .unwrap();
            assert_error(response.unwrap(), provider, GatewayError::UpstreamError).await;
        }
    }

    #[tokio::test]
    async fn a_mock_that_withholds_headers_returns_a_504() {
        for provider in PROVIDERS {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let gateway = app(
                provider,
                listener.local_addr().unwrap(),
                1024,
                Duration::from_millis(500),
            );
            let (finish, held) = oneshot::channel();
            let mock = async {
                let (stream, _) = accept_request(&listener).await;
                held.await.unwrap();
                drop(stream);
            };
            let client = async {
                let response = gateway
                    .oneshot(request(provider, Body::empty()))
                    .await
                    .unwrap();
                finish.send(()).unwrap();
                assert_error(response, provider, GatewayError::UpstreamTimeout).await;
            };
            timeout(DEADLINE, async { tokio::join!(mock, client) })
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn ingress_rejections_never_open_an_upstream_connection() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let gateway = app_with_providers(
            &[(Provider::OpenAi, address), (Provider::Anthropic, address)],
            4,
            DEADLINE,
        );

        struct NeverRead;
        impl HttpBody for NeverRead {
            type Data = Bytes;
            type Error = std::io::Error;

            fn poll_frame(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
                panic!("unexpected body poll");
            }
        }

        for provider in PROVIDERS {
            let bad_key = Request::post(path(provider))
                .header(header::AUTHORIZATION, "Bearer placeholder-unknown-key")
                .body(Body::new(NeverRead))
                .unwrap();
            let mut declared = request(provider, Body::new(NeverRead));
            declared
                .headers_mut()
                .insert(header::CONTENT_LENGTH, "5".parse().unwrap());
            let wrong_method = Request::get(path(provider)).body(Body::empty()).unwrap();

            for (request, error) in [
                (bad_key, GatewayError::Unauthorized),
                (declared, GatewayError::RequestBodyTooLarge),
                (
                    request(provider, "12345"),
                    GatewayError::RequestBodyTooLarge,
                ),
                (wrong_method, GatewayError::MethodNotAllowed),
            ] {
                let response = gateway.clone().oneshot(request).await.unwrap();
                assert_error(response, provider, error).await;
            }
        }

        let api_key_only = authorized_request(Provider::OpenAi, "", false)
            .body(Body::new(NeverRead))
            .unwrap();
        let response = gateway.oneshot(api_key_only).await.unwrap();
        assert_error(response, Provider::OpenAi, GatewayError::Unauthorized).await;

        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    /// A request body that sends a prefix and then nothing more.
    struct Stalled(Option<&'static str>);

    impl HttpBody for Stalled {
        type Data = Bytes;
        type Error = std::io::Error;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            match self.0.take() {
                Some(prefix) => {
                    Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(prefix.as_bytes())))))
                }
                None => Poll::Pending,
            }
        }
    }

    #[tokio::test]
    async fn a_body_not_sent_in_time_is_a_408_in_the_route_dialect() {
        // The upstream accepts nothing, so no request can be answered by it.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let gateway = app_with_providers(
            &[(Provider::OpenAi, address), (Provider::Anthropic, address)],
            1024,
            DEADLINE,
        );
        for provider in PROVIDERS {
            for prefix in [None, Some("{\"model\":")] {
                let request = crate::server::with_body_timeout(
                    request(provider, Body::new(Stalled(prefix))),
                    Duration::from_millis(50),
                );
                let response = timeout(DEADLINE, gateway.clone().oneshot(request))
                    .await
                    .unwrap()
                    .unwrap();
                assert_error(response, provider, GatewayError::RequestTimeout).await;
            }
        }
    }

    #[tokio::test]
    async fn disabled_inference_falls_back_to_not_found() {
        let gateway = routes::router(Readiness::default(), 1024, None, &Arc::default());
        for provider in PROVIDERS {
            let response = gateway
                .clone()
                .oneshot(request(provider, Body::empty()))
                .await
                .unwrap();
            assert_error(response, Provider::OpenAi, GatewayError::NotFound).await;
        }
    }

    #[tokio::test]
    async fn each_enabled_provider_routes_to_its_own_upstream() {
        let openai = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let anthropic = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = app_with_providers(
            &[
                (Provider::OpenAi, openai.local_addr().unwrap()),
                (Provider::Anthropic, anthropic.local_addr().unwrap()),
            ],
            1024,
            DEADLINE,
        );

        timeout(DEADLINE, async {
            for (provider, listener) in
                [(Provider::OpenAi, openai), (Provider::Anthropic, anthropic)]
            {
                let mock = async {
                    let (mut stream, head) = accept_request(&listener).await;
                    assert_eq!(
                        head.lines().next().unwrap(),
                        format!("POST {} HTTP/1.1", path(provider))
                    );
                    let upstream = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                        provider.name().len(),
                        provider.name(),
                    );
                    stream
                        .get_mut()
                        .write_all(upstream.as_bytes())
                        .await
                        .unwrap();
                };
                let (response, ()) = tokio::join!(
                    gateway.clone().oneshot(request(provider, Body::empty())),
                    mock,
                );
                let response = response.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(
                    to_bytes(response.into_body(), 1024).await.unwrap(),
                    provider.name()
                );
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn only_available_operations_are_mounted() {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        for provider in PROVIDERS {
            let gateway = app(provider, upstream.local_addr().unwrap(), 1024, DEADLINE);
            let mut paths = vec![(path(Provider::OpenAi), Provider::OpenAi)];
            if provider == Provider::OpenAi {
                paths.push(("/v1/embeddings", Provider::OpenAi));
                paths.push(("/v1/responses", Provider::OpenAi));
            }
            if provider == Provider::Anthropic {
                paths.push((path(Provider::Anthropic), Provider::Anthropic));
            }
            for (path, policy) in paths {
                let response = gateway
                    .clone()
                    .oneshot(Request::get(path).body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_error(response, policy, GatewayError::MethodNotAllowed).await;
            }
            let mut absent = vec!["/v1/messages/count_tokens"];
            if provider == Provider::OpenAi {
                absent.push(path(Provider::Anthropic));
            } else {
                absent.push("/v1/embeddings");
                absent.push("/v1/responses");
            }
            for path in absent {
                let response = gateway
                    .clone()
                    .oneshot(Request::post(path).body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_error(response, Provider::OpenAi, GatewayError::NotFound).await;
            }
        }
    }

    #[tokio::test]
    async fn chunked_upload_streams_until_it_crosses_the_limit() {
        // The chat route always buffers its uploads to request stream usage.
        for provider in [Provider::Anthropic] {
            let path = path(provider);
            let (credential_header, key) = credential(provider == Provider::OpenAi);
            let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let gateway = app(provider, upstream.local_addr().unwrap(), 4, DEADLINE);
            let (mut client, listener, _) = connection();
            let server = tokio::spawn(async move { axum::serve(listener, gateway).await });
            let (received, first_chunk_received) = oneshot::channel();
            let mock = async {
                let (mut stream, head) = accept_request(&upstream).await;
                assert!(head.contains("transfer-encoding: chunked\r\n"));
                let mut first_chunk = [0; 7];
                stream.read_exact(&mut first_chunk).await.unwrap();
                assert_eq!(&first_chunk, b"2\r\n12\r\n");
                received.send(()).unwrap();
                assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
            };
            let client = async {
                client
                    .write_all(
                        format!(
                            "POST {path} HTTP/1.1\r\nHost: narada.test\r\n{credential_header}: {key}\r\n\
                             Connection: close\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n12\r\n"
                        ).as_bytes(),
                    )
                    .await
                    .unwrap();
                first_chunk_received.await.unwrap();
                client.write_all(b"3\r\n345\r\n0\r\n\r\n").await.unwrap();
                let mut response = String::new();
                client.read_to_string(&mut response).await.unwrap();
                assert!(response.starts_with("HTTP/1.1 413 "), "{response}");
                let (_, body) = response.split_once("\r\n\r\n").unwrap();
                assert_error_body(body.as_bytes(), provider, GatewayError::RequestBodyTooLarge);
            };
            timeout(DEADLINE, async { tokio::join!(mock, client) })
                .await
                .unwrap();
            server.abort();
        }
    }

    async fn write_event(stream: &mut TcpStream, event: &str) {
        let frame = format!("{:x}\r\n{event}\r\n", event.len());
        stream.write_all(frame.as_bytes()).await.unwrap();
    }

    async fn start_sse(listener: &TcpListener) -> BufReader<TcpStream> {
        let (mut stream, _) = accept_request(listener).await;
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
            .await
            .unwrap();
        write_event(stream.get_mut(), FIRST_EVENT).await;
        stream
    }

    #[tokio::test]
    async fn client_reads_the_first_event_before_upstream_finishes() {
        for provider in PROVIDERS {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let gateway = app(provider, listener.local_addr().unwrap(), 1024, DEADLINE);
            let release = Notify::new();
            let mock = async {
                let mut stream = start_sse(&listener).await;
                release.notified().await;
                write_event(stream.get_mut(), LAST_EVENT).await;
                stream.get_mut().write_all(b"0\r\n\r\n").await.unwrap();
            };
            let client = async {
                let response = gateway
                    .oneshot(request(provider, Body::empty()))
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(
                    response.headers()[header::CONTENT_TYPE],
                    "text/event-stream"
                );
                let mut body = response.into_body();
                let mut first = Vec::new();
                while first.len() < FIRST_EVENT.len() {
                    first.extend(body.frame().await.unwrap().unwrap().into_data().unwrap());
                }
                assert_eq!(first, FIRST_EVENT.as_bytes());
                release.notify_one();
                assert_eq!(to_bytes(body, 1024).await.unwrap(), LAST_EVENT);
            };
            timeout(DEADLINE, async { tokio::join!(mock, client) })
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn disconnected_client_closes_the_upstream_socket_mid_stream() {
        for provider in PROVIDERS {
            let path = path(provider);
            let (credential_header, key) = credential(provider == Provider::OpenAi);
            let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let gateway = app(provider, upstream.local_addr().unwrap(), 1024, DEADLINE);
            let (client, listener, _) = connection();
            let server = tokio::spawn(async move { axum::serve(listener, gateway).await });
            let (dropped, client_dropped) = oneshot::channel();
            let mock = async {
                let mut stream = start_sse(&upstream).await;
                client_dropped.await.unwrap();
                assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
            };
            let client = async {
                let mut client = BufReader::new(client);
                client.get_mut().write_all(format!(
                    "POST {path} HTTP/1.1\r\nHost: narada.test\r\n{credential_header}: {key}\r\nContent-Length: 0\r\n\r\n"
                ).as_bytes()).await.unwrap();
                let mut response = Vec::new();
                let last_line = format!("{FIRST_EVENT}\r\n");
                while !response.ends_with(last_line.as_bytes()) {
                    assert_ne!(client.read_until(b'\n', &mut response).await.unwrap(), 0);
                }
                assert!(response.starts_with(b"HTTP/1.1 200 "));
                drop(client);
                dropped.send(()).unwrap();
            };
            timeout(DEADLINE, async { tokio::join!(mock, client) })
                .await
                .unwrap();
            server.abort();
        }
    }

    const STREAM_START: &str = concat!(
        "event: message_start\ndata: ",
        r#"{"type":"message_start","message":{"id":"msg_test","usage":{"input_tokens":3}}}"#,
        "\n\n",
    );

    fn chat_request(stream: bool) -> Value {
        json!({
            "model": "anthropic/model-sentinel",
            "messages": [{"role": "user", "content": "prompt-sentinel"}],
            "stream": stream,
        })
    }

    async fn read_upload(stream: &mut BufReader<TcpStream>, headers: &HeaderMap) -> Vec<u8> {
        let mut bytes = vec![
            0;
            headers[header::CONTENT_LENGTH]
                .to_str()
                .unwrap()
                .parse()
                .unwrap()
        ];
        stream.read_exact(&mut bytes).await.unwrap();
        bytes
    }

    async fn json_response(response: Response) -> Value {
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    async fn mock_chat_response(
        payload: Value,
        upstream_status: u16,
        content: &str,
    ) -> (Response, HeaderMap, Value) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let gateway = app(Provider::Anthropic, addr, 4096, DEADLINE);
        let mock = async {
            let (mut stream, head) = accept_request(&listener).await;
            assert_eq!(head.lines().next(), Some("POST /v1/messages HTTP/1.1"));
            let headers = parse_headers(&head);
            let upload = read_upload(&mut stream, &headers).await;
            let response = format!(
                "HTTP/1.1 {upstream_status} Mock\r\nContent-Type: text/plain\r\n\
                 Content-Length: {}\r\nRequest-Id: provider-id\r\nRetry-After: 2\r\n\
                 Cache-Control: private\r\nAnthropic-Ratelimit-Requests-Limit: 60\r\n\r\n{content}",
                content.len(),
            );
            stream
                .get_mut()
                .write_all(response.as_bytes())
                .await
                .unwrap();
            (headers, serde_json::from_slice(&upload).unwrap())
        };
        let request = authorized_request(Provider::OpenAi, "?private=1", true)
            .header(header::CONTENT_TYPE, "text/plain")
            .header(header::ACCEPT, "text/event-stream")
            .header("openai-organization", "client-org")
            .header("anthropic-version", "client-version")
            .header("anthropic-beta", "client-beta")
            .header("x-api-key", "placeholder-client-key")
            .header(REQUEST_ID_HEADER, "client-id")
            .body(Body::from(payload.to_string()))
            .unwrap();
        let (response, (headers, upload)) = timeout(DEADLINE, async {
            tokio::join!(gateway.oneshot(request), mock)
        })
        .await
        .unwrap();
        (response.unwrap(), headers, upload)
    }

    #[tokio::test]
    async fn translates_complete_text_and_tool_responses_with_the_expected_wire_formats() {
        for tool in [false, true] {
            let mut payload = chat_request(false);
            let mut expected_upload = json!({
                "model": "model-sentinel",
                "max_tokens": 123,
                "messages": [{"role": "user", "content": [{"type": "text", "text": "prompt-sentinel"}]}],
            });
            let (block, stop, finish, message) = if tool {
                payload["tools"] = json!([{"type": "function", "function": {"name": "lookup"}}]);
                expected_upload["tools"] =
                    json!([{"name": "lookup", "input_schema": {"type": "object"}}]);
                (
                    json!({"type": "tool_use", "id": "tool_1", "name": "lookup", "input": {"city": "Utrecht"}}),
                    "tool_use",
                    "tool_calls",
                    json!({"role": "assistant", "content": null, "tool_calls": [{
                        "id": "tool_1", "type": "function",
                        "function": {"name": "lookup", "arguments": r#"{"city":"Utrecht"}"#},
                    }]}),
                )
            } else {
                (
                    json!({"type": "text", "text": "Hello"}),
                    "end_turn",
                    "stop",
                    json!({"role": "assistant", "content": "Hello"}),
                )
            };
            let upstream = json!({
                "type": "message", "id": "msg_test", "role": "assistant",
                "content": [block], "stop_reason": stop,
                "usage": {"input_tokens": 3, "output_tokens": 5, "cache_read_input_tokens": 2},
            });
            let before = std::time::UNIX_EPOCH.elapsed().unwrap().as_secs();
            let (response, mut headers, upload) =
                mock_chat_response(payload, 201, &upstream.to_string()).await;
            let after = std::time::UNIX_EPOCH.elapsed().unwrap().as_secs();
            assert_eq!(upload, expected_upload);
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
            assert_eq!(response.headers()["x-upstream-request-id"], "provider-id");
            assert_eq!(response.headers()[header::RETRY_AFTER], "2");
            assert!(
                !response
                    .headers()
                    .contains_key("anthropic-ratelimit-requests-limit")
            );
            assert!(!response.headers().contains_key(header::CACHE_CONTROL));
            assert!(!response.headers().contains_key("request-id"));

            assert_eq!(
                headers.remove(REQUEST_ID_HEADER).unwrap(),
                response.headers()[REQUEST_ID_HEADER]
            );
            assert_ne!(response.headers()[REQUEST_ID_HEADER], "client-id");
            assert!(
                headers
                    .remove(header::HOST)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .starts_with("127.0.0.1:")
            );
            headers.remove(header::CONTENT_LENGTH).unwrap();
            let expected: HeaderMap = [
                (header::CONTENT_TYPE, "application/json"),
                (header::ACCEPT, "application/json"),
                ("anthropic-version".parse().unwrap(), "2023-06-01"),
                ("x-api-key".parse().unwrap(), ANTHROPIC_KEY),
            ]
            .into_iter()
            .map(|(name, value)| (name, value.parse().unwrap()))
            .collect();
            assert_eq!(headers, expected);

            let response = json_response(response).await;
            let created = response["created"].as_u64().unwrap();
            assert!((before..=after).contains(&created));
            assert_eq!(
                response,
                json!({
                    "id": "chatcmpl-msg_test", "object": "chat.completion",
                    "created": created, "model": "anthropic/model-sentinel",
                    "choices": [{"index": 0, "message": message, "finish_reason": finish}],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10,
                        "prompt_tokens_details": {"cached_tokens": 2}},
                })
            );
        }
    }

    #[tokio::test]
    async fn selects_translation_or_forwards_the_original_upload_to_openai() {
        const NATIVE_UPLOADS: [&str; 4] = [
            " { \"model\" : \"native-model\" }\n",
            "{broken",
            "[]",
            r#"{"model": "anthropic/"}"#,
        ];
        let openai = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let anthropic = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = app_with_providers(
            &[
                (Provider::OpenAi, openai.local_addr().unwrap()),
                (Provider::Anthropic, anthropic.local_addr().unwrap()),
            ],
            4096,
            DEADLINE,
        );
        let mock = async {
            for upload in NATIVE_UPLOADS {
                let (mut stream, head) = accept_request(&openai).await;
                assert_eq!(
                    head.lines().next(),
                    Some("POST /v1/chat/completions HTTP/1.1")
                );
                let headers = parse_headers(&head);
                assert_eq!(headers["openai-project"], "example-project");
                assert_eq!(
                    headers[header::AUTHORIZATION],
                    format!("Bearer {PROVIDER_KEY}")
                );
                assert_eq!(read_upload(&mut stream, &headers).await, upload.as_bytes());
                stream
                    .get_mut()
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 6\r\n\r\nnative",
                    )
                    .await
                    .unwrap();
            }
            let (mut stream, head) = accept_request(&anthropic).await;
            assert_eq!(head.lines().next(), Some("POST /v1/messages HTTP/1.1"));
            let headers = parse_headers(&head);
            let upload: Value =
                serde_json::from_slice(&read_upload(&mut stream, &headers).await).unwrap();
            assert_eq!(upload["model"], "model-sentinel");
            let body = r#"{"type":"message","id":"routed","role":"assistant","content":[],"stop_reason":"end_turn","usage":{}}"#;
            stream
                .get_mut()
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        };
        let client = async {
            for upload in NATIVE_UPLOADS {
                let request = authorized_request(Provider::OpenAi, "", true)
                    .header("openai-project", "example-project")
                    .body(Body::from(upload))
                    .unwrap();
                let response = gateway.clone().oneshot(request).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(
                    to_bytes(response.into_body(), 1024).await.unwrap(),
                    "native"
                );
            }
            let response = gateway
                .oneshot(request(Provider::OpenAi, chat_request(false).to_string()))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(json_response(response).await["id"], "chatcmpl-routed");
        };
        timeout(DEADLINE, async { tokio::join!(mock, client) })
            .await
            .unwrap();
    }

    struct UploadFrame(Option<Result<Bytes, std::io::Error>>);

    impl HttpBody for UploadFrame {
        type Data = Bytes;
        type Error = std::io::Error;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            Poll::Ready(self.0.take().map(|result| result.map(Frame::data)))
        }
    }

    #[tokio::test]
    async fn buffered_chat_rejections_never_connect_to_an_upstream() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let gateway = app(
            Provider::Anthropic,
            listener.local_addr().unwrap(),
            256,
            DEADLINE,
        );
        let mut unsupported = chat_request(false);
        unsupported["n"] = json!(2);
        let mut capability = chat_request(false);
        capability["reasoning_effort"] = json!("high");
        for (body, code, param) in [
            (
                Body::from(r#"{"model":"native-model"}"#),
                "model_not_supported",
                json!("model"),
            ),
            (
                Body::from("invalid JSON"),
                "model_not_supported",
                json!("model"),
            ),
            (
                Body::from(unsupported.to_string()),
                "unsupported_parameter",
                json!("n"),
            ),
            (
                Body::from(capability.to_string()),
                "unsupported_feature",
                json!("reasoning_effort"),
            ),
        ] {
            let response = gateway
                .clone()
                .oneshot(request(Provider::OpenAi, body))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let json = json_response(response).await;
            assert_eq!(json["error"]["code"], code);
            assert_eq!(json["error"]["param"], param);
        }

        let errored = Body::new(UploadFrame(Some(Err(std::io::Error::other(
            "broken upload",
        )))));
        let response = gateway
            .clone()
            .oneshot(request(Provider::OpenAi, errored))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            json_response(response).await["error"]["code"],
            "invalid_request"
        );

        let oversized = Body::new(UploadFrame(Some(Ok(Bytes::from(vec![b' '; 257])))));
        let response = gateway
            .oneshot(request(Provider::OpenAi, oversized))
            .await
            .unwrap();
        assert_error(
            response,
            Provider::OpenAi,
            GatewayError::RequestBodyTooLarge,
        )
        .await;

        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[tokio::test]
    async fn translated_errors_preserve_provider_status_and_sanitize_protocol_errors() {
        for (status, kind) in [
            (529, "overloaded_error"),
            (400, "invalid_request_error"),
            (413, "request_too_large"),
        ] {
            let upstream = json!({"type": "error", "error": {"type": kind, "message": "upstream-error-sentinel"}});
            let (response, _, _) =
                mock_chat_response(chat_request(false), status, &upstream.to_string()).await;
            assert_eq!(response.status().as_u16(), status);
            assert_eq!(
                json_response(response).await,
                json!({"error": {
                    "code": kind, "type": kind, "message": "upstream-error-sentinel", "param": null,
                }})
            );
        }

        let (response, _, _) = mock_chat_response(chat_request(false), 500, "not JSON").await;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(
            json_response(response).await,
            json!({"error": {
                "code": "upstream_error", "type": "api_error",
                "message": "Upstream protocol error", "param": null,
            }})
        );

        let (response, _, _) = mock_chat_response(chat_request(false), 200, "{}").await;
        assert_error(response, Provider::OpenAi, GatewayError::UpstreamError).await;
    }

    #[tokio::test]
    async fn translated_buffered_responses_reject_oversized_and_truncated_bodies() {
        const LIMIT: usize = 16 * 1024 * 1024;
        const MESSAGE: &[u8] =
            br#"{"type":"message","id":"msg_test","role":"assistant","content":[],"stop_reason":"end_turn","usage":{}}"#;

        for (declared, sent) in [(LIMIT + 1, LIMIT + 1), (MESSAGE.len() + 1, MESSAGE.len())] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let gateway = app(
                Provider::Anthropic,
                listener.local_addr().unwrap(),
                4096,
                DEADLINE,
            );
            let mock = async {
                let (mut stream, head) = accept_request(&listener).await;
                read_upload(&mut stream, &parse_headers(&head)).await;
                let mut wire =
                    format!("HTTP/1.1 200 OK\r\nContent-Length: {declared}\r\n\r\n").into_bytes();
                wire.extend_from_slice(MESSAGE);
                wire.resize(wire.len() + sent - MESSAGE.len(), b' ');
                stream.get_mut().write_all(&wire).await.unwrap();
                stream.get_mut().shutdown().await.unwrap();
            };
            let client = async {
                let response = gateway
                    .oneshot(request(Provider::OpenAi, chat_request(false).to_string()))
                    .await
                    .unwrap();
                assert_error(response, Provider::OpenAi, GatewayError::UpstreamError).await;
            };
            timeout(DEADLINE, async { tokio::join!(mock, client) })
                .await
                .unwrap();
        }
    }

    async fn start_translated_sse(listener: &TcpListener) -> BufReader<TcpStream> {
        let (mut stream, head) = accept_request(listener).await;
        assert_eq!(head.lines().next(), Some("POST /v1/messages HTTP/1.1"));
        let upload = read_upload(&mut stream, &parse_headers(&head)).await;
        let upload: Value = serde_json::from_slice(&upload).unwrap();
        assert_eq!(upload["stream"], true);
        let wire =
            b"HTTP/1.1 201 Created\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\
                     Cache-Control: private\r\nRequest-Id: stream-id\r\n\r\n";
        stream.get_mut().write_all(wire).await.unwrap();
        write_event(stream.get_mut(), STREAM_START).await;
        stream
    }

    fn chunk(event: &str) -> Value {
        serde_json::from_str(event.strip_prefix("data: ").unwrap()).unwrap()
    }

    #[tokio::test]
    async fn streams_two_translated_tool_calls_and_reports_usage() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = app(
            Provider::Anthropic,
            listener.local_addr().unwrap(),
            4096,
            DEADLINE,
        );
        let release = Notify::new();
        let mock = async {
            let mut stream = start_translated_sse(&listener).await;
            release.notified().await;
            for (index, id, name, args) in [
                (1, "tool_a", "lookup", r#"{"city":"Utrecht"}"#),
                (4, "tool_b", "forecast", r#"{"days":2}"#),
            ] {
                for event in [
                    json!({"type": "content_block_start", "index": index,
                        "content_block": {"type": "tool_use", "id": id, "name": name}}),
                    json!({"type": "content_block_delta", "index": index,
                        "delta": {"type": "input_json_delta", "partial_json": args}}),
                    json!({"type": "content_block_stop", "index": index}),
                ] {
                    write_event(stream.get_mut(), &format!("data: {event}\n\n")).await;
                }
            }
            // Write the terminal events and HTTP terminator together. The
            // stream adapter can drop its upstream as soon as it sees message_stop.
            let end = concat!(
                "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},",
                "\"usage\":{\"output_tokens\":7}}\n\n",
                "data: {\"type\":\"message_stop\"}\n\n",
            );
            let wire = format!("{:x}\r\n{end}\r\n0\r\n\r\n", end.len());
            stream.get_mut().write_all(wire.as_bytes()).await.unwrap();
        };
        let client = async {
            let mut payload = chat_request(true);
            payload["stream_options"] = json!({"include_usage": true});
            payload["tools"] = json!([
                {"type": "function", "function": {"name": "lookup"}},
                {"type": "function", "function": {"name": "forecast"}},
            ]);
            let response = gateway
                .oneshot(request(Provider::OpenAi, payload.to_string()))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                "text/event-stream"
            );
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-cache");
            assert_eq!(response.headers()["x-upstream-request-id"], "stream-id");
            let mut body = response.into_body();
            let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
            let first = chunk(std::str::from_utf8(&first).unwrap().trim_end());
            assert_eq!(
                first["choices"],
                json!([{
                    "index": 0, "delta": {"role": "assistant", "content": ""}, "finish_reason": null,
                }])
            );
            release.notify_one();

            let rest = to_bytes(body, 4096).await.unwrap();
            let rest = std::str::from_utf8(&rest).unwrap();
            let events: Vec<_> = rest
                .strip_suffix("data: [DONE]\n\n")
                .unwrap()
                .trim_end()
                .split("\n\n")
                .map(chunk)
                .collect();
            assert_eq!(events.len(), 6);
            for (index, id, name, args) in [
                (0, "tool_a", "lookup", r#"{"city":"Utrecht"}"#),
                (1, "tool_b", "forecast", r#"{"days":2}"#),
            ] {
                assert_eq!(
                    events[index * 2]["choices"][0]["delta"],
                    json!({"tool_calls": [{
                        "index": index, "id": id, "type": "function",
                        "function": {"name": name, "arguments": ""},
                    }]})
                );
                assert_eq!(
                    events[index * 2 + 1]["choices"][0]["delta"],
                    json!({"tool_calls": [{
                        "index": index, "function": {"arguments": args},
                    }]})
                );
            }
            assert_eq!(events[4]["choices"][0]["finish_reason"], "tool_calls");
            assert_eq!(events[5]["choices"], json!([]));
            assert_eq!(
                events[5]["usage"],
                json!({
                    "prompt_tokens": 3, "completion_tokens": 7, "total_tokens": 10,
                    "prompt_tokens_details": {"cached_tokens": 0},
                })
            );
            for event in std::iter::once(&first).chain(&events) {
                assert_eq!(event["object"], "chat.completion.chunk");
                assert_eq!(event["id"], "chatcmpl-msg_test");
                assert_eq!(event["model"], "anthropic/model-sentinel");
                assert_eq!(event["created"], first["created"]);
            }
        };
        timeout(DEADLINE, async { tokio::join!(mock, client) })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn disconnecting_mid_translation_closes_the_upstream_socket() {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = app(
            Provider::Anthropic,
            upstream.local_addr().unwrap(),
            4096,
            DEADLINE,
        );
        let (client, listener, _) = connection();
        let server = tokio::spawn(async move { axum::serve(listener, gateway).await });
        let (dropped, client_dropped) = oneshot::channel();
        let mock = async {
            let mut stream = start_translated_sse(&upstream).await;
            client_dropped.await.unwrap();
            assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
        };
        let client = async {
            let payload = chat_request(true).to_string();
            let (_, key) = credential(true);
            let mut client = BufReader::new(client);
            client.get_mut().write_all(format!(
                "POST /v1/chat/completions HTTP/1.1\r\nHost: narada.test\r\nAuthorization: {key}\r\n\
                 Content-Length: {}\r\n\r\n{payload}", payload.len()
            ).as_bytes()).await.unwrap();
            assert!(read_head(&mut client).await.starts_with("HTTP/1.1 200 "));
            let mut line = String::new();
            assert_ne!(client.read_line(&mut line).await.unwrap(), 0);
            let mut frame = vec![0; usize::from_str_radix(line.trim_end(), 16).unwrap()];
            client.read_exact(&mut frame).await.unwrap();
            let first = std::str::from_utf8(&frame).unwrap();
            assert_eq!(
                chunk(first.trim_end())["choices"][0]["delta"]["role"],
                "assistant"
            );
            drop(client);
            dropped.send(()).unwrap();
        };
        timeout(DEADLINE, async { tokio::join!(mock, client) })
            .await
            .unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn inference_logs_only_the_exchange_metadata() {
        if !is_isolated_child("routes::inference::tests::inference_logs_only_the_exchange_metadata")
        {
            return;
        }
        let log = LogBuffer::default();
        let statuses = [
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::from_u16(529).unwrap(),
        ];
        let (exchanges, translated_id, translated_failure_id) = timeout(
            DEADLINE,
            async {
                let mut exchanges = Vec::new();
                for (provider, status) in PROVIDERS.into_iter().zip(statuses) {
                    let success_id =
                        passthrough(provider, status, provider == Provider::OpenAi).await;
                    let failure = refused_connection(provider).await;
                    let failure_id = failure.headers()[REQUEST_ID_HEADER]
                        .to_str()
                        .unwrap()
                        .to_owned();
                    exchanges.push((provider, status, success_id, failure_id));
                }
                let mut payload = chat_request(false);
                payload["messages"].as_array_mut().unwrap().extend([
                    json!({"role": "assistant", "tool_calls": [{
                        "id": "tool_test", "type": "function",
                        "function": {"name": "lookup", "arguments": r#"{"city":"arguments-sentinel"}"#},
                    }]}),
                    json!({"role": "tool", "tool_call_id": "tool_test", "content": "result"}),
                ]);
                let (response, _, upload) = mock_chat_response(payload, 529,
                    r#"{"type":"error","error":{"type":"overloaded_error","message":"upstream-error-sentinel"}}"#,
                ).await;
                let id = response.headers()[REQUEST_ID_HEADER].to_str().unwrap().to_owned();
                assert_eq!(upload["messages"][1]["content"][0]["input"]["city"], "arguments-sentinel");
                assert_eq!(json_response(response).await["error"]["message"], "upstream-error-sentinel");

                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                drop(listener);
                let gateway = app(Provider::Anthropic, addr, 4096, DEADLINE);
                let failure = gateway.oneshot(request(Provider::OpenAi, chat_request(false).to_string())).await.unwrap();
                let failure_id = failure.headers()[REQUEST_ID_HEADER].to_str().unwrap().to_owned();
                assert_error(failure, Provider::OpenAi, GatewayError::UpstreamUnavailable).await;
                (exchanges, id, failure_id)
            }
            .with_subscriber(log.subscriber()),
        )
        .await
        .unwrap();

        let text = log.text();
        let events: Vec<Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        for (provider, status, success_id, failure_id) in exchanges {
            let exchanges: Vec<_> = events
                .iter()
                .filter(|event| {
                    event["fields"]["provider"] == provider.name()
                        && event["fields"]["mode"] == "native"
                        && event["fields"]["message"] != "Usage recorded"
                })
                .collect();
            assert_eq!(exchanges.len(), 2, "{text}");
            let success = &exchanges[0]["fields"];
            assert_eq!(success["request_id"], success_id);
            assert_eq!(success["mode"], "native");
            assert_eq!(success["upstream_status"], status.as_u16());
            assert!(success.get("error").is_none());
            let failure = &exchanges[1]["fields"];
            assert_eq!(failure["request_id"], failure_id);
            assert_eq!(failure["mode"], "native");
            assert_eq!(failure["error"], "upstream_unavailable");
            assert!(failure.get("upstream_status").is_none());
            for event in exchanges {
                assert_eq!(event["level"], "INFO");
                assert!(event["fields"]["upstream_duration_ms"].as_f64().unwrap() >= 0.0);
            }
        }
        let translated: Vec<_> = events
            .iter()
            .map(|event| &event["fields"])
            .filter(|fields| {
                fields["mode"] == "translated" && fields["message"] != "Usage recorded"
            })
            .collect();
        assert_eq!(translated.len(), 2);
        assert!(
            translated
                .iter()
                .all(|fields| fields["provider"] == "anthropic")
        );
        assert_eq!(translated[0]["request_id"], translated_id);
        assert_eq!(translated[0]["upstream_status"], 529);
        assert_eq!(translated[1]["request_id"], translated_failure_id);
        assert_eq!(translated[1]["error"], "upstream_unavailable");
        assert!(!text.contains("sentinel"), "{text}");
        assert!(!text.contains("127.0.0.1"), "{text}");
    }

    #[tokio::test]
    async fn models_endpoint_lists_aliases_filtered_by_principal_allowlist() {
        use crate::{
            access::{
                keys::{VirtualKey, digest},
                policy::{ModelPattern, Policy, Rules},
            },
            routing::plan::DeploymentSpec,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let restricted_token = "placeholder-restricted-models-key";
        let key = VirtualKey {
            id: "restricted".to_owned(),
            organization: "acme".to_owned(),
            team: "search".to_owned(),
            digest: digest(restricted_token.as_bytes()),
            expires_at: None,
            disabled: false,
            policy: Policy::new(vec![Rules {
                routes: None,
                models: Some(vec![ModelPattern::parse("fast*").unwrap()]),
            }]),
        };
        let aliases = AliasTable::new(
            vec![
                (
                    "smart".to_owned(),
                    vec![DeploymentSpec {
                        provider: Provider::OpenAi,
                        model: "gpt-5".to_owned(),
                        priority: 0,
                        weight: 1,
                        tags: Vec::new(),
                    }],
                ),
                (
                    "fast-mini".to_owned(),
                    vec![DeploymentSpec {
                        provider: Provider::OpenAi,
                        model: "gpt-5-mini".to_owned(),
                        priority: 0,
                        weight: 1,
                        tags: Vec::new(),
                    }],
                ),
            ],
            BreakerSettings {
                failure_threshold: 5,
                cooldown: Duration::from_secs(30),
            },
        );
        let gateway = routes::router(
            Readiness::default(),
            4096,
            Some(Inference::new(
                GatewayKeys::new([GATEWAY_KEY]),
                KeyStore::new(vec![key]),
                upstreams(&[(Provider::OpenAi, addr)], DEADLINE),
                123,
                aliases,
                2,
                log_only_meter(),
            )),
            &Arc::default(),
        );

        // Unauthenticated requests are rejected with 401.
        let unauth = gateway
            .clone()
            .oneshot(Request::get("/v1/models").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_error(unauth, Provider::OpenAi, GatewayError::Unauthorized).await;

        // Wrong HTTP method returns 405.
        let wrong_method = gateway
            .clone()
            .oneshot(
                Request::post("/v1/models")
                    .header(header::AUTHORIZATION, format!("Bearer {GATEWAY_KEY}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(wrong_method.status(), StatusCode::METHOD_NOT_ALLOWED);

        // Static key sees every configured alias in sorted order.
        let all = gateway
            .clone()
            .oneshot(
                Request::get("/v1/models")
                    .header(header::AUTHORIZATION, format!("Bearer {GATEWAY_KEY}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(all.status(), StatusCode::OK);
        let all_json = json_response(all).await;
        assert_eq!(all_json["object"], "list");
        let ids: Vec<&str> = all_json["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["fast-mini", "smart"]);

        // Virtual key with allowlist sees only matching aliases.
        let filtered = gateway
            .oneshot(
                Request::get("/v1/models")
                    .header(header::AUTHORIZATION, format!("Bearer {restricted_token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(filtered.status(), StatusCode::OK);
        let filtered_json = json_response(filtered).await;
        let ids: Vec<&str> = filtered_json["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["fast-mini"]);
    }
}
