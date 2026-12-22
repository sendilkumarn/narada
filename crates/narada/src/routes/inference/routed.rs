use std::{sync::Arc, time::SystemTime};

use axum::http::HeaderMap;

use super::{
    Adapter, Body, BufferedInference, Bytes, Caller, ExchangeError, GatewayError, IntoResponse,
    Operation, REQUEST_ID_HEADER, Request, Response, UploadLimit, estimate, mark_upstream,
    metered::{Attempt, RoutedAttempt},
    model_not_on_route, native_response, request_stream_usage_for, send_upstream, translate,
    translation_streams,
};
use crate::{
    metering::pricing::Picodollars,
    providers::{anthropic, capabilities::Provider, openai},
    routing::{
        breaker::Transition,
        outcome::{self, Outcome},
        plan::{OsRng, PlanError},
        strategy::Strategy,
    },
    translate::{
        error::{TranslationError, TranslationErrorCode},
        ir::ChatRequest,
        openai::request::decode_alias,
    },
};

impl BufferedInference {
    pub(super) async fn route_alias(
        &self,
        alias: String,
        rule: Option<usize>,
        headers: HeaderMap,
        body: Bytes,
        caller: &Caller,
        exceeded: &UploadLimit,
    ) -> Response {
        // Whether any attempt was sent; until then, a failure releases the
        // request's reservations with nothing spent.
        let mut sent = false;
        let not_sent = |response: Response| {
            caller.admitted.not_sent();
            response
        };
        let aliases = caller.snapshot.aliases();
        // The cost strategy prices this request's estimated tokens with each
        // deployment's current price entry.
        let tokens = (aliases.strategy(&alias) == Some(Strategy::Cost)).then(|| {
            estimate::request(&body, self.operation, self.inference.default_output_tokens).tokens
        });
        let prices = caller.snapshot.prices();
        let now = SystemTime::now();
        let cost = |provider: Provider, model: &str| {
            let tokens = tokens?;
            let (price, _) = prices.price(provider, model, now)?;
            Some(
                Picodollars::from(tokens.input)
                    .saturating_mul(Picodollars::from(price.input))
                    .saturating_add(
                        Picodollars::from(tokens.output)
                            .saturating_mul(Picodollars::from(price.output)),
                    ),
            )
        };
        let mut plan = match aliases.plan_for(
            &alias,
            rule,
            self.operation,
            &mut OsRng,
            self.inference.max_attempts,
            cost,
        ) {
            Ok(plan) => plan,
            Err(PlanError::NotEligible) => return not_sent(model_not_on_route(self.operation)),
            Err(PlanError::NoneAvailable | PlanError::UnknownAlias) => {
                return not_sent(GatewayError::NoAvailableDeployment.into_response());
            }
        };
        // Another request can acquire a probe permit before this plan starts.
        let Some(mut attempt) = plan.next_attempt() else {
            return not_sent(GatewayError::NoAvailableDeployment.into_response());
        };
        let unsent = |sent: bool, response: Response| {
            if sent { response } else { not_sent(response) }
        };

        let alias_name: Arc<str> = Arc::from(alias.as_str());
        let mut chat: Option<ChatRequest> = None;
        loop {
            let deployment = &attempt.deployment;
            let provider = deployment.provider;
            let Some((adapter, transport)) = self.inference.provider(provider) else {
                return unsent(sent, GatewayError::NoAvailableDeployment.into_response());
            };
            if !attempt.backoff.is_zero() {
                tokio::time::sleep(attempt.backoff).await;
            }

            let mut strip_usage = false;
            enum TranslatedKind {
                Anthropic,
                Gemini,
                Bedrock,
                ReverseOpenAi,
            }
            let (request, translated) = match adapter {
                Adapter::Anthropic(anthropic) if self.operation == Operation::ChatCompletions => {
                    let chat = match &mut chat {
                        Some(chat) => chat,
                        None => match decode_alias(
                            &body,
                            self.inference.default_max_tokens,
                            provider.capabilities(),
                        ) {
                            Ok(decoded) => chat.insert(decoded),
                            Err(error) => return unsent(sent, error.into_response()),
                        },
                    };
                    chat.model = deployment.model.to_string();
                    (
                        anthropic.translated_request(
                            translate::anthropic::request::encode(chat).into(),
                            headers.get(REQUEST_ID_HEADER),
                        ),
                        Some((TranslatedKind::Anthropic, &*chat)),
                    )
                }
                Adapter::OpenAi(openai) if self.operation == Operation::Messages => {
                    let chat = match &mut chat {
                        Some(chat) => chat,
                        None => match translate::reverse::decode_anthropic_request(
                            &body,
                            self.inference.default_max_tokens,
                        ) {
                            Ok(decoded) => chat.insert(decoded),
                            Err(error) => return unsent(sent, error.into_response()),
                        },
                    };
                    chat.model = deployment.model.to_string();
                    (
                        openai.translated_request(
                            translate::reverse::encode_openai_request(chat, provider.is_built_in())
                                .into(),
                            headers.get(REQUEST_ID_HEADER),
                        ),
                        Some((TranslatedKind::ReverseOpenAi, &*chat)),
                    )
                }
                Adapter::Gemini(gemini) if self.operation == Operation::ChatCompletions => {
                    let chat = match &mut chat {
                        Some(chat) => chat,
                        None => match decode_alias(
                            &body,
                            self.inference.default_max_tokens,
                            provider.capabilities(),
                        ) {
                            Ok(decoded) => chat.insert(decoded),
                            Err(error) => return unsent(sent, error.into_response()),
                        },
                    };
                    chat.model = deployment.model.to_string();
                    let req = match gemini.translated_request(
                        &deployment.model,
                        chat.stream,
                        translate::gemini::encode_request(chat).into(),
                        headers.get(REQUEST_ID_HEADER),
                    ) {
                        Ok(req) => req,
                        Err(_) => return unsent(sent, GatewayError::UpstreamError.into_response()),
                    };
                    (req, Some((TranslatedKind::Gemini, &*chat)))
                }
                Adapter::Bedrock(bedrock) if self.operation == Operation::ChatCompletions => {
                    let chat = match &mut chat {
                        Some(chat) => chat,
                        None => match decode_alias(
                            &body,
                            self.inference.default_max_tokens,
                            provider.capabilities(),
                        ) {
                            Ok(decoded) => chat.insert(decoded),
                            Err(error) => return unsent(sent, error.into_response()),
                        },
                    };
                    if translate::bedrock::has_image_url(chat) {
                        return unsent(
                            sent,
                            TranslationError::new(
                                TranslationErrorCode::UnsupportedFeature,
                                Some("messages".to_owned()),
                            )
                            .into_response(),
                        );
                    }
                    chat.model = deployment.model.to_string();
                    let req = match bedrock.translated_request(
                        &deployment.model,
                        chat.stream,
                        translate::bedrock::encode_request(chat).into(),
                        headers.get(REQUEST_ID_HEADER),
                    ) {
                        Ok(req) => req,
                        Err(_) => return unsent(sent, GatewayError::UpstreamError.into_response()),
                    };
                    (req, Some((TranslatedKind::Bedrock, &*chat)))
                }
                _ => {
                    let rewritten = match adapter {
                        Adapter::OpenAi(_) => openai::with_model(&body, &deployment.model),
                        Adapter::Anthropic(_) => anthropic::with_model(&body, &deployment.model),
                        Adapter::Gemini(_) | Adapter::Bedrock(_) => None,
                    };
                    let Some(mut rewritten) = rewritten else {
                        return unsent(sent, GatewayError::UpstreamError.into_response());
                    };
                    if let Some(requested) =
                        request_stream_usage_for(self.operation, provider, &rewritten)
                    {
                        rewritten = requested;
                        strip_usage = true;
                    }
                    let mut request = Request::new(Body::from(rewritten));
                    *request.headers_mut() = headers.clone();
                    (adapter.request_for(self.operation, request), None)
                }
            };

            let metered = Attempt {
                meter: caller.meter.clone(),
                request_id: caller.request_id,
                principal: caller.principal.clone(),
                tag: caller.tag.clone(),
                operation: self.operation,
                provider,
                mode: if translated.is_some() {
                    "translated"
                } else {
                    "native"
                },
                number: attempt.number,
                routed: Some(RoutedAttempt {
                    alias: Arc::clone(&alias_name),
                    deployment_model: Arc::clone(&deployment.model),
                    rule: rule.and_then(|rule| u32::try_from(rule).ok()),
                }),
                strip_usage,
                hook: caller.admitted.hook(),
                span: tracing::Span::none(),
                load: Some(deployment.stats.start()),
            };
            let result = send_upstream(transport, request, metered, exceeded).await;
            sent = true;
            let outcome = match &result {
                Ok(sent) => outcome::classify_status(sent.status()),
                Err(ExchangeError::Transport(error)) => outcome::classify_transport(error),
                Err(ExchangeError::UploadLimit) => {
                    return GatewayError::RequestBodyTooLarge.into_response();
                }
            };
            match attempt.permit.record(outcome) {
                Some(Transition::Opened) => tracing::warn!(
                    provider = provider.name(),
                    deployment_model = deployment.model.as_ref(),
                    "Deployment circuit opened",
                ),
                Some(Transition::Closed) => tracing::info!(
                    provider = provider.name(),
                    deployment_model = deployment.model.as_ref(),
                    "Deployment circuit closed",
                ),
                None => {}
            }

            if outcome == Outcome::Retryable
                && let Some(next) = plan.next_attempt()
            {
                if let Ok(sent) = result {
                    sent.observe().discard();
                }
                attempt = next;
                continue;
            }

            let result = match result {
                // Response hooks see only the response that is returned.
                Ok(sent) => match sent.respond(&caller.hooks).await {
                    Ok(observed) => Ok(observed),
                    Err(response) => return response,
                },
                Err(error) => Err(error),
            };
            return match result {
                Ok(observed) => match translated {
                    Some((kind, chat)) => {
                        let watch = translation_streams(&observed, chat);
                        let (upstream, report) = observed.into_parts();
                        let response = match kind {
                            TranslatedKind::Anthropic => {
                                translate::response_with_model(upstream, chat, alias).await
                            }
                            TranslatedKind::Gemini => {
                                translate::gemini_response_with_model(upstream, chat, alias).await
                            }
                            TranslatedKind::Bedrock => {
                                translate::bedrock_response_with_model(upstream, chat, alias).await
                            }
                            TranslatedKind::ReverseOpenAi => {
                                translate::reverse::response_with_model(upstream, chat, alias).await
                            }
                        };
                        mark_upstream(if watch {
                            report.watch(response)
                        } else {
                            response
                        })
                    }
                    None => native_response(adapter, observed.response),
                },
                Err(error) => error.gateway_error().into_response(),
            };
        }
    }
}
