use axum::http::HeaderMap;

use super::{
    Adapter, Body, BufferedInference, Bytes, ExchangeError, GatewayError, IntoResponse, Operation,
    REQUEST_ID_HEADER, Request, Response, RoutedExchange, UploadLimit, Uuid, mark_upstream,
    model_not_on_route, native_response, send_upstream, translate,
};
use crate::{
    providers::{anthropic, openai},
    routing::{
        breaker::Transition,
        outcome::{self, Outcome},
        plan::{OsRng, PlanError},
    },
    translate::{ir::ChatRequest, openai::request::decode_alias},
};

impl BufferedInference {
    pub(super) async fn route_alias(
        &self,
        alias: String,
        headers: HeaderMap,
        body: Bytes,
        request_id: Uuid,
        exceeded: &UploadLimit,
    ) -> Response {
        let mut plan = match self.inference.aliases.plan(
            &alias,
            self.operation,
            &mut OsRng,
            self.inference.max_attempts,
        ) {
            Ok(plan) => plan,
            Err(PlanError::NotEligible) => return model_not_on_route(self.operation),
            Err(PlanError::NoneAvailable | PlanError::UnknownAlias) => {
                return GatewayError::NoAvailableDeployment.into_response();
            }
        };
        // Another request can acquire a probe permit before this plan starts.
        let Some(mut attempt) = plan.next_attempt() else {
            return GatewayError::NoAvailableDeployment.into_response();
        };

        let mut chat: Option<ChatRequest> = None;
        loop {
            let deployment = &attempt.deployment;
            let provider = deployment.provider;
            let Some((adapter, transport)) = self.inference.provider(provider) else {
                return GatewayError::NoAvailableDeployment.into_response();
            };
            if !attempt.backoff.is_zero() {
                tokio::time::sleep(attempt.backoff).await;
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
                            Err(error) => return error.into_response(),
                        },
                    };
                    chat.model = deployment.model.to_string();
                    (
                        anthropic.translated_request(
                            translate::anthropic::request::encode(chat).into(),
                            headers.get(REQUEST_ID_HEADER),
                        ),
                        Some(&*chat),
                    )
                }
                _ => {
                    let rewritten = match adapter {
                        Adapter::OpenAi(_) => openai::with_model(&body, &deployment.model),
                        Adapter::Anthropic(_) => anthropic::with_model(&body, &deployment.model),
                    };
                    let Some(rewritten) = rewritten else {
                        return GatewayError::UpstreamError.into_response();
                    };
                    let mut request = Request::new(Body::from(rewritten));
                    *request.headers_mut() = headers.clone();
                    (adapter.request(request), None)
                }
            };

            let result = send_upstream(
                transport,
                request,
                request_id,
                provider,
                if translated.is_some() {
                    "translated"
                } else {
                    "native"
                },
                exceeded,
                Some(RoutedExchange {
                    alias: &alias,
                    deployment_model: &deployment.model,
                    attempt: attempt.number,
                }),
            )
            .await;
            let outcome = match &result {
                Ok(upstream) => outcome::classify_status(upstream.status()),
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
                attempt = next;
                continue;
            }

            return match result {
                Ok(upstream) => match translated {
                    Some(chat) => {
                        mark_upstream(translate::response_with_model(upstream, chat, alias).await)
                    }
                    None => native_response(adapter, upstream),
                },
                Err(error) => error.gateway_error().into_response(),
            };
        }
    }
}
