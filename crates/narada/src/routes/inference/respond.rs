//! The response hook point: an upstream response before metering reads it.

use std::time::SystemTime;

use axum::{
    body::{Body, to_bytes},
    http::{Response as HttpResponse, StatusCode},
    response::{IntoResponse, Response},
};
use hyper::body::Incoming;
use uuid::Uuid;

use super::{
    GatewayError,
    metered::{Attempt, Observed},
};
use crate::plugins::{RESPONSE_BODY_LIMIT, ResponseHooks};

/// An upstream response whose body metering has not yet observed.
pub(super) struct Sent {
    pub(super) response: HttpResponse<Incoming>,
    pub(super) attempt: Attempt,
    pub(super) attempt_id: Uuid,
    pub(super) started_at: SystemTime,
}

impl Sent {
    pub(super) fn status(&self) -> StatusCode {
        self.response.status()
    }

    /// Observes the upstream body as it streams to the client.
    pub(super) fn observe(self) -> Observed {
        self.attempt
            .observe(self.attempt_id, self.started_at, self.response)
    }

    /// Runs the response hooks on a non-streaming JSON response, then
    /// observes the body that is returned. Without applicable hooks the body
    /// streams unbuffered. Returns the hooks' response when one denies or
    /// fails; the upstream usage is still metered.
    pub(super) async fn respond(self, hooks: &ResponseHooks) -> Result<Observed, Response> {
        if !hooks.applies(self.response.headers()) {
            return Ok(self.observe());
        }
        let Self {
            response,
            attempt,
            attempt_id,
            started_at,
        } = self;
        let provider = attempt.provider;
        let (parts, body) = response.into_parts();
        let status = parts.status.as_u16();
        let Ok(bytes) = to_bytes(Body::new(body), RESPONSE_BODY_LIMIT).await else {
            // The attempt's event is recorded as incomplete.
            attempt
                .observe(
                    attempt_id,
                    started_at,
                    HttpResponse::from_parts(parts, Body::empty()),
                )
                .discard();
            return Err(GatewayError::UpstreamError.into_response());
        };
        match hooks.on_response(provider, status, &bytes).await {
            Ok(replaced) => {
                let body = Body::from(replaced.unwrap_or(bytes));
                Ok(attempt.observe(
                    attempt_id,
                    started_at,
                    HttpResponse::from_parts(parts, body),
                ))
            }
            Err(response) => {
                // Meter the upstream body that the client will not see.
                let observed = attempt.observe(
                    attempt_id,
                    started_at,
                    HttpResponse::from_parts(parts, Body::from(bytes)),
                );
                let _ = to_bytes(observed.response.into_body(), usize::MAX).await;
                Err(response)
            }
        }
    }
}
