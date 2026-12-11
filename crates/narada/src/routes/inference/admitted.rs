//! Admission of authenticated requests and the guard that keeps their
//! reservations until the response ends (Milestone 8, sections 5 and 6).

use std::{
    pin::Pin,
    task::{Context, Poll},
};

use axum::{
    body::{Body, Bytes, HttpBody},
    response::Response,
};
use hyper::body::{Frame, SizeHint};
use uuid::Uuid;

use super::metered::CompletionHook;
use crate::{
    access::principal::Principal,
    error::GatewayError,
    limits::{
        Estimate,
        admission::{Admission, Denied, Limiter},
    },
    observability::metrics::Metrics,
};

/// The reservations of an admitted request; `None` when no level limits it.
#[derive(Clone)]
pub(super) struct Admitted(Option<Admission>);

impl Admitted {
    /// Admits the request across the principal's levels. Static keys and
    /// unlimited deployments hold nothing. With cluster limits, this waits
    /// on the shared store only when a new block, lease, or reservation is
    /// needed.
    ///
    /// # Errors
    /// Returns the limit error of the first failing check, or
    /// `limits_unavailable` when the cluster's store is needed and fails,
    /// after logging it.
    pub(super) async fn admit(
        metrics: &Metrics,
        limiter: &Limiter,
        request_id: Uuid,
        principal: &Principal,
        estimate: Estimate,
    ) -> Result<Self, GatewayError> {
        if limiter.is_empty() {
            return Ok(Self(None));
        }
        let Some(scopes) = principal.limit_scopes() else {
            return Ok(Self(None));
        };
        match limiter.acquire(&scopes, estimate).await {
            Ok(admission) => Ok(Self(Some(admission))),
            Err(Denied::Limited(level, rejection)) => {
                tracing::info!(
                    %request_id,
                    key_id = principal.key_id(),
                    level = level.as_str(),
                    limit = rejection.code(),
                    "Request limited"
                );
                metrics.limit_rejected(level, rejection);
                Err(GatewayError::from(rejection))
            }
            Err(Denied::Unavailable) => {
                tracing::info!(
                    %request_id,
                    key_id = principal.key_id(),
                    limit = "limits_unavailable",
                    "Request limited"
                );
                Err(GatewayError::LimitsUnavailable)
            }
        }
    }

    /// A completion hook that records one attempt's usage and cost.
    pub(super) fn hook(&self) -> Option<CompletionHook> {
        let admission = self.0.clone()?;
        Some(Box::new(move |usage, cost, _, _| {
            admission.record(usage, cost);
        }))
    }

    /// Marks the request as never having reached a provider, so that its
    /// reservations are released with nothing spent.
    pub(super) fn not_sent(&self) {
        if let Some(admission) = &self.0 {
            admission.not_sent();
        }
    }

    /// Keeps the reservations until the response body ends or is dropped.
    pub(super) fn hold(self, response: Response) -> Response {
        match self.0 {
            Some(admission) => response.map(|body| {
                Body::new(Held {
                    body,
                    admission: Some(admission),
                })
            }),
            None => response,
        }
    }
}

/// A response body that releases its admission at its end or on drop.
struct Held {
    body: Body,
    admission: Option<Admission>,
}

impl HttpBody for Held {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let frame = std::task::ready!(Pin::new(&mut self.body).poll_frame(cx));
        if !matches!(frame, Some(Ok(_))) {
            self.admission = None;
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
