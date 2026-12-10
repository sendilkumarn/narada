//! `GET /admin/v1/status` and `GET /metrics` (Milestone 10).

use std::sync::Arc;

use axum::{
    Json,
    extract::State,
    http::{HeaderValue, header},
    response::{IntoResponse, Response},
};
use serde_json::json;

use super::Shared;
use crate::observability::metrics::CONTENT_TYPE;

/// The version, uptime, storage, enabled providers, custom providers with
/// their dialect, and catalog counts of the live snapshot (the TOML catalog
/// without storage).
pub(super) async fn status(State(shared): State<Arc<Shared>>) -> Response {
    let snapshot = shared.live.load();
    let catalog = snapshot.catalog();
    let providers: Vec<_> = shared
        .providers
        .iter()
        .map(|provider| provider.name())
        .collect();
    let custom_providers: Vec<_> = shared
        .custom_providers
        .iter()
        .map(|(provider, enabled)| {
            json!({
                "name": provider.name(),
                "dialect": provider.dialect().name(),
                "enabled": enabled,
            })
        })
        .collect();
    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "uptime_seconds": shared.metrics.uptime().as_secs(),
        "storage": shared.storage,
        "providers": providers,
        "custom_providers": custom_providers,
        "catalog": {
            "organizations": catalog.organizations().len(),
            "teams": catalog.team_count(),
            "keys": catalog.keys().count(),
            "models": catalog.models().len(),
            "pricing": catalog.pricing().len(),
        },
    }))
    .into_response()
}

/// The Prometheus exposition. Breaker gauges read the live snapshot.
pub(super) async fn metrics(State(shared): State<Arc<Shared>>) -> Response {
    let snapshot = shared.live.load();
    let body = shared
        .metrics
        .render(|provider| snapshot.aliases().open_breakers(provider));
    (
        [(header::CONTENT_TYPE, HeaderValue::from_static(CONTENT_TYPE))],
        body,
    )
        .into_response()
}
