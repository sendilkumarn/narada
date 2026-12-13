//! `GET /admin/v1/status` and `GET /metrics` (Milestone 10).

use std::sync::Arc;

use axum::{
    Extension, Json,
    extract::State,
    http::{HeaderValue, header},
    response::{IntoResponse, Response},
};
use serde_json::json;

use super::Shared;
use crate::{
    config::{AdminRole, StorageBackend},
    observability::metrics::CONTENT_TYPE,
};

/// The version, uptime, storage backend, enabled providers, custom providers
/// with their dialect, and catalog counts of the live snapshot (the TOML
/// catalog without storage). With PostgreSQL also this node's id, the catalog
/// version, and the live nodes seen by the last heartbeat; reading them never
/// waits on the database.
pub(super) async fn status(
    State(shared): State<Arc<Shared>>,
    role: Option<Extension<AdminRole>>,
) -> Response {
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
    let mut body = json!({
        "version": env!("CARGO_PKG_VERSION"),
        "uptime_seconds": shared.metrics.uptime().as_secs(),
        "role": role.map_or(AdminRole::Admin, |Extension(r)| r).as_str(),
        "storage": shared.storage,
        "backend": shared.backend.map(|backend| match backend {
            StorageBackend::Sqlite => "sqlite",
            StorageBackend::Postgres => "postgres",
        }),
        "providers": providers,
        "custom_providers": custom_providers,
        "catalog": {
            "organizations": catalog.organizations().len(),
            "teams": catalog.team_count(),
            "keys": catalog.keys().count(),
            "models": catalog.models().len(),
            "pricing": catalog.pricing().len(),
        },
    });
    if let (Some(node), Some(object)) = (&shared.cluster, body.as_object_mut()) {
        let nodes: Vec<_> = node
            .live_nodes()
            .into_iter()
            .map(|node| {
                json!({
                    "id": node.node_id,
                    "version": node.version,
                    "heartbeat_age_seconds": node.heartbeat_age_seconds,
                })
            })
            .collect();
        object.insert("node_id".to_owned(), json!(node.node_id()));
        object.insert(
            "catalog_version".to_owned(),
            json!(
                shared
                    .control
                    .as_ref()
                    .and_then(|control| control.view().version())
            ),
        );
        object.insert("nodes".to_owned(), json!(nodes));
    }
    Json(body).into_response()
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
