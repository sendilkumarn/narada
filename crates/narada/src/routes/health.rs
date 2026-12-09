use axum::{Json, extract::State, http::StatusCode};
use serde::Serialize;

use super::Readiness;

#[derive(Serialize)]
pub(super) struct HealthStatus {
    status: &'static str,
}

pub(super) async fn health() -> Json<HealthStatus> {
    Json(HealthStatus { status: "ok" })
}

pub(super) async fn ready(State(readiness): State<Readiness>) -> (StatusCode, Json<HealthStatus>) {
    if readiness.is_ready() {
        (StatusCode::OK, Json(HealthStatus { status: "ready" }))
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(HealthStatus {
                status: "not_ready",
            }),
        )
    }
}

#[derive(Serialize)]
pub(super) struct Version {
    name: &'static str,
    version: &'static str,
}

pub(super) async fn version() -> Json<Version> {
    Json(Version {
        name: env!("CARGO_PKG_NAME"),
        version: env!("CARGO_PKG_VERSION"),
    })
}
