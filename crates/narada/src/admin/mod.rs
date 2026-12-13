//! The admin listener's router, authentication, and management handlers.
//!
//! See `docs/prompts/009-control-plane.md` and ADR-011.
//!
//! Every request, including one for an unknown path, must carry an admin
//! key, except for the dashboard's static assets; gateway keys (static or
//! virtual) are never accepted. Failed authentications are throttled per
//! peer address. Request bodies are JSON of at most 1 MiB. Errors use the
//! gateway format with a `type`. Every response carries `nosniff` and
//! `no-store`.
//!
//! Without storage the listener serves `/metrics`, the status endpoint, and
//! the dashboard; catalog, usage, and audit endpoints answer
//! `409 storage_disabled` (Milestone 10). `/metrics` needs no key when
//! `admin.metrics_public` is set.

mod dashboard;
mod handlers;
mod json;
mod query;
mod status;
mod throttle;

/// An audit event as `GET /admin/v1/audit` shows it.
pub(crate) use json::audit_event as audit_json;

use std::sync::Arc;

use axum::{
    Json, Router,
    body::to_bytes,
    extract::{DefaultBodyLimit, FromRequest, FromRequestParts, MatchedPath, Path, Request},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header, request::Parts},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{any, delete, get},
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tower_http::limit::RequestBodyLimitLayer;
use uuid::Uuid;

use crate::{
    auth::{CredentialHeaders, extract_token},
    catalog::EntityError,
    cluster::Node,
    config::{AdminRole, StorageBackend},
    control::{AdminKeys, Control, ControlError, snapshot::Live},
    observability::metrics::{Listener, Metrics},
    providers::capabilities::Provider,
    routes::observe_admin_request,
    server::BodyTimeout,
    storage::StorageError,
};

/// The largest accepted request body.
const MAX_BODY_BYTES: usize = 1 << 20;

/// The management API paths, which need storage.
const MANAGEMENT_PATHS: [&str; 12] = [
    "/admin/v1/organizations",
    "/admin/v1/organizations/{organization}",
    "/admin/v1/organizations/{organization}/teams",
    "/admin/v1/organizations/{organization}/teams/{team}",
    "/admin/v1/organizations/{organization}/teams/{team}/keys",
    "/admin/v1/keys/{key}",
    "/admin/v1/models",
    "/admin/v1/models/{name}",
    "/admin/v1/pricing",
    "/admin/v1/pricing/{id}",
    "/admin/v1/usage",
    "/admin/v1/audit",
];

/// What the admin listener serves.
pub(crate) struct Admin {
    pub(crate) keys: AdminKeys,
    /// The management service; `None` without storage.
    pub(crate) control: Option<Arc<Control>>,
    /// This node's cluster registration; `None` without PostgreSQL.
    pub(crate) cluster: Option<Node>,
    /// The snapshot inference serves, for status and breaker gauges.
    pub(crate) live: Live,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) metrics_public: bool,
    /// The enabled inference providers.
    pub(crate) providers: Vec<Provider>,
    /// The custom providers and whether each is enabled.
    pub(crate) custom_providers: Vec<(Provider, bool)>,
}

/// The state of authentication, status, and metrics.
pub(crate) struct Shared {
    keys: AdminKeys,
    live: Live,
    metrics: Arc<Metrics>,
    storage: bool,
    /// The storage backend, if any.
    backend: Option<StorageBackend>,
    control: Option<Arc<Control>>,
    cluster: Option<Node>,
    providers: Vec<Provider>,
    custom_providers: Vec<(Provider, bool)>,
}

/// The admin router. Binding and serving are the server's.
pub(crate) fn router(admin: Admin) -> Router {
    let Admin {
        keys,
        control,
        cluster,
        live,
        metrics,
        metrics_public,
        providers,
        custom_providers,
    } = admin;
    let shared = Arc::new(Shared {
        keys,
        live,
        metrics: Arc::clone(&metrics),
        storage: control.is_some(),
        backend: control.as_ref().map(|control| control.storage().kind()),
        control: control.clone(),
        cluster,
        providers,
        custom_providers,
    });
    let metrics_route = Router::new().route(
        "/metrics",
        get(status::metrics).with_state(Arc::clone(&shared)),
    );
    let mut api = management(control)
        .route(
            "/admin/v1/status",
            get(status::status).with_state(Arc::clone(&shared)),
        )
        .fallback(|| async { AdminError::NotFound })
        .method_not_allowed_fallback(|| async { AdminError::MethodNotAllowed });
    if !metrics_public {
        api = api.merge(metrics_route.clone());
    }
    let mut api = api
        .layer(middleware::from_fn(reject_query))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&shared),
            authenticate,
        ))
        .layer(middleware::from_fn_with_state(
            Arc::new(throttle::Throttle::default()),
            throttle::throttle,
        ));
    if metrics_public {
        api = api.merge(
            metrics_route
                .method_not_allowed_fallback(|| async { AdminError::MethodNotAllowed })
                .layer(middleware::from_fn(reject_query)),
        );
    }
    api.merge(dashboard::router())
        .layer(DefaultBodyLimit::disable())
        .layer(RequestBodyLimitLayer::new(MAX_BODY_BYTES))
        .layer(middleware::from_fn(normalize_errors))
        .layer(middleware::map_response(security_headers))
        .layer(middleware::from_fn_with_state(
            metrics,
            observe_admin_request,
        ))
}

/// The management API: served by `control`, or `409 storage_disabled`
/// on every path without storage.
fn management(control: Option<Arc<Control>>) -> Router {
    use handlers::*;

    let Some(control) = control else {
        return MANAGEMENT_PATHS.iter().fold(Router::new(), |router, path| {
            router.route(path, any(|| async { AdminError::StorageDisabled }))
        });
    };
    Router::new()
        .route(
            "/admin/v1/organizations",
            get(list_organizations).post(create_organization),
        )
        .route(
            "/admin/v1/organizations/{organization}",
            get(get_organization)
                .patch(update_organization)
                .delete(delete_organization),
        )
        .route(
            "/admin/v1/organizations/{organization}/teams",
            get(list_teams).post(create_team),
        )
        .route(
            "/admin/v1/organizations/{organization}/teams/{team}",
            get(get_team).patch(update_team).delete(delete_team),
        )
        .route(
            "/admin/v1/organizations/{organization}/teams/{team}/keys",
            get(list_keys).post(create_key),
        )
        .route(
            "/admin/v1/keys/{key}",
            get(get_key).patch(update_key).delete(delete_key),
        )
        .route("/admin/v1/models", get(list_models))
        .route(
            "/admin/v1/models/{name}",
            get(get_model).put(put_model).delete(delete_model),
        )
        .route("/admin/v1/pricing", get(list_pricing).post(create_pricing))
        .route("/admin/v1/pricing/{id}", delete(delete_pricing))
        .route("/admin/v1/usage", get(usage))
        .route("/admin/v1/audit", get(audit))
        .with_state(control)
}

/// Adds `nosniff` and `no-store` to every admin response.
async fn security_headers(mut response: Response) -> Response {
    let headers = response.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// The id of the admin key that authenticated the request: the actor of
/// the audit log.
#[derive(Clone)]
pub(crate) struct Actor(pub(crate) Arc<str>);

/// Requires an admin key as a bearer token, enforces its role, and strips the
/// credential from the request.
async fn authenticate(
    axum::extract::State(shared): axum::extract::State<Arc<Shared>>,
    mut request: Request,
    next: Next,
) -> Response {
    let authenticated = extract_token(request.headers(), CredentialHeaders::Bearer)
        .and_then(|token| shared.keys.authenticate(token.as_bytes()));
    let Some((actor, role)) = authenticated else {
        shared.metrics.auth_failed(Listener::Admin);
        tracing::info!(
            request_id = request
                .extensions()
                .get::<Uuid>()
                .map(tracing::field::display),
            "Admin request denied"
        );
        return AdminError::Unauthorized.into_response();
    };
    request.headers_mut().remove(header::AUTHORIZATION);
    if role == AdminRole::ReadOnly && !matches!(*request.method(), Method::GET | Method::HEAD) {
        tracing::info!(
            request_id = request
                .extensions()
                .get::<Uuid>()
                .map(tracing::field::display),
            actor = &*actor,
            method = %request.method(),
            "Admin write denied for read-only key"
        );
        return AdminError::Forbidden.into_response();
    }
    request.extensions_mut().insert(Actor(actor));
    request.extensions_mut().insert(role);
    next.run(request).await
}

/// Rejects query strings on endpoints without query parameters, as the
/// usage and audit endpoints reject parameters they do not know.
async fn reject_query(request: Request, next: Next) -> Response {
    let takes_query = request
        .extensions()
        .get::<MatchedPath>()
        .is_some_and(|path| matches!(path.as_str(), "/admin/v1/usage" | "/admin/v1/audit"));
    if !takes_query && request.uri().query().is_some_and(|query| !query.is_empty()) {
        return AdminError::BadRequest("Unknown query parameter".to_owned()).into_response();
    }
    next.run(request).await
}

/// Marks responses rendered from an [`AdminError`].
#[derive(Clone)]
struct Rendered;

/// Renders the body limit's own rejection, and failures to read a body
/// that timed out, as admin errors.
async fn normalize_errors(request: Request, next: Next) -> Response {
    let body_timeout = request.extensions().get::<BodyTimeout>().cloned();
    let response = next.run(request).await;
    if body_timeout.is_some_and(|timeout| timeout.expired()) {
        return AdminError::RequestTimeout.into_response();
    }
    if response.status() == StatusCode::PAYLOAD_TOO_LARGE
        && response.extensions().get::<Rendered>().is_none()
    {
        return AdminError::PayloadTooLarge.into_response();
    }
    response
}

/// A management API error. Messages never echo request values.
#[derive(Debug)]
pub(crate) enum AdminError {
    Unauthorized,
    Forbidden,
    NotFound,
    MethodNotAllowed,
    Conflict(&'static str),
    /// A management endpoint without storage.
    StorageDisabled,
    /// The database cannot be reached (503).
    StorageUnavailable,
    /// Other nodes kept changing the catalog (409).
    CatalogConflict,
    /// A malformed body or query (400).
    BadRequest(String),
    /// A well-formed body with an invalid field (422).
    Unprocessable(String),
    UnsupportedMediaType,
    PayloadTooLarge,
    /// The body was not received within `server.request_body_timeout_seconds`.
    RequestTimeout,
    /// Too many failed authentications from the peer address (429).
    Throttled {
        retry_after_seconds: u64,
    },
    Internal,
}

impl AdminError {
    fn details(&self) -> (StatusCode, &'static str, &'static str, &str) {
        match self {
            Self::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "authentication_error",
                "Missing or invalid admin key",
            ),
            Self::Forbidden => (
                StatusCode::FORBIDDEN,
                "permission_denied",
                "permission_error",
                "Admin key does not permit this operation",
            ),
            Self::NotFound => (
                StatusCode::NOT_FOUND,
                "not_found",
                "not_found_error",
                "Not found",
            ),
            Self::MethodNotAllowed => (
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
                "invalid_request_error",
                "Method not allowed for this route",
            ),
            Self::Conflict(message) => {
                (StatusCode::CONFLICT, "conflict", "conflict_error", message)
            }
            Self::StorageDisabled => (
                StatusCode::CONFLICT,
                "storage_disabled",
                "conflict_error",
                "This endpoint requires storage.sqlite_path",
            ),
            Self::StorageUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "storage_unavailable",
                "api_error",
                "The database is unavailable; retry later",
            ),
            Self::CatalogConflict => (
                StatusCode::CONFLICT,
                "catalog_conflict",
                "conflict_error",
                "The catalog changed concurrently on another node; retry the change",
            ),
            Self::BadRequest(message) => (
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "invalid_request_error",
                message,
            ),
            Self::Unprocessable(message) => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_request",
                "invalid_request_error",
                message,
            ),
            Self::UnsupportedMediaType => (
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "unsupported_media_type",
                "invalid_request_error",
                "Request bodies must be JSON with content-type application/json",
            ),
            Self::PayloadTooLarge => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "payload_too_large",
                "invalid_request_error",
                "Request body exceeds 1 MiB",
            ),
            Self::RequestTimeout => (
                StatusCode::REQUEST_TIMEOUT,
                "request_timeout",
                "timeout_error",
                "Request body was not received in time",
            ),
            Self::Throttled { .. } => (
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "rate_limit_error",
                "Too many failed admin authentications; retry later",
            ),
            Self::Internal => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                "api_error",
                "Internal error",
            ),
        }
    }
}

impl IntoResponse for AdminError {
    fn into_response(self) -> Response {
        let (status, code, kind, message) = self.details();
        let mut response = (
            status,
            Json(json!({"error": {"message": message, "type": kind, "code": code}})),
        )
            .into_response();
        if matches!(self, Self::Unauthorized) {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        if let Self::Throttled {
            retry_after_seconds,
        } = self
        {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from(retry_after_seconds));
        }
        response.extensions_mut().insert(Rendered);
        response
    }
}

impl From<ControlError> for AdminError {
    fn from(error: ControlError) -> Self {
        match error {
            ControlError::Entity(invalid @ EntityError::Invalid { .. }) => {
                Self::Unprocessable(invalid.to_string())
            }
            ControlError::Entity(EntityError::Conflict(message)) => Self::Conflict(message),
            ControlError::NotFound => Self::NotFound,
            ControlError::Storage(error) => error.into(),
            ControlError::CatalogConflict => Self::CatalogConflict,
            ControlError::Internal => {
                tracing::warn!("Admin request failed");
                Self::Internal
            }
        }
    }
}

impl From<StorageError> for AdminError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::Conflict => Self::Conflict("the change conflicts with stored data"),
            StorageError::NotFound => Self::NotFound,
            StorageError::Stale => Self::CatalogConflict,
            error @ StorageError::Unavailable(_) => {
                tracing::warn!(
                    error = %error,
                    sqlstate = error.sqlstate(),
                    "Admin request failed"
                );
                Self::StorageUnavailable
            }
            error => {
                // Storage errors never contain paths or values.
                tracing::warn!(
                    error = %error,
                    code = error.sqlite_code(),
                    sqlstate = error.sqlstate(),
                    "Admin request failed"
                );
                Self::Internal
            }
        }
    }
}

/// A JSON request body of type `T`: requires `content-type:
/// application/json` and at most [`MAX_BODY_BYTES`].
pub(crate) struct JsonBody<T>(pub(crate) T);

impl<S: Send + Sync, T: DeserializeOwned> FromRequest<S> for JsonBody<T> {
    type Rejection = AdminError;

    async fn from_request(request: Request, _: &S) -> Result<Self, Self::Rejection> {
        if !is_json(request.headers()) {
            return Err(AdminError::UnsupportedMediaType);
        }
        let bytes = to_bytes(request.into_body(), MAX_BODY_BYTES)
            .await
            .map_err(|error| {
                if is_length_limit(&error) {
                    AdminError::PayloadTooLarge
                } else {
                    AdminError::BadRequest("Invalid request body".to_owned())
                }
            })?;
        // serde messages can quote values, so none is returned. Bodies are
        // objects: serde would also read a struct from an array.
        let invalid = || {
            AdminError::BadRequest(
                "Invalid request body; expected a JSON object with the documented fields"
                    .to_owned(),
            )
        };
        match serde_json::from_slice(&bytes) {
            Ok(value @ Value::Object(_)) => serde_json::from_value(value)
                .map(JsonBody)
                .map_err(|_| invalid()),
            _ => Err(invalid()),
        }
    }
}

fn is_length_limit(error: &axum::Error) -> bool {
    let mut source = std::error::Error::source(error);
    while let Some(next) = source {
        if next.is::<http_body_util::LengthLimitError>() {
            return true;
        }
        source = next.source();
    }
    false
}

/// Whether the single `content-type` is `application/json`, with any
/// parameters.
fn is_json(headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(header::CONTENT_TYPE).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return false;
    };
    value.to_str().is_ok_and(|value| {
        value
            .split(';')
            .next()
            .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("application/json"))
    })
}

/// Path parameters; a path that does not decode is not found.
pub(crate) struct AdminPath<T>(pub(crate) T);

impl<S: Send + Sync, T: DeserializeOwned + Send> FromRequestParts<S> for AdminPath<T> {
    type Rejection = AdminError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        Path::<T>::from_request_parts(parts, state)
            .await
            .map(|Path(value)| AdminPath(value))
            .map_err(|_| AdminError::NotFound)
    }
}

#[cfg(test)]
mod tests;
