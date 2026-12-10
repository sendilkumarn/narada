//! The embedded dashboard: static assets that call the management API.
//!
//! The assets hold no data, so they are served without an admin key; the
//! page asks for one and sends it with every API call. A strict content
//! security policy forbids inline code and every external resource.

use axum::{
    Router,
    http::{HeaderName, HeaderValue, header},
    response::{IntoResponse, Redirect, Response},
    routing::get,
};

use super::AdminError;

/// The page's path; `/` and `/dashboard` redirect here.
pub(super) const PATH: &str = "/dashboard/";

pub(super) const INDEX: &str = include_str!("index.html");
pub(super) const SCRIPT: &str = include_str!("app.js");
pub(super) const STYLE: &str = include_str!("app.css");

/// The policy for every asset: only same-origin scripts, styles, images,
/// and API calls; no forms, frames, or base URL changes.
pub(super) const CONTENT_SECURITY_POLICY: &str = "default-src 'none'; script-src 'self'; \
     style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; \
     form-action 'none'; frame-ancestors 'none'";

/// The asset routes, without authentication.
pub(super) fn router() -> Router {
    Router::new()
        .route("/", get(|| async { Redirect::temporary(PATH) }))
        .route("/dashboard", get(|| async { Redirect::temporary(PATH) }))
        .route(
            PATH,
            get(|| async { asset("text/html; charset=utf-8", INDEX) }),
        )
        .route(
            "/dashboard/app.js",
            get(|| async { asset("text/javascript; charset=utf-8", SCRIPT) }),
        )
        .route(
            "/dashboard/app.css",
            get(|| async { asset("text/css; charset=utf-8", STYLE) }),
        )
        .method_not_allowed_fallback(|| async { AdminError::MethodNotAllowed })
}

fn asset(content_type: &'static str, body: &'static str) -> Response {
    let headers: [(HeaderName, HeaderValue); 3] = [
        (header::CONTENT_TYPE, HeaderValue::from_static(content_type)),
        (
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static(CONTENT_SECURITY_POLICY),
        ),
        (
            header::REFERRER_POLICY,
            HeaderValue::from_static("no-referrer"),
        ),
    ];
    // `nosniff` and `no-store` are added to every admin response.
    (headers, body).into_response()
}
