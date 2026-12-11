//! Dashboard assets, admin security headers, and authentication throttling.

use std::net::{IpAddr, Ipv4Addr};

use axum::extract::ConnectInfo;

use super::*;
use crate::{
    admin::{
        dashboard::{CONTENT_SECURITY_POLICY, INDEX, SCRIPT, STYLE},
        throttle::{MAX_FAILURES, WINDOW},
    },
    test_logs::{LogBuffer, is_isolated_child},
};

const ASSETS: [(&str, &str, &str); 3] = [
    ("/dashboard/", "text/html; charset=utf-8", INDEX),
    (
        "/dashboard/app.js",
        "text/javascript; charset=utf-8",
        SCRIPT,
    ),
    ("/dashboard/app.css", "text/css; charset=utf-8", STYLE),
];

const WRONG_KEY: &str = "placeholder-wrong-key-sentinel";

fn header(reply: &Reply, name: header::HeaderName) -> &str {
    reply
        .headers
        .get(&name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
}

fn assert_security_headers(reply: &Reply) {
    assert_eq!(
        header(reply, header::X_CONTENT_TYPE_OPTIONS),
        "nosniff",
        "{reply:?}"
    );
    assert_eq!(
        header(reply, header::CACHE_CONTROL),
        "no-store",
        "{reply:?}"
    );
}

#[tokio::test]
async fn assets_are_served_without_an_admin_key_and_with_strict_headers() {
    let harness = Harness::new().await;
    for (path, content_type, body) in ASSETS {
        for token in [None, Some(WRONG_KEY), Some(ADMIN_KEY)] {
            let reply = send(&harness.admin, Method::GET, path, token, None).await;
            assert_eq!(reply.status, StatusCode::OK, "{path}");
            assert_eq!(header(&reply, header::CONTENT_TYPE), content_type);
            assert_eq!(
                header(&reply, header::CONTENT_SECURITY_POLICY),
                "default-src 'none'; script-src 'self'; style-src 'self'; \
                 connect-src 'self'; img-src 'self'; base-uri 'none'; \
                 form-action 'none'; frame-ancestors 'none'"
            );
            assert_eq!(header(&reply, header::REFERRER_POLICY), "no-referrer");
            assert_security_headers(&reply);
            assert_eq!(reply.text, body);
        }
    }
    assert!(!CONTENT_SECURITY_POLICY.contains("unsafe"));

    // Other methods are refused without revealing anything.
    let reply = send(
        &harness.admin,
        Method::POST,
        "/dashboard/app.js",
        None,
        None,
    )
    .await;
    assert_eq!(reply.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(reply.code(), "method_not_allowed");
    assert_security_headers(&reply);
}

#[tokio::test]
async fn the_root_redirects_to_the_dashboard() {
    let harness = Harness::new().await;
    for path in ["/", "/dashboard"] {
        let reply = send(&harness.admin, Method::GET, path, None, None).await;
        assert_eq!(reply.status, StatusCode::TEMPORARY_REDIRECT, "{path}");
        assert_eq!(header(&reply, header::LOCATION), "/dashboard/");
        assert_security_headers(&reply);
    }
}

#[tokio::test]
async fn every_other_admin_path_still_requires_a_key() {
    let harness = Harness::new().await;
    for path in [
        "/dashboard/other.js",
        "/dashboard/app.js/",
        "/favicon.ico",
        "/admin/v1/organizations",
        "/admin/v1/unknown",
    ] {
        let reply = send(&harness.admin, Method::GET, path, None, None).await;
        assert_eq!(reply.status, StatusCode::UNAUTHORIZED, "{path}");
        assert_eq!(reply.code(), "unauthorized");
        assert_security_headers(&reply);
    }
}

#[tokio::test]
async fn api_responses_carry_security_headers() {
    let harness = Harness::new().await;
    let created = harness
        .post("/admin/v1/organizations", json!({"id": "acme"}))
        .await;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_security_headers(&created);
    for reply in [
        harness.get("/admin/v1/organizations").await,
        harness.get("/admin/v1/organizations/ghost").await,
        harness.delete("/admin/v1/organizations/acme").await,
        harness.get("/admin/v1/usage?bogus=1").await,
        send(
            &harness.admin,
            Method::GET,
            "/admin/v1/models",
            Some(WRONG_KEY),
            None,
        )
        .await,
    ] {
        assert_security_headers(&reply);
    }
    // The generated key's own cache-control is kept, not duplicated.
    harness
        .post("/admin/v1/organizations", json!({"id": "beta"}))
        .await;
    harness
        .post(
            "/admin/v1/organizations/beta/teams",
            json!({"id": "search"}),
        )
        .await;
    let key = harness
        .post(
            "/admin/v1/organizations/beta/teams/search/keys",
            json!({"id": "generated"}),
        )
        .await;
    assert_eq!(key.status, StatusCode::CREATED);
    assert_eq!(key.headers.get_all(header::CACHE_CONTROL).iter().count(), 1);
    assert_security_headers(&key);
}

#[test]
fn assets_have_no_inline_code_or_external_resources() {
    // Every script element loads a same-origin file and has no body.
    let mut rest = INDEX;
    let mut scripts = 0;
    while let Some(start) = rest.find("<script") {
        let tag = &rest[start..];
        let end = tag.find('>').unwrap();
        assert!(tag[..end].contains("src=\""), "{}", &tag[..end]);
        assert!(tag[end + 1..].starts_with("</script>"), "inline script");
        scripts += 1;
        rest = &tag[end..];
    }
    assert_eq!(scripts, 1);
    assert!(INDEX.contains("src=\"app.js\""));
    assert!(INDEX.contains("href=\"app.css\""));
    assert!(!INDEX.contains("<style"));
    let lower = INDEX.to_ascii_lowercase();
    assert!(!lower.contains("javascript:"));
    // No inline event handler attributes such as onclick=.
    for (index, _) in lower.match_indices(" on") {
        let name: String = lower[index + 1..]
            .chars()
            .take_while(char::is_ascii_alphabetic)
            .collect();
        assert!(
            !lower[index + 1 + name.len()..].starts_with('='),
            "inline handler {name}"
        );
    }

    for (path, _, body) in ASSETS {
        let lower = body.to_ascii_lowercase();
        assert!(!lower.contains("style="), "{path}");
        assert!(!lower.contains("http:"), "{path}");
        assert!(!lower.contains("https:"), "{path}");
        // Also rules out protocol-relative URLs; scripts use block comments.
        assert!(!lower.contains("//"), "{path}");
        assert!(!lower.contains("@import"), "{path}");
        assert!(!lower.contains("url("), "{path}");
    }

    // Data is inserted as text only.
    for forbidden in [
        "innerHTML",
        "outerHTML",
        "insertAdjacentHTML",
        "document.write",
        "eval(",
        "new Function",
        "setTimeout('",
        "localStorage",
    ] {
        assert!(!SCRIPT.contains(forbidden), "{forbidden}");
    }
    assert!(SCRIPT.contains("sessionStorage"));
    assert!(SCRIPT.contains("textContent"));
}

/// An admin request from `peer` with an optional bearer token.
async fn from(router: &Router, peer: u8, token: Option<&str>) -> Reply {
    let mut request = Request::builder()
        .method(Method::GET)
        .uri("/admin/v1/organizations");
    if let Some(token) = token {
        request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let mut request = request.body(Body::empty()).unwrap();
    let address = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, peer)), 40_000);
    request.extensions_mut().insert(ConnectInfo(address));
    send_request(router, request).await
}

fn assert_throttled(reply: &Reply, retry_after: u64) {
    assert_eq!(reply.status, StatusCode::TOO_MANY_REQUESTS, "{reply:?}");
    assert_eq!(reply.code(), "rate_limited");
    assert_eq!(reply.body["error"]["type"], "rate_limit_error");
    assert_eq!(header(reply, header::RETRY_AFTER), retry_after.to_string());
    assert_security_headers(reply);
}

#[tokio::test]
async fn failed_authentications_throttle_only_their_peer_until_the_window_ends() {
    let harness = Harness::new().await;
    tokio::time::pause();
    let admin = &harness.admin;

    for _ in 0..MAX_FAILURES {
        assert_eq!(
            from(admin, 1, Some(WRONG_KEY)).await.status,
            StatusCode::UNAUTHORIZED
        );
    }
    let window = WINDOW.as_secs();
    assert_throttled(&from(admin, 1, Some(WRONG_KEY)).await, window);
    // A valid key does not bypass the throttle, nor do missing credentials.
    assert_throttled(&from(admin, 1, Some(ADMIN_KEY)).await, window);
    assert_throttled(&from(admin, 1, None).await, window);
    // Assets stay available.
    let mut request = Request::builder()
        .uri("/dashboard/")
        .body(Body::empty())
        .unwrap();
    request.extensions_mut().insert(ConnectInfo(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)),
        40_000,
    )));
    assert_eq!(send_request(admin, request).await.status, StatusCode::OK);

    // Other peers are unaffected, and their success resets nothing.
    assert_eq!(from(admin, 2, Some(ADMIN_KEY)).await.status, StatusCode::OK);
    assert_throttled(&from(admin, 1, Some(ADMIN_KEY)).await, window);
    // Requests without a credential are not counted.
    for _ in 0..2 * MAX_FAILURES {
        assert_eq!(from(admin, 3, None).await.status, StatusCode::UNAUTHORIZED);
    }
    assert_eq!(from(admin, 3, Some(ADMIN_KEY)).await.status, StatusCode::OK);

    tokio::time::advance(Duration::from_millis(30_500)).await;
    assert_throttled(&from(admin, 1, Some(ADMIN_KEY)).await, 30);
    tokio::time::advance(Duration::from_millis(29_500)).await;
    assert_eq!(from(admin, 1, Some(ADMIN_KEY)).await.status, StatusCode::OK);
    // A new window allows another ten failures.
    for _ in 0..MAX_FAILURES {
        assert_eq!(
            from(admin, 1, Some(WRONG_KEY)).await.status,
            StatusCode::UNAUTHORIZED
        );
    }
    assert_throttled(&from(admin, 1, Some(WRONG_KEY)).await, window);
}

#[test]
fn throttled_requests_are_logged_without_the_token() {
    if !is_isolated_child(
        "admin::tests::dashboard::throttled_requests_are_logged_without_the_token",
    ) {
        return;
    }
    let log = LogBuffer::default();
    tracing::dispatcher::set_global_default(log.subscriber()).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let harness = Harness::new().await;
        for _ in 0..=MAX_FAILURES {
            from(&harness.admin, 1, Some(WRONG_KEY)).await;
        }
    });
    let text = log.text();
    let throttled: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|event| event["fields"]["message"] == "Admin request throttled")
        .collect();
    assert_eq!(throttled.len(), 1, "{text}");
    assert_eq!(throttled[0]["level"], "INFO");
    assert!(throttled[0]["fields"]["request_id"].is_string(), "{text}");
    assert!(!text.contains("sentinel"), "{text}");
    assert!(!text.contains("192.0.2."), "{text}");
}
