//! `/metrics`, the status endpoint, and the storage-less admin listener
//! (Milestone 10).

use super::*;
use crate::{
    catalog::{Catalog, spec::CatalogSpec},
    observability::metrics::{CONTENT_TYPE, value},
};

/// An admin router without storage, serving a TOML catalog.
fn storage_less(metrics_public: bool) -> (Router, Arc<Metrics>) {
    let spec: CatalogSpec = serde_json::from_value(json!({
        "organizations": [{
            "id": "acme",
            "teams": [{"id": "search", "keys": [{"id": "search-prod", "sha256": sha256(GATEWAY_KEY)}]}],
        }],
        "models": [{"name": "fast", "deployments": [{"provider": "openai", "model": "gpt-test"}]}],
        "pricing": [{
            "provider": "openai", "model": "gpt-test*",
            "effective_from": "2026-01-01T00:00:00Z",
            "input_per_million": "1", "output_per_million": "2",
        }],
    }))
    .unwrap();
    let catalog = Catalog::from_spec(spec, "").unwrap();
    let metrics = Arc::new(Metrics::default());
    let router = router(Admin {
        cluster: None,
        keys: AdminKeys::from_tokens(&[(ADMIN_ID, ADMIN_KEY)]),
        control: None,
        live: Live::fixed(Snapshot::build(catalog, breaker()).unwrap()),
        metrics: Arc::clone(&metrics),
        metrics_public,
        providers: vec![Provider::OpenAi],
        custom_providers: Vec::new(),
    });
    (router, metrics)
}

async fn get(router: &Router, path: &str, token: Option<&str>) -> Reply {
    send(router, Method::GET, path, token, None).await
}

#[tokio::test]
async fn metrics_require_an_admin_key_unless_public() {
    let (admin, metrics) = storage_less(false);
    for token in [None, Some(GATEWAY_KEY)] {
        let reply = get(&admin, "/metrics", token).await;
        assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
        assert_eq!(reply.code(), "unauthorized");
    }
    let reply = get(&admin, "/metrics", Some(ADMIN_KEY)).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers[header::CONTENT_TYPE], CONTENT_TYPE);
    assert_eq!(
        value(
            &reply.text,
            r#"narada_auth_failures_total{listener="admin"}"#
        )
        .as_deref(),
        Some("2")
    );
    // The scrape itself is in flight while it renders.
    assert_eq!(
        value(
            &reply.text,
            r#"narada_http_requests_in_flight{listener="admin"}"#
        )
        .as_deref(),
        Some("1")
    );
    assert_eq!(
        value(
            &reply.text,
            r#"narada_http_requests_total{listener="admin",route="/metrics",method="GET",status_class="4xx"}"#
        )
        .as_deref(),
        Some("2")
    );
    assert_eq!(
        get(&admin, "/metrics?debug=1", Some(ADMIN_KEY))
            .await
            .code(),
        "invalid_request"
    );
    drop(metrics);

    let (public, _) = storage_less(true);
    let reply = get(&public, "/metrics", None).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert!(reply.text.contains("# TYPE narada_build_info gauge"));
    // Only `/metrics` is public.
    assert_eq!(
        get(&public, "/admin/v1/status", None).await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        get(&public, "/absent", None).await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(&public, Method::POST, "/metrics", None, None)
            .await
            .code(),
        "method_not_allowed"
    );
}

#[tokio::test]
async fn without_storage_management_endpoints_are_disabled() {
    let (admin, _) = storage_less(false);
    for path in super::super::MANAGEMENT_PATHS {
        let path = path
            .replace("{organization}", "acme")
            .replace("{team}", "search")
            .replace("{key}", "search-prod")
            .replace("{name}", "fast")
            .replace("{id}", "1");
        for method in [Method::GET, Method::POST, Method::DELETE] {
            let reply = send(&admin, method.clone(), &path, Some(ADMIN_KEY), None).await;
            assert_eq!(reply.status, StatusCode::CONFLICT, "{method} {path}");
            assert_eq!(
                reply.body,
                json!({"error": {
                    "message": "This endpoint requires storage.sqlite_path",
                    "type": "conflict_error",
                    "code": "storage_disabled",
                }})
            );
            // The key is still required.
            assert_eq!(
                send(&admin, method, &path, None, None).await.status,
                StatusCode::UNAUTHORIZED
            );
        }
    }
    assert_eq!(
        get(&admin, "/admin/v1/absent", Some(ADMIN_KEY))
            .await
            .code(),
        "not_found"
    );
}

#[tokio::test]
async fn status_reports_the_toml_catalog_without_storage() {
    let (admin, _) = storage_less(false);
    assert_eq!(
        get(&admin, "/admin/v1/status", None).await.status,
        StatusCode::UNAUTHORIZED
    );
    let reply = get(&admin, "/admin/v1/status", Some(ADMIN_KEY)).await;
    assert_eq!(reply.status, StatusCode::OK);
    let uptime = reply.body["uptime_seconds"].as_u64().unwrap();
    assert!(uptime < 60);
    assert_eq!(
        reply.body,
        json!({
            "version": env!("CARGO_PKG_VERSION"),
            "uptime_seconds": uptime,
            "role": "admin",
            "storage": false,
            "backend": null,
            "providers": ["openai"],
            "custom_providers": [],
            "catalog": {"organizations": 1, "teams": 1, "keys": 1, "models": 1, "pricing": 1},
        })
    );
    assert_eq!(
        send(
            &admin,
            Method::POST,
            "/admin/v1/status",
            Some(ADMIN_KEY),
            None
        )
        .await
        .code(),
        "method_not_allowed"
    );
}

#[tokio::test]
async fn status_and_metrics_follow_the_live_catalog() {
    let mut harness = Harness::new().await;
    let status = harness.get("/admin/v1/status").await;
    assert_eq!(status.body["storage"], true);
    assert_eq!(status.body["backend"], "sqlite");
    assert!(status.body.get("node_id").is_none());
    assert_eq!(status.body["providers"], json!(["openai", "anthropic"]));
    assert_eq!(
        status.body["catalog"],
        json!({"organizations": 0, "teams": 0, "keys": 0, "models": 0, "pricing": 0})
    );

    let key = harness.tenant(json!({"id": "search-prod"})).await;
    harness
        .put(
            "/admin/v1/models/fast",
            json!({"deployments": [
                {"provider": "openai", "model": "down-primary", "priority": 0},
                {"provider": "openai", "model": "backup", "priority": 1},
            ]}),
        )
        .await;
    assert_eq!(
        harness.get("/admin/v1/status").await.body["catalog"],
        json!({"organizations": 1, "teams": 1, "keys": 1, "models": 1, "pricing": 0})
    );
    // The primary fails once and its breaker (threshold 1) opens; the
    // backup answers with 10 input and 5 output tokens.
    assert_eq!(harness.chat(&key, "fast").await.status, StatusCode::OK);
    assert_eq!(harness.upstream.seen(), ["down-primary", "backup"]);
    harness.flush().await;

    let text = harness.get("/metrics").await.text;
    for (series, expected) in [
        ("narada_catalog_swaps_total", "4"),
        (r#"narada_circuit_breakers_open{provider="openai"}"#, "1"),
        (r#"narada_circuit_breakers_open{provider="anthropic"}"#, "0"),
        (
            r#"narada_upstream_attempts_total{provider="openai",mode="native",result="5xx"}"#,
            "1",
        ),
        (
            r#"narada_upstream_attempts_total{provider="openai",mode="native",result="2xx"}"#,
            "1",
        ),
        (
            r#"narada_upstream_response_header_seconds_count{provider="openai"}"#,
            "2",
        ),
        (
            r#"narada_tokens_total{provider="openai",kind="input"}"#,
            "10",
        ),
        (
            r#"narada_tokens_total{provider="openai",kind="output"}"#,
            "5",
        ),
        (
            r#"narada_http_requests_total{listener="inference",route="/v1/chat/completions",method="POST",status_class="2xx"}"#,
            "1",
        ),
        (
            r#"narada_http_requests_total{listener="admin",route="/admin/v1/models/{name}",method="PUT",status_class="2xx"}"#,
            "1",
        ),
    ] {
        assert_eq!(
            value(&text, series).as_deref(),
            Some(expected),
            "{series}\n{text}"
        );
    }
    // Aliases, deployment models, tenants, keys, and prompts never become labels.
    for request_data in [
        "fast",
        "down-primary",
        "backup",
        "acme",
        "search",
        "sentinel",
        "nk_",
    ] {
        assert!(!text.contains(request_data), "{request_data}\n{text}");
    }
    drop(harness.metrics);
}
