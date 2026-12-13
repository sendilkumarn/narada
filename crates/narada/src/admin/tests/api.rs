//! Every endpoint, error code, and bound of the management API.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::*;
use crate::{
    catalog::time::parse_offset_date_time,
    test_logs::{LogBuffer, is_isolated_child},
};

fn assert_time(value: &Value) {
    let text = value.as_str().unwrap();
    assert!(text.ends_with('Z'), "{text}");
    assert!(parse_offset_date_time(text).is_some(), "{text}");
}

fn assert_error(reply: &Reply, status: StatusCode, code: &str) {
    assert_eq!(reply.status, status, "{}", reply.text);
    assert_eq!(reply.code(), code, "{}", reply.text);
    let error = reply.body["error"].as_object().unwrap();
    assert!(error["message"].is_string());
    assert!(error["type"].is_string());
    assert_eq!(error.len(), 3);
}

#[tokio::test]
async fn organizations_teams_and_keys_are_managed_through_the_api() {
    for harness in Harness::all(true).await {
        let created = harness
            .post(
                "/admin/v1/organizations",
                json!({"id": "acme", "models": ["fast"], "limits": {"requests_per_minute": 5}}),
            )
            .await;
        assert_eq!(created.status, StatusCode::CREATED, "{}", created.text);
        assert_eq!(created.body["id"], "acme");
        assert_eq!(created.body["routes"], Value::Null);
        assert_eq!(created.body["models"], json!(["fast"]));
        assert_eq!(created.body["limits"], json!({"requests_per_minute": 5}));
        assert_time(&created.body["created_at"]);
        assert_eq!(created.body["created_at"], created.body["updated_at"]);
        assert!(created.body.get("teams").is_none());
        harness
            .post("/admin/v1/organizations", json!({"id": "globex"}))
            .await;

        let list = harness.get("/admin/v1/organizations").await;
        assert_eq!(list.status, StatusCode::OK);
        let ids: Vec<_> = list.body["organizations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|organization| organization["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["acme", "globex"]);

        // `null` clears a field; absent fields are kept.
        let patched = harness
            .patch(
                "/admin/v1/organizations/acme",
                json!({"id": "acme", "models": null, "routes": ["messages"]}),
            )
            .await;
        assert_eq!(patched.status, StatusCode::OK, "{}", patched.text);
        assert_eq!(patched.body["models"], Value::Null);
        assert_eq!(patched.body["routes"], json!(["messages"]));
        assert_eq!(patched.body["limits"], json!({"requests_per_minute": 5}));
        assert_eq!(
            harness.get("/admin/v1/organizations/acme").await.body,
            patched.body
        );

        // Teams.
        let team = harness
            .post(
                "/admin/v1/organizations/acme/teams",
                json!({"id": "search", "limits": {"budget_usd": "10", "budget_period": "monthly"}}),
            )
            .await;
        assert_eq!(team.status, StatusCode::CREATED, "{}", team.text);
        assert_eq!(team.body["organization"], "acme");
        assert_eq!(
            team.body["limits"],
            json!({"budget_usd": "10", "budget_period": "monthly"})
        );
        harness
            .post(
                "/admin/v1/organizations/acme/teams",
                json!({"id": "billing"}),
            )
            .await;
        let teams = harness.get("/admin/v1/organizations/acme/teams").await;
        let ids: Vec<_> = teams.body["teams"]
            .as_array()
            .unwrap()
            .iter()
            .map(|team| team["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["billing", "search"]);
        let patched = harness
            .patch(
                "/admin/v1/organizations/acme/teams/search",
                json!({"limits": null}),
            )
            .await;
        assert_eq!(patched.status, StatusCode::OK);
        assert_eq!(patched.body["limits"], Value::Null);
        assert_eq!(
            harness
                .get("/admin/v1/organizations/acme/teams/search")
                .await
                .body,
            patched.body
        );

        // Keys: a given hash is stored; without one, a key is generated once.
        let given = sha256("placeholder-given-key-0001");
        let stored = harness
            .post(
                "/admin/v1/organizations/acme/teams/search/keys",
                json!({"id": "given", "sha256": given, "expires_at": "2031-01-01T02:00:00+02:00"}),
            )
            .await;
        assert_eq!(stored.status, StatusCode::CREATED, "{}", stored.text);
        assert_eq!(stored.headers[header::CACHE_CONTROL], "no-store");
        assert!(stored.body.get("key").is_none());
        assert_eq!(stored.body["sha256_prefix"], given[..8]);
        assert_eq!(stored.body["expires_at"], "2031-01-01T00:00:00Z");
        assert!(!stored.text.contains(&given));

        let generated = harness
            .post(
                "/admin/v1/organizations/acme/teams/search/keys",
                json!({"id": "generated", "disabled": true}),
            )
            .await;
        assert_eq!(generated.status, StatusCode::CREATED, "{}", generated.text);
        assert_eq!(generated.headers[header::CACHE_CONTROL], "no-store");
        let key = generated.body["key"].as_str().unwrap();
        assert!(key.starts_with("nk_") && key.len() == 67, "{key}");
        let hash = sha256(key);
        assert_eq!(generated.body["sha256_prefix"], hash[..8]);
        assert_eq!(generated.body["organization"], "acme");
        assert_eq!(generated.body["team"], "search");
        assert_eq!(generated.body["disabled"], true);
        assert!(!generated.text.contains(&hash));

        for reply in [
            harness.get("/admin/v1/keys/generated").await,
            harness
                .get("/admin/v1/organizations/acme/teams/search/keys")
                .await,
            harness
                .patch("/admin/v1/keys/generated", json!({"disabled": false}))
                .await,
        ] {
            assert_eq!(reply.status, StatusCode::OK, "{}", reply.text);
            assert!(!reply.text.contains(key), "{}", reply.text);
            assert!(!reply.text.contains(&hash), "{}", reply.text);
            assert!(!reply.text.contains(&given), "{}", reply.text);
            // Every admin response has `no-store` since Milestone 10.
            assert_eq!(reply.headers[header::CACHE_CONTROL], "no-store");
        }
        let keys = harness
            .get("/admin/v1/organizations/acme/teams/search/keys")
            .await;
        let ids: Vec<_> = keys.body["keys"]
            .as_array()
            .unwrap()
            .iter()
            .map(|key| key["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["generated", "given"]);
        let fetched = harness.get("/admin/v1/keys/generated").await;
        assert_eq!(fetched.body["disabled"], false);
        let time = |field: &str| parse_offset_date_time(fetched.body[field].as_str().unwrap());
        assert!(time("updated_at") >= time("created_at"));

        // Non-empty parents cannot be deleted.
        let refused = harness
            .delete("/admin/v1/organizations/acme/teams/search")
            .await;
        assert_error(&refused, StatusCode::CONFLICT, "conflict");
        let refused = harness.delete("/admin/v1/organizations/acme").await;
        assert_error(&refused, StatusCode::CONFLICT, "conflict");

        for path in [
            "/admin/v1/keys/generated",
            "/admin/v1/keys/given",
            "/admin/v1/organizations/acme/teams/search",
            "/admin/v1/organizations/acme/teams/billing",
            "/admin/v1/organizations/acme",
        ] {
            let deleted = harness.delete(path).await;
            assert_eq!(deleted.status, StatusCode::NO_CONTENT, "{path}");
            assert!(deleted.text.is_empty());
            assert_error(&harness.get(path).await, StatusCode::NOT_FOUND, "not_found");
            assert_error(
                &harness.delete(path).await,
                StatusCode::NOT_FOUND,
                "not_found",
            );
        }
    }
}

#[tokio::test]
async fn alias_strategies_tags_and_rules_round_trip_through_the_api() {
    for harness in Harness::all(false).await {
        let body = json!({
            "strategy": "cost",
            "deployments": [
                {"provider": "openai", "model": "gpt-a", "tags": ["eu", "premium"]},
                {"provider": "openai", "model": "gpt-b"},
            ],
            "rules": [
                {
                    "when": {
                        "organization": ["acme"],
                        "header": {"name": "x-narada-route-tier", "values": ["gold"]},
                    },
                    "require_tags": ["premium"],
                },
                {"when": {"key_id": ["k.1"]}, "require_tags": ["eu"]},
            ],
        });
        let created = harness.put("/admin/v1/models/fast", body.clone()).await;
        assert_eq!(created.status, StatusCode::CREATED, "{}", created.text);
        assert_eq!(created.body["strategy"], "cost");
        assert_eq!(
            created.body["deployments"],
            json!([
                {"provider": "openai", "model": "gpt-a", "priority": 0, "weight": 1,
                 "tags": ["eu", "premium"]},
                {"provider": "openai", "model": "gpt-b", "priority": 0, "weight": 1},
            ])
        );
        assert_eq!(created.body["rules"], body["rules"]);
        let fetched = harness.get("/admin/v1/models/fast").await;
        assert_eq!(fetched.body, created.body);
        // Resending the response body is accepted unchanged.
        let mut resent = created.body.clone();
        let resent = resent.as_object_mut().unwrap();
        resent.remove("created_at");
        resent.remove("updated_at");
        let replaced = harness
            .put("/admin/v1/models/fast", Value::Object(resent.clone()))
            .await;
        assert_eq!(replaced.status, StatusCode::OK, "{}", replaced.text);
        assert_eq!(replaced.body["rules"], body["rules"]);

        // Defaults are explicit in responses.
        let plain = harness
            .put(
                "/admin/v1/models/plain",
                json!({"deployments": [{"provider": "openai", "model": "gpt-a"}]}),
            )
            .await;
        assert_eq!(plain.body["strategy"], "priority");
        assert_eq!(plain.body["rules"], json!([]));

        let invalid = harness
            .put(
                "/admin/v1/models/fast",
                json!({
                    "deployments": [{"provider": "openai", "model": "gpt-a"}],
                    "rules": [{"when": {"header": {"name": "x-tier-sentinel", "values": ["v"]}},
                               "require_tags": ["eu"]}],
                }),
            )
            .await;
        assert_error(
            &invalid,
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_request",
        );
        assert!(
            invalid.body["error"]["message"]
                .as_str()
                .unwrap()
                .starts_with("invalid rules[0].when.header.name"),
            "{}",
            invalid.text
        );
        assert!(!invalid.text.contains("sentinel"));
    }
}

#[tokio::test]
async fn models_and_pricing_are_managed_through_the_api() {
    for harness in Harness::all(false).await {
        let deployments = json!([{"provider": "openai", "model": "gpt-a", "weight": 2}]);

        let created = harness
            .put("/admin/v1/models/fast", json!({"deployments": deployments}))
            .await;
        assert_eq!(created.status, StatusCode::CREATED, "{}", created.text);
        assert_eq!(created.body["name"], "fast");
        assert_eq!(
            created.body["deployments"],
            json!([{"provider": "openai", "model": "gpt-a", "priority": 0, "weight": 2}])
        );
        let replaced = harness
            .put(
                "/admin/v1/models/fast",
                json!({"name": "fast", "deployments": [{"provider": "openai", "model": "gpt-b"}]}),
            )
            .await;
        assert_eq!(replaced.status, StatusCode::OK, "{}", replaced.text);
        assert_eq!(replaced.body["deployments"][0]["model"], "gpt-b");
        assert_eq!(replaced.body["created_at"], created.body["created_at"]);
        harness
            .put(
                "/admin/v1/models/cheap",
                json!({"deployments": deployments}),
            )
            .await;
        let list = harness.get("/admin/v1/models").await;
        let names: Vec<_> = list.body["models"]
            .as_array()
            .unwrap()
            .iter()
            .map(|model| model["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["cheap", "fast"]);
        assert_eq!(
            harness.get("/admin/v1/models/fast").await.body,
            replaced.body
        );

        let mismatch = harness
            .put(
                "/admin/v1/models/fast",
                json!({"name": "other", "deployments": deployments}),
            )
            .await;
        assert_error(
            &mismatch,
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_request",
        );
        let disabled = harness
            .put(
                "/admin/v1/models/claude",
                json!({"deployments": [{"provider": "anthropic", "model": "claude-x"}]}),
            )
            .await;
        assert_error(&disabled, StatusCode::CONFLICT, "conflict");
        let invalid = harness
            .put(
                "/admin/v1/models/fast",
                json!({"deployments": [{"provider": "sentinel-provider", "model": "m"}]}),
            )
            .await;
        assert_error(
            &invalid,
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_request",
        );
        assert!(
            invalid.body["error"]["message"]
                .as_str()
                .unwrap()
                .starts_with("invalid deployments[0].provider"),
            "{}",
            invalid.text
        );
        assert!(!invalid.text.contains("sentinel"));
        assert_eq!(
            harness.delete("/admin/v1/models/cheap").await.status,
            StatusCode::NO_CONTENT
        );
        assert_error(
            &harness.get("/admin/v1/models/cheap").await,
            StatusCode::NOT_FOUND,
            "not_found",
        );

        // Pricing.
        let entry = json!({
            "provider": "openai", "model": "gpt-*", "effective_from": "2026-01-01T01:00:00+01:00",
            "input_per_million": "1.25", "output_per_million": "10",
        });
        let created = harness.post("/admin/v1/pricing", entry.clone()).await;
        assert_eq!(created.status, StatusCode::CREATED, "{}", created.text);
        let id = created.body["id"].as_i64().unwrap();
        assert_eq!(created.body["effective_from"], "2026-01-01T00:00:00Z");
        assert_eq!(created.body["input_per_million"], "1.25");
        assert!(created.body["cache_read_per_million"].is_string());
        assert_time(&created.body["created_at"]);
        assert_error(
            &harness.post("/admin/v1/pricing", entry.clone()).await,
            StatusCode::CONFLICT,
            "conflict",
        );
        let mut newer = entry.clone();
        newer["effective_from"] = json!("2026-06-01T00:00:00Z");
        let second = harness.post("/admin/v1/pricing", newer).await;
        let second_id = second.body["id"].as_i64().unwrap();
        assert!(second_id > id);
        let list = harness.get("/admin/v1/pricing").await;
        let ids: Vec<_> = list.body["pricing"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["id"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, [id, second_id]);

        assert_eq!(
            harness
                .delete(&format!("/admin/v1/pricing/{id}"))
                .await
                .status,
            StatusCode::NO_CONTENT
        );
        for path in [
            format!("/admin/v1/pricing/{id}"),
            "/admin/v1/pricing/not-a-number".to_owned(),
        ] {
            assert_error(
                &harness.delete(&path).await,
                StatusCode::NOT_FOUND,
                "not_found",
            );
        }
        let list = harness.get("/admin/v1/pricing").await;
        assert_eq!(list.body["pricing"].as_array().unwrap().len(), 1);
        // The deleted entry's identity can be added again.
        assert_eq!(
            harness.post("/admin/v1/pricing", entry).await.status,
            StatusCode::CREATED
        );
    }
}

#[tokio::test]
async fn errors_use_stable_codes_and_never_echo_values() {
    for harness in Harness::all(true).await {
        harness
            .post("/admin/v1/organizations", json!({"id": "acme"}))
            .await;

        // Authentication applies to every path, known or not.
        for token in [
            None,
            Some("placeholder-wrong-key-sentinel"),
            Some(GATEWAY_KEY),
        ] {
            for path in ["/admin/v1/organizations", "/admin/v1/unknown-sentinel"] {
                let reply = send(&harness.admin, Method::GET, path, token, None).await;
                assert_error(&reply, StatusCode::UNAUTHORIZED, "unauthorized");
                assert_eq!(reply.headers[header::WWW_AUTHENTICATE], "Bearer");
                assert_eq!(reply.body["error"]["type"], "authentication_error");
            }
        }
        let api_key = send_request(
            &harness.admin,
            Request::get("/admin/v1/organizations")
                .header("x-api-key", ADMIN_KEY)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_error(&api_key, StatusCode::UNAUTHORIZED, "unauthorized");

        assert_error(
            &harness.get("/admin/v1/unknown").await,
            StatusCode::NOT_FOUND,
            "not_found",
        );
        for path in [
            "/admin/v1/organizations/missing",
            "/admin/v1/organizations/missing/teams",
            "/admin/v1/organizations/acme/teams/missing",
            "/admin/v1/organizations/acme/teams/missing/keys",
            "/admin/v1/keys/missing",
            "/admin/v1/models/missing",
        ] {
            assert_error(&harness.get(path).await, StatusCode::NOT_FOUND, "not_found");
        }
        assert_error(
            &harness
                .post("/admin/v1/organizations/missing/teams", json!({"id": "t"}))
                .await,
            StatusCode::NOT_FOUND,
            "not_found",
        );
        assert_error(
            &harness
                .patch("/admin/v1/keys/missing", json!({"disabled": true}))
                .await,
            StatusCode::NOT_FOUND,
            "not_found",
        );
        let query = harness.get("/admin/v1/organizations?sentinel=1").await;
        assert_error(&query, StatusCode::BAD_REQUEST, "invalid_request");
        assert!(!query.text.contains("sentinel"));
        let wrong_method = harness.delete("/admin/v1/organizations").await;
        assert_error(
            &wrong_method,
            StatusCode::METHOD_NOT_ALLOWED,
            "method_not_allowed",
        );

        // Duplicates conflict.
        let duplicate = harness
            .post("/admin/v1/organizations", json!({"id": "acme"}))
            .await;
        assert_error(&duplicate, StatusCode::CONFLICT, "conflict");
        assert_eq!(duplicate.body["error"]["type"], "conflict_error");

        // Malformed bodies are 400; invalid fields are 422 with a path.
        for body in [
            json!({"id": "x", "unknown-sentinel": 1}),
            json!({"id": 5}),
            json!(["sentinel"]),
        ] {
            let reply = harness.post("/admin/v1/organizations", body).await;
            assert_error(&reply, StatusCode::BAD_REQUEST, "invalid_request");
            assert!(!reply.text.contains("sentinel"), "{}", reply.text);
        }
        let not_json = send_request(
            &harness.admin,
            Request::post("/admin/v1/organizations")
                .header(header::AUTHORIZATION, format!("Bearer {ADMIN_KEY}"))
                .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
                .body(Body::from("{sentinel"))
                .unwrap(),
        )
        .await;
        assert_error(&not_json, StatusCode::BAD_REQUEST, "invalid_request");
        let invalid = harness
            .post(
                "/admin/v1/organizations",
                json!({"id": "x", "limits": {"budget_usd": "1e9-sentinel"}}),
            )
            .await;
        assert_error(
            &invalid,
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_request",
        );
        assert!(
            invalid.body["error"]["message"]
                .as_str()
                .unwrap()
                .starts_with("invalid limits.budget_usd; expected "),
            "{}",
            invalid.text
        );
        assert!(!invalid.text.contains("sentinel"));
        let renamed = harness
            .patch("/admin/v1/organizations/acme", json!({"id": "other"}))
            .await;
        assert_error(
            &renamed,
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_request",
        );
        let bad_id = harness
            .post("/admin/v1/organizations", json!({"id": "Sentinel Id"}))
            .await;
        assert_error(&bad_id, StatusCode::UNPROCESSABLE_ENTITY, "invalid_request");
        assert!(!bad_id.text.contains("Sentinel"));

        // Bodies must be JSON and at most 1 MiB.
        for content_type in [None, Some("text/plain"), Some("application/jsonx")] {
            let mut request = Request::post("/admin/v1/organizations")
                .header(header::AUTHORIZATION, format!("Bearer {ADMIN_KEY}"));
            if let Some(content_type) = content_type {
                request = request.header(header::CONTENT_TYPE, content_type);
            }
            let reply = send_request(
                &harness.admin,
                request.body(Body::from(r#"{"id":"x"}"#)).unwrap(),
            )
            .await;
            assert_error(
                &reply,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "unsupported_media_type",
            );
        }
        let large = format!(r#"{{"id":"x","models":["{}"]}}"#, "m".repeat(1 << 20));
        for declared in [true, false] {
            let mut request = Request::post("/admin/v1/organizations")
                .header(header::AUTHORIZATION, format!("Bearer {ADMIN_KEY}"))
                .header(header::CONTENT_TYPE, "application/json");
            let body = if declared {
                request = request.header(header::CONTENT_LENGTH, large.len());
                Body::from(large.clone())
            } else {
                Body::new(Undeclared(Some(axum::body::Bytes::from(large.clone()))))
            };
            let reply = send_request(&harness.admin, request.body(body).unwrap()).await;
            assert_error(&reply, StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large");
        }
        // Nothing invalid was stored.
        let list = harness.get("/admin/v1/organizations").await;
        assert_eq!(list.body["organizations"].as_array().unwrap().len(), 1);
    }
}

/// A body of one chunk whose length is not declared.
struct Undeclared(Option<axum::body::Bytes>);

impl axum::body::HttpBody for Undeclared {
    type Data = axum::body::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        std::task::Poll::Ready(
            self.0
                .take()
                .map(|chunk| Ok(hyper::body::Frame::data(chunk))),
        )
    }
}

/// A body that never sends anything.
struct Stalled;

impl axum::body::HttpBody for Stalled {
    type Data = axum::body::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        std::task::Poll::Pending
    }
}

#[tokio::test]
async fn a_body_not_sent_in_time_is_a_408() {
    let harness = Harness::new().await;
    let request = Request::post("/admin/v1/organizations")
        .header(header::AUTHORIZATION, format!("Bearer {ADMIN_KEY}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::new(Stalled))
        .unwrap();
    let request = crate::server::with_body_timeout(request, Duration::from_millis(50));
    let reply = send_request(&harness.admin, request).await;
    assert_error(&reply, StatusCode::REQUEST_TIMEOUT, "request_timeout");
}

#[tokio::test]
async fn usage_is_aggregated_and_audit_events_page_newest_first() {
    for harness in Harness::all(true).await {
        // Two requests of acme/search in this month; one of globex last year.
        let now = SystemTime::now();
        let now_ms = u64::try_from(now.duration_since(UNIX_EPOCH).unwrap().as_millis()).unwrap();
        let mut first = crate::storage::usage::tests::event(1, 1, now_ms - 1);
        first.cost = Some(1_500_000_000_000);
        let mut retried = crate::storage::usage::tests::event(1, 2, now_ms - 1);
        retried.cost = None;
        let mut second = crate::storage::usage::tests::event(2, 1, now_ms - 1);
        second.cost = Some(250_000_000_000);
        let mut old = crate::storage::usage::tests::event(3, 1, now_ms - 400 * 86_400_000);
        old.organization = Some(Arc::from("globex"));
        harness
            .storage
            .insert_usage(&[first, retried, second, old])
            .await
            .unwrap();

        let usage = harness.get("/admin/v1/usage").await;
        assert_eq!(usage.status, StatusCode::OK, "{}", usage.text);
        assert_eq!(usage.body["group_by"], "organization");
        assert_time(&usage.body["from"]);
        assert_time(&usage.body["to"]);
        assert_eq!(
            usage.body["rows"],
            json!([{
                "organization": "acme", "requests": 2, "attempts": 3,
                "input_tokens": 3, "output_tokens": 6, "cache_read_tokens": 9,
                "cache_write_tokens": 12, "cost_usd": "1.75", "unpriced_attempts": 1,
            }])
        );
        assert_eq!(usage.body["truncated"], false);

        let from = super::super::json::time(now - Duration::from_secs(500 * 86_400));
        let to = super::super::json::time(now - Duration::from_secs(200 * 86_400));
        let usage = harness
            .get(&format!(
                "/admin/v1/usage?from={from}&to={to}&group_by=team&organization=globex"
            ))
            .await;
        assert_eq!(usage.status, StatusCode::OK, "{}", usage.text);
        assert_eq!(usage.body["rows"][0]["organization"], "globex");
        assert_eq!(usage.body["rows"][0]["team"], "search");
        assert_eq!(usage.body["rows"].as_array().unwrap().len(), 1);
        for group_by in ["key", "provider", "model", "day"] {
            let usage = harness
                .get(&format!("/admin/v1/usage?group_by={group_by}&key_id=k1"))
                .await;
            assert_eq!(usage.status, StatusCode::OK, "{group_by}");
            assert_eq!(usage.body["group_by"], group_by);
            assert_eq!(
                usage.body["rows"].as_array().unwrap().len(),
                1,
                "{group_by}"
            );
        }
        for query in [
            "group_by=sentinel",
            "unknown=1",
            "from=sentinel",
            "from=2020-01-01T00:00:00Z&to=2021-06-01T00:00:00Z",
        ] {
            let reply = harness.get(&format!("/admin/v1/usage?{query}")).await;
            assert_error(&reply, StatusCode::BAD_REQUEST, "invalid_request");
            assert!(!reply.text.contains("sentinel"));
        }

        // Audit events, newest first.
        for id in ["a", "b", "c"] {
            harness
                .post("/admin/v1/organizations", json!({"id": id}))
                .await;
        }
        harness
            .patch(
                "/admin/v1/organizations/a",
                json!({"models": ["m"], "limits": null}),
            )
            .await;
        let page = harness.get("/admin/v1/audit?limit=2").await;
        assert_eq!(page.status, StatusCode::OK, "{}", page.text);
        let events = page.body["events"].as_array().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["action"], "organization.update");
        assert_eq!(events[0]["actor"], ADMIN_ID);
        assert_eq!(
            events[0]["target"],
            json!({"type": "organization", "id": "a"})
        );
        assert_eq!(events[0]["fields"], json!(["models", "limits"]));
        assert_time(&events[0]["timestamp"]);
        assert_eq!(events[1]["target"]["id"], "c");
        let before = page.body["next_before"].as_i64().unwrap();
        let rest = harness
            .get(&format!("/admin/v1/audit?limit=2&before={before}"))
            .await;
        let targets: Vec<_> = rest.body["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| event["target"]["id"].as_str().unwrap())
            .collect();
        assert_eq!(targets, ["b", "a"]);
        let last = harness
            .get(&format!(
                "/admin/v1/audit?before={}",
                rest.body["next_before"].as_i64().unwrap()
            ))
            .await;
        assert_eq!(last.body["events"], json!([]));
        assert_eq!(last.body["next_before"], Value::Null);
        for query in ["limit=0", "limit=501", "before=x", "other=1"] {
            assert_error(
                &harness.get(&format!("/admin/v1/audit?{query}")).await,
                StatusCode::BAD_REQUEST,
                "invalid_request",
            );
        }
    }
}

#[tokio::test]
async fn keys_with_an_admin_key_hash_are_refused_as_an_ordinary_conflict() {
    for harness in Harness::all(true).await {
        harness.tenant(json!({"id": "first"})).await;
        let taken = sha256(ADMIN_KEY);
        let refused = harness
            .post(
                "/admin/v1/organizations/acme/teams/search/keys",
                json!({"id": "admin-twin", "sha256": taken}),
            )
            .await;
        assert_error(&refused, StatusCode::CONFLICT, "conflict");
        let first_hash = {
            let key = harness
                .post(
                    "/admin/v1/organizations/acme/teams/search/keys",
                    json!({"id": "given", "sha256": sha256("placeholder-given-0001")}),
                )
                .await;
            assert_eq!(key.status, StatusCode::CREATED);
            sha256("placeholder-given-0001")
        };
        let duplicate = harness
            .post(
                "/admin/v1/organizations/acme/teams/search/keys",
                json!({"id": "twin", "sha256": first_hash}),
            )
            .await;
        // Both refusals read the same, so neither reveals an admin key.
        assert_eq!(refused.body, duplicate.body);
        assert!(!refused.text.contains("admin"));
        assert_error(
            &harness.get("/admin/v1/keys/admin-twin").await,
            StatusCode::NOT_FOUND,
            "not_found",
        );
    }
}

#[tokio::test]
async fn admin_and_gateway_keys_are_never_interchangeable() {
    let mut harness = Harness::new().await;
    let virtual_key = harness.tenant(json!({"id": "k"})).await;

    // Gateway keys, static or virtual, never reach the admin API.
    for token in [GATEWAY_KEY, virtual_key.as_str()] {
        let reply = send(
            &harness.admin,
            Method::GET,
            "/admin/v1/organizations",
            Some(token),
            None,
        )
        .await;
        assert_error(&reply, StatusCode::UNAUTHORIZED, "unauthorized");
    }
    // The admin key never authenticates inference.
    let reply = harness.chat(ADMIN_KEY, "gpt-test").await;
    assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
    assert!(harness.upstream.seen().is_empty());
    // Both gateway keys do.
    for token in [GATEWAY_KEY, virtual_key.as_str()] {
        assert_eq!(harness.chat(token, "gpt-test").await.status, StatusCode::OK);
    }
}

#[tokio::test]
async fn failed_storage_commits_swap_nothing() {
    let harness = Harness::new().await;
    // A row added behind the service's back makes the insert conflict in
    // storage after validation passed.
    harness
        .storage
        .apply(
            vec![crate::storage::catalog::Change::InsertOrganization {
                id: "ghost".to_owned(),
                spec: r#"{"id":"ghost"}"#.to_owned(),
            }],
            crate::storage::audit::AuditRecord {
                timestamp_ms: 1,
                actor: "test".to_owned(),
                action: "organization.create".to_owned(),
                target_type: "organization".to_owned(),
                target_id: Some("ghost".to_owned()),
                fields: Vec::new(),
            },
            None,
        )
        .await
        .unwrap();
    let before = harness.control.view();
    let reply = harness
        .post(
            "/admin/v1/organizations",
            json!({"id": "ghost", "limits": {"requests_per_minute": 1}}),
        )
        .await;
    assert_error(&reply, StatusCode::CONFLICT, "conflict");
    let after = harness.control.view();
    assert!(Arc::ptr_eq(&before, &after));
    assert!(after.catalog().organization("ghost").is_none());
}

#[test]
fn secrets_stay_out_of_responses_logs_and_audit_rows() {
    if !is_isolated_child("admin::tests::api::secrets_stay_out_of_responses_logs_and_audit_rows") {
        return;
    }
    let log = LogBuffer::default();
    // Changes run in their own tasks; this child process runs only this test.
    tracing::dispatcher::set_global_default(log.subscriber()).unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (key, given, audit) = runtime.block_on(async {
        let harness = Harness::new().await;
        let key = harness.tenant(json!({"id": "generated"})).await;
        let given = sha256("placeholder-given-key-0002");
        harness
            .post(
                "/admin/v1/organizations/acme/teams/search/keys",
                json!({"id": "given", "sha256": given}),
            )
            .await;
        harness
            .patch("/admin/v1/keys/given", json!({"disabled": true}))
            .await;
        assert_eq!(harness.chat(&key, "gpt-test").await.status, StatusCode::OK);
        send(
            &harness.admin,
            Method::GET,
            "/admin/v1/organizations/acme?query-sentinel",
            Some("placeholder-wrong-key-sentinel"),
            None,
        )
        .await;
        harness.delete("/admin/v1/keys/given").await;
        let audit = harness.get("/admin/v1/audit?limit=500").await.text;
        (key, given, audit)
    });
    let text = log.text();
    let events: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let completed: Vec<_> = events
        .iter()
        .map(|event| &event["fields"])
        .filter(|fields| {
            fields["message"] == "HTTP request completed" && fields["listener"] == "admin"
        })
        .collect();
    assert!(completed.len() >= 7, "{text}");
    assert!(
        completed
            .iter()
            .any(|fields| fields["route"]
                == "/admin/v1/organizations/{organization}/teams/{team}/keys"),
        "{text}"
    );
    // Inference logs keep their Milestone 8 fields.
    assert!(
        events.iter().any(
            |event| event["fields"]["message"] == "HTTP request completed"
                && event["fields"].get("listener").is_none()
        ),
        "{text}"
    );
    let changes: Vec<_> = events
        .iter()
        .map(|event| &event["fields"])
        .filter(|fields| fields["message"] == "Admin change")
        .collect();
    assert_eq!(changes.len(), 6, "{text}");
    assert_eq!(changes[0]["actor"], ADMIN_ID);
    assert_eq!(changes[0]["action"], "organization.create");
    assert_eq!(changes[0]["target"], "organization/acme");
    assert!(
        events
            .iter()
            .any(|event| event["fields"]["message"] == "Admin request denied"),
        "{text}"
    );

    let hash = sha256(&key);
    for secret in [
        key.as_str(),
        hash.as_str(),
        given.as_str(),
        ADMIN_KEY,
        &sha256(ADMIN_KEY),
        "sentinel",
    ] {
        assert!(!text.contains(secret), "{secret} in {text}");
        assert!(!audit.contains(secret), "{secret} in {audit}");
    }
}

/// Replaces every timestamp-like string value (and the generated key) with
/// a placeholder, so that responses from two runs compare equal.
fn normalized(mut value: Value) -> Value {
    fn walk(value: &mut Value) {
        match value {
            Value::Object(object) => {
                for (name, field) in object.iter_mut() {
                    if matches!(
                        name.as_str(),
                        "created_at" | "updated_at" | "timestamp" | "key" | "from" | "to"
                    ) && field.is_string()
                    {
                        *field = Value::String("<varies>".to_owned());
                    } else {
                        walk(field);
                    }
                }
            }
            Value::Array(items) => items.iter_mut().for_each(walk),
            _ => {}
        }
    }
    walk(&mut value);
    value
}

/// The same sequence of operations, with every response recorded.
async fn transcript(harness: &mut Harness) -> Vec<(u16, Value)> {
    let mut replies = Vec::new();
    let steps: Vec<(Method, &str, Option<Value>)> = vec![
        (
            Method::POST,
            "/admin/v1/organizations",
            Some(json!({"id": "globex"})),
        ),
        (
            Method::POST,
            "/admin/v1/organizations",
            Some(json!({"id": "acme", "models": ["fast"], "limits": {"budget_usd": "5"}})),
        ),
        (
            Method::POST,
            "/admin/v1/organizations",
            Some(json!({"id": "acme"})),
        ),
        (
            Method::POST,
            "/admin/v1/organizations/acme/teams",
            Some(json!({"id": "search_2"})),
        ),
        (
            Method::POST,
            "/admin/v1/organizations/acme/teams",
            Some(json!({"id": "search-1"})),
        ),
        (
            Method::POST,
            "/admin/v1/organizations/acme/teams/search-1/keys",
            Some(json!({"id": "k1", "sha256": sha256("placeholder-identical-0001")})),
        ),
        (
            Method::POST,
            "/admin/v1/organizations/acme/teams/search-1/keys",
            Some(json!({"id": "k2", "sha256": sha256("placeholder-identical-0001")})),
        ),
        (
            Method::PATCH,
            "/admin/v1/keys/k1",
            Some(json!({"disabled": true, "limits": {"requests_per_minute": 5}})),
        ),
        (
            Method::PUT,
            "/admin/v1/models/fast",
            Some(json!({"deployments": [{"provider": "openai", "model": "gpt-test"}]})),
        ),
        (
            Method::POST,
            "/admin/v1/pricing",
            Some(json!({
                "provider": "openai", "model": "gpt-*",
                "effective_from": "2020-01-01T00:00:00Z",
                "input_per_million": "1.25", "output_per_million": "10",
            })),
        ),
        (
            Method::POST,
            "/admin/v1/pricing",
            Some(json!({
                "provider": "openai", "model": "gpt-*",
                "effective_from": "2020-01-01T00:00:00Z",
                "input_per_million": "1", "output_per_million": "1",
            })),
        ),
        (Method::DELETE, "/admin/v1/organizations/acme", None),
        (Method::DELETE, "/admin/v1/pricing/1", None),
        (Method::DELETE, "/admin/v1/keys/missing", None),
        (Method::GET, "/admin/v1/organizations", None),
        (Method::GET, "/admin/v1/organizations/acme/teams", None),
        (
            Method::GET,
            "/admin/v1/organizations/acme/teams/search-1/keys",
            None,
        ),
        (Method::GET, "/admin/v1/models", None),
        (Method::GET, "/admin/v1/pricing", None),
    ];
    for (method, path, body) in steps {
        let reply = harness.admin(method, path, body).await;
        replies.push((reply.status.as_u16(), normalized(reply.body)));
    }
    // Usage from inference, aggregated every way.
    harness
        .post(
            "/admin/v1/pricing",
            json!({
                "provider": "openai", "model": "gpt-test",
                "effective_from": "2020-01-01T00:00:00Z",
                "input_per_million": "0.5", "output_per_million": "2",
            }),
        )
        .await;
    for _ in 0..3 {
        harness.chat(GATEWAY_KEY, "gpt-test").await;
    }
    harness.flush().await;
    for group_by in ["organization", "team", "key", "provider", "model", "day"] {
        let reply = harness
            .get(&format!("/admin/v1/usage?group_by={group_by}"))
            .await;
        replies.push((reply.status.as_u16(), normalized(reply.body)));
    }
    for path in [
        "/admin/v1/audit?limit=3",
        "/admin/v1/audit?limit=3&before=4",
    ] {
        let reply = harness.get(path).await;
        replies.push((reply.status.as_u16(), normalized(reply.body)));
    }
    replies
}

#[tokio::test]
async fn both_backends_answer_identical_operations_identically() {
    let mut transcripts = Vec::new();
    for mut harness in Harness::all(true).await {
        transcripts.push(transcript(&mut harness).await);
    }
    if crate::storage::testing::postgres_url().is_some() {
        assert_eq!(transcripts.len(), 2);
    }
    let Some((sqlite, others)) = transcripts.split_first() else {
        return;
    };
    // The usage rows are not empty, so sums and groups are compared too.
    assert!(
        sqlite
            .iter()
            .any(|(_, body)| body["rows"].as_array().is_some_and(|rows| !rows.is_empty()))
    );
    assert!(sqlite.iter().any(|(status, _)| *status == 409));
    for other in others {
        for (index, (expected, found)) in sqlite.iter().zip(other).enumerate() {
            assert_eq!(expected, found, "response {index}");
        }
        assert_eq!(sqlite.len(), other.len());
    }
}

#[tokio::test]
async fn management_endpoints_answer_503_while_the_database_is_unavailable() {
    for harness in Harness::all(true).await {
        let Some(postgres) = harness.storage.postgres() else {
            continue;
        };
        let key = harness.tenant(json!({"id": "k"})).await;
        postgres.pool().close();
        for reply in [
            harness.get("/admin/v1/audit").await,
            harness.get("/admin/v1/usage").await,
            harness
                .post("/admin/v1/organizations", json!({"id": "beta"}))
                .await,
        ] {
            assert_error(
                &reply,
                StatusCode::SERVICE_UNAVAILABLE,
                "storage_unavailable",
            );
            assert!(!reply.text.contains("narada-test"), "{}", reply.text);
        }
        // The catalog is still served from the snapshot, and inference
        // without limits is unaffected.
        let organizations = harness.get("/admin/v1/organizations").await;
        assert_eq!(organizations.status, StatusCode::OK);
        assert_eq!(harness.chat(&key, "gpt-test").await.status, StatusCode::OK);
    }
}

#[tokio::test]
async fn read_only_admin_keys_can_read_everything_and_mutate_nothing() {
    for harness in Harness::all(true).await {
        harness.tenant(json!({"id": "k1"})).await;
        let audit_before = harness.get("/admin/v1/audit").await.body["events"]
            .as_array()
            .unwrap()
            .len();

        let admin_status = harness.get("/admin/v1/status").await;
        assert_eq!(admin_status.body["role"], "admin");

        // Read-only key succeeds on every read endpoint.
        for path in [
            "/admin/v1/status",
            "/metrics",
            "/admin/v1/organizations",
            "/admin/v1/organizations/acme",
            "/admin/v1/organizations/acme/teams",
            "/admin/v1/organizations/acme/teams/search/keys",
            "/admin/v1/keys/k1",
            "/admin/v1/models",
            "/admin/v1/pricing",
            "/admin/v1/usage",
            "/admin/v1/audit",
        ] {
            let reply = send(&harness.admin, Method::GET, path, Some(READ_ONLY_KEY), None).await;
            assert_eq!(reply.status, StatusCode::OK, "GET {path}: {}", reply.text);
            if path == "/admin/v1/status" {
                assert_eq!(reply.body["role"], "read_only");
            }
        }

        // Every mutating method is rejected with 403 permission_denied.
        for (method, path, body) in [
            (
                Method::POST,
                "/admin/v1/organizations",
                Some(json!({"id": "blocked"})),
            ),
            (
                Method::PATCH,
                "/admin/v1/keys/k1",
                Some(json!({"disabled": true})),
            ),
            (
                Method::PUT,
                "/admin/v1/models/blocked",
                Some(json!({"deployments": [{"provider": "openai", "model": "gpt-test"}]})),
            ),
            (
                Method::POST,
                "/admin/v1/pricing",
                Some(json!({
                    "provider": "openai",
                    "model": "gpt-*",
                    "effective_from": "2026-01-01T00:00:00Z",
                    "input_per_million": "1",
                    "output_per_million": "1"
                })),
            ),
            (Method::DELETE, "/admin/v1/keys/k1", None),
        ] {
            let reply = send(
                &harness.admin,
                method.clone(),
                path,
                Some(READ_ONLY_KEY),
                body,
            )
            .await;
            assert_error(&reply, StatusCode::FORBIDDEN, "permission_denied");
            assert_eq!(reply.body["error"]["type"], "permission_error");
        }

        // Neither catalog nor audit log changed.
        assert_eq!(
            harness.get("/admin/v1/audit").await.body["events"]
                .as_array()
                .unwrap()
                .len(),
            audit_before
        );
        assert_eq!(
            harness.get("/admin/v1/keys/k1").await.status,
            StatusCode::OK
        );
        assert_eq!(
            harness.get("/admin/v1/keys/k1").await.body["disabled"],
            false
        );
    }
}
