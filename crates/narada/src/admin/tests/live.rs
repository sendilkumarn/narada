//! Management changes take effect on the next inference request without a
//! restart, keep unrelated breaker and limit state, and stored spend
//! survives a restart.

use super::*;

#[tokio::test]
async fn new_disabled_and_deleted_keys_take_effect_on_the_next_request() {
    for mut harness in Harness::all(true).await {
        // Unknown before it is created.
        assert_eq!(
            harness.chat("nk_placeholder", "gpt-test").await.status,
            StatusCode::UNAUTHORIZED
        );
        let key = harness.tenant(json!({"id": "search-prod"})).await;
        assert_eq!(harness.chat(&key, "gpt-test").await.status, StatusCode::OK);

        harness
            .patch("/admin/v1/keys/search-prod", json!({"disabled": true}))
            .await;
        assert_eq!(
            harness.chat(&key, "gpt-test").await.status,
            StatusCode::UNAUTHORIZED
        );
        harness
            .patch(
                "/admin/v1/keys/search-prod",
                json!({"disabled": false, "expires_at": "2020-01-01T00:00:00Z"}),
            )
            .await;
        assert_eq!(
            harness.chat(&key, "gpt-test").await.status,
            StatusCode::UNAUTHORIZED
        );
        harness
            .patch("/admin/v1/keys/search-prod", json!({"expires_at": null}))
            .await;
        assert_eq!(harness.chat(&key, "gpt-test").await.status, StatusCode::OK);

        assert_eq!(
            harness.delete("/admin/v1/keys/search-prod").await.status,
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            harness.chat(&key, "gpt-test").await.status,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(harness.upstream.seen(), ["gpt-test", "gpt-test"]);
    }
}

#[tokio::test]
async fn allowlists_added_while_serving_apply_to_unbuffered_routes() {
    let mut harness = Harness::new().await;
    let key = harness.tenant(json!({"id": "k"})).await;
    let messages = |model: &str| json!({"model": model, "max_tokens": 1, "messages": [{"role": "user", "content": "hi"}]});
    let reply = send(
        &harness.gateway,
        Method::POST,
        "/v1/messages",
        Some(&key),
        Some(messages("claude-other")),
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.text);

    // The Messages route forwarded unbuffered; now the team restricts models.
    harness
        .patch(
            "/admin/v1/organizations/acme/teams/search",
            json!({"models": ["claude-allowed"]}),
        )
        .await;
    let denied = send(
        &harness.gateway,
        Method::POST,
        "/v1/messages",
        Some(&key),
        Some(messages("claude-other")),
    )
    .await;
    assert_eq!(denied.status, StatusCode::FORBIDDEN, "{}", denied.text);
    let allowed = send(
        &harness.gateway,
        Method::POST,
        "/v1/messages",
        Some(&key),
        Some(messages("claude-allowed")),
    )
    .await;
    assert_eq!(allowed.status, StatusCode::OK, "{}", allowed.text);
    assert_eq!(harness.upstream.seen(), ["claude-other", "claude-allowed"]);
}

#[tokio::test]
async fn changed_limits_apply_and_unrelated_changes_keep_limit_state() {
    for harness in Harness::all(true).await {
        let key = harness
            .tenant(json!({"id": "k", "limits": {"requests_per_minute": 1}}))
            .await;
        assert_eq!(harness.chat(&key, "gpt-test").await.status, StatusCode::OK);
        let limited = harness.chat(&key, "gpt-test").await;
        assert_eq!(limited.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(limited.code(), "rate_limited");

        // Unrelated changes keep the key's empty bucket.
        harness
            .post("/admin/v1/organizations", json!({"id": "globex"}))
            .await;
        harness
            .patch("/admin/v1/organizations/acme", json!({"models": ["gpt-*"]}))
            .await;
        assert_eq!(harness.chat(&key, "gpt-test").await.code(), "rate_limited");

        // A changed limit starts with a full bucket.
        harness
            .patch(
                "/admin/v1/keys/k",
                json!({"limits": {"requests_per_minute": 2}}),
            )
            .await;
        assert_eq!(harness.chat(&key, "gpt-test").await.status, StatusCode::OK);
        assert_eq!(harness.chat(&key, "gpt-test").await.status, StatusCode::OK);
        assert_eq!(harness.chat(&key, "gpt-test").await.code(), "rate_limited");

        // Limits added at another level apply at once.
        harness
            .patch("/admin/v1/keys/k", json!({"limits": null}))
            .await;
        harness
            .patch(
                "/admin/v1/organizations/acme",
                json!({"limits": {"token_quota": 1, "token_quota_period": "daily"}}),
            )
            .await;
        assert_eq!(
            harness.chat(&key, "gpt-test").await.code(),
            "quota_exceeded"
        );
    }
}

#[tokio::test]
async fn alias_changes_route_the_next_request() {
    let mut harness = Harness::new().await;
    // Without an alias, the model goes to OpenAI as sent.
    assert_eq!(
        harness.chat(GATEWAY_KEY, "fast").await.status,
        StatusCode::OK
    );
    harness
        .put(
            "/admin/v1/models/fast",
            json!({"deployments": [{"provider": "openai", "model": "model-a"}]}),
        )
        .await;
    assert_eq!(
        harness.chat(GATEWAY_KEY, "fast").await.status,
        StatusCode::OK
    );
    harness
        .put(
            "/admin/v1/models/fast",
            json!({"deployments": [{"provider": "openai", "model": "model-b"}]}),
        )
        .await;
    assert_eq!(
        harness.chat(GATEWAY_KEY, "fast").await.status,
        StatusCode::OK
    );
    harness.delete("/admin/v1/models/fast").await;
    assert_eq!(
        harness.chat(GATEWAY_KEY, "fast").await.status,
        StatusCode::OK
    );
    assert_eq!(
        harness.upstream.seen(),
        ["fast", "model-a", "model-b", "fast"]
    );
}

#[tokio::test]
async fn breaker_state_survives_unrelated_changes() {
    let mut harness = Harness::new().await;
    harness
        .put(
            "/admin/v1/models/fast",
            json!({"deployments": [
                {"provider": "openai", "model": "down-primary", "priority": 0},
                {"provider": "openai", "model": "backup", "priority": 1},
            ]}),
        )
        .await;
    // The primary fails once and its breaker (threshold 1) opens.
    assert_eq!(
        harness.chat(GATEWAY_KEY, "fast").await.status,
        StatusCode::OK
    );
    assert_eq!(harness.upstream.seen(), ["down-primary", "backup"]);

    // Unrelated changes, including another alias, keep the open breaker.
    harness
        .post("/admin/v1/organizations", json!({"id": "acme"}))
        .await;
    harness
        .put(
            "/admin/v1/models/other",
            json!({"deployments": [{"provider": "openai", "model": "other-model"}]}),
        )
        .await;
    assert_eq!(
        harness.chat(GATEWAY_KEY, "fast").await.status,
        StatusCode::OK
    );
    assert_eq!(harness.upstream.seen(), ["backup"]);

    // A deployment that leaves every alias starts closed when it returns.
    harness
        .put(
            "/admin/v1/models/fast",
            json!({"deployments": [{"provider": "openai", "model": "backup"}]}),
        )
        .await;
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
        harness.chat(GATEWAY_KEY, "fast").await.status,
        StatusCode::OK
    );
    assert_eq!(harness.upstream.seen(), ["down-primary", "backup"]);
}

#[tokio::test]
async fn budgets_survive_a_restart() {
    for harness in Harness::all(true).await {
        // Output costs 1 USD per token; each response has 5 output tokens.
        let priced = harness
            .post(
                "/admin/v1/pricing",
                json!({
                    "provider": "openai", "model": "gpt-test*",
                    "effective_from": "2020-01-01T00:00:00Z",
                    "input_per_million": "0", "output_per_million": "1000000",
                }),
            )
            .await;
        assert_eq!(priced.status, StatusCode::CREATED, "{}", priced.text);
        let key = harness
            .tenant(json!({"id": "k", "limits": {"budget_usd": "5.5", "budget_period": "monthly"}}))
            .await;
        // The estimate (1 output token, 1 USD) fits; the request spends 5 USD,
        // after which the next estimate no longer fits.
        assert_eq!(harness.chat(&key, "gpt-test").await.status, StatusCode::OK);
        let limited = harness.chat(&key, "gpt-test").await;
        assert_eq!(limited.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(limited.code(), "budget_exceeded");

        // After a restart, spend is rebuilt from stored usage.
        let mut harness = harness.restart().await;
        let limited = harness.chat(&key, "gpt-test").await;
        assert_eq!(
            limited.status,
            StatusCode::TOO_MANY_REQUESTS,
            "{}",
            limited.text
        );
        assert_eq!(limited.code(), "budget_exceeded");
        assert_eq!(harness.upstream.seen(), ["gpt-test"]);

        // Raising the budget reseeds the changed scope from storage: with 5 USD
        // spent, one more request fits a 10.5 USD budget.
        harness
            .patch(
                "/admin/v1/keys/k",
                json!({"limits": {"budget_usd": "10.5", "budget_period": "monthly"}}),
            )
            .await;
        assert_eq!(harness.chat(&key, "gpt-test").await.status, StatusCode::OK);
        assert_eq!(
            harness.chat(&key, "gpt-test").await.code(),
            "budget_exceeded"
        );

        // The usage endpoint reports the stored spend exactly.
        harness.flush().await;
        let usage = harness.get("/admin/v1/usage?group_by=key").await;
        assert_eq!(usage.body["rows"][0]["key_id"], "k");
        assert_eq!(usage.body["rows"][0]["cost_usd"], "10.0");
        assert_eq!(usage.body["rows"][0]["output_tokens"], 10);
    }
}
