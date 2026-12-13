//! Admission, rejection, and reconciliation of limits on the inference
//! routes (Milestone 8).

use std::time::UNIX_EPOCH;

use super::*;
use crate::{
    access::{
        keys::{VirtualKey, digest},
        policy::{Policy, Rules},
    },
    limits::{Limits, Period, Scope},
    metering::pricing::{Price, PriceEntry},
    routing::{
        plan::{AliasSpec, DeploymentSpec},
        rules::Rule,
        strategy::Strategy,
    },
};

const KEY_A: &str = "placeholder-virtual-key-a";
const KEY_B: &str = "placeholder-virtual-key-b";
const KEY_C: &str = "placeholder-virtual-key-c";
const KEY_D: &str = "placeholder-virtual-key-d";
const PROMPT: &str = "prompt-sentinel";
const OPENAI_MODEL: &str = "gpt-test";
const ANTHROPIC_MODEL: &str = "claude-test";
const ALIAS: &str = "fast";
/// The output token estimate of requests without a limit of their own.
const DEFAULT_OUTPUT: u64 = 100;

/// Keys `key-a` and `key-b` in acme/search, `key-c` in acme/billing, and
/// `key-d` in globex/ops.
fn tenancy() -> Vec<VirtualKey> {
    [
        ("key-a", "acme", "search", KEY_A),
        ("key-b", "acme", "search", KEY_B),
        ("key-c", "acme", "billing", KEY_C),
        ("key-d", "globex", "ops", KEY_D),
    ]
    .into_iter()
    .map(|(id, organization, team, token)| VirtualKey {
        id: id.to_owned(),
        organization: organization.to_owned(),
        team: team.to_owned(),
        digest: digest(token.as_bytes()),
        expires_at: None,
        disabled: false,
        policy: Policy::new((0..3).map(|_| Rules::default()).collect()),
    })
    .collect()
}

fn key(id: &str) -> Scope {
    Scope::Key(Arc::from(id))
}

fn team(organization: &str, team: &str) -> Scope {
    Scope::Team {
        organization: Arc::from(organization),
        team: Arc::from(team),
    }
}

fn organization(id: &str) -> Scope {
    Scope::Organization(Arc::from(id))
}

fn requests_per_minute(limit: u32) -> Limits {
    Limits {
        requests_per_minute: Some(limit),
        ..Limits::default()
    }
}

fn token_quota(limit: u64, period: Period) -> Limits {
    Limits {
        token_quota: Some((limit, period)),
        ..Limits::default()
    }
}

fn price(provider: Provider, pattern: &str, input: u64, output: u64) -> PriceEntry {
    PriceEntry {
        provider,
        pattern: pattern.to_owned(),
        effective_from: UNIX_EPOCH,
        price: Price {
            input,
            output,
            cache_read: 0,
            cache_write: 0,
        },
    }
}

/// A gateway whose providers share one mock upstream. `probe` shares the
/// upstream's socket to check, without waiting, that nothing connected.
struct Gateway {
    router: Router,
    upstream: TcpListener,
    probe: std::net::TcpListener,
    metrics: Arc<Metrics>,
}

impl Gateway {
    fn new(limits: Vec<(Scope, Limits)>) -> Self {
        Self::with_aliases(limits, &[])
    }

    fn with_aliases(limits: Vec<(Scope, Limits)>, deployments: &[&str]) -> Self {
        Self::with_limiter(Limiter::new(limits), deployments)
    }

    fn with_limiter(limiter: Limiter, deployments: &[&str]) -> Self {
        let alias = (!deployments.is_empty()).then(|| {
            let deployments: Vec<DeploymentSpec> = deployments
                .iter()
                .enumerate()
                .map(|(priority, model)| DeploymentSpec {
                    provider: Provider::OpenAi,
                    model: (*model).to_owned(),
                    priority: u8::try_from(priority).unwrap(),
                    weight: 1,
                    tags: Vec::new(),
                })
                .collect();
            AliasSpec::from(deployments)
        });
        Self::build(limiter, alias)
    }

    fn with_alias(limits: Vec<(Scope, Limits)>, alias: Option<AliasSpec>) -> Self {
        Self::build(Limiter::new(limits), alias)
    }

    fn build(limiter: Limiter, alias: Option<AliasSpec>) -> Self {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        probe.set_nonblocking(true).unwrap();
        let address = probe.local_addr().unwrap();
        let upstream = TcpListener::from_std(probe.try_clone().unwrap()).unwrap();
        let aliases: Vec<_> = alias
            .into_iter()
            .map(|alias| (ALIAS.to_owned(), alias))
            .collect();
        let meter = Arc::new(Meter {
            prices: Arc::new(PriceTable::new(vec![
                price(Provider::OpenAi, "gpt-test*", 1_000_000, 2_000_000),
                price(Provider::Anthropic, "claude-test*", 3_000_000, 15_000_000),
            ])),
            sink: UsageSink::log_only(),
            metrics: Arc::default(),
        });
        let metrics = Arc::clone(&meter.metrics);
        let inference = Inference::new(
            GatewayKeys::new([GATEWAY_KEY]),
            KeyStore::new(tenancy()),
            upstreams(
                &[(Provider::OpenAi, address), (Provider::Anthropic, address)],
                DEADLINE,
            ),
            123,
            AliasTable::new(
                aliases,
                BreakerSettings {
                    failure_threshold: 5,
                    cooldown: Duration::from_secs(30),
                },
            ),
            3,
            meter,
        )
        .with_limits(Arc::new(limiter), u32::try_from(DEFAULT_OUTPUT).unwrap());
        Self {
            router: routes::router(Readiness::default(), 1 << 16, Some(inference), &metrics),
            upstream,
            probe,
            metrics,
        }
    }

    fn assert_not_contacted(&self) {
        assert_eq!(
            self.probe.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    /// Sends `request` while the mock answers it with `status` and `content`.
    async fn served(&self, request: Request, status: u16, content: &str) -> (StatusCode, Bytes) {
        timeout(DEADLINE, async {
            let (response, ()) = tokio::join!(
                self.router.clone().oneshot(request),
                answer(&self.upstream, status, content),
            );
            let response = response.unwrap();
            let status = response.status();
            (
                status,
                to_bytes(response.into_body(), 1 << 16).await.unwrap(),
            )
        })
        .await
        .unwrap()
    }

    /// Sends `request`, expects a successful answer from the mock.
    async fn succeeds(&self, request: Request, content: &str) {
        let (status, body) = self.served(request, 200, content).await;
        assert_eq!(status, StatusCode::OK, "{body:?}");
    }

    /// Sends `request`, expects the limit rejection `error` without any
    /// upstream contact, and returns the `retry-after` header.
    async fn rejected(
        &self,
        request: Request,
        provider: Provider,
        error: GatewayError,
    ) -> Option<String> {
        let response = timeout(DEADLINE, self.router.clone().oneshot(request))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        let retry_after = response
            .headers()
            .get(header::RETRY_AFTER)
            .map(|value| value.to_str().unwrap().to_owned());
        let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_error_body(&bytes, provider, error);
        self.assert_not_contacted();
        retry_after
    }
}

/// Answers one request with `status` and a JSON `content`.
async fn answer(upstream: &TcpListener, status: u16, content: &str) {
    let (mut stream, head) = accept_request(upstream).await;
    read_upload(&mut stream, &parse_headers(&head)).await;
    stream
        .get_mut()
        .write_all(
            format!(
                "HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\n\
                 Connection: close\r\nContent-Length: {}\r\n\r\n{content}",
                content.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
}

/// Answers one request with an event stream that stays open after its
/// first event. The connection is not reused after the stream ends.
async fn open_stream(upstream: &TcpListener) -> TcpStream {
    let (mut stream, head) = accept_request(upstream).await;
    read_upload(&mut stream, &parse_headers(&head)).await;
    let mut stream = stream.into_inner();
    stream
        .write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\
              Connection: close\r\nTransfer-Encoding: chunked\r\n\r\n",
        )
        .await
        .unwrap();
    write_event(&mut stream, FIRST_EVENT).await;
    stream
}

/// A request body in `provider`'s dialect for its native test model.
fn payload(provider: Provider, stream: bool) -> Value {
    match provider.dialect() {
        Dialect::OpenAi => json!({
            "model": OPENAI_MODEL,
            "messages": [{"role": "user", "content": PROMPT}],
            "stream": stream,
        }),
        Dialect::Anthropic => json!({
            "model": ANTHROPIC_MODEL,
            "max_tokens": DEFAULT_OUTPUT,
            "messages": [{"role": "user", "content": PROMPT}],
            "stream": stream,
        }),
        Dialect::Gemini | Dialect::Bedrock => unreachable!(),
    }
}

/// The estimated tokens of `body`.
fn estimated(body: &Value) -> u64 {
    u64::try_from(body.to_string().len()).unwrap().div_ceil(4) + DEFAULT_OUTPUT
}

/// A request in `provider`'s dialect authenticated with `key`: bearer on
/// the OpenAI route and `x-api-key` on the Anthropic route.
fn keyed(provider: Provider, key: &str, body: &Value) -> Request {
    let builder = Request::post(path(provider)).header(header::CONTENT_TYPE, "application/json");
    let builder = match provider.dialect() {
        Dialect::OpenAi => builder.header(header::AUTHORIZATION, format!("Bearer {key}")),
        Dialect::Anthropic => builder.header("x-api-key", key),
        Dialect::Gemini | Dialect::Bedrock => unreachable!(),
    };
    builder.body(Body::from(body.to_string())).unwrap()
}

fn native(provider: Provider, key: &str) -> Request {
    keyed(provider, key, &payload(provider, false))
}

/// A JSON response of `provider` reporting `input` and `output` tokens.
fn usage(provider: Provider, input: u64, output: u64) -> String {
    match provider.dialect() {
        Dialect::OpenAi => json!({
            "model": OPENAI_MODEL,
            "usage": {"prompt_tokens": input, "completion_tokens": output},
        }),
        Dialect::Anthropic => json!({
            "type": "message",
            "model": ANTHROPIC_MODEL,
            "usage": {"input_tokens": input, "output_tokens": output},
        }),
        Dialect::Gemini | Dialect::Bedrock => unreachable!(),
    }
    .to_string()
}

/// A JSON response of `provider` without usage.
fn no_usage(provider: Provider) -> String {
    match provider.dialect() {
        Dialect::OpenAi => json!({"model": OPENAI_MODEL}),
        Dialect::Anthropic => json!({"type": "message", "model": ANTHROPIC_MODEL}),
        Dialect::Gemini | Dialect::Bedrock => unreachable!(),
    }
    .to_string()
}

fn seconds(retry_after: Option<String>) -> u64 {
    retry_after.unwrap().parse().unwrap()
}

#[tokio::test]
async fn requests_per_minute_rejects_the_second_request_in_both_dialects() {
    for provider in PROVIDERS {
        let gateway = Gateway::new(vec![(key("key-a"), requests_per_minute(1))]);
        gateway
            .succeeds(native(provider, KEY_A), &usage(provider, 1, 1))
            .await;
        let retry_after = gateway
            .rejected(
                native(provider, KEY_A),
                provider,
                GatewayError::RateLimited {
                    retry_after_seconds: 0,
                },
            )
            .await;
        // One request per minute refills in 60 seconds, rounded up.
        assert_eq!(retry_after.as_deref(), Some("60"), "{provider:?}");
        let text = gateway.metrics.render(|_| 0);
        for (series, expected) in [
            (
                r#"narada_limit_rejections_total{level="key",limit="rate_limited"}"#,
                "1",
            ),
            (
                r#"narada_limit_rejections_total{level="team",limit="rate_limited"}"#,
                "0",
            ),
        ] {
            assert_eq!(
                crate::observability::metrics::value(&text, series).as_deref(),
                Some(expected),
                "{series}"
            );
        }
    }
}

#[tokio::test]
async fn tokens_per_minute_rejects_a_large_estimate_after_reconciliation() {
    for provider in PROVIDERS {
        let gateway = Gateway::new(vec![(
            key("key-a"),
            Limits {
                tokens_per_minute: Some(50),
                ..Limits::default()
            },
        )]);
        // The estimate exceeds the capacity, so it takes the whole bucket;
        // reconciliation refunds what the 48 actual tokens did not use.
        gateway
            .succeeds(native(provider, KEY_A), &usage(provider, 40, 8))
            .await;
        let retry_after = gateway
            .rejected(
                native(provider, KEY_A),
                provider,
                GatewayError::RateLimited {
                    retry_after_seconds: 0,
                },
            )
            .await;
        // 48 missing tokens at 50 per minute.
        assert!((57..=58).contains(&seconds(retry_after)), "{provider:?}");
    }
}

#[tokio::test]
async fn concurrency_is_held_until_the_stream_ends_or_is_dropped() {
    for provider in PROVIDERS {
        for drop_stream in [false, true] {
            let gateway = Gateway::new(vec![(
                key("key-a"),
                Limits {
                    max_concurrent_requests: Some(1),
                    ..Limits::default()
                },
            )]);
            timeout(DEADLINE, async {
                let (response, mut stream) = tokio::join!(
                    gateway.router.clone().oneshot(keyed(
                        provider,
                        KEY_A,
                        &payload(provider, true)
                    )),
                    open_stream(&gateway.upstream),
                );
                let mut body = response.unwrap().into_body();
                body.frame().await.unwrap().unwrap();

                let retry_after = gateway
                    .rejected(
                        native(provider, KEY_A),
                        provider,
                        GatewayError::ConcurrencyLimited,
                    )
                    .await;
                assert_eq!(retry_after.as_deref(), Some("1"));
                // Another key is not limited by key-a's slot.
                gateway
                    .succeeds(native(provider, KEY_B), &usage(provider, 1, 1))
                    .await;

                if drop_stream {
                    drop(body);
                } else {
                    stream.write_all(b"0\r\n\r\n").await.unwrap();
                    while let Some(frame) = body.frame().await {
                        frame.unwrap();
                    }
                }
                // The slot is free once the stream ended, even while the
                // finished body is still held.
                gateway
                    .succeeds(native(provider, KEY_A), &usage(provider, 1, 1))
                    .await;
            })
            .await
            .unwrap();
        }
    }
}

#[tokio::test]
async fn a_budget_is_exhausted_by_the_actual_cost_of_a_response() {
    for provider in PROVIDERS {
        // $0.01 a day; the estimate fits, the actual cost does not.
        let gateway = Gateway::new(vec![(
            key("key-a"),
            Limits {
                budget: Some((10_000_000_000, Period::Daily)),
                ..Limits::default()
            },
        )]);
        gateway
            .succeeds(native(provider, KEY_A), &usage(provider, 10_000, 5_000))
            .await;
        let retry_after = gateway
            .rejected(
                native(provider, KEY_A),
                provider,
                GatewayError::BudgetExceeded {
                    retry_after_seconds: None,
                },
            )
            .await;
        // Until the end of the UTC day.
        assert!((1..=86_400).contains(&seconds(retry_after)), "{provider:?}");
        // Other keys have no budget.
        gateway
            .succeeds(native(provider, KEY_B), &usage(provider, 1, 1))
            .await;
    }
}

#[tokio::test]
async fn a_token_quota_is_exhausted_by_actual_usage() {
    for provider in PROVIDERS {
        let gateway = Gateway::new(vec![(key("key-a"), token_quota(1_000, Period::Total))]);
        gateway
            .succeeds(native(provider, KEY_A), &usage(provider, 10_000, 5_000))
            .await;
        let retry_after = gateway
            .rejected(
                native(provider, KEY_A),
                provider,
                GatewayError::QuotaExceeded {
                    retry_after_seconds: None,
                },
            )
            .await;
        // A total quota never resets.
        assert_eq!(retry_after, None, "{provider:?}");

        let gateway = Gateway::new(vec![(key("key-a"), token_quota(1_000, Period::Monthly))]);
        gateway
            .succeeds(native(provider, KEY_A), &usage(provider, 10_000, 5_000))
            .await;
        let retry_after = gateway
            .rejected(
                native(provider, KEY_A),
                provider,
                GatewayError::QuotaExceeded {
                    retry_after_seconds: None,
                },
            )
            .await;
        assert!((1..=31 * 86_400).contains(&seconds(retry_after)));
    }
}

#[tokio::test]
async fn levels_share_limits_among_their_keys() {
    let provider = Provider::OpenAi;
    let ok = usage(provider, 1, 1);
    let limited = GatewayError::RateLimited {
        retry_after_seconds: 0,
    };

    // A team limit is shared by the team's keys, not by other teams.
    let gateway = Gateway::new(vec![(team("acme", "search"), requests_per_minute(1))]);
    gateway.succeeds(native(provider, KEY_A), &ok).await;
    gateway
        .rejected(native(provider, KEY_B), provider, limited)
        .await;
    gateway.succeeds(native(provider, KEY_C), &ok).await;

    // An organization limit spans its teams, not other organizations.
    let gateway = Gateway::new(vec![(organization("acme"), requests_per_minute(1))]);
    gateway.succeeds(native(provider, KEY_A), &ok).await;
    gateway
        .rejected(native(provider, KEY_C), provider, limited)
        .await;
    gateway.succeeds(native(provider, KEY_D), &ok).await;

    // A key limit does not affect sibling keys.
    let gateway = Gateway::new(vec![(key("key-a"), requests_per_minute(1))]);
    gateway.succeeds(native(provider, KEY_A), &ok).await;
    gateway
        .rejected(native(provider, KEY_A), provider, limited)
        .await;
    gateway.succeeds(native(provider, KEY_B), &ok).await;

    // Static keys are never limited.
    for provider in PROVIDERS {
        let gateway = Gateway::new(vec![(
            organization("acme"),
            Limits {
                requests_per_minute: Some(1),
                max_concurrent_requests: Some(1),
                token_quota: Some((1, Period::Total)),
                ..Limits::default()
            },
        )]);
        for _ in 0..3 {
            gateway
                .succeeds(native(provider, GATEWAY_KEY), &usage(provider, 9, 9))
                .await;
        }
    }
}

#[tokio::test]
async fn routed_requests_reconcile_every_attempt() {
    let body = {
        let mut body = payload(Provider::OpenAi, false);
        body["model"] = json!(ALIAS);
        body
    };
    let estimate = estimated(&body);
    let actual = 1_000;
    // The 503's unknown usage keeps its estimate; the 200 counts its actual
    // usage. A probe of one more estimate fits exactly, or misses by one.
    for (quota, admitted) in [
        (2 * estimate + actual, true),
        (2 * estimate + actual - 1, false),
    ] {
        let gateway = Gateway::with_aliases(
            vec![(key("key-a"), token_quota(quota, Period::Total))],
            &["gpt-test-first", "gpt-test-second"],
        );
        timeout(DEADLINE, async {
            let (response, ()) = tokio::join!(
                gateway
                    .router
                    .clone()
                    .oneshot(keyed(Provider::OpenAi, KEY_A, &body)),
                async {
                    answer(&gateway.upstream, 503, r#"{"error":"overloaded"}"#).await;
                    answer(&gateway.upstream, 200, &usage(Provider::OpenAi, 600, 400)).await;
                },
            );
            let response = response.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            to_bytes(response.into_body(), 1 << 16).await.unwrap();
        })
        .await
        .unwrap();

        let probe = keyed(Provider::OpenAi, KEY_A, &body);
        if admitted {
            gateway
                .succeeds(probe, &usage(Provider::OpenAi, 1, 1))
                .await;
        } else {
            gateway
                .rejected(
                    probe,
                    Provider::OpenAi,
                    GatewayError::QuotaExceeded {
                        retry_after_seconds: None,
                    },
                )
                .await;
        }
    }
}

#[tokio::test]
async fn unknown_usage_keeps_the_reservation() {
    for provider in PROVIDERS {
        let estimate = estimated(&payload(provider, false));
        let gateway = Gateway::new(vec![(
            key("key-a"),
            token_quota(2 * estimate, Period::Total),
        )]);
        for _ in 0..2 {
            gateway
                .succeeds(native(provider, KEY_A), &no_usage(provider))
                .await;
        }
        gateway
            .rejected(
                native(provider, KEY_A),
                provider,
                GatewayError::QuotaExceeded {
                    retry_after_seconds: None,
                },
            )
            .await;
    }
}

#[tokio::test]
async fn requests_that_never_reach_a_provider_release_their_reservations() {
    let mut invalid = payload(Provider::OpenAi, false);
    invalid["model"] = json!(format!("anthropic/{ANTHROPIC_MODEL}"));
    invalid["extra"] = json!(true);
    let valid = payload(Provider::OpenAi, false);
    let quota = estimated(&invalid).max(estimated(&valid));
    assert!(estimated(&invalid) + estimated(&valid) > quota);
    let gateway = Gateway::new(vec![(
        key("key-a"),
        Limits {
            max_concurrent_requests: Some(1),
            token_quota: Some((quota, Period::Total)),
            ..Limits::default()
        },
    )]);

    for _ in 0..2 {
        let response = timeout(
            DEADLINE,
            gateway
                .router
                .clone()
                .oneshot(keyed(Provider::OpenAi, KEY_A, &invalid)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = json_response(response).await;
        assert_eq!(body["error"]["code"], "unsupported_parameter");
        gateway.assert_not_contacted();
    }
    gateway
        .succeeds(
            native(Provider::OpenAi, KEY_A),
            &usage(Provider::OpenAi, 1, 1),
        )
        .await;
}

#[tokio::test]
async fn limited_requests_log_the_level_and_limit_without_values_or_bodies() {
    if !is_isolated_child(
        "routes::inference::tests::limits::limited_requests_log_the_level_and_limit_without_values_or_bodies",
    ) {
        return;
    }
    let log = LogBuffer::default();
    let gateway = Gateway::new(vec![
        (key("key-a"), token_quota(424_242, Period::Total)),
        (organization("globex"), requests_per_minute(1)),
    ]);
    let id = |response: &Response| {
        response.headers()[REQUEST_ID_HEADER]
            .to_str()
            .unwrap()
            .to_owned()
    };
    let (quota_id, rate_id) = timeout(
        DEADLINE,
        async {
            let mut large = payload(Provider::OpenAi, false);
            large["max_tokens"] = json!(515_151);
            let quota = gateway
                .router
                .clone()
                .oneshot(keyed(Provider::OpenAi, KEY_A, &large))
                .await
                .unwrap();
            assert_eq!(quota.status(), StatusCode::TOO_MANY_REQUESTS);

            gateway
                .succeeds(
                    native(Provider::Anthropic, KEY_D),
                    &usage(Provider::Anthropic, 1, 1),
                )
                .await;
            let rate = gateway
                .router
                .clone()
                .oneshot(native(Provider::Anthropic, KEY_D))
                .await
                .unwrap();
            assert_eq!(rate.status(), StatusCode::TOO_MANY_REQUESTS);
            (id(&quota), id(&rate))
        }
        .with_subscriber(log.subscriber()),
    )
    .await
    .unwrap();

    let text = log.text();
    let limited: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|event| event["fields"]["message"] == "Request limited")
        .collect();
    assert_eq!(limited.len(), 2, "{text}");
    for (event, request_id, key_id, level, limit) in [
        (&limited[0], &quota_id, "key-a", "key", "quota_exceeded"),
        (
            &limited[1],
            &rate_id,
            "key-d",
            "organization",
            "rate_limited",
        ),
    ] {
        assert_eq!(event["level"], "INFO");
        assert_eq!(
            event["fields"],
            json!({
                "message": "Request limited",
                "request_id": request_id,
                "key_id": key_id,
                "level": level,
                "limit": limit,
            }),
            "{text}"
        );
    }
    for absent in [
        "424242",
        "515151",
        PROMPT,
        KEY_A,
        KEY_D,
        PROVIDER_KEY,
        ANTHROPIC_KEY,
    ] {
        assert!(!text.contains(absent), "{text}");
    }
}

#[tokio::test]
async fn tenant_rules_route_by_organization_and_fail_before_admission() {
    let deployment = |model: &str, tags: &[&str]| DeploymentSpec {
        provider: Provider::OpenAi,
        model: model.to_owned(),
        priority: 0,
        weight: 1,
        tags: tags.iter().map(|&tag| tag.to_owned()).collect(),
    };
    let rule = |organizations: Option<&str>, teams: Option<&str>, tags: &[&str]| Rule {
        organizations: organizations.map(|id| vec![id.to_owned()]),
        teams: teams.map(|id| vec![id.to_owned()]),
        key_ids: None,
        header: None,
        require_tags: tags.iter().map(|&tag| tag.to_owned()).collect(),
    };
    let gateway = Gateway::with_alias(
        vec![
            (key("key-c"), requests_per_minute(1)),
            (key("key-d"), requests_per_minute(1)),
        ],
        Some(AliasSpec {
            deployments: vec![
                deployment("gpt-test-cheap", &[]),
                deployment("gpt-test-premium", &["premium"]),
            ],
            strategy: Strategy::Cost,
            rules: vec![
                rule(Some("acme"), Some("billing"), &["premium"]),
                rule(Some("globex"), None, &["missing"]),
            ],
        }),
    );
    let body = |stream| {
        let mut body = payload(Provider::OpenAi, stream);
        body["model"] = json!(ALIAS);
        body
    };

    // The rule for globex has no deployment: no admission, so the key's
    // one request per minute stays available. Nothing is contacted.
    for _ in 0..2 {
        let response = timeout(
            DEADLINE,
            gateway
                .router
                .clone()
                .oneshot(keyed(Provider::OpenAi, KEY_D, &body(false))),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_error_body(&bytes, Provider::OpenAi, GatewayError::NoDeployment);
        gateway.assert_not_contacted();
    }

    // acme/billing is restricted to the premium deployment.
    let status = timeout(DEADLINE, async {
        let (response, received) = tokio::join!(
            gateway
                .router
                .clone()
                .oneshot(keyed(Provider::OpenAi, KEY_C, &body(false))),
            async {
                let (mut stream, head) = accept_request(&gateway.upstream).await;
                let upload = read_upload(&mut stream, &parse_headers(&head)).await;
                let content = usage(Provider::OpenAi, 1, 1);
                stream
                    .get_mut()
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                             Connection: close\r\nContent-Length: {}\r\n\r\n{content}",
                            content.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                serde_json::from_slice::<Value>(&upload).unwrap()
            },
        );
        assert_eq!(received["model"], "gpt-test-premium");
        response.unwrap().status()
    })
    .await
    .unwrap();
    assert_eq!(status, StatusCode::OK);
}

/// With cluster limits, requests within allowance the node already claimed
/// proceed while the shared store fails; requests that need the store fail
/// closed with `503 limits_unavailable` in both dialects, without upstream
/// contact; principals without limits are unaffected.
#[tokio::test]
async fn cluster_limits_fail_closed_when_the_store_is_unavailable() {
    use crate::cluster::limits::{
        BoxFuture, ClusterLimitSettings, SpendSource, StoreError, memory::MemoryDatabase,
        node::ClusterLimits,
    };

    struct NoSpend;
    impl SpendSource for NoSpend {
        fn spend<'a>(
            &'a self,
            queries: &'a [crate::limits::admission::SpendQuery],
        ) -> BoxFuture<'a, Result<Vec<u128>, StoreError>> {
            Box::pin(async move { Ok(vec![0; queries.len()]) })
        }
    }

    for provider in PROVIDERS {
        let database = MemoryDatabase::new();
        let cluster = ClusterLimits::new(
            database.store("node-a"),
            Arc::new(NoSpend),
            ClusterLimitSettings {
                lease_fraction: 1.0,
                flush_interval: Duration::from_secs(1),
                node_ttl: Duration::from_secs(20),
                heartbeat: Duration::from_secs(5),
            },
            Arc::default(),
        );
        let gateway = Gateway::with_limiter(
            Limiter::clustered(
                vec![
                    (key("key-a"), requests_per_minute(2)),
                    (
                        organization("acme"),
                        Limits {
                            max_concurrent_requests: Some(10),
                            ..Limits::default()
                        },
                    ),
                ],
                cluster,
            ),
            &[],
        );
        // The first request claims both requests of the minute.
        gateway
            .succeeds(native(provider, KEY_A), &usage(provider, 1, 1))
            .await;
        database.set_failing(true);
        gateway
            .succeeds(native(provider, KEY_A), &usage(provider, 1, 1))
            .await;
        // globex has no limits.
        gateway
            .succeeds(native(provider, KEY_D), &usage(provider, 1, 1))
            .await;
        // key-a's window needs a new block.
        let response = timeout(
            DEADLINE,
            gateway.router.clone().oneshot(native(provider, KEY_A)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.headers().get(header::RETRY_AFTER).is_none());
        let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_error_body(&bytes, provider, GatewayError::LimitsUnavailable);
        gateway.assert_not_contacted();
        // key-c's organization slots were leased whole by the first request.
        gateway
            .succeeds(native(provider, KEY_C), &usage(provider, 1, 1))
            .await;
    }
}
