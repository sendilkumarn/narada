# Narada — Milestone 10: Operations and production hardening

## 1. Objective

Make Narada operable and observable in production: Prometheus metrics,
opt-in OpenTelemetry trace export, an embedded administration dashboard,
security hardening of both listeners, compatibility tests against official
SDK request shapes, and reproducible benchmarks. Implement only this
milestone. Earlier behavior and contracts stay unchanged unless this
document says otherwise.

Read [AGENTS.md](../../AGENTS.md), [ADR-011](../adr/011-sqlite-control-plane.md),
[ADR-012](../adr/012-observability-and-hardening.md), and the
[Milestone 9 specification](009-control-plane.md) first.

## 2. Scope

In scope: a `/metrics` endpoint on the admin listener; OTLP/HTTP trace export,
off by default; a static dashboard served by the admin listener that uses the
management API; HTTP server timeouts and limits; admin authentication
throttling; security headers; deterministic robustness tests for parsers;
offline compatibility fixtures and an opt-in SDK smoke test; and a benchmark
harness with documented methodology and results.

Out of scope: metrics or traces labelled by organization, team, or key
(use the usage API); log export over OTLP; OTLP over gRPC; dashboard user
accounts; distributed deployment (Milestone 11).

## 3. Configuration

| TOML field | Environment variable | Default | Accepted values |
| --- | --- | --- | --- |
| `admin.metrics_public` | `NARADA_ADMIN_METRICS_PUBLIC` | `false` | Boolean; `true` serves `/metrics` without an admin key |
| `server.header_read_timeout_seconds` | `NARADA_SERVER_HEADER_READ_TIMEOUT_SECONDS` | `30` | Integer 1–300 |
| `server.request_body_timeout_seconds` | `NARADA_SERVER_REQUEST_BODY_TIMEOUT_SECONDS` | `60` | Integer 1–3600 |
| `server.max_connections` | `NARADA_SERVER_MAX_CONNECTIONS` | `10000` | Integer 1–1000000 |
| `telemetry.otlp_endpoint` | `NARADA_TELEMETRY_OTLP_ENDPOINT` | unset | `http` or `https` URL of an OTLP/HTTP traces endpoint; unset disables export |
| `telemetry.otlp_headers` | `NARADA_TELEMETRY_OTLP_HEADERS` | none | Comma-separated `name=value`; secret, never logged |
| `telemetry.service_name` | `NARADA_TELEMETRY_SERVICE_NAME` | `narada` | 1–128 visible ASCII |
| `telemetry.sample_ratio` | `NARADA_TELEMETRY_SAMPLE_RATIO` | `1.0` | Decimal 0.0–1.0 |

The admin listener no longer requires storage: with admin keys and no
storage it serves `/metrics`, the dashboard, and `GET /admin/v1/status`;
catalog, usage, and audit endpoints return `409` with code
`storage_disabled`.

## 4. Metrics

`GET /metrics` on the admin listener, Prometheus text exposition 0.0.4,
admin-key authenticated unless `admin.metrics_public`. Implemented without a
metrics dependency. Every label value comes from a fixed set or from
configuration (route templates, provider names); never from request data.

| Metric | Type | Labels |
| --- | --- | --- |
| `narada_build_info` | gauge (1) | `version` |
| `process_start_time_seconds` | gauge | |
| `narada_http_requests_total` | counter | `listener`, `route`, `method`, `status_class` |
| `narada_http_request_duration_seconds` | histogram | `listener`, `route` |
| `narada_http_requests_in_flight` | gauge | `listener` |
| `narada_upstream_attempts_total` | counter | `provider`, `mode`, `result` (`2xx`…`5xx`, `transport_error`, `timeout`) |
| `narada_upstream_response_header_seconds` | histogram | `provider` |
| `narada_tokens_total` | counter | `provider`, `kind` (`input`, `output`, `cache_read`, `cache_write`) |
| `narada_cost_usd_total` | counter | `provider` |
| `narada_limit_rejections_total` | counter | `level`, `limit` |
| `narada_auth_failures_total` | counter | `listener` |
| `narada_permission_denials_total` | counter | `reason` |
| `narada_circuit_breakers_open` | gauge | `provider` |
| `narada_usage_events_dropped_total` | counter | `sink` (`file`, `database`) |
| `narada_catalog_swaps_total` | counter | |

`route` is the matched route template or `unmatched`. Histogram buckets are
fixed and documented. Costs accumulate exactly in picodollars and are
rendered as decimals.

## 5. Tracing

With `telemetry.otlp_endpoint`, Narada exports spans over OTLP/HTTP
(protobuf) through a batch processor with a bounded queue, flushed within the
shutdown grace period. Export failures are logged at `warn` without the
endpoint or headers and never affect requests.

- A server span per inference request (`narada.request`): HTTP method, route
  template, status, `narada.request_id`, `narada.key_id`,
  `narada.organization`, `narada.team`.
- A child span per upstream attempt (`narada.upstream_attempt`):
  `narada.attempt_id`, attempt number, provider, mode, alias and deployment
  model when routed, status, result, token counts, and cost.
- An incoming W3C `traceparent` parents the server span; sampling is
  parent-based with `telemetry.sample_ratio` for root spans. Trace context is
  never sent to providers.
- Spans never contain bodies, prompts, completions, URLs, query strings,
  header values, keys, or client model strings.

## 6. Dashboard

Served by the admin listener at `/dashboard/` (`/` redirects), as embedded
static HTML, CSS, and JavaScript with no build step and no external
resources. The page asks for an admin key, keeps it in `sessionStorage`, and
calls the management API. Views: overview (status and the current month's
usage and cost), usage (range, grouping, filters), organizations, teams, and
keys (create, edit, disable, delete; a generated key is shown once), model
aliases, pricing, and the audit log. All data is inserted as text, never as
HTML. Static assets carry `content-security-policy: default-src 'none';
script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self';
base-uri 'none'; form-action 'none'; frame-ancestors 'none'`,
`x-content-type-options: nosniff`, `referrer-policy: no-referrer`, and
`cache-control: no-store`.

`GET /admin/v1/status` (admin key required) returns
`{"version","uptime_seconds","storage":bool,"providers":["openai",…],
"catalog":{"organizations","teams","keys","models","pricing"}}` (counts from
the live snapshot; without storage, from TOML).

## 7. Hardening

- Both listeners: header read timeout, request body timeout (`408` gateway
  error `request_timeout`), and a connection limit (excess connections wait
  in the accept backlog). Graceful shutdown semantics are unchanged.
- Admin authentication throttling: after 10 failed authentications from one
  peer IP within a minute, that IP receives `429 rate_limited` with
  `retry-after` until the minute ends. State is bounded (at most 10000
  tracked addresses; the oldest are evicted).
- Admin responses carry `x-content-type-options: nosniff` and
  `cache-control: no-store`.
- Deterministic robustness tests (seeded, no new dependencies) feed random
  and mutated inputs to the SSE parser, usage extractors, decimal and pattern
  parsers, translation, and spec deserialization, asserting no panics and
  bounded memory.
- `SECURITY.md` gains a threat model covering both listeners, storage,
  telemetry, and the dashboard.

## 8. Compatibility

- Offline fixtures under `crates/narada/tests/fixtures/compat/` reproduce the
  request shapes of the official OpenAI and Anthropic SDKs (Python and
  TypeScript): basic, streaming with `stream_options`, tools, structured
  outputs, images, system blocks, prompt caching, extended thinking, and beta
  headers. Tests assert native passthrough fidelity (bytes and relevant
  headers), translation acceptance or the documented rejection, and stream
  framing an SDK parser accepts. Fixtures are sanitized.
- `scripts/compat/` contains an opt-in smoke test that runs the official
  Python SDKs (pinned) against a local Narada and a local mock provider. A CI
  job runs it.

## 9. Benchmarks

A `narada-bench` workspace crate provides a mock provider with configurable
latency and streaming, and a load generator with fixed concurrency, duration,
and seed. It reports throughput and latency percentiles for requests sent
directly to the mock and through Narada (native, translated, and with limits
and metering), as JSON. `docs/benchmarks.md` documents methodology, commands,
the machine, the commit, and measured results; no other performance claims
are made.

## 10. Module boundaries

- `observability/`: metrics registry and exposition, tracing layer setup.
- `admin/`: `/metrics`, status, dashboard assets, throttling.
- `server.rs`: the connection loop with timeouts and limits.
- Instrumentation points in `routes::inference`, `auth`, `limits`, `routing`,
  `metering`, and `control` call narrow observability functions.

## 11. Tests

Exposition format and escaping, every metric's labels and increments, no
request data in labels; tracing spans and attributes with an in-memory
exporter, parent-based sampling, nothing exported when disabled, no sensitive
attributes; dashboard routes, headers, and asset integrity; timeouts and the
connection limit; throttling and eviction; robustness tests; compatibility
fixtures; a binary test scraping `/metrics` after an inference request.

## 12. Documentation

README (status banner; "Observability", "Dashboard", "Hardening", and
"Benchmarks" sections), `SECURITY.md`, `docs/architecture.md`, `ROADMAP.md`,
`docs/benchmarks.md`, `.env.example`, and `config/narada.example.toml`.
