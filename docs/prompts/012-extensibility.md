# Narada — Milestone 12: Extensibility

## 1. Objective

Let operators extend Narada without forking it: declare additional providers
that speak the OpenAI or Anthropic protocol, choose smarter routing
strategies, route by tenant and request metadata, run sandboxed WebAssembly
policy hooks, and stream usage and audit events to their own systems.
Implement only this milestone. Earlier behavior and contracts stay unchanged
unless this document says otherwise.

Read [AGENTS.md](../../AGENTS.md), [ADR-014](../adr/014-extensibility.md),
and the Milestone 5, 7, 9, and 11 specifications first.

## 2. Scope

In scope: declarative compatible providers; `least_latency`,
`least_in_flight`, and `cost` routing strategies; deployment tags and routing
rules on organization, team, key, and request header; WebAssembly request
and response hooks behind a cargo feature; signed usage and audit webhooks.

Out of scope: providers with protocols other than OpenAI Chat Completions
and Anthropic Messages; WebAssembly providers or WASI access; dynamic plugin
loading at runtime (plugins load at startup); hooks on streamed response
bodies; a plugin registry.

## 3. Declarative providers

```toml
[providers.custom.groq]
dialect = "openai"                 # "openai" or "anthropic"
base_url = "https://api.groq.com/openai/v1"
auth = "bearer"                    # "bearer", "x-api-key", or "none"
# api_key from NARADA_PROVIDER_GROQ_API_KEY (environment only)
headers = { "x-team" = "gateway" }  # optional static, non-secret headers
connect_timeout_seconds = 10
response_header_timeout_seconds = 600
pool_idle_timeout_seconds = 90
pool_max_idle_per_host = 32
```

- Name: 1–32 characters from `a–z`, `0–9`, `_`, starting with a letter, and
  not `openai` or `anthropic`. At most 64 custom providers. The credential
  variable is `NARADA_PROVIDER_<NAME uppercased>_API_KEY`; with `auth =
  "none"` it must be unset. `base_url` follows the Milestone 2 rules
  (`https`, or `http` only for loopback hosts). `headers`: at most 16, names
  valid HTTP header names that are not hop-by-hop, `authorization`,
  `x-api-key`, `host`, `content-length`, or `x-narada-*`; values visible
  ASCII, at most 256 bytes, treated as non-secret configuration but still
  never logged.
- A custom provider is enabled when its credential is present (or `auth =
  "none"`). Deployments name it as `provider`, like `openai` and
  `anthropic`. Requests reach it only through model aliases.
- The dialect selects the protocol module: requests to the same-dialect
  route pass through natively (Milestones 2 and 3 fidelity, with the custom
  base URL, auth, and headers); requests to the other route are translated
  where Milestone 4 supports the direction, otherwise rejected with the
  documented error. Capabilities are those of the dialect; usage extraction,
  pricing (`provider` in pricing entries may name a custom provider),
  metering, limits, breakers, metrics (`provider` label), and tracing apply
  unchanged.
- Custom providers are configuration, not catalog: they are defined in TOML
  or environment only (never the database), and catalog validation refuses
  deployments that name an unknown provider. Management API reads of an
  alias show the provider name. `GET /admin/v1/status` lists custom
  providers with their dialect.

## 4. Routing strategies

A model alias gains `strategy` (default `priority`):

| Strategy | Order of deployments for one request |
| --- | --- |
| `priority` | Milestone 5: priority tiers, weighted random within a tier |
| `least_latency` | Ascending exponentially weighted moving average (α = 0.2) of upstream response-header latency per deployment on this node; deployments without a sample first, in configuration order; ties by priority |
| `least_in_flight` | Ascending in-flight attempts per deployment on this node; ties by priority, then weighted random |
| `cost` | Ascending estimated cost of this request (Milestone 8 estimate priced with each deployment's current price entry); unpriced deployments last; ties by priority |

Open breakers are skipped and retries follow the computed order in every
strategy; `max_attempts` is unchanged. Latency and in-flight state live per
node, per provider and model, and carry over catalog swaps like breakers.
Strategy is part of the alias spec in TOML, the database, and the
management API (JSON field `strategy`).

## 5. Tags and routing rules

- A deployment gains `tags`: up to 16 tags, each 1–32 characters from
  `a–z`, `0–9`, `-`, `_`.
- A model alias gains `rules`: up to 32 rules evaluated in order; the first
  whose conditions all match applies. A rule has `when` (any of
  `organization`, `team`, `key_id`, each a list of ids; `header`, a
  `{ name, values }` pair where `name` must start with `x-narada-route-` and
  `values` is a list of up to 32 exact values) and `require_tags` (1–16
  tags). The applied rule restricts the alias to deployments carrying all of
  `require_tags`, ordered by the alias strategy. No match leaves the alias
  unrestricted.
- When a rule matches but no deployment carries its tags, the request fails
  with `503` and code `no_deployment` (message `No deployment matches the
  routing rules`), before admission.
- Headers starting with `x-narada-` are never forwarded upstream, and their
  values are never logged, put in spans, or used as metric labels. Usage
  events gain `rule` (the zero-based index of the applied rule, or `null`).

## 6. WebAssembly hooks

Built only with the cargo feature `wasm` (off by default; release binaries
and the Docker image enable it). Configuring plugins in a binary built
without it fails at startup (`plugins require the wasm feature`).

```toml
[[plugins]]
name = "pii-guard"
path = "/etc/narada/plugins/pii_guard.wasm"
sha256 = "<64 lowercase hex>"       # optional integrity pin
hooks = ["request", "response"]
failure = "deny"                     # "deny" (default) or "allow"
fuel = 10000000                      # per call, 1000–10000000000
max_memory_bytes = 16777216          # 64 KiB–1 GiB
timeout_millis = 50                  # 1–10000
```

- Plugins are core WebAssembly modules with no imports (no WASI, no host
  functions), compiled once at startup with `wasmtime`. A module with any
  import, without the required exports, or failing its `sha256` pin fails
  startup naming the plugin. At most 16 plugins; they run in configuration
  order.
- ABI: the module exports `memory`, `narada_alloc(len: i32) -> i32`, and
  for each declared hook `narada_on_request` or `narada_on_response`
  `(ptr: i32, len: i32) -> i64`, returning `(result_ptr << 32) | result_len`.
  Input and output are UTF-8 JSON documented in `docs/plugins.md`.
- Request hook input: `route`, `alias` (or `null`), `model`,
  `principal` (`organization`, `team`, `key_id`, each nullable), and `body`
  (the parsed request JSON). Response hook input: the same plus `status`,
  `provider`, and `body` (the parsed non-streaming response JSON). Streaming
  responses and non-JSON bodies skip response hooks.
- Output: `{"action":"allow"}`, `{"action":"deny","status":S,"code":C,
  "message":M}` (status 400–499; code 1–64 of `a–z`, `0–9`, `_`; message up
  to 512 bytes, sent to the client), or `{"action":"replace","body":{…}}`
  (the request or response body is replaced by the serialized object; a
  replaced request is re-checked by the Milestone 2–4 validations and the
  body limit). Request hooks run after authentication and before alias
  resolution and admission; response hooks run before metering reads the
  response.
- Each call uses a fresh instance and store (no state between calls), with
  fuel, a memory limit, and an epoch deadline at `timeout_millis`. Calls run
  on the blocking pool behind a semaphore sized to the CPU count, so hooks
  never block the async runtime. Traps, exhausted fuel, timeouts, oversize
  or invalid output are failures: with `failure = "deny"` the request fails
  with `502` code `plugin_failed` (message `A policy plugin failed`); with
  `"allow"` the hook is skipped. Failures are logged at `warn` with the
  plugin name and failure kind only, and counted in
  `narada_plugin_calls_total{plugin,hook,result}`.
- `examples/plugins/` contains a small sample plugin with its source (Rust,
  `no_std`, built for `wasm32-unknown-unknown`) and the instructions to
  build it; tests use hand-written WAT compiled at test time.

## 7. Webhooks

```toml
[[webhooks]]
name = "billing"
url = "https://billing.example.com/narada"
# secret from NARADA_WEBHOOK_BILLING_SECRET (environment only, required)
events = ["usage", "audit"]
batch_max_events = 100               # 1–1000
flush_millis = 1000                  # 50–60000
queue_capacity = 10000               # 1–1000000
max_retries = 5                      # 0–20
timeout_seconds = 10                 # 1–300
```

- Name as for providers; URL `https`, or `http` only for loopback hosts. At
  most 8 webhooks. `audit` events require storage.
- Each webhook has a bounded queue; when full, events are dropped with the
  Milestone 7 warning pattern (`sink = "webhook"`, the webhook name) and
  counted in `narada_webhook_events_dropped_total{webhook}`.
- Delivery: `POST` of `{"type":"usage"|"audit","events":[…]}` (usage events
  as in the usage log; audit events as in `GET /admin/v1/audit`), at most
  `batch_max_events` per request, sent when the batch fills or every
  `flush_millis`. Headers: `content-type: application/json`,
  `narada-webhook-id` (a UUID per delivery, unchanged across retries),
  `narada-webhook-timestamp` (Unix seconds), and `narada-webhook-signature:
  v1=<hex HMAC-SHA256 of "<timestamp>.<body>" with the secret>`.
- A `2xx` response succeeds. Other statuses (except `4xx` other than `408`
  and `429`, which are permanent and dropped) and transport errors retry
  with exponential backoff from 1 s, doubling, capped at 60 s, honoring
  `retry-after` up to the cap, at most `max_retries` times; then the batch
  is dropped and counted. One delivery is in flight per webhook, so order is
  preserved. Delivery is at least once while the process runs; queues are
  in memory and flushed within the shutdown grace period.
- Delivery uses the shared transport; the URL, secret, and response bodies
  are never logged. Metrics: `narada_webhook_deliveries_total{webhook,result}`.

## 8. Module boundaries

- `providers/`: a provider registry mapping names to dialect, endpoint, and
  credentials; protocol modules stay per dialect.
- `routing/`: strategies, deployment statistics, tags, and rules.
- `plugins/` (feature `wasm`): loading, validation, and execution; the
  inference pipeline calls one narrow function per hook point.
- `webhooks/`: queues, batching, signing, and delivery; fed by the usage
  sink and the control service through narrow interfaces.

## 9. Tests

Offline, with local mocks. Declarative providers: configuration validation,
both dialects, native passthrough fidelity with custom auth and headers,
translation, pricing and metering, credentials never logged. Strategies:
deterministic ordering for each strategy with controlled statistics,
breaker interaction, state carry-over. Rules: matching, ordering, `no_deployment`,
header stripping and non-logging. Plugins (with the feature): ABI, each
action, every failure kind under both failure policies, limits, isolation
between calls, import rejection, sha256 pin. Webhooks: batching, signing
(verified independently), retry and backoff with paused time, permanent
failures, overflow, shutdown flush, ordering. CI builds and tests with and
without the `wasm` feature.

## 10. Documentation

README (status banner; "Custom providers", "Routing strategies", "Plugins",
and "Webhooks" sections), `docs/plugins.md` (ABI, JSON schemas, limits, the
sample), `SECURITY.md` (plugin trust model, webhook signing and
verification), `docs/architecture.md`, `ROADMAP.md`, `.env.example`, and
`config/narada.example.toml`.
