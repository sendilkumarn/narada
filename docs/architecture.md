# Narada architecture

Narada is an AI gateway project intended to sit between applications and
model providers. It will give clients a common operational entry point while
preserving provider-native semantics wherever possible.

## Implemented architecture (Milestones 1–8)

One Rust executable runs one Tokio process. Startup parses CLI arguments,
loads and validates typed configuration, initializes tracing, builds each
enabled provider's adapter and upstream transport, builds the model alias table
and checks that every deployment's provider is enabled, and binds an HTTP
listener. The Axum router is constructed separately from listener binding and
exposes liveness, readiness, version metadata, native routes for enabled
providers (`POST /v1/chat/completions` when OpenAI or Anthropic is enabled,
`POST /v1/messages` when Anthropic is enabled), OpenAI-to-Anthropic translation
on `POST /v1/chat/completions`, and model routing with retries, fallbacks, and
circuit breakers on both inference routes. Requests authenticate with static or
virtual keys, and each virtual key's organization, team, and key policy limits
the routes and models it may use.

Middleware assigns a gateway-generated request ID, bounds the request body,
and records the method, matched route template, response status, and
duration. Payloads, queries, and credentials stay outside logs. The process
writes JSON or human-readable events locally. Readiness is false before
serving and during shutdown. The process stops accepting connections and
drains active work, including in-flight streams, within a deadline.

The workspace has a single member, `narada`. A `narada-core` crate is deferred
until multiple crates have a concrete shared responsibility. Milestone 8 runs
without a database or remote telemetry. The implemented modules preserve clear
boundaries:

- `config`: Typed settings for `server`, `logging`, `gateway`,
  `providers.openai`, `providers.anthropic`, `translation`
  (`translation.default_max_tokens`), `routing` (`max_attempts`,
  `breaker_failure_threshold`, `breaker_cooldown_seconds`), `[[models]]`
  aliases, `[metering]` and `[[pricing]]` entries, and `[[organizations]]` tenancy (teams, keys, route and model
  allowlists, and `limits` tables, validated at startup), `[limits]`
  (`default_output_tokens`), with independent per-provider enablement.
  Provider and static gateway secrets are loaded only from environment
  variables and redacted in `Debug` output.
- `access`: Gateway identity and policy with no provider knowledge:
  - `access::keys`: SHA-256 hashing, the virtual key store built from
    configuration, and lookup by digest that rejects disabled and expired keys.
  - `access::policy`: Route and model patterns (exact, or a trailing `*`) and
    the effective policy that intersects the organization, team, and key
    allowlists for route and model checks.
  - `access::principal`: The authenticated principal (`key_id`, organization,
    team, and effective policy; static keys use `key_id` `static` with no
    restrictions), carried as a request and response extension.
- `auth`: Credential extraction and middleware with a per-route set of
  accepted credential headers (`Authorization: Bearer` on OpenAI; `x-api-key`
  or `Authorization: Bearer` on Anthropic). It checks every static key with
  constant-time comparison and looks up the SHA-256 of the presented token among
  virtual keys, using `access`, then inserts the principal into the request and
  response. Failures return `401` without revealing why. No provider knowledge.
- `error`: `GatewayError` and its rendering in each error dialect (`narada` and
  `anthropic`), applied to all gateway-generated rejections on matched routes.
- `transport`: Shared pooled HTTP(S) client built on `hyper-util` and
  `hyper-rustls`, owning connect and response-header timeouts and upstream
  error classification. Each enabled provider gets its own `Transport` instance
  with that provider's settings. No provider knowledge.
- `providers`: Shared header-forwarding helpers (`providers::headers`), static
  per-provider capability declarations (`providers::capabilities`), one adapter
  module per provider (`providers::openai`, `providers::anthropic`), and an
  `Adapter` enum dispatching to them. Adapters build upstream requests (URL,
  provider credential, allowlisted headers, and translated Anthropic requests)
  and filter upstream response headers. No socket handling.
- `translate`: Protocol translation through a provider-neutral internal
  representation (`translate::ir`), stateless codecs with no I/O
  (`translate::openai` and `translate::anthropic`), a bounded incremental SSE
  parser (`translate::sse`, 1 MiB per-event limit), and top-level request,
  response, and streaming body adapters. During decoding, the translator records
  used features (`Streaming`, `ToolUse`, `ImageInput`) and validates them
  against both the target provider's declared capabilities and the translator's
  supported features.
- `routing`: Model alias resolution, attempt planning, circuit breakers, and
  outcome classification:
  - `routing::plan`: Alias table, per-route deployment eligibility, priority
    grouping, weighted random ordering (with injected randomness for
    deterministic tests), attempt cycling up to `routing.max_attempts`, and
    exponential backoff on repeated deployments.
  - `routing::breaker`: In-memory per-deployment (`provider`, `model`) circuit
    breaker state machine (`Closed`, `Open`, `HalfOpen`) with single-probe
    permits and Tokio-clock cooldowns.
  - `routing::outcome`: Classification of transport errors and upstream status
    codes as retryable or final before response headers are sent.
- `routes::inference`: Capability-driven route mounting that wires
  authentication, provider adapters, transports, error dialects, translation,
  and routing. When a route needs to inspect `model` (on
  `POST /v1/chat/completions` when Anthropic is enabled or any alias exists,
  and on `POST /v1/messages` when any alias has an Anthropic deployment), the
  handler buffers the body up to `server.max_request_body_bytes` and resolves
  aliases before `anthropic/` translation and native passthrough. Routed
  requests execute the attempt loop from `routing::plan`, consulting and
  updating `routing::breaker` and `routing::outcome`, rewriting the top-level
  `model` per deployment, and stopping retries once response headers are sent.
  Route permissions are checked before the body is read. The handler also
  buffers the body when any organization, team, or key sets `models`, and
  checks the client's `model` against the principal's policy (before alias
  resolution) using that same buffered body; denials return `403` and never
  reach a provider. Unrouted requests keep Milestone 2–4 behavior, streaming
  unbuffered when no inspection is needed, except that the chat route always
  buffers so it can inject `stream_options.include_usage` on native OpenAI
  streams. The handler assigns each upstream attempt a UUID (`attempt_id`) and
  wraps every upstream response body (direct, translated, and routed) in a
  `metering::observe` observer that reads the provider's native format before
  translation and hands the finished event to `metering::sink`. When the client
  did not ask for stream usage, the handler applies `metering::strip`. Each upstream attempt emits one `info` event with
  `mode` (`native` or `translated`), plus `alias`, `deployment_model`, and
  `attempt` on routed requests.
- `metering`: Token and cost accounting with no routing or HTTP-route knowledge:
  - `metering::pricing`: Decimal price parsing into integer picodollars, the
    versioned price table, lookup (provider and model, effective date, longest
    pattern, then latest `effective_from`), and `u128` cost calculation.
  - `metering::usage`: Normalized usage (`input_tokens`, `output_tokens`,
    `cache_read_tokens`, `cache_write_tokens`) and extractors for OpenAI and
    Anthropic JSON bodies and SSE streams.
  - `metering::event`: The versioned usage event, its JSON serialization, and
    RFC 3339 formatting.
  - `metering::sink`: `"Usage recorded"` log emission and the single writer
    task that appends JSON lines to the optional usage file through a bounded
    queue, with rotation, `0600` creation, rate-limited drop warnings, and
    draining on shutdown.
  - `metering::observe`: A body wrapper that feeds the extractors while bytes
    stream to the client and emits exactly one event when the body finishes,
    fails, or is dropped, then invokes an optional per-attempt completion hook
    (`routes::inference` registers one to reconcile limits).
  - `metering::strip`: The filter that removes the OpenAI usage chunk from a
    stream when the client did not request usage.
- `limits`: In-memory, per-process limits with no HTTP or provider knowledge:
  - `limits::bucket`: Token buckets on `tokio::time::Instant` for requests and
    tokens per minute, refilled continuously, with retry-after arithmetic.
  - `limits::period`: UTC calendar day and month periods from `SystemTime`, and
    `total`.
  - `limits::ledger`: Budgets and token quotas with reservations, spend, and
    exactly-once release.
  - `limits::admission`: Request estimates, all-or-nothing admission across the
    key, team, and organization levels, and the request guard that reconciles
    and releases through drop semantics.
  `routes::inference` computes the estimate (buffering the body when any level
  sets token or cost limits), admits the request after authorization and before
  routing, and attaches the guard to each attempt's `metering::observe`
  completion hook and to the response body. The guard reconciles actual usage
  and cost when the last attempt finishes, and releases the concurrency slot
  when the body ends or is dropped. Rejections are `429` gateway errors.
- `cli`: The `keys generate` and `keys hash` subcommands, which never load the
  server configuration.

## Planned data and control planes

Both planes are logical boundaries within the modular monolith. The data
plane will own inference HTTP handling, authentication, authorization,
policy enforcement, routing, provider calls, streaming, and usage
metering. The control plane will own provider and model configuration,
key lifecycle, organization policy, budgets, analytics, management APIs,
and the dashboard. The data plane should eventually continue serving
through failures of non-critical control-plane components using a valid
configuration snapshot.

```mermaid
flowchart LR
    Client["AI application"] --> Ingress["Data plane: authentication and policy"]
    Ingress --> Router["Routing"]
    Router --> Native["Native passthrough"]
    Router --> Translation["Protocol translation"]
    Native --> Adapter["Provider adapter"]
    Translation --> Adapter
    Adapter --> Transport["Shared HTTP transport"]
    Transport --> Provider["Model provider"]
    Admin["Operator"] --> Control["Control plane"]
    Control --> Storage["State storage"]
    Control -->|Configuration| Ingress
    Control -->|Deployments and aliases| Router
    Adapter -->|Usage events| Control
```

The diagram depicts the planned system. The HTTP foundation, gateway
authentication with static and virtual keys, organization, team, and key route
and model permissions, per-provider upstream transports, provider error dialects,
capability declarations and validation, native OpenAI Chat Completions and
Anthropic Messages passthrough, OpenAI-to-Anthropic protocol translation, and
model routing with aliases, retries, fallbacks, and in-memory circuit breakers
are implemented, as are usage metering with versioned pricing, costs, and usage
events in logs and an optional rotating file, and in-memory per-process rate,
concurrency, budget, and quota limits with reconciliation; persistence and the
control plane are planned.

### Provider protocols and transport

Native passthrough will preserve provider-specific fields, errors, and
stream events when the client's protocol matches the selected provider.
For a protocol mismatch, Narada will validate capabilities and translate
requests, responses, and events through an internal representation.
Adapters will own protocol details such as endpoints, upstream
authentication, framing, and usage extraction. Shared transport will own
connection pooling, TLS, deadlines, and cancellation.

### Streaming, routing, and resilience

Streaming will forward bytes or translate events incrementally, with
backpressure and bounded buffering. Client disconnects and shutdown
should cancel upstream work. Routing will resolve aliases to deployments,
then apply priority or weights. Retries and fallbacks will account for
whether execution or downstream streaming has started. Circuit breakers
will limit repeated attempts against failing deployments.

### Identity, policy, and usage

Gateway authentication establishes the caller's identity as a principal, and
authorization enforces route and model access across organization, team, and
key levels. Implemented policy enforcement applies rate and concurrency limits, quotas, and
budget reservations per organization, team, and key, in memory per process.
Implemented usage events associate provider-reported token counts
with request and attempt identifiers and the principal, and price them with
versioned TOML pricing so costs stay attributable to the applicable rules. The
per-attempt completion hook reconciles reservations with metered usage.
Coordinated limits across processes are planned.

### Storage, observability, and deployment

The standalone executable and container are the initial deployment modes.
The current milestone needs only in-memory runtime state, plus the optional
usage file. SQLite is planned
for single-instance persistence. Distributed operation is planned to use a
shared database and coordinated limits and budgets. The current observability
surface consists of health probes and structured local logs. Future metrics
and tracing exports should be explicit operator choices and continue to
exclude sensitive content.

See the [roadmap](../ROADMAP.md) for milestones and
[architecture decisions](adr/) for trade-offs.
