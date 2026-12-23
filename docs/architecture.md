# Narada architecture

Narada is an open-source AI gateway that sits between applications and model
providers. It gives clients a common operational entry point while preserving
provider-native semantics wherever possible.

## Implemented architecture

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

The workspace has two members: `narada` (the gateway executable) and
`narada-bench` (the unpublished benchmark harness described below). A
`narada-core` crate is deferred until multiple crates have a concrete shared
responsibility. Optional storage supports embedded SQLite (single node) or
PostgreSQL (clustered), alongside metrics, opt-in trace export, webhooks,
WebAssembly plugins, inbound TLS, and an opt-in response cache. The implemented
modules preserve clear boundaries:

- `config`: Typed settings for `server`, `logging`, `gateway`,
  `providers.openai`, `providers.anthropic`, `providers.custom.<name>`
  (Milestone 12, in `config::custom`), `translation`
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
  per-dialect capability declarations (`providers::capabilities`), one
  protocol module per dialect (`providers::openai`, `providers::anthropic`),
  and an `Adapter` enum dispatching to them. A `Provider` is a name and a
  dialect: the built-in `openai` and `anthropic`, or a custom provider
  (Milestone 12) that reuses its dialect's module with its own base URL, auth
  style (`bearer`, `x-api-key`, or none), and static headers (an `Endpoint`).
  `providers::registry` maps configured names to providers; catalog
  validation, the stored catalog loader, and the management service resolve
  deployment and price providers through it, so unknown names fail
  validation. Custom providers are configuration only and never stored.
  Adapters build upstream requests (URL, provider credential, allowlisted and
  static headers, and translated Anthropic requests) and filter upstream
  response headers. No socket handling.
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
  - `routing::strategy`, `routing::stats`, `routing::rules` (Milestone 12):
    the alias `strategy` (`priority`, `least_latency`, `least_in_flight`,
    `cost`) that `routing::plan` applies when ordering a request's
    deployments; per-node, per-(`provider`, `model`) statistics (a lock-free
    latency EWMA with α = 0.2 and an in-flight counter whose guard each routed
    attempt holds until its usage event); and deployment tags with alias
    rules matched on the principal's organization, team, key id, or an
    `x-narada-route-*` header. The first matching rule restricts the plan and
    the estimate to deployments carrying its tags; a match with no such
    deployment fails `503 no_deployment` before admission.
    `providers` never forwards `x-narada-*` headers upstream.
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
  server configuration, and `db import`, `db backup` (SQLite only), and
  `db copy --from-sqlite` (into PostgreSQL), which load it to open storage.
- `catalog`: Organizations (with teams and keys), model aliases, and pricing as
  one validated catalog. Spec types serialize to TOML and JSON with the TOML
  field names, one validation implementation serves TOML, database rows, and
  API input, and the catalog builds the runtime pieces of a snapshot (key
  store, policies, alias table, price table, and limiter configuration).
- `storage`: A `Storage` facade with one async API over two backends with the
  same semantics (ADR-011, ADR-013): catalog rows, the batched usage writer
  behind a bounded queue, usage and spend queries, audit rows, and retention.
  Backend SQL stays in its backend. `storage::sqlite` is the Milestone 9
  backend (`rusqlite`, bundled; migrations in `PRAGMA user_version`; online
  backup), run on Tokio's blocking pool. `storage::postgres` uses
  `tokio-postgres` with a bounded `deadpool-postgres` pool and rustls TLS
  (`ring`, platform roots); embedded migrations under
  `storage/postgres/migrations/` are applied under an advisory lock and
  tracked in `narada_schema`; every catalog transaction locks and increments
  `catalog_state.version` and sends `NOTIFY narada_catalog`. `storage::copy`
  copies a SQLite database into PostgreSQL, and `storage::observe` counts
  failed operations and logs PostgreSQL failures (rate-limited, SQLSTATE
  only). Request paths never wait on storage except limit admission.
- `control`: The management service. It applies a validated change to storage
  and its audit row in one transaction, builds a new snapshot, and swaps it in.
  With PostgreSQL the change commits only at the catalog version it was
  validated against; otherwise it reloads and retries (three attempts), and
  `Control::reload` applies changes made by other nodes. It owns the admin key
  store.
- `cluster`: Coordination over PostgreSQL (ADR-013). `cluster::node` registers
  the node in `cluster_nodes`, heartbeats, reports liveness to `/ready`, and
  deregisters at shutdown; its `Node` handle carries the shared pool, the node
  id, and the TTL for the cluster limit store. `cluster::catalog` listens for
  `narada_catalog` notifications on a dedicated connection (reconnecting with
  bounded backoff) and polls the version, calling `Control::reload`.
- `admin`: The admin router on a separate listener, admin authentication, the
  handlers for `/admin/v1`, and the JSON shapes. It depends on `control`, not on
  the inference routes. The listener runs whenever admin keys exist; without
  storage, `control` is absent and the catalog, usage, and audit handlers
  answer `409 storage_disabled`, while `/metrics`, `GET /admin/v1/status`, and
  the dashboard still work. Submodules:
  - `admin::throttle`: Per-peer-IP throttling of failed authentication (10
    failures in a 60-second window, at most 10000 tracked addresses), applied
    before authentication.
  - `admin::status`: The status endpoint and the `/metrics` handler.
  - `admin::dashboard`: See below.
  A response layer adds `nosniff` and `no-store` to every admin response.
- `webhooks` (Milestone 12): `[[webhooks]]` settings (`webhooks::config`) and,
  per webhook, a bounded queue and one worker (`webhooks::delivery`) that
  batches, signs, and delivers events with retries over its own `Transport`.
  It implements the usage sink's `UsageRecorder` and the control service's
  `AuditPublisher`; neither producer knows about webhooks or waits for them.
- `plugins`: WebAssembly request and response hooks (Milestone 12;
  [plugins](plugins.md)). The `[[plugins]]` settings are parsed and validated in
  every build (`config::plugins`). The runtime is compiled only with the `wasm`
  cargo feature:
  - `plugins::runtime`: One wasmtime engine with Cranelift, fuel, and epoch
    interruption, and no WASI or component model. It compiles each module at
    startup and checks for no imports and the ABI exports. It runs each call
    with a fresh store and instance, and a `StoreLimits`-based limiter that
    traps on the memory cap. Calls run on the blocking pool behind a semaphore
    sized to the CPU count. One Tokio task advances the epoch every
    millisecond while calls run, and it idles otherwise.
  - `plugins::protocol`: The input documents and the strict parsing and
    validation of outputs.
  The inference pipeline calls one narrow function per hook point:
  `plugins::on_request` on the buffered body after authentication and before
  model policy, alias resolution, and admission, and
  `ResponseHooks::on_response` through `routes::inference`'s `Sent::respond`
  on the returned attempt, before `metering::observe` wraps the body. Without
  the feature, `Plugins` has no values and both hook points return their input
  unchanged. Configured plugins then fail startup.
- `server`: Listener binding and startup stay in `server`; the connection loop
  lives in `server::connection`, described below.
- `observability`: Metrics and traces with no HTTP-route knowledge of their
  own:
  - `observability::metrics`: A hand-rolled registry of atomics with fixed
    label sets and the Prometheus text exposition (format 0.0.4). Labels come
    only from fixed enums and configuration, never from tenants or request
    data, so cardinality is bounded. Route handlers, the limiter, auth, and the
    usage sinks record into it through narrow methods, and breaker gauges are
    read from the live snapshot at scrape time.
  - `observability::tracing`: The opt-in OpenTelemetry export. With
    `telemetry.otlp_endpoint`, it builds an OTLP/HTTP (protobuf) exporter that
    sends through Narada's own hyper and rustls transport, behind a bounded
    batch processor that drops spans when full. The `narada.request` and
    `narada.upstream_attempt` spans are ordinary `tracing` spans with fixed,
    non-sensitive attributes; only the OpenTelemetry layer records them, the log
    layer ignores them, and without an endpoint they are disabled. It extracts
    an incoming `traceparent` and never forwards it. Shutdown flushes the queue
    within the shutdown deadline.

## Data and control planes

Both planes are logical boundaries within the modular monolith. The data
plane owns inference HTTP handling, authentication, authorization, policy
enforcement, routing, provider calls, streaming, and usage metering. With
storage enabled, the control plane owns the tenancy catalog, model aliases,
pricing, key lifecycle, usage queries, the audit log, the management API,
metrics, and the embedded dashboard. With PostgreSQL storage, several processes
share the control plane: each node keeps its own snapshot and catches up by
version, notification, and polling.

### Live snapshot

The data plane serves from an immutable snapshot built from the catalog: the
key store, policies, alias table, price table, and limiter configuration.
Without storage, it is built once from TOML. With storage, a management change
commits to SQLite first, then `control` builds a new snapshot and swaps it in
atomically. Each inference request reads one snapshot at its start and uses it
throughout, so authentication, routing, and limits never wait on the database
and a request never sees a half-applied change.

Across swaps, circuit breaker state and routing statistics (latency average
and in-flight attempts) are kept for each deployment whose alias, provider,
and model are unchanged. Limit state is kept for each scope whose
limits are unchanged; a changed scope starts with full buckets and recomputes
budget and quota spend from stored usage, and removed scopes are dropped, while
requests in flight settle on the state they were admitted with. A deleted,
disabled, or expired key stops authenticating for requests that start after
the swap.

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
    Control --> Storage["SQLite / PostgreSQL storage"]
    Control -->|Configuration| Ingress
    Control -->|Deployments and aliases| Router
    Adapter -->|Usage events| Control
```

The diagram depicts the system, including the control plane. The HTTP foundation, gateway
authentication with static and virtual keys, organization, team, and key route
and model permissions, per-provider upstream transports, provider error dialects,
capability declarations and validation, native OpenAI Chat Completions and
Anthropic Messages passthrough, OpenAI-to-Anthropic protocol translation, and
model routing with aliases, retries, fallbacks, and in-memory circuit breakers
are implemented, as are usage metering with versioned pricing, costs, and usage
events in logs and an optional rotating file, and in-memory per-process rate,
concurrency, budget, and quota limits with reconciliation. Optional SQLite
storage, the management API on a separate admin listener, persisted usage and
budgets, and the audit log are implemented, as are the dashboard, Prometheus
metrics, and opt-in trace export. With PostgreSQL storage, several nodes
share the catalog and limits (see [deployment](deployment.md)).

### Provider protocols and transport

Native passthrough preserves provider-specific fields, errors, and stream
events when the client's protocol matches the selected provider. For a protocol
mismatch, Narada validates capabilities and translates requests, responses, and
events through an internal representation. Adapters own protocol details such
as endpoints, upstream authentication, framing, and usage extraction. Shared
transport owns connection pooling, TLS, deadlines, and cancellation.

### Streaming, routing, and resilience

Streaming forwards bytes or translates events incrementally, with backpressure
and bounded buffering. Client disconnects and shutdown cancel upstream work.
Routing resolves aliases to deployments, then applies rules and the configured
strategy (`priority`, `least_latency`, `least_in_flight`, or `cost`). Retries
and fallbacks account for whether response headers or downstream streaming have
started. Circuit breakers limit repeated attempts against failing deployments.

### Identity, policy, and usage

Gateway authentication establishes the caller's identity as a principal, and
authorization enforces route and model access across organization, team, and
key levels. Implemented policy enforcement applies rate and concurrency limits, quotas, and
budget reservations per organization, team, and key, in memory per process;
with storage, budget and quota spend are rebuilt from persisted usage at
startup.
Implemented usage events associate provider-reported token counts
with request and attempt identifiers and the principal, and price them with
versioned TOML pricing so costs stay attributable to the applicable rules. The
per-attempt completion hook reconciles reservations with metered usage.
With PostgreSQL storage, limits are enforced across processes (ADR-013).

Webhooks (`webhooks/`, Milestone 12) stream usage and audit events to operator
receivers. They are fed through narrow interfaces: the usage sink fans events
out to `UsageRecorder`s (the database writer and the webhooks), and the
control service hands each audit event to an `AuditPublisher` only after its
change has committed. Producers only offer events to one bounded queue per
webhook. One worker task per webhook batches events of one type by size or
`flush_millis`, signs each attempt with HMAC-SHA256 (`ring`), and sends one
batch at a time over the shared hyper/rustls transport, retrying with capped
exponential backoff. Queues drain within the shutdown grace period, alongside
the usage writers; drops are counted in metrics and logged with rate limiting.

### Connection layer

`server::connection` serves both listeners with hyper's HTTP/1 connection
builder directly instead of `axum::serve`, so it can set limits axum does not
expose. A `TcpAcceptor` wraps each `TcpListener`: it backs off after accept
errors that are not about one connection (such as running out of file
descriptors) instead of spinning, and sets `TCP_NODELAY` on accepted sockets.
The accept loop holds a semaphore of `server.max_connections` permits per
listener and takes a permit before accepting, so excess connections wait in the
operating system's backlog, with no queue or task of Narada's own. Each
connection task holds its permit until the connection closes.

hyper's header read timeout (`server.header_read_timeout_seconds`, which also
closes idle keep-alive connections) is driven by a Tokio timer. A body wrapper
enforces `server.request_body_timeout_seconds` from the end of the request
headers: reads past the deadline fail, and the error layers render that as
`408 request_timeout` in the dialect of the matched route (the gateway or
Anthropic format, or the admin format). On shutdown the loop stops accepting,
signals each connection to finish gracefully, and returns once all are closed;
the caller bounds that wait with the shutdown deadline.

### Dashboard

`admin::dashboard` holds three embedded static files (`index.html`, `app.js`,
and `app.css`, included with `include_str!`; no build step, no dependencies, no
external resources). The router serves them at `/dashboard/` without
authentication, redirects `/` and `/dashboard` there, and attaches a strict
content security policy and `referrer-policy: no-referrer`. The script is a
client of the same `/admin/v1` API and `/metrics` any operator tool would use,
so the dashboard has no privileges of its own: it asks for an admin key, keeps
it in `sessionStorage`, and sends it as a bearer token to the same origin.

### Benchmark crate

`narada-bench` is a second, unpublished workspace member with a concrete
responsibility: reproducible measurement. It depends on neither the `narada`
library nor its internals, only on a built `narada` binary, so it measures the
shipped executable. It has a mock OpenAI and Anthropic provider (`mock`), a
closed-loop load generator with exact percentile statistics (`load`, `stats`),
and a suite that starts Narada with generated configuration, runs baseline and
through-Narada scenarios, and writes JSON and Markdown reports (`suite`).
Results and method are in [benchmarks](benchmarks.md).

### Storage, observability, and deployment

The standalone executable and container are the initial deployment modes.
Without storage, runtime state is in memory, plus the optional usage file. With
`storage.sqlite_path`, one process owns a SQLite database (ADR-011) that holds
the catalog, usage events, and audit rows; an admin listener, off unless admin
keys exist and on localhost by default, manages it. With
`NARADA_STORAGE_POSTGRES_URL`, any number of nodes share one PostgreSQL
database (ADR-013) behind a load balancer; circuit breakers, connection pools,
and in-flight state stay per node. See the [deployment guide](deployment.md). Observability (ADR-012) has three parts: structured local
logs; Prometheus metrics at `/metrics` on the admin listener, kept in memory
per process and without tenant labels; and opt-in OTLP trace export. Metrics
and traces are explicit operator choices and exclude sensitive content.
Compatibility with the official SDKs is covered by offline fixtures and an
opt-in smoke test (`scripts/compat/`), and robustness tests feed seeded
mutated inputs to the parsers.

See the [roadmap](../ROADMAP.md) for milestones and
[architecture decisions](adr/) for trade-offs.
