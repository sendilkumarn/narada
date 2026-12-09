# Narada architecture

Narada is an AI gateway project intended to sit between applications and
model providers. It will give clients a common operational entry point while
preserving provider-native semantics wherever possible.

## Implemented architecture (Milestones 1–4)

One Rust executable runs one Tokio process. Startup parses CLI arguments,
loads and validates typed configuration, initializes tracing, builds each
enabled provider's adapter and upstream transport, and binds an HTTP listener.
The Axum router is constructed separately from listener binding and exposes
liveness, readiness, version metadata, native routes for enabled providers
(`POST /v1/chat/completions` when OpenAI or Anthropic is enabled,
`POST /v1/messages` when Anthropic is enabled), and OpenAI-to-Anthropic
translation on `POST /v1/chat/completions`.

Middleware assigns a gateway-generated request ID, bounds the request body,
and records the method, matched route template, response status, and
duration. Payloads, queries, and credentials stay outside logs. The process
writes JSON or human-readable events locally. Readiness is false before
serving and during shutdown. The process stops accepting connections and
drains active work, including in-flight streams, within a deadline.

The workspace has a single member, `narada`. A `narada-core` crate is deferred
until multiple crates have a concrete shared responsibility. Milestone 4 runs
without a database or remote telemetry. The implemented modules preserve clear
boundaries:

- `config`: Typed settings for `server`, `logging`, `gateway`,
  `providers.openai`, `providers.anthropic`, and `translation`
  (`translation.default_max_tokens`), with independent per-provider enablement.
  Secrets are loaded only from environment variables and redacted in `Debug`
  output.
- `auth`: Static gateway key set and middleware with a per-route set of
  accepted credential headers (`Authorization: Bearer` on OpenAI; `x-api-key`
  or `Authorization: Bearer` on Anthropic), using constant-time comparison
  across all configured keys. No provider knowledge.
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
- `routes::inference`: Capability-driven route mounting that wires
  authentication, provider adapters, transports, error dialects, and
  translation. On `POST /v1/chat/completions`, when Anthropic is enabled, the
  handler buffers the body up to `server.max_request_body_bytes` and selects
  translation for `anthropic/<model>` requests while forwarding other requests
  to OpenAI byte-for-byte (or returning `400 model_not_supported` when OpenAI
  is disabled). When Anthropic is disabled, chat requests stream to OpenAI
  unparsed and unbuffered. Each upstream exchange emits one `info` event with
  `mode` (`native` or `translated`).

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

The diagram depicts the planned system. Only the HTTP foundation, static
gateway authentication, per-provider upstream transports, provider error
dialects, capability declarations and validation, native OpenAI Chat
Completions and Anthropic Messages passthrough, and OpenAI-to-Anthropic
protocol translation are implemented.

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

Gateway authentication will establish the caller's identity. Authorization
will enforce model and operation access with tenant boundaries. Policy
enforcement will handle rate and concurrency limits, quotas, and budget
reservations. Usage events will associate provider-reported token counts
with request and attempt identifiers. Pricing must be versioned so costs
stay attributable to the applicable rules.

### Storage, observability, and deployment

The standalone executable and container are the initial deployment modes.
The current milestone needs only in-memory runtime state. SQLite is planned
for single-instance persistence. Distributed operation is planned to use a
shared database and coordinated limits and budgets. The current observability
surface consists of health probes and structured local logs. Future metrics
and tracing exports should be explicit operator choices and continue to
exclude sensitive content.

See the [roadmap](../ROADMAP.md) for milestones and
[architecture decisions](adr/) for trade-offs.
