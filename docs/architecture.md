# Narada architecture

Narada is an AI gateway project intended to sit between applications and
model providers. It will give clients a common operational entry point while
preserving provider-native semantics wherever possible.

## Milestone 1

One Rust executable runs one Tokio process. Startup parses CLI arguments,
loads and validates typed configuration, initializes tracing, and binds
an HTTP listener. The Axum router is constructed separately from listener
binding and exposes liveness, readiness, and version metadata.

Middleware assigns a gateway-generated request ID, bounds the request body,
and records the method, matched route template, response status, and
duration. Payloads, queries, and credentials stay outside logs. The process
writes JSON or human-readable events locally. Readiness is false before
serving and during shutdown. The process stops accepting connections and
drains active work within a deadline.

The workspace has a single member, `narada`. Startup, configuration, HTTP,
and telemetry are separate modules. A `narada-core` crate is deferred until
multiple crates have a concrete shared responsibility. Milestone 1 runs
without a database, provider credentials, or remote telemetry.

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

The diagram depicts the planned system. Only the local HTTP and process
foundation is implemented.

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
