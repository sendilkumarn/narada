# ADR-014 — Extensibility

## Status

Accepted for Milestone 12.

## Context

Many inference services expose OpenAI- or Anthropic-compatible APIs, and
operators want to add them, influence routing, enforce their own request
policies, and feed usage into billing systems, without patching Narada.

## Decision

- **Declarative providers over code plugins.** Most providers speak one of
  the two protocols Narada already implements natively. A provider is
  therefore a name, a dialect, an endpoint, an auth style, and static
  headers in configuration. Protocol logic stays in the dialect modules, so
  passthrough fidelity and translation come for free. Custom providers stay
  out of the database, like all credentials (ADR-011).
- **Routing strategies are built in and local.** Latency and in-flight
  statistics are per node; sharing them across a cluster would add database
  traffic to every attempt for marginal benefit.
- **Routing rules filter by tags.** Rules match tenant identity or an
  explicit `x-narada-route-*` header and restrict the deployment set; they
  never rewrite models, keeping aliases the only model mapping.
- **WebAssembly hooks through wasmtime, opt-in.** WebAssembly gives memory
  isolation, deterministic resource limits (fuel, memory, epoch deadlines),
  and language independence. Modules get no imports, so a plugin can only
  transform the JSON it is given. The runtime is large, so it is behind the
  `wasm` cargo feature; default builds and their dependency tree are
  unchanged. A core-module ABI with JSON avoids the component-model
  toolchain while remaining easy to target from any language.
- **Webhooks are signed, batched, and bounded.** HMAC-SHA256 signatures over
  timestamp and body let receivers authenticate and reject replays. Queues
  are bounded and in memory; durable delivery is left to receivers that need
  it (they can reconcile through the usage API).

## Consequences

- Providers with other protocols still need code in Narada.
- Plugins add latency to every request they apply to and are trusted to the
  extent of the data they see: request and response bodies. Operators own
  plugin review.
- Webhook events can be lost on crash or overflow; drops are counted.
