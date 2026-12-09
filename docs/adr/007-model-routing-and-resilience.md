# ADR-007 — Model routing and resilience

## Status

Accepted for Milestone 5.

## Context

Clients name a model per request. Operators want stable names that map to
one or more provider deployments, survive outages and rate limits, and
avoid hammering a failing provider. Narada has one credential per
provider, and no shared state between processes yet.

## Decision

- **Deployments are provider + model.** An alias lists deployments, each
  naming an existing provider and an upstream model, with a priority and a
  weight. Named provider instances (several keys or endpoints per
  provider) are deferred to the control plane.
- **Retry only before the response starts.** Connect failures, header
  timeouts, protocol errors before headers, and `429`/`5xx`/`529` statuses
  are retried or fall back while nothing has reached the client. Routed
  bodies are buffered, within the existing limit, so they can be replayed.
- **Plans** try lower priorities first and weighted-random order within a
  priority, cycling until `max_attempts`. Repeats of a deployment back off
  exponentially, capped at two seconds.
- **Per-deployment circuit breakers** in memory, keyed by provider and
  model, with a single half-open probe.
- **The `anthropic/` prefix stays** as a direct, single-attempt selector,
  and unknown models still pass through natively. Aliases are opt-in.

## Alternatives

- Named provider instances now. More flexible, but they multiply secret
  naming and configuration before the control plane exists.
- Retrying only connect failures. Safer for non-idempotent requests, but
  useless against rate limits and overload, which are the common failures.
- Retrying after a stream has started. It would duplicate or corrupt
  output the client has already received.
- Shared breaker state. It needs coordination, which is Milestone 11.

## Consequences

Retries can execute a request more than once at the provider (billing,
side effects), and that should be documented. Aliased requests are buffered
and re-serialized, so native attempts are no longer byte-identical; only
the `model` value changes. Breaker state is per process and is lost on
restart. Routing configuration is static until the control plane provides
reloads.
