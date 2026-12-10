# ADR-010 — Limits and budgets

## Status

Accepted for Milestone 8.

## Context

Tenants need rate limits, concurrency limits, spend budgets, and token
quotas. Costs are only known after a response completes, while admission
must happen before a provider is contacted. Shared state across processes
arrives in Milestone 11.

## Decision

- **In-memory, per process.** State lives in the gateway process, keyed by
  configured organization, team, and key, so memory is bounded by
  configuration. It resets on restart.
- **Hierarchical, all-or-nothing admission** across key, team, and
  organization.
- **Token buckets** for per-minute rates; **calendar periods in UTC** for
  budgets and quotas.
- **Reserve, then reconcile.** Admission reserves an estimate (body size
  heuristic plus the output token limit, priced at the highest applicable
  price); the Milestone 7 completion hook replaces it with actual usage.
  Unknown usage keeps the reservation as spent.
- **Uniform `429`** responses with distinct codes and `retry-after`.

## Consequences

- Several replicas each enforce their own limits; operators divide limits
  per replica until Milestone 11.
- Estimates are conservative and may reject requests that would have fit.
- Restarting resets spend; budgets are guard rails, not billing.
