# ADR-009 — Metering and usage events

## Status

Accepted for Milestone 7.

## Context

Operators need per-tenant token and cost accounting, and Milestone 8 needs
actual usage to reconcile budgets. Narada has no database until Milestone 9
and must not add external telemetry without approval. Providers report usage
in different shapes, and OpenAI streams omit it unless the client asks.

## Decision

- **Observe upstream bodies in their native format.** One extractor per
  provider covers direct, translated, and routed attempts, without buffering
  responses and without changing passthrough bytes.
- **Always request OpenAI stream usage**, and remove the usage chunk when
  the client did not ask for it, so clients see the stream they requested.
  This makes the chat route buffer request bodies.
- **Versioned pricing in TOML**, matched by provider and the model the
  provider reports, longest pattern first, then latest effective date.
- **Integer picodollars.** Prices are parsed from decimal strings and costs
  are exact integers; no floating point.
- **Usage events** are versioned JSON objects, one per attempt, sent to the
  structured log and optionally to a bounded, rotating JSONL file written by
  a single task. A full queue drops file events, never request traffic.
- **Attempt identifiers** join log events and usage events for an attempt.
- **A completion hook** per attempt is the integration point for limits.

## Consequences

- Usage is only as accurate as the provider reports; truncated or
  unparsable responses are recorded with unknown usage.
- The usage file is the interim system of record until Milestone 9 stores
  usage in SQLite; operators collect it with their own log tooling.
