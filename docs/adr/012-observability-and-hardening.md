# ADR-012 — Observability and hardening

## Status

Accepted for Milestone 10.

## Context

Operators need metrics, traces, and a way to manage Narada without writing
API calls by hand, and the listeners need protection against slow and
abusive clients before production use. Observability must never leak
prompts, outputs, or credentials, and must not add unbounded cardinality or
memory.

## Decision

- **Prometheus text metrics, hand-rolled.** A small registry of atomics with
  fixed label sets covers what Narada needs without a metrics dependency.
  Labels come only from fixed enums and configuration; tenant identifiers are
  excluded to bound cardinality (the usage API serves per-tenant analysis).
- **OpenTelemetry traces over OTLP/HTTP, opt-in.** The `opentelemetry`
  crates with `tracing-opentelemetry` integrate with the existing `tracing`
  instrumentation. Export is off unless an endpoint is configured, uses a
  bounded batch queue, and never blocks requests. Trace context is accepted
  from clients but never forwarded to providers.
- **An embedded, build-free dashboard** served by the admin listener as
  static assets, using only the management API, with a strict content
  security policy and no external resources.
- **Hardening at the connection layer**: header and body read timeouts and a
  connection limit on both listeners, and throttling of failed admin
  authentication per peer address with bounded state.
- **Evidence over claims**: compatibility fixtures from official SDK request
  shapes, deterministic robustness tests, and a reproducible benchmark
  harness whose results are documented with their methodology.

## Consequences

- New dependencies for tracing increase build time and the audit surface;
  they are reviewed with `cargo deny`.
- Metrics without tenant labels cannot attribute load to a tenant.
- The dashboard holds an admin key in `sessionStorage`; it must be served only
  to trusted operators over trusted networks.
