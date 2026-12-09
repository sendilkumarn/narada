# ADR-001 — Rust and modular monolith

## Status

Accepted.

## Context

The gateway will handle concurrent network requests, including long-lived
streams, while keeping resource usage predictable. Early work needs clear
boundaries and a deployment that can be developed and operated locally.

## Decision

Use stable Rust and build one executable with Tokio and Axum. Organize
code into Rust modules with clear responsibilities. Treat the data and
control planes as logical boundaries in the process. Rust's ownership and
type system support explicit error and lifetime handling. Tokio and Tower
provide async networking and composable middleware.

## Alternatives

- A Go monolith offers simple deployment and an established networking
  ecosystem. Rust provides direct control over ownership and allocation.
- A Python or Node.js gateway may simplify reuse of some provider SDKs.
  It adds a required language runtime and a different concurrency model.
- Separate services could isolate failure and permit independent scaling.
  They introduce network contracts, state coordination, and more deployment
  work before there is evidence that the extra boundaries are needed.

## Consequences

Rust increases the upfront learning and implementation cost. The single
process shares a failure and scaling domain. Keep module boundaries explicit
so components can later be separated where measurements or operational
requirements justify it. Create a shared core crate only when there is a
genuine cross-crate responsibility.
