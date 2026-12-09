# ADR-003 — Minimal infrastructure and single-binary deployment

## Status

Accepted for the initial deployment. Storage designs remain subject to
future milestone review.

## Context

Milestone 1 needs configuration at startup and transient readiness state.
A database or external coordination service would add setup, credentials,
and failure modes without serving a current persistence requirement.

## Decision

Distribute one executable and optionally package it in a container.
Load settings from defaults, explicit TOML, and environment overrides.
Require no external database or coordination service for startup.

## Alternatives

- Require PostgreSQL from the start. This anticipates shared state but
  adds provisioning, migrations, and operational dependencies.
- Bundle a management service separately. This isolates control-plane
  deployment but complicates the standalone install and release process.
- Add an embedded database now. This introduces storage lifecycle decisions
  before the first durable state needs are defined.

## Consequences

Operators can start the service with one process and existing local
configuration. Current runtime state is lost on restart. SQLite is a
candidate for standalone durability, and PostgreSQL is planned for
distributed operation. Introducing either requires explicit schema
versioning, backup and restore, and a migration path for configuration and
state. Distributed mode will also need explicit coordination semantics for
enforcement and failover.
