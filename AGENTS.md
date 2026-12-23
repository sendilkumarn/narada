# Narada engineering instructions

## Before making changes

Read this file before modifying the repository. Read the relevant milestone
specification and inspect the implementation, working tree, and applicable
[architecture decisions](docs/adr/). Preserve unrelated user changes. Follow
approved requirements and existing architectural boundaries. Historical
prompts under [docs/prompts/](docs/prompts/) are implementation records.
Current approved requirements and architecture decisions supersede conflicting
historical specifications.

## Project and scope

Narada is an open-source Rust AI gateway project. The workspace contains the
executable crate in `crates/narada` and the unpublished benchmark harness in
`crates/narada-bench`. Reference config lives in `config/`, architecture and
specifications in `docs/`, deployment assets in `deploy/`, and automation in
`.github/`.

Keep the modular monolith and single-binary deployment. Keep HTTP handlers
and router construction separate from binding and startup. When provider
functionality is approved, keep protocol logic separate from shared HTTP
transport and preserve native behavior on the passthrough path. Introduce a
crate only when it has a concrete responsibility. Keep work within the requested
milestone and stop when it is complete.

## Rust and dependencies

Use Rust edition 2024 and the minimum version declared in the workspace.
Prefer standard Rust idioms, explicit errors, narrow interfaces, and existing
dependencies. Forbid unsafe first-party code. Keep production request paths
free of panics, unwraps, and expects. Use typed errors for domain failures and
add executable-level context at startup. Map gateway errors to stable codes,
appropriate statuses, and sanitized client messages.

Review new dependencies for necessity, stability, advisories, licenses,
and enabled features. Update workspace metadata and the lockfile as needed.
Avoid unbounded queues, tasks, buffering, and waits. Preserve backpressure and
cancellation. Profile and benchmark before making performance claims.

## Security and logging

Never commit credentials or secrets. Use sanitized examples and fixtures.
Preserve localhost defaults, input validation, byte limits, least-privilege
execution, and bounded shutdown. Log request IDs, methods, matched route
templates, statuses, and durations where available. Keep secrets,
authorization headers, raw URLs and query parameters, arbitrary header
values, and request and response bodies out of logs. Add external telemetry
only under approved requirements.

## Definition of done

Add meaningful tests for new behavior and regressions. Use deterministic
coordination, isolated test configuration, and local or in-memory services.
Tests must run without provider credentials and offline after dependencies
are installed. After changes, run the formatting, compilation, linting,
testing, and dependency checks in [CONTRIBUTING.md](CONTRIBUTING.md). Report
actual outcomes and any checks that could not run.

Keep examples and user documentation accurate. Document significant
architectural decisions with ADRs and distinguish implemented behavior from
planned functionality. Never perform destructive Git operations without
explicit authorization. Never commit, push, publish, or deploy without
explicit authorization.
