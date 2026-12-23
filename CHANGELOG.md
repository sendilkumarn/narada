# Changelog

All notable changes to Narada will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] — 2026-12-23

Initial open-source release of Narada — a modular-monolith Rust AI gateway
implementing Milestones 1 through 12 plus production readiness:

### Added
- **Foundation (Milestone 1):** Cargo workspace, typed TOML/environment configuration, structured JSON/text logging, `/health`, `/ready`, `/version`, graceful shutdown, and non-root Docker packaging.
- **OpenAI & Anthropic Native Integration (Milestones 2–3):** Shared HTTP/TLS transport, connection pooling, streaming passthrough, client cancellation, gateway auth, and provider capability modeling.
- **Protocol Translation (Milestone 4):** OpenAI Chat Completions to Anthropic Messages translation including streaming SSE events and tool calling.
- **Routing & Resilience (Milestone 5):** Model aliases, multi-provider deployments, weighted/priority selection, bounded retries, fallbacks, and circuit breakers.
- **Authentication & Authorization (Milestone 6):** Organizations, teams, SHA-256 virtual API keys, key expiry/disabling, and route/model allowlists.
- **Metering (Milestone 7):** Token usage extraction (JSON and SSE), versioned model pricing, cost accounting, and rotating JSONL usage files.
- **Policies & Budgets (Milestone 8):** Per-key/team/organization RPM, TPM, concurrency, budget, and token quota enforcement with pre-flight estimation and post-response reconciliation.
- **Control Plane (Milestone 9):** Optional SQLite storage, Admin REST API, live snapshot swaps, persisted usage/spend across restarts, audit log, and `narada db import`/`backup` CLI commands.
- **Operations & Hardening (Milestone 10):** Embedded admin dashboard with strict CSP, Prometheus `/metrics`, OTLP/HTTP trace export, header/body/connection limits, admin auth throttling, SDK compatibility suite, and `narada-bench`.
- **Distributed Deployment (Milestone 11):** PostgreSQL storage backend, `LISTEN/NOTIFY` catalog propagation, node registry/heartbeats, cluster-wide fenced rate/concurrency/budget/quota enforcement, and `narada db copy`.
- **Extensibility (Milestone 12):** Declarative custom OpenAI- and Anthropic-compatible providers, routing strategies (`least_latency`, `least_in_flight`, `cost`), deployment tags and tenant/header routing rules, sandboxed WebAssembly request/response hooks (`wasm` feature), and HMAC-signed usage/audit webhooks.
- **Providers & APIs:** Provider presets for hosted and local services, native Google Gemini and Amazon Bedrock providers (ADR-016), `POST /v1/embeddings`, `POST /v1/responses`, Messages-to-Chat-Completions translation (ADR-019), and `GET /v1/models` discovery reflecting live catalog swaps and tenant allowlists.
- **Security & DX:** Admin API RBAC roles (`admin` and `read_only`, ADR-015), inbound TLS and mTLS with `SIGHUP` reload (ADR-017), opt-in deterministic response cache (ADR-018), `x-narada-tag` usage attribution, OpenAPI 3.1 management API spec (`docs/openapi.yaml`), and example Wasm plugins (`examples/plugins`, `examples/plugins/pii_redactor`).
- **Deployment & Automation:** Kubernetes Kustomize manifests (`deploy/kubernetes/`), Helm chart (`deploy/helm/narada/`), Prometheus alerts, Grafana dashboard, incident runbooks (`docs/runbooks.md`), tag-triggered release workflow with SHA-256 checksums, multi-arch GHCR images and provenance attestations, weekly `cargo-deny` + Trivy scans, nightly soak & cluster stress workflows, and standalone fuzzing targets (`fuzz/`).

### Fixed
- Response cache: expired keys accumulated without bound and could evict fresh entries; answers over 4 MiB failed with `502`; answers could be shared between requests that different routing rules sent elsewhere.
- Gemini: thinking tokens were not billed; tool call IDs repeated between turns and could mislabel tool results; tool schemas with keywords such as `additionalProperties` were rejected; blocked prompts looked like empty answers.
- Bedrock: cost was never recorded; image URLs were silently sent as text and are now rejected.
- Messages to Chat Completions: OpenAI reasoning models rejected `max_tokens`; Anthropic-defined tools and images in tool results were silently altered; error chunks in streams were ignored; content blocks overlapped.
- Gemini, Bedrock, and Messages-translated streams that were cut off ended as if complete.
- The nightly soak job never checked for errors, and the weekly container scan could not start.

### Security
- Updated `wasmtime` to 48.0.12 (RUSTSEC-2026-0691, RUSTSEC-2026-0692, RUSTSEC-2026-0693). GitHub Actions are pinned by commit.
