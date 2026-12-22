# Changelog

All notable changes to Narada will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Tag-triggered release workflow (`.github/workflows/release.yml`) for Linux/macOS binaries with SHA-256 checksums, multi-arch GHCR container images, and build provenance attestations.
- Scheduled weekly security audit workflow (`.github/workflows/security.yml`) running `cargo deny` and Trivy container image scans.
- Nightly soak benchmark and multi-node PostgreSQL cluster stress workflow (`.github/workflows/soak.yml`).
- Production Kubernetes Kustomize manifests (`deploy/kubernetes/`), Helm chart (`deploy/helm/narada/`), Prometheus alerting rules (`deploy/observability/alerts.yaml`), Grafana dashboard (`deploy/observability/grafana-dashboard.json`), and operator runbooks (`docs/runbooks.md`).
- Admin API RBAC roles (`admin` and `read_only`) in `[admin.keys]` and `NARADA_ADMIN_KEYS` (ADR-015).
- Standalone fuzzing harness (`fuzz/`) covering SSE framing, protocol translation, and usage extraction.
- OpenAI-compatible `GET /v1/models` discovery endpoint reflecting live catalog swaps and tenant model allowlists.
- CI verification of the example WebAssembly plugin (`examples/plugins`) including `wasm32-unknown-unknown` builds.
- Provider presets for hosted and local services, and native Google Gemini and Amazon Bedrock providers (ADR-016).
- `POST /v1/embeddings`, `POST /v1/responses`, and Messages-to-Chat-Completions translation for aliases (ADR-019).
- Inbound TLS and mTLS on both listeners with `SIGHUP` reload (ADR-017).
- Opt-in in-memory response cache for deterministic requests (ADR-018), `x-narada-tag` usage tags in usage events, an OpenAPI 3.1 description of the management API, and an example PII redactor plugin.
- Helm chart options for a ServiceAccount, extra volumes, HTTPS probes, and authenticated metrics scraping; a CI job that lints and renders the chart; nightly fuzzing.
- End-to-end process-level workflow integration tests (`crates/narada/tests/workflows.rs`) and multi-node `SIGKILL` crash/rejoin cluster tests (`crates/narada/tests/cluster.rs`).

### Fixed
- Response cache: expired keys accumulated without bound and could evict fresh entries; answers over 4 MiB failed with `502`; answers could be shared between requests that different routing rules sent elsewhere.
- Gemini: thinking tokens were not billed; tool call IDs repeated between turns and could mislabel tool results; tool schemas with keywords such as `additionalProperties` were rejected; blocked prompts looked like empty answers.
- Bedrock: cost was never recorded; image URLs were silently sent as text and are now rejected.
- Messages to Chat Completions: OpenAI reasoning models rejected `max_tokens`; Anthropic-defined tools and images in tool results were silently altered; error chunks in streams were ignored; content blocks overlapped.
- Gemini, Bedrock, and Messages-translated streams that were cut off ended as if complete.
- The nightly soak job never checked for errors, and the weekly container scan could not start.

### Security
- Updated `wasmtime` to 48.0.12 (RUSTSEC-2026-0691, RUSTSEC-2026-0692, RUSTSEC-2026-0693). GitHub Actions are pinned by commit.

## [0.1.0] — Unreleased

Initial modular-monolith AI gateway implementing Milestones 1 through 12:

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
