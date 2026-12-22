# Narada roadmap

This roadmap is provisional. Specify and review each future milestone
independently before implementation.

## Milestone 1 — Project foundation

Cargo workspace, HTTP server, typed configuration, structured logging,
testing, CI, Docker packaging, and project documentation. This is the scope
of version 0.1.0.

## Milestone 2 — OpenAI native integration (implemented)

- Shared HTTP transport and connection pooling
- Native OpenAI Chat Completions passthrough
- Streaming and cancellation
- Provider credentials and minimal gateway authentication before exposing inference endpoints
- Integration tests with mock upstream providers

## Milestone 3 — Anthropic native integration (implemented)

- Anthropic Messages API with native request handling and streaming
- Provider-specific error handling
- Capability modeling

## Milestone 4 — Protocol translation (implemented)

- Internal protocol representation and OpenAI-to-Anthropic translation
- Streaming event translation and tool calling
- Capability validation

## Milestone 5 — Routing and resilience (implemented)

- Model aliases and provider deployments
- Priority and weighted routing
- Retries, fallbacks, and circuit breakers

## Milestone 6 — Authentication and authorization (implemented)

- Virtual API keys and key rotation
- Permissions and model access restrictions
- Organizations, teams, and tenant isolation

## Milestone 7 — Metering (implemented)

- Token usage accounting and versioned model pricing
- Cost calculation and usage events
- Request and attempt identifiers

## Milestone 8 — Policies and budgets (implemented)

- Rate limiting and concurrency limits
- Budget reservations and reconciliation
- Usage quotas

## Milestone 9 — Control plane (implemented)

- SQLite standalone storage and a management API
- Persistent organizations, teams, virtual keys, model aliases, and pricing with key management
- Persisted usage and budgets that survive restarts
- Audit logs

## Milestone 10 — Operations and production hardening (implemented)

- Administration dashboard, OpenTelemetry traces, and Prometheus metrics
- Security hardening (timeouts, connection limit, admin throttling) and compatibility testing
- Reproducible benchmarks

## Milestone 11 — Distributed deployment (implemented)

- PostgreSQL storage with catalog propagation between nodes
- Cluster-wide rate, concurrency, budget, and quota enforcement
- Horizontal scaling and high availability (node registry, readiness, deployment guide)

## Milestone 12 — Extensibility (implemented)

- Custom OpenAI- and Anthropic-compatible providers from configuration
- Routing strategies, deployment tags, and tenant and header routing rules
- Sandboxed WebAssembly request and response hooks (optional `wasm` feature)
- Signed usage and audit webhooks

## Production Readiness & Operations (implemented)

- Admin API RBAC (`admin` and `read_only` keys, ADR-015)
- OpenAI-compatible `GET /v1/models` discovery endpoint with tenant allowlist filtering
- Kubernetes Kustomize manifests (`deploy/kubernetes/`), Helm chart (`deploy/helm/narada/`), Prometheus alerts, Grafana dashboard, and incident runbooks (`docs/runbooks.md`)
- Native Gemini and Bedrock providers, provider presets, embeddings, Responses, and Messages-to-Chat-Completions translation
- Inbound TLS and mTLS, response cache, usage tags, and an OpenAPI description of the management API
- Automated release packaging, weekly `cargo-deny` + Trivy security scans, nightly soak & cluster stress workflows, and standalone fuzzing targets (`fuzz/`)

## Candidates for later (not specified)

- Refreshing AWS credentials (instance, pod, and web identity roles) for Bedrock
- Gemini thought signatures across tool-use turns
- Usage tags in the database and usage queries
