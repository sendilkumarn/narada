# Narada

**One gateway. Every model.**

[![CI](https://github.com/narada-sh/narada/actions/workflows/ci.yml/badge.svg)](https://github.com/narada-sh/narada/actions/workflows/ci.yml)
[![Security audit](https://github.com/narada-sh/narada/actions/workflows/security.yml/badge.svg)](https://github.com/narada-sh/narada/actions/workflows/security.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust 1.95+](https://img.shields.io/badge/rust-1.95%2B-orange.svg)](rust-toolchain.toml)

> [!NOTE]
> **Status: pre-release.** Every [roadmap](ROADMAP.md) milestone is
> implemented, and no version has been released yet. Read the
> [deployment limitations](SECURITY.md#current-limitations) before serving
> production traffic.

Narada is an open-source AI gateway written in Rust. It gives applications
unified access to model providers with intelligent routing, secure inference,
and centralized governance — packaged as a single binary with zero runtime
dependencies and `#![forbid(unsafe_code)]`.

- **APIs:** OpenAI Chat Completions, Embeddings, and Responses, Anthropic
  Messages, and `GET /v1/models`.
- **Providers:** Built-in OpenAI and Anthropic, native Google Gemini and Amazon
  Bedrock, and any OpenAI- or Anthropic-compatible service, with
  [presets](docs/providers.md) for hosted and local runtimes (Ollama, vLLM,
  LM Studio, llama.cpp, Groq, OpenRouter, DeepSeek, Qwen, Together, Fireworks).
- **Protocol fidelity & translation:** Native passthrough wherever client and
  provider dialects match, plus bidirectional streaming translation between Chat
  Completions and Messages and translation to native Gemini and Bedrock.
- **Routing & resilience:** Model aliases, priority/weighted, least-latency,
  least-in-flight, and cost strategies, deployment tags and tenant/header rules,
  bounded retries, fallbacks, and per-deployment circuit breakers.
- **Multi-tenant governance:** Organizations, teams, SHA-256 virtual keys,
  route and model allowlists, RPM/TPM/concurrency/budget/token-quota limits,
  versioned pricing, usage metering, and an immutable audit log.
- **Operations & extensibility:** Stateless TOML, SQLite, or clustered
  PostgreSQL storage, an RBAC management API ([OpenAPI 3.1](docs/openapi.yaml))
  and embedded dashboard, inbound TLS/mTLS with `SIGHUP` reload, Prometheus
  metrics, OpenTelemetry traces, HMAC-signed webhooks, sandboxed WebAssembly
  plugins, and an opt-in response cache.

**Jump to:**
[Quickstart](#quickstart) ·
[Architecture](#architecture) ·
[Deployment modes](#deployment-modes) ·
[API & provider matrix](#api-and-provider-matrix) ·
[Documentation](#documentation) ·
[Configuration](#configuration) ·
[Routing](#routing) ·
[Governance](#virtual-keys) ·
[Observability](#observability) ·
[Plugins](#plugins)

## Quickstart

Build the binary (Rust 1.95+) or run the container image, then send a request
using any OpenAI or Anthropic SDK:

```sh
cargo build --release --locked -p narada

export NARADA_GATEWAY_API_KEYS="replace-with-a-16-char-gateway-key"
export NARADA_OPENAI_API_KEY="sk-your-openai-key"
./target/release/narada serve
```

```sh
curl -sS http://127.0.0.1:4000/v1/chat/completions \
  -H "Authorization: Bearer $NARADA_GATEWAY_API_KEYS" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"Hello from Narada"}]}'
```

Or try it locally with Docker (`docker build -t narada:local .`) or against a
local Ollama server with no cloud API keys (see
[docs/providers.md](docs/providers.md#examples)).

## Architecture

Narada is a **modular monolith** running as a single Tokio process with two
logically separated planes bound to independent HTTP listeners:

- **Data plane (`:4000`, inference listener):** Handles client inference
  traffic, authentication, policy enforcement, limit admission, routing,
  optional response caching, native passthrough or protocol translation,
  metering, and upstream transport.
- **Control plane (`:9090`, admin listener, opt-in):** Serves the management
  REST API (`/admin/v1/*`), the embedded static dashboard (`/dashboard/`), and
  Prometheus `/metrics`. Admin keys (`admin` or `read_only`) never authenticate
  inference, and gateway keys are never accepted on the admin listener.
- **Atomic live snapshots:** The data plane reads an immutable in-memory
  catalog snapshot (`Arc` swap) per request. Management mutations commit to
  storage and the audit log in a single transaction before swapping the
  snapshot, so inference auth, policy, routing, and pricing never block on the
  database.

```mermaid
flowchart TB
    Clients["AI Applications & SDKs (OpenAI, Anthropic, HTTP)"]
    Operators["Operators, CI & Scrapers"]

    subgraph DataPlane["Data Plane (:4000 — HTTP / TLS / mTLS)"]
        Ingress["Connection Limits, Timeouts, Request ID & Body Cap"]
        Auth["Auth (Static Keys & SHA-256 Virtual Keys)"]
        ReqHook["Request Wasm Hooks (optional)"]
        Policy["Org / Team / Key Allowlists & Limit Admission"]
        Cache["Response Cache (opt-in)"]
        Router["Alias Resolver, Tag Rules, Strategy & Circuit Breakers"]
        Protocol["Native Passthrough or Bidirectional Translation"]
        Transport["Per-Provider Pooled HTTP/TLS Transport"]
        Post["Response Wasm Hooks, Token/Cost Metering & Limit Reconciliation"]

        Ingress --> Auth --> ReqHook --> Policy --> Cache --> Router --> Protocol --> Transport
        Transport --> Post
    end

    subgraph Providers["Upstream Model Providers"]
        P_OpenAI["OpenAI"]
        P_Anthropic["Anthropic"]
        P_Gemini["Google Gemini"]
        P_Bedrock["Amazon Bedrock"]
        P_Custom["Local & Custom (Ollama, vLLM, Groq, OpenRouter, ...)"]
    end

    subgraph ControlPlane["Control Plane (:9090 — HTTP / TLS / mTLS)"]
        AdminAuth["Admin RBAC (admin / read_only) & Auth Throttle"]
        AdminAPI["Management API (/admin/v1) & Embedded Dashboard"]
        Metrics["Prometheus /metrics"]
        Control["Control Service & Atomic Live Snapshot Swap"]

        AdminAuth --> AdminAPI --> Control
        AdminAuth --> Metrics
    end

    subgraph StateAndObs["Storage & Observability"]
        Storage["Storage: Stateless TOML | SQLite | PostgreSQL Cluster"]
        Obs["Structured Logs, Usage JSONL, OTLP Traces & Signed Webhooks"]
    end

    Clients --> Ingress
    Operators --> AdminAuth
    Transport --> P_OpenAI
    Transport --> P_Anthropic
    Transport --> P_Gemini
    Transport --> P_Bedrock
    Transport --> P_Custom

    Control -. "Immutable snapshot (keys, aliases, pricing, limits)" .-> Policy
    Control -. "Immutable snapshot" .-> Router
    Control <--> Storage
    Post --> Obs
    Post --> Storage
    Control --> Obs
```

### Deployment modes

Narada runs the same binary in three operational modes, from zero-dependency
local evaluation to horizontally scaled clusters:

```mermaid
flowchart LR
    LB["Load Balancer (checks GET /ready)"]
    N1["Narada Node A (:4000 / :9090)"]
    N2["Narada Node B (:4000 / :9090)"]
    PG["PostgreSQL 14+ (Catalog, Usage, Audit, Leases & LISTEN/NOTIFY)"]

    LB --> N1
    LB --> N2
    N1 <--> PG
    N2 <--> PG
```

| Mode | Configuration | State & Coordination | Best for |
| --- | --- | --- | --- |
| **Stateless** | TOML + environment variables | In-memory limits, circuit breakers, optional rotating usage JSONL | Local dev, immutable GitOps configs, single-team proxies |
| **Single node** | `storage.sqlite_path` | Embedded SQLite (WAL), live Admin API & dashboard, persisted usage/budgets/audit, online `narada db backup` | Single-host production without external database ops |
| **Cluster** | `NARADA_STORAGE_POSTGRES_URL` | Shared PostgreSQL 14+, `LISTEN/NOTIFY` + polling catalog sync, node heartbeats & `/ready` gating, cluster-wide rate/concurrency leases & exact budget ledgers | Multi-replica HA deployments ([Compose](examples/distributed/), [Kubernetes](deploy/kubernetes/), [Helm](deploy/helm/narada/)) |

### API and provider matrix

| Client endpoint | `openai` dialect | `anthropic` dialect | `gemini` / `bedrock` dialect |
| --- | --- | --- | --- |
| `POST /v1/chat/completions` | Native passthrough | Translated | Translated |
| `POST /v1/messages` | Translated | Native passthrough | Not eligible |
| `POST /v1/embeddings` | Native passthrough | Not eligible | Not eligible |
| `POST /v1/responses` | Native passthrough | Not eligible | Not eligible |
| `GET /v1/models` | Lists configured aliases visible to the caller's policy | — | — |

### Security and isolation boundaries

- **Memory safety & bounds:** `#![forbid(unsafe_code)]` across the workspace;
  bounded request bodies, header/body timeouts, connection caps, bounded queues,
  and graceful draining on `SIGINT`/`SIGTERM`.
- **Credential hygiene:** Provider keys, static gateway keys, PostgreSQL URLs,
  OTLP headers, and webhook secrets are read from the environment only and
  redacted from logs, errors, spans, and `Debug` output. Prompts, completions,
  raw URLs, query parameters, and `x-narada-*` headers are never logged or
  forwarded upstream.
- **Sandboxed plugins:** Optional WebAssembly hooks (`--features wasm`, enabled
  in the Docker image) run core Wasm modules with zero imports (no WASI,
  network, filesystem, or host functions), fresh instances per call, fuel caps,
  memory limits, and wall-clock deadlines.

For deep dives into module boundaries, snapshotting, and trade-offs, see
[docs/architecture.md](docs/architecture.md), the
[architecture decision records](docs/adr/), and the
[security policy & threat model](SECURITY.md).

## Documentation

| Topic | Location |
| --- | --- |
| Architecture & module boundaries | [docs/architecture.md](docs/architecture.md) · [ADRs](docs/adr/) |
| Providers & built-in presets (Gemini, Bedrock, Ollama, vLLM, ...) | [docs/providers.md](docs/providers.md) |
| Cluster & production deployment | [docs/deployment.md](docs/deployment.md) · [Kubernetes](deploy/kubernetes/) · [Helm](deploy/helm/narada/) · [Docker Compose](examples/distributed/) |
| Management API specification | [docs/openapi.yaml](docs/openapi.yaml) |
| WebAssembly plugins & examples | [docs/plugins.md](docs/plugins.md) · [examples/plugins/](examples/plugins/) |
| Observability, alerts & runbooks | [docs/runbooks.md](docs/runbooks.md) · [deploy/observability/](deploy/observability/) |
| Security policy & threat model | [SECURITY.md](SECURITY.md) |
| Benchmarks & methodology | [docs/benchmarks.md](docs/benchmarks.md) |
| Example config & env vars | [config/narada.example.toml](config/narada.example.toml) · [.env.example](.env.example) |
| Contributing, roadmap & changelog | [CONTRIBUTING.md](CONTRIBUTING.md) · [ROADMAP.md](ROADMAP.md) · [CHANGELOG.md](CHANGELOG.md) |

## Build and run

Use stable Rust with Cargo, version 1.95 or later. Rustup reads the workspace
toolchain file and installs the requested components. Docker is optional.

```sh
cargo build --workspace --release --locked
./target/release/narada --help
./target/release/narada --version
./target/release/narada serve
```

To install the binary in Cargo's bin directory, run
`cargo install --path crates/narada --locked`. For development, run
`cargo run -p narada -- serve`. Add `--features wasm` to any of these commands
to build with support for WebAssembly [plugins](#plugins).

## Configuration

Narada uses built-in defaults, applies values from an explicitly selected TOML
file, then applies environment overrides. Settings omitted from both use
defaults. Use `--config` to select a file. Narada does
not search for a default file or load `.env` automatically.

```sh
cp config/narada.example.toml narada.toml
NARADA_LOGGING_FORMAT=text narada serve --config narada.toml
```

| TOML field | Environment variable | Default | Accepted values |
| --- | --- | --- | --- |
| `server.host` | `NARADA_SERVER_HOST` | `127.0.0.1` | IPv4 or IPv6 address literal |
| `server.port` | `NARADA_SERVER_PORT` | `4000` | Integer 1–65535 |
| `server.shutdown_timeout_seconds` | `NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS` | `30` | Integer 1–86400 seconds |
| `server.max_request_body_bytes` | `NARADA_SERVER_MAX_REQUEST_BODY_BYTES` | `1048576` | Positive integer representable as a byte count on the target |
| `server.header_read_timeout_seconds` | `NARADA_SERVER_HEADER_READ_TIMEOUT_SECONDS` | `30` | Integer 1–300 seconds; also closes idle keep-alive connections (both listeners) |
| `server.request_body_timeout_seconds` | `NARADA_SERVER_REQUEST_BODY_TIMEOUT_SECONDS` | `60` | Integer 1–3600 seconds (both listeners) |
| `server.max_connections` | `NARADA_SERVER_MAX_CONNECTIONS` | `10000` | Integer 1–1000000; applies to each listener |
| `server.tls.cert_path`, `server.tls.key_path` | `NARADA_SERVER_TLS_CERT_PATH`, `NARADA_SERVER_TLS_KEY_PATH` | unset | PEM file paths; set both to serve HTTPS (see [Inbound TLS](#inbound-tls)) |
| `server.tls.client_ca_path` | `NARADA_SERVER_TLS_CLIENT_CA_PATH` | unset | PEM CA bundle; requires client certificates (mTLS) |
| `cache.enabled` | `NARADA_CACHE_ENABLED` | `false` | `true` or `false` (see [Response cache](#response-cache)) |
| `cache.max_entries` | `NARADA_CACHE_MAX_ENTRIES` | `1024` | Integer 1–100000 |
| `cache.max_entry_bytes` | `NARADA_CACHE_MAX_ENTRY_BYTES` | `65536` | Integer 1024–4194304 |
| `cache.ttl_seconds` | `NARADA_CACHE_TTL_SECONDS` | `300` | Integer 1–86400 |
| `logging.level` | `NARADA_LOGGING_LEVEL` | `info` | `error`, `warn`, `info`, `debug`, `trace` |
| `logging.format` | `NARADA_LOGGING_FORMAT` | `json` | `json`, `text` |
| — (environment-only) | `NARADA_GATEWAY_API_KEYS` | unset | Comma-separated unique static keys; each 16–256 visible ASCII characters (`0x21`–`0x7E`) other than `,` |
| `providers.openai.base_url` | `NARADA_OPENAI_BASE_URL` | `https://api.openai.com/v1` | Absolute `http` or `https` URL with a host, without user info, query, or fragment (trailing `/` removed) |
| — (environment-only) | `NARADA_OPENAI_API_KEY` | unset | 1–1024 visible ASCII characters |
| `providers.openai.connect_timeout_seconds` | `NARADA_OPENAI_CONNECT_TIMEOUT_SECONDS` | `10` | Integer 1–300 seconds |
| `providers.openai.response_header_timeout_seconds` | `NARADA_OPENAI_RESPONSE_HEADER_TIMEOUT_SECONDS` | `600` | Integer 1–3600 seconds |
| `providers.openai.pool_idle_timeout_seconds` | `NARADA_OPENAI_POOL_IDLE_TIMEOUT_SECONDS` | `90` | Integer 1–3600 seconds |
| `providers.openai.pool_max_idle_per_host` | `NARADA_OPENAI_POOL_MAX_IDLE_PER_HOST` | `32` | Integer 0–1024 |
| `providers.anthropic.base_url` | `NARADA_ANTHROPIC_BASE_URL` | `https://api.anthropic.com` | Absolute `http` or `https` URL with a host, without user info, query, or fragment (trailing `/` removed; excludes `/v1`) |
| — (environment-only) | `NARADA_ANTHROPIC_API_KEY` | unset | 1–1024 visible ASCII characters |
| `providers.anthropic.connect_timeout_seconds` | `NARADA_ANTHROPIC_CONNECT_TIMEOUT_SECONDS` | `10` | Integer 1–300 seconds |
| `providers.anthropic.response_header_timeout_seconds` | `NARADA_ANTHROPIC_RESPONSE_HEADER_TIMEOUT_SECONDS` | `600` | Integer 1–3600 seconds |
| `providers.anthropic.pool_idle_timeout_seconds` | `NARADA_ANTHROPIC_POOL_IDLE_TIMEOUT_SECONDS` | `90` | Integer 1–3600 seconds |
| `providers.anthropic.pool_max_idle_per_host` | `NARADA_ANTHROPIC_POOL_MAX_IDLE_PER_HOST` | `32` | Integer 0–1024 |
| `providers.custom.<name>.preset` | — (TOML only) | unset | Optional preset (`gemini`, `gemini_native`, `bedrock`, `qwen`, `qwen_cn`, `ollama`, `vllm`, `lmstudio`, `llamacpp`, `groq`, `openrouter`, `deepseek`, `together`, `fireworks`; see [docs/providers.md](docs/providers.md)) |
| `providers.custom.<name>.dialect` | — (TOML only) | required (or via `preset`) | `openai`, `anthropic`, `gemini`, or `bedrock` (see [Custom providers](#custom-providers)) |
| `providers.custom.<name>.base_url` | `NARADA_PROVIDER_<NAME>_BASE_URL` | required (or via `preset`) | Absolute `https` URL, or `http` for a loopback host, with a host and without user info, query, or fragment (trailing `/` removed) |
| `providers.custom.<name>.auth` | — (TOML only) | required (or via `preset`) | `bearer`, `x-api-key`, `x-goog-api-key`, `aws-sigv4`, or `none` |
| `providers.custom.<name>.region` | `NARADA_PROVIDER_<NAME>_REGION` | `us-east-1` (for `preset = "bedrock"`) | AWS region for `auth = "aws-sigv4"` |
| `providers.custom.<name>.headers` | — (TOML only) | none | Up to 16 static, non-secret headers (see [Custom providers](#custom-providers)) |
| — (environment-only) | `NARADA_PROVIDER_<NAME>_API_KEY` | unset | 1–1024 visible ASCII characters (for `bearer`, `x-api-key`, `x-goog-api-key`); must be unset with `auth = "none"` |
| — (environment-only) | `NARADA_PROVIDER_<NAME>_ACCESS_KEY_ID`, `_SECRET_ACCESS_KEY`, `_SESSION_TOKEN` | unset | AWS credentials for `auth = "aws-sigv4"` (`_SESSION_TOKEN` optional; see [docs/providers.md](docs/providers.md)) |
| `providers.custom.<name>.connect_timeout_seconds` | — (TOML only) | `10` | Integer 1–300 seconds |
| `providers.custom.<name>.response_header_timeout_seconds` | — (TOML only) | `600` | Integer 1–3600 seconds |
| `providers.custom.<name>.pool_idle_timeout_seconds` | — (TOML only) | `90` | Integer 1–3600 seconds |
| `providers.custom.<name>.pool_max_idle_per_host` | — (TOML only) | `32` | Integer 0–1024 |
| `translation.default_max_tokens` | `NARADA_TRANSLATION_DEFAULT_MAX_TOKENS` | `4096` | Integer 1–1000000 |
| `routing.max_attempts` | `NARADA_ROUTING_MAX_ATTEMPTS` | `3` | Integer 1–10 |
| `routing.breaker_failure_threshold` | `NARADA_ROUTING_BREAKER_FAILURE_THRESHOLD` | `5` | Integer 1–100 |
| `routing.breaker_cooldown_seconds` | `NARADA_ROUTING_BREAKER_COOLDOWN_SECONDS` | `30` | Integer 1–3600 |
| `metering.usage_log_path` | `NARADA_METERING_USAGE_LOG_PATH` | unset | A file path; unset disables the usage file |
| `metering.usage_log_max_bytes` | `NARADA_METERING_USAGE_LOG_MAX_BYTES` | `104857600` | Integer 1048576–10737418240 |
| `metering.usage_log_max_files` | `NARADA_METERING_USAGE_LOG_MAX_FILES` | `5` | Integer 1–100 (rotated files kept) |
| `metering.usage_queue_capacity` | `NARADA_METERING_USAGE_QUEUE_CAPACITY` | `10000` | Integer 1–1000000 |
| `limits.default_output_tokens` | `NARADA_LIMITS_DEFAULT_OUTPUT_TOKENS` | `4096` | Integer 1–1000000 |
| `storage.sqlite_path` | `NARADA_STORAGE_SQLITE_PATH` | unset | A file path; unset disables storage |
| `storage.usage_retention_days` | `NARADA_STORAGE_USAGE_RETENTION_DAYS` | unset | Integer 1–36500; unset keeps all usage |
| `storage.usage_queue_capacity` | `NARADA_STORAGE_USAGE_QUEUE_CAPACITY` | `10000` | Integer 1–1000000 |
| — (environment-only) | `NARADA_STORAGE_POSTGRES_URL` | unset | Secret. `postgres://` or `postgresql://` URL with a host and a user; unset or empty disables PostgreSQL; mutually exclusive with `storage.sqlite_path` |
| `storage.postgres_tls` | `NARADA_STORAGE_POSTGRES_TLS` | `verify-full` | `disable`, `require` (encrypted, server not verified), `verify-full` (certificate and host name verified with the platform roots) |
| `storage.postgres_pool_size` | `NARADA_STORAGE_POSTGRES_POOL_SIZE` | `16` | Integer 1–1024 |
| `storage.postgres_connect_timeout_seconds` | `NARADA_STORAGE_POSTGRES_CONNECT_TIMEOUT_SECONDS` | `5` | Integer 1–300; also bounds waiting for a pooled connection |
| `cluster.node_id` | `NARADA_CLUSTER_NODE_ID` | generated | 1–64 characters from `a–z`, `0–9`, `-`, `_`; unset generates `node-` and 12 random hex digits per process |
| `cluster.heartbeat_seconds` | `NARADA_CLUSTER_HEARTBEAT_SECONDS` | `5` | Integer 1–60 |
| `cluster.node_ttl_seconds` | `NARADA_CLUSTER_NODE_TTL_SECONDS` | `20` | Integer from 3 × `heartbeat_seconds` to 600 |
| `cluster.catalog_poll_seconds` | `NARADA_CLUSTER_CATALOG_POLL_SECONDS` | `10` | Integer 1–3600 |
| `cluster.lease_fraction` | `NARADA_CLUSTER_LEASE_FRACTION` | `0.05` | Decimal 0.001–1.0 |
| `cluster.flush_millis` | `NARADA_CLUSTER_FLUSH_MILLIS` | `1000` | Integer 50–60000 |
| `admin.host` | `NARADA_ADMIN_HOST` | `127.0.0.1` | IPv4 or IPv6 address literal |
| `admin.port` | `NARADA_ADMIN_PORT` | `9090` | Integer 1–65535, different from `server.port` when the hosts overlap |
| `admin.keys` | `NARADA_ADMIN_KEYS` | none | TOML: `[[admin.keys]]` with `id`, `sha256`, and optional `role` (`admin` or `read_only`, default `admin`). Environment: comma-separated `id:sha256` or `id:sha256:role` |
| `admin.tls.cert_path`, `admin.tls.key_path`, `admin.tls.client_ca_path` | `NARADA_ADMIN_TLS_CERT_PATH`, `NARADA_ADMIN_TLS_KEY_PATH`, `NARADA_ADMIN_TLS_CLIENT_CA_PATH` | unset | As for `server.tls`, for the admin listener |
| `admin.metrics_public` | `NARADA_ADMIN_METRICS_PUBLIC` | `false` | `true` or `false`; `true` serves `/metrics` without an admin key |
| `telemetry.otlp_endpoint` | `NARADA_TELEMETRY_OTLP_ENDPOINT` | unset | Absolute `http` or `https` OTLP/HTTP traces URL (used as given, for example `http://127.0.0.1:4318/v1/traces`) without credentials, query, or fragment; empty or unset disables export |
| `telemetry.otlp_headers` | `NARADA_TELEMETRY_OTLP_HEADERS` | unset | Secret. Comma-separated `name=value` pairs with valid header names and visible ASCII values; set it through the environment |
| `telemetry.service_name` | `NARADA_TELEMETRY_SERVICE_NAME` | `narada` | 1–128 visible ASCII characters |
| `telemetry.sample_ratio` | `NARADA_TELEMETRY_SAMPLE_RATIO` | `1.0` | Decimal from 0.0 to 1.0, the share of new traces sampled |

The OpenAI `base_url` includes `/v1` (`{base_url}/chat/completions`). The
Anthropic `base_url` excludes `/v1`, matching the Anthropic SDKs
(`{base_url}/v1/messages`).

Secrets (`NARADA_GATEWAY_API_KEYS`, `NARADA_OPENAI_API_KEY`,
`NARADA_ANTHROPIC_API_KEY`, and each custom provider's
`NARADA_PROVIDER_<NAME>_API_KEY`) are read only from the environment; placing
them in TOML fails as an unknown field. `telemetry.otlp_headers` is also a secret
(collectors often take a token there): Narada redacts it from `Debug` output
and logs, and you should set it through the environment rather than a file.
`NARADA_STORAGE_POSTGRES_URL` holds database credentials, so it is read only
from the environment: a `postgres_url` key in the TOML `[storage]` table is
rejected, and errors and logs name the variable, never the URL, its host, or
its password. `cluster.*` settings are accepted only with PostgreSQL. Organizations, teams, and virtual keys are
configured in TOML only and hold SHA-256 hashes, not key material (see
[Virtual keys](#virtual-keys)). Model pricing and limits are also TOML only (see
[Metering](#metering) and [Limits and budgets](#limits-and-budgets)) unless
storage is enabled, in which case the database holds them (see
[Storage and management API](#storage-and-management-api)).

> [!WARNING]
> Setting a provider's `base_url` (`providers.openai.base_url`,
> `providers.anthropic.base_url`, or their environment overrides) to a plain
> `http://` URL sends that provider's API key unencrypted. Use `http://` only
> for local providers or tests on a trusted interface.

Narada rejects unreadable selected files, unknown TOML fields, and malformed
or mistyped values. It validates the effective settings after overrides.
See [the example TOML](config/narada.example.toml) and
[environment variable reference](.env.example).

## HTTP endpoints

```sh
curl -i http://127.0.0.1:4000/health
curl -i http://127.0.0.1:4000/ready
curl -i http://127.0.0.1:4000/version
```

| Request | Status | JSON body |
| --- | --- | --- |
| `GET /health` | 200 | `{"status":"ok"}` |
| `GET /ready` | 200 | `{"status":"ready"}` |
| `GET /ready` while unready | 503 | `{"status":"not_ready"}` |
| `GET /version` | 200 | `{"name":"narada","version":"0.1.0"}` |

Narada generates a UUID v4 for each request, replaces any client-supplied
`X-Request-ID`, and returns the generated ID in that header. Gateway
errors include the JSON fields `error.code` and `error.message`. Codes
include `not_found` (404), `method_not_allowed` (405), and
`request_body_too_large` (413). HTTP parsing failures before a request
reaches the router can use the underlying HTTP server's response.

The body limit applies to declared lengths and to bytes as a handler reads
a body. The health, readiness, and version endpoints do not read request
bodies.

On SIGINT or SIGTERM where supported, Narada marks itself unready, stops
accepting new connections, and drains active work. A drain that reaches the
configured deadline emits a warning and ends with a successful exit.

## Chat Completions

`POST /v1/chat/completions` is mounted when OpenAI or Anthropic is enabled.
Each provider is enabled independently: OpenAI is enabled when
`NARADA_OPENAI_API_KEY` is set and at least one gateway key exists, and
Anthropic is enabled when `NARADA_ANTHROPIC_API_KEY` is set and at least one
gateway key exists. A gateway key is either a static key from
`NARADA_GATEWAY_API_KEYS` or a configured virtual key (enabled or not). When neither provider is enabled, `/v1/chat/completions` is not mounted
and returns `404` with `not_found`. At startup, Narada logs an `info` event
`"Inference provider configured"` for each provider with `provider`, `enabled`,
and (when disabled) `missing_settings`. `missing_settings` names
`NARADA_GATEWAY_API_KEYS` only when neither static nor virtual keys exist.

Requests for OpenAI models forward to `{base_url}/chat/completions` as a native
OpenAI passthrough. When Anthropic is also enabled, requests whose `model`
starts with `anthropic/` are translated to Anthropic Messages (see
[Translation](#translation)). Provider capabilities are declared statically per
provider internally and enforced on translated requests; native passthrough
does not parse or validate request bodies.

Clients authenticate with `Authorization: Bearer <gateway key>`, where the
gateway key is a static or virtual key. The examples read one of the configured gateway keys from a client-side `GATEWAY_KEY`
variable.

Non-streaming request:

```sh
curl -i http://127.0.0.1:4000/v1/chat/completions \
  -H "Authorization: Bearer $GATEWAY_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"Hello"}]}'
```

Streaming request (`-N` disables output buffering in `curl`):

```sh
curl -N http://127.0.0.1:4000/v1/chat/completions \
  -H "Authorization: Bearer $GATEWAY_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"Hello"}]}'
```

Request bodies stream unchanged and unparsed up to
`server.max_request_body_bytes`. Client query strings are dropped. Upstream
statuses and bodies pass through unchanged, including OpenAI error responses.

Forwarded request headers (all others, including `authorization`, `cookie`,
`host`, hop-by-hop headers, and `x-forwarded-*`, are dropped):
`content-type`, `accept`, `openai-organization`, `openai-project`,
`openai-beta`, and `idempotency-key`. Narada sets `authorization` with the
provider key, `host` for the upstream authority, and `x-request-id` to
Narada's generated request ID.

Forwarded response headers (`content-length` and hop-by-hop headers are not
copied): `content-type`, `cache-control`, `retry-after`,
`openai-organization`, `openai-processing-ms`, `openai-version`, and any
header starting with `x-ratelimit-`. The upstream `x-request-id` is returned
as `x-upstream-request-id`, while Narada's own ID remains in `x-request-id`.

Gateway-generated error responses for inference use the standard error
envelope (`error.code` and `error.message`):

| Condition | Status | Code |
| --- | --- | --- |
| Missing, malformed, unknown, expired, or disabled gateway API key (includes `WWW-Authenticate: Bearer`) | 401 | `unauthorized` |
| Key not permitted to use the route or model | 403 | `permission_denied` |
| Upstream connection or TLS failure | 502 | `upstream_unavailable` |
| Upstream protocol error before response headers | 502 | `upstream_error` |
| No response headers within `response_header_timeout_seconds` | 504 | `upstream_timeout` |

If an upstream failure occurs after response headers are sent, Narada closes
the client response stream with an error instead of appending a JSON body.

## Messages

`POST /v1/messages` forwards requests to `{base_url}/v1/messages` as a native
Anthropic passthrough. Anthropic is enabled independently when `NARADA_ANTHROPIC_API_KEY` is set and
at least one gateway key (static or virtual) exists. When
disabled, `/v1/messages` is not mounted and returns `404` with `not_found` in
the Narada error envelope.

Clients authenticate with `x-api-key: <gateway key>` (the Anthropic SDK
default) or `Authorization: Bearer <gateway key>`, with exactly one credential
header present. Anthropic SDKs work by setting their base URL to
`http://127.0.0.1:4000` and their API key to a configured gateway key.

Non-streaming request:

```sh
curl -i http://127.0.0.1:4000/v1/messages \
  -H "x-api-key: $GATEWAY_KEY" \
  -H "anthropic-version: 2023-06-01" \
  -H "Content-Type: application/json" \
  -d '{"model":"claude-sonnet-5-5","max_tokens":128,"messages":[{"role":"user","content":"Hello"}]}'
```

Streaming request (`-N` disables output buffering in `curl`):

```sh
curl -N http://127.0.0.1:4000/v1/messages \
  -H "x-api-key: $GATEWAY_KEY" \
  -H "anthropic-version: 2023-06-01" \
  -H "Content-Type: application/json" \
  -d '{"model":"claude-sonnet-5-5","max_tokens":128,"stream":true,"messages":[{"role":"user","content":"Hello"}]}'
```

Request bodies stream unchanged and unparsed up to
`server.max_request_body_bytes`. Image and document inputs can be large;
operators may need to raise `server.max_request_body_bytes` above the 1 MiB
default. Client query strings are dropped. Upstream statuses and bodies pass
through unchanged, including Anthropic error responses and `529` overloaded
responses.

Narada does not add a default `anthropic-version` header: a request without one
reaches Anthropic unchanged and receives Anthropic's own error.

Forwarded request headers (all others, including `authorization`, `x-api-key`,
`cookie`, `host`, hop-by-hop headers, `x-stainless-*`, and `x-forwarded-*`, are
dropped): `content-type`, `accept`, `anthropic-version`, and `anthropic-beta`.
Narada sets `x-api-key` to the provider key, `host` for the upstream authority,
and `x-request-id` to Narada's generated request ID.

Forwarded response headers (`anthropic-organization-id`, `content-length`, and
hop-by-hop headers are not copied): `content-type`, `cache-control`,
`retry-after`, `x-should-retry`, and any header starting with
`anthropic-ratelimit-`. The upstream `request-id` header is returned as
`x-upstream-request-id`, while Narada's own ID remains in `x-request-id`.

### Error formats

Gateway-generated errors on a provider route use that route's error dialect.
Unmatched paths and disabled providers use the `narada` envelope. Native
upstream errors are never rewritten.

| Route | Dialect |
| --- | --- |
| Health, readiness, version, fallback | `narada` |
| `/v1/chat/completions` | `narada` |
| `/v1/messages` | `anthropic` |

The `anthropic` dialect renders
`{"type":"error","error":{"type":"<type>","message":"<message>"}}` with the
same status code and message as the `narada` envelope. `401` responses include
`WWW-Authenticate: Bearer` in both dialects.

| Gateway error | Status | Anthropic `error.type` |
| --- | --- | --- |
| `unauthorized` | 401 | `authentication_error` |
| `permission_denied` | 403 | `permission_error` |
| `method_not_allowed` | 405 | `invalid_request_error` |
| `request_body_too_large` | 413 | `request_too_large` |
| `upstream_unavailable` | 502 | `api_error` |
| `upstream_error` | 502 | `api_error` |
| `no_available_deployment` | 503 | `overloaded_error` |
| `no_deployment` | 503 | `overloaded_error` |
| `upstream_timeout` | 504 | `timeout_error` |

## Translation

OpenAI Chat Completions clients can call Anthropic models through
`POST /v1/chat/completions` by prefixing the model name with `anthropic/`
(for example `anthropic/claude-sonnet-5-5`). Narada strips the `anthropic/`
prefix, translates the request into an Anthropic Messages call to
`{base_url}/v1/messages`, and translates the response or stream back into Chat
Completions format. Messages clients can reach OpenAI-compatible models through an alias
(see [Messages to Chat Completions](#messages-to-chat-completions)).

When Anthropic is disabled, `POST /v1/chat/completions` streams request bodies
to OpenAI unparsed and unbuffered. When Anthropic is enabled, the chat route
buffers the request body (bounded by `server.max_request_body_bytes`; exceeding
it returns `413`) and inspects the top-level `model` field:

- `anthropic/<model>` with a non-empty `<model>` selects translation.
- Any other request (another model, a missing or non-string `model`, or a
  non-object JSON body) is forwarded to OpenAI with its original bytes
  unchanged when OpenAI is enabled, or rejected with `400`
  (`model_not_supported`) when OpenAI is disabled.

Non-streaming example:

```sh
curl -i http://127.0.0.1:4000/v1/chat/completions \
  -H "Authorization: Bearer $GATEWAY_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"anthropic/claude-sonnet-5-5","messages":[{"role":"user","content":"Hello"}]}'
```

OpenAI SDKs work by setting `base_url` to `http://127.0.0.1:4000/v1`, setting
the API key to a configured gateway key, and passing `anthropic/<model>` as the
`model`.

### Parameters and validation

Explicit `null` for an optional field is treated as absent.

Supported parameters:

- `model` (`anthropic/<model>`), `messages` (`system`, `developer`, `user`,
  `assistant`, and `tool` roles; text and `image_url` base64 data URLs or
  `http://`/`https://` URLs; `tool_calls` with JSON-object `arguments` and tool
  results). `system` and `developer` messages are hoisted; consecutive messages
  with the same role are merged; the first non-system message must be `user`.
- `max_completion_tokens` and `max_tokens` (`max_completion_tokens` takes
  precedence; if neither is set, `translation.default_max_tokens` is used).
- `temperature` (`0`–`1`), `top_p` (`0`–`1`), `stop` (string or up to 4
  non-empty strings).
- `stream` and `stream_options` (`include_usage` only; requires `stream: true`).
- `tools` (function tools; missing `parameters` defaults to
  `{"type":"object"}`), `tool_choice` (`"auto"`, `"none"`, `"required"`, or a
  named function), `parallel_tool_calls`, and `user` (mapped to Anthropic
  `metadata.user_id`).

Accepted only with their default values:

- `n` (`1`), `logprobs` (`false`), `presence_penalty` (`0`),
  `frequency_penalty` (`0`), `response_format` (`{"type":"text"}`),
  `modalities` (`["text"]`), and `store` (`false`).

Rejected with `400`:

- Structured output (`response_format` other than `text`), reasoning
  (`reasoning_effort`), documents and files (`file` parts), audio, `name` on
  messages, `function` messages, `strict: true` on tools, non-null `refusal`
  values, `temperature` above `1`, non-default values of accept-only-default
  parameters, and any unknown parameter.

### Response and streaming behavior

- Response metadata: `id` is `chatcmpl-<anthropic id>`, `object` is
  `chat.completion`, `created` is Narada's Unix timestamp, and `model` is the
  prefixed model string sent by the client. Non-text, non-tool blocks (such as
  `thinking`) are dropped.
- Finish reasons: `end_turn`, `stop_sequence`, and `pause_turn` map to `stop`;
  `max_tokens` maps to `length`; `tool_use` maps to `tool_calls`; `refusal`
  maps to `content_filter`.
- Usage: `prompt_tokens` sums Anthropic's `input_tokens`,
  `cache_read_input_tokens`, and `cache_creation_input_tokens`;
  `completion_tokens` is `output_tokens`; `total_tokens` is their sum;
  `prompt_tokens_details.cached_tokens` is `cache_read_input_tokens`.
- Streaming: returns `text/event-stream` with `data: <chunk JSON>\n\n` chunks
  and a final `data: [DONE]\n\n`, translating text deltas, tool-call starts and
  argument deltas, finish reasons, and (when `stream_options.include_usage` is
  `true`) a final usage chunk with `choices: []`. Streams are translated
  incrementally without buffering the whole response; each upstream SSE event
  is bounded to 1 MiB, client disconnect cancels the upstream request, and
  malformed events or truncated streams close the client stream with an error.
- Headers: translated upstream requests do not forward client headers (Narada
  sends `content-type`, `anthropic-version: 2023-06-01`, `x-api-key`, `host`,
  and `x-request-id`). Translated responses return Narada's `content-type` and
  `x-request-id`, plus upstream `retry-after` and `request-id` (as
  `x-upstream-request-id`).

### Translation errors

Errors on the translated path use `{"error":{"code","message","type","param"}}`.
Gateway errors from earlier milestones (`401`, `413`, `502`, `504`) keep the
standard Narada envelope.

| Condition | Status | `code` | `type` | `param` |
| --- | --- | --- | --- | --- |
| Body is not valid JSON or a field has the wrong type or value | 400 | `invalid_request` | `invalid_request_error` | offending field path (for example `messages[2].content`) or `null` |
| Unknown or unsupported parameter, or a non-default value of an accept-only-default parameter | 400 | `unsupported_parameter` | `invalid_request_error` | the field path |
| Request needs an unsupported feature | 400 | `unsupported_feature` | `invalid_request_error` | the field path |
| Non-prefixed model when OpenAI is disabled | 400 | `model_not_supported` | `invalid_request_error` | `model` |
| Anthropic error response (`{"type":"error","error":{"type","message"}}`) | upstream status | the Anthropic error type | the Anthropic error type | `null` |
| Anthropic non-2xx response that is not that JSON shape | 502 | `upstream_error` | `api_error` | `null` |

### Messages to Chat Completions

When an alias that serves `POST /v1/messages` selects a deployment of an OpenAI-dialect
provider, Narada translates the Messages request into Chat Completions and the
JSON or streamed answer back into Messages format.

- `max_tokens` is sent to OpenAI as `max_completion_tokens`, which its reasoning
  models require, and to custom providers as `max_tokens`.
- `thinking` and `redacted_thinking` blocks in the history are left out. The
  request fields `thinking`, `top_k`, `cache_control`, and a tool result's
  `is_error` have no counterpart and are ignored. `metadata.user_id` is sent as
  `user` when it is at most 64 bytes.
- Anthropic-defined tools (such as web search), images inside tool results, and
  other content blocks are rejected with `400 invalid_request_error`.
- An upstream error keeps its status and message and gets the matching
  Anthropic error type. A stream cut off before a finish reason ends with an
  error, not as a complete message.

## Embeddings and Responses

`POST /v1/embeddings` and `POST /v1/responses` are native passthrough routes to
OpenAI-dialect providers, directly or through an alias. They use the same keys,
permissions, limits, retries, and metering as Chat Completions, and are never
translated. They exist only when OpenAI or an OpenAI-dialect custom provider
can serve them.

## Model discovery

`GET /v1/models` returns the configured model aliases visible to the
authenticated key in the OpenAI list format (`{"object":"list","data":[...]}`),
filtered by the caller's organization, team, and key model allowlists and
reflecting live catalog updates. It accepts `Authorization: Bearer <gateway key>`
or `x-api-key: <gateway key>` and is mounted whenever gateway keys exist.

## Response cache

`[cache] enabled = true` keeps successful non-streaming Chat Completions answers
in memory for `ttl_seconds` when the request sets `temperature` to `0`. Entries
are scoped to the caller's team (to the key for static keys, and for all keys
when plugins are configured) and to the applied routing rule, and match only an
identical JSON body. `x-narada-cache` is `HIT` or `MISS`. Clients opt out with
`cache-control: no-store` or `no-cache`.

A hit passes authentication, permissions, and admission, so it counts against
request rates, but it costs nothing and writes no usage event. Answers larger
than `max_entry_bytes` are served uncached. The cache is per process, is never
written to disk, can hold up to `max_entries` × `max_entry_bytes`, and can serve
an answer up to `ttl_seconds` old after an alias is changed. It holds
completions in memory, so leave it off where that is not acceptable.

## Custom providers

Many inference services speak the OpenAI Chat Completions, Anthropic Messages,
Google Gemini, or Amazon Bedrock protocol. Declare one as a custom provider
(optionally starting from a built-in [preset](docs/providers.md)) and name it
in model alias deployments, like `openai` and `anthropic`:

```toml
[providers.custom.groq]
dialect = "openai"                  # "openai", "anthropic", "gemini", or "bedrock"
base_url = "https://api.groq.com/openai/v1"
auth = "bearer"                     # "bearer", "x-api-key", "x-goog-api-key", "aws-sigv4", or "none"
headers = { "x-team" = "gateway" }  # optional static, non-secret headers
connect_timeout_seconds = 10
response_header_timeout_seconds = 600
pool_idle_timeout_seconds = 90
pool_max_idle_per_host = 32

[[models]]
name = "fast"

[[models.deployments]]
provider = "groq"
model = "llama-3.3-70b-versatile"
```

```sh
export NARADA_PROVIDER_GROQ_API_KEY=...  # environment only
```

- **Name**: 1–32 characters from `a–z`, `0–9`, and `_`, starting with a
  letter, and not `openai` or `anthropic`. At most 64 custom providers.
- **Preset** (optional): sets default `dialect`, `base_url`, and `auth` for
  common hosted and local providers (such as `gemini`, `gemini_native`,
  `bedrock`, `qwen`, `ollama`, `vllm`, `groq`, `openrouter`, `deepseek`).
  Explicit TOML fields and `NARADA_PROVIDER_<NAME>_BASE_URL` override the
  preset. See [docs/providers.md](docs/providers.md) for the full preset table.
- **Dialect** selects the protocol: `openai` sends `POST {base_url}/chat/completions`
  (the base URL includes the version path, as for OpenAI); `anthropic` sends
  `POST {base_url}/v1/messages` (the base URL excludes `/v1`); `gemini` calls
  Google Gemini's native `generateContent` / `streamGenerateContent` API;
  `bedrock` calls Amazon Bedrock Runtime `Converse` / `ConverseStream`.
- **Auth**: `bearer` sends `authorization: Bearer <key>`, `x-api-key` sends
  `x-api-key: <key>`, `x-goog-api-key` sends `x-goog-api-key: <key>`,
  `aws-sigv4` signs requests with AWS SigV4, and `none` sends no credential.
  API keys come only from `NARADA_PROVIDER_<NAME>_API_KEY` (the name
  uppercased, for example `NARADA_PROVIDER_GROQ_API_KEY`); with `auth = "none"`
  that variable must be unset, or startup fails. For `aws-sigv4`, set
  `NARADA_PROVIDER_<NAME>_ACCESS_KEY_ID`,
  `NARADA_PROVIDER_<NAME>_SECRET_ACCESS_KEY`, and optionally `_SESSION_TOKEN`
  and `_REGION`.
- **Base URL**: `https`, or `http` only for a loopback host (`localhost`,
  `127.0.0.0/8`, `[::1]`). Override via `NARADA_PROVIDER_<NAME>_BASE_URL`.
- **Headers**: at most 16. Names are valid HTTP header names other than
  hop-by-hop headers, `authorization`, `x-api-key`, `host`, `content-length`,
  and `x-narada-*`, each at most once (case-insensitively). Values are 1–256
  visible ASCII characters, with spaces only between them. Static headers
  replace a forwarded client header or a generated protocol header of the
  same name. They are treated as non-secret configuration but are never
  logged.
- A custom provider is **enabled** when its credentials are set (or
  `auth = "none"`) and gateway access is configured as for the built-in
  providers. Startup fails when an alias names a disabled custom provider,
  naming the missing setting. Requests reach custom providers only through
  model aliases; direct (non-alias) requests still use the built-in providers.

Requests on the route of the provider's dialect pass through natively with
the same fidelity as the built-in provider of that dialect (request and
response header allowlists, upstream request IDs, original statuses and
bodies), using the custom base URL, auth, and headers. On cross-dialect routes,
`/v1/chat/completions` requests are translated to `anthropic`, `gemini`, and
`bedrock` dialect providers (see [Translation](#translation) and
[docs/providers.md](docs/providers.md)), and `/v1/messages` requests are
translated to `openai` dialect providers (see
[Messages to Chat Completions](#messages-to-chat-completions)). Capabilities
are those of the dialect. Usage extraction, pricing (`provider` in
`[[pricing]]` entries may name a custom provider), metering, limits, circuit
breakers, metrics (the `provider` label), and tracing (`narada.provider`) use
the custom name.

Custom providers are configuration only: they are never stored in the
database. Model aliases and price entries, in TOML or in the database, that
name a provider the configuration does not define fail validation with the
entry's path (`stored ` prefixed for the database). `GET /admin/v1/status`
lists them under `custom_providers` with their dialect and whether they are
enabled.

## Routing

Operators can define model aliases in TOML (`[[models]]`) that route requests
to one or more provider deployments with priorities, weights, retries,
fallbacks, and per-deployment circuit breakers. Aliases are configured in TOML
only; there is no environment variable form.

```toml
[[models]]
name = "fast"

[[models.deployments]]
provider = "anthropic"
model = "claude-haiku-5-5"
priority = 0   # lower is tried first; integer 0–100, default 0
weight = 3     # relative share within a priority; integer 1–1000, default 1

[[models.deployments]]
provider = "openai"
model = "gpt-5-mini"
priority = 1
```

Alias validation rules:

- `name`: 1–128 characters from `A–Z`, `a–z`, `0–9`, `.`, `_`, `:`, and `-`,
  unique across aliases. `/` is not allowed, so aliases never collide with the
  `anthropic/` prefix.
- `deployments`: 1–16 entries per alias. `provider` is `openai`, `anthropic`,
  or a configured [custom provider](#custom-providers).
  `model` is 1–256 visible ASCII characters. `priority` is an integer `0`–`100`
  (default `0`). `weight` is an integer `1`–`1000` (default `1`). Unknown
  fields are rejected.
- Startup requires every deployment's provider to be enabled. Otherwise startup
  fails with an error naming the alias and the missing setting
  (for example `NARADA_OPENAI_API_KEY`, `NARADA_ANTHROPIC_API_KEY`, or
  `NARADA_PROVIDER_<NAME>_API_KEY`), without values.

### Model resolution and eligibility

On both inference routes, Narada resolves the request's top-level `model` in
this order:

1. Exact match against a configured alias name → **routed**.
2. On `/v1/chat/completions`, `anthropic/<model>` → **direct translation**
   (one attempt, no circuit breaker).
3. Otherwise → **direct native** passthrough (one attempt, no circuit breaker,
   original bytes).

Eligible deployments for a routed request depend on the route:

| Route | `openai` dialect | `anthropic` dialect | `gemini` / `bedrock` dialect |
| --- | --- | --- | --- |
| `/v1/chat/completions` | native passthrough | translation | translation |
| `/v1/messages` | translation | native passthrough | not eligible |
| `/v1/embeddings`, `/v1/responses` | native passthrough | not eligible | not eligible |

If an alias has no eligible deployment for the route, Narada responds `400`: on
`/v1/chat/completions`, code `model_not_supported` with `param: "model"` in the
translation error shape; on `/v1/messages`, Anthropic `invalid_request_error`
with the message `"Model is not supported on this route"`.

### Buffering and body rewriting

A route buffers and parses the request body, bounded by
`server.max_request_body_bytes`, only when it needs to inspect `model`: on
`/v1/chat/completions` always (see [OpenAI stream usage](#openai-stream-usage))
and on `/v1/messages` when any alias has an eligible deployment (`anthropic` or
`openai` dialect), or when model allowlists, token/cost limits, or plugins
require inspection. Otherwise the `/v1/messages` route streams request bodies
unbuffered.

For a routed native attempt, Narada replaces only the top-level `model` field
with the deployment's `model` and re-serializes the JSON (field order and
whitespace may change; values do not). Translated attempts decode once and
re-encode with the deployment model. The response's `model` field is not
rewritten on native attempts; translated responses report the alias the client
sent.

### Attempt plan, retries, and fallbacks

For each routed request, Narada builds an ordered plan from the eligible
deployments:

1. Exclude deployments whose circuit breaker is **open**. A **half-open**
   deployment stays in the plan; when its turn comes, the attempt is made only
   if this request wins the single probe permit, and is skipped otherwise.
2. Order the remaining deployments by the alias `strategy` (see
   [Routing strategies](#routing-strategies)). The default, `priority`, groups
   them by `priority` ascending and orders each group by weighted random
   sampling without replacement using `weight`.
3. Try deployments in plan order. If the plan is exhausted before
   `routing.max_attempts` attempts have been made, cycle from the first
   deployment until `routing.max_attempts` total attempts are reached.
4. Before repeating a deployment this request has already tried, wait
   `min(250 ms × 2^(n−1), 2 s)`, where `n` counts repeats of that deployment.
   A different deployment is tried immediately.

If step 1 leaves no available deployment, Narada responds `503` with gateway
error `no_available_deployment` (message `"No deployment is currently available"`;
Anthropic dialect type `overloaded_error`) without contacting any upstream.

An attempt fails retryably only before any response byte has been sent to the
client, when:

- the transport reports a connect error, a response-header timeout, or a
  protocol error before headers; or
- the upstream status is `429`, `500`, `502`, `503`, `504`, or `529`.

Retryable failures drop the upstream response unread and move to the next
attempt. Any other status (including other `4xx` responses) is final and
returned to the client. When attempts are exhausted, the last outcome is
returned. Once response headers have been sent, Narada never retries; a later
stream failure closes the stream as before.

> [!WARNING]
> Retries can execute a request more than once at a provider, which can cause
> duplicate billing or side effects. Requests are retried as sent; clients that
> need idempotency should send `idempotency-key` (forwarded on native OpenAI
> attempts).

### Circuit breakers

Narada maintains one in-memory circuit breaker per deployment identity
(`provider`, `model`), shared across all aliases that reference it and reset on
restart:

- **Closed**: counts consecutive retryable failures and resets the count on any
  final outcome. Opens at `routing.breaker_failure_threshold` consecutive
  failures.
- **Open**: skipped by plans for `routing.breaker_cooldown_seconds`, then
  transitions to **half-open**.
- **Half-open**: allows at most one in-flight probe request. A final outcome
  closes the breaker; a retryable failure reopens it for another cooldown. If
  the probe request is cancelled before an outcome, the permit is released
  without changing state.

### Routing logs

Each upstream attempt emits the existing upstream-exchange `info` event. On
routed requests, it adds `alias`, `deployment_model`, and `attempt` (1-based).
Circuit breaker transitions log `warn` (`"Deployment circuit opened"`) and
`info` (`"Deployment circuit closed"`) with `provider` and `deployment_model`.
Unmatched client `model` values, request bodies, and API keys are never logged.

### Routing strategies

An alias may set `strategy` (default `priority`). Every strategy skips
deployments with open breakers, retries follow the computed order, and
`routing.max_attempts` applies unchanged.

| Strategy | Order of deployments for one request |
| --- | --- |
| `priority` | Priority tiers, weighted random within a tier |
| `least_latency` | Ascending exponentially weighted moving average (α = 0.2) of upstream response-header latency; deployments without a sample first, in configuration order; ties by priority |
| `least_in_flight` | Ascending attempts in flight; ties by priority, then weighted random |
| `cost` | Ascending estimated cost of this request (the [estimate](#estimates) priced with each deployment's current price entry); unpriced deployments last; ties by priority |

Latency and in-flight statistics are kept per node, per (`provider`,
`model`), in memory. Like breakers, they are shared by aliases and kept across
management changes while an alias keeps a deployment of that provider and
model; they reset on restart and are not shared between cluster nodes. A
latency sample is taken whenever response headers arrive, whatever the
status. An attempt counts as in flight from when it is sent until its usage
event is emitted.

```toml
[[models]]
name = "fast"
strategy = "least_latency"   # priority | least_latency | least_in_flight | cost

[[models.deployments]]
provider = "anthropic"
model = "claude-haiku-5-5"
tags = ["eu", "premium"]     # up to 16; 1–32 characters from a–z, 0–9, '-', '_'

[[models.deployments]]
provider = "openai"
model = "gpt-5-mini"
tags = ["us"]

# Rules are evaluated in order; the first whose conditions all match applies.
[[models.rules]]
when = { organization = ["acme"], team = ["search"] }
require_tags = ["eu"]

[[models.rules]]
when = { header = { name = "x-narada-route-tier", values = ["premium"] } }
require_tags = ["premium"]
```

#### Tags and routing rules

- `tags` on a deployment: at most 16 unique tags, each 1–32 characters from
  `a–z`, `0–9`, `-`, and `_`.
- `rules` on an alias: at most 32, evaluated in order; the first rule whose
  conditions all match applies. `when` sets at least one of `organization`,
  `team`, `key_id` (each a list of 1–1000 ids, matched against the virtual
  key's organization, team, and id; static keys match none of them) and
  `header` (`{ name, values }`: `name` is `x-narada-route-` followed by 1–48
  characters from `a–z`, `0–9`, and `-`; `values` is a list of 1–32 exact,
  case-sensitive values of 1–256 visible ASCII characters; any value of the
  request header may match). `require_tags` lists 1–16 tags.
- The applied rule restricts the alias to the deployments carrying all of its
  `require_tags`, ordered by the alias strategy. When no rule matches, the
  alias is unrestricted.
- When a rule matches but no deployment of the alias carries its tags, Narada
  responds `503` with code `no_deployment` (message `"No deployment matches
  the routing rules"`; Anthropic dialect type `overloaded_error`) before
  admission, so no limit is consumed and no upstream is contacted. Token and
  cost estimates of aliased requests price only the deployments the applied
  rule admits.
- Headers starting with `x-narada-` are never forwarded upstream, on any
  path, and their values are never logged, put in spans, or used as metric
  labels.
- Usage events of routed attempts carry `rule`: the zero-based index of the
  applied rule, or `null`. Stored usage events keep it in the `rule` column.

`strategy`, `tags`, and `rules` are part of the alias in TOML, the database,
and the management API, where responses always include `strategy` and `rules`.
Invalid values are rejected with the path of the field, such as
`models[0].rules[1].when.header.name`. The dashboard shows them read-only and
keeps them when an alias is edited there.

## Virtual keys

Operators can define organizations, teams, and virtual API keys in TOML.
Each key belongs to one team in one organization. Tenancy is configured in
TOML only; there is no environment variable form. Narada stores only the
SHA-256 hash of each key. Without storage, changes require a restart; there is
no hot reload. With [storage](#storage-and-management-api), the management API
changes keys without a restart.

```toml
[[organizations]]
id = "acme"
# routes = ["chat_completions", "messages"]
# models = ["fast", "anthropic/*", "gpt-5*"]

[[organizations.teams]]
id = "search"
models = ["fast"]

[[organizations.teams.keys]]
id = "search-prod-2026-12"
sha256 = "<64 lowercase hex characters>"
# expires_at = 2027-03-01T00:00:00Z
# disabled = false
```

Validation rules (startup fails with a path-named error that never contains a
value, for example `invalid organizations[0].teams[1].keys[0].sha256; expected
64 lowercase hexadecimal characters`):

- `organizations`: 0–1000 entries. `id`: 1–64 characters from `a–z`, `0–9`,
  `-`, and `_`, unique among organizations.
- `teams`: 0–1000 per organization. `id`: same characters, unique within its
  organization.
- `keys`: 0–1000 per team. `id`: 1–128 characters from `a–z`, `0–9`, `-`, `_`,
  and `.`, unique across the whole configuration. It is the key's public
  identifier and appears in logs. `sha256`: exactly 64 lowercase hexadecimal
  characters, unique across the whole configuration. `expires_at`: optional
  TOML offset date-time; a local date-time without an offset is rejected.
  `disabled`: optional boolean, default `false`.
- `routes`: optional, 1–2 unique entries from `chat_completions` and
  `messages`.
- `models`: optional, 1–64 unique patterns. A pattern is 1–256 visible ASCII
  characters. `*` may appear only as the last character and matches any suffix;
  `*` alone matches every model. There are no other wildcards.
- Unknown fields are rejected at every level.

### Generating and hashing keys

`narada keys generate` prints a new key on the first line and its SHA-256 on
the second line, and writes nothing else to standard output. The key is `nk_`
followed by 64 lowercase hexadecimal characters from 32 bytes of the operating
system's random source. `narada keys hash` reads one key from standard input
(one trailing newline is ignored), validates it like a static key (16–256
visible ASCII characters), and prints its SHA-256. Invalid input exits
non-zero with a message that does not contain the input. Neither command loads
the server configuration.

```sh
narada keys generate
# nk_<64 lowercase hex characters>
# <64 lowercase hex characters>

printf '%s\n' "$KEY" | narada keys hash
# <64 lowercase hex characters>
```

Give the key to the client and put only the second line in `sha256`. The
`sha256` is the digest of the full key string exactly as the client sends it.
Any key that `Authorization: Bearer` or `x-api-key` can carry may be a virtual
key; the `nk_` prefix is a convention. Prefer generated keys, which have
256 bits of randomness.

### Rotation

Narada rotates keys through overlapping keys:

1. Add the new key to the team next to the old one and restart.
2. Move clients to the new key.
3. Set `expires_at` or `disabled = true` on the old key, or remove it, and
   restart.

A key whose `expires_at` is at or before the current time, or that is
disabled, does not authenticate.

### Static keys

Keys from `NARADA_GATEWAY_API_KEYS` keep their format and behavior and remain
unrestricted. They have the principal `key_id` `static` with no organization or
team. Inference providers require at least one static key or at least one
virtual key.

### Permissions

A request is allowed only if every level (organization, team, key) that sets
`routes` lists the route, and every level that sets `models` has a pattern that
matches the request's model. A level that does not set a list does not
restrict. Policies therefore intersect: a team or key can narrow its
organization's permissions but never widen them.

- `/v1/chat/completions` is the route `chat_completions` and `/v1/messages` is
  `messages`. Route checks happen before the body is read.
- Model checks use the client's top-level `model` string exactly as sent (an
  alias, an `anthropic/<model>` name, or a native model), before alias
  resolution or translation. Alias names, not their deployment models, are what
  patterns match. When any level of the key's policy sets `models`, a request
  whose body is not a JSON object or has no top-level string `model` is denied.
- Denied requests never contact a provider.

### Authentication and permission errors

An unknown, expired, or disabled key returns the existing `401 unauthorized`
with the existing message in the route's error dialect; the client cannot
distinguish the three. Credentials are stripped before forwarding, as for
static keys. A permission denial returns `403` with gateway error code
`permission_denied` and the message `"API key is not permitted to use this
route"` or `"API key is not permitted to use this model"`. On `/v1/messages`
the error type is `permission_error`.

### Buffering

A route buffers the request body, bounded by `server.max_request_body_bytes`,
when its routing rules require it (see [Buffering and body
rewriting](#buffering-and-body-rewriting)) or when any configured
organization, team, or key sets `models`. Otherwise it keeps streaming request
bodies unbuffered. The model check uses the buffered body, and the body is not
parsed twice when routing also needs it.

### Access logs

The `HTTP request completed` event adds `key_id`, `organization`, and `team` when
the request authenticated with a key; static keys log `key_id` `static` with
no organization or team. Identifiers come from configuration and are not
secrets. A permission denial logs an `info` event `"Request denied"` with
`request_id`, `key_id`, and `reason` (`route` or `model`); the model value is
never logged. Startup logs an `info` event `"Virtual keys configured"` with
the counts of organizations, teams, keys, and expired or disabled keys. Key
material and key hashes are never logged.

## Metering

Narada accounts for the tokens and cost of every upstream attempt, attributes
them to the request's principal, and emits versioned usage events to the
structured logs and, optionally, to a bounded rotating JSONL file. It uses
only what providers report: there are no tokenizers or token estimates, and
costs are in USD. Limits and budgets build on these
costs (see [Limits and budgets](#limits-and-budgets)), and
[storage](#storage-and-management-api) makes usage queryable.

### Pricing

Prices are configured in TOML only, as `[[pricing]]` entries (0–10000):

```toml
[[pricing]]
provider = "openai"            # openai | anthropic | a custom provider
model = "gpt-5-mini*"          # exact, or a prefix ending in '*'
effective_from = 2026-01-01T00:00:00Z
input_per_million = "0.25"     # USD per 1M uncached input tokens
output_per_million = "2.00"
# cache_read_per_million = "0.025"   # default: input_per_million
# cache_write_per_million = "0.3125" # default: input_per_million
```

`model` follows the virtual key pattern rules (1–256 visible ASCII characters,
`*` only as the last character). `effective_from` is a TOML offset date-time
at or after `1970-01-01T00:00:00Z`. Prices are decimal strings with up to six
fractional digits, at most `1000000`, and no sign or exponent. The tuple
(`provider`, `model`, `effective_from`) must be unique, and unknown fields are
rejected. Validation errors name the offending path and never include values.

Narada stores each price as integer picodollars per token (USD per million
tokens × 10⁶) and computes cost as the sum of each counter times its price in
`u128` picodollars. It never uses floating point, so costs are exact and
large counts do not overflow. `cost_usd` is a decimal string with trailing
zeros trimmed and at least one fractional digit (for example `"0.0"` or
`"0.000325"`).

Lookup uses the attempt's provider and the model the provider reported. An
entry applies only when its `effective_from` is at or before the attempt's
start time; entries not yet in effect are ignored. Among applicable entries,
the longest pattern wins (an exact model beats a prefix), then the latest
`effective_from`. `pricing_version` is the chosen entry's `effective_from` in
RFC 3339 UTC. When usage or pricing is unknown, `cost_usd` and
`pricing_version` are `null`.

### Usage extraction

Narada observes each upstream response body in the provider's native format,
before any translation, while it streams to the client. Observation does not
change the bytes the client receives, except for the OpenAI stream behavior
below. Usage has four counters: `input_tokens` (uncached input),
`output_tokens`, `cache_read_tokens`, and `cache_write_tokens`.

- **OpenAI:** `usage.prompt_tokens`, `usage.completion_tokens`, and
  `usage.prompt_tokens_details.cached_tokens` (cache read). `input_tokens` is
  `prompt_tokens` minus `cached_tokens`, saturating at zero. Streams use the
  chunk that carries a non-null `usage`. Cache writes are always zero.
- **Anthropic:** `usage.input_tokens`, `usage.output_tokens`,
  `usage.cache_read_input_tokens`, and `usage.cache_creation_input_tokens`.
  Streams use `message_start.message.usage`, then each `message_delta.usage`;
  these are cumulative, so later values replace earlier ones per field.
- **OpenAI Responses:** `usage.input_tokens`, `usage.output_tokens`, and
  `usage.input_tokens_details.cached_tokens`.
- **Gemini:** `usageMetadata`. Output is `candidatesTokenCount` plus
  `thoughtsTokenCount`, because thinking is billed as output.
- **Bedrock:** `usage` with its cache read and write counters. Bedrock names no
  model in responses, so the recorded `model` is `null` and pricing matches the
  deployment's configured model.

The recorded `model` is the one the provider reports in the response, if it
is 1–256 visible ASCII characters, and otherwise `null`. Narada never records
the model string the client sent. JSON bodies are observed up to 16 MiB and
streams use the SSE parser's 1 MiB per-event limit. Beyond those bounds, or
on unparsable data, usage is `null` and the response still passes through
unchanged. Non-2xx responses are observed the same way, though they usually
carry no usage.

### OpenAI stream usage

OpenAI streams report usage only when the request sets
`stream_options.include_usage`. For `/v1/chat/completions` requests that
Narada sends natively to OpenAI with `"stream": true` (direct or routed),
Narada always sets `stream_options.include_usage = true` in the upstream body
and keeps other `stream_options` fields. If the client did not itself set it
to `true`, Narada removes the usage chunk (a chunk with empty `choices` and a
non-null `usage`) before the stream reaches the client. Other chunks pass
through unchanged, but they may carry `"usage": null`, as OpenAI documents for
this option. Because Narada must inspect and rewrite the body, the chat route
now always buffers request bodies, within `server.max_request_body_bytes`. The
`/v1/messages` route keeps its existing buffering rules, because Anthropic
always reports usage.

### Usage events

Narada emits one event per upstream attempt that received response headers.
That covers direct, translated, and routed attempts, including retryable
failures. Transport failures that produce no response emit none. Narada emits
the event once, when the response body finishes, fails, or is dropped (for
example when the client disconnects).

```json
{"type":"usage","version":1,"timestamp":"2026-12-10T12:00:00.123Z",
 "request_id":"…","attempt_id":"…","attempt":1,
 "key_id":"search-prod","organization":"acme","team":"search",
 "route":"chat_completions","provider":"anthropic","mode":"translated",
 "alias":"fast","deployment_model":"claude-haiku-5-5","rule":null,"model":"claude-haiku-5-5",
 "status":200,"stream":true,"outcome":"completed",
 "usage":{"input_tokens":12,"output_tokens":40,"cache_read_tokens":0,"cache_write_tokens":0},
 "cost_usd":"0.000215","pricing_version":"2026-01-01T00:00:00Z"}
```

| Field | Meaning |
| --- | --- |
| `type`, `version` | Always `"usage"` and the schema version (`1`) |
| `timestamp` | Event time, RFC 3339 UTC with milliseconds |
| `request_id`, `attempt_id`, `attempt` | The request's UUID, the attempt's UUID, and the 1-based attempt number (direct requests have one attempt, numbered 1) |
| `key_id`, `organization`, `team` | The authenticated principal; `organization` and `team` are `null` for static keys, whose `key_id` is `"static"` |
| `route`, `provider`, `mode` | The inference route, the upstream provider, and `native` or `translated` |
| `alias`, `deployment_model`, `rule` | Present only on routed attempts; `rule` is the zero-based index of the applied [routing rule](#tags-and-routing-rules), or `null` |
| `model` | The model the provider reported, or `null` |
| `status`, `stream` | The upstream status and whether the request streamed |
| `outcome` | `completed` when the body ended normally; `incomplete` for an upstream body error, a client disconnect, or a retryable response that routing discarded unread. Partial stream usage is still reported |
| `usage` | The four counters, or `null` when unknown |
| `cost_usd`, `pricing_version` | See [Pricing](#pricing); `null` when unknown |

Every event is also logged at `info` as `"Usage recorded"`, with the same
fields flattened (`usage` becomes four fields). The upstream-exchange log
events carry `attempt_id`, which joins them to the usage event. Prompts,
completions, keys, and client model strings never appear in events.

A client can attribute a request with an `x-narada-tag` header (or
`x-narada-user`): 1 to 64 characters from `A-Z`, `a-z`, `0-9`, and `._:@/-`.
Invalid values are ignored. The value appears as `tag` in log events, the usage
file, and webhooks. It is not stored in the database or available in usage
queries, and it is logged, so do not put secrets in it.

### Usage file

Set `metering.usage_log_path` to also append each event to a file as one JSON
line. Narada opens the file at startup in append mode and creates it with
mode `0600` on Unix. Startup fails if it cannot open the file.

One writer task receives events through a bounded queue
(`metering.usage_queue_capacity`). When the queue is full, Narada drops the
event from the file, never from the log, and logs a `warn` event
`"Usage events dropped"` with a `dropped` count, at most once per minute.
Request traffic is never blocked.

Before a write would make the file exceed `metering.usage_log_max_bytes`, the
writer rotates it: `path.(n-1)` becomes `path.n`, down to `path` becoming
`path.1`, and files beyond `metering.usage_log_max_files` are deleted. Write
errors log a `warn` without paths and drop the event. On shutdown the writer
drains the queue and flushes within the shutdown grace period. Without
[storage](#storage-and-management-api), the file is the record of usage; collect
it with your own log tooling.

## Limits and budgets

Narada enforces request rates, token rates, concurrency, spend budgets, and
token quotas for virtual keys, their teams, and their organizations. A request
must fit the limits of every level that sets them. Static gateway keys are
never limited. Rate buckets and concurrency are in memory per process; budget
and quota spend persist when [storage](#storage-and-management-api) is
enabled.

### Configuration

Each organization, team, and key may have a `limits` table (TOML only). Every
field is optional:

```toml
[[organizations]]
id = "acme"

[organizations.limits]
requests_per_minute = 600
tokens_per_minute = 200000
max_concurrent_requests = 20
budget_usd = "500.00"
budget_period = "monthly"      # daily | monthly | total (default monthly)
token_quota = 50000000
token_quota_period = "monthly" # daily | monthly | total (default monthly)

[[organizations.teams]]
id = "search"

[organizations.teams.limits]
budget_usd = "100.00"
budget_period = "daily"

[[organizations.teams.keys]]
id = "search-prod"
sha256 = "0000000000000000000000000000000000000000000000000000000000000001"

[organizations.teams.keys.limits]
requests_per_minute = 60
max_concurrent_requests = 4
```

| Field | Bounds |
| --- | --- |
| `requests_per_minute` | Integer 1–1000000 |
| `tokens_per_minute` | Integer 1–1000000000 |
| `max_concurrent_requests` | Integer 1–100000 |
| `budget_usd` | Decimal string greater than zero and at most 1000000000 |
| `token_quota` | Integer 1–1000000000000 |

`budget_period` and `token_quota_period` are allowed only alongside
`budget_usd` and `token_quota`. Periods are UTC calendar days and months;
`total` never resets. Narada rejects unknown fields and out-of-range values at
startup with errors that name the path but not the value.

### Estimates

Before contacting a provider, Narada estimates the request:

- Input tokens: `ceil(body_bytes / 4)` of the client request body.
- Output tokens: the request's `max_completion_tokens` or `max_tokens` when
  present and positive, otherwise `limits.default_output_tokens`.
- Estimated tokens: input plus output.
- Estimated cost: input tokens times the highest input price plus output tokens
  times the highest output price among the pricing entries that could apply (the
  deployments of an alias, or the requested model for a direct request). It is
  zero when no price applies.

### Admission

After authentication and authorization, and before routing, Narada checks every
level that sets limits, in the order key, team, organization. Admission is
all-or-nothing: if any check fails, everything acquired for the request is
released and the request is rejected without contacting a provider.

- Concurrency: a slot is held until the response body finishes or is dropped,
  or until the request fails before a response.
- Requests and tokens per minute: token buckets whose capacity equals the
  per-minute limit, refilled continuously at the limit divided by 60 seconds. A
  request takes one request token and its estimated tokens; an estimate larger
  than the capacity is clamped to the capacity.
- Budgets and quotas: the request reserves its estimated cost and tokens in the
  current period. Admission fails if spend, outstanding reservations, and the new
  reservation would exceed the limit.

### Reservations and reconciliation

Each upstream attempt's metering completion hook reports usage and cost. When
the request finishes, actual tokens (summed over all attempts) and actual cost
replace the reservations in the budget and quota of the period in which the
request was admitted. Token buckets are corrected by the difference between
actual and estimated tokens: refunds are capped at the capacity, and overruns
may drive a bucket negative, delaying later requests.

- If an attempt's usage is unknown, its share keeps the reservation as spent. If
  cost is unknown but tokens are known, the cost reservation is kept as spent.
- A request that never reached a provider (for example, translation validation
  rejected it) releases its reservations with nothing spent.
- A request that contacted a provider but recorded no usage (for example, every
  attempt failed in transport) keeps its estimate as spent.
- Reservations are released exactly once, including on client disconnect.

### Limit errors

Rejections return `429` and never reach a provider:

| Code | Message | `retry-after` |
| --- | --- | --- |
| `rate_limited` | `Rate limit exceeded` | Seconds until enough bucket capacity, rounded up, at least 1 |
| `concurrency_limited` | `Too many concurrent requests` | `1` |
| `budget_exceeded` | `Budget exceeded` | Seconds until the period ends (omitted for `total`) |
| `quota_exceeded` | `Token quota exceeded` | Seconds until the period ends (omitted for `total`) |

Responses use the route's error dialect; on `/v1/messages` the error type is
`rate_limit_error` for all four codes.

### Buffering and operation

Limits that use tokens or cost (`tokens_per_minute`, `budget_usd`,
`token_quota`) need the request body, so a route buffers it, bounded by
`server.max_request_body_bytes`, when any configured level sets one of them.

Token buckets and concurrency counts reset on restart. Budget and quota spend
reset on restart too unless storage is enabled, in which case they are rebuilt
from stored usage (see [Persisted usage and budgets](#persisted-usage-and-budgets)).
State is not shared across replicas, so each replica enforces its own copy:
divide limits across replicas. Budgets are guard rails
built on estimates and provider-reported usage, not billing records.

Rejections log an `info` event `"Request limited"` with `request_id`, `key_id`,
`level` (`key`, `team`, or `organization`), and `limit` (the code). Counter
values and configured limits are not logged. Startup logs `"Limits configured"`
with the number of levels that set limits, when any do.

## Storage and management API

Storage is optional. Without `storage.sqlite_path`, Narada behaves as
described in the earlier sections: tenancy, aliases, and pricing come from
TOML and change only on restart. With it, Narada keeps them in an embedded
SQLite database (bundled SQLite, no system library), and a management API
changes them without a restart. Provider credentials, base URLs, and transport
and routing settings stay in TOML and the environment; the database never holds
key material, only key hashes.

### Enabling storage

```toml
[storage]
sqlite_path = "/var/lib/narada/narada.db"
# usage_retention_days = 90

[[admin.keys]]
id = "ops"
sha256 = "0000000000000000000000000000000000000000000000000000000000000003"
```

Narada creates the file if it is missing (mode `0600` on Unix; the parent
directory must exist), enables WAL, and applies embedded migrations at startup.
It refuses a database written by a newer version. The database is
authoritative: with `storage.sqlite_path` set, `serve` fails if the TOML
`organizations`, `models`, or `pricing` sections are non-empty, naming the
section and pointing to `narada db import`. Narada never merges the two
sources. Edit the database only through the API while Narada runs. With
storage, a provider is enabled by its credentials plus either a static gateway
key or storage, since virtual keys may be created later through the API.

### Importing TOML

`narada db import --config narada.toml` loads the configuration, opens the
database, and copies the TOML `organizations`, `models`, and `pricing` into an
empty catalog in one transaction with one `catalog.import` audit row. It
refuses if the database already has catalog rows and prints the counts. Then
remove those sections from the TOML before running `serve`.

### Backup and restore

```sh
narada db backup --config narada.toml /backups/narada-2026-12-10.db
```

The backup uses SQLite's online backup, so it is consistent while Narada runs.
The copy has mode `0600`, and Narada refuses to overwrite an existing file. To
restore, stop Narada and replace the database file with the backup.

### Admin listener and keys

The management API is served on a separate listener, `127.0.0.1:9090` by
default, never on the inference port. It runs whenever at least one admin key
is configured, with or without storage. Without `storage.sqlite_path`, the
management, usage, and audit paths answer `409 storage_disabled` for every
method, while `/metrics`, `GET /admin/v1/status`, and the
[dashboard](#dashboard) still work. Admin keys are generated like
virtual keys with `narada keys generate`; configure only the hash. An admin
key `id` is 1–64 characters from `a–z`, `0–9`, `-`, and `_`; ids and hashes are
unique, and an admin key may not equal a virtual or static gateway key. Gateway keys are
never accepted on the admin listener, and admin keys never authenticate
inference. From the environment:
`NARADA_ADMIN_KEYS=ops:<sha256>,ci:<sha256>`.

Requests authenticate with `Authorization: Bearer <admin key>`. Requests with a
body need `content-type: application/json` and are limited to 1 MiB. Every
admin response, including errors and the dashboard's assets, carries
`x-content-type-options: nosniff` and `cache-control: no-store`. Failed
authentications are throttled per client address (see [Hardening](#hardening)).

### Endpoints

All paths are under `/admin/v1` and use JSON. Fields use the TOML names;
`expires_at` and `effective_from` are RFC 3339 (responses use UTC with `Z`).
Responses include `created_at` and `updated_at`; absent optional fields are
`null`. Lists are wrapped in an object named after the collection (for example
`{"organizations":[...]}`) and ordered by id (aliases by name, pricing by
entry id). Query parameters other than those documented below are rejected
with `400`.

| Method and path | Purpose |
| --- | --- |
| `GET /organizations` | List organizations (without teams) |
| `POST /organizations` | Create (`id`, optional `routes`, `models`, `limits`) |
| `GET`, `PATCH`, `DELETE /organizations/{org}` | Read, update, delete (409 if it has teams) |
| `GET`, `POST /organizations/{org}/teams` | List, create |
| `GET`, `PATCH`, `DELETE /organizations/{org}/teams/{team}` | Read, update, delete (409 if it has keys) |
| `GET`, `POST /organizations/{org}/teams/{team}/keys` | List, create |
| `GET`, `PATCH`, `DELETE /keys/{key_id}` | Read, update, delete |
| `GET /models`; `PUT`, `GET`, `DELETE /models/{name}` | Aliases with deployments; `PUT` creates or replaces |
| `GET`, `POST /pricing`; `DELETE /pricing/{id}` | Price entries; replace one by adding a newer `effective_from` |
| `GET /usage` | Aggregated usage |
| `GET /audit` | Audit events, newest first |
| `GET /status` | Version, uptime, storage state, enabled providers, custom providers with their dialect, and catalog counts (works without storage) |

`POST` returns `201` and `DELETE` returns `204`. `PUT /models/{name}` returns
`201` when it creates the alias and `200` when it replaces it; the body's
`name` may be omitted and must otherwise match the path. `PATCH` replaces only the
fields present in the body, and `null` clears an optional field (`routes`,
`models`, `limits`, `expires_at`). Ids are immutable. Pricing entries are
immutable.

Creating a key without `sha256` makes Narada generate one (`nk_` plus 64 hex
characters) and return it once as `key` in the `201` response (like every
admin response, with `cache-control: no-store`). With `sha256`, Narada stores the given hash.
Afterward, responses show only `sha256_prefix`, the first 8 hex characters.
Key material and hashes appear in no response after creation, log, or audit
row.

### Examples

The values below are placeholders. `$ADMIN_KEY` is an admin key whose hash is
configured in `admin.keys`.

```sh
A=http://127.0.0.1:9090/admin/v1
H='content-type: application/json'
AUTH="authorization: Bearer $ADMIN_KEY"

# Create an organization, a team, and a key (the key is returned once).
curl -sS -H "$AUTH" -H "$H" -d '{"id":"acme"}' "$A/organizations"
curl -sS -H "$AUTH" -H "$H" -d '{"id":"search"}' "$A/organizations/acme/teams"
curl -sS -H "$AUTH" -H "$H" -d '{"id":"search-prod"}' \
  "$A/organizations/acme/teams/search/keys"
# {"id":"search-prod","sha256_prefix":"1a2b3c4d","key":"nk_<64 hex>",...}

# Set limits on the key; null would clear them.
curl -sS -X PATCH -H "$AUTH" -H "$H" \
  -d '{"limits":{"requests_per_minute":60,"budget_usd":"25.00","budget_period":"daily"}}' \
  "$A/keys/search-prod"

# Create or replace a model alias.
curl -sS -X PUT -H "$AUTH" -H "$H" \
  -d '{"deployments":[{"provider":"openai","model":"gpt-5-mini"}]}' \
  "$A/models/fast"

# Usage for December 2026 by team.
curl -sS -H "$AUTH" \
  "$A/usage?from=2026-12-01T00:00:00Z&to=2027-01-01T00:00:00Z&group_by=team"
```

Changes take effect on the next inference request. An alias is accepted only
when its providers are enabled.

### Usage and audit queries

`GET /usage` accepts `from`, `to`, `group_by`, `organization`, `team`, and
`key_id`. `from` and `to` are RFC 3339 and default to the current UTC month;
the range is `[from, to)`, `to` must be after `from`, and it spans at most 366
days. `group_by` is `organization` (default), `team`, `key`, `provider`,
`model`, or `day`. The response is `{"from","to","group_by","rows":[...],"truncated"}`,
where each row has the group fields plus `requests`, `attempts`,
`input_tokens`, `output_tokens`, `cache_read_tokens`, `cache_write_tokens`,
`cost_usd` (formatted as in [Metering](#metering)), and `unpriced_attempts`.
It returns at most 10000 rows, in group order; `truncated` is `true` when more
groups matched.

`GET /audit` returns `{"events":[...],"next_before"}`, newest first. Each
event has `id`, `timestamp`, `actor`, `action`, `target` (`type` and `id`), and
`fields`. `limit` is 1–500 (default 100); pass `next_before` as `before` to
get the next page (it is `null` on the last page).

### Errors

Errors use the gateway format `{"error":{"message","type","code"}}`. Malformed
JSON, wrong types, and unknown fields return `400`; a field that fails
validation returns `422`. Every admin path, including unknown ones, requires an
admin key.

| Status | Code | Cause |
| --- | --- | --- |
| 400, 422 | `invalid_request` | Invalid body or query; the message names the path, never the value |
| 401 | `unauthorized` | Missing, unknown, or non-admin credential |
| 404 | `not_found` | Unknown entity or route |
| 405 | `method_not_allowed` | Method not supported by the route |
| 408 | `request_timeout` | The body did not arrive within `server.request_body_timeout_seconds` |
| 409 | `conflict` | Duplicate id or hash, deleting a non-empty organization or team, or an alias whose provider is not enabled |
| 409 | `storage_disabled` | A catalog, usage, or audit path without storage |
| 409 | `catalog_conflict` | With PostgreSQL, other nodes changed the catalog during three attempts; retry |
| 413 | `payload_too_large` | Body over 1 MiB |
| 415 | `unsupported_media_type` | Body without `content-type: application/json` |
| 429 | `rate_limited` | Too many failed authentications from the client address; see `retry-after` |
| 500 | `internal_error` | Nothing about the database is exposed |
| 503 | `storage_unavailable` | With PostgreSQL, the database cannot be reached; retry later |

### Persisted usage and budgets

With storage, every usage event is also queued to a SQLite writer through a
bounded queue (`storage.usage_queue_capacity`) and inserted in batches. When
the queue is full, Narada drops the event from the database, never from the
log or usage file, and logs a `warn` `"Usage events dropped"` with
`sink = "database"` at most once per minute. The writer drains within the
shutdown grace period.

At startup, each scope with a budget or quota starts from the exact sum of the
stored costs and tokens of its events in the current period (`total` uses all
retained events). Caveats: events dropped from a full queue or lost in a crash
before the drain undercount spend; reservations kept as spent for unknown usage
are not persisted; and rate buckets and concurrency counts still reset on
restart. After a management change, a scope whose limits changed starts with
full buckets and recomputes spend from stored usage; unchanged scopes keep
their state, and each circuit breaker (shared per provider and model) is kept
while any alias still uses that provider and model. A deleted, disabled, or expired key stops authenticating for requests
that start after the change; requests in flight finish.

### Retention

Usage grows without bound unless `storage.usage_retention_days` is set. Then a
task deletes older events once at startup and hourly after that, in bounded
batches. Retention shortens `total` budget and quota history. Audit rows are
never deleted by Narada.

### Audit log

Every successful management change and every `db import` appends one audit row
in the same transaction: id, timestamp, actor (the admin key id, or `cli` for
imports), action (such as `key.create`, `model.put`, or `catalog.import`),
target (entity type and id), and the names of the changed fields. Values, key
material, and hashes are never recorded.

### Logs

Startup logs `"Storage opened"` with `schema_version`, `"Catalog loaded"` with
counts, and `"Admin listener bound"` with the address. Each change logs an
`info` `"Admin change"` with `actor`, `action`, and `target`. Admin HTTP
requests log `"HTTP request completed"` with `listener = "admin"`, the matched
route template, status, and duration; never bodies, path ids, query strings, or
tokens. Failed authentication logs `"Admin request denied"` without the token,
and a throttled request logs `"Admin request throttled"`.

## Distributed deployment

Several Narada nodes can serve one deployment behind a load balancer when
they share a PostgreSQL database (14 or later; operators run it). Set
`NARADA_STORAGE_POSTGRES_URL` instead of `storage.sqlite_path`; everything in
[Storage and management API](#storage-and-management-api) then applies to
PostgreSQL with the same semantics, and the management API returns identical
responses on both backends. See the [deployment guide](docs/deployment.md) for
a reference architecture, rolling upgrades, sizing, and a two-node
`docker-compose` example under [`examples/`](examples/).

```sh
export NARADA_STORAGE_POSTGRES_URL='postgres://narada:replace-me@db.internal:5432/narada'
narada db import --config narada.toml   # once, into the empty database
narada serve --config narada.toml       # on every node
```

- **Storage.** One bounded connection pool per node
  (`storage.postgres_pool_size`); waiting for a connection and connecting are
  bounded by `storage.postgres_connect_timeout_seconds`, and every statement by
  a 10 s session timeout. TLS defaults to `verify-full` with the platform root
  store; `require` encrypts without verifying the server, `disable` sends
  credentials in clear text. Migrations run at startup under an advisory lock,
  so nodes may start together; a schema newer than the binary is refused.
  Usage, retention (on one node at a time), and the audit log behave as with
  SQLite.
- **Nodes.** Each node registers in `cluster_nodes`, heartbeats every
  `cluster.heartbeat_seconds`, and removes its row on graceful shutdown. A node
  whose heartbeat is older than `cluster.node_ttl_seconds` counts as dead. Two
  live nodes with the same `cluster.node_id` are refused at startup
  (`cluster.node_id is in use`); a node that crashed with a fixed id can reuse
  it once its TTL has passed. `GET /ready` returns `503` while the node's last
  successful heartbeat is older than its TTL, so load balancers drain it;
  `/health` is unaffected.
- **Catalog propagation.** Every catalog change increments a version and sends
  `NOTIFY narada_catalog`. Each node listens on a dedicated connection
  (re-established with backoff) and also polls the version every
  `cluster.catalog_poll_seconds`, then reloads and swaps its snapshot,
  keeping breaker and limit state as for local changes. Changes may be made on
  any node: a change commits only if the stored version is still the one its
  catalog was loaded at; otherwise the node reloads, validates again, and
  retries up to three times, then answers `409 catalog_conflict`.
- **Failures.** When PostgreSQL is unreachable, nodes keep serving their last
  catalog, usage events queue and drop as with SQLite, and management
  endpoints answer `503 storage_unavailable`. Database errors are logged at
  `warn` with the operation and SQLSTATE only, at most once per minute per
  operation, and counted in `narada_storage_errors_total`.
- **CLI.** `narada db import` works with either backend. `narada db copy
  --config narada.toml --from-sqlite narada.db` copies a SQLite database's
  catalog, usage, and audit log into an empty PostgreSQL database in one
  transaction. `narada db backup` is SQLite-only; back up PostgreSQL with
  `pg_dump`.
- **Limits.** `cluster.lease_fraction` and `cluster.flush_millis` configure
  cluster-wide enforcement of rate, concurrency, budget, and quota limits
  across nodes (see the deployment guide).

## Observability

Narada has three observability surfaces: structured logs (see the sections
above), Prometheus metrics on the admin listener, and opt-in OpenTelemetry
traces. None of them records prompts, completions, request or response bodies,
keys, raw URLs, query strings, or arbitrary header values.

### Metrics

`GET /metrics` on the admin listener serves the Prometheus text format
(version 0.0.4, `content-type: text/plain; version=0.0.4; charset=utf-8`).
It is available whenever the admin listener runs, with or without storage, and
requires an admin key like every other admin path:

```sh
curl -sS -H "authorization: Bearer $ADMIN_KEY" http://127.0.0.1:9090/metrics
```

To let a Prometheus server scrape it without a key, set
`admin.metrics_public = true` (`NARADA_ADMIN_METRICS_PUBLIC=true`) and keep the
listener on a trusted network. The setting exposes only `/metrics`; all other
admin paths still need a key. Metrics are kept in memory, are per process, and
reset on restart.

Labels come only from fixed sets and from configuration. No metric has a
tenant (organization, team, or key) label, a model label, or a label derived
from request data; use the [usage API](#usage-and-audit-queries) for
per-tenant analysis. `listener` is `inference` or `admin`, and `route` is the
matched route template (or `unmatched`).

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `narada_build_info` | gauge | `version` | Always 1 |
| `process_start_time_seconds` | gauge | none | Process start, seconds since the Unix epoch |
| `narada_http_requests_total` | counter | `listener`, `route`, `method`, `status_class` | Completed HTTP requests; `method` is a standard method or `OTHER`, `status_class` is `1xx` to `5xx` |
| `narada_http_request_duration_seconds` | histogram | `listener`, `route` | Time until the response body ends |
| `narada_http_requests_in_flight` | gauge | `listener` | Requests whose response has not ended |
| `narada_upstream_attempts_total` | counter | `provider`, `mode`, `result` | Upstream attempts; `mode` is `native` or `translated`, `result` is `2xx`, `3xx`, `4xx`, `5xx`, `transport_error`, or `timeout` |
| `narada_upstream_response_header_seconds` | histogram | `provider` | Time from sending an upstream request to its response headers |
| `narada_tokens_total` | counter | `provider`, `kind` | Metered tokens; `kind` is `input`, `output`, `cache_read`, or `cache_write` |
| `narada_cost_usd_total` | counter | `provider` | Metered cost in US dollars |
| `narada_limit_rejections_total` | counter | `level`, `limit` | Limit rejections; `level` is `key`, `team`, or `organization`, `limit` is `rate_limited`, `concurrency_limited`, `budget_exceeded`, or `quota_exceeded` |
| `narada_auth_failures_total` | counter | `listener` | Missing or invalid credentials |
| `narada_permission_denials_total` | counter | `reason` | Authenticated requests denied by policy; `reason` is `route` or `model` |
| `narada_circuit_breakers_open` | gauge | `provider` | Deployment circuit breakers currently open |
| `narada_usage_events_dropped_total` | counter | `sink` | Usage events dropped from a full queue; `sink` is `file` or `database` |
| `narada_catalog_swaps_total` | counter | none | Live catalog snapshots swapped in by management changes or reloads |
| `narada_storage_errors_total` | counter | `backend`, `operation` | Failed database operations |
| `narada_cluster_nodes` | gauge | none | Live cluster nodes seen by this node's last heartbeat; 0 without a cluster |
| `narada_catalog_reloads_total` | counter | `trigger` (`notify`, `poll`) | Catalogs reloaded after another node changed them |
| `narada_webhook_deliveries_total` | counter | `webhook`, `result` | Webhook delivery attempts; `result` is `success`, `retried` (a failed attempt that will be retried), `rejected` (permanent `4xx`, batch dropped), or `failed` (retries exhausted or shutdown deadline, batch dropped). Present only when webhooks are configured |
| `narada_webhook_events_dropped_total` | counter | `webhook` | Webhook events dropped from a full queue or with a rejected or failed batch. Present only when webhooks are configured |
| `narada_plugin_calls_total` | counter | `plugin`, `hook`, `result` | [Plugin](#plugins) calls. `plugin` is a configured name. `hook` is `request` or `response`. `result` is `allow`, `deny`, `replace`, or a failure kind. Present only when plugins are configured. |

Both histograms use the same fixed buckets, in seconds: 0.005, 0.01, 0.025,
0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, and 300, plus `+Inf`. The
HTTP duration histogram observes the full response, so a stream's duration is
the stream's length.

`GET /admin/v1/status` returns a small JSON summary (`version`,
`uptime_seconds`, `storage`, `backend` (`sqlite`, `postgres`, or `null`),
`providers` (the enabled providers, built-ins first), `custom_providers` (each
`{"name", "dialect", "enabled"}`), and `catalog` counts) and also works without
storage. With PostgreSQL it also returns `node_id`, `catalog_version`, and
`nodes` (each live node's `id`, `version`, and `heartbeat_age_seconds`, as of
this node's last heartbeat).

### Tracing

Trace export is off unless `telemetry.otlp_endpoint` is set. Narada then sends
OTLP/HTTP with protobuf bodies to that URL through a batch processor. The
processor's queue is bounded: when the collector is slow or down, Narada drops
spans rather than delay requests, logs a rate-limited warning, and flushes what
it can within the shutdown window.

```toml
[telemetry]
otlp_endpoint = "http://127.0.0.1:4318/v1/traces"
service_name = "narada"
sample_ratio = 0.1
```

```sh
# Credentials for the collector belong in the environment.
export NARADA_TELEMETRY_OTLP_HEADERS='authorization=Bearer replace-me'
```

Narada creates two span kinds for inference requests:

| Span | Kind | Attributes |
| --- | --- | --- |
| `narada.request` | server | `http.request.method`, `http.route` (the route template), `http.response.status_code`, `narada.request_id`, and, once authenticated, `narada.key_id`, `narada.organization`, `narada.team` |
| `narada.upstream_attempt` | client, a child of the request span | `narada.attempt_id`, `narada.attempt`, `narada.provider`, `narada.mode`, `narada.alias` and `narada.deployment_model` (routed requests), `http.response.status_code`, `narada.result`, `narada.input_tokens`, `narada.output_tokens`, `narada.cache_read_tokens`, `narada.cache_write_tokens`, `narada.cost_usd` |

Sampling is parent-based: when a request carries a W3C `traceparent` header,
its sampling decision applies, and Narada's span joins that trace. Otherwise
Narada samples new traces with probability `telemetry.sample_ratio`. Narada
never forwards `traceparent` or `tracestate` to providers; upstream requests
carry only allowlisted headers. Spans carry no prompts, completions, bodies,
URLs, query strings, header values, key material, or client model strings.
Identifiers come from configuration, so do not put secrets in them. Only
inference requests produce spans, not admin requests. `otlp_headers` values
are secret and never logged.

## Webhooks

Webhooks push usage and audit events to your own HTTP receivers, such as a
billing system, in signed batches. Configure up to 8 in TOML:

```toml
[[webhooks]]
name = "billing"                     # 1-32 of a-z, 0-9, _ (starts with a letter)
url = "https://billing.example.com/narada"
events = ["usage", "audit"]          # "audit" requires storage
batch_max_events = 100               # 1-1000 (default 100)
flush_millis = 1000                  # 50-60000 (default 1000)
queue_capacity = 10000               # 1-1000000 (default 10000)
max_retries = 5                      # 0-20 (default 5)
timeout_seconds = 10                 # 1-300 per attempt (default 10)
```

- The signing secret is read only from the environment, from
  `NARADA_WEBHOOK_<NAME uppercased>_SECRET` (`NARADA_WEBHOOK_BILLING_SECRET`
  above): 32 to 1024 visible ASCII characters, such as the output of
  `openssl rand -hex 32`. It is required, and a `secret` key in the file is
  rejected. Configuration loading fails without it, also for `narada db`
  commands that read the same file.
- `url` must be `https`, or `http` only for a loopback host (`localhost`,
  `127.0.0.0/8`, `[::1]`), with no user info, query, or fragment. Delivery uses
  the same TLS transport and platform roots as provider requests.
- `usage` events are exactly the JSON objects of the
  [usage log](#usage-events); `audit` events are the items of
  `GET /admin/v1/audit` (with the stored `id` and `timestamp`), sent only after
  the management change has committed.

Each webhook has a bounded in-memory queue. Requests never wait for it: when it
is full, events are dropped, counted in `narada_webhook_events_dropped_total`,
and reported by a `warn` `"Webhook events dropped"` log (with `sink =
"webhook"`, the webhook name, and the count since the last warning) at most
once a minute. One worker per webhook sends one request at a time, so events
arrive in order:

```http
POST /narada HTTP/1.1
content-type: application/json
narada-webhook-id: 3f0c1d9e-6b8a-4f3e-9d0e-2a7c5b1e4f60
narada-webhook-timestamp: 1796904000
narada-webhook-signature: v1=5d41402abc4b2a76b9719d911017c592...

{"type":"usage","events":[{"type":"usage","version":1,...},...]}
```

A batch holds events of one `type` (`usage` or `audit`), at most
`batch_max_events`; it is sent when full, `flush_millis` after its first event,
or when an event of the other type arrives. `narada-webhook-id` is a UUID per
batch that stays the same across retries, so receivers can deduplicate.
`narada-webhook-timestamp` is the Unix time in seconds of each attempt, and
`narada-webhook-signature` is `v1=` followed by the lowercase hex
HMAC-SHA256, keyed with the secret's bytes, of `<timestamp>.<raw body>`.

A `2xx` answer completes the delivery. A `4xx` other than `408` and `429` is
permanent: the batch is dropped and counted. Any other status, a connection
error, or a timeout is retried after 1 s, doubling up to 60 s, or after the
receiver's `retry-after` delta-seconds (capped at 60 s), at most `max_retries`
times; then the batch is dropped and counted. Delivery is at least once while
the process runs, so deduplicate by `narada-webhook-id` (and, for usage,
`attempt_id`). Queues are not persisted: on shutdown Narada sends what is
queued at once and stops within `server.shutdown_timeout_seconds`, dropping
(and counting) what is left; a crash loses queued events. Reconcile against
the [usage API](#usage-and-audit-queries) when you need completeness.

Narada never logs webhook URLs, secrets, or response bodies. To verify a
delivery, recompute the signature over the raw body before parsing it, compare
in constant time, and reject stale timestamps:

```python
import hashlib, hmac, time

def verify(secret: str, headers, body: bytes, tolerance: int = 300) -> bool:
    timestamp = headers["narada-webhook-timestamp"]
    if abs(time.time() - int(timestamp)) > tolerance:
        return False
    expected = hmac.new(secret.encode(), timestamp.encode() + b"." + body,
                        hashlib.sha256).hexdigest()
    return hmac.compare_digest("v1=" + expected, headers["narada-webhook-signature"])
```

## Dashboard

The admin listener serves a small administration dashboard at
`http://127.0.0.1:9090/dashboard/`; `/` redirects there. It is a set of
embedded static assets (no build step and no external resources) that call the
management API from the browser: an overview from `GET /admin/v1/status`, and,
with storage, usage, organizations (teams and keys), model aliases, pricing,
and the audit log. Without storage, the dashboard shows only the overview and
a note to set `storage.sqlite_path`.

The dashboard's own assets (the page, script, and stylesheet) need no key
because they hold no data. Every API call, including `/metrics`, needs one. The
page asks for an admin key and keeps it in the browser tab's `sessionStorage`
until you sign out or close the tab, then sends it as a bearer token to the
same origin only. Assets carry a strict content security policy (`default-src
'none'`; scripts, styles, images, and connections only from the same origin; no
forms, frames, or base URL changes), `referrer-policy: no-referrer`,
`x-content-type-options: nosniff`, and `cache-control: no-store`.

Serve the dashboard only to trusted operators. Anyone with an admin key can
change every tenant's keys and limits, and the listener serves plain HTTP, so
put a TLS-terminating reverse proxy in front of it for remote access. See the
[security policy](SECURITY.md).

## Hardening

Both listeners share one connection layer:

| Setting | Default | Effect |
| --- | --- | --- |
| `server.header_read_timeout_seconds` | `30` | Time a client has to send request headers. It also closes a keep-alive connection that stays idle for that long. |
| `server.request_body_timeout_seconds` | `60` | Time a client has to send a request body, counted from the end of the headers. A body that is too slow fails with `408` and the code `request_timeout`. |
| `server.max_connections` | `10000` | Connections served at once, per listener. Further connections wait in the operating system's listen backlog until one closes. |

Narada also sets `TCP_NODELAY` on accepted connections, so small streamed
writes are not held back by Nagle's algorithm and delayed acknowledgements
(see [benchmarks](docs/benchmarks.md)). The body timeout applies to reading the
request, not to the response, so long streams are unaffected, and shutdown
still drains in-flight requests within its deadline.

The admin listener also throttles failed authentication. After 10 failed
authentications from one client IP address within a 60-second window, every
admin request from that address (even with a valid key) gets `429
rate_limited` with a `retry-after` header until the window ends, and Narada
logs an `info` `"Admin request throttled"`. Only requests that present an
`Authorization` header count as failures, so a browser's automatic requests do
not trip it. Narada tracks at most 10000 addresses and evicts the oldest window
beyond that. State is per process and resets on restart. Behind a reverse proxy
the peer address is the proxy's, so one client's failures throttle all clients
behind it; apply per-client limits at the proxy as well.

Deterministic robustness tests feed seeded random and mutated inputs to the
parsers for client, provider, and operator data (SSE, usage extraction, request
translation, decimals and dates) and check that they neither panic nor grow
unbounded output, and that results do not depend on how input is chunked.
They run with `cargo test`.

### Inbound TLS

Set `cert_path` and `key_path` under `[server.tls]` or `[admin.tls]` to serve
HTTPS on that listener, and `client_ca_path` to require client certificates.
On Unix, `SIGHUP` reloads the files without dropping connections; if they
cannot be loaded, Narada logs a warning and keeps the previous certificate.
Without TLS configured, `SIGHUP` ends the process as usual.

## Plugins

Narada can run sandboxed WebAssembly modules as request and response hooks.
A plugin receives the JSON body with the route, model, alias, and caller. It
returns `allow`, `deny` (with its own 4xx status, code, and message), or
`replace` (with a new JSON body). Plugins are core WebAssembly modules with no
imports (no WASI and no host functions), compiled once at startup with
[wasmtime](https://wasmtime.dev/).

```toml
[[plugins]]
name = "private-key-guard"
path = "/etc/narada/plugins/private_key_guard.wasm"
sha256 = "<64 lowercase hex characters>"  # optional integrity pin
hooks = ["request", "response"]
failure = "deny"                          # or "allow" to skip a failed call
fuel = 10000000
max_memory_bytes = 16777216
timeout_millis = 50
```

- Plugins need a binary built with the `wasm` cargo feature (`cargo build
  --release --locked -p narada --features wasm`). The Docker image is built
  with it. A default build refuses to start when plugins are configured, with
  the error `plugins require the wasm feature`.
- You can configure at most 16 plugins, which run in configuration order.
  Startup fails, naming the plugin, when a module cannot be read, fails its
  `sha256` pin, has any import, or lacks a required export.
- Request hooks run after authentication and before model permissions, alias
  resolution, and limits. A replaced request is checked like a client's,
  including `server.max_request_body_bytes`. Configured plugins buffer every
  request, and request hooks require a JSON object body.
- Response hooks run on non-streaming JSON responses before metering reads
  them. On routed requests they run only for the attempt that is returned.
  Event streams skip them.
- Each call runs in a fresh instance with a fuel budget, a memory limit, and a
  deadline. Calls run on the blocking thread pool, at most one per CPU at a
  time.
- Narada treats traps, exhausted fuel, the memory limit, timeouts, and invalid
  or oversized output as failures. With `failure = "deny"` the request fails
  with `502` and the code `plugin_failed`. With `"allow"` Narada skips the
  hook. Narada logs failures at `warn` with the plugin name and failure kind
  only, never bodies.

[docs/plugins.md](docs/plugins.md) documents the ABI, the JSON input and
output schemas, the limits, and the failure behavior. It also covers the
sample `no_std` Rust plugin in [examples/plugins/](examples/plugins/). See the
[security policy](SECURITY.md#webassembly-plugins) for the trust model.

## Compatibility testing

Narada's native passthrough and translation are tested against the request
shapes of the official SDKs.

- **Fixtures:** `crates/narada/tests/fixtures/compat/` holds request bodies
  captured from the OpenAI and Anthropic Python and TypeScript SDKs (sanitized,
  with placeholder keys) and representative upstream responses written from
  the providers' documented formats. Offline tests send them through Narada and
  compare forwarded bodies byte for byte. See the fixtures'
  [README](crates/narada/tests/fixtures/compat/README.md) for versions,
  sanitization, and how to refresh them.
- **Smoke test:** `scripts/compat/smoke.py` runs the official Python SDKs
  against a local Narada and a local mock provider, with placeholder keys and
  no network access beyond loopback. It is opt-in (`cargo test` does not run
  it) and runs in the `compat` CI job. See its
  [README](scripts/compat/README.md).

## Benchmarks

The `narada-bench` workspace crate provides a mock OpenAI and Anthropic
provider, a closed-loop load generator, and a suite that measures the latency
Narada adds over a direct-to-mock baseline.

```sh
cargo build --release --locked -p narada -p narada-bench
target/release/narada-bench suite --narada target/release/narada
```

[docs/benchmarks.md](docs/benchmarks.md) documents the method, how to
reproduce the runs, and one set of measured results with the environment that
produced them. Narada makes no performance claims beyond those tables. Results
depend on hardware and load, so compare only runs on the same machine.

## Docker

```sh
docker build -t narada:local .
docker run --rm -p 127.0.0.1:4000:4000 narada:local
```

The image is built with the `wasm` feature, so it can run
[plugins](#plugins). The container runs as a non-root user and binds to
`0.0.0.0:4000`.
The example publishes port 4000 on the host's loopback interface.
To give Narada its full shutdown window, set Docker's stop timeout above
`NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS`. For the default 30-second window,
add `--stop-timeout 35` to `docker run`. Docker defaults to 10 seconds for
Linux containers. [Docker stop timeout](https://docs.docker.com/reference/cli/docker/container/run/#stop-timeout)

## Test and contribute

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
cargo deny check
```

Tests run without provider credentials or external services after dependency
fetching. See the [contribution guide](CONTRIBUTING.md) for setup and the
[roadmap](ROADMAP.md) for proposed milestones.

Narada is licensed under the [Apache License 2.0](LICENSE).
