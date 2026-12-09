# Narada — Milestone 2: OpenAI native integration

## 1. Objective

Expose OpenAI Chat Completions through Narada as a native passthrough,
protected by minimal gateway authentication, over a shared upstream HTTP
transport with connection pooling, streaming, and cancellation. Implement
only this milestone. Milestone 1 behavior and contracts stay unchanged
unless this document says otherwise.

Read [AGENTS.md](../../AGENTS.md), [ADR-002](../adr/002-hybrid-protocol-architecture.md),
and [ADR-004](../adr/004-gateway-auth-and-upstream-transport.md) first.

## 2. Scope

In scope:

- `POST /v1/chat/completions`, streaming (`"stream": true`, server-sent
  events) and non-streaming.
- Shared upstream transport built on `hyper-util`'s pooled client with
  `hyper-rustls`.
- One OpenAI upstream with one provider API key.
- Static gateway API keys.
- Integration tests against a local mock upstream.

Out of scope: other OpenAI endpoints, other providers, translation, model
aliases, routing, retries, rate limits, usage metering, per-key policy,
key storage, and TLS termination in Narada.

## 3. Module boundaries

| Module | Responsibility |
| --- | --- |
| `config` | Typed settings for `gateway` and `providers.openai`, including secret loading from the environment only. |
| `auth` | Gateway key set and the bearer-token middleware for inference routes. No provider knowledge. |
| `transport` | Shared pooled HTTP(S) client, connect and response-header timeouts, error classification. No provider knowledge. |
| `providers::openai` | Builds the upstream request (URL, credential, forwarded headers) and filters the upstream response headers. No socket handling. |
| `routes::inference` | Axum handler wiring auth, the adapter, and the transport; streams bodies both ways. |
| `server` | Builds the transport and inference state at startup. Binding stays separate from router construction. |

## 4. Configuration

Secrets are read **only** from the environment, never from TOML. A TOML
file containing a secret field fails as an unknown field.

| TOML field | Environment variable | Default | Accepted values |
| --- | --- | --- | --- |
| — | `NARADA_GATEWAY_API_KEYS` | unset | Comma-separated keys; each 16–256 visible ASCII characters (`0x21`–`0x7E`) other than `,`. Surrounding whitespace per entry is trimmed; empty entries are rejected; duplicates are rejected. |
| `providers.openai.base_url` | `NARADA_OPENAI_BASE_URL` | `https://api.openai.com/v1` | Absolute `http` or `https` URL with a host, without user info, query, or fragment. A trailing `/` is removed. |
| — | `NARADA_OPENAI_API_KEY` | unset | 1–1024 visible ASCII characters. |
| `providers.openai.connect_timeout_seconds` | `NARADA_OPENAI_CONNECT_TIMEOUT_SECONDS` | `10` | Integer 1–300 |
| `providers.openai.response_header_timeout_seconds` | `NARADA_OPENAI_RESPONSE_HEADER_TIMEOUT_SECONDS` | `600` | Integer 1–3600 |
| `providers.openai.pool_idle_timeout_seconds` | `NARADA_OPENAI_POOL_IDLE_TIMEOUT_SECONDS` | `90` | Integer 1–3600 |
| `providers.openai.pool_max_idle_per_host` | `NARADA_OPENAI_POOL_MAX_IDLE_PER_HOST` | `32` | Integer 0–1024 |

Rules:

- Error messages name the setting and the expected form and never contain
  the rejected value. `Debug` output of configuration types redacts secrets
  (for example `ApiKey(<redacted>)`).
- Inference is **enabled** only when at least one gateway key **and** the
  OpenAI API key are set. Otherwise `/v1/chat/completions` is not routed
  (`404 not_found`) and startup logs one `info` event naming which of the
  two settings is missing, without values.
- Plain `http` base URLs are accepted (for local providers and tests); the
  README must warn that the provider key is then sent unencrypted.

## 5. Gateway authentication

- Clients send `Authorization: Bearer <gateway key>` (scheme
  case-insensitive, exactly one space-separated token).
- A missing, malformed, or unknown credential returns `401` with
  `WWW-Authenticate: Bearer` and the error envelope
  `{"error":{"code":"unauthorized","message":"Missing or invalid gateway API key"}}`.
- Key comparison is constant-time with respect to key contents: every
  configured key is compared on every request, without early exit.
- Authentication runs before the request body is read and before any
  upstream connection. The gateway key is never forwarded upstream and never
  logged.

## 6. Native passthrough contract

Request (client → OpenAI):

- `POST {base_url}/chat/completions`. The client's query string is dropped.
- The body is streamed unchanged and unparsed. The Milestone 1 body limit
  (`server.max_request_body_bytes`) applies.
- Forwarded request headers (allowlist): `content-type`, `accept`,
  `openai-organization`, `openai-project`, `openai-beta`,
  `idempotency-key`. All others are dropped, including `authorization`,
  `cookie`, `host`, hop-by-hop headers, and `x-forwarded-*`.
- Narada sets `authorization: Bearer <provider key>`, `host` for the
  upstream authority, and `x-request-id` to Narada's generated request ID.

Response (OpenAI → client):

- Upstream status and body pass through unchanged, including OpenAI error
  statuses and bodies (native behavior). The body is streamed without
  buffering, so server-sent events flow as the upstream produces them.
- Forwarded response headers (allowlist): `content-type`, `cache-control`,
  `retry-after`, `openai-organization`, `openai-processing-ms`,
  `openai-version`, and every header starting with `x-ratelimit-`. The
  upstream `x-request-id` is returned as `x-upstream-request-id`. Narada's
  own `x-request-id` is still set by the Milestone 1 middleware.
- `content-length` and hop-by-hop headers are not copied.

Gateway errors (Narada-generated, Milestone 1 envelope):

| Condition | Status | Code |
| --- | --- | --- |
| Upstream connection or TLS failure | 502 | `upstream_unavailable` |
| No response headers within `response_header_timeout_seconds` | 504 | `upstream_timeout` |
| Upstream protocol error before response headers | 502 | `upstream_error` |

Messages are fixed strings; they never contain upstream URLs, addresses, or
error text. An upstream failure after headers were sent ends the client
response body with an error (the connection is closed), without a JSON body.

## 7. Cancellation, backpressure, and shutdown

- When the client disconnects, the response body is dropped, which drops
  the upstream response and its connection. No task outlives the request.
- Bodies are streamed in both directions without unbounded buffering.
- Readiness and graceful shutdown follow Milestone 1. In-flight streams are
  drained until `server.shutdown_timeout_seconds`, then cancelled.

## 8. Logging

Keep the Milestone 1 request event. Add one `info` event per upstream
exchange in `routes::inference` with `request_id`, `provider = "openai"`,
`upstream_status` (or `error` = the gateway error code), and
`upstream_duration_ms` (time to response headers). Never log keys,
authorization headers, URLs with queries, request or response bodies,
upstream error text, or forwarded header values.

## 9. Tests

Tests must run offline without provider credentials. Use a mock upstream
bound to `127.0.0.1:0` in the test process, and deterministic coordination
(channels, `Notify`) instead of sleeps.

Required coverage:

- Configuration: defaults; environment parsing and every validation rule;
  secrets rejected in TOML; redacted `Debug`; enablement rules.
- Auth: valid key; each invalid form; multiple keys; constant-time helper;
  401 envelope and header; no upstream call on failure.
- Transport: connect failure → `upstream_unavailable`; header timeout →
  `upstream_timeout` (paused time or a mock that never responds); pooled
  connection reuse across two requests.
- Passthrough: request body, path, and allowlisted headers arrive unchanged;
  provider credential replaces the gateway key; disallowed headers and
  query are dropped; upstream status, body, and allowlisted headers return
  unchanged, including an OpenAI-style error; `x-upstream-request-id`.
- Streaming: chunks arrive at the client before the upstream finishes
  (the mock waits for a signal between events).
- Cancellation: a client disconnect mid-stream closes the upstream
  connection (the mock observes the close).
- Logging: the inference event fields, and that sentinels placed in keys,
  headers, query, and bodies never appear in logs.
- End-to-end: the binary serves a streamed completion from a mock upstream
  over TCP and shuts down cleanly.

## 10. Documentation

Update the README (configuration table, endpoint, security notes, status
banner), `.env.example` (variable names with placeholder values only),
`config/narada.example.toml`, the architecture guide, `SECURITY.md`
limitations, and the roadmap status. Distinguish implemented behavior from
planned functionality.
