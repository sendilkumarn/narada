# Narada — Milestone 3: Anthropic native integration

## 1. Objective

Expose the Anthropic Messages API through Narada as a native passthrough
next to the Milestone 2 OpenAI route. Add provider-specific error handling
so gateway errors on a provider route look like that provider's errors, and
add a static capability model that later milestones will use for routing
and translation. Implement only this milestone. Milestone 1 and 2 behavior
and contracts stay unchanged unless this document says otherwise.

Read [AGENTS.md](../../AGENTS.md), [ADR-002](../adr/002-hybrid-protocol-architecture.md),
[ADR-004](../adr/004-gateway-auth-and-upstream-transport.md),
[ADR-005](../adr/005-provider-dialects-and-capabilities.md), and the
[Milestone 2 specification](002-openai-native-integration.md) first.

## 2. Scope

In scope:

- `POST /v1/messages`, streaming (`"stream": true`, server-sent events) and
  non-streaming, as a native Anthropic passthrough.
- One Anthropic upstream with one provider API key, using its own instance
  of the shared transport.
- Gateway keys accepted in `x-api-key` as well as `Authorization: Bearer`
  on the Anthropic route.
- Anthropic-format gateway errors on the Anthropic route.
- A static capability declaration per provider, used to mount routes.
- Independent enablement of each provider.

Out of scope: other Anthropic endpoints (token counting, batches, models,
files), Anthropic on Vertex or Bedrock, translation between protocols,
model-level capabilities, capability validation of request bodies, a
capability endpoint, routing, retries, and everything else already out of
scope for Milestone 2.

## 3. Module boundaries

| Module | Responsibility |
| --- | --- |
| `config` | Adds `providers.anthropic` and per-provider enablement. Secrets from the environment only. |
| `auth` | Gateway key middleware with a per-route set of accepted credential headers. No provider knowledge. |
| `error` | `GatewayError` plus its rendering in each error dialect (`narada`, `anthropic`). |
| `providers` | Shared header-forwarding helpers (`providers::headers`), the capability model (`providers::capabilities`), and one adapter module per provider (`openai`, `anthropic`). Adapters build upstream requests and filter response headers. No socket handling. |
| `transport` | Unchanged. One `Transport` instance per enabled provider, each with that provider's settings. |
| `routes::inference` | Mounts one native route per enabled provider operation, wires auth, the adapter, the transport and the error dialect, and streams bodies both ways. |
| `server` | Builds each enabled provider's adapter and transport at startup and logs enablement. |

## 4. Configuration

New settings, following the Milestone 2 OpenAI rules exactly (validation,
redaction, error messages that name the setting but never the value):

| TOML field | Environment variable | Default | Accepted values |
| --- | --- | --- | --- |
| `providers.anthropic.base_url` | `NARADA_ANTHROPIC_BASE_URL` | `https://api.anthropic.com` | Same rules as the OpenAI base URL. A trailing `/` is removed. |
| — | `NARADA_ANTHROPIC_API_KEY` | unset | 1–1024 visible ASCII characters. |
| `providers.anthropic.connect_timeout_seconds` | `NARADA_ANTHROPIC_CONNECT_TIMEOUT_SECONDS` | `10` | Integer 1–300 |
| `providers.anthropic.response_header_timeout_seconds` | `NARADA_ANTHROPIC_RESPONSE_HEADER_TIMEOUT_SECONDS` | `600` | Integer 1–3600 |
| `providers.anthropic.pool_idle_timeout_seconds` | `NARADA_ANTHROPIC_POOL_IDLE_TIMEOUT_SECONDS` | `90` | Integer 1–3600 |
| `providers.anthropic.pool_max_idle_per_host` | `NARADA_ANTHROPIC_POOL_MAX_IDLE_PER_HOST` | `32` | Integer 0–1024 |

The Anthropic base URL is the API origin without `/v1`, matching the
Anthropic SDKs' `base_url`; the endpoint is `{base_url}/v1/messages`. The
OpenAI base URL keeps its Milestone 2 meaning (it includes `/v1`).

Enablement (replaces the Milestone 2 single-provider rule):

- A provider is **enabled** when at least one gateway key and that
  provider's API key are set. Each provider is enabled independently.
- Routes of a disabled provider are not mounted (`404 not_found` in the
  Narada envelope).
- At startup Narada logs one `info` event per provider with the message
  `"Inference provider configured"` and the fields `provider` (`openai` or
  `anthropic`), `enabled` (boolean), and, when disabled, `missing_settings`
  naming the missing environment variables (comma-separated, gateway keys
  first). This replaces the Milestone 2 `"Inference disabled"` event.
- The provider configuration types are shared, so both providers use one
  settings type with per-provider defaults and environment prefixes.

## 5. Gateway authentication

The OpenAI route is unchanged: only `Authorization: Bearer <key>`.

The Anthropic route accepts the gateway key in either:

- `x-api-key: <key>` (the Anthropic SDK default), the whole value being the
  key, or
- `Authorization: Bearer <key>` with the Milestone 2 parsing rules.

Exactly one credential must be present across both headers: two
`x-api-key` headers, two `Authorization` headers, or one of each return
`401`. An empty or non-UTF-8 value returns `401`. Comparison stays
constant-time across all configured keys. On success both headers are
removed before the request reaches the adapter. The credential is never
forwarded upstream and never logged.

## 6. Native passthrough contract

Request (client → Anthropic):

- `POST {base_url}/v1/messages`. The client's query string is dropped.
- The body is streamed unchanged and unparsed under the Milestone 1 body
  limit. Image and document inputs are large; the README must say that
  operators may need to raise `server.max_request_body_bytes`.
- Forwarded request headers (allowlist): `content-type`, `accept`,
  `anthropic-version`, `anthropic-beta`. All others are dropped, including
  `authorization`, `x-api-key`, `cookie`, `host`, hop-by-hop headers, SDK
  telemetry (`x-stainless-*`), and `x-forwarded-*`.
- Narada does not add a default `anthropic-version`: a request without one
  reaches Anthropic unchanged and receives Anthropic's own error.
- Narada sets `x-api-key` to the provider key (a sensitive header value),
  `host` for the upstream authority, and `x-request-id` to Narada's
  generated request ID.

Response (Anthropic → client):

- Upstream status and body pass through unchanged, including Anthropic
  error responses and the `529` overloaded status. The body streams without
  buffering.
- Forwarded response headers (allowlist): `content-type`, `cache-control`,
  `retry-after`, `x-should-retry`, and every header starting with
  `anthropic-ratelimit-`. The upstream `request-id` header is returned as
  `x-upstream-request-id`. `anthropic-organization-id`, `content-length`,
  and hop-by-hop headers are not copied.
- The Milestone 2 rules for upstream failures after response headers
  (close the stream, no appended body) apply unchanged.

## 7. Provider-specific errors

Every Narada-generated error on a provider route uses that route's error
**dialect**. Unmatched paths and disabled providers stay in the Narada
envelope, because no provider route matched.

| Route | Dialect |
| --- | --- |
| Health, readiness, version, fallback | `narada` (Milestone 1 envelope) |
| `/v1/chat/completions` | `narada` (unchanged from Milestone 2) |
| `/v1/messages` | `anthropic` |

The `anthropic` dialect renders
`{"type":"error","error":{"type":"<type>","message":"<message>"}}` with the
same status and fixed message as the Narada envelope:

| Gateway error | Status | Anthropic `error.type` |
| --- | --- | --- |
| `unauthorized` | 401 | `authentication_error` |
| `method_not_allowed` | 405 | `invalid_request_error` |
| `request_body_too_large` | 413 | `request_too_large` |
| `upstream_unavailable` | 502 | `api_error` |
| `upstream_error` | 502 | `api_error` |
| `upstream_timeout` | 504 | `timeout_error` |

`401` keeps `WWW-Authenticate: Bearer` in both dialects. All rejection
paths use the dialect, including declared and streamed body-limit
violations, authentication failures, and wrong methods. Native upstream
errors are never rewritten. The Narada error code still appears in the
`error` field of the upstream-exchange log event.

## 8. Capability model

`providers::capabilities` declares, as `const` data, what each provider
protocol supports at the provider level (not per model):

- `Provider`: `OpenAi`, `Anthropic`, with a stable lowercase name used in
  logs.
- `Operation`: `ChatCompletions` (`POST /v1/chat/completions`) and
  `Messages` (`POST /v1/messages`), each with its client path.
- `Feature`: `Streaming`, `ToolUse`, `ImageInput`, `DocumentInput`,
  `StructuredOutput`, `Reasoning`.
- `Capabilities { operations, features }` per provider, with lookups
  `supports_operation` and `supports_feature`.

Declarations: OpenAI supports `ChatCompletions` with `Streaming`,
`ToolUse`, `ImageInput`, `DocumentInput`, `StructuredOutput`, and
`Reasoning`. Anthropic supports `Messages` with all six features.

The inference router mounts exactly the operations declared by enabled
providers, through each provider's capability declaration; adding an
operation must not require a second, separate list of paths. Feature flags
are not enforced in this milestone: they are inputs for Milestone 4
capability validation.

## 9. Logging

The Milestone 2 upstream-exchange event is reused with
`provider = "anthropic"` on the Anthropic route; fields and redaction rules
are unchanged. The `x-api-key` header joins the list of values that must
never appear in logs.

## 10. Tests

Same constraints as Milestone 2: offline, no provider credentials, mock
upstreams on `127.0.0.1:0`, deterministic coordination.

Required coverage:

- Configuration: Anthropic defaults, environment parsing and validation,
  secrets rejected in TOML, redacted `Debug`, per-provider enablement in
  every combination, and the examples matching the defaults.
- Auth: `x-api-key` accepted on the Anthropic route; every ambiguous or
  invalid combination of the two headers rejected; `x-api-key` rejected on
  the OpenAI route; both headers stripped on success.
- Errors: every gateway error in both dialects (status, body, header).
- Adapter: URL, allowlisted and dropped headers, provider key in
  `x-api-key`, response header filtering and `request-id` renaming.
- Capabilities: declarations as specified; the router mounts exactly the
  declared operations of enabled providers.
- Passthrough, streaming, cancellation, and log redaction for
  `/v1/messages`, mirroring the Milestone 2 OpenAI tests.
- Dialects through the full router: unauthorized, declared and streamed
  413, 405, 502, and 504 on `/v1/messages` in the Anthropic shape; the
  OpenAI route and unmatched paths still in the Narada shape.
- Both providers enabled at once, each reaching its own mock upstream.
- End-to-end: the binary streams a Messages response from a mock upstream
  over TCP using `x-api-key`, logs per-provider enablement, and shuts down
  cleanly.

## 11. Documentation

Update the README (status banner, configuration table, Messages section
with `curl` examples using `x-api-key`, the error dialect table, a note on
body size for images), `.env.example`, `config/narada.example.toml`, the
architecture guide, `SECURITY.md` limitations, and the roadmap status.
Distinguish implemented behavior from planned functionality.
