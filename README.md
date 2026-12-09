# Narada

**One gateway. Every model.**

> [!NOTE]
> **Status: early development (Milestone 2).** Narada adds OpenAI Chat
> Completions passthrough over a pooled upstream transport with static gateway
> API keys. It is not production-ready; protocol translation, routing, and
> usage metering are not implemented yet. See the [roadmap](ROADMAP.md).

Narada is an open-source AI gateway project written in Rust. Its goal is to
give applications unified access to model providers with intelligent routing,
secure inference, and centralized AI governance. Planned integrations span
hosted and self-hosted models, including OpenAI, Anthropic, Ollama, and vLLM.

Narada provides an HTTP server, typed configuration, structured logs, request
IDs, body limits, health checks, bounded graceful shutdown, static gateway
authentication, and native OpenAI Chat Completions passthrough. Protocol
translation, routing, retries, rate limits, usage metering, and per-key policy
are planned. Use this build for local development and evaluation. See
[the security policy](SECURITY.md) for deployment limitations.

Narada runs as a single Tokio process with an Axum router. The
[architecture guide](docs/architecture.md) covers the current process
boundaries and the planned data and control planes.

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
`cargo run -p narada -- serve`.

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
| `logging.level` | `NARADA_LOGGING_LEVEL` | `info` | `error`, `warn`, `info`, `debug`, `trace` |
| `logging.format` | `NARADA_LOGGING_FORMAT` | `json` | `json`, `text` |
| — (environment-only) | `NARADA_GATEWAY_API_KEYS` | unset | Comma-separated unique keys; each 16–256 visible ASCII characters (`0x21`–`0x7E`) other than `,` |
| `providers.openai.base_url` | `NARADA_OPENAI_BASE_URL` | `https://api.openai.com/v1` | Absolute `http` or `https` URL with a host, without user info, query, or fragment (trailing `/` removed) |
| — (environment-only) | `NARADA_OPENAI_API_KEY` | unset | 1–1024 visible ASCII characters |
| `providers.openai.connect_timeout_seconds` | `NARADA_OPENAI_CONNECT_TIMEOUT_SECONDS` | `10` | Integer 1–300 seconds |
| `providers.openai.response_header_timeout_seconds` | `NARADA_OPENAI_RESPONSE_HEADER_TIMEOUT_SECONDS` | `600` | Integer 1–3600 seconds |
| `providers.openai.pool_idle_timeout_seconds` | `NARADA_OPENAI_POOL_IDLE_TIMEOUT_SECONDS` | `90` | Integer 1–3600 seconds |
| `providers.openai.pool_max_idle_per_host` | `NARADA_OPENAI_POOL_MAX_IDLE_PER_HOST` | `32` | Integer 0–1024 |

Secrets (`NARADA_GATEWAY_API_KEYS` and `NARADA_OPENAI_API_KEY`) are read only
from the environment; placing them in TOML fails as an unknown field.

> [!WARNING]
> Setting `providers.openai.base_url` (or `NARADA_OPENAI_BASE_URL`) to a plain
> `http://` URL sends the provider API key unencrypted. Use `http://` only for
> local providers or tests on a trusted interface.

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

`POST /v1/chat/completions` forwards requests to `{base_url}/chat/completions`
as a native OpenAI passthrough. Inference is enabled only when both
`NARADA_GATEWAY_API_KEYS` and `NARADA_OPENAI_API_KEY` are set. When either is
missing, `/v1/chat/completions` is not routed and returns `404` with
`not_found`, and startup logs an `info` event naming the missing setting.

Clients authenticate with `Authorization: Bearer <gateway key>`. The examples
read one of the configured gateway keys from a client-side `GATEWAY_KEY`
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
| Missing, malformed, or unknown gateway API key (includes `WWW-Authenticate: Bearer`) | 401 | `unauthorized` |
| Upstream connection or TLS failure | 502 | `upstream_unavailable` |
| Upstream protocol error before response headers | 502 | `upstream_error` |
| No response headers within `response_header_timeout_seconds` | 504 | `upstream_timeout` |

If an upstream failure occurs after response headers are sent, Narada closes
the client response stream with an error instead of appending a JSON body.

## Docker

```sh
docker build -t narada:local .
docker run --rm -p 127.0.0.1:4000:4000 narada:local
```

The container runs as a non-root user and binds to `0.0.0.0:4000`.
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
