# Narada

**One gateway. Every model.**

> [!NOTE]
> **Status: early foundation (Milestone 1).** Narada 0.1.0 runs an HTTP
> server with health, readiness, and version endpoints but does not yet
> proxy model requests. OpenAI integration is planned for Milestone 2. See
> the [roadmap](ROADMAP.md).

Narada is an open-source AI gateway project written in Rust. Its goal is to
give applications unified access to model providers with intelligent routing,
secure inference, and centralized AI governance. Planned integrations span
hosted and self-hosted models, including OpenAI, Anthropic, Ollama, and vLLM.

Narada 0.1.0 provides the Milestone 1 foundation, including an HTTP server,
typed configuration, structured logs, request IDs, body limits, health checks,
and bounded graceful shutdown. Inference, provider integrations, and gateway
authentication are planned. Use this milestone for local development and
evaluation. See [the security policy](SECURITY.md) for deployment limitations.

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
a body. The Milestone 1 endpoints do not read request bodies.

On SIGINT or SIGTERM where supported, Narada marks itself unready, stops
accepting new connections, and drains active work. A drain that reaches the
configured deadline emits a warning and ends with a successful exit.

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
