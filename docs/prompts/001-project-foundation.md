# Narada — Milestone 1: Project Foundation

## 1. Role and objective

Act as a principal Rust engineer and infrastructure architect.

We are building **Narada**, an open-source, high-performance, secure AI gateway written in Rust, intended to be a credible alternative to LiteLLM, Bifrost and other AI gateway solutions.

Your task is to establish the technical foundation of Narada. Implement only Milestone 1, following the requirements in this document.

Do not attempt to build the entire platform in one implementation.

## 2. Project identity

- Project name: Narada
- Repository name: `narada`
- Executable name: `narada`
- Main Rust package: `narada`
- Shared core crate: `narada-core`
- Environment variable prefix: `NARADA_`
- Configuration file: `narada.toml`
- Docker image name: `narada`
- License: Apache License 2.0
- Initial version: `0.1.0`
- Development model: Open source
- Tagline: One gateway. Every model.

Project description:

Narada is an open-source, high-performance AI gateway written in Rust, providing unified access to LLM providers, intelligent routing, secure inference and centralized AI governance.

## 3. Product vision

Narada will sit between AI applications and model providers, acting as a unified entry point for inference requests.

The long-term objective is to allow developers to access any supported AI provider through a single gateway without managing individual provider integrations.

Narada should eventually support:

- OpenAI.
- Anthropic.
- Google Gemini.
- AWS Bedrock.
- Azure OpenAI.
- Google Vertex AI.
- Ollama.
- vLLM.
- OpenAI-compatible inference providers.
- Other commercial and self-hosted models.

Long-term platform capabilities include:

- Native provider API compatibility.
- Cross-provider protocol translation.
- Streaming and non-streaming inference.
- Tool and function calling.
- Structured outputs.
- Multimodal requests.
- Model aliases.
- Intelligent model routing.
- Load balancing.
- Automatic fallbacks.
- Circuit breakers.
- Virtual API keys.
- Multi-tenancy.
- Authentication and authorization.
- Rate limiting.
- Budget enforcement.
- Token usage and cost accounting.
- Observability and analytics.
- Administration APIs and dashboard.
- Extensible provider adapters.
- Plugin architecture.
- Single-binary deployment.
- Optional distributed deployment.

These capabilities define the direction of the project. They are NOT requirements to implement during Milestone 1.

## 4. Engineering principles

The following principles must guide all implementation decisions:

1. Rust-first architecture with no mandatory Python or Node.js runtime dependency.
2. Correctness before performance optimization.
3. Security and privacy by default.
4. Predictable resource consumption.
5. Bounded memory usage.
6. Minimal, carefully selected dependencies.
7. Explicit error handling.
8. Clear separation of responsibilities.
9. Native protocol passthrough wherever possible.
10. No premature abstractions.
11. No unnecessary microservices.
12. No mandatory external infrastructure for standalone deployments.
13. Automated testing.
14. Reproducible builds and benchmarks where practical.
15. Maintainable, idiomatic Rust.
16. Transparent documentation.
17. Backward compatibility considerations.
18. No hidden telemetry or analytics collection.

Never log API keys, credentials, authorization headers, sensitive prompts or confidential response content.

Prefer simple, understandable implementations over clever or excessively generalized solutions.

Do not make unverified performance or security claims.

## 5. Target architecture

Narada will initially be a modular monolith compiled into a single executable.

Logically separate the architecture into two planes.

### Data plane

Responsible for processing inference requests:

- HTTP protocol handling.
- Authentication.
- Authorization.
- Policy enforcement.
- Routing.
- Provider adapters.
- HTTP transport.
- Request and response translation.
- Streaming.
- Usage metering.
- Request lifecycle management.

### Control plane

Responsible for managing the gateway:

- Configuration.
- Provider management.
- Model management.
- API key management.
- Organizational policies.
- Budgets.
- Analytics.
- Administration APIs.
- Dashboard.
- Persistent storage.

Initially, both planes will run within the same process.

The data plane should eventually remain operational independently of non-critical control-plane components.

### Hybrid protocol architecture

Narada should eventually support two request-processing paths:

**Native passthrough**

When the incoming client protocol matches the upstream provider protocol, preserve native request and response semantics and avoid unnecessary transformations.

**Cross-provider translation**

When the incoming protocol differs from the upstream provider protocol, translate through a carefully designed internal representation.

Provider adapters should remain separate from the shared HTTP transport layer.

Do not implement the complete target architecture during this milestone. Document it and establish appropriate foundational boundaries without speculative abstractions.

## 6. Milestone 1 scope

Implement the project foundation, including:

- Cargo workspace.
- Minimal HTTP server.
- Typed configuration.
- Command-line interface.
- Health and readiness endpoints.
- Version endpoint.
- Structured logging.
- Request IDs.
- HTTP middleware.
- Graceful shutdown.
- Foundational error handling.
- Automated tests.
- Continuous integration.
- Docker packaging.
- Open-source project documentation.
- Architecture decision records.
- Persistent instructions for coding agents.

The result must be a working, compilable and testable Rust application.

It is not yet an inference gateway.

## 7. Technology stack

Use the following technologies:

- Rust stable, edition 2024.
- Cargo workspaces.
- Tokio for asynchronous execution.
- Axum for HTTP routing.
- Tower and tower-http for middleware where appropriate.
- Serde for serialization and deserialization.
- TOML for configuration.
- Clap for command-line argument parsing.
- Tracing and tracing-subscriber for structured logging.
- Thiserror for typed domain errors.
- Anyhow for executable-level error handling.

Select stable, mutually compatible dependency versions.

Commit the Cargo.lock file.

Declare shared dependencies at the workspace level where appropriate.

Enable only necessary dependency features.

Avoid unnecessary dependencies, unstable Rust features and unsafe Rust.

## 8. Repository structure

Use the following initial structure:

```text
narada/
├── .github/
│   ├── workflows/
│   │   └── ci.yml
│   ├── ISSUE_TEMPLATE/
│   │   ├── bug_report.yml
│   │   └── feature_request.yml
│   └── PULL_REQUEST_TEMPLATE.md
├── crates/
│   ├── narada/
│   │   ├── Cargo.toml
│   │   ├── src/
│   │   │   ├── main.rs
│   │   │   ├── lib.rs
│   │   │   ├── cli.rs
│   │   │   ├── config.rs
│   │   │   ├── server.rs
│   │   │   ├── telemetry.rs
│   │   │   ├── shutdown.rs
│   │   │   └── routes/
│   │   │       ├── mod.rs
│   │   │       └── health.rs
│   │   └── tests/
│   └── narada-core/
│       ├── Cargo.toml
│       └── src/
│           ├── lib.rs
│           └── error.rs
├── config/
│   └── narada.example.toml
├── docs/
│   ├── architecture.md
│   ├── adr/
│   │   ├── 001-rust-modular-monolith.md
│   │   ├── 002-hybrid-protocol-architecture.md
│   │   └── 003-single-binary-deployment.md
│   └── prompts/
│       └── 001-project-foundation.md
├── Cargo.toml
├── Cargo.lock
├── rust-toolchain.toml
├── rustfmt.toml
├── deny.toml
├── Dockerfile
├── .dockerignore
├── .gitignore
├── .env.example
├── README.md
├── ROADMAP.md
├── CONTRIBUTING.md
├── SECURITY.md
├── CODE_OF_CONDUCT.md
├── LICENSE
└── AGENTS.md
```

Treat this structure as a guideline, not an inflexible requirement.

Adjust it only when there is a concrete engineering justification and explain significant deviations.

Preserve this milestone specification under `docs/prompts/`.

Do not create empty crates for future features.

If the shared core crate has no genuine responsibility yet, explain the decision to defer its creation rather than inventing functionality to justify it.

Future crates should follow the `narada-*` naming convention.

Examples include:

- `narada-providers`
- `narada-protocol`
- `narada-router`
- `narada-streaming`
- `narada-auth`
- `narada-policy`
- `narada-metering`
- `narada-storage`
- `narada-telemetry`
- `narada-plugins`

Do not create these future crates during Milestone 1.

## 9. Cargo workspace

Create a properly configured Cargo workspace.

Requirements:

- Use Rust edition 2024.
- Use Cargo resolver version 3.
- Set the initial project version to `0.1.0`.
- Use workspace-level package metadata where appropriate.
- Declare Apache-2.0 license metadata.
- Commit Cargo.lock.
- Establish a documented minimum supported Rust version.
- Ensure the declared Rust version is compatible with dependencies.
- Forbid unsafe code in first-party crates.
- Configure appropriate linting rules without introducing excessive restrictions.

Do not invent repository URLs, maintainer names or contact information.

## 10. Command-line interface

Implement the following commands:

```bash
narada serve
narada serve --config narada.toml
narada --version
narada --help
```

Requirements:

- Provide clear help messages.
- Derive the application version from Cargo metadata.
- Return meaningful exit codes.
- Reject invalid arguments.
- Report configuration and startup errors clearly.
- Do not expose secrets in error messages.

Keep the CLI extensible for future commands without implementing speculative functionality.

## 11. Configuration system

Implement a strongly typed configuration system using Serde and TOML.

Example configuration:

```toml
[server]
host = "127.0.0.1"
port = 4000
shutdown_timeout_seconds = 30
max_request_body_bytes = 1048576

[logging]
level = "info"
format = "json"
```

Support environment variable overrides:

```text
NARADA_SERVER_HOST
NARADA_SERVER_PORT
NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS
NARADA_SERVER_MAX_REQUEST_BODY_BYTES
NARADA_LOGGING_LEVEL
NARADA_LOGGING_FORMAT
```

Configuration precedence, from highest to lowest:

1. Environment variables.
2. Explicitly selected configuration file.
3. Application defaults.

Requirements:

- Sensible defaults.
- Optional TOML configuration.
- Typed environment variable overrides.
- Explicit configuration validation.
- Clear configuration errors.
- Reject unknown TOML configuration fields where appropriate.
- Reject invalid or unsupported values.
- Reject missing explicitly requested configuration files.
- Bind to localhost by default.
- Support human-readable and JSON logging.
- Never print secrets.
- Avoid mutating process environment variables in tests.

Validate configuration before starting the HTTP server.

Document the complete configuration schema and precedence rules.

The `.env.example` file may document supported environment variables. Do not silently introduce automatic dotenv loading unless explicitly justified and documented.

## 12. HTTP server

Implement a minimal Axum HTTP server.

Expose the following endpoints.

### GET /health

Returns HTTP 200:

```json
{
  "status": "ok"
}
```

This endpoint represents process liveness.

### GET /ready

Returns HTTP 200 when Narada is ready to accept requests:

```json
{
  "status": "ready"
}
```

Returns HTTP 503 when Narada is not ready:

```json
{
  "status": "not_ready"
}
```

Readiness state must be capable of changing during the application lifecycle.

Design it so that critical dependency checks can be introduced later.

### GET /version

Returns HTTP 200:

```json
{
  "name": "narada",
  "version": "0.1.0"
}
```

Derive the application name and version from package metadata.

Keep route handlers independently testable.

Separate application router construction from TCP listener binding and executable startup.

## 13. HTTP middleware

Implement foundational HTTP middleware for:

- Request ID generation.
- Request ID propagation.
- Structured request logging.
- Request body size limits.
- Basic error responses.

Request IDs should be bounded and validated if accepting externally supplied identifiers.

Include the request ID in appropriate response headers.

Request logs should include, where available:

- Request ID.
- HTTP method.
- Matched route.
- Response status.
- Request duration.

Avoid logging arbitrary query parameters or unvalidated headers.

Requirements:

- Do not log request or response bodies.
- Do not log authorization headers.
- Do not enable permissive CORS.
- Do not introduce a blanket request timeout that would interfere with future inference streaming.
- Ensure body size limits are actually enforced, including streamed request bodies where applicable.
- Avoid panics, unwraps and expects in production request-handling paths.
- Do not introduce unsafe Rust.
- Avoid unbounded queues or background tasks.

Ensure middleware design is compatible with future streaming inference endpoints.

## 14. Error handling

Establish minimal, strongly typed error handling.

Errors should:

- Preserve internal diagnostic context.
- Support stable machine-readable error codes.
- Map appropriately to HTTP status codes.
- Avoid exposing internal implementation details.
- Produce useful structured logs.
- Be extensible for future provider-specific error formats.

For gateway-owned endpoints, use a consistent error envelope:

```json
{
  "error": {
    "code": "internal_error",
    "message": "An internal error occurred"
  }
}
```

Where practical, ensure gateway-generated errors follow this structure.

Document framework-generated responses that do not yet use this envelope.

Do not implement OpenAI-specific or Anthropic-specific error translation during this milestone.

## 15. Structured logging

Implement structured logging using Tracing.

Support:

- JSON output for production environments.
- Human-readable output for local development.
- Configurable logging levels.
- Startup logs.
- Request lifecycle logs.
- Shutdown logs.
- Error diagnostics.

Never log secrets, credentials or sensitive request content.

Do not add external telemetry exporters or remote analytics services.

Avoid duplicate global subscriber initialization in tests.

## 16. Graceful shutdown

Handle SIGINT and SIGTERM where supported.

When shutdown is initiated:

1. Mark the application as not ready.
2. Stop accepting new connections.
3. Allow active requests to complete within a configurable deadline.
4. Terminate remaining work after the deadline.
5. Exit cleanly.
6. Emit structured shutdown logs.

Ensure the shutdown timeout is enforced rather than merely configured.

Use bounded waiting and cancellation mechanisms.

The implementation should later support long-running inference streams.

Test shutdown behavior using deterministic synchronization where practical.

## 17. Security requirements

Security must be part of the project foundation.

Implement or establish:

- Secure localhost binding by default.
- Request body size limits.
- Input validation.
- Safe error responses.
- No sensitive request logging.
- Least-privilege container execution.
- Dependency advisory checks.
- Dependency license checks.
- No committed credentials.
- No hidden network activity.
- No unsafe Rust in first-party code.

Ensure `.gitignore` excludes:

- `target/`
- Local configuration containing secrets.
- `.env` files.
- Private keys.
- Local logs.
- Temporary development artifacts.

Keep sanitized example configuration files tracked.

Document that Milestone 1 does not implement authentication or production inference security.

Do not describe Narada as production-ready.

## 18. Automated testing

Write meaningful unit and integration tests.

At minimum, test:

- Health endpoint.
- Readiness endpoint when ready.
- Readiness endpoint when not ready.
- Version endpoint.
- Default configuration.
- TOML configuration loading.
- Environment variable precedence.
- Invalid configuration values.
- Unknown configuration fields.
- Missing explicit configuration files.
- Request ID generation and propagation.
- Request body size enforcement.
- Graceful shutdown.
- Error response serialization.
- Relevant CLI behavior.

Use an appropriate test-only route to verify request body size enforcement.

Requirements:

- Tests must not require external services.
- Tests must not require provider credentials.
- Test execution must not require internet access after dependencies are installed.
- Avoid race conditions.
- Avoid unnecessary sleeps.
- Avoid global environment mutation.
- Prefer deterministic tests.
- Do not disable or ignore failing tests to achieve a passing build.
- Do not add tests that merely assert implementation details without verifying behavior.

## 19. Continuous integration

Create a GitHub Actions CI workflow.

Configure CI for pull requests and pushes to the primary branch.

Run the following checks:

```bash
cargo fmt --all -- --check

cargo clippy --workspace --all-targets --all-features --locked -- -D warnings

cargo test --workspace --all-features --locked

cargo build --workspace --release --locked

cargo deny check
```

Include:

- Rust toolchain installation.
- Appropriate dependency caching.
- Formatting checks.
- Clippy linting.
- Automated tests.
- Release compilation.
- Dependency advisory checks.
- Dependency license checks.

Use least-privilege GitHub Actions permissions.

Pin third-party GitHub Actions to reviewed commit SHAs where practical.

Do not introduce fabricated action commit hashes.

Document the dependency security policy.

Do not configure automated publishing, deployment or release creation during this milestone.

## 20. Docker packaging

Create a multi-stage Dockerfile.

Requirements:

- Compile Narada in release mode.
- Use a minimal compatible runtime image.
- Run as a non-root user.
- Include required runtime certificates.
- Do not embed credentials.
- Support graceful shutdown.
- Use an appropriate executable entry point.
- Document container port mapping.
- Avoid unnecessary runtime dependencies.
- Use the committed Cargo.lock file.

The normal executable should bind to `127.0.0.1` by default.

The container should explicitly configure Narada to bind to `0.0.0.0`.

Target Docker usage:

```bash
docker build -t narada:local .

docker run --rm \
  -p 127.0.0.1:4000:4000 \
  narada:local
```

Do not push the image to a container registry.

If Docker is unavailable, state that the Dockerfile was created but could not be validated.

## 21. Open-source documentation

### README.md

Create a professional, concise README containing:

- Narada project name and tagline.
- Project description.
- Product vision.
- Current implementation status.
- Architecture overview.
- Prerequisites.
- Installation and build instructions.
- Configuration instructions.
- Running the application.
- Health endpoint examples.
- Docker instructions.
- Testing instructions.
- Roadmap.
- Contribution guidance.
- Apache 2.0 license.

Clearly distinguish implemented capabilities from planned features.

Do not include fabricated benchmark results, customer testimonials, adoption statistics or CI badges pointing to nonexistent repositories.

### LICENSE

Include the complete, official Apache License 2.0 text.

Do not invent copyright ownership details.

### CONTRIBUTING.md

Document:

- Development environment setup.
- Project structure.
- Coding standards.
- Testing requirements.
- Pull request expectations.
- Architecture decision records.
- Dependency management.
- Security requirements.
- Contribution workflow.

Do not introduce a contributor license agreement without explicit approval.

### SECURITY.md

Document:

- Security reporting expectations.
- Avoidance of public disclosure of exploitable vulnerabilities.
- Credential handling.
- Dependency security practices.
- Current project maturity and limitations.

Do not invent a security email address or claim that a private reporting channel exists.

Mark unresolved reporting-channel details clearly.

### CODE_OF_CONDUCT.md

Include an appropriate established open-source code of conduct.

Preserve its attribution and license requirements.

Do not invent enforcement contacts.

## 22. Architecture documentation

Create `docs/architecture.md`.

Explain:

- Narada's purpose.
- System boundaries.
- Data plane and control plane.
- Modular monolith architecture.
- Native protocol passthrough.
- Cross-provider protocol translation.
- Provider adapters.
- Shared HTTP transport.
- Streaming architecture.
- Authentication and authorization.
- Routing and resilience.
- Policy enforcement.
- Usage metering.
- Storage.
- Observability.
- Deployment modes.

Include a simple Mermaid architecture diagram.

Clearly distinguish the current architecture from the intended future architecture.

Do not present planned components as implemented.

## 23. Architecture decision records

Create the following ADRs.

### ADR-001: Rust and modular monolith

Explain:

- Why Rust was selected.
- Why a modular monolith is the initial architecture.
- Alternatives considered.
- Trade-offs.
- Long-term implications.

### ADR-002: Hybrid protocol architecture

Explain:

- Native passthrough.
- Cross-provider translation.
- Why an OpenAI-only internal protocol is insufficient.
- Separation between provider adapters and HTTP transport.
- Preservation of provider-native capabilities.
- Trade-offs and unresolved questions.

### ADR-003: Minimal infrastructure and single-binary deployment

Explain:

- Why Narada should initially require no external database.
- Why a single executable is preferred.
- Potential future standalone storage.
- Potential future distributed storage.
- Operational simplicity.
- Migration considerations.

Each ADR should contain:

- Title.
- Status.
- Context.
- Decision.
- Alternatives.
- Consequences.

Mark decisions as accepted or proposed according to their actual status.

Do not prematurely finalize implementation details that require future research.

## 24. Project roadmap

Create `ROADMAP.md` with the following milestones.

### Milestone 1 — Project foundation

- Cargo workspace.
- HTTP server.
- Configuration.
- Logging.
- Testing.
- CI.
- Docker.
- Documentation.

### Milestone 2 — OpenAI native integration

- Shared HTTP transport.
- Connection pooling.
- OpenAI Chat Completions passthrough.
- Streaming.
- Cancellation.
- Provider credentials.
- Minimal gateway authentication before exposing inference endpoints.
- Integration tests using mock upstream providers.

### Milestone 3 — Anthropic native integration

- Anthropic Messages API.
- Native request handling.
- Streaming.
- Provider-specific error handling.
- Capability modeling.

### Milestone 4 — Protocol translation

- Internal protocol representation.
- OpenAI-to-Anthropic translation.
- Streaming event translation.
- Tool calling.
- Capability validation.

### Milestone 5 — Routing and resilience

- Model aliases.
- Provider deployments.
- Priority routing.
- Weighted routing.
- Retries.
- Fallbacks.
- Circuit breakers.

### Milestone 6 — Authentication and authorization

- Virtual API keys.
- Key rotation.
- Permissions.
- Model access restrictions.
- Organizations.
- Teams.
- Tenant isolation.

### Milestone 7 — Metering

- Token usage accounting.
- Versioned model pricing.
- Cost calculation.
- Usage events.
- Request and attempt identifiers.

### Milestone 8 — Policies and budgets

- Rate limiting.
- Concurrency limits.
- Budget reservations.
- Budget reconciliation.
- Usage quotas.

### Milestone 9 — Control plane

- SQLite standalone storage.
- Management API.
- Persistent provider configuration.
- API key management.
- Audit logs.

### Milestone 10 — Operations and production hardening

- Administration dashboard.
- OpenTelemetry.
- Metrics.
- Security hardening.
- Compatibility testing.
- Reproducible benchmarks.

### Milestone 11 — Distributed deployment

- PostgreSQL.
- Distributed rate limiting.
- Distributed budget enforcement.
- Horizontal scaling.
- High availability.

### Milestone 12 — Extensibility

- Provider extension mechanisms.
- Plugin architecture.
- Potential WebAssembly integration.
- Advanced routing.
- Ecosystem integrations.

Treat this roadmap as provisional.

Future milestones must be specified and reviewed independently before implementation.

## 25. AGENTS.md

Create an `AGENTS.md` file in the repository root.

This file provides persistent engineering instructions for Codex and other coding agents.

Include:

- Project purpose.
- Architectural principles.
- Repository structure.
- Rust coding conventions.
- Dependency management.
- Security requirements.
- Testing requirements.
- Error handling conventions.
- Logging requirements.
- Documentation requirements.
- Performance considerations.
- Definition of done.
- Instructions to avoid scope creep.

Require future coding agents to:

1. Read AGENTS.md before modifying the repository.
2. Read the relevant milestone specification.
3. Inspect existing implementations and architecture decisions.
4. Preserve unrelated user changes.
5. Follow established architectural boundaries.
6. Run formatting, compilation, linting and tests after changes.
7. Add meaningful tests for new behavior.
8. Document significant architectural decisions.
9. Distinguish implemented features from planned functionality.
10. Never commit credentials or secrets.
11. Avoid unnecessary dependencies.
12. Never perform destructive Git operations without explicit authorization.
13. Never commit, push or publish without explicit authorization.
14. Stop when the requested milestone is complete.

Historical prompts under `docs/prompts/` are implementation records, not automatically active instructions.

Current approved requirements and architecture decisions supersede historical specifications when they conflict.

## 26. Explicit scope restrictions

Do NOT implement the following during Milestone 1:

- OpenAI integration.
- Anthropic integration.
- Other LLM provider integrations.
- LLM inference endpoints.
- Cross-provider translation.
- SSE streaming.
- Provider abstractions without a concrete implementation need.
- Routing engines.
- Model registries.
- API key authentication.
- Multi-tenancy.
- PostgreSQL.
- SQLite.
- Redis.
- Billing systems.
- Rate limiting systems.
- Budget enforcement.
- React dashboards.
- WebAssembly plugins.
- Semantic caching.
- Guardrails.
- MCP gateways.
- Kubernetes manifests.
- Terraform modules.
- Microservices.
- External telemetry services.
- Automated releases.

Do not create placeholder implementations that pretend these features work.

Do not introduce speculative abstractions solely because they may be useful in future milestones.

## 27. Implementation process

Before modifying files:

1. Inspect the repository and current Git working tree.
2. Identify existing files and conventions.
3. Read existing AGENTS.md if present.
4. Preserve unrelated changes.
5. Check the available Rust toolchain and development environment.
6. Provide a concise implementation plan.
7. Identify significant conflicts with the specification.

Then implement the actual milestone.

Do not stop after producing a plan.

Create the files, implement functionality and write tests.

Run the required validation commands.

Fix compilation errors, lint violations and failing tests.

Do not silently suppress warnings, weaken security checks or disable tests to make validation pass.

If a requirement cannot be satisfied, explain the blocker and implement the remaining requirements where possible.

Do not perform destructive operations.

Do not create remote repositories, commit, push, publish packages or deploy infrastructure without explicit approval.

## 28. Validation commands

Execute the following commands where supported:

```bash
cargo fmt --all

cargo fmt --all -- --check

cargo check --workspace --all-targets --all-features --locked

cargo clippy --workspace --all-targets --all-features --locked -- -D warnings

cargo test --workspace --all-features --locked

cargo build --workspace --release --locked

cargo deny check
```

Start the application:

```bash
cargo run -p narada -- serve
```

Validate the endpoints:

```bash
curl -i http://127.0.0.1:4000/health

curl -i http://127.0.0.1:4000/ready

curl -i http://127.0.0.1:4000/version
```

Validate configuration loading:

```bash
cargo run -p narada -- serve \
  --config config/narada.example.toml
```

Validate CLI behavior:

```bash
cargo run -p narada -- --help

cargo run -p narada -- --version
```

Ensure any test servers started during validation are shut down afterward.

Validate Docker packaging if Docker is available.

Report actual command outcomes rather than assuming success.

## 29. Acceptance criteria

Milestone 1 is complete when:

- [ ] The Narada Cargo workspace exists.
- [ ] The workspace compiles successfully.
- [ ] The executable is named `narada`.
- [ ] The application starts successfully.
- [ ] The CLI behaves as documented.
- [ ] `/health` works correctly.
- [ ] `/ready` works correctly.
- [ ] `/version` works correctly.
- [ ] Configuration is typed and validated.
- [ ] Environment variable overrides work.
- [ ] Request IDs are implemented.
- [ ] Request body size limits are enforced.
- [ ] Structured logging is implemented.
- [ ] Sensitive request content is not logged.
- [ ] Graceful shutdown is implemented.
- [ ] Shutdown deadlines are enforced.
- [ ] Automated tests pass.
- [ ] Formatting checks pass.
- [ ] Clippy checks pass.
- [ ] Release compilation succeeds.
- [ ] Dependency auditing is configured.
- [ ] GitHub Actions CI is configured.
- [ ] Dockerfile is present.
- [ ] Apache 2.0 license is included.
- [ ] README is accurate.
- [ ] Architecture documentation exists.
- [ ] Architecture decision records exist.
- [ ] ROADMAP.md exists.
- [ ] CONTRIBUTING.md exists.
- [ ] SECURITY.md exists.
- [ ] AGENTS.md exists.
- [ ] No unnecessary future functionality has been implemented.
- [ ] No secrets are committed.
- [ ] No unauthorized Git or publishing operations have been performed.

Mark an acceptance criterion as completed only when it has actually been implemented or verified.

Clearly identify any unverified or incomplete criteria.

## 30. Final implementation report

After completing the milestone, provide a structured report containing:

### Implementation summary

Describe what was implemented.

### Repository structure

Show the resulting repository tree.

### Architectural decisions

Explain the significant decisions made during implementation.

### Files created and modified

List the important files and their responsibilities.

### Validation results

Report:

- Formatting result.
- Compilation result.
- Clippy result.
- Test result.
- Number of tests passed and failed.
- Release build result.
- Dependency audit result.
- HTTP endpoint validation results.
- Docker validation result.

### Security review

Describe implemented protections and remaining limitations.

### Deviations from the specification

Explain every significant deviation and why it was necessary.

### Known limitations

Identify missing functionality, technical debt and unresolved risks.

### Acceptance criteria

Report completed, incomplete and unverified criteria.

### Recommendations for Milestone 2

Provide concise recommendations for implementing native OpenAI passthrough, shared HTTP transport, streaming and minimal inference authentication.

### Final instructions

Do not begin Milestone 2.

Do not commit or push changes.

Stop after completing Milestone 1 and delivering the implementation report for review.
