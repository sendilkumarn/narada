# Security policy

## Reporting vulnerabilities

Report vulnerabilities privately through GitHub's
[private vulnerability reporting form](https://github.com/narada-sh/narada/security/advisories/new),
also available from the repository's **Security** tab under **Report a
vulnerability**. Keep exploitable details out of public issues, pull
requests, and discussions.

Include the affected version, environment, impact, and a minimal
reproduction with dummy data. Coordinate disclosure with maintainers so they
have an opportunity to investigate and address the issue.
[About private vulnerability reporting](https://docs.github.com/en/code-security/security-advisories/guidance-on-reporting-and-writing-information-about-vulnerabilities/privately-reporting-a-security-vulnerability)

## Credentials and logs

Keep credentials out of Git, documentation examples, test fixtures,
container layers, and reports. Keep local secrets outside the repository
and rotate any credentials that have been exposed. Logs should omit
authorization headers, keys, URLs with secret query values, prompts, and
response content.

## Dependency security

The CI policy runs `cargo deny check` to evaluate dependency advisories
and licenses. Keep the executable's lockfile in version control and review
dependency and feature changes. Investigate advisories and prefer upgrades
or removal of affected dependencies. Track any justified exception with its
scope, rationale, and review plan. [RustSec](https://rustsec.org/)

## Current limitations

Narada is for development and evaluation. It binds to loopback by default and
serves clients over plain HTTP without TLS termination. Keep the service on a
trusted local interface or behind a TLS-terminating reverse proxy.

Gateway authentication uses static shared keys loaded from
`NARADA_GATEWAY_API_KEYS`. The OpenAI route accepts `Authorization: Bearer`
only; the Anthropic route accepts `x-api-key` or `Authorization: Bearer` (with
exactly one credential header present). There is no per-key policy, tenant
isolation, rate limiting, usage metering, or key storage. Both gateway keys and
the configured provider keys (`NARADA_OPENAI_API_KEY` and
`NARADA_ANTHROPIC_API_KEY`) are held in memory from environment variables and
omitted from logs, errors, and debug output.

Provider-level capability flags are declared statically and enforced on
translated requests; native passthrough routes do not parse or validate request
bodies.

When a route needs to inspect `model`—`POST /v1/chat/completions` when
Anthropic is enabled or any model alias is configured, and `POST /v1/messages`
when any alias has an Anthropic deployment—Narada buffers the request body
(bounded by `server.max_request_body_bytes`) and parses it. The translator
rejects unknown parameters rather than ignoring them. Upstream Anthropic error
messages are passed through to clients on translated responses, as on native
passthrough.

Routed requests may be replayed to several deployments on retryable failures
before response headers are sent, which can execute a request more than once at
a provider. Circuit breaker state is held in memory per process and is not
shared across replicas or preserved across restarts.

Plain `http://` values for `providers.openai.base_url` and
`providers.anthropic.base_url` are accepted for local providers and testing,
but send the provider API key unencrypted. Use `https://` for any non-local
upstream.
