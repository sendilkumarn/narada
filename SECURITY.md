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

Gateway authentication accepts static shared keys loaded from
`NARADA_GATEWAY_API_KEYS` and virtual keys defined in TOML. The OpenAI route
accepts `Authorization: Bearer` only; the Anthropic route accepts `x-api-key`
or `Authorization: Bearer` (with exactly one credential header present). Static
keys are unrestricted. Virtual keys belong to teams in organizations and carry
route and model permissions. Virtual keys, teams, and organizations may carry
rate, concurrency, budget, and token-quota limits (see below); static keys are
never limited. Persistent storage is optional (see below). Static gateway keys and the
configured provider keys (`NARADA_OPENAI_API_KEY` and
`NARADA_ANTHROPIC_API_KEY`) are held in memory from environment variables and
omitted from logs, errors, and debug output.

Virtual keys are stored in configuration only as SHA-256 hashes, and Narada
never holds their key material. The hash is unsalted, which is acceptable
because keys are random and high-entropy: a salt and a slow hash defend
guessable secrets, not 256-bit random values that cannot be searched. Operators
must use keys from `narada keys generate` or another source with equivalent
entropy, never human-chosen passwords, because a weak key can be recovered from
its hash by guessing. Unknown, expired, and disabled virtual keys receive the
same `401` response, so a client cannot learn whether a key once existed.
Without storage, rotation and revocation need a restart: add the new key,
restart, move clients, then expire, disable, or remove the old key and restart.
With storage, the management API changes keys without a restart. Key material, key hashes, and model values on denied requests are
never logged. Key identifiers (`key_id`), organization and team identifiers,
and the reason for a permission denial are logged, so do not place secrets in
them.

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

## Usage events and the usage file

Usage events contain identifiers (request, attempt, key, organization, and
team), the provider-reported model name, status, token counts, and costs. They
never contain prompts, completions, gateway or provider keys, or the model
strings that clients send. Identifiers come from configuration, so do not put
secrets in them. Narada writes every event to the structured log. If
`metering.usage_log_path` is set, Narada also appends events to that file. It
creates the file with mode `0600` on Unix, but it does not change the mode of
an existing file, so check the permissions of a pre-existing file and of its
directory. Rotated files (`path.1`, `path.2`, and so on) keep the mode they
had when active and are deleted once they exceed `metering.usage_log_max_files`.
Usage data reveals tenant activity and spend, so protect it like other
operational logs and collect it over trusted channels.

The usage file is not a guaranteed audit record. When the bounded writer queue
is full, Narada drops events from the file (never from the log) and logs a
rate-limited `"Usage events dropped"` warning, and a write error also drops the
event. Usage is only as accurate as providers report it, and truncated or
unparsable responses are recorded with unknown usage and cost.

## Storage and the management API

With `storage.sqlite_path`, Narada keeps its catalog in a SQLite file. The file
holds organization, team, and key identifiers, key SHA-256 hashes, limits,
aliases, pricing, usage metadata (identifiers, models, token counts, and
costs), and audit rows. It holds no key material, provider credentials,
prompts, or completions. Narada creates it with mode `0600` on Unix but does
not change the mode of an existing file, so check it, its SQLite sidecar files
(`-wal` and `-shm`), and its directory. Treat backups from `narada db backup`
the same way: they have mode `0600`, so restrict the directory that holds them
and store them as carefully as other operational data. Do not edit the database
while Narada runs; Narada does not support it, and changes made behind its back
are neither validated nor audited.

The admin listener binds to `127.0.0.1:9090` by default and runs only when
admin keys are configured. Do not expose it publicly. It serves plain HTTP, so
if it must be reachable remotely, put a TLS-terminating reverse proxy in front
of it and restrict who can connect. Admin keys are stored only as SHA-256
hashes and are separate from gateway keys: gateway keys are never accepted on
the admin listener, and admin keys never authenticate inference. Use keys from
`narada keys generate`, and rotate an admin key by editing the configuration
and restarting. An admin key can change every tenant's keys, limits, and
aliases, so protect it like a root credential.

Every management change and import appends an audit row with the actor, action,
target, and the names of changed fields. The audit log never records values,
key material, or hashes, and Narada never deletes audit rows. Generated keys
are returned once, with `cache-control: no-store`; make sure clients and
proxies do not log response bodies. Admin errors never echo input values or
reveal database details. Identifiers appear in audit rows and logs, so do not
place secrets in them.

## Limits and budgets

Rate limits, concurrency limits, budgets, and token quotas are guard rails, not
billing. Their state (token buckets, in-flight counts, spend, and outstanding
reservations) is held in memory per process and is not shared across replicas,
so each replica enforces its own copy of every limit. A restart restores full
buckets and concurrency allowances. Without storage it also resets spend; with
storage, budget and quota spend are rebuilt from stored usage, which undercounts
events dropped from a full queue or lost in a crash. Divide limits across replicas, and use
provider-side limits and invoices as the authoritative controls.

Admission relies on conservative estimates made before the provider replies:
input tokens are a quarter of the request body size in bytes, output tokens come
from the request's maximum or `limits.default_output_tokens`, and cost uses the
highest applicable price. Estimates can differ from provider-reported usage.
Reconciliation replaces them with metered usage, but keeps the estimate as
spent when usage is unknown, so budgets err toward rejecting rather than
overspending. Concurrent requests can still overshoot a limit by in-flight
usage that exceeds its estimate. Static keys bypass every limit.

Rejections log only the request ID, key ID, the level that rejected, and the
limit code. Configured limit values and counters are not logged at `info`, and
limit responses do not reveal them.
