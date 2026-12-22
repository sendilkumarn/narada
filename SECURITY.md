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
and licenses, plus weekly scheduled Trivy container image scans
(`.github/workflows/security.yml`). A standalone `fuzz/` crate targets SSE
framing, protocol translation, and usage extraction. Keep the executable's
lockfile in version control and review dependency and feature changes.
Investigate advisories and prefer upgrades or removal of affected dependencies.
Track any justified exception with its scope, rationale, and review plan.
[RustSec](https://rustsec.org/)

## Admin RBAC

Admin keys configured under `[[admin.keys]]` or `NARADA_ADMIN_KEYS` support an
explicit `role` (`admin` or `read_only`, default `admin`; see
[ADR-015](docs/adr/015-admin-rbac.md)). Keys with `role = "read_only"` may call
`GET` and `HEAD` endpoints only; every mutating request (`POST`, `PUT`, `PATCH`,
`DELETE`) is rejected with `403 permission_denied` before reaching control-plane
handlers. Use `read_only` keys for metrics scrapers, dashboards, and audit
reviewers.

## Current limitations

Narada is pre-release software. It binds to loopback by default and serves
plain HTTP unless TLS is configured (`[server.tls]`, `[admin.tls]`). Before
exposing it to a network, enable TLS or put a TLS-terminating proxy in front.

AWS credentials for Bedrock are read from the environment once, at startup.
Narada does not refresh temporary credentials or use instance, pod, or web
identity roles, so restart it before a session token expires.

With `[cache]` enabled, completions stay in process memory for up to
`cache.ttl_seconds`, shared by the keys of one team.

Gateway authentication accepts static shared keys loaded from
`NARADA_GATEWAY_API_KEYS` and virtual keys defined in TOML. The OpenAI route
accepts `Authorization: Bearer` only; the Anthropic route accepts `x-api-key`
or `Authorization: Bearer` (with exactly one credential header present). Static
keys are unrestricted. Virtual keys belong to teams in organizations and carry
route and model permissions. Virtual keys, teams, and organizations may carry
rate, concurrency, budget, and token-quota limits (see below); static keys are
never limited. Persistent storage is optional (see below). Static gateway keys and the
configured provider keys (`NARADA_OPENAI_API_KEY`,
`NARADA_ANTHROPIC_API_KEY`, and each custom provider's
`NARADA_PROVIDER_<NAME>_API_KEY`) are held in memory from environment variables
and omitted from logs, errors, and debug output.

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

Custom providers (`[providers.custom.<name>]`) accept `https://` base URLs,
or `http://` only for loopback hosts. Their keys come only from the
environment and are never stored in the database. Their static `headers` are
meant for non-secret values: they live in the configuration file and appear in
every request to that provider, so do not put credentials there. Narada never
logs header values, URLs, or keys of custom providers; startup logs name only
the provider, its dialect, and whether it is enabled. A custom provider
receives the same request content as a built-in provider, so declare only
endpoints you trust with prompts and completions.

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

With `storage.sqlite_path`, Narada keeps its catalog in a SQLite file (see
[PostgreSQL and clusters](#postgresql-and-clusters) for the shared database). The file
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

The admin listener binds to `127.0.0.1:9090` by default and runs whenever
admin keys are configured, with or without storage. Do not expose it publicly. If
it must be reachable remotely, set `[admin.tls]` (ideally with
`client_ca_path`) or put a TLS-terminating reverse proxy in front of it, and
restrict who can connect. Admin keys are stored only as SHA-256
hashes and are separate from gateway keys: gateway keys are never accepted on
the admin listener, and admin keys never authenticate inference. Use keys from
`narada keys generate`, and rotate an admin key by editing the configuration
and restarting. By default an admin key (`role = "admin"`) can change every
tenant's keys, limits, and aliases, so protect it like a root credential. For
monitoring, billing queries, and read-only operators, assign `role = "read_only"`
(or `:read_only` in `NARADA_ADMIN_KEYS`), which restricts the key to `GET` and
`HEAD` requests and returns `403 permission_denied` on mutating methods.

Every management change and import appends an audit row with the actor, action,
target, and the names of changed fields. The audit log never records values,
key material, or hashes, and Narada never deletes audit rows. Generated keys
are returned once, and every admin response carries `cache-control: no-store`
and `x-content-type-options: nosniff`; make sure clients and
proxies do not log response bodies. Admin errors never echo input values or
reveal database details. Identifiers appear in audit rows and logs, so do not
place secrets in them.

## Limits and budgets

Rate limits, concurrency limits, budgets, and token quotas are guard rails, not
billing. Their state (token buckets, in-flight counts, spend, and outstanding
reservations) is held in memory per process and, without PostgreSQL storage, is
not shared across replicas, so each replica enforces its own copy of every limit. A restart restores full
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

## Webhooks

Webhooks send usage events (identifiers, models, token counts, and costs) and
audit events (actors, actions, targets, and field names) to the configured
URLs. They never contain prompts, completions, or key material, but they reveal
tenant activity and spend, so send them only to receivers you control. URLs
must be `https`, except `http` to a loopback host for local receivers and
testing. Narada never logs webhook URLs, secrets, or response bodies.

Each delivery is signed with HMAC-SHA256 over `<timestamp>.<body>`, keyed with
the webhook's secret, which is read only from
`NARADA_WEBHOOK_<NAME>_SECRET` and is never accepted in the configuration
file. Use a random secret of at least 32 characters (for example
`openssl rand -hex 32`), give each webhook its own, and rotate it by changing
the variable and restarting while the receiver briefly accepts both values.
Receivers should:

- verify the signature over the raw request body bytes before parsing, with a
  constant-time comparison, and reject requests without a valid `v1=`
  signature;
- reject timestamps outside a replay window (5 minutes is a reasonable
  default; keep clocks synchronized). The timestamp is set on every attempt,
  so retries stay inside the window;
- remember recently seen `narada-webhook-id` values for at least the replay
  window and ignore repeats. Delivery is at least once, so a retry of an
  accepted batch can arrive again, and a captured request can be replayed
  within the window.

Webhook queues are bounded and in memory. Events are dropped, counted, and
logged when a queue is full, when a receiver rejects a batch, when retries run
out, or at the shutdown deadline, and are lost on a crash. Do not treat
webhook deliveries as a complete record; reconcile with the usage API.

## Threat model

This section states what Narada's hardening is meant to withstand, and what it
is not. See also
[Current limitations](#current-limitations).

### Listeners and exposure

Narada runs two HTTP listeners, both on loopback by default. Each serves plain
HTTP, or HTTPS with optional client certificate verification (mTLS) when its
`tls` table is set.

- **Inference listener** (`server.host`, port 4000): serves health, readiness,
  version, and the inference routes. Inference routes need a gateway key. If
  clients must reach it over a network, enable TLS or put a TLS-terminating
  reverse proxy in front, and restrict who can connect.
- **Admin listener** (`admin.host`, port 9090): runs only when admin keys are
  configured. It serves the management API, `GET /admin/v1/status`,
  `/metrics`, and the dashboard. Everything except the dashboard's static
  assets needs an admin key, and with `admin.metrics_public` set, `/metrics`
  also needs none. Do not expose it publicly. Treat an admin key as a root
  credential for every tenant. Metrics reveal traffic volume, error rates, and
  spend by provider, so enable `metrics_public` only on a trusted network.

Gateway keys are never accepted on the admin listener, and admin keys never
authenticate inference. Neither listener trusts proxy headers: logs and
throttling use the TCP peer address.

### Timeouts and connection limits

Both listeners bound slow and idle clients. `server.header_read_timeout_seconds`
(default 30) limits how long a client may take to send request headers and
closes idle keep-alive connections. `server.request_body_timeout_seconds`
(default 60) limits a request body, failing it with `408 request_timeout`.
`server.max_connections` (default 10000, per listener) caps concurrent
connections; the rest wait in the operating system's backlog, which bounds
memory and tasks but means a flood of idle connections can still delay new
clients until timeouts reclaim them. Body size is limited by
`server.max_request_body_bytes` (admin: 1 MiB), and shutdown is bounded by
`server.shutdown_timeout_seconds`. These settings reduce slow-client and
file-descriptor exhaustion risks. They are not a substitute for a reverse
proxy or network controls against volumetric attacks.

### Admin throttling

After 10 failed authentications from one IP address in a 60-second window, the
admin listener answers every request from that address with `429 rate_limited`
and `retry-after` until the window ends, which slows online guessing of admin
keys. Admin keys are 256-bit random values, so guessing is not a practical
attack, and the throttle is a second line of defense. Only requests that carry
an `Authorization` header count, at most 10000 addresses are tracked, and state
resets on restart. Behind a reverse proxy, every client shares the proxy's
address, so one client's failures can throttle the others; enforce per-client
limits at the proxy. The inference listener does not throttle failed
authentication.

### Storage

See [Storage and the management API](#storage-and-the-management-api). The
SQLite file and its backups hold hashes and metadata, not key material,
provider credentials, or prompts. Protect their files and directories. A user
who can read the database learns tenant structure, key hashes, and usage; a
user who can write it can change authorization, so only Narada should.

### PostgreSQL and clusters

With `NARADA_STORAGE_POSTGRES_URL`, the database holds the same data as the
SQLite file, plus the cluster tables (node ids, versions, and heartbeat
times). The URL carries database credentials: Narada reads it only from the
environment, refuses it in TOML, redacts it from `Debug` output, and never
writes it, its host, or its password to errors or logs (they name the
variable and keep only SQLSTATE codes). Provide it through a secret store,
not a committed file, and give Narada's database role only the privileges it
needs on its own database or schema (it creates its tables on first start).
Back up PostgreSQL with `pg_dump` and protect the dumps like the SQLite file.

`storage.postgres_tls` defaults to `verify-full`, which verifies the server's
certificate and host name against the platform root store, as provider TLS
does. `require` encrypts but accepts any certificate, so an attacker on the
path can impersonate the server and capture the password; `disable` sends it
in clear text. Use them only on trusted networks or local sockets. A private
CA must be in the platform root store for `verify-full`.

Nodes trust each other and the database fully: every node can change the
catalog, and any principal that can write the database can change
authorization, limits, and spend for all nodes. Run every node with the same
configuration and admin keys, keep the database reachable only from Narada
nodes and operators, and do not let other applications share its role.
`LISTEN/NOTIFY` payloads carry only catalog versions. Clocks must be
synchronized (NTP): limit windows and budget periods use each node's clock.

### Telemetry

Metrics and traces are operator choices. Metrics are served only on the admin
listener, are aggregated, and have no tenant, model, or request-derived labels.
Trace export is off unless `telemetry.otlp_endpoint` is set. Spans carry the
route template, method, status, request and attempt identifiers, key,
organization, and team identifiers, provider, deployment names from
configuration, result, token counts, and cost. They never carry prompts,
completions, request or response bodies, URLs or query strings, header values,
key material, provider credentials, or the model strings clients send.
Identifiers come from configuration, so do not put secrets in them, and
remember that exported identifiers and spend reach whoever operates the
collector.

`telemetry.otlp_headers` usually holds a collector credential. It is a secret:
set it through `NARADA_TELEMETRY_OTLP_HEADERS` rather than a file, and Narada
keeps it out of logs, errors, and debug output. Use an `https://` endpoint for
any collector that is not local; a plain `http://` endpoint sends the headers
and spans unencrypted. Narada honors an incoming W3C `traceparent` for parent
and sampling decisions but never forwards it to providers. The export queue is
bounded; under pressure, spans are dropped rather than delaying requests.

### Dashboard

The dashboard is static assets served by the admin listener, and it calls the
management API from the operator's browser. It keeps the admin key in the
browser tab's `sessionStorage`, so the key is readable by scripts running in
that origin and by anyone with access to the browser profile while the tab is
open. Signing out or closing the tab clears it. To limit script injection, the
assets are served with a strict content security policy (`default-src 'none'`,
scripts, styles, images, and connections only from the same origin, no forms,
frames, or base URL changes), `referrer-policy: no-referrer`, `nosniff`, and
`no-store`, and the page builds its content without inserting untrusted markup.
Serve it only to trusted operators on trusted machines. When it is reachable
remotely, put TLS in front of the admin listener, because the key is sent as a
bearer token on every call. Do not open the dashboard on a shared or
unmanaged browser.

### WebAssembly plugins

Plugins exist only in binaries built with the `wasm` feature, including the
Docker image. A configured plugin is code that the operator chose to run on
every request. Narada sandboxes what a plugin can do, but it trusts the plugin
with the data the plugin sees.

- **What a plugin sees:** request and response bodies, including prompts,
  completions, and tool arguments. It also sees the route, the model and
  alias, and the caller's organization, team, and key identifiers. It never
  sees headers, gateway keys, provider credentials, or URLs.
- **What a plugin controls:** a plugin can deny a request or a response with a
  4xx status and a message of up to 512 bytes that the client receives. It can
  also replace a request or response body. A replaced request goes through
  key model permissions, alias resolution, limits, and translation validation
  like a client's request, so a plugin cannot widen a key's access. A plugin
  can steer a request to any model that the key may use. A replaced response
  is what metering reads, so a plugin can change the recorded usage of
  responses it replaces. When a plugin denies a response, Narada still meters
  the upstream usage.
- **Isolation:** plugins are core WebAssembly modules with no imports, so they
  have no WASI, network, filesystem, clock, randomness, or host functions.
  Narada rejects a module with any import at startup. Each call gets a fresh
  instance, so no state survives between calls or tenants. Fuel, a
  linear-memory cap, and an epoch deadline bound each call. A semaphore sized
  to the CPU count bounds concurrent calls, which run on the blocking thread
  pool and not on the async runtime. The isolation relies on wasmtime and
  Cranelift. Narada enables only the runtime and compiler, without WASI, the
  component model, garbage collection, or a compilation cache. Keep the
  dependency current with its security releases.
- **Availability:** a plugin adds latency to every request it applies to,
  up to `timeout_millis` and the wait for an execution slot. A slow plugin can
  queue requests behind the CPU-sized semaphore. With `failure = "deny"`, a
  broken plugin fails requests closed with `502 plugin_failed`. With
  `"allow"`, it fails open, and the policy it enforces is skipped.
- **Supply chain:** review plugin source as you would any code that handles
  prompts. Build plugins reproducibly, and pin each module with `sha256` so
  that a modified file stops startup. Protect the module files and the
  configuration from writes by other users.
- **Logs:** Narada logs plugin failures with the plugin name and failure kind,
  and denials with the plugin name and status. Narada never logs bodies, plugin
  input or output, or deny codes and messages.

### Out of scope

Narada does not protect against, or provide:

- Certificate issuance or renewal. Narada loads and reloads the files it is
  given.
- Defense against volumetric denial of service, or per-client rate limiting of
  unauthenticated traffic on the inference listener.
- Compromise of the host, the process, its environment, or its files by a
  local attacker, including reading provider credentials from memory or the
  environment.
- Multi-tenant isolation beyond key, team, and organization policy, such as
  separate processes or sandboxing per tenant.
- Prompt-injection, content moderation, or data-loss prevention for model
  inputs and outputs.
- Protection of data once it reaches a model provider or a telemetry
  collector.
- Coordination across replicas without PostgreSQL storage. Even with it,
  circuit breakers, admin throttling, and the response cache are per process.
- Tamper-proof audit or usage records; they are operational data, not billing
  or compliance evidence.
- Hardening of the dependencies' own defects beyond the `cargo deny` advisory
  and license checks.
