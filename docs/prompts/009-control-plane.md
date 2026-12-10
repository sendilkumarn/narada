# Narada — Milestone 9: Control plane

## 1. Objective

Add optional SQLite storage that becomes the source of truth for
organizations, teams, virtual keys, model aliases, and pricing; a
management API on a separate admin listener that changes them without a
restart; persisted usage events with query endpoints; budget and quota
spend that survives restarts; and an audit log of every management change.
Implement only this milestone. Earlier behavior and contracts stay
unchanged unless this document says otherwise.

Read [AGENTS.md](../../AGENTS.md), [ADR-003](../adr/003-single-binary-deployment.md),
[ADR-008](../adr/008-virtual-keys-and-tenancy.md),
[ADR-009](../adr/009-metering-and-usage-events.md),
[ADR-010](../adr/010-limits-and-budgets.md),
[ADR-011](../adr/011-sqlite-control-plane.md), and the
[Milestone 8 specification](008-policies-and-budgets.md) first.

## 2. Scope

In scope: SQLite storage (`rusqlite`, bundled SQLite) with versioned
migrations; the catalog (organizations, teams, keys with their allowlists
and limits, model aliases with deployments, and pricing) stored in it;
`narada db import`, `narada db backup`; live catalog changes through an
authenticated JSON management API on a separate listener; usage events
stored in SQLite and queried in aggregate; budget and quota spend rebuilt
from stored usage at startup; and an append-only audit log.

Out of scope: storing provider credentials, base URLs, or transport and
routing settings (they stay in TOML and the environment); the dashboard,
metrics, and tracing (Milestone 10); PostgreSQL and sharing state across
processes (Milestone 11); persisting rate buckets and concurrency; user
accounts, OAuth, or roles; editing the database outside Narada while it runs.

## 3. Configuration

| TOML field | Environment variable | Default | Accepted values |
| --- | --- | --- | --- |
| `storage.sqlite_path` | `NARADA_STORAGE_SQLITE_PATH` | unset | A file path; unset disables storage |
| `storage.usage_retention_days` | `NARADA_STORAGE_USAGE_RETENTION_DAYS` | unset | Integer 1–36500; unset keeps all usage |
| `storage.usage_queue_capacity` | `NARADA_STORAGE_USAGE_QUEUE_CAPACITY` | `10000` | Integer 1–1000000 |
| `admin.host` | `NARADA_ADMIN_HOST` | `127.0.0.1` | IPv4 or IPv6 address |
| `admin.port` | `NARADA_ADMIN_PORT` | `9090` | Integer 1–65535, different from `server.port` when hosts overlap |
| `admin.keys` | `NARADA_ADMIN_KEYS` | none | TOML: `[[admin.keys]]` with `id` and `sha256`. Env: comma-separated `id:sha256` |

Admin key `id`: 1–64 characters from `a–z`, `0–9`, `-`, `_`, unique. `sha256`:
64 lowercase hex characters, unique among admin keys, and never equal to a
virtual key's hash. Admin keys are generated with `narada keys generate`
like virtual keys. Errors are path-named and never contain values (for the
environment form, the variable name only).

Rules:

- The admin listener runs only when at least one admin key is configured. In
  this milestone it also requires `storage.sqlite_path`; startup fails
  otherwise (`admin.keys requires storage.sqlite_path`).
- When `storage.sqlite_path` is set, the TOML `organizations`, `models`, and
  `pricing` sections must be empty at `serve`; startup fails naming the
  section and pointing to `narada db import`. The database is authoritative.
- When storage is set, providers are enabled by their credentials and
  either a static key or storage (virtual keys may be created later through
  the API). Without storage, Milestone 6 enablement is unchanged.
- Without storage, Narada behaves exactly as in Milestone 8.

## 4. Storage

- Opened at startup (created if missing, mode `0600` on Unix, parent
  directory must exist). WAL journal, foreign keys on, a busy timeout,
  `synchronous = NORMAL`. Startup fails with a message naming the setting
  (not the path) if it cannot be opened or migrated.
- Schema versioned with `PRAGMA user_version`; migrations are embedded SQL
  applied in order in one transaction at startup. A database with a newer
  version than this binary supports is refused.
- Tables (names indicative): `organizations`, `teams`, `virtual_keys`,
  `model_aliases`, `pricing`, `usage_events`, `audit_events`. Catalog rows
  carry `created_at` and `updated_at`.
- All SQLite work runs off the async runtime (a blocking pool or a dedicated
  thread). Request paths never wait on SQLite: authentication, routing, and
  limits read the in-memory snapshot (section 6).
- Data read back from the database is validated with the same rules as TOML
  (Milestones 5–8); invalid stored data fails startup with a path-named error
  such as `invalid stored organizations[2].limits.budget_usd`.

## 5. The catalog

The catalog is the organizations (with teams and keys), model aliases, and
pricing entries of Milestones 5–8. One validation implementation serves TOML,
database rows, and API input. The JSON representation of each entity uses the
TOML field names, with RFC 3339 strings for `expires_at` and `effective_from`
(output always in UTC with `Z`).

## 6. Live snapshot

The gateway serves from an immutable snapshot built from the catalog: the key
store, policies, alias table, price table, and limiter configuration. A
successful management change commits to SQLite, then builds a new snapshot
and swaps it in atomically. Each inference request reads one snapshot at its
start and uses it throughout. Without storage the snapshot is built once from
TOML.

Across swaps:

- Circuit breakers are shared per provider and model (Milestone 5). A
  breaker's state is kept while any alias still uses that provider and
  model; new ones start closed.
- Limit state is kept for each scope whose limits are unchanged. A scope
  whose limits changed starts with full buckets, counts concurrency only for
  requests admitted after the swap, and recomputes budget and quota spend
  from stored usage for the current period. Removed scopes are dropped;
  requests in flight settle on the state they were admitted with.
- A deleted, disabled, or expired key stops authenticating for requests that
  start after the swap; requests in flight finish.

## 7. Persisted usage and budgets

- With storage, every usage event (Milestone 7) is also queued to a SQLite
  writer through a bounded queue (`storage.usage_queue_capacity`), inserted
  in batched transactions. When full, the event is dropped from the database
  (never from the log or file), with `warn` `"Usage events dropped"` and
  `sink = "database"` at most once per minute. The writer drains within the
  shutdown grace period.
- Stored per event: request and attempt ids, attempt number, timestamp
  (milliseconds), principal fields, route, provider, mode, alias, deployment
  model, model, status, stream, outcome, the four token counters, cost in
  picodollars (`NULL` when unknown, and when it exceeds `i64::MAX`), and
  pricing version.
- At startup, each scope with a budget or quota starts from the sum of stored
  costs and tokens of its events in the current period (`total`: all retained
  events). Sums are exact (no floating point, no overflow). Reservations
  kept as spent for unknown usage are not persisted.
- With `storage.usage_retention_days`, a task deletes usage events older than
  the retention once at startup and then hourly, in bounded batches.
  Retention shortens `total` budget and quota history.

## 8. Management API

Served on the admin listener under `/admin/v1`, JSON in and out (requests
with a body require `content-type: application/json`), body limit 1 MiB.

Authentication: `Authorization: Bearer <admin key>`, hashed with SHA-256 and
looked up among admin keys. Virtual and static gateway keys are never
accepted. Failures return `401 unauthorized`. The admin key id is the actor
in the audit log.

Errors use the gateway format `{"error":{"message","type","code"}}` with
codes `unauthorized` (401), `not_found` (404), `conflict` (409, duplicate ids
or hashes, deleting a non-empty organization or team, an alias whose
provider is not enabled), `invalid_request` (400 or 422 with a path-named
message relative to the request body, never echoing values),
`unsupported_media_type` (415), `payload_too_large` (413), and
`internal_error` (500, nothing about the database leaked).

Endpoints:

| Method and path | Purpose |
| --- | --- |
| `GET /admin/v1/organizations` | List organizations (without teams) |
| `POST /admin/v1/organizations` | Create (`id`, optional `routes`, `models`, `limits`) |
| `GET/PATCH/DELETE /admin/v1/organizations/{org}` | Read, update fields, delete (409 if it has teams) |
| `GET/POST /admin/v1/organizations/{org}/teams` | List, create |
| `GET/PATCH/DELETE /admin/v1/organizations/{org}/teams/{team}` | Read, update, delete (409 if it has keys) |
| `GET/POST /admin/v1/organizations/{org}/teams/{team}/keys` | List, create |
| `GET/PATCH/DELETE /admin/v1/keys/{key_id}` | Read, update, delete |
| `GET /admin/v1/models`, `PUT/GET/DELETE /admin/v1/models/{name}` | Aliases with deployments; `PUT` creates or replaces |
| `GET/POST /admin/v1/pricing`, `DELETE /admin/v1/pricing/{id}` | Price entries (immutable; replace by adding a newer `effective_from`) |
| `GET /admin/v1/usage` | Aggregated usage (below) |
| `GET /admin/v1/audit` | Audit events, newest first |

- `PATCH` replaces the fields present; `null` clears an optional field
  (`routes`, `models`, `limits`, `expires_at`). Ids are immutable.
- Creating a key: when the body has no `sha256`, Narada generates a key
  (`nk_` + 64 hex) and returns it once as `"key"` in the `201` response;
  otherwise it stores the given hash. Key material and hashes never appear in
  responses after creation, in logs, or in the audit log; responses show
  `sha256_prefix` (the first 8 hex characters). Responses that contain a key
  carry `cache-control: no-store`.
- Responses list the stored fields plus `created_at` and `updated_at`;
  lists are ordered by id and bounded by the catalog bounds.
- `GET /admin/v1/usage?from=&to=&group_by=&organization=&team=&key_id=`:
  `from` and `to` are RFC 3339 (default: the current UTC month), `to` after
  `from`, range at most 366 days; `group_by` one of `organization`, `team`,
  `key`, `provider`, `model`, `day` (default `organization`); returns
  `{"from","to","group_by","rows":[{…group fields, "requests", "attempts",
  "input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens",
  "cost_usd", "unpriced_attempts"}]}` with Milestone 7 cost formatting. At
  most 10000 rows.
- `GET /admin/v1/audit?limit=&before=`: `limit` 1–500 (default 100), `before`
  an audit event id for paging.

## 9. Audit log

Every successful management change and every `db import` appends one row in
the same transaction as the change: id, timestamp, actor (admin key id, or
`cli` for imports), action (`organization.create`, `organization.update`,
`organization.delete`, `team.*`, `key.*`, `model.put`, `model.delete`,
`pricing.create`, `pricing.delete`, `catalog.import`), target (entity type
and id), and the names of changed fields. Values, key material, and hashes
are never recorded. Each change is also logged at `info` as `"Admin change"`
with `actor`, `action`, and `target`. Audit rows are never deleted by Narada.

## 10. CLI

- `narada db import --config <file>`: loads the configuration, opens storage,
  and copies the TOML `organizations`, `models`, and `pricing` into an empty
  catalog in one transaction (with one `catalog.import` audit row). Refuses if
  the database already has catalog rows. Prints counts.
- `narada db backup --config <file> <destination>`: writes a consistent copy
  of the database with SQLite's online backup (mode `0600`), refusing to
  overwrite an existing file. Restore by stopping Narada and replacing the
  file.

## 11. Logging

- Startup: `info` `"Storage opened"` with `schema_version`; `"Admin listener
  bound"` with the address; `"Catalog loaded"` with counts.
- Admin HTTP requests log `"HTTP request completed"` with `listener =
  "admin"`, the matched route template, status, and duration; never bodies,
  ids in paths, query strings, or tokens.
- `"Admin change"` as above; admin authentication failures `info`
  `"Admin request denied"` without the token.

## 12. Module boundaries

- `config.rs`: `[storage]`, `[admin]`, and parsing TOML into the catalog.
- `catalog/`: catalog spec types (serde, TOML and JSON), shared validation,
  validated catalog types, and building the runtime snapshot pieces.
- `storage/`: SQLite connection management, migrations, catalog rows, the
  usage writer, usage and spend queries, audit rows, backup, and retention.
- `control/`: the management service: applies validated changes to storage
  and swaps the live snapshot; owns the admin key store.
- `admin/`: the admin router, authentication, handlers, and JSON shapes.
- `routes::inference`: reads the live snapshot per request.
- `limits/`, `routing/`: reconfiguration that keeps unchanged state.

## 13. Tests

Migrations from empty and refusal of newer versions; file permissions;
catalog round trips (TOML → database → catalog) and stored-data validation;
every API endpoint, error code, and bound, including no key material or
hashes in responses after creation, logs, or audit rows; changes take effect
on the next inference request without restart (new key authenticates,
deleted key gets 401, changed limits apply, alias changes route); breaker and
limit state kept across unrelated changes; usage persisted and aggregated
exactly; budgets surviving a restart (spend rebuilt from storage); retention;
queue overflow warnings; `db import` and `db backup`; admin keys and gateway
keys never interchangeable; a binary test that starts with storage, creates a
key through the API, uses it for inference against a mock, and reads usage
and audit back.

## 14. Documentation

README (status banner; a "Storage and management API" section: configuration,
import, backup and restore, endpoints, examples), `SECURITY.md` (database file
contents and permissions, admin listener exposure, admin keys, audit log),
`docs/architecture.md`, `ROADMAP.md`, `.env.example`, and
`config/narada.example.toml`.
