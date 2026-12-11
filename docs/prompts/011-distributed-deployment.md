# Narada — Milestone 11: Distributed deployment

## 1. Objective

Let several Narada nodes serve one deployment behind a load balancer, sharing
one PostgreSQL database: the same catalog, management API, persisted usage,
audit log, and limits enforced across nodes. Implement only this milestone.
Earlier behavior and contracts stay unchanged unless this document says
otherwise; SQLite and stateless TOML deployments behave exactly as in
Milestone 10.

Read [AGENTS.md](../../AGENTS.md), [ADR-011](../adr/011-sqlite-control-plane.md),
[ADR-013](../adr/013-postgres-and-cluster-coordination.md), and the
[Milestone 9](009-control-plane.md) and [Milestone 10](010-operations-and-hardening.md)
specifications first.

## 2. Scope

In scope: PostgreSQL as a second storage backend with the same schema and
API semantics as SQLite; catalog change propagation between nodes; a node
registry with heartbeats; cluster-wide enforcement of rate, token, and
concurrency limits, budgets, and quotas; readiness that reflects database
reachability; migration of a SQLite database to PostgreSQL; and
documentation for horizontally scaled, highly available deployments.

Out of scope: Redis or any other coordination service; multi-region
databases; running the database (operators provide PostgreSQL 14 or later);
leader election beyond advisory locks; sharding.

## 3. Configuration

| TOML field | Environment variable | Default | Accepted values |
| --- | --- | --- | --- |
| — | `NARADA_STORAGE_POSTGRES_URL` | unset | `postgres://` or `postgresql://` URL; environment only (it contains credentials); unset disables PostgreSQL |
| `storage.postgres_tls` | `NARADA_STORAGE_POSTGRES_TLS` | `verify-full` | `disable`, `require` (encrypted, server not verified), `verify-full` (certificate and host name verified with the platform roots) |
| `storage.postgres_pool_size` | `NARADA_STORAGE_POSTGRES_POOL_SIZE` | `16` | Integer 1–1024 |
| `storage.postgres_connect_timeout_seconds` | `NARADA_STORAGE_POSTGRES_CONNECT_TIMEOUT_SECONDS` | `5` | Integer 1–300 |
| `cluster.node_id` | `NARADA_CLUSTER_NODE_ID` | generated | 1–64 characters from `a–z`, `0–9`, `-`, `_`; generated per process (`node-` and 12 random hex) when unset |
| `cluster.heartbeat_seconds` | `NARADA_CLUSTER_HEARTBEAT_SECONDS` | `5` | Integer 1–60 |
| `cluster.node_ttl_seconds` | `NARADA_CLUSTER_NODE_TTL_SECONDS` | `20` | Integer, at least 3 × `heartbeat_seconds`, at most 600 |
| `cluster.catalog_poll_seconds` | `NARADA_CLUSTER_CATALOG_POLL_SECONDS` | `10` | Integer 1–3600 |
| `cluster.lease_fraction` | `NARADA_CLUSTER_LEASE_FRACTION` | `0.05` | Decimal 0.001–1.0 |
| `cluster.flush_millis` | `NARADA_CLUSTER_FLUSH_MILLIS` | `1000` | Integer 50–60000 |

Rules:

- `NARADA_STORAGE_POSTGRES_URL` and `storage.sqlite_path` are mutually
  exclusive; startup fails naming both settings. A `postgres_url` key in the
  TOML `[storage]` table is rejected with a message pointing to the
  environment variable. The URL, its password, and its host never appear in
  errors or logs; errors name the variable.
- With PostgreSQL every Milestone 9 rule that applies to "storage" applies
  (database authoritative, TOML catalog sections must be empty, admin
  listener, usage persistence, retention). `storage.usage_queue_capacity` and
  `storage.usage_retention_days` apply to both backends.
- `cluster.*` settings are accepted only with PostgreSQL; set without it,
  startup fails (`cluster settings require NARADA_STORAGE_POSTGRES_URL`).
- `verify-full` uses the same platform root store as provider TLS.

## 4. PostgreSQL storage

- One bounded connection pool (`storage.postgres_pool_size`). Every wait for
  a connection and every statement is bounded (connect timeout; a statement
  timeout of 10 s set per session). No request path waits on PostgreSQL
  except the admissions described in section 7.
- Schema versioned in a `narada_schema` table; embedded migrations applied
  in order in one transaction under a PostgreSQL advisory lock at startup, so
  concurrent node starts are safe. A newer schema than this binary supports
  is refused, as with SQLite.
- The same tables, columns, constraints, and JSON spec representation as
  SQLite (Milestone 9, section 4), using `BIGINT`, `TEXT`, and `JSONB`/`TEXT`
  as appropriate, plus the cluster tables of sections 5–7. Costs stay exact
  integers in picodollars; sums are exact (`NUMERIC` aggregates converted
  without floating point).
- Reads, changes with their audit row, usage inserts (batched, same bounded
  queue and drop behavior), usage queries, audit pages, spend sums, and
  retention behave exactly as with SQLite, and the management API returns
  identical responses for identical operations. Retention runs on one node
  at a time (`pg_try_advisory_lock`).
- `narada db import` works with either backend (the backend comes from the
  same configuration `serve` uses). `narada db copy --from-sqlite <path>`
  copies the catalog, usage events, and audit events of a SQLite database
  into an empty PostgreSQL database in one transaction, refusing a
  non-empty target. `narada db backup` with PostgreSQL fails with a message
  recommending `pg_dump`.

## 5. Nodes and catalog propagation

- Each node registers in `cluster_nodes` (id, version, started, last
  heartbeat) at startup, heartbeats every `cluster.heartbeat_seconds`, and
  deletes its row on graceful shutdown. A node whose heartbeat is older than
  `cluster.node_ttl_seconds` is dead: its leases and holds (sections 6–7) no
  longer count and any node may delete them. Two live nodes with the same
  `node_id` are refused at startup (`cluster.node_id is in use`).
- A `catalog_version` counter is incremented in the same transaction as
  every catalog change and its audit row, which also sends
  `NOTIFY narada_catalog`. Each node listens on a dedicated connection and
  also polls the version every `cluster.catalog_poll_seconds`; when the
  version differs from its snapshot's, it reloads the catalog and swaps the
  snapshot (Milestone 9, section 6 semantics, including breaker and limit
  state carry-over). A lost listener connection is re-established with
  bounded backoff; polling covers the gap.
- Management changes may be made on any node. A change validates against
  the node's current catalog and commits only if the stored version is still
  the one that catalog was loaded at (checked under a row lock in the commit
  transaction). Otherwise the node reloads and revalidates, up to 3 times,
  then returns `409` with code `catalog_conflict`. The node that made a
  change swaps before responding, as in Milestone 9.
- `GET /admin/v1/status` gains `backend` (`sqlite` or `postgres`) and, with
  PostgreSQL, `node_id`, `catalog_version`, and `nodes` (id, version, last
  heartbeat age in seconds, for live nodes).

## 6. Cluster limits: rates and concurrency

With PostgreSQL, limits are enforced across all live nodes. Without it,
Milestone 8 enforcement is unchanged.

- **Requests and tokens per minute** use fixed windows aligned to the UTC
  minute, counted in `limit_windows` (scope, kind, window start, used). A
  node admits from a local allowance it claims in blocks of
  `max(1, ceil(limit × cluster.lease_fraction))` with one atomic conditional
  update that never takes the window's total past its limit (the last claim
  may be partial). Unused allowance expires with its window. The limit is
  therefore never exceeded; at most one block per node per scope goes
  unused. Actual token usage above the estimate is added to the window
  afterwards, as Milestone 8 charges the bucket.
- **Concurrency** uses leases in `concurrency_leases` (scope, node, slots).
  A node claims slots in blocks under the same rule (the sum of live leases
  never exceeds `max_concurrent_requests`) and returns slots it has not used
  for one heartbeat. Leases of dead nodes stop counting.
- `retry-after` for a rejected window is the seconds until the next window.
  The rejection codes and levels are those of Milestone 8.

## 7. Cluster limits: budgets and quotas

- Budgets and token quotas stay exact across nodes. `limit_ledgers` (scope,
  kind, period key, spent) holds each scope's settled spend for the current
  period; a missing row is created from the sum of stored usage for the
  period (Milestone 9 seeding) with an insert that tolerates concurrent
  creation. `ledger_holds` (scope, kind, period key, node, reserved) holds
  each node's outstanding reservations.
- Admission of a request whose scopes have a budget or quota runs one
  transaction that locks the scope's ledger row, and admits only if `spent`
  plus the holds of live nodes plus this estimate stays within the limit,
  then increases this node's hold. Checks across levels remain
  all-or-nothing.
- Settlement is local and immediate: the node lowers its in-memory hold and
  accumulates settled spend. A flush task writes the node's holds and the
  accumulated spend in one transaction every `cluster.flush_millis` and on
  graceful shutdown. Settled spend therefore reaches other nodes within one
  flush interval; this is the only window in which the cluster can admit
  more than a single node would.
- Limit changes reset shared state for the changed scope consistently on
  every node: window, lease, ledger, and hold rows are keyed by a hash of the
  scope's limits, so a change starts new rows, and the period ledger is
  reseeded from stored usage.

## 8. Failure behavior

- If PostgreSQL is unreachable, nodes keep serving from their last snapshot.
  Requests whose scopes have no limits are unaffected. Requests that need a
  new block, lease, or ledger reservation fail closed with `503` and code
  `limits_unavailable` (message `Limits cannot be checked`); requests within
  an allowance already claimed proceed. Usage events queue and drop as with
  SQLite. Management endpoints return `503` with code `storage_unavailable`.
- `GET /ready` returns `503` while the node's last successful heartbeat is
  older than `cluster.node_ttl_seconds`, so load balancers drain it, and
  returns to `200` when heartbeats succeed again. Liveness (`/health`) is
  unaffected.
- Database errors are logged at `warn` with the operation and the
  PostgreSQL error code only, at most once per minute per operation, and
  counted in `narada_storage_errors_total{backend,operation}`. New metrics:
  `narada_cluster_nodes` (gauge, live nodes seen), `narada_catalog_reloads_total`
  (`trigger` = `notify` or `poll`), `narada_limit_claims_total`
  (`kind`, `result` = `granted`, `partial`, `exhausted`, `error`).

## 9. Horizontal scaling and high availability

Nodes are stateless apart from in-memory caches, so any number can run behind
a load balancer. Documentation covers: a reference deployment (two or more
nodes, a load balancer using `/ready`, managed or replicated PostgreSQL),
rolling upgrades (migrations are additive within a milestone; start new
nodes before stopping old ones), what is shared and what is per node
(circuit breakers and connection pools are per node), clock requirements
(windows and periods use each node's UTC clock; keep clocks synchronized
with NTP), sizing of `lease_fraction` against limit accuracy, and a
`docker-compose` example with two nodes and PostgreSQL under `examples/`.

## 10. Module boundaries

- `storage/`: a `Storage` facade over `storage/sqlite/` (the Milestone 9
  code) and `storage/postgres/`, with async methods used by `control`,
  `admin`, and `server`. Backend-specific SQL stays inside its backend.
- `cluster/`: node registry, heartbeat, catalog listener and poller, and
  the shared limit store. Limit logic depends on a narrow `LimitStore`
  trait with a PostgreSQL implementation and an in-memory implementation
  used by tests to simulate several nodes deterministically.
- `limits/`: admission becomes async only for scopes that need the shared
  store; the local Milestone 8 path is unchanged when no cluster is
  configured.

## 11. Tests

All tests run offline. Backend-independent behavior is tested against
SQLite and, when `NARADA_TEST_POSTGRES_URL` is set, against PostgreSQL with
the same test bodies (each test uses its own schema and drops it). Without
the variable, PostgreSQL tests are skipped with a printed notice. CI runs
them with a PostgreSQL service container. Required: migrations and
concurrent migration; identical management API responses on both backends;
catalog propagation by notify and by poll; optimistic conflict and retry;
multi-node limit enforcement with the in-memory store (never exceeding
rate, concurrency, budget, or quota limits across simulated nodes, dead-node
expiry, flush, partial blocks, window rollover, limit changes) and the same
key scenarios against PostgreSQL; fail-closed behavior and readiness when
the store fails; `db copy`; configuration validation, including that the
URL never appears in errors or logs; a two-node binary test when
PostgreSQL is available.

## 12. Documentation

README (status banner, "Distributed deployment" section, configuration),
`docs/deployment.md` (section 9), `SECURITY.md` (database credentials,
TLS, the shared-trust model of nodes), `docs/architecture.md`,
`ROADMAP.md`, `.env.example`, `config/narada.example.toml`, and the example
under `examples/`.
