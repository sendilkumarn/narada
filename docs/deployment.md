# Deploying Narada

Narada runs as one binary in three modes:

| Mode | Settings | State |
| --- | --- | --- |
| Stateless | Neither storage setting | TOML catalog; limits and usage in memory (plus the optional usage file) |
| Single node | `storage.sqlite_path` | One SQLite file owned by one process (ADR-011) |
| Cluster | `NARADA_STORAGE_POSTGRES_URL` | One PostgreSQL database shared by any number of nodes (ADR-013) |

This guide covers the cluster mode (Milestone 11). The specification is
[docs/prompts/011-distributed-deployment.md](prompts/011-distributed-deployment.md).

## Reference deployment

- **Two or more nodes** with identical configuration (providers, admin keys,
  limits settings), each with its own `cluster.node_id` or a generated one.
- **A load balancer** in front of the inference port that health-checks
  `GET /ready` and removes a node while it answers `503`. A node is unready
  while it shuts down and while its last successful heartbeat is older than
  `cluster.node_ttl_seconds` (for example when it cannot reach the database).
  Use `/health` for liveness only: restarting a node because the database is
  down does not help.
- **PostgreSQL 14 or later**, managed or replicated for availability (for
  example a managed service with automatic failover, or a primary with a
  streaming replica and a failover manager). Narada connects to one URL; point
  it at the endpoint that follows the primary. Narada does not run the
  database and needs no other coordination service.
- **The admin listener** on a private network or behind a TLS-terminating
  proxy; any node can take management changes.

[`examples/distributed/`](../examples/distributed/) has a `docker-compose`
setup with two nodes, PostgreSQL 17, and HAProxy checking `/ready`.
For Kubernetes, Prometheus alerting, Grafana dashboards, and day-2 incident
procedures, see [`deploy/kubernetes/`](../deploy/kubernetes/),
[`deploy/observability/`](../deploy/observability/), and
[docs/runbooks.md](runbooks.md).

### First start

```sh
export NARADA_STORAGE_POSTGRES_URL='postgres://narada:replace-me@db.internal:5432/narada'
narada db import --config narada.toml   # once: copies the TOML catalog
# or, from an existing single-node deployment (stop it first):
narada db copy --config narada.toml --from-sqlite /var/lib/narada/narada.db
narada serve --config narada.toml       # on every node
```

Migrations run at startup in one transaction under an advisory lock, so
nodes may start together. A database written by a newer Narada is refused.
`db copy` copies the catalog, usage events, and audit log in one transaction
and refuses a target that already has rows. `db backup` is SQLite-only; use
`pg_dump` (for example `pg_dump --format=custom`) and your provider's
point-in-time recovery.

### TLS

For clients, either terminate TLS at the load balancer or set `[server.tls]` on
each node (see the [README](../README.md#inbound-tls)). For the database:

`storage.postgres_tls` defaults to `verify-full`: the certificate chain and
host name are verified against the platform root store, as for providers. A
private CA must be installed in that store (in the container image, add it to
the system trust store). `require` encrypts without verifying the server and
`disable` sends credentials in clear text; use them only on trusted private
networks. The URL's own `sslmode` is overridden by `storage.postgres_tls`.

## What is shared and what is per node

| Shared through PostgreSQL | Per node |
| --- | --- |
| Catalog: organizations, teams, keys, aliases, pricing | The live snapshot built from the catalog |
| Usage events and the audit log | Circuit breakers (each node learns provider health itself) |
| Catalog version and change notifications | Provider connection pools and the database pool |
| Node registry (`cluster_nodes`) | In-flight requests and streams |
| Limit state: rate windows, concurrency leases, budget and quota ledgers | Claimed-but-unused allowance, unflushed settled spend |
| | Metrics (`/metrics`), logs, and traces |

Catalog changes may be made on any node. The changing node swaps its
snapshot before answering; other nodes follow within moments through
`LISTEN/NOTIFY`, or within `cluster.catalog_poll_seconds` if a notification
is lost. A change that races with one on another node reloads and validates
again, up to three attempts, then answers `409 catalog_conflict`.

## Cluster limits

With PostgreSQL, rate, token, concurrency, budget, and quota limits are
shared by all live nodes.

- **Requests and tokens per minute** use windows aligned to the UTC minute.
  Each node claims allowance in blocks (see `cluster.lease_fraction` under
  [Sizing](#sizing)), so a window never exceeds its limit. Tokens used beyond
  a request's estimate are added to the window afterwards, as on a single
  node.
- **Concurrency** slots are leased in blocks the same way; slots a node has
  not used for one heartbeat are returned.
- **Budgets and token quotas** are exact: each request reserves its estimate
  against the shared ledger in one transaction. Settled spend is written every
  `cluster.flush_millis` and at graceful shutdown.
- A request within allowance its node already holds never waits on the
  database. One that needs a new block, lease, or reservation waits at most
  10 seconds, then fails with `503 limits_unavailable`.
- Changing a scope's limits starts fresh shared state for it on every node,
  and its ledger is reseeded from stored usage.
- When several levels fail at once, rate and concurrency rejections are
  reported before budget and quota rejections (a single node reports the
  first failing level).
- `narada_limit_claims_total{kind,result}` counts claims from the database
  (`kind`: `requests`, `tokens`, `concurrency`, `budget`, `quota`; `result`:
  `granted`, `partial`, `exhausted`, `error`).

## Failures

- **Database unreachable.** Nodes keep serving their last catalog. Requests
  without limits are unaffected. Requests that need new limit allowance fail
  closed with `503 limits_unavailable`; management endpoints answer
  `503 storage_unavailable`; usage events queue and are dropped when the queue
  fills. After `cluster.node_ttl_seconds` without a successful heartbeat, a
  node reports itself unready, so with a whole-database outage every node
  drains: size the TTL against how long you want to keep serving unlimited
  traffic from a stale catalog. Errors are logged at `warn` with the operation
  and SQLSTATE, at most once per minute per operation, and counted in
  `narada_storage_errors_total{backend,operation}`.
- **Node crash.** Its heartbeat stops; after the TTL it counts as dead and the
  capacity it held (limit leases and holds) no longer counts. A node with a
  fixed `cluster.node_id` that crashed can rejoin once its TTL has passed;
  until then startup fails with `cluster.node_id is in use`.
- **Graceful shutdown.** The node stops accepting traffic, drains requests,
  flushes usage, and removes its registration.

## Rolling upgrades

Migrations are additive within a milestone, so old and new nodes can share a
database while you upgrade. Start new nodes first (the first one migrates),
wait until they are ready, then stop old nodes. Across milestones, read the
release notes: an older binary refuses a schema newer than it supports, so
roll back by restoring a backup rather than by starting old binaries.

## Clocks

Rate windows are aligned to the UTC minute and budget and quota periods to UTC
days and months, using each node's clock; heartbeats use the database clock.
Keep every node's clock synchronized with NTP. A node whose clock is off
admits into the wrong window or period.

## Sizing

- **`storage.postgres_pool_size`** (default 16) bounds each node's database
  connections; the total over all nodes, plus the listener connection per
  node, must fit the server's `max_connections`.
- **`cluster.lease_fraction`** (default 0.05) is the share of a rate or
  concurrency limit a node claims at a time: `max(1, ceil(limit ×
  fraction))`. Larger blocks mean fewer database round trips; smaller blocks
  mean less allowance stranded on idle nodes. The limit is never exceeded, but
  up to one block per node per scope can go unused in a window, so with N
  nodes a scope may see up to `N × block` fewer admissions than its limit.
  For a limit of 600 requests per minute and 4 nodes, 0.05 gives blocks of 30
  and at most 120 requests per minute stranded; 0.01 gives blocks of 6.
- **`cluster.flush_millis`** (default 1000) is how often each node writes
  settled budget and quota spend. Settled spend reaches other nodes within one
  interval; this is the only window in which the cluster can admit more
  budget than a single node would.
- **`cluster.heartbeat_seconds` and `cluster.node_ttl_seconds`** (5 and 20):
  the TTL must be at least three heartbeats, so one or two lost heartbeats do
  not declare a node dead. A longer TTL tolerates database hiccups; a shorter
  one frees a crashed node's capacity sooner.

## Observability

`GET /admin/v1/status` reports `backend`, `node_id`, `catalog_version`, and
the live nodes with the age of their last heartbeat. Metrics include
`narada_cluster_nodes`, `narada_catalog_reloads_total{trigger}`,
`narada_storage_errors_total{backend,operation}`, and, from cluster limits,
`narada_limit_claims_total{kind,result}`. Metrics are per node: aggregate them
in Prometheus.
