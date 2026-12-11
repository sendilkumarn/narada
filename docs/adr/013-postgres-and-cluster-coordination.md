# ADR-013 — PostgreSQL and cluster coordination

## Status

Accepted for Milestone 11.

## Context

Milestone 9 stores the catalog, usage, and audit log in an embedded SQLite
database and enforces limits in process. A single node is a single point of
failure and a throughput ceiling. Operators want several nodes behind a load
balancer sharing tenants and limits, without adding infrastructure beyond a
database they already run.

## Decision

- **PostgreSQL as the shared backend** through `tokio-postgres` with a
  bounded `deadpool-postgres` pool and rustls TLS. SQLite stays on
  `rusqlite`; both sit behind one `Storage` facade with identical semantics,
  so the management API and import paths do not depend on the backend.
- **No coordination service besides PostgreSQL.** Redis would give lower
  latency counters but adds a second required service and a second failure
  mode; the database already holds the authoritative catalog and usage.
- **Rates and concurrency through claimed blocks.** Nodes claim blocks of
  a window's allowance or of concurrency slots with conditional updates, so
  the shared limit is never exceeded and the database sees one round trip
  per block rather than per request. The cost is conservative admission:
  allowance held by one node is unavailable to others until its window ends
  or it returns the slots. `cluster.lease_fraction` trades database load for
  accuracy.
- **Budgets and quotas through per-request reservations.** Money and quota
  limits are exact: admission reserves the estimate against the shared
  ledger in one transaction. Settlement is flushed in batches, bounding the
  staleness of settled spend to `cluster.flush_millis`.
- **Liveness by heartbeat.** Leases and holds belong to nodes; a node whose
  heartbeat lapses stops counting, so a crashed node cannot hold capacity
  forever. Clocks must be synchronized.
- **Catalog propagation by version, notify, and poll.** A version counter
  changes with every catalog transaction; `LISTEN/NOTIFY` gives prompt
  propagation and polling bounds staleness when notifications are lost.
  Changes on any node use optimistic concurrency on that version.
- **Fail closed for limits, open for the catalog.** When the database is
  unreachable nodes keep serving the last catalog, but do not admit work
  they cannot account for.

## Consequences

- Each admission of a request with a budget or quota costs a database round
  trip; rate and concurrency limits cost one per block.
- Circuit breakers, connection pools, and in-flight request state remain per
  node.
- The database becomes a required dependency of a cluster; its availability
  bounds the availability of limited traffic. Unlimited traffic and catalog
  reads survive database outages.
- SQLite deployments are unaffected.
