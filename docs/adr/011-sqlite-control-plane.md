# ADR-011 — SQLite control plane

## Status

Accepted for Milestone 9.

## Context

Tenancy, aliases, and pricing live in TOML and change only on restart.
Usage events go to logs and a file, and budget spend resets on restart.
Operators need to manage keys without restarts, query usage, keep budgets
across restarts, and audit changes. ADR-003 keeps the single binary and no
required external services, and names SQLite as the standalone candidate.

## Decision

- **Optional embedded SQLite** through `rusqlite` with bundled SQLite, so no
  system library is required. Without a configured path, Narada keeps the
  stateless TOML behavior.
- **The database is authoritative** when enabled. TOML seeds it once with
  `narada db import`; serving with both is an error, so there is never a
  merge between two sources.
- **Provider credentials stay out of the database.** Secrets remain in the
  environment or TOML; the database holds no key material, only key hashes.
- **Immutable snapshots, swapped atomically.** Inference reads an in-memory
  snapshot; changes commit to SQLite first, then swap. Request paths never
  wait on the database.
- **A separate admin listener**, on localhost by default and off unless admin
  keys exist, with its own hashed keys, so the management surface is never
  exposed on the inference port and gateway keys never grant admin rights.
- **Usage persisted asynchronously** through a bounded queue; budget and
  quota spend is rebuilt from it at startup. Rate buckets and concurrency
  remain in memory.
- **Audit rows in the same transaction** as each change, without values.
- **Schema versions in `PRAGMA user_version`** with embedded forward-only
  migrations.

## Alternatives

- Merge TOML and database entries: flexible but ambiguous ownership.
- Serve management routes on the inference listener: simpler deployment, but
  exposes administration wherever inference is reachable.
- `sqlx`: async, but heavier and macro-driven; SQLite work is short and fits a
  blocking pool.

## Consequences

- Operators back up one file (`narada db backup`) and restore by replacing
  it while stopped.
- Dropped usage events (full queue, crash before drain) undercount rebuilt
  spend; reservations for unknown usage are not persisted.
- Usage grows without bound unless a retention is set; retention shortens
  `total` budget history.
- One process owns the file; distributed operation needs Milestone 11.
