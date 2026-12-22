# ADR-018: In-memory response cache

## Status

Accepted

## Context

Evaluation suites and retried jobs repeat identical deterministic requests and
pay for each answer. A shared cache must not leak answers between tenants or
grow without bound.

## Decision

- The cache is off by default and covers only non-streaming Chat Completions
  with an explicit `temperature` of `0`.
- Keys are SHA-256 over the caller's organization and team (or static key), the
  applied routing rule, and the canonical request JSON. With plugins configured
  the key also includes the gateway key, because hooks can decide per key.
- Lookups come after authentication, permissions, request hooks, and admission.
- Bodies are copied while they stream to the client and stored only when they
  end normally within `max_entry_bytes`, so caching neither delays nor fails a
  response.
- Entries expire after a constant TTL and are evicted oldest first.

## Consequences

- Memory is bounded by `max_entries` × `max_entry_bytes`.
- Hits write no usage events; `narada_cache_lookups_total` counts them.
- Each process has its own cache, and catalog changes do not clear it: an answer
  can be up to one TTL old after an alias changes.
