# ADR-008 — Virtual keys and tenancy

## Status

Accepted for Milestone 6.

## Context

Milestone 2 accepted a flat list of gateway keys with identical rights.
Operators need keys per team, rotation without downtime for clients, and
restrictions on routes and models. Usage attribution (Milestone 7) and
limits (Milestone 8) need a stable identity for each request. Narada has
no database until the control plane (Milestone 9).

## Decision

- **Organizations → teams → keys in TOML.** Keys belong to exactly one
  team, and teams to exactly one organization. Identifiers are public and
  may appear in logs; key material never does.
- **Keys are stored as SHA-256 hashes.** Gateway keys are high-entropy
  random tokens, so a fast unsalted hash is sufficient and allows a direct
  digest lookup. `ring`, already linked for TLS, provides SHA-256.
- **Rotation by overlap.** Several keys per team, with optional
  `expires_at` and `disabled`. Configuration is read at startup; hot reload
  is deferred to the control plane.
- **Allowlists intersect.** Organizations, teams, and keys may each restrict
  routes and models; a request must satisfy every level that sets a list.
  Model checks use the client's model string before routing, so aliases
  are permissions boundaries.
- **Static keys remain** as unrestricted, unattributed keys for existing
  deployments.
- **Uniform failures.** Unknown, expired, and disabled keys return the same
  `401`. Policy denials return `403 permission_denied`.

## Consequences

- Operators manage key hashes in configuration and restart to rotate.
- Model restrictions require buffering request bodies on routes that would
  otherwise stream them.
- The principal becomes the attribution and limit key for Milestones 7
  and 8. Moving tenancy into SQLite (Milestone 9) replaces the source, not
  the model.
