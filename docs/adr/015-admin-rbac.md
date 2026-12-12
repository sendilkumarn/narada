# ADR-015: Admin API Role-Based Access Control

## Status

Accepted

## Context

Previously every key configured in `[admin.keys]` or `NARADA_ADMIN_KEYS` carried
full read and write privileges on the admin listener: the same credential was
required both to scrape `/metrics` or query `/admin/v1/usage`, `/admin/v1/audit`,
and `/admin/v1/status`, and to create, disable, or delete tenants, keys, aliases,
and pricing.

Production deployments routinely give monitoring pipelines, billing exporters,
and support dashboards read access to status, metrics, usage, and audit data
without granting catalog mutation rights.

## Decision

Add a minimal two-role model to admin keys via `AdminRole`:

- `admin` (default): full read and write access to all admin listener endpoints.
- `read_only`: permitted on `GET` and `HEAD` requests only (`/admin/v1/status`,
  `/metrics`, `GET /admin/v1/organizations*`, `GET /admin/v1/keys/*`,
  `GET /admin/v1/models*`, `GET /admin/v1/pricing`, `GET /admin/v1/usage`,
  `GET /admin/v1/audit`). Any mutating HTTP method (`POST`, `PUT`, `PATCH`,
  `DELETE`) is rejected in the admin authentication middleware with
  `403 Forbidden` (`code: "permission_denied"`, `type: "permission_error"`),
  before reaching management handlers or storage.

Configuration remains backwards-compatible:

- TOML `[[admin.keys]]` accepts an optional `role = "admin" | "read_only"` field
  defaulting to `"admin"`.
- `NARADA_ADMIN_KEYS` accepts both `id:sha256` (defaults to `admin`) and
  `id:sha256:role` entries.

## Consequences

- Existing configurations work unchanged.
- Operators can provision least-privilege read-only credentials for Prometheus
  scrapers, BI/billing queries, and read-only dashboard viewers.
- Authorization is enforced centrally in one middleware layer so new mutating
  endpoints cannot accidentally bypass read-only restrictions.
