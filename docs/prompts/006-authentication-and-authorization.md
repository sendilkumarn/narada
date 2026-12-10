# Narada — Milestone 6: Authentication and authorization

## 1. Objective

Replace the single shared gateway key list with virtual API keys that
belong to teams inside organizations, support rotation through overlapping
keys and expiry, and restrict which routes and models each organization,
team, and key may use. Implement only this milestone. Earlier behavior and
contracts stay unchanged unless this document says otherwise.

Read [AGENTS.md](../../AGENTS.md), [ADR-004](../adr/004-gateway-auth-and-upstream-transport.md),
[ADR-007](../adr/007-model-routing-and-resilience.md),
[ADR-008](../adr/008-virtual-keys-and-tenancy.md), and the
[Milestone 5 specification](005-routing-and-resilience.md) first.

## 2. Scope

In scope: organizations, teams, and virtual keys defined in TOML; keys
stored only as SHA-256 hashes; key expiry and disabling; rotation through
overlapping keys; route and model allowlists at every level; a request
principal carried through the request and into logs; a CLI to generate
and hash keys; and the existing `NARADA_GATEWAY_API_KEYS` keys kept as
unrestricted static keys.

Out of scope: storage outside the configuration file, a management API,
hot reload (rotation requires a restart), per-user identities, OAuth or
JWT, provider credentials per tenant, rate limits and budgets
(Milestone 8), and usage attribution (Milestone 7).

## 3. Configuration

Tenancy is TOML only; there is no environment form.

```toml
[[organizations]]
id = "acme"
# Optional allowlists, at any level:
# routes = ["chat_completions", "messages"]
# models = ["fast", "anthropic/*", "gpt-5*"]

[[organizations.teams]]
id = "search"
models = ["fast"]

[[organizations.teams.keys]]
id = "search-prod-2026-12"
sha256 = "<64 lowercase hex characters>"
# expires_at = 2027-03-01T00:00:00Z
# disabled = false
```

Rules (startup fails with a path-named error that never contains a value,
like the Milestone 5 alias errors, for example
`invalid organizations[0].teams[1].keys[0].sha256; expected 64 lowercase hexadecimal characters`):

- `organizations`: 0–1000 entries. `id`: 1–64 characters from `a–z`, `0–9`,
  `-`, `_`, unique among organizations.
- `teams`: 0–1000 per organization. `id`: same charset, unique within its
  organization.
- `keys`: 0–1000 per team. `id`: same charset plus `.`, 1–128 characters,
  unique across the whole configuration (it is the key's public identifier
  and appears in logs). `sha256`: exactly 64 lowercase hex characters,
  unique across the whole configuration. `expires_at`: optional TOML
  offset date-time (a local date-time without offset is rejected).
  `disabled`: optional boolean, default `false`.
- `routes`: optional, 1–2 unique entries from `chat_completions`,
  `messages`.
- `models`: optional, 1–64 unique patterns. A pattern is 1–256 visible
  ASCII characters; `*` may appear only as the last character and matches
  any suffix (`*` alone matches every model).
- Unknown fields are rejected at every level.

Static keys from `NARADA_GATEWAY_API_KEYS` keep their Milestone 2 format and
behavior. Inference providers now require at least one static key **or** at
least one virtual key (enabled or not): the "missing settings" reported for
a provider name `NARADA_GATEWAY_API_KEYS` only when both are absent.

## 4. Keys and hashing

- A key's `sha256` is the lowercase hex SHA-256 of the full key string as
  the client sends it. Narada never stores, logs, or prints configured key
  material.
- `narada keys generate` prints a new key `nk_` followed by 64 lowercase hex
  characters (32 bytes from the OS random source) on the first line, and its
  SHA-256 on the second line. Nothing else is written to stdout.
- `narada keys hash` reads one key from standard input (a single trailing
  newline is ignored), validates it as a static key would be validated
  (16–256 visible ASCII), and prints its SHA-256. Invalid input exits
  non-zero with a message that never contains the input.
- Any key accepted by `Authorization: Bearer` or `x-api-key` today can be a
  virtual key; the `nk_` prefix is a convention, not a requirement.

## 5. Authentication

Credential extraction is unchanged (ADR-004, ADR-005). After extraction:

1. Hash the presented token with SHA-256 and look the digest up among
   virtual keys. Static keys are checked with the existing constant-time
   comparison against every static key. Both checks always run.
2. A virtual key that is disabled, or whose `expires_at` is at or before the
   current time, does not authenticate.
3. Any failure returns the existing `401 unauthorized` with the existing
   message, in the route's dialect. Unknown, expired, and disabled keys are
   indistinguishable to the client. Credentials are still stripped before
   forwarding.

Rotation: add the new key alongside the old one, restart, move clients, then
set `expires_at` or `disabled` on the old key (or remove it) and restart.

## 6. Principal

A successful authentication produces a principal, inserted as a request
extension and as a response extension (so outer middleware can log it):

- Virtual key: `key_id`, `organization`, `team`, and the effective policy.
- Static key: `key_id = "static"`, no organization or team, no restrictions.

## 7. Authorization

Effective policy: a request is allowed only if **every** level (organization,
team, key) that sets `routes` lists the route, and every level that sets
`models` has a pattern matching the request's model. Levels that do not set
a list do not restrict.

- Route checks happen before the body is read: `/v1/chat/completions` is
  `chat_completions`, `/v1/messages` is `messages`.
- Model checks use the client's top-level `model` string exactly as sent
  (an alias, an `anthropic/` model, or a native model), before alias
  resolution or translation. If any level of the principal's policy sets
  `models` and the body has no top-level string `model` (or is not a JSON
  object), the request is denied.
- Denials return `403` with gateway error code `permission_denied` and
  message `"API key is not permitted to use this route"` or
  `"API key is not permitted to use this model"`; the Anthropic dialect
  type is `permission_error`. Denied requests never contact a provider.
- Buffering: a route buffers the body (within the existing limit) when its
  Milestone 5 rules require it, or when any configured organization, team,
  or key sets `models`. Otherwise it keeps streaming uploads unbuffered.
  The model check uses the buffered body; it does not parse the body twice
  when routing also needs it.

## 8. Logging

- The `HTTP request completed` event adds `key_id`, `organization`, and `team`
  when a principal exists (identifiers are configuration, not secrets).
- Authorization denials log `info` `"Request denied"` with `request_id`,
  `key_id`, and `reason` (`route` or `model`). The model value itself is
  never logged.
- Startup logs `info` `"Virtual keys configured"` with counts of
  organizations, teams, keys, and expired-or-disabled keys.

## 9. Module boundaries

- `config.rs`: tenancy configuration, validation, and read accessors.
- `access/`: `keys` (hashing, key store, lookup with expiry), `policy`
  (patterns, route and model checks, effective policy), and `principal`.
  No HTTP types except what the principal needs to be an extension.
- `auth.rs`: credential extraction and the middleware, which uses `access`.
- `routes::inference`: the model check, sharing the buffered body with
  routing.
- `cli.rs`: the `keys` subcommands. They never load the server
  configuration.

## 10. Tests

- Config: every rule and bound in section 3, path-named errors without
  values, the commented example in `config/narada.example.toml` validating
  when uncommented, and provider enablement with only virtual keys.
- Keys: known SHA-256 vectors, lookup, expiry at the exact boundary, disabled
  keys, static keys alongside virtual keys.
- Policy: pattern matching (`*`, trailing `*`, exact, no infix wildcard),
  intersection across levels, route and model denials.
- Routes: 401 for unknown, expired, and disabled keys in both dialects; 403
  route and model denials in both dialects that never contact the mock;
  allowed requests reach the mock without credentials; model checks against
  aliases and `anthropic/` models; unbuffered uploads when no level sets
  `models`; logs carry `key_id`, `organization`, `team` and never key
  material or model values on denial.
- CLI: `keys generate` output shape and that its hash matches `keys hash`
  of the key; `keys hash` errors never echo input.
- Binary: a TOML tenancy configuration with a virtual key serves a request,
  and a denied model returns 403.

## 11. Documentation

Update the README (status banner, a "Virtual keys" section after
"Routing": configuration, hashing and the CLI, rotation, policy rules,
errors, buffering, logs), `SECURITY.md` (hashed key storage, no hot reload,
key material never logged), `docs/architecture.md`, `ROADMAP.md`
(Milestone 5 implemented, Milestone 6 in review), `.env.example` if
needed, and `config/narada.example.toml` (a commented tenancy example).
