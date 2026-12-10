# Narada — Milestone 8: Policies and budgets

## 1. Objective

Enforce request rate, token rate, concurrency, spend budgets, and token
quotas per organization, team, and virtual key, using reservations that are
reconciled with metered usage. Implement only this milestone. Earlier
behavior and contracts stay unchanged unless this document says otherwise.

Read [AGENTS.md](../../AGENTS.md), [ADR-008](../adr/008-virtual-keys-and-tenancy.md),
[ADR-009](../adr/009-metering-and-usage-events.md),
[ADR-010](../adr/010-limits-and-budgets.md), and the
[Milestone 7 specification](007-metering.md) first.

## 2. Scope

In scope: in-memory, per-process limits at the organization, team, and key
levels; requests per minute, tokens per minute, concurrent requests, USD
budgets per period, and token quotas per period; pre-request estimates and
reservations; reconciliation from the Milestone 7 completion hook; and
`429` responses with `retry-after`.

Out of scope: persistence and sharing across processes (state resets on
restart; Milestones 9 and 11), limits on static keys, per-model limits,
provider-side rate-limit tracking, alerts, and soft limits.

## 3. Configuration

Each organization, team, and key may have a `limits` table (TOML only):

```toml
[organizations.limits]
requests_per_minute = 600
tokens_per_minute = 200000
max_concurrent_requests = 20
budget_usd = "500.00"
budget_period = "monthly"     # daily | monthly | total (default monthly)
token_quota = 50000000
token_quota_period = "monthly" # daily | monthly | total (default monthly)
```

Every field is optional; `budget_period` and `token_quota_period` are only
allowed alongside `budget_usd` and `token_quota`. Bounds:
`requests_per_minute` 1–1000000, `tokens_per_minute` 1–1000000000,
`max_concurrent_requests` 1–100000, `budget_usd` a Milestone 7 decimal
string greater than zero and at most 1000000000, `token_quota`
1–1000000000000. Path-named errors without values. Unknown fields are
rejected.

Global setting:

| TOML field | Environment variable | Default | Accepted values |
| --- | --- | --- | --- |
| `limits.default_output_tokens` | `NARADA_LIMITS_DEFAULT_OUTPUT_TOKENS` | `4096` | Integer 1–1000000 |

Periods are UTC calendar days and months; `total` never resets.

## 4. Estimates

Before contacting a provider, Narada estimates the request:

- Input tokens: `ceil(body_bytes / 4)` of the client request body.
- Output tokens: the request's `max_completion_tokens`, `max_tokens`
  (chat), or `max_tokens` (messages) when present and positive, otherwise
  `limits.default_output_tokens`.
- Estimated tokens: input + output.
- Estimated cost: input × the highest input price and output × the highest
  output price among the pricing entries that could apply to the request
  (the deployments of an alias; the model of a direct request; with
  Milestone 7 lookup rules at the current time, using the client's model
  string for direct requests). If no price applies, the estimated cost is
  zero.

Limits that use tokens or cost (`tokens_per_minute`, `budget_usd`,
`token_quota`) require the body, so a route buffers when any configured level
sets one of them.

## 5. Admission

After authentication and authorization, and before routing, every level of
the principal (key, team, organization) that sets limits is checked in that
order. Admission is all-or-nothing: if any check fails, everything acquired
for this request is released and the request is rejected without contacting
a provider.

- Concurrency: a slot is held until the response body finishes or is
  dropped, or the request fails before a response.
- Requests per minute and tokens per minute: token buckets with capacity
  equal to the per-minute limit, refilled continuously (limit / 60 s). A
  request takes 1 request token and its estimated tokens; an estimate larger
  than the capacity is clamped to the capacity.
- Budgets and quotas: the request reserves its estimated cost and tokens in
  the current period. Admission fails if spend + outstanding reservations +
  the new reservation would exceed the limit.

Rejections are `429` with gateway error codes:

| Code | Message | `retry-after` |
| --- | --- | --- |
| `rate_limited` | `"Rate limit exceeded"` | seconds until enough bucket capacity, rounded up, at least 1 |
| `concurrency_limited` | `"Too many concurrent requests"` | `1` |
| `budget_exceeded` | `"Budget exceeded"` | seconds until the period ends (omitted for `total`) |
| `quota_exceeded` | `"Token quota exceeded"` | seconds until the period ends (omitted for `total`) |

The Anthropic dialect type is `rate_limit_error` for all four. Static keys
are never limited.

## 6. Reconciliation

Each upstream attempt's Milestone 7 completion hook reports usage and cost.
When the request finishes (its last attempt's hook ran, or it failed before
any response):

- Actual tokens (sum of all attempts' counters) and actual cost replace the
  reservations in the budget and quota of the period the request was
  admitted in. Token-per-minute buckets are corrected by the difference
  between actual and estimated tokens (refunds capped at the capacity;
  overruns may drive the bucket negative, delaying later requests).
- If an attempt's usage is unknown (`None`), its share is the reservation,
  kept as spent (conservative). If cost is unknown but tokens are known, the
  cost reservation is kept as spent.
- A request that never reached a provider (rejected before any upstream
  exchange, for example by translation validation) releases its
  reservations with nothing spent. A request that contacted a provider but
  recorded no usage at all (for example, every attempt failed in transport)
  keeps its estimate as spent.
- Reservations are released exactly once, including on client disconnect
  and panics in other tasks (drop guards).

## 7. Logging

- Rejections log `info` `"Request limited"` with `request_id`, `key_id`,
  `level` (`key`, `team`, `organization`), and `limit` (the code). No
  counter values or limits are logged at `info`.
- Startup logs `info` `"Limits configured"` with the number of levels with
  limits, when any exist.

## 8. Module boundaries

- `config.rs`: `limits` tables and `[limits]`.
- `limits/`: `bucket` (token buckets on `tokio::time::Instant`), `period`
  (UTC calendar periods from `SystemTime`), `ledger` (budgets, quotas,
  reservations), `admission` (estimates, all-or-nothing admission, the
  request guard that reconciles and releases).
- `routes::inference`: estimates, admission, attaching the guard to the
  completion hooks and the response body.

## 9. Tests

Bucket refill and retry-after arithmetic with paused time; period boundaries
(day and month ends, leap years, `total`); ledger reservations, overruns, and
exactly-once release; all-or-nothing admission across levels; route tests for
each limit in both dialects (429 code, `retry-after`, no upstream contact),
concurrency released on stream end and client disconnect, reconciliation
with actual usage from a mock (budget becomes exhausted after real cost),
unknown usage keeping reservations, routed requests reconciling all attempts,
static keys unlimited; logs never contain limit values or bodies; a binary
test where a key with `requests_per_minute = 1` gets `429` on its second
request.

## 10. Documentation

README (status banner, a "Limits and budgets" section), `SECURITY.md`
(per-process state, reset on restart, estimates and conservative
reconciliation), `docs/architecture.md`, `ROADMAP.md`, `.env.example`, and
`config/narada.example.toml`.
