# Narada — Milestone 7: Metering

## 1. Objective

Account for the tokens and cost of every upstream attempt, attribute them to
the request's principal, and emit versioned usage events to the structured
logs and, optionally, to a bounded rotating JSONL file. Implement only this
milestone. Earlier behavior and contracts stay unchanged unless this document
says otherwise.

Read [AGENTS.md](../../AGENTS.md), [ADR-007](../adr/007-model-routing-and-resilience.md),
[ADR-008](../adr/008-virtual-keys-and-tenancy.md),
[ADR-009](../adr/009-metering-and-usage-events.md), and the
[Milestone 6 specification](006-authentication-and-authorization.md) first.

## 2. Scope

In scope: usage extraction for OpenAI Chat Completions and Anthropic
Messages (JSON and streams, native, translated, and routed), versioned
model pricing in TOML, integer cost calculation, request and attempt
identifiers, usage events in logs and an optional JSONL file, requesting
usage on OpenAI streams and hiding it when the client did not ask, and a
per-attempt completion hook for Milestone 8.

Out of scope: storage and queries (Milestone 9), external telemetry
(Milestone 10), currencies other than USD, provider-side billing
reconciliation, tokenizers or token estimation, and limits or budgets
(Milestone 8).

## 3. Configuration

| TOML field | Environment variable | Default | Accepted values |
| --- | --- | --- | --- |
| `metering.usage_log_path` | `NARADA_METERING_USAGE_LOG_PATH` | unset | A file path; unset disables the file |
| `metering.usage_log_max_bytes` | `NARADA_METERING_USAGE_LOG_MAX_BYTES` | `104857600` | Integer 1048576–10737418240 |
| `metering.usage_log_max_files` | `NARADA_METERING_USAGE_LOG_MAX_FILES` | `5` | Integer 1–100 (rotated files kept) |
| `metering.usage_queue_capacity` | `NARADA_METERING_USAGE_QUEUE_CAPACITY` | `10000` | Integer 1–1000000 |

Pricing (TOML only):

```toml
[[pricing]]
provider = "openai"            # openai | anthropic
model = "gpt-5-mini*"          # exact, or a prefix ending in '*'
effective_from = 2026-01-01T00:00:00Z
input_per_million = "0.25"     # USD per 1M uncached input tokens
output_per_million = "2.00"
# cache_read_per_million = "0.025"   # default: input_per_million
# cache_write_per_million = "0.3125" # default: input_per_million
```

Rules (path-named errors without values, as in Milestones 5 and 6): 0–10000
entries; `model` uses the Milestone 6 pattern rules (1–256 visible ASCII,
`*` only last); `effective_from` is a TOML offset date-time at or after
1970-01-01T00:00:00Z; prices are decimal strings `D+(.D{1,6})?`, at most
1000000, no sign or exponent; (`provider`, `model`, `effective_from`) is
unique; unknown fields are rejected.

## 4. Identifiers

- `request_id`: unchanged (UUID v4 per request, `x-request-id` response
  header).
- `attempt_id`: a new UUID v4 per upstream attempt. It appears on the
  upstream-exchange log events and on usage events. Direct requests have
  exactly one attempt, numbered 1.

## 5. Usage extraction

Narada observes each upstream response body in the provider's native format
before translation, while it streams to the client, without changing its
bytes except as section 6 states. Normalized usage has four counters:
`input_tokens` (uncached input), `output_tokens`, `cache_read_tokens`,
`cache_write_tokens`.

- OpenAI JSON: `usage.prompt_tokens`, `usage.completion_tokens`,
  `usage.prompt_tokens_details.cached_tokens` (cache read; `input_tokens` =
  `prompt_tokens − cached_tokens`, saturating). Streams: the chunk carrying a
  non-null `usage`. Cache writes are zero.
- Anthropic JSON: `usage.input_tokens`, `usage.output_tokens`,
  `usage.cache_read_input_tokens`, `usage.cache_creation_input_tokens`.
  Streams: `message_start.message.usage` then each `message_delta.usage`
  (cumulative; later values replace earlier ones per field).
- The model recorded is the one the provider reports in the response
  (`model` in OpenAI JSON or chunks, `message.model` / `model` in Anthropic),
  if it is 1–256 visible ASCII; otherwise `null`. Client-supplied model
  strings are never recorded.
- JSON bodies are observed up to 16 MiB; streams use the existing bounded SSE
  parser (1 MiB per event). Past those bounds, or on unparsable data, usage
  is `null` and the response still passes through unchanged.
- Responses with non-2xx statuses are observed the same way (usage is
  usually absent).

## 6. OpenAI stream usage

For `/v1/chat/completions` requests that Narada sends natively to OpenAI with
`"stream": true` (direct or routed), Narada sets
`stream_options.include_usage = true` in the upstream body, keeping other
`stream_options` fields. If the client did not itself set
`stream_options.include_usage` to `true`, Narada removes the usage chunk (a
chunk whose `choices` is empty and whose `usage` is not null) from the stream
before it reaches the client. Other chunks pass through unchanged; they may
carry `"usage": null`, as OpenAI documents for this option. The chat route
therefore always buffers request bodies (within the existing limit); the
`/v1/messages` route keeps its Milestone 6 buffering rules because Anthropic
always reports usage.

## 7. Pricing and cost

- Prices are stored as integer picodollars per token (USD per million
  tokens × 10⁶); cost is `Σ counter × price` in `u128` picodollars, never
  floating point.
- The applicable entry for an attempt matches its provider and the recorded
  model and has `effective_from` at or before the attempt's start time
  (entries not yet in effect are ignored); among those, the longest pattern
  wins (exact beats prefix), then the latest `effective_from`.
- `cost_usd` is a decimal string with trailing zeros trimmed (at least one
  fractional digit, for example `"0.0"` or `"0.000325"`). `pricing_version` is
  the entry's `effective_from` in RFC 3339 UTC. Both are `null` when usage or
  pricing is unknown.

## 8. Usage events

One event per upstream attempt that received response headers (direct,
translated, and routed; retryable failures included), emitted once when the
response body finishes, fails, or is dropped (client disconnect). Transport
failures emit none.

```json
{"type":"usage","version":1,"timestamp":"2026-12-10T12:00:00.123Z",
 "request_id":"…","attempt_id":"…","attempt":1,
 "key_id":"search-prod","organization":"acme","team":"search",
 "route":"chat_completions","provider":"anthropic","mode":"translated",
 "alias":"fast","deployment_model":"claude-haiku-5-5","model":"claude-haiku-5-5",
 "status":200,"stream":true,"outcome":"completed",
 "usage":{"input_tokens":12,"output_tokens":40,"cache_read_tokens":0,"cache_write_tokens":0},
 "cost_usd":"0.000215","pricing_version":"2026-01-01T00:00:00Z"}
```

- `outcome`: `completed` (body ended normally), `incomplete` (upstream body
  error, client disconnect, or a retryable response that routing discarded
  unread). Partial stream usage is still reported.
- `alias` and `deployment_model` are present only on routed attempts; the
  principal fields are `null` for static keys (`key_id` is `"static"`).
- Every event is logged at `info` as `"Usage recorded"` with the same fields
  flattened (`usage` as four fields). If `metering.usage_log_path` is set, the
  event is also appended to that file as one JSON line.

## 9. Usage file

- Opened at startup in append mode (created with mode `0600` on Unix);
  startup fails if it cannot be opened. Events are passed to one writer task
  through a bounded queue (`usage_queue_capacity`). When the queue is full the
  event is dropped from the file (never from the log) and a `warn`
  `"Usage events dropped"` with a `dropped` count is logged at most once per
  minute.
- Before a write would make the file exceed `usage_log_max_bytes`, the writer
  rotates: `path.(n-1)` → `path.n` … `path` → `path.1`, deleting the oldest
  beyond `usage_log_max_files`. Write errors are logged (`warn`, without
  paths) and the event dropped.
- On shutdown the writer drains the queue and flushes within the existing
  shutdown grace period.

## 10. Completion hook

The observer invokes an optional per-attempt callback with the attempt's
normalized usage (or `None`), cost in picodollars (or `None`), status, and
outcome, exactly once, when the event is emitted. Milestone 8 uses it to
reconcile reservations. In this milestone no callback is registered.

## 11. Module boundaries

- `config.rs`: `[metering]`, `[[pricing]]`.
- `metering/`: `pricing` (decimal parsing, price table, lookup, cost),
  `usage` (normalized usage, extractors for both providers' JSON and SSE),
  `event` (event type, JSON serialization, RFC 3339 formatting), `sink`
  (log emission, JSONL writer task, rotation), `observe` (the body wrapper
  that feeds extractors and emits once), and `strip` (the OpenAI usage-chunk
  filter).
- `routes::inference`: injection, attempt ids, wiring observers on every
  path, and the stripping decision.

## 12. Tests

Pricing parsing and bounds, lookup precedence and effective dates, exact
cost arithmetic (including large counts without overflow); extractors on
JSON and SSE fixtures for both providers (split across arbitrary chunk
boundaries); stream stripping (usage chunk removed only when unasked, other
bytes identical); observer emits exactly once on completion, error, and
drop; JSONL writer rotation, `0600` permissions, full-queue dropping with
rate-limited warning, drain on shutdown; route tests for direct, translated,
and routed attempts (one event per attempt with correct attribution, retryable
failures included); injected `include_usage` reaches the upstream; logs and
files never contain prompts, completions, keys, or client model strings; a
binary test writing a usage file.

## 13. Documentation

README (status banner, a "Metering" section: configuration, pricing,
extraction, the OpenAI stream behavior, event schema, file rotation),
`SECURITY.md` (usage file contents and permissions; no prompts or outputs),
`docs/architecture.md`, `ROADMAP.md`, `.env.example`, and
`config/narada.example.toml`.
