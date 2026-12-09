# Narada — Milestone 5: Routing and resilience

## 1. Objective

Let operators define model aliases that route to one or more provider
deployments with priorities and weights, retry and fall back across
deployments before a response starts, and skip unhealthy deployments with
per-deployment circuit breakers. Implement only this milestone. Earlier
behavior and contracts stay unchanged unless this document says otherwise.

Read [AGENTS.md](../../AGENTS.md), [ADR-006](../adr/006-openai-to-anthropic-translation.md),
[ADR-007](../adr/007-model-routing-and-resilience.md), and the
[Milestone 4 specification](004-protocol-translation.md) first.

## 2. Scope

In scope: model aliases, deployments (provider + upstream model), priority
and weighted selection, retries and fallbacks before the first response
byte, in-memory per-deployment circuit breakers, and routing on both
`/v1/chat/completions` and `/v1/messages`.

Out of scope: several credentials or endpoints per provider (named
provider instances), hot reload, shared breaker state across processes,
health probes, latency- or cost-based routing, request hedging, and
retries after a response has started.

## 3. Configuration

Routing settings (TOML and environment):

| TOML field | Environment variable | Default | Accepted values |
| --- | --- | --- | --- |
| `routing.max_attempts` | `NARADA_ROUTING_MAX_ATTEMPTS` | `3` | Integer 1–10 |
| `routing.breaker_failure_threshold` | `NARADA_ROUTING_BREAKER_FAILURE_THRESHOLD` | `5` | Integer 1–100 |
| `routing.breaker_cooldown_seconds` | `NARADA_ROUTING_BREAKER_COOLDOWN_SECONDS` | `30` | Integer 1–3600 |

Aliases (TOML only; there is no environment form):

```toml
[[models]]
name = "fast"

[[models.deployments]]
provider = "anthropic"
model = "claude-haiku-5-5"
priority = 0   # lower is tried first; integer 0–100, default 0
weight = 3     # relative share within a priority; integer 1–1000, default 1

[[models.deployments]]
provider = "openai"
model = "gpt-5-mini"
priority = 1
```

Validation (errors name the field path, for example
`models[1].deployments[0].weight`, and never the value):

- `name`: 1–128 characters from `A–Z a–z 0–9 . _ : -`, unique across
  aliases. A `/` is not allowed, so aliases never collide with the
  `anthropic/` prefix.
- `deployments`: 1–16 entries. `provider` is `openai` or `anthropic`.
  `model` is 1–256 visible ASCII characters. Unknown fields are rejected.
- At startup, every deployment's provider must be enabled. Otherwise
  startup fails with an error naming the alias and the missing setting
  (`NARADA_OPENAI_API_KEY` or `NARADA_ANTHROPIC_API_KEY`), without
  values.

## 4. Request routing

Model resolution, in order, on both inference routes:

1. The top-level `model` equals a configured alias name → **routed**.
2. On `/v1/chat/completions`, `anthropic/<model>` → **direct translation**
   exactly as in Milestone 4 (one attempt, no breaker).
3. Otherwise → **direct native** passthrough exactly as in Milestones 2–4
   (one attempt, no breaker, original bytes).

Buffering: a route buffers and parses the body, bounded by
`server.max_request_body_bytes`, when it has any reason to read `model`.
On `/v1/chat/completions` that is when Anthropic is enabled or any alias
exists. On `/v1/messages` it is when any alias has an Anthropic deployment.
Otherwise the route behaves exactly as before, unbuffered.

Eligible deployments for a routed request:

| Route | `openai` deployment | `anthropic` deployment |
| --- | --- | --- |
| `/v1/chat/completions` | native passthrough | translation (Milestone 4) |
| `/v1/messages` | not eligible | native passthrough |

If an alias has no eligible deployment for the route, respond `400`: on
the chat route, code `model_not_supported`, param `model`, in the
translation error shape; on the messages route, Anthropic
`invalid_request_error` with the fixed message
`"Model is not supported on this route"`.

Upstream body for a routed attempt: the request JSON with only the
top-level `model` replaced by the deployment's `model`, re-serialized
(field order and whitespace may change; values do not). Translated
attempts decode once and re-encode with the deployment model. The
response's `model` field is not rewritten on native attempts (native
semantics); translated responses report the alias the client sent.

## 5. Attempt plan

For a routed request, build an ordered plan from the eligible deployments:

1. Drop deployments whose breaker is **open**. A deployment whose breaker
   is **half-open** stays only if this request wins the single probe
   permit (section 7).
2. Group by `priority` ascending. Within a group, order by weighted random
   sampling without replacement using `weight`.
3. Attempt deployments in plan order. If the plan is exhausted and fewer
   than `routing.max_attempts` attempts were made, start the plan again
   from the first deployment. Stop after `routing.max_attempts` attempts in
   total.
4. Before an attempt on a deployment that this request has already tried,
   wait `min(250 ms × 2^(n−1), 2 s)`, where `n` counts repeats of that
   deployment. A different deployment is tried immediately.

If step 1 leaves no deployment, respond `503` with gateway error
`no_available_deployment` (message `"No deployment is currently available"`;
Anthropic dialect type `overloaded_error`) without contacting any
upstream.

## 6. Retryable outcomes

An attempt **fails retryably** when, before any response byte has been
sent to the client:

- the transport reports a connect error, a response-header timeout, or a
  protocol error before headers; or
- the upstream status is `429`, `500`, `502`, `503`, `504`, or `529`.

A retryable failure drops the upstream response unread and moves to the
next attempt. Any other status, including other `4xx`, is final and is
returned to the client with the Milestone 2–4 rules for that attempt's
mode. When attempts run out, the last outcome is returned: a status
response as it would have been without routing, or the gateway error for
a transport failure. Once response headers have been sent, no retry
happens; a later stream failure closes the stream as before.

Requests are retried as sent. Clients that need idempotency should send
`idempotency-key` (forwarded on native OpenAI attempts).

## 7. Circuit breakers

One breaker per deployment identity (`provider`, `model`), shared by every
alias that names it, held in memory and reset on restart.

- **Closed**: counts consecutive retryable failures. Any final outcome
  (non-retryable status or success) resets the count. At
  `routing.breaker_failure_threshold` failures it **opens**.
- **Open**: skipped by plans for `routing.breaker_cooldown_seconds`, then
  becomes **half-open**.
- **Half-open**: exactly one in-flight request may probe it. A final
  outcome closes the breaker; a retryable failure reopens it with a new
  cooldown. A probe whose request is cancelled before an outcome releases
  the permit without changing state.

Breakers use Tokio's clock so tests can use paused time. State changes
log `warn` (`"Deployment circuit opened"`) and `info`
(`"Deployment circuit closed"`) events with `provider` and
`deployment_model`.

## 8. Logging

Each attempt emits the existing upstream-exchange event. On routed
requests it adds `alias`, `deployment_model`, and `attempt` (1-based).
Alias and deployment names come from configuration and may be logged.
The client's `model` value is logged only when it matched an alias, and
then as `alias`. Unmatched model values, bodies, and keys are never
logged.

## 9. Module boundaries

| Module | Responsibility |
| --- | --- |
| `config` | `routing` settings, `[[models]]`, and validation. |
| `routing::breaker` | Breaker state machine and probe permits. |
| `routing::plan` | Alias table, eligibility, weighted ordering, attempt sequencing and backoff. Randomness is injected, so tests are deterministic. |
| `routing::outcome` | Classification of attempt outcomes as retryable or final. |
| `translate::openai::request` / `providers::anthropic` | Helpers that replace the top-level `model` in a body. |
| `routes::inference` | Resolution, buffering, the attempt loop, and logging. |
| `server` | Builds the alias table and checks that deployments' providers are enabled. |

## 10. Tests

Offline, deterministic, mock upstreams on `127.0.0.1:0`, paused time for
backoff and cooldowns.

- Config: defaults, TOML, environment overrides, and every validation rule
  with its field path; examples match the defaults.
- Breaker: every transition, threshold, cooldown, the single half-open
  probe, permit release on cancellation, and shared identity across aliases.
- Plan: priority order, weight distribution with a seeded RNG, skipping
  open breakers, cycling to `max_attempts`, backoff values, eligibility per
  route, and the 503 case.
- Through the router: fallback after a refused connection, a 503, and a 429;
  no retry on 400; no retry after streaming starts; the last failure
  returned when attempts run out; the body model rewritten per deployment;
  chat-route translation fallback to an OpenAI deployment and the reverse;
  messages-route alias with Anthropic deployments; ineligible-alias 400s in
  both formats; direct paths unchanged and unbuffered when no alias needs
  them; and a breaker opening and then skipping a deployment.
- Logging: the `alias`, `deployment_model`, and `attempt` fields, and no
  unmatched model values or bodies.
- End-to-end: the binary with a two-deployment alias falls back from a
  failing mock to a healthy one and exits cleanly.

## 11. Documentation

README (status, a "Routing" section with the TOML example, resolution
order, retry and breaker rules, and an eligibility table), example TOML
(a commented `[[models]]` example), `.env.example`, the architecture guide,
`SECURITY.md` (bodies buffered when aliases exist, retries replay
requests), and the roadmap.
