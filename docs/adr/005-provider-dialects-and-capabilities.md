# ADR-005 — Provider error dialects, credential headers, and capabilities

## Status

Accepted for Milestone 3.

## Context

Milestone 3 adds the Anthropic Messages API beside the OpenAI Chat
Completions passthrough. Anthropic SDKs send credentials in `x-api-key`,
expect errors shaped as `{"type":"error","error":{"type","message"}}`, and
decide retries from the status and error type. Milestone 4 will translate
between protocols and needs to know what each provider supports.

## Decision

- **Error dialects.** Gateway-generated errors on a provider route are
  rendered in that provider's error format. The OpenAI route keeps the
  Narada envelope, which already uses OpenAI's outer `error` object.
  Unmatched paths keep the Narada envelope. Status codes and messages are
  identical across dialects; only the body shape differs.
- **Credential headers.** The Anthropic route accepts the gateway key in
  `x-api-key` or `Authorization: Bearer`, with exactly one credential
  present. The OpenAI route stays bearer-only. Stock SDKs then work by
  changing only their base URL.
- **Capabilities.** Each provider declares its operations and coarse
  features as static data. The router mounts routes from those
  declarations. Features are recorded now and enforced from Milestone 4.
- **Independent enablement.** Each provider is enabled by its own key, and
  each has its own transport so timeouts and pools stay per provider.

## Alternatives

- One Narada envelope everywhere. Consistent, but Anthropic SDKs would
  surface gateway errors as unparseable responses.
- Bearer-only on every route. One parsing rule, but every Anthropic SDK
  user would need a non-default option.
- Model-level capabilities. More precise, but they need a model catalogue
  that belongs with routing (Milestone 5).
- A capability discovery endpoint. Useful later, but it would freeze a
  public format before translation exists.

## Consequences

Error rendering depends on the matched route, so every rejection path on a
provider route must carry the dialect. Two credential headers widen the
parsing surface, which the auth tests must cover. Provider-level features
can overstate what a given model supports; Milestone 4 validation must
treat them as an upper bound.
