# ADR-006 — OpenAI-to-Anthropic translation

## Status

Accepted for Milestone 4. The selector is interim until model aliases and
routing (Milestone 5).

## Context

ADR-002 chose native passthrough when protocols match and translation
through an internal representation when they differ. Milestone 4 adds the
first translation: OpenAI Chat Completions clients reaching Anthropic
models. Routing does not exist yet, so a request needs another way to say
which provider serves it.

## Decision

- **Selector.** A `model` of `anthropic/<model>` on `/v1/chat/completions`
  selects translation. When Anthropic is enabled, the chat route buffers
  the body, bounded by the existing request limit, to read `model`. Other
  requests are forwarded to OpenAI with their original bytes.
- **Direction.** Only OpenAI → Anthropic. The internal representation uses
  neutral names so the reverse can be added without changing it.
- **Strictness.** Unknown parameters and non-default values that Anthropic
  cannot honor are rejected with `400` and the field path. Accepting them
  silently would change results without telling the client.
- **`max_tokens`.** Anthropic requires it; when the client omits it, Narada
  uses `translation.default_max_tokens`.
- **Capability validation.** A request is translated only when every
  feature it uses is declared by the provider and supported by the
  translator.

## Alternatives

- A separate translation path. It keeps native passthrough unbuffered but
  requires a different base URL per provider in every client.
- A configured model map. It overlaps with the Milestone 5 alias design.
- Dropping unsupported parameters. It is more permissive, but silently
  wrong.
- A shared OpenAI-shaped internal format. ADR-002 rejected it.

## Consequences

With Anthropic enabled, every chat request is buffered and parsed once to
find `model`, which adds latency and memory up to the body limit. Native
requests still reach OpenAI byte-for-byte. Strict rejection means new
OpenAI parameters fail until the translator learns them. The `anthropic/`
prefix becomes a public convention that Milestone 5 must keep or migrate.
