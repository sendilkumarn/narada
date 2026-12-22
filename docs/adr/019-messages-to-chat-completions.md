# ADR-019: Messages to Chat Completions translation

## Status

Accepted

## Context

ADR-006 translates Chat Completions requests for Anthropic models. Clients built
on the Anthropic SDKs also need to reach OpenAI-compatible models, including as
a fallback for Anthropic deployments.

## Decision

- Translation applies only to aliases, reusing the representation of ADR-006.
- Content that would change the meaning of the conversation if dropped
  (Anthropic-defined tools, images in tool results, unknown blocks) is rejected.
  Settings without a counterpart (`thinking`, `top_k`, `cache_control`,
  `is_error`) and earlier thinking blocks are ignored, because clients send them
  routinely and a fallback would otherwise fail.
- OpenAI itself receives `max_completion_tokens`; compatible providers receive
  the older `max_tokens`, which more of them support.
- Streams emit one content block at a time and end with an error when the
  upstream stops before a finish reason.

## Consequences

- An alias can fall back from Anthropic to OpenAI-compatible deployments for
  Messages clients.
- Prompt caching and thinking controls do not carry over to those deployments.
