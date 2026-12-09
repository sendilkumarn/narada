# ADR-002 — Hybrid protocol architecture

## Status

Accepted as architectural direction. Translation schemas and compatibility
policies remain open.

## Context

Providers differ in tool calls, output constraints, multimodal inputs,
errors, and streaming event models. An OpenAI-only internal protocol would
risk losing provider-native behavior on requests that need no translation.

## Decision

Use native passthrough when client and provider protocols match. Translate
through a shared internal representation when protocols differ. Model and
validate capabilities so unsupported features receive explicit errors.
Provider adapters own protocol semantics, authentication and event
interpretation. Shared HTTP transport owns connection pooling, TLS,
timeouts, and cancellation.

## Alternatives

- Normalize every request to an OpenAI-shaped internal format. This
  simplifies the first integration and limits fidelity for other providers.
- Implement only native passthrough. This preserves semantics but rules
  out serving one client protocol through multiple provider protocols.
- Build pairwise translators. They can target individual combinations
  closely and increase maintenance as protocols are added.

## Consequences

Two processing paths require distinct contract tests and careful
observability. Native passthrough retains provider-specific payload and
event semantics. Translation can only express features supported by both
ends. The internal request and stream representations, capability
negotiation, and policies for incompatible features need real integration
experience before they can be finalized.
