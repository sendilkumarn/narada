# ADR-016: Native Google Gemini and Amazon Bedrock Providers

- **Status:** Accepted
- **Date:** 2026-12-13

## Context

Narada's custom provider subsystem (`[providers.custom.<name>]`) originally
supported `openai` and `anthropic` dialects. While Google Gemini offers an
OpenAI-compatible endpoint (`preset = "gemini"`), many production deployments
require:

1. **Native Google Gemini (`generateContent` / `streamGenerateContent?alt=sse`)**
   using `x-goog-api-key` authentication, native `usageMetadata` (including
   cached content tokens), and direct Gemini function calling semantics.
2. **Native Amazon Bedrock Runtime (`Converse` / `ConverseStream`)** using
   AWS Signature Version 4 (`aws-sigv4`) request signing (or Bedrock API keys
   via `bearer`), per-region endpoint derivation, and incremental decoding of
   AWS `application/vnd.amazon.eventstream` binary streams.

Adding large cloud SDK crates (such as the full AWS SDK) would increase binary
size, compile times, transitive dependency surface, and supply-chain risk.

## Decision

1. **Extend `Dialect` with `Gemini` and `Bedrock`** under
   `crates/narada/src/providers/capabilities.rs`. Both are configured as custom
   providers (either via `preset = "gemini_native"` / `preset = "bedrock"`, or
   explicitly via `dialect = "gemini"` / `dialect = "bedrock"`) and served
   through model aliases on `/v1/chat/completions` with full routing, failover,
   pricing, limits, and usage metering.
2. **Pure-Rust AWS SigV4 and EventStream decoding with zero new crates:**
   - `crates/narada/src/providers/sigv4.rs` signs requests using `ring`
     (`SHA-256` and `HMAC-SHA256`) and standard library UTC time conversion,
     including RFC 3986 path segment encoding and double-encoding of canonical
     URI segments for the `bedrock` service.
   - `crates/narada/src/translate/eventstream.rs` incrementally decodes bounded
     AWS `application/vnd.amazon.eventstream` binary frames (capped at 2 MiB
     per frame) and verifies both prelude and message IEEE CRC-32 checksums.
3. **Environment-only secrets and region configuration:**
   - Native Gemini uses `auth = "x-goog-api-key"` (`NARADA_PROVIDER_<NAME>_API_KEY`).
   - Bedrock uses `auth = "aws-sigv4"` with `region` (TOML or
     `NARADA_PROVIDER_<NAME>_REGION`, defaulting to `us-east-1` for
     `preset = "bedrock"`) and environment-only credentials:
     `NARADA_PROVIDER_<NAME>_ACCESS_KEY_ID`,
     `NARADA_PROVIDER_<NAME>_SECRET_ACCESS_KEY`, and optional
     `NARADA_PROVIDER_<NAME>_SESSION_TOKEN`.
   - Operators using Bedrock API keys may override `auth = "bearer"` and set
     `NARADA_PROVIDER_<NAME>_API_KEY`.
4. **Reuse the shared translation IR and OpenAI response/SSE encoders:**
   `translate::gemini` and `translate::bedrock` convert `translate::ir::ChatRequest`
   to native wire payloads and decode native JSON, SSE, and EventStream
   responses back into `ChatResponse` / `StreamEvent`, reusing the existing
   OpenAI `encode_response`, `encode_error`, and `ChunkEncoder`.
5. **Pre-translation usage metering:** `metering::usage` adds
   `Format::GeminiGenerateContent` and `Format::BedrockConverse` so upstream
   token counts (`usageMetadata` and Bedrock `usage`, including cache read and
   cache write tokens) are metered before client translation for both JSON and
   streaming responses.

6. **Truncation and pricing:** a stream that ends before Gemini's
   `finishReason` or Bedrock's `messageStop` fails instead of ending as a
   complete answer. Gemini thinking tokens count as output. Bedrock responses
   name no model, so the deployment's configured model selects the price.

## Consequences

- Zero new crates added to `Cargo.toml` / `Cargo.lock`; binary size and
  dependency audit footprint remain minimal.
- `unsafe_code = "forbid"` and zero-panic request paths are preserved across
  both binary framing and cryptographic signing.
- Native Gemini and Bedrock deployments participate identically with OpenAI,
  Anthropic, Qwen, and local providers in aliases, routing rules, failover,
  circuit breakers, pricing, and usage attribution.
