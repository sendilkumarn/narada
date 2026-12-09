# Narada — Milestone 4: Protocol translation (OpenAI → Anthropic)

## 1. Objective

Let OpenAI Chat Completions clients use Anthropic models through Narada.
Requests on `POST /v1/chat/completions` whose model starts with
`anthropic/` are validated against capabilities, translated through an
internal representation into an Anthropic Messages request, and the
response (including streamed events and tool calls) is translated back
into the Chat Completions format. Implement only this milestone. Earlier
behavior and contracts stay unchanged unless this document says otherwise.

Read [AGENTS.md](../../AGENTS.md), [ADR-002](../adr/002-hybrid-protocol-architecture.md),
[ADR-005](../adr/005-provider-dialects-and-capabilities.md),
[ADR-006](../adr/006-openai-to-anthropic-translation.md), and the
[Milestone 3 specification](003-anthropic-native-integration.md) first.

## 2. Scope

In scope:

- OpenAI Chat Completions → Anthropic Messages, non-streaming and streaming.
- Text, system and developer messages, multi-turn conversations, images,
  tool definitions, tool choice, tool calls and tool results.
- Capability validation and explicit `400` errors for anything that cannot
  be translated.
- A configurable default for `max_tokens`.

Out of scope: Anthropic → OpenAI translation, model aliases and routing,
structured output (`response_format` other than `text`), reasoning
(`reasoning_effort`, extended thinking), documents and files, audio,
prompt caching controls, token counting, retries, and usage metering.

## 3. Selecting translation

- `POST /v1/chat/completions` is mounted when OpenAI **or** Anthropic is
  enabled.
- When Anthropic is **disabled**, the route behaves exactly as in
  Milestone 2: the body is streamed to OpenAI unparsed and unbuffered.
- When Anthropic is **enabled**, the handler buffers the request body (the
  existing `server.max_request_body_bytes` limit applies; exceeding it is
  the usual `413`) and reads the top-level `model` string:
  - `anthropic/<model>` with a non-empty `<model>` → translation. The
    upstream model is `<model>`.
  - Anything else (another model, a missing or non-string `model`, or a body
    that is not a JSON object) → native OpenAI passthrough of the
    **original bytes, unchanged**, when OpenAI is enabled. When OpenAI is
    disabled, respond `400` with code `model_not_supported` and param
    `model`.
- Translation never applies to `/v1/messages`.

## 4. Module boundaries

| Module | Responsibility |
| --- | --- |
| `translate::ir` | Provider-neutral request, response and stream-event types. No serialization formats. (Provided in the spec commit.) |
| `translate::openai` | Decodes and validates a Chat Completions request into the IR; encodes IR responses, chunks and errors in Chat Completions format. |
| `translate::anthropic` | Encodes an IR request as an Anthropic Messages body; decodes Anthropic responses, errors and server-sent events into the IR. |
| `translate::sse` | Bounded incremental server-sent-event parser. |
| `translate` | Wires the pieces: request translation, response translation, and a streaming body adapter. |
| `providers::anthropic` | Builds the upstream request for a translated body (URL, `x-api-key`, `anthropic-version`). |
| `routes::inference` | Selection (section 3), dispatch, and logging. |
| `config` | `translation.default_max_tokens`. |

The IR must not mention OpenAI or Anthropic field names; the codecs must
not perform I/O.

## 5. Configuration

| TOML field | Environment variable | Default | Accepted values |
| --- | --- | --- | --- |
| `translation.default_max_tokens` | `NARADA_TRANSLATION_DEFAULT_MAX_TOKENS` | `4096` | Integer 1–1000000 |

## 6. Request translation (Chat Completions → IR → Messages)

Accepted top-level fields and their mapping. Every other top-level field is
rejected (section 8), so new OpenAI parameters fail explicitly instead of
being ignored.

| OpenAI field | Rule |
| --- | --- |
| `model` | Required string `anthropic/<model>`; IR model is `<model>`. |
| `messages` | Required non-empty array; see below. |
| `max_completion_tokens`, `max_tokens` | Positive integer; `max_completion_tokens` wins. Neither → `translation.default_max_tokens`. |
| `temperature` | Number 0–1 (Anthropic's range); above 1 is rejected. |
| `top_p` | Number 0–1. |
| `stop` | String or array of up to 4 non-empty strings → `stop_sequences`. |
| `stream` | Boolean. |
| `stream_options` | Object with only `include_usage` (boolean); only valid with `stream: true`. |
| `tools` | Array of `{"type":"function","function":{"name","description"?,"parameters"?}}`; `strict: true` is rejected. Missing `parameters` → `{"type":"object"}`. |
| `tool_choice` | `"auto"`, `"none"`, `"required"`, or `{"type":"function","function":{"name"}}`. |
| `parallel_tool_calls` | Boolean; `false` sets Anthropic's `disable_parallel_tool_use`. |
| `user` | String → Anthropic `metadata.user_id`. |
| `n` | Accepted only when `1`. |
| `logprobs` | Accepted only when `false`. |
| `presence_penalty`, `frequency_penalty` | Accepted only when `0`. |
| `response_format` | Accepted only when `{"type":"text"}`. |
| `modalities` | Accepted only when `["text"]`. |
| `store` | Accepted only when `false`. |

Explicit `null` for an optional field is treated as absent.

Messages (in order):

- `system` and `developer` → appended to the IR `system` list (string
  content or text parts). They may appear anywhere and are hoisted.
- `user` → user message. Content is a string or an array of `text` parts
  and `image_url` parts. `image_url.url` as `data:<media type>;base64,<data>`
  becomes a base64 image (media types `image/jpeg`, `image/png`,
  `image/gif`, `image/webp`); an `https://` or `http://` URL becomes a URL
  image. `image_url.detail` is ignored. Other part types are rejected.
- `assistant` → assistant message with optional text content (string or
  text parts) and optional `tool_calls`
  (`{"id","type":"function","function":{"name","arguments"}}`). `arguments`
  must parse as a JSON object. `refusal: null` is accepted; other
  `refusal` values and `audio` are rejected.
- `tool` → a tool result with `tool_call_id` and string or text-part
  content, placed in a user message.
- `name` on any message is rejected; `function` messages are rejected.
- Consecutive IR messages with the same role are merged in order, so
  several tool results become one user message, as Anthropic requires.
- The first IR message must be a user message; otherwise reject with
  param `messages`.

Upstream request: `POST {anthropic base_url}/v1/messages`, body is the
encoded IR, `content-type: application/json`,
`anthropic-version: 2023-06-01`, `x-api-key` provider key, `host`,
`x-request-id`. No client headers are forwarded on the translated path.

## 7. Response translation (Messages → IR → Chat Completions)

Non-streaming success (`2xx`):

- `id`: `chatcmpl-<anthropic id>`; `object`: `chat.completion`;
  `created`: Narada's current Unix time; `model`: the model string the
  client sent (with prefix).
- One choice, `index` 0. `message.role` `assistant`; `message.content` the
  concatenated text blocks, or `null` when there are none;
  `message.tool_calls` from `tool_use` blocks
  (`{"id","type":"function","function":{"name","arguments"}}` with
  `arguments` the JSON-serialized input), omitted when empty. Other block
  types (for example `thinking`) are dropped.
- `finish_reason`: `end_turn`, `stop_sequence`, `pause_turn` → `stop`;
  `max_tokens` → `length`; `tool_use` → `tool_calls`; `refusal` →
  `content_filter`.
- `usage`: `prompt_tokens` = input + cache-read + cache-creation tokens;
  `completion_tokens` = output tokens; `total_tokens` the sum;
  `prompt_tokens_details.cached_tokens` = cache-read tokens.

Streaming success: the client receives `text/event-stream` with
`data: <chunk JSON>\n\n` events and a final `data: [DONE]\n\n`. Each chunk
is `{"id","object":"chat.completion.chunk","created","model","choices":[{"index":0,"delta":{...},"finish_reason":null}]}`
with the same `id`, `created` and `model` throughout.

| Anthropic event | Chat Completions output |
| --- | --- |
| `message_start` | chunk with `delta: {"role":"assistant","content":""}` |
| `content_block_start` (text) | nothing |
| `content_block_delta` `text_delta` | chunk with `delta.content` |
| `content_block_start` (tool_use) | chunk with `delta.tool_calls: [{"index":k,"id","type":"function","function":{"name","arguments":""}}]`, `k` counting tool calls from 0 |
| `content_block_delta` `input_json_delta` | chunk with `delta.tool_calls: [{"index":k,"function":{"arguments":"<partial>"}}]` |
| `message_delta` with `stop_reason` | chunk with empty `delta` and `finish_reason` |
| `message_stop` | if `stream_options.include_usage`, a chunk with `choices: []` and `usage`; then `data: [DONE]` |
| `ping`, thinking blocks, `content_block_stop` | nothing |
| `error` | `data: {"error":{...}}` (section 8 shape), then end without `[DONE]` |

The parser is incremental and bounded: one event may be at most 1 MiB;
a larger event, malformed JSON, or an upstream stream that ends before
`message_stop` ends the client stream with an error (connection closed),
as in Milestone 2. Translation must not buffer the whole stream, and
client disconnect must still cancel the upstream connection.

Response headers on translated responses: Narada's `content-type`
(`application/json` or `text/event-stream`), `x-request-id`, and from
upstream only `retry-after` and `request-id` → `x-upstream-request-id`.

## 8. Errors

Translated-path errors use the Narada envelope extended with OpenAI's
optional fields, which OpenAI SDKs parse:
`{"error":{"code","message","type","param"}}`.

| Condition | Status | `code` | `type` | `param` |
| --- | --- | --- | --- | --- |
| Body is not valid JSON or a field has the wrong type or value | 400 | `invalid_request` | `invalid_request_error` | offending field path (for example `messages[2].content`) or `null` |
| Unknown or unsupported parameter, or a non-default value of an accept-only-default parameter | 400 | `unsupported_parameter` | `invalid_request_error` | the field path |
| Request needs a feature not supported (section 9) | 400 | `unsupported_feature` | `invalid_request_error` | the field path |
| Non-prefixed model when OpenAI is disabled | 400 | `model_not_supported` | `invalid_request_error` | `model` |
| Anthropic error response (JSON `{"type":"error","error":{"type","message"}}`) | upstream status | the Anthropic error type | the Anthropic error type | `null` |
| Anthropic non-2xx response that is not that JSON shape | 502 | `upstream_error` | `api_error` | `null` |

Messages are fixed text plus the field path; they never echo client
values. The Anthropic error message is passed through, as native
passthrough already does. Gateway errors from earlier milestones (401,
413, 502, 504) keep their current Narada envelope on this route.

## 9. Capability validation

Decoding records the features a request uses: `Streaming` (`stream: true`),
`ToolUse` (`tools`, `tool_choice`, assistant `tool_calls`, or `tool`
messages), and `ImageInput` (image parts). The translator declares the
features it can translate (`Streaming`, `ToolUse`, `ImageInput`). A request
is accepted only if every used feature is both declared by the target
provider's capabilities (`Provider::Anthropic.capabilities()`) and
supported by the translator; otherwise `unsupported_feature`. Requests
that ask for `StructuredOutput`, `Reasoning` or `DocumentInput`
(`response_format` other than text, `reasoning_effort`, `file` parts) are
rejected as `unsupported_feature` with the field path.

## 10. Logging

The upstream-exchange event gains `mode` (`native` or `translated`);
translated exchanges use `provider = "anthropic"`. Validation rejections
are covered by the request event's status. Never log model names, message
content, tool definitions or arguments, or upstream error messages.

## 11. Tests

Offline, credential-free, deterministic, mock upstreams on `127.0.0.1:0`.

- Request codec: every accepted field and mapping above; hoisting,
  merging, tool round trips, both image forms; every rejection with its
  `code` and `param`; `null` handling; default and explicit `max_tokens`.
- Response codec: text, tool calls, mixed content, every stop reason,
  usage arithmetic, dropped thinking blocks.
- Streaming: the full event table, including tool-call argument deltas
  across several tool calls, `include_usage` on and off, `ping`, `error`
  events; events split at arbitrary byte boundaries; the 1 MiB limit;
  truncated streams; chunks reach the client before the upstream finishes.
- Errors: Anthropic error translation with status preserved; non-JSON
  upstream errors.
- Selection: prefixed → translated; non-prefixed with OpenAI enabled →
  native and byte-identical; non-prefixed with OpenAI disabled → 400;
  Anthropic disabled → Milestone 2 behavior (unbuffered); buffered body
  over the limit → 413.
- Capability validation through the full router.
- End-to-end: the binary translates a streamed tool-call completion from a
  mock Anthropic upstream and shuts down cleanly.
- Logging: `mode` field; sentinels in prompts, tool arguments, model
  names and upstream error messages never appear in logs.

## 12. Documentation

README (status banner, a "Translation" section with an example and the
supported and rejected parameter lists, the error table, configuration
row), `.env.example`, `config/narada.example.toml`, architecture guide,
`SECURITY.md` (request bodies are now buffered and parsed on the chat route
when Anthropic is enabled), and the roadmap.
