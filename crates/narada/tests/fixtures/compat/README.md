# SDK compatibility fixtures

These offline fixtures hold the request shapes the official OpenAI and
Anthropic SDKs send, together with representative upstream responses. The
tests in `crates/narada/src/routes/inference/tests/compat.rs` use them.
They contain no real keys or identifiers.

## Layout

```
openai/
  requests.json          per case: SDK, path, credential header, other headers
  requests/<case>.json   the exact request body bytes the SDK sent
  responses/             upstream Chat Completions responses
anthropic/
  requests.json
  requests/<case>.json
  responses/             upstream Messages responses
```

The body files have no trailing newline because they are byte-exact copies of
what the SDK sent. Do not reformat them. The tests compare forwarded bodies
byte for byte.

## Origin

### Requests: captured from the SDKs

The request fixtures were captured on 2026-12-10. The official SDKs were
pointed at a local capture server that recorded each request and answered it
with an error. No provider was contacted. The SDK versions were:

| Case prefix | SDK |
| --- | --- |
| `openai/requests/chat_*` | `openai` Python 3.66.0 |
| `openai/requests/ts_chat_*` | `openai` Node/TypeScript 7.72.0 |
| `anthropic/requests/messages_*` | `anthropic` Python 2.19.0 |
| `anthropic/requests/ts_messages_*` | `@anthropic-ai/sdk` TypeScript 1.19.0 |

Sanitization after capture:

- The SDKs were configured with placeholder API keys (`sk-placeholder`,
  `sk-ant-placeholder`).
- The credential header is removed. `credential_header` records which header
  the SDK used: both Anthropic SDK versions send `Authorization: Bearer`
  rather than `x-api-key`. The tests send the gateway key in that header.
- `host`, `content-length`, `connection`, and an internal case-tagging header
  are removed. The tests set `content-length` themselves.
- Tool-call ids are placeholders (`call_placeholder_1`,
  `toolu_placeholder_1`). Images are a 1×1 PNG and
  `https://example.com/placeholder.png`.

SDK telemetry headers (`x-stainless-*`, `user-agent`, `accept-encoding`,
`accept-language`, `sec-fetch-mode`) are kept as the SDK sent them, so the
tests can assert that Narada drops them.

| Case | Shape |
| --- | --- |
| `chat_basic`, `ts_chat_basic` | system and user messages, `temperature` |
| `chat_stream` | `stream: true` without `stream_options` (Narada injects `include_usage`) |
| `chat_stream_usage`, `ts_chat_stream_usage` | `stream: true`, `stream_options.include_usage: true` |
| `chat_tools` | `tools`, named `tool_choice` |
| `chat_tool_result` | `developer` message, assistant `tool_calls`, `tool` message, `tool_choice: "auto"` |
| `chat_stream_tools` | streamed tools, `tool_choice: "required"`, `include_usage` |
| `chat_json_schema` | `response_format` `json_schema` (strict) |
| `chat_image` | `image_url` parts: base64 data URL and `https` URL with `detail` |
| `chat_max_completion_tokens` | `max_completion_tokens`, `stop`, `top_p` |
| `chat_parallel_tool_calls` | `parallel_tool_calls: false` |
| `chat_user` | `user` |
| `chat_user_metadata` | `user` and `metadata` |
| `messages_basic`, `ts_messages_basic` | basic Messages request |
| `messages_stream`, `ts_messages_stream` | `stream: true` |
| `messages_tools` | `tools`, `tool_choice` with `disable_parallel_tool_use` |
| `messages_tool_result` | `tool_use` and `tool_result` turns |
| `messages_system_cache_control` | `system` array with `cache_control` |
| `messages_thinking` | extended `thinking`, streamed |
| `messages_image` | base64 and URL image sources |
| `messages_beta` | `client.beta.messages.create` with two betas (`anthropic-beta` header), `metadata.user_id` |

### Responses: written from the documented formats

The response fixtures are hand-written from the providers' documented wire
formats. They were not captured from a live provider. All ids are
placeholders.

| File | Shape |
| --- | --- |
| `openai/responses/chat_completion.json` | text completion with usage |
| `openai/responses/chat_completion_tool_calls.json` | one tool call, `finish_reason: "tool_calls"` |
| `openai/responses/chat_stream.sse` | chunks with `"usage": null`, a usage-only chunk (`choices: []`), `[DONE]` |
| `openai/responses/chat_stream_tool_calls.sse` | two streamed tool calls with argument deltas, usage chunk, `[DONE]` |
| `openai/responses/error_rate_limit.json` | `429` error body |
| `anthropic/responses/message.json` | text message with usage |
| `anthropic/responses/message_tool_use.json` | text and `tool_use` blocks, `stop_reason: "tool_use"` |
| `anthropic/responses/message_stream.sse` | `message_start`, `ping`, text deltas, `message_delta`, `message_stop` |
| `anthropic/responses/message_stream_tool_use.sse` | text block, two `tool_use` blocks with `input_json_delta` |
| `anthropic/responses/message_stream_thinking.sse` | `thinking_delta`, `signature_delta`, then text |
| `anthropic/responses/error_overloaded.json` | `529` `overloaded_error` body |

## Refreshing

To refresh the request fixtures for newer SDKs, capture them the same way,
then apply the sanitization rules above. The opt-in smoke test in
`scripts/compat/` runs the pinned Python SDKs against a live Narada.
