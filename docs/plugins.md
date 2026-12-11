# WebAssembly plugins

Narada can run WebAssembly modules as request and response hooks (Milestone
12, section 6; see [ADR-014](adr/014-extensibility.md)). A plugin sees the
JSON body of a request or a non-streaming response and can allow it, deny it
with its own error, or replace the body. Plugins have no imports, so they
cannot reach the network, files, clocks, or the host. They can only transform
the JSON they are given.

Plugins need a binary built with the `wasm` cargo feature. Default builds
leave the feature off and do not include the runtime. The Docker image enables
it, and you can enable it in your own build:

```sh
cargo build --release --locked -p narada --features wasm
```

A binary built without the feature fails at startup when plugins are
configured. The error is `plugins require the wasm feature`.

## Configuration

```toml
[[plugins]]
name = "private-key-guard"
path = "/etc/narada/plugins/private_key_guard.wasm"
sha256 = "<64 lowercase hex characters>"  # optional integrity pin
hooks = ["request", "response"]
failure = "deny"                          # "deny" (default) or "allow"
fuel = 10000000                           # default 10000000
max_memory_bytes = 16777216               # default 16 MiB
timeout_millis = 50                       # default 50
```

| Field | Rule |
| --- | --- |
| `name` | 1 to 64 characters from `a`–`z`, `0`–`9`, `-`, and `_`. It starts with a letter and is unique. It is used in logs, errors, and the `plugin` metric label. |
| `path` | The module file. It is read once at startup. |
| `sha256` | The SHA-256 of the file as 64 lowercase hex characters, from `sha256sum`. If the file does not match, startup fails. |
| `hooks` | A list of `"request"`, `"response"`, or both, without repeats. The module must export each hook listed here. |
| `failure` | What a failed call does. `deny` fails the request with `502 plugin_failed`. `allow` skips the hook. |
| `fuel` | The instruction budget per call, from 1000 to 10000000000. |
| `max_memory_bytes` | The linear memory limit per call, from 65536 (64 KiB) to 1073741824 (1 GiB). |
| `timeout_millis` | The wall-clock limit per call, from 1 to 10000. |

You can configure at most 16 plugins. Plugins run in configuration order, and
each hook sees the body as the previous plugin left it. Plugins load at
startup only. To change them, restart Narada. Plugins have no environment
variable overrides.

Startup fails with an error that names the plugin in each of these cases:

- The module file cannot be read.
- The file fails its `sha256` pin.
- The file is not a valid core WebAssembly module.
- The module imports anything, including WASI and host functions.
- The module lacks an export that the ABI requires.

## ABI

A plugin is a core WebAssembly module. Component-model components are not
supported. The module must export the following items:

| Export | Type |
| --- | --- |
| `memory` | A 32-bit linear memory that is not shared |
| `narada_alloc` | `(len: i32) -> i32` |
| `narada_on_request` | `(ptr: i32, len: i32) -> i64`, when `hooks` contains `"request"` |
| `narada_on_response` | `(ptr: i32, len: i32) -> i64`, when `hooks` contains `"response"` |

Other exports are ignored. Each call runs in the following steps:

1. Narada creates a new instance in a new store. No globals, memory, or other
   state carry over between calls, or between requests.
2. Narada calls `narada_alloc(len)` and writes the UTF-8 JSON input document
   (`len` bytes) at the returned pointer.
3. Narada calls the hook with that pointer and length.
4. The hook returns `(result_ptr << 32) | result_len`, where both halves are
   unsigned 32-bit values. Narada reads `result_len` bytes of UTF-8 JSON
   output from `result_ptr`.
5. Narada drops the instance.

The fuel budget, memory limit, and deadline cover the whole call, including
instantiation, any start function, and `narada_alloc`. The deadline also
covers the wait for an execution slot.

## Request hooks

Request hooks run after authentication. They run before key model
permissions, alias resolution, limit admission, and any upstream attempt.
Configuring any plugin buffers every inference request, including Messages
requests that would otherwise stream to Anthropic unbuffered.

A request hook needs a JSON object body. When request hooks are configured,
any other body fails with `400`, before the hooks run. On the Chat
Completions route the error code is `invalid_request`. On the Messages route
the error type is `invalid_request_error`.

The input document:

```json
{
  "route": "chat_completions",
  "alias": "fast",
  "model": "fast",
  "principal": {"organization": "acme", "team": "search", "key_id": "search-prod"},
  "body": {"model": "fast", "messages": [{"role": "user", "content": "Hello"}]}
}
```

- `route` is `chat_completions` or `messages`.
- `model` is the body's top-level `model` string, or `null`.
- `alias` is `model` when it names a configured model alias, or `null`.
- `principal` describes the authenticated key. `organization` and `team` are
  `null` for static gateway keys, whose `key_id` is `static`.
- `body` is the request body exactly as the client sent it, or as the
  previous plugin replaced it.

## Response hooks

Response hooks run on the upstream response that Narada will return, before
metering reads it. They run only when `content-type` is `application/json`,
with or without parameters, and the body is a JSON object. Event streams and
other bodies skip response hooks. Narada buffers a hooked response, up to
16 MiB. A larger or broken upstream body fails with `502 upstream_error`.

On routed requests, response hooks run only on the attempt that is returned,
not on attempts that are retried. Response hooks also run on error responses
that are JSON, and `status` tells them apart.

The input document has the request fields shown above. The `body` field holds
the response body, and the document adds two fields:

```json
{
  "route": "messages",
  "alias": null,
  "model": "claude-sonnet-4-5",
  "principal": {"organization": null, "team": null, "key_id": "static"},
  "status": 200,
  "provider": "anthropic",
  "body": {"id": "msg_01", "type": "message", "content": []}
}
```

- `status` is the upstream status code.
- `provider` is the provider that answered, `openai` or `anthropic`.
- `alias` and `model` come from the request body after any request hooks
  ran.

When Narada translates a Chat Completions request for Anthropic, the response
hook sees the Anthropic response before translation. A replacement body must
then be a valid Anthropic Messages response.

## Output

A hook returns one of the following documents:

| Output | Effect |
| --- | --- |
| `{"action":"allow"}` | Continue unchanged. |
| `{"action":"deny","status":S,"code":C,"message":M}` | End the request with status `S` and message `M`. |
| `{"action":"replace","body":{…}}` | Continue with `body`, which must be a JSON object, as the request or response body. |

A deny must meet these rules:

- `status` is from 400 to 499.
- `code` is 1 to 64 characters from `a`–`z`, `0`–`9`, and `_`.
- `message` is at most 512 bytes.

The client receives the message. On the Chat Completions route the error body
is `{"error":{"code":C,"message":M}}`. On the Messages route the body is
`{"type":"error","error":{"type":T,"message":M}}`. The type `T` follows the
status:

| Status | `T` |
| --- | --- |
| 401 | `authentication_error` |
| 403 | `permission_error` |
| 404 | `not_found_error` |
| 413 | `request_too_large` |
| 429 | `rate_limit_error` |
| Other | `invalid_request_error` |

A denied request never reaches an upstream. A denied response replaces the
upstream response, and Narada still meters the usage of the upstream body.

Narada sends a replacement body exactly as the plugin wrote it. A replaced
request then goes through the same checks as a client's request. If it
exceeds `server.max_request_body_bytes`, it fails with `413
request_body_too_large`. Model permissions, alias resolution, limits, and
translation validation then apply as usual. A replaced response keeps the
upstream status and headers, and metering reads the replacement.

Output documents allow no other fields. Narada rejects output that fails these
rules as invalid.

## Failures and limits

A call fails in each of the following cases. The failure kind is shown for
each case.

| Kind | Cause |
| --- | --- |
| `trap` | The module trapped, for example on `unreachable`, an out-of-bounds access, or a stack overflow. |
| `fuel` | The call used up its `fuel`. |
| `memory` | Linear memory would exceed `max_memory_bytes`. A `memory.grow` past the limit traps, and it does not return `-1`. |
| `timeout` | The call exceeded `timeout_millis`, or no execution slot became free within it. |
| `invalid_output` | The output was not a valid document, or the pointer or length was out of bounds. |
| `output_too_large` | The output exceeded the hook's body limit plus 4 KiB. The body limit is `server.max_request_body_bytes` for request hooks and 16 MiB for response hooks. |

With `failure = "deny"`, a failure ends the request with `502` and the code
`plugin_failed` (message `A policy plugin failed`). Messages requests get the
Anthropic error format with the type `api_error`. With `failure = "allow"`,
Narada skips the hook and continues.

Calls run on Tokio's blocking thread pool, so a busy plugin never stalls the
async runtime. A semaphore sized to the CPU count bounds how many calls run at
once. One shared task advances the engine's epoch every millisecond while any
call runs. A call that is still running at its deadline is interrupted. A call
keeps running until its deadline even after its client disconnects, so
`timeout_millis` bounds the work that any request can cause.

## Logs and metrics

Narada logs each failure at `warn` as `"Plugin call failed"`, with `plugin`,
`hook`, and `failure` (the kind). It logs each denial at `info` as `"Plugin
denied the exchange"`, with `plugin`, `hook`, and `status`. Narada never logs
bodies, input or output documents, or deny codes and messages.

`narada_plugin_calls_total{plugin,hook,result}` counts calls for each
configured plugin and declared hook. `result` is one of the following values:

- `allow`, `deny`, or `replace`, for a call that succeeded.
- A failure kind from the table above.

A failure counts under its kind even when `failure = "allow"` skips it.

## Writing a plugin

Any language that compiles to a core WebAssembly module without imports can
produce a plugin. In Rust, use a `no_std` `cdylib` crate built for
`wasm32-unknown-unknown`. The rules above make some choices simple:

- Each call starts with a fresh instance, so a bump allocator that only grows
  memory is enough for `narada_alloc`.
- Output can point into static data or into memory that the plugin allocated.
- A panic should trap. In `no_std` Rust, use a panic handler that calls
  `core::arch::wasm32::unreachable()`.

### The sample plugin

[`examples/plugins/`](../examples/plugins/) contains a complete `no_std` Rust
plugin. Its request hook denies requests whose body contains a PEM private key
(`PRIVATE KEY-----`) with `400 private_key`. Its response hook allows every
response. The sample is a standalone Cargo project with no dependencies. The
Narada workspace excludes it.

```sh
rustup target add wasm32-unknown-unknown
cd examples/plugins
cargo build --release --target wasm32-unknown-unknown
sha256sum target/wasm32-unknown-unknown/release/narada_plugin_private_key_guard.wasm
```

Copy the `.wasm` file next to your configuration and add the following entry:

```toml
[[plugins]]
name = "private-key-guard"
path = "/etc/narada/plugins/narada_plugin_private_key_guard.wasm"
sha256 = "<the sha256sum output>"
hooks = ["request", "response"]
```

Narada logs `"Plugin loaded"` with the plugin's name at startup.

## Security

Plugins run sandboxed, but Narada trusts them with the data they see. That
data is request and response bodies, including prompts and completions, and
the caller's tenant identifiers. Review plugins as you would any code that
handles that data, and pin them with `sha256`. See the
[security policy](../SECURITY.md#webassembly-plugins).
