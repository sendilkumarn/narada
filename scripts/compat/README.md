# SDK compatibility smoke test

`smoke.py` runs the official OpenAI and Anthropic Python SDKs against a local
Narada. Narada in turn talks to `mock_provider.py`, a stdlib-only mock of both
providers. Everything stays on `127.0.0.1`. Only placeholder keys are used,
and no provider account is needed.

The test is opt-in: `cargo test` does not run it. The `compat` CI job does.
Offline coverage of the same request shapes lives in
`crates/narada/tests/fixtures/compat/`.

## Checks

- OpenAI client: chat completion, streaming with and without
  `stream_options.include_usage`, and tools. These run on the native
  passthrough.
- Anthropic client: Messages with a `cache_control` system block, a beta
  request (`anthropic-beta`), and streaming through both the
  `messages.stream()` helper and raw `stream=True` events, including `ping`.
- OpenAI client against an Anthropic-routed alias and an `anthropic/` model:
  text and a streamed two-tool-call completion through translation, plus the
  documented `unsupported_feature` rejection for `response_format`.

Each check also inspects what reached the mock. Credentials are replaced, SDK
telemetry headers are dropped, `stream_options.include_usage` is injected,
and translated bodies are mapped. The script exits `0` when every check
passes, `1` on any mismatch, and `2` when the binary is missing.

## Running it

```sh
cargo build --release --locked
python3 -m venv .venv
.venv/bin/pip install -r scripts/compat/requirements.txt
.venv/bin/python scripts/compat/smoke.py
```

Use `--binary PATH` to test a binary at another location. The script clears
inherited `NARADA_*` variables. It configures Narada through environment
variables and a temporary config file that defines the `claude-alias` routing
alias. If a check fails, the script prints Narada's log.

## SDK versions

`requirements.txt` pins `openai==3.66.0` and `anthropic==2.19.0`, the
releases these checks were last run with. Before you bump them, confirm that
the new versions exist on PyPI and re-run the script. A failure after a bump
is a compatibility finding to investigate, not a reason to loosen the checks.
