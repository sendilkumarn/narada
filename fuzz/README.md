# Fuzzing Narada

Standalone `cargo-fuzz` targets for Narada's untrusted-input parsers (SSE framing,
usage extraction, OpenAI-to-Anthropic request translation, and the Gemini,
Bedrock, and Messages-to-Chat-Completions codecs).

## Running locally

Requires nightly Rust and `cargo-fuzz`:

```sh
cargo install cargo-fuzz
cargo +nightly fuzz run sse_usage_extractor -- -max_total_time=60
cargo +nightly fuzz run translate_openai_to_anthropic -- -max_total_time=60
cargo +nightly fuzz run provider_codecs -- -max_total_time=60
```

The nightly workflow (`.github/workflows/soak.yml`) runs each target for five
minutes. Deterministic seeded property tests covering the same parsers also run in CI on
every pull request via `crates/narada/src/robustness_tests.rs`.
