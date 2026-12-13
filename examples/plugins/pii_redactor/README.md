# PII Redactor Narada Wasm Plugin

A `no_std` WebAssembly plugin for Narada that inspects request and response
JSON bodies and replaces US Social Security Number patterns (`NNN-NN-NNNN`)
with `[REDACTED]` using Narada's `replace` verdict.

## Build

```sh
rustup target add wasm32-unknown-unknown
cargo build --release --target wasm32-unknown-unknown
sha256sum target/wasm32-unknown-unknown/release/narada_plugin_pii_redactor.wasm
```

## Configure in `narada.toml`

```toml
[[plugins]]
name = "pii-redactor"
path = "/etc/narada/plugins/narada_plugin_pii_redactor.wasm"
sha256 = "<sha256sum output>"
hooks = ["request", "response"]
failure = "deny"
```
