# Sample Narada plugin

This `no_std` Rust plugin uses no allocator and no imports. Its request hook
denies requests that contain a PEM private key (`PRIVATE KEY-----`) with
`400 private_key`. Its response hook allows every response. The plugin is a
standalone Cargo project, and the Narada workspace excludes it.

```sh
rustup target add wasm32-unknown-unknown
cargo build --release --target wasm32-unknown-unknown
sha256sum target/wasm32-unknown-unknown/release/narada_plugin_private_key_guard.wasm
```

Narada must be built with the `wasm` feature (the Docker image is). Add the
following entry to its configuration:

```toml
[[plugins]]
name = "private-key-guard"
path = "/etc/narada/plugins/narada_plugin_private_key_guard.wasm"
sha256 = "<the sha256sum output>"
hooks = ["request", "response"]
```

[docs/plugins.md](../../docs/plugins.md) documents the ABI, the input and
output documents, the limits, and the failure behavior.
