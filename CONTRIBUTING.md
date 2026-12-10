# Contributing to Narada

## Set up the workspace

Use stable Rust 1.95 or later with Cargo, rustfmt, and Clippy. Rustup
reads `rust-toolchain.toml` when you enter the workspace. Install
`cargo-deny` with `cargo install cargo-deny --locked` for dependency
checks. Docker is optional for Rust development and needed to test the
image.

The workspace has two members. `crates/narada` owns startup,
configuration, HTTP routing, and logging. `crates/narada-bench` is the
unpublished benchmark harness described in
[docs/benchmarks.md](docs/benchmarks.md). Keep tests alongside modules
or in the crate's integration test directory. Example settings are under
`config/`, and design decisions and historical specifications live in
`docs/`. See the [architecture guide](docs/architecture.md).

## Make a change

1. Check the current milestone and existing issues. Discuss a significant
   change in design or scope before implementing it. Follow the
   [code of conduct](CODE_OF_CONDUCT.md) and use the [security policy](SECURITY.md)
   for vulnerability reports.
2. Use a focused branch. Follow the Rust Style Guide and use idiomatic ownership,
   types, and errors. Keep module APIs narrow and follow the Rust API Guidelines
   when exposing a new one. [Rust Style Guide](https://doc.rust-lang.org/style-guide/)
   · [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/)
   · [Clippy](https://doc.rust-lang.org/clippy/)
3. Keep HTTP construction separate from binding and process startup. Preserve
   body and memory bounds and prefer Tokio synchronization for deterministic
   lifecycle tests. [Tokio tutorial](https://tokio.rs/tokio/tutorial)
   · [Axum documentation](https://docs.rs/axum/latest/axum/)
4. Cover new behavior with tests. Use in-memory router tests where practical
   and ephemeral local ports for transport behavior. Inject test configuration
   rather than mutating the process environment. Tests should work offline after
   dependencies are installed and require no provider accounts.
5. Update examples and documentation for changes to commands, configuration,
   or HTTP contracts. Record consequential architectural changes with an
   [ADR](docs/adr/). Include context, alternatives, a decision, status, and
   consequences.
6. Open a focused pull request with the motivation, change in behavior,
   validation results, linked issues where relevant, and any compatibility
   or security implications.

## Run checks

```sh
cargo fmt --all
cargo fmt --all -- --check
cargo check --workspace --all-targets --all-features --locked
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
cargo build --workspace --release --locked
cargo deny check
```

Include the commands and outcomes in your pull request. Exercise the
Docker build and startup when changing packaging.

## Dependencies and security

Prefer existing dependencies or the standard library. Explain why a new
direct dependency is needed and enable only the features the code uses.
Check maintenance, sources, licenses, and known advisories. Keep
`Cargo.lock` with dependency updates and run `cargo deny check` against
the repository's policy. Investigate audit failures and document any
proposed exception narrowly by advisory and rationale. [RustSec](https://rustsec.org/)

Keep credentials and sensitive request content out of the repository,
fixtures, diagnostics, and logs. Preserve localhost binding by default,
sanitized error responses, limits on incoming data, and the ban on
first-party unsafe Rust. [OWASP API Security Project](https://owasp.org/projects/api-security-project)
