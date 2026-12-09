# ADR-004 — Gateway keys and upstream transport for Milestone 2

## Status

Accepted for Milestone 2. Key storage, rotation tooling, and per-key
policy are deferred to the authentication milestone.

## Context

Milestone 2 exposes the first inference endpoint. An open endpoint would
let anyone spend the operator's provider credit, so a minimal gateway
credential must exist before the route does. Upstream calls need pooled
connections, TLS, timeouts, and cancellation shared by future adapters.

## Decision

- Authenticate inference requests with static bearer keys read from
  `NARADA_GATEWAY_API_KEYS`. Secrets come only from the environment.
  Inference is routed only when gateway keys and the provider key are both
  configured. Keys are compared in constant time.
- Build the shared transport on `hyper-util`'s legacy pooled client with
  `hyper-rustls`, using the `ring` provider and the platform certificate
  store. Narada negotiates HTTP/1.1 upstream for now.
- Keep provider semantics in `providers::openai` and socket concerns in
  `transport`, as ADR-002 requires.

## Alternatives

- `reqwest`. Higher-level and widely used, but it adds a larger dependency
  tree and hides pooling and body types that axum and hyper already share.
- A single shared gateway key. Simpler, but key rotation then requires
  downtime. A list allows overlap during rotation.
- `webpki-roots`. Bundled roots avoid the platform store but are licensed
  under CDLA-Permissive-2.0, which the dependency policy does not allow,
  and they go stale with the binary.
- `aws-lc-rs`. The rustls default, and it supports post-quantum hybrid key
  exchange. Its `aws-lc-sys` crate carries the `OpenSSL` license, which the
  dependency policy does not currently allow.

## Consequences

Narada now holds two classes of secrets in memory and must keep them out of
logs, errors, and `Debug` output. Containers need CA certificates, which
the image already installs. HTTP/2 upstream multiplexing is not used yet;
enabling it later is a transport-only change. Static keys have no
per-client identity, quotas, or audit trail. rustls 0.23.48 deprecated its
`ring` provider because it lacks post-quantum key exchange, so the transport
suppresses that deprecation in one place. Moving to `aws-lc-rs` requires a
license policy review and is a transport-only change.
