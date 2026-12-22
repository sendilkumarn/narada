# ADR-017: Inbound TLS

## Status

Accepted

## Context

Narada served plain HTTP and relied on a proxy for TLS. Small deployments and
zero-trust networks need encryption, and sometimes client certificates, up to
the process.

## Decision

- Each listener has an optional `tls` table with `cert_path`, `key_path`, and
  `client_ca_path`. TLS uses `rustls` with the `ring` provider, already used for
  upstream connections, and its safe default protocol versions.
- Handshakes run in the connection's own task, hold one of its
  `server.max_connections` slots, and are bounded by
  `server.header_read_timeout_seconds`, so slow clients cannot block accepting.
- `SIGHUP` reloads the files. A failed reload keeps the previous certificate.
- ALPN offers only `http/1.1`, matching the connection layer.

## Consequences

- A reverse proxy is optional, and plain HTTP on loopback stays the default.
- Certificate issuance stays outside Narada. Renewal tools must send `SIGHUP`.
- There is no certificate revocation checking for mTLS clients. Revoke access by
  changing the CA bundle or the gateway key.
