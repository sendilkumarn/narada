FROM rust:1.100.1-bookworm AS builder

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
# The image includes WebAssembly plugin support (docs/plugins.md).
RUN cargo build --release --locked --package narada --bin narada --features wasm

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /src/target/release/narada /usr/local/bin/narada
ENV NARADA_SERVER_HOST=0.0.0.0
EXPOSE 4000/tcp
STOPSIGNAL SIGTERM
USER 10001:10001

ENTRYPOINT ["/usr/local/bin/narada"]
CMD ["serve"]
