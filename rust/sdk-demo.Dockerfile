# syntax=docker/dockerfile:1.7
FROM rust:1.100.1-alpine3.23 AS builder

RUN apk add --no-cache musl-dev

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release --locked --bin otlp-mmap-rust-demo

FROM alpine:3.24

RUN apk upgrade --no-cache \
    && addgroup -g 10001 -S otlp \
    && adduser -u 10001 -S -G otlp -H -D otlp \
    && mkdir -p /otlp/export \
    && chown 10001:10001 /otlp/export \
    && chmod 0770 /otlp/export

COPY --from=builder /src/target/release/otlp-mmap-rust-demo /usr/local/bin/otlp-mmap-rust-demo

USER 10001:10001
ENV OTLP_MMAP_FILE=/otlp/export/rust.otlp \
    OTLP_MMAP_DEMO_SERVICE=demo-rust \
    OTLP_MMAP_DEMO_SPANS=50 \
    OTLP_MMAP_DEMO_METRICS=100 \
    OTLP_MMAP_DEMO_LOGS=50 \
    OTLP_MMAP_DEMO_MODE=normal

ENTRYPOINT ["/usr/local/bin/otlp-mmap-rust-demo"]
