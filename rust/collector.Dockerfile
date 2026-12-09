# syntax=docker/dockerfile:1.7
FROM rust:1.100.1-alpine3.23 AS builder

RUN apk add --no-cache musl-dev

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release --locked --bin otlp-mmap-collector

FROM alpine:3.24

RUN apk upgrade --no-cache \
    && addgroup -g 10001 -S otlp \
    && adduser -u 10001 -S -G otlp -H -D otlp \
    && mkdir -p /otlp/export \
    && chown 10001:10001 /otlp/export \
    && chmod 0770 /otlp/export

COPY --from=builder /src/target/release/otlp-mmap-collector /usr/local/bin/otlp-mmap-collector

USER 10001:10001
ENV OTLP_MMAP_DIR=/otlp/export \
    OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317 \
    OTLP_MMAP_FLUSH_INTERVAL_MS=1000 \
    OTLP_MMAP_METRIC_INTERVAL_MS=1000

ENTRYPOINT ["/usr/local/bin/otlp-mmap-collector"]
