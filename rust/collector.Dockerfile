# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
FROM rust:1.100.1-alpine3.24@sha256:32e43b6a08f287871bc66c9ef95d5e0f6cb5e0db05a6aad97f35c3fea831a0e7 AS builder

RUN apk add --no-cache musl-dev

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release --locked --bin otlp-mmap-collector

FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

ARG OS_PATCH_EPOCH=0
RUN : "${OS_PATCH_EPOCH}" \
    && apk upgrade --no-cache \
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
