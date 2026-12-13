# syntax=docker/dockerfile:1.7
FROM rust:1.100.1-alpine3.23 AS builder

RUN apk add --no-cache musl-dev

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release --locked --bin otlp-mmap-csi-driver

FROM alpine:3.24

RUN apk upgrade --no-cache \
    && mkdir -p /csi /otlp/pods

COPY --from=builder /src/target/release/otlp-mmap-csi-driver /usr/local/bin/otlp-mmap-csi-driver

ENV CSI_ENDPOINT=unix:///csi/csi.sock \
    CSI_DRIVER_NAME=mmap-collector.otlp.io \
    OTLP_MMAP_PODS_ROOT=/otlp/pods \
    OTLP_MMAP_COLLECTOR_GID=10001

ENTRYPOINT ["/usr/local/bin/otlp-mmap-csi-driver"]
