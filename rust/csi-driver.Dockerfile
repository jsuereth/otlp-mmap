# syntax=docker/dockerfile:1.7
FROM rust:1.100.1-alpine3.23 AS builder

RUN apk add --no-cache musl-dev

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release --locked --bin otlp-mmap-csi-driver

FROM alpine:3.24

RUN apk upgrade --no-cache \
    && addgroup -g 10001 -S otlp \
    && adduser -u 10001 -S -G otlp -H -D otlp \
    && mkdir -p /csi /otlp/pods \
    && chown 10001:10001 /csi /otlp/pods

COPY --from=builder /src/target/release/otlp-mmap-csi-driver /usr/local/bin/otlp-mmap-csi-driver

# Default to non-root for defense-in-depth (CIS / Trivy DS-0002).
# Kubernetes CSI DaemonSet overrides runAsUser: 0 + privileged: true only where Linux mount(2) requires it.
USER 10001:10001
ENV CSI_ENDPOINT=unix:///csi/csi.sock \
    CSI_DRIVER_NAME=mmap-collector.otlp.io \
    OTLP_MMAP_PODS_ROOT=/otlp/pods \
    OTLP_MMAP_COLLECTOR_GID=10001

ENTRYPOINT ["/usr/local/bin/otlp-mmap-csi-driver"]
