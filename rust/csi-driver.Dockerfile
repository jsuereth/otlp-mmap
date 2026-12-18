# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
FROM rust:1.100.1-alpine3.24@sha256:32e43b6a08f287871bc66c9ef95d5e0f6cb5e0db05a6aad97f35c3fea831a0e7 AS builder

RUN apk add --no-cache musl-dev

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release --locked --bin otlp-mmap-csi-driver

FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

ARG OS_PATCH_EPOCH=0
RUN : "${OS_PATCH_EPOCH}" \
    && apk upgrade --no-cache \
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
