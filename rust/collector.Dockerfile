# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
FROM rust:1.100.1-alpine3.24@sha256:32e43b6a08f287871bc66c9ef95d5e0f6cb5e0db05a6aad97f35c3fea831a0e7 AS builder

ARG OS_PATCH_EPOCH=0
RUN : "${OS_PATCH_EPOCH}" \
    && apk upgrade --no-cache \
    && apk add --no-cache musl-dev ca-certificates

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

# Build a fully static musl binary (--target isolates host proc-macros while +crt-static
# links musl/libgcc statically), verify zero PT_INTERP dynamic linker, and stage minimal
# rootfs entries for the FROM scratch runtime image (I-12).
RUN set -eux; \
    TARGET="$(rustc -vV | sed -n 's/^host: //p')"; \
    RUSTFLAGS="-C target-feature=+crt-static" \
      cargo build --release --locked --target "${TARGET}" --bin otlp-mmap-collector; \
    mkdir -p /out /rootfs/etc /rootfs/otlp/export /rootfs/otlp/pods; \
    cp "/src/target/${TARGET}/release/otlp-mmap-collector" /out/otlp-mmap-collector; \
    strip /out/otlp-mmap-collector; \
    if readelf -l /out/otlp-mmap-collector | grep -q INTERP; then \
      echo "ERROR: otlp-mmap-collector must be statically linked for scratch!" >&2; \
      readelf -d /out/otlp-mmap-collector >&2; \
      exit 1; \
    fi; \
    printf 'otlp:x:10001:10001:otlp:/nonexistent:/sbin/nologin\n' > /rootfs/etc/passwd; \
    printf 'otlp:x:10001:\n' > /rootfs/etc/group; \
    chmod 0755 /rootfs/otlp; \
    chmod 0770 /rootfs/otlp/export; \
    chmod 0750 /rootfs/otlp/pods

# Zero-shell scratch runtime: no /bin/sh, no apk, zero OS CVE surface (I-12).
# Native --shutdown-drain-grace-ms / OTLP_MMAP_SHUTDOWN_DRAIN_GRACE_MS handles graceful K8s shutdown.
FROM scratch

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /rootfs/etc/passwd /etc/passwd
COPY --from=builder /rootfs/etc/group /etc/group
COPY --from=builder --chown=10001:10001 /rootfs/otlp /otlp
COPY --from=builder /out/otlp-mmap-collector /usr/local/bin/otlp-mmap-collector

USER 10001:10001
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt \
    OTLP_MMAP_DIR=/otlp/export \
    OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317 \
    OTLP_MMAP_FLUSH_INTERVAL_MS=1000 \
    OTLP_MMAP_METRIC_INTERVAL_MS=1000

ENTRYPOINT ["/usr/local/bin/otlp-mmap-collector"]
