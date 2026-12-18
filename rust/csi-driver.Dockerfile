# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
FROM rust:1.100.1-alpine3.24@sha256:32e43b6a08f287871bc66c9ef95d5e0f6cb5e0db05a6aad97f35c3fea831a0e7 AS builder

ARG OS_PATCH_EPOCH=0
RUN : "${OS_PATCH_EPOCH}" \
    && apk upgrade --no-cache \
    && apk add --no-cache musl-dev

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

# otlp-mmap-csi-driver invokes Linux mount(2) / umount2(2) syscalls directly via libc
# and reads /proc/self/mountinfo — zero mount/umount binaries or shell required (I-12).
RUN set -eux; \
    TARGET="$(rustc -vV | sed -n 's/^host: //p')"; \
    RUSTFLAGS="-C target-feature=+crt-static" \
      cargo build --release --locked --target "${TARGET}" --bin otlp-mmap-csi-driver; \
    mkdir -p /out /rootfs/etc /rootfs/csi /rootfs/otlp/pods; \
    cp "/src/target/${TARGET}/release/otlp-mmap-csi-driver" /out/otlp-mmap-csi-driver; \
    strip /out/otlp-mmap-csi-driver; \
    if readelf -l /out/otlp-mmap-csi-driver | grep -q INTERP; then \
      echo "ERROR: otlp-mmap-csi-driver must be statically linked for scratch!" >&2; \
      readelf -d /out/otlp-mmap-csi-driver >&2; \
      exit 1; \
    fi; \
    printf 'root:x:0:0:root:/root:/sbin/nologin\notlp:x:10001:10001:otlp:/nonexistent:/sbin/nologin\n' > /rootfs/etc/passwd; \
    printf 'root:x:0:\notlp:x:10001:\n' > /rootfs/etc/group; \
    chmod 0750 /rootfs/csi /rootfs/otlp/pods; \
    chmod 0755 /rootfs/otlp

# Zero-shell scratch runtime: eliminates shell/apk/userland from the privileged CSI DaemonSet container (I-12).
FROM scratch

COPY --from=builder /rootfs/etc/passwd /etc/passwd
COPY --from=builder /rootfs/etc/group /etc/group
COPY --from=builder --chown=10001:10001 /rootfs/csi /csi
COPY --from=builder --chown=10001:10001 /rootfs/otlp /otlp
COPY --from=builder /out/otlp-mmap-csi-driver /usr/local/bin/otlp-mmap-csi-driver

# Default to non-root for defense-in-depth (CIS / Trivy DS-0002).
# Kubernetes CSI DaemonSet overrides runAsUser: 0 + privileged: true only where Linux mount(2) requires it.
USER 10001:10001
ENV CSI_ENDPOINT=unix:///csi/csi.sock \
    CSI_DRIVER_NAME=mmap-collector.otlp.io \
    OTLP_MMAP_PODS_ROOT=/otlp/pods \
    OTLP_MMAP_COLLECTOR_GID=10001

ENTRYPOINT ["/usr/local/bin/otlp-mmap-csi-driver"]
