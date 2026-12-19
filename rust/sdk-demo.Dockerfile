# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
FROM rust:1.100.1-alpine3.24@sha256:32e43b6a08f287871bc66c9ef95d5e0f6cb5e0db05a6aad97f35c3fea831a0e7 AS builder

ARG OS_PATCH_EPOCH=0
RUN : "${OS_PATCH_EPOCH}" \
    && apk upgrade --no-cache \
    && apk add --no-cache musl-dev

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN set -eux; \
    TARGET="$(rustc -vV | sed -n 's/^host: //p')"; \
    RUSTFLAGS="-C target-feature=+crt-static" \
      cargo build --release --locked --target "${TARGET}" --bin otlp-mmap-rust-demo; \
    mkdir -p /out /rootfs/etc /rootfs/otlp/export /rootfs/tmp; \
    cp "/src/target/${TARGET}/release/otlp-mmap-rust-demo" /out/otlp-mmap-rust-demo; \
    strip /out/otlp-mmap-rust-demo; \
    if readelf -l /out/otlp-mmap-rust-demo | grep -q INTERP; then \
      echo "ERROR: otlp-mmap-rust-demo must be statically linked for scratch!" >&2; \
      readelf -d /out/otlp-mmap-rust-demo >&2; \
      exit 1; \
    fi; \
    printf 'otlp:x:10001:10001:otlp:/nonexistent:/sbin/nologin\n' > /rootfs/etc/passwd; \
    printf 'otlp:x:10001:\n' > /rootfs/etc/group; \
    chmod 0755 /rootfs/otlp; \
    chmod 0770 /rootfs/otlp/export; \
    chmod 0700 /rootfs/tmp

# Zero-shell scratch runtime for static Rust demo binary (I-12).
FROM scratch

COPY --from=builder /rootfs/etc/passwd /etc/passwd
COPY --from=builder /rootfs/etc/group /etc/group
COPY --from=builder --chown=10001:10001 /rootfs/otlp /otlp
COPY --from=builder --chown=10001:10001 /rootfs/tmp /tmp
COPY --from=builder /out/otlp-mmap-rust-demo /usr/local/bin/otlp-mmap-rust-demo

USER 10001:10001
ENV OTLP_MMAP_FILE=/otlp/export/rust.otlp \
    OTLP_MMAP_DEMO_SERVICE=demo-rust \
    OTLP_MMAP_DEMO_SPANS=50 \
    OTLP_MMAP_DEMO_METRICS=100 \
    OTLP_MMAP_DEMO_LOGS=50 \
    OTLP_MMAP_DEMO_MODE=normal

ENTRYPOINT ["/usr/local/bin/otlp-mmap-rust-demo"]
