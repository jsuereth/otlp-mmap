# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
# Multi-stage Dockerfile for the pure-Go OTLP-MMAP v2 demo producer (zero cgo).
# Build context: sdk/go
FROM golang:1.26.12-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe AS builder

ARG OS_PATCH_EPOCH=0
RUN : "${OS_PATCH_EPOCH}" \
    && apk upgrade --no-cache

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN set -eux; \
    CGO_ENABLED=0 GOOS=linux go build -mod=readonly -trimpath -ldflags="-s -w" -o /out/otlp-mmap-go-demo ./cmd/demo; \
    mkdir -p /rootfs/etc /rootfs/otlp/export /rootfs/tmp; \
    printf 'otlp:x:10001:10001:otlp:/nonexistent:/sbin/nologin\n' > /rootfs/etc/passwd; \
    printf 'otlp:x:10001:\n' > /rootfs/etc/group; \
    chmod 0755 /rootfs/otlp; \
    chmod 0770 /rootfs/otlp/export; \
    chmod 0700 /rootfs/tmp

# Zero-shell scratch runtime for static CGO_ENABLED=0 Go binary (I-12).
FROM scratch

COPY --from=builder /rootfs/etc/passwd /etc/passwd
COPY --from=builder /rootfs/etc/group /etc/group
COPY --from=builder --chown=10001:10001 /rootfs/otlp /otlp
COPY --from=builder --chown=10001:10001 /rootfs/tmp /tmp
COPY --from=builder /out/otlp-mmap-go-demo /usr/local/bin/otlp-mmap-go-demo

USER 10001:10001

ENTRYPOINT ["/usr/local/bin/otlp-mmap-go-demo"]
