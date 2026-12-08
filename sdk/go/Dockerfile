# Multi-stage Dockerfile for the pure-Go OTLP-MMAP v2 demo producer (zero cgo).
# Build context: sdk/go
FROM golang:1.26-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -mod=readonly -trimpath -ldflags="-s -w" -o /out/otlp-mmap-go-demo ./cmd/demo

FROM alpine:3.24

RUN apk upgrade --no-cache \
    && addgroup -g 10001 -S otlp \
    && adduser -u 10001 -S -G otlp -H -D otlp \
    && mkdir -p /otlp/export \
    && chown 10001:10001 /otlp/export \
    && chmod 0770 /otlp/export

COPY --from=builder /out/otlp-mmap-go-demo /usr/local/bin/otlp-mmap-go-demo

USER 10001:10001

ENTRYPOINT ["/usr/local/bin/otlp-mmap-go-demo"]
