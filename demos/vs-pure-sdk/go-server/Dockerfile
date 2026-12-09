# syntax=docker/dockerfile:1.7
# Multi-stage Go HTTP Benchmark Server supporting OTEL_MODE=pure vs OTEL_MODE=mmap.
# Build context: repo root `.`

FROM golang:1.26-alpine AS builder

WORKDIR /src

# Copy local OTLP-MMAP v2 Go SDK and server module files matching go.mod replace path
COPY sdk/go /src/sdk/go
COPY demos/vs-pure-sdk/go-server/go.mod demos/vs-pure-sdk/go-server/go.sum /src/demos/vs-pure-sdk/go-server/

WORKDIR /src/demos/vs-pure-sdk/go-server
COPY demos/vs-pure-sdk/go-server/main.go ./
RUN go mod download \
    && CGO_ENABLED=0 GOOS=linux go build -mod=readonly -trimpath -ldflags="-s -w" -o /out/bench-go-server .

FROM alpine:3.24

RUN apk upgrade --no-cache \
    && addgroup -g 10001 -S appuser \
    && adduser -u 10001 -S -G appuser -H -D appuser \
    && mkdir -p /otlp/export \
    && chown 10001:10001 /otlp/export \
    && chmod 0770 /otlp/export

COPY --from=builder /out/bench-go-server /usr/local/bin/bench-go-server

USER 10001:10001
EXPOSE 8080

ENV OTEL_MODE=mmap \
    HTTP_PORT=8080 \
    OTLP_MMAP_FILE=/otlp/export/go.otlp \
    OTLP_MMAP_PRESET=standard \
    OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317

ENTRYPOINT ["/usr/local/bin/bench-go-server"]
