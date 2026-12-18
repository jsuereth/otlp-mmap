# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
# Multi-stage Go HTTP Benchmark Server supporting OTEL_MODE=pure vs OTEL_MODE=mmap.
# Build context: repo root `.`

FROM golang:1.26.12-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe AS builder

WORKDIR /src

# Copy local OTLP-MMAP v2 Go SDK and server module files matching go.mod replace path
COPY sdk/go /src/sdk/go
COPY demos/vs-pure-sdk/go-server/go.mod demos/vs-pure-sdk/go-server/go.sum /src/demos/vs-pure-sdk/go-server/

WORKDIR /src/demos/vs-pure-sdk/go-server
COPY demos/vs-pure-sdk/go-server/main.go ./
RUN go mod download \
    && CGO_ENABLED=0 GOOS=linux go build -mod=readonly -trimpath -ldflags="-s -w" -o /out/bench-go-server .

FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

ARG OS_PATCH_EPOCH=0
RUN : "${OS_PATCH_EPOCH}" \
    && apk upgrade --no-cache \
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
