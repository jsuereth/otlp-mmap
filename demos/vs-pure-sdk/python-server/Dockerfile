# syntax=docker/dockerfile:1.7
# Multi-stage Python 3.14 Flask + Waitress HTTP Benchmark Server supporting
# OTEL_MODE=pure (official OTel Python SDK + OTLP/gRPC) vs OTEL_MODE=mmap (OTLP-MMAP v2 PyO3 SDK).
# Build context: repo root `.`

FROM rust:1.100.1-alpine3.23 AS rust-toolchain

FROM python:3.14-alpine AS builder

RUN apk add --no-cache musl-dev gcc patchelf

COPY --from=rust-toolchain /usr/local/rustup /usr/local/rustup
COPY --from=rust-toolchain /usr/local/cargo /usr/local/cargo
ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PATH="/usr/local/cargo/bin:${PATH}"

RUN python -m pip install --no-cache-dir --upgrade pip maturin

WORKDIR /build
COPY rust/Cargo.toml rust/Cargo.lock ./rust/
COPY rust/crates ./rust/crates

RUN cd /build/rust/crates/otlp-mmap-pybindings \
    && maturin build --release --locked --out /wheels

FROM python:3.14-alpine

RUN addgroup -g 10001 -S appuser \
    && adduser -u 10001 -S -G appuser -H -D appuser \
    && mkdir -p /otlp/export /app/sdk/python \
    && chown -R 10001:10001 /otlp/export /app

COPY --from=builder /wheels/*.whl /tmp/wheels/
COPY sdk/python /app/sdk/python
COPY demos/vs-pure-sdk/python-server/app.py /app/app.py

RUN python -m pip install --no-cache-dir --only-binary=:all: \
        flask \
        waitress \
        opentelemetry-api \
        opentelemetry-sdk \
        opentelemetry-exporter-otlp-proto-grpc \
    && python -m pip install --no-cache-dir --no-deps /tmp/wheels/*.whl /app/sdk/python \
    && rm -rf /tmp/wheels

USER 10001:10001
WORKDIR /app
EXPOSE 8080

ENV OTEL_MODE=mmap \
    HTTP_PORT=8080 \
    HTTP_THREADS=8 \
    OTLP_MMAP_FILE=/otlp/export/python.otlp \
    OTLP_MMAP_PRESET=standard \
    OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

ENTRYPOINT ["python", "/app/app.py"]
