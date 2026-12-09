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

COPY sdk/python/requirements-build.txt /tmp/requirements-build.txt
RUN python -m pip install --no-cache-dir --require-hashes --no-deps -r /tmp/requirements-build.txt \
    && rm -f /tmp/requirements-build.txt

WORKDIR /build
COPY rust/Cargo.toml rust/Cargo.lock ./rust/
COPY rust/crates ./rust/crates
COPY sdk/python/pyproject.toml ./sdk/python/pyproject.toml
COPY sdk/python/src ./sdk/python/src

RUN cd /build/rust/crates/otlp-mmap-pybindings \
    && maturin build --release --locked --out /wheels \
    && python -m pip wheel --no-cache-dir --no-deps --no-build-isolation --wheel-dir /wheels /build/sdk/python

FROM python:3.14-alpine

RUN apk upgrade --no-cache \
    && addgroup -g 10001 -S appuser \
    && adduser -u 10001 -S -G appuser -H -D appuser \
    && mkdir -p /otlp/export /app \
    && chown 10001:10001 /otlp/export \
    && chmod 0770 /otlp/export

COPY --from=builder /wheels/*.whl /tmp/wheels/
COPY demos/vs-pure-sdk/python-server/requirements.txt /tmp/requirements.txt
COPY demos/vs-pure-sdk/python-server/app.py /app/app.py

RUN python -m pip install --no-cache-dir --only-binary=:all: --require-hashes --no-deps \
        -r /tmp/requirements.txt \
    && python -m pip install --no-cache-dir --no-deps /tmp/wheels/*.whl \
    && rm -rf /tmp/wheels /tmp/requirements.txt \
              /usr/local/lib/python3.14/site-packages/pip* \
              /usr/local/lib/python3.14/ensurepip \
              /usr/local/bin/pip*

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
