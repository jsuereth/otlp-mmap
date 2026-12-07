# syntax=docker/dockerfile:1.7
# Multi-stage OTLP-MMAP v2 Python SDK + Demo container (build context: repo root `.`).
# Uses Rust 1.100.1 toolchain (from rust:1.100.1-alpine3.23) + Python 3.14 (python:3.14-alpine)
# + maturin to compile the native PyO3 extension cleanly for Python 3.14 on musl.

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

RUN addgroup -g 10001 -S otlp \
    && adduser -u 10001 -S -G otlp -H -D otlp \
    && mkdir -p /otlp/export /app/sdk/python \
    && chown 10001:10001 /otlp/export

COPY --from=builder /wheels/*.whl /tmp/wheels/
COPY sdk/python /app/sdk/python

RUN python -m pip install --no-cache-dir \
        opentelemetry-api \
        pytest \
        /tmp/wheels/*.whl \
    && python -m pip install --no-cache-dir --no-deps /app/sdk/python \
    && rm -rf /tmp/wheels

USER 10001:10001
WORKDIR /app

ENV OTLP_MMAP_FILE=/otlp/export/python.otlp \
    OTLP_MMAP_DEMO_SERVICE=demo-python \
    OTLP_MMAP_DEMO_SPANS=50 \
    OTLP_MMAP_DEMO_METRICS=100 \
    OTLP_MMAP_DEMO_LOGS=50 \
    OTLP_MMAP_DEMO_MODE=normal \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

ENTRYPOINT ["python", "/app/sdk/python/demo.py"]
