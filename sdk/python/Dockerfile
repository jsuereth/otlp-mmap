# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
# Multi-stage OTLP-MMAP v2 Python SDK + Demo container (build context: repo root `.`).
# Uses Rust 1.100.1 toolchain (from rust:1.100.1-alpine3.24) + Python 3.14 (python:3.14-alpine)
# + maturin to compile the native PyO3 extension cleanly for Python 3.14 on musl.

FROM rust:1.100.1-alpine3.24@sha256:32e43b6a08f287871bc66c9ef95d5e0f6cb5e0db05a6aad97f35c3fea831a0e7 AS rust-toolchain

FROM python:3.14-alpine@sha256:9d944bbbe74e157fd2489f44c5217fdf29c5edde90a11f1a99626570ae0ce193 AS builder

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
COPY sdk/python/README.md ./sdk/python/README.md
COPY sdk/python/src ./sdk/python/src

WORKDIR /build/rust/crates/otlp-mmap-pybindings
RUN maturin build --release --locked --out /wheels \
    && python -m pip wheel --no-cache-dir --no-deps --no-build-isolation --wheel-dir /wheels /build/sdk/python

FROM python:3.14-alpine@sha256:9d944bbbe74e157fd2489f44c5217fdf29c5edde90a11f1a99626570ae0ce193 AS runtime-base

ARG OS_PATCH_EPOCH=0
RUN : "${OS_PATCH_EPOCH}" \
    && apk upgrade --no-cache \
    && addgroup -g 10001 -S otlp \
    && adduser -u 10001 -S -G otlp -H -D otlp \
    && mkdir -p /otlp/export /app/sdk/python \
    && chown 10001:10001 /otlp/export \
    && chmod 0770 /otlp/export

COPY --from=builder /wheels/*.whl /tmp/wheels/
COPY sdk/python/requirements.txt /tmp/requirements.txt
COPY sdk/python/demo.py /app/sdk/python/demo.py

RUN python -m pip install --no-cache-dir --require-hashes --no-deps -r /tmp/requirements.txt \
    && python -m pip install --no-cache-dir --no-deps /tmp/wheels/*.whl \
    && rm -rf /tmp/wheels /tmp/requirements.txt

FROM runtime-base AS test

COPY sdk/python/requirements-test.txt /tmp/requirements-test.txt
COPY sdk/python/pyproject.toml /app/sdk/python/pyproject.toml
COPY sdk/python/tests /app/sdk/python/tests

RUN python -m pip install --no-cache-dir --require-hashes --no-deps -r /tmp/requirements-test.txt \
    && rm -f /tmp/requirements-test.txt

USER 10001:10001
WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

ENTRYPOINT ["python", "-m", "pytest", "-v", "/app/sdk/python/tests"]

FROM runtime-base AS runtime

RUN rm -rf /usr/local/lib/python3.14/site-packages/pip* \
           /usr/local/lib/python3.14/ensurepip \
           /usr/local/bin/pip*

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
