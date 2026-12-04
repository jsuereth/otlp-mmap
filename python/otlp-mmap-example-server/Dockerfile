# --- Build Stage ---
FROM python:3.14-alpine@sha256:016508ba505da24f7139765bc4bb669df4e88eb2f12eeadd571bf2f88d7533df AS builder

# Install build tools and copy latest Rust toolchain
RUN apk add --no-cache build-base python3-dev libffi-dev openssl-dev
COPY --from=rust:1.100.1-alpine3.23@sha256:b9b9d6f45c5f82e9e4fa064028381e9fda9092f38dd880f90d5471355b4711ee /usr/local/cargo /usr/local/cargo
COPY --from=rust:1.100.1-alpine3.23@sha256:b9b9d6f45c5f82e9e4fa064028381e9fda9092f38dd880f90d5471355b4711ee /usr/local/rustup /usr/local/rustup
ENV RUSTUP_HOME=/usr/local/rustup PATH="/usr/local/cargo/bin:${PATH}"
RUN pip install maturin hatchling patchelf pytest requests flask opentelemetry-api opentelemetry-sdk opentelemetry-instrumentation-flask opentelemetry-exporter-otlp

WORKDIR /build

# 1. Build Rust Bindings FIRST in its own layer
COPY rust/Cargo.toml rust/Cargo.lock /build/rust/
COPY rust/crates /build/rust/crates/
WORKDIR /build/rust/crates/otlp-mmap-pybindings
RUN maturin build --release --out /wheels

# 2. Build Python SDK
# Install the built internal wheel so SDK can be tested if needed
RUN pip install /wheels/otlp_mmap_pybindings*.whl

WORKDIR /build/python
COPY python/otlp-mmap-sdk /build/python/otlp-mmap-sdk/
RUN pip wheel --no-deps --wheel-dir /wheels ./otlp-mmap-sdk

# 3. Build Example Server
COPY python/otlp-mmap-example-server /build/python/otlp-mmap-example-server/
RUN pip wheel --no-deps --wheel-dir /wheels ./otlp-mmap-example-server

# --- Testing Stage ---
WORKDIR /build/tests
COPY python/tests /build/tests/
RUN pip install /wheels/otlp_mmap_sdk*.whl /wheels/otlp_mmap_example_server*.whl
RUN python -m pytest

# --- Runner Stage ---
FROM python:3.14-alpine@sha256:016508ba505da24f7139765bc4bb669df4e88eb2f12eeadd571bf2f88d7533df

# Copy wheels from builder to temporary location
COPY --from=builder /wheels /tmp/wheels

# Create non-root user for security
RUN addgroup -g 10001 appuser && \
    adduser -D -u 10001 -G appuser appuser && \
    chown -R appuser:appuser /tmp/wheels

WORKDIR /app
RUN chown appuser:appuser /app

# Switch to non-root user
USER appuser

# Install all wheels and clean up
# This will install internal, sdk, server and pull in runtime dependencies from PyPI
RUN pip install --user /tmp/wheels/*.whl && rm -rf /tmp/wheels

# Default Env Vars
ENV HTTP_ENDPOINT_PORT=5000
EXPOSE 5000

# Entrypoint - run the example server module
CMD ["python", "-m", "otlp_mmap_example_server.app"]
