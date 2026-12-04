# --- Test/Development Stage ---
FROM python:3.14-alpine@sha256:016508ba505da24f7139765bc4bb669df4e88eb2f12eeadd571bf2f88d7533df

# Install required system dependencies for compilation and copy latest Rust toolchain
RUN apk add --no-cache build-base python3-dev libffi-dev openssl-dev
COPY --from=rust:1.100.1-alpine3.23@sha256:b9b9d6f45c5f82e9e4fa064028381e9fda9092f38dd880f90d5471355b4711ee /usr/local/cargo /usr/local/cargo
COPY --from=rust:1.100.1-alpine3.23@sha256:b9b9d6f45c5f82e9e4fa064028381e9fda9092f38dd880f90d5471355b4711ee /usr/local/rustup /usr/local/rustup
ENV RUSTUP_HOME=/usr/local/rustup PATH="/usr/local/cargo/bin:${PATH}"

# Install build tools and dependencies
RUN pip install --no-cache-dir maturin patchelf pytest pytest-benchmark requests flask opentelemetry-api opentelemetry-sdk hatchling

# Create non-root user for security
RUN addgroup -g 10001 appuser && \
    adduser -D -u 10001 -G appuser appuser

WORKDIR /app
RUN chown appuser:appuser /app

# Switch to non-root user for building and running
USER appuser

# 1. Build Rust Bindings FIRST
COPY --chown=appuser:appuser rust/Cargo.toml rust/Cargo.lock /app/rust/
COPY --chown=appuser:appuser rust/crates /app/rust/crates/
WORKDIR /app/rust/crates/otlp-mmap-pybindings
RUN maturin build --release --out /tmp/wheels
RUN pip install --user /tmp/wheels/otlp_mmap_pybindings*.whl

# 2. Setup Python environment
WORKDIR /app/python
COPY --chown=appuser:appuser python/otlp-mmap-sdk /app/python/otlp-mmap-sdk/
COPY --chown=appuser:appuser python/otlp-mmap-example-server /app/python/otlp-mmap-example-server/
COPY --chown=appuser:appuser python/tests /app/python/tests/
COPY --chown=appuser:appuser python/pyproject.toml python/README.md /app/python/

# Install SDK and Example Server
RUN pip install --user -e ./otlp-mmap-sdk -e ./otlp-mmap-example-server

# Default to running tests
CMD ["python", "-m", "pytest"]
