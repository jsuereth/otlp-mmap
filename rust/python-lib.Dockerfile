# --- Build Stage ---
FROM python:3.14-alpine AS builder

# Install required system dependencies for compilation and copy latest Rust toolchain
RUN apk add --no-cache build-base python3-dev libffi-dev openssl-dev
COPY --from=rust:1.100.1-alpine3.23@sha256:b9b9d6f45c5f82e9e4fa064028381e9fda9092f38dd880f90d5471355b4711ee /usr/local/cargo /usr/local/cargo
COPY --from=rust:1.100.1-alpine3.23@sha256:b9b9d6f45c5f82e9e4fa064028381e9fda9092f38dd880f90d5471355b4711ee /usr/local/rustup /usr/local/rustup
ENV RUSTUP_HOME=/usr/local/rustup PATH="/usr/local/cargo/bin:${PATH}"

# Install build tools
RUN pip install maturin hatchling editables patchelf

# Set the working directory
WORKDIR /build

# list out directories to avoid pulling local cargo `target/`
COPY Cargo.toml /build/Cargo.toml
COPY Cargo.lock /build/Cargo.lock
COPY crates /build/crates

# Build with maturin - 
WORKDIR /build/crates/otlp-mmap-pybindings
RUN maturin build --release --out /wheels

# TODO - Python tests.

# Create layer of python alpine with our module installed.
FROM python:3.14-alpine
WORKDIR /app
# Copy wheels from builder
COPY --from=builder /wheels /wheels
# Install all wheels
# This will install internal, sdk, server and pull in runtime dependencies (Flask, OTel, etc.) from PyPI
RUN pip install /wheels/*.whl
# Clean up wheels
RUN rm -rf /wheels

# TODO - do we need anything else for this image?