
# The build image
FROM rust:1.100.1-alpine3.23@sha256:b9b9d6f45c5f82e9e4fa064028381e9fda9092f38dd880f90d5471355b4711ee AS build
RUN apk add musl-dev
WORKDIR /build

# list out directories to avoid pulling local cargo `target/`
COPY Cargo.toml /build/Cargo.toml
COPY Cargo.lock /build/Cargo.lock
COPY crates /build/crates

# Build weaver
RUN cargo build --release -p otlp-mmap-collector

# The runtime image
FROM alpine:3.24
LABEL maintainer="The OpenTelemetry Authors"
# TODO - Don't run as root...
# RUN addgroup otel \
#   && adduser \
#   --ingroup otel \
#   --disabled-password \
#   otel
WORKDIR /home/otel
COPY --from=build /build/target/release/otlp-mmap-collector /otel/otlp-mmap-collector
# USER otel
ENTRYPOINT ["/otel/otlp-mmap-collector"]