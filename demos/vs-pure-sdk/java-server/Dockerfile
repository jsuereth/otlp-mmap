# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
# Multi-stage Java HTTP Benchmark Server supporting OTEL_MODE=pure vs OTEL_MODE=mmap.
# Build context: repo root `.`
# Optionally accepts a pre-populated Maven repository via BuildKit named context:
#   docker build --build-context m2=$HOME/.m2/repository -f demos/vs-pure-sdk/java-server/Dockerfile .
FROM scratch AS m2

FROM maven:3.10-eclipse-temurin-25@sha256:76d19431f9ac48f100fc7b0ba10590c643816dfbe302edc8edeca954c4772cbd AS builder

WORKDIR /build

# Copy both local SDK and benchmark server sources, then install + package in a
# single RUN so BuildKit layer caching never separates the ephemeral
# --mount=type=cache `mvn install` output from `mvn package`.
COPY sdk/java/.mvn /build/sdk/java/.mvn
COPY sdk/java/pom.xml /build/sdk/java/pom.xml
COPY sdk/java/src /build/sdk/java/src
COPY demos/vs-pure-sdk/java-server/.mvn /build/server/.mvn
COPY demos/vs-pure-sdk/java-server/pom.xml /build/server/pom.xml
COPY demos/vs-pure-sdk/java-server/src /build/server/src
RUN --mount=type=bind,from=m2,target=/tmp/m2-seed,ro \
    --mount=type=cache,target=/root/.m2/repository \
    set -eu; \
    if [ -n "$(ls -A /tmp/m2-seed 2>/dev/null)" ]; then \
      tar -C /tmp/m2-seed --exclude='_remote.repositories' --exclude='*.lastUpdated' -cf - . | \
        tar -C /root/.m2/repository -x --skip-old-files -f -; \
    fi; \
    find /root/.m2/repository \( -name '_remote.repositories' -o -name '*.lastUpdated' \) -delete; \
    (cd /build/sdk/java && (mvn -o -DskipTests install || mvn -DskipTests install)); \
    (cd /build/server && (mvn -o -DskipTests package || mvn -DskipTests package))

FROM eclipse-temurin:25-jre-alpine@sha256:69c2a26e9894016e274c880fa542956d005b3755f84db765145185e87405bd89

ARG OS_PATCH_EPOCH=0
RUN : "${OS_PATCH_EPOCH}" && \
    apk upgrade --no-cache && \
    addgroup -g 10001 -S appuser && \
    adduser -u 10001 -G appuser -S -H -D -s /sbin/nologin appuser && \
    mkdir -p /app/lib /otlp/export && \
    chown 10001:10001 /otlp/export && \
    chmod 0770 /otlp/export

WORKDIR /app
COPY --from=builder /build/server/target/bench-java-server.jar /app/bench-java-server.jar
COPY --from=builder /build/server/target/lib /app/lib

USER 10001:10001
EXPOSE 8080

ENV OTEL_MODE=mmap \
    HTTP_PORT=8080 \
    HTTP_THREADS=16 \
    OTLP_MMAP_FILE=/otlp/export/java.otlp \
    OTLP_MMAP_PRESET=standard \
    OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317

ENTRYPOINT ["java", "-XX:-UsePerfData", "-Dsun.net.httpserver.nodelay=true", "--enable-native-access=ALL-UNNAMED", "-cp", "/app/bench-java-server.jar:/app/lib/*", "com.github.jsuereth.otlp.mmap.bench.BenchmarkHttpServer"]
