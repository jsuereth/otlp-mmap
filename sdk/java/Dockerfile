# syntax=docker/dockerfile:1.7
# Multi-stage build for the Java OTLP-MMAP SDK Demo Producer.
# Optionally accepts a pre-populated Maven repository via BuildKit named context:
#   docker build --build-context m2=$HOME/.m2/repository -f sdk/java/Dockerfile ./sdk/java
# When omitted, `m2` defaults to empty and Maven resolves dependencies normally.
FROM scratch AS m2

FROM maven:3.10-eclipse-temurin-25 AS builder

WORKDIR /build
COPY .mvn ./.mvn
COPY pom.xml .
COPY src ./src
RUN --mount=type=bind,from=m2,target=/tmp/m2-seed,ro \
    --mount=type=cache,target=/root/.m2/repository \
    set -eu; \
    if [ -n "$(ls -A /tmp/m2-seed 2>/dev/null)" ]; then \
      tar -C /tmp/m2-seed --exclude='_remote.repositories' --exclude='*.lastUpdated' -cf - . | \
        tar -C /root/.m2/repository -x --skip-old-files -f -; \
    fi; \
    find /root/.m2/repository \( -name '_remote.repositories' -o -name '*.lastUpdated' \) -delete; \
    mvn -o -DskipTests package || mvn -DskipTests package

FROM eclipse-temurin:25-jre-alpine

ARG OS_PATCH_EPOCH=0
RUN : "${OS_PATCH_EPOCH}" && \
    apk upgrade --no-cache && \
    addgroup -g 10001 -S appuser && \
    adduser -u 10001 -G appuser -S -H -D -s /sbin/nologin appuser && \
    mkdir -p /app/lib /otlp/export && \
    chown 10001:10001 /otlp/export && \
    chmod 0770 /otlp/export

WORKDIR /app
COPY --from=builder /build/target/otlp-mmap-sdk.jar /app/otlp-mmap-sdk.jar
COPY --from=builder /build/target/lib /app/lib

USER 10001:10001

ENTRYPOINT ["java", "-XX:-UsePerfData", "--enable-native-access=ALL-UNNAMED", "-cp", "/app/otlp-mmap-sdk.jar:/app/lib/*", "com.github.jsuereth.otlp.mmap.demo.MmapDemoApp"]
