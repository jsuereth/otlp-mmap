# syntax=docker/dockerfile:1.7
# Multi-stage Java 25 HTTP Benchmark Server supporting OTEL_MODE=pure vs OTEL_MODE=mmap.
# Build context: repo root `.`

FROM maven:3.9-eclipse-temurin-25 AS builder

WORKDIR /build

# 1. Install local OTLP-MMAP v2 Java SDK into builder Maven repository
COPY sdk/java/pom.xml /build/sdk/java/pom.xml
COPY sdk/java/src /build/sdk/java/src
RUN mvn -B -f /build/sdk/java/pom.xml -DskipTests install

# 2. Build benchmark HTTP server (includes both OTLP-MMAP v2 SDK and official OTel SDK)
COPY demos/vs-pure-sdk/java-server/pom.xml /build/server/pom.xml
RUN mvn -B -f /build/server/pom.xml dependency:go-offline
COPY demos/vs-pure-sdk/java-server/src /build/server/src
RUN mvn -B -f /build/server/pom.xml -DskipTests package

FROM eclipse-temurin:25-jre

RUN groupadd -g 10001 appuser && \
    useradd -u 10001 -g 10001 -M -s /sbin/nologin appuser && \
    mkdir -p /app/lib /otlp/export && \
    chown -R 10001:10001 /app /otlp

WORKDIR /app
COPY --from=builder --chown=10001:10001 /build/server/target/bench-java-server.jar /app/bench-java-server.jar
COPY --from=builder --chown=10001:10001 /build/server/target/lib /app/lib

USER 10001:10001
EXPOSE 8080

ENV OTEL_MODE=mmap \
    HTTP_PORT=8080 \
    HTTP_THREADS=16 \
    OTLP_MMAP_FILE=/otlp/export/java.otlp \
    OTLP_MMAP_PRESET=standard \
    OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317

ENTRYPOINT ["java", "-XX:-UsePerfData", "-Dsun.net.httpserver.nodelay=true", "--enable-native-access=ALL-UNNAMED", "-cp", "/app/bench-java-server.jar:/app/lib/*", "io.opentelemetry.mmap.bench.BenchmarkHttpServer"]
