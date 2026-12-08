# syntax=docker/dockerfile:1.7
# Multi-stage build for pure Java 25 OTLP-MMAP v2 SDK Demo Producer
FROM maven:3.9-eclipse-temurin-25 AS builder

WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -ntp -DskipTests -Daether.connector.basic.threads=2 package

FROM eclipse-temurin:25-jre

RUN groupadd -g 10001 appuser && \
    useradd -u 10001 -g 10001 -M -s /sbin/nologin appuser && \
    mkdir -p /app/lib /otlp/export && \
    chown 10001:10001 /otlp/export && \
    chmod 0770 /otlp/export

WORKDIR /app
COPY --from=builder /build/target/otlp-mmap-sdk.jar /app/otlp-mmap-sdk.jar
COPY --from=builder /build/target/lib /app/lib

USER 10001:10001

ENTRYPOINT ["java", "-XX:-UsePerfData", "--enable-native-access=ALL-UNNAMED", "-cp", "/app/otlp-mmap-sdk.jar:/app/lib/*", "com.github.jsuereth.otlp.mmap.demo.MmapDemoApp"]
