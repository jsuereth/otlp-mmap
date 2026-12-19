# Using OTLP-MMAP with Java

The Java SDK implements the standard OpenTelemetry API (`Tracer`, `Meter`, and `LogsBridge`) and writes telemetry to a local shared-memory file instead of exporting over the network. Your service avoids protobuf and gRPC dependencies, keeps telemetry across application crashes, and buffers traffic during collector restarts.

## Requirements

- Java 25 (the released `0.2.0` JAR targets `--release 25`; Java 22+ is supported when building from source)
- Linux (or Unix with `mmap` support)
- Pass `--enable-native-access=ALL-UNNAMED` on the JVM command line so the SDK can map shared memory and notify the local collector:
  ```bash
  java --enable-native-access=ALL-UNNAMED -jar your-service.jar
  ```

## Add the Dependency

Add the GitHub-hosted Maven repository and dependency to your `pom.xml` (no authentication required):

```xml
<repositories>
  <repository>
    <id>jsuereth-otlp-mmap</id>
    <url>https://jsuereth.github.io/otlp-mmap/maven</url>
  </repository>
</repositories>

<dependencies>
  <dependency>
    <groupId>com.github.jsuereth</groupId>
    <artifactId>otlp-mmap-sdk</artifactId>
    <version>0.2.0</version>
  </dependency>
</dependencies>
```

<details>
<summary>Building from source instead</summary>

```bash
git clone https://github.com/jsuereth/otlp-mmap.git
cd otlp-mmap/sdk/java && mvn -B install -DskipTests
```

</details>

## Initialize and Instrument Your Service

Create one `MmapOpenTelemetry` instance at startup and close it on shutdown:

```java
import com.github.jsuereth.otlp.mmap.otel.MmapOpenTelemetry;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;

import java.nio.file.Path;

Path mmapFile = Path.of(
    System.getenv().getOrDefault("OTLP_MMAP_FILE", "/otlp/export/my-java-service.otlp")
);

MmapOpenTelemetry otel = MmapOpenTelemetry.builder(mmapFile)
    .serviceName("my-java-service")
    .config(MmapConfig.standard8MiB()) // or edge2MiB(), highThroughput32MiB(), extreme128MiB()
    .build();

Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    otel.flush();
    otel.close();
}));

// Use standard OpenTelemetry Tracer, Meter, and LogsBridge APIs
Tracer tracer = otel.getTracer("my-java-service", "1.0.0");
Meter meter = otel.getMeter("my-java-service");
var logger = otel.getLogsBridge().get("my-java-service");

LongCounter requests = meter.counterBuilder("http.server.requests").build();
DoubleHistogram duration = meter.histogramBuilder("http.server.duration_ms")
    .setUnit("ms")
    .build();

Attributes routeAttrs = Attributes.of(
    AttributeKey.stringKey("http.method"), "GET",
    AttributeKey.stringKey("http.route"), "/hello"
);

Span span = tracer.spanBuilder("GET /hello").startSpan();
try (Scope ignored = span.makeCurrent()) {
    requests.add(1, routeAttrs);
    duration.record(1.4, routeAttrs);

    logger.logRecordBuilder()
        .setSeverity(Severity.INFO)
        .setBody("Handled request")
        .emit();

    span.setStatus(StatusCode.OK);
} finally {
    span.end();
}
```

## JVM Runtime Metrics

Because `MmapOpenTelemetry` implements the standard OpenTelemetry `OpenTelemetry` API, you can attach the official OpenTelemetry Java runtime telemetry library (`io.opentelemetry.instrumentation:opentelemetry-runtime-telemetry` — see [`demos/vs-pure-sdk/java-server/pom.xml`](../../demos/vs-pure-sdk/java-server/pom.xml) for a working dependency setup) directly:

```java
import io.opentelemetry.instrumentation.runtimetelemetry.RuntimeTelemetry;

RuntimeTelemetry runtimeTelemetry = RuntimeTelemetry.create(otel);

// Close runtime telemetry before closing MmapOpenTelemetry on shutdown:
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    runtimeTelemetry.close();
    otel.flush();
    otel.close();
}));
```

Use `.asyncMetricIntervalMs(...)` on `MmapOpenTelemetry.Builder` to adjust how often asynchronous runtime callbacks are collected (default `1000` ms).

## Notes

- **Virtual Threads**: Works with both platform threads and Java Virtual Threads without pinning carrier threads.
- **Reuse `Attributes` and `AttributeKey`**: Define `AttributeKey` constants and reuse common `Attributes` sets (such as HTTP method and route) to avoid repeated allocations on busy paths.
- See [Configuration & Tuning](../configuration-and-tuning.md) and [Tuning & Load-Shedding](../tuning-and-load-shedding.md) for buffer preset sizing, overflow policies, and shutdown details.
- Full example: [`sdk/java/src/main/java/com/github/jsuereth/otlp/mmap/demo/MmapDemoApp.java`](../../sdk/java/src/main/java/com/github/jsuereth/otlp/mmap/demo/MmapDemoApp.java).
