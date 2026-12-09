# Using OTLP-MMAP with Java

The Java SDK implements the standard OpenTelemetry API (`Tracer`, `Meter`, and `LogsBridge`) on top of Java 22+ native memory access, with no protobuf or gRPC dependencies required in your application.

## Requirements

- **Java 22 or newer** (tested on Java 25)
- Enable native access on the JVM command line so the SDK can notify the local collector efficiently:
  ```bash
  java --enable-native-access=ALL-UNNAMED -jar your-service.jar
  ```

## Add the Dependency

Add the GitHub-hosted Maven repository and dependency to your project's `pom.xml` (no authentication required):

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

Create a single `MmapOpenTelemetry` instance at startup and close it on shutdown:

```java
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
import com.github.jsuereth.otlp.mmap.otel.MmapOpenTelemetry;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;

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

// Use standard OpenTelemetry Tracer, Meter, and Logger APIs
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

## Notes for Java Services

- **Virtual Threads**: The SDK automatically handles both platform threads and Java Virtual Threads without pinning carrier threads.
- **Reuse `Attributes` and `AttributeKey`**: Defining `AttributeKey` constants and reusing common `Attributes` sets (like HTTP method + route) avoids repeated allocation and gives the best throughput.
- **Full example**: See [`sdk/java/src/main/java/com/github/jsuereth/otlp/mmap/demo/MmapDemoApp.java`](../../sdk/java/src/main/java/com/github/jsuereth/otlp/mmap/demo/MmapDemoApp.java).
