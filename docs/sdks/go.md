# Using OTLP-MMAP with Go

The Go SDK is pure Go (`CGO_ENABLED=0` friendly) and implements the standard `go.opentelemetry.io/otel` `TracerProvider`, `MeterProvider`, and `LoggerProvider` interfaces without pulling in `google.golang.org/grpc` or protobuf libraries.

## Requirements

- **Go 1.26 or newer**
- Linux (or Unix with `mmap` support)

## Add the Module

Fetch the module directly from GitHub:

```bash
go get github.com/jsuereth/otlp-mmap/sdk/go@main
```

*(Once version tags such as `sdk/go/v0.2.0` are cut, pin directly with `go get github.com/jsuereth/otlp-mmap/sdk/go@v0.2.0`.)*

## Initialize and Instrument Your Service

Create one `Provider` at startup, register it with the global OpenTelemetry API (or pass it to your handlers), and shut it down cleanly when your service exits:

```go
package main

import (
	"context"
	"log"
	"os"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
	mmapotel "github.com/jsuereth/otlp-mmap/sdk/go/otel"
)

func main() {
	mmapFile := os.Getenv("OTLP_MMAP_FILE")
	if mmapFile == "" {
		mmapFile = "/otlp/export/my-go-service.otlp"
	}

	// Pick a buffer preset: PresetEdge2MiB, PresetStandard8MiB,
	// PresetHighThroughput32MiB, or PresetExtreme128MiB
	cfg := mmap.DefaultConfig(mmap.PresetStandard8MiB)

	provider, err := mmapotel.NewProvider(
		mmapFile,
		mmapotel.WithConfig(cfg),
		mmapotel.WithResourceAttributes(
			attribute.String("service.name", "my-go-service"),
		),
	)
	if err != nil {
		log.Fatalf("failed to start otlp-mmap provider: %v", err)
	}
	defer func() {
		_ = provider.Shutdown(context.Background())
	}()

	// Optional: register globally so existing libraries pick it up automatically
	otel.SetTracerProvider(provider.TracerProvider())
	otel.SetMeterProvider(provider.MeterProvider())

	tracer := provider.TracerProvider().Tracer("my-go-service")
	meter := provider.MeterProvider().Meter("my-go-service")
	logger := provider.LoggerProvider().Logger("my-go-service")

	reqCounter, _ := meter.Int64Counter("http.server.requests")
	latHist, _ := meter.Float64Histogram("http.server.duration_ms", metric.WithUnit("ms"))

	metricAttrs := metric.WithAttributeSet(attribute.NewSet(
		attribute.String("http.method", "GET"),
		attribute.String("http.route", "/hello"),
	))

	ctx, span := tracer.Start(context.Background(), "GET /hello",
		trace.WithSpanKind(trace.SpanKindServer),
	)
	reqCounter.Add(ctx, 1, metricAttrs)
	latHist.Record(ctx, 0.8, metricAttrs)

	var rec otellog.Record
	rec.SetSeverity(otellog.SeverityInfo)
	rec.SetSeverityText("INFO")
	rec.SetBody(otellog.StringValue("Handled request"))
	logger.Emit(ctx, rec)

	span.SetStatus(codes.Ok, "")
	span.End()
}
```

## Notes for Go Services

- **Pre-build `attribute.NewSet(...)`**: For metrics on hot paths, passing `metric.WithAttributeSet(...)` with a pre-built set avoids repeated allocations.
- **Zero cgo**: Works seamlessly with `CGO_ENABLED=0` static binaries.
- **Full example**: See [`sdk/go/cmd/demo/main.go`](../../sdk/go/cmd/demo/main.go).
