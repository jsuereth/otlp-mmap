# Using OTLP-MMAP with Go

The Go SDK implements the standard `go.opentelemetry.io/otel` `TracerProvider`, `MeterProvider`, and `LoggerProvider` interfaces and writes telemetry to a local shared-memory file. It is pure Go with no `cgo`, protobuf, or gRPC dependencies, keeps telemetry across application crashes, and buffers traffic during collector restarts.

## Requirements

- Go 1.26 or newer
- Linux (or Unix with `mmap` support)

## Add the Module

Fetch the released module from GitHub:

```bash
go get github.com/jsuereth/otlp-mmap/sdk/go@v0.2.0
```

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

	// Presets: PresetEdge2MiB, PresetStandard8MiB, PresetHigh32MiB, or PresetExtreme128MiB
	provider, err := mmapotel.NewProvider(
		mmapFile,
		mmapotel.WithPreset(mmap.PresetStandard8MiB),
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

	// Optional: register globally so existing instrumentation picks it up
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
	rec.SetBody(attribute.StringValue("Handled request"))
	logger.Emit(ctx, rec)

	span.SetStatus(codes.Ok, "")
	span.End()
}
```

## Notes

- **Pre-build `attribute.NewSet(...)`**: Passing a reused `metric.WithAttributeSet(...)` option avoids repeated allocations on busy metric paths.
- **Static binaries**: Pure Go with no `cgo`, so `CGO_ENABLED=0` builds work out of the box.
- See [Configuration & Tuning](../configuration-and-tuning.md) and [Tuning & Load-Shedding](../tuning-and-load-shedding.md) for buffer preset sizing, overflow policies, and shutdown details.
- Full example: [`sdk/go/cmd/demo/main.go`](../../sdk/go/cmd/demo/main.go).
