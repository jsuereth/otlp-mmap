// Go net/http benchmark server for head-to-head comparison of:
//   - OTEL_MODE=pure : Official OpenTelemetry Go SDK (OTLP/gRPC batching)
//   - OTEL_MODE=mmap : OTLP-MMAP v2 Pure Go SDK + out-of-band collector sidecar
//
// Endpoints (identical telemetry emitted in both modes):
//   - GET /health         : uninstrumented readiness probe
//   - GET /hello          : lightweight greeting (Span + Counter + Histogram + Log)
//   - GET /fib?n=15       : recursive Fibonacci (Span + Counter + Histogram + Log)
//   - GET /fib/<n>        : path-param alias for /fib?n=<n>
//   - GET/POST /flush     : triggers SDK ForceFlush for clean benchmark verification
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
	mmapotel "github.com/jsuereth/otlp-mmap/sdk/go/otel"
)

type otelHandle struct {
	tracerProvider trace.TracerProvider
	meterProvider  metric.MeterProvider
	loggerProvider log.LoggerProvider
	flush          func(context.Context) error
	shutdown       func(context.Context) error
}

func initPureOtel(
	ctx context.Context,
	serviceName string,
	instanceID string,
	endpoint string,
	bspDelayMs int,
	metricIntervalMs int,
	blrpDelayMs int,
) (*otelHandle, error) {
	res := resource.NewSchemaless(
		attribute.String("service.name", serviceName),
		attribute.String("service.instance.id", instanceID),
	)

	spanExp, err := otlptracegrpc.New(ctx,
		otlptracegrpc.WithEndpointURL(endpoint),
		otlptracegrpc.WithInsecure(),
	)
	if err != nil {
		return nil, fmt.Errorf("create span exporter: %w", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithBatcher(spanExp,
			sdktrace.WithBatchTimeout(time.Duration(bspDelayMs)*time.Millisecond),
			sdktrace.WithMaxQueueSize(8192),
			sdktrace.WithMaxExportBatchSize(512),
		),
	)

	metricExp, err := otlpmetricgrpc.New(ctx,
		otlpmetricgrpc.WithEndpointURL(endpoint),
		otlpmetricgrpc.WithInsecure(),
	)
	if err != nil {
		_ = tp.Shutdown(ctx)
		return nil, fmt.Errorf("create metric exporter: %w", err)
	}
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(
			metricExp,
			sdkmetric.WithInterval(time.Duration(metricIntervalMs)*time.Millisecond),
		)),
	)

	logExp, err := otlploggrpc.New(ctx,
		otlploggrpc.WithEndpointURL(endpoint),
		otlploggrpc.WithInsecure(),
	)
	if err != nil {
		_ = mp.Shutdown(ctx)
		_ = tp.Shutdown(ctx)
		return nil, fmt.Errorf("create log exporter: %w", err)
	}
	lp := sdklog.NewLoggerProvider(
		sdklog.WithResource(res),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(
			logExp,
			sdklog.WithExportInterval(time.Duration(blrpDelayMs)*time.Millisecond),
			sdklog.WithMaxQueueSize(8192),
			sdklog.WithExportMaxBatchSize(512),
		)),
	)

	flush := func(fctx context.Context) error {
		fctx, cancel := context.WithTimeout(fctx, 5*time.Second)
		defer cancel()
		return errors.Join(
			tp.ForceFlush(fctx),
			mp.ForceFlush(fctx),
			lp.ForceFlush(fctx),
		)
	}
	shutdown := func(sctx context.Context) error {
		sctx, cancel := context.WithTimeout(sctx, 5*time.Second)
		defer cancel()
		_ = flush(sctx)
		return errors.Join(
			tp.Shutdown(sctx),
			mp.Shutdown(sctx),
			lp.Shutdown(sctx),
		)
	}

	return &otelHandle{
		tracerProvider: tp,
		meterProvider:  mp,
		loggerProvider: lp,
		flush:          flush,
		shutdown:       shutdown,
	}, nil
}

func parsePreset(raw string) mmap.SizingPreset {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "edge", "2m":
		return mmap.PresetEdge2MiB
	case "high", "high_throughput", "32m":
		return mmap.PresetHigh32MiB
	case "extreme", "128m":
		return mmap.PresetExtreme128MiB
	default:
		return mmap.PresetStandard8MiB
	}
}

func initMmapOtel(serviceName, instanceID, mmapFile, presetStr string) (*otelHandle, error) {
	preset := parsePreset(presetStr)
	provider, err := mmapotel.NewProvider(
		mmapFile,
		mmapotel.WithPreset(preset),
		mmapotel.WithResourceAttributes(
			attribute.String("service.name", serviceName),
			attribute.String("service.instance.id", instanceID),
		),
		mmapotel.WithObservableInterval(0),
	)
	if err != nil {
		return nil, fmt.Errorf("init mmap provider (%s): %w", mmapFile, err)
	}

	return &otelHandle{
		tracerProvider: provider.TracerProvider(),
		meterProvider:  provider.MeterProvider(),
		loggerProvider: provider.LoggerProvider(),
		flush: func(_ context.Context) error {
			return provider.Flush()
		},
		shutdown: func(ctx context.Context) error {
			_ = provider.Flush()
			return provider.Shutdown(ctx)
		},
	}, nil
}

func fib(n int) int64 {
	if n <= 1 {
		return int64(n)
	}
	return fib(n-1) + fib(n-2)
}

func parseFibN(r *http.Request) int {
	n := 15
	if raw := r.URL.Query().Get("n"); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil {
			n = parsed
		}
	} else if strings.HasPrefix(r.URL.Path, "/fib/") && len(r.URL.Path) > 5 {
		if parsed, err := strconv.Atoi(r.URL.Path[5:]); err == nil {
			n = parsed
		}
	}
	if n < 0 {
		return 0
	}
	if n > 30 {
		return 30
	}
	return n
}

func envStr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func main() {
	mode := strings.ToLower(envStr("OTEL_MODE", "mmap"))
	port := envInt("HTTP_PORT", 8080)
	serviceName := envStr("OTEL_SERVICE_NAME", "bench-go-"+mode)
	instanceID := envStr("HOSTNAME", "go-"+mode)

	ctx := context.Background()
	var handle *otelHandle
	var err error

	switch mode {
	case "pure":
		endpoint := envStr("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")
		bspDelayMs := envInt("OTEL_BSP_SCHEDULE_DELAY_MS", 1000)
		metricIntervalMs := envInt("OTEL_METRIC_EXPORT_INTERVAL_MS", 1000)
		blrpDelayMs := envInt("OTEL_BLRP_SCHEDULE_DELAY_MS", 1000)
		fmt.Printf("Starting Go Benchmark Server: mode=pure endpoint=%s port=%d service=%s\n",
			endpoint, port, serviceName)
		handle, err = initPureOtel(ctx, serviceName, instanceID, endpoint, bspDelayMs, metricIntervalMs, blrpDelayMs)
	case "mmap":
		mmapFile := envStr("OTLP_MMAP_FILE", "/otlp/export/go.otlp")
		preset := envStr("OTLP_MMAP_PRESET", "standard")
		fmt.Printf("Starting Go Benchmark Server: mode=mmap file=%s preset=%s port=%d service=%s\n",
			mmapFile, preset, port, serviceName)
		handle, err = initMmapOtel(serviceName, instanceID, mmapFile, preset)
	default:
		fmt.Fprintf(os.Stderr, "Unsupported OTEL_MODE=%q (expected 'pure' or 'mmap')\n", mode)
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to initialize OTel (%s): %v\n", mode, err)
		os.Exit(1)
	}

	tracer := handle.tracerProvider.Tracer("bench.http.server", trace.WithInstrumentationVersion("0.2.0"))
	meter := handle.meterProvider.Meter("bench.http.server", metric.WithInstrumentationVersion("0.2.0"))
	otelLogger := handle.loggerProvider.Logger("bench.http.server", log.WithInstrumentationVersion("0.2.0"))

	requestsCounter, err := meter.Int64Counter(
		"http.server.requests",
		metric.WithUnit("{request}"),
		metric.WithDescription("Total HTTP requests handled"),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "create counter: %v\n", err)
		os.Exit(1)
	}
	durationHistogram, err := meter.Float64Histogram(
		"http.server.duration_ms",
		metric.WithUnit("ms"),
		metric.WithDescription("HTTP request handling duration in milliseconds"),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "create histogram: %v\n", err)
		os.Exit(1)
	}

	helloMetricOpt := metric.WithAttributeSet(attribute.NewSet(
		attribute.String("http.request.method", "GET"),
		attribute.String("http.route", "/hello"),
		attribute.Int64("http.response.status_code", 200),
	))
	fibMetricOpt := metric.WithAttributeSet(attribute.NewSet(
		attribute.String("http.request.method", "GET"),
		attribute.String("http.route", "/fib"),
		attribute.Int64("http.response.status_code", 200),
	))

	helloSpanAttrs := []attribute.KeyValue{
		attribute.String("http.request.method", "GET"),
		attribute.String("http.route", "/hello"),
		attribute.Int64("http.response.status_code", 200),
	}
	helloLogAttrs := []attribute.KeyValue{
		attribute.String("http.route", "/hello"),
		attribute.Int64("http.response.status_code", 200),
	}

	okBytes := []byte("ok\n")
	helloBytes := []byte("Hello, World!\n")
	flushedBytes := []byte("flushed\n")

	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(okBytes)
	})

	mux.HandleFunc("/flush", func(w http.ResponseWriter, r *http.Request) {
		_ = handle.flush(r.Context())
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(flushedBytes)
	})

	mux.HandleFunc("/hello", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		spanCtx, span := tracer.Start(
			r.Context(),
			"GET /hello",
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(helloSpanAttrs...),
		)
		span.AddEvent("request.handled")
		span.SetStatus(codes.Ok, "")

		var rec log.Record
		now := time.Now()
		rec.SetTimestamp(now)
		rec.SetObservedTimestamp(now)
		rec.SetSeverity(log.SeverityInfo)
		rec.SetSeverityText("INFO")
		rec.SetEventName("http.request.completed")
		rec.SetBody(attribute.StringValue("handled GET /hello"))
		rec.AddAttributes(helloLogAttrs...)
		otelLogger.Emit(spanCtx, rec)

		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(helloBytes)

		span.End()
		elapsedMs := float64(time.Since(start).Nanoseconds()) / 1e6
		requestsCounter.Add(spanCtx, 1, helloMetricOpt)
		durationHistogram.Record(spanCtx, elapsedMs, helloMetricOpt)
	})

	handleFib := func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		n := parseFibN(r)
		spanCtx, span := tracer.Start(
			r.Context(),
			"GET /fib",
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("http.request.method", "GET"),
				attribute.String("http.route", "/fib"),
				attribute.Int64("http.response.status_code", 200),
				attribute.Int64("fib.n", int64(n)),
			),
		)

		result := fib(n)
		span.SetAttributes(attribute.Int64("fib.result", result))
		span.AddEvent("fib.computed")
		span.SetStatus(codes.Ok, "")

		var rec log.Record
		now := time.Now()
		rec.SetTimestamp(now)
		rec.SetObservedTimestamp(now)
		rec.SetSeverity(log.SeverityInfo)
		rec.SetSeverityText("INFO")
		rec.SetEventName("http.request.completed")
		rec.SetBody(attribute.StringValue(fmt.Sprintf("computed fib(%d)=%d", n, result)))
		rec.AddAttributes(
			attribute.String("http.route", "/fib"),
			attribute.Int64("http.response.status_code", 200),
			attribute.Int64("fib.n", int64(n)),
		)
		otelLogger.Emit(spanCtx, rec)

		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "Fibonacci(%d) = %d\n", n, result)

		span.End()
		elapsedMs := float64(time.Since(start).Nanoseconds()) / 1e6
		requestsCounter.Add(spanCtx, 1, fibMetricOpt)
		durationHistogram.Record(spanCtx, elapsedMs, fibMetricOpt)
	}

	mux.HandleFunc("/fib", handleFib)
	mux.HandleFunc("/fib/", handleFib)

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", port),
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	go func() {
		<-sigCh
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
		_ = handle.shutdown(shutCtx)
	}()

	fmt.Printf("Go Benchmark Server READY on :%d (mode=%s)\n", port, mode)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintf(os.Stderr, "HTTP server error: %v\n", err)
		os.Exit(1)
	}
}
