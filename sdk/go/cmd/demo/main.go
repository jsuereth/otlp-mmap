package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
	mmapotel "github.com/jsuereth/otlp-mmap/sdk/go/otel"
)

const demoLang = "go"

func envStr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			return n
		}
	}
	return def
}

func main() {
	mmapFile := envStr("OTLP_MMAP_FILE", "/otlp/export/telemetry.otlp")
	serviceName := envStr("OTLP_MMAP_DEMO_SERVICE", "demo-go")
	numSpans := envInt("OTLP_MMAP_DEMO_SPANS", 50)
	numMetrics := envInt("OTLP_MMAP_DEMO_METRICS", 100)
	numLogs := envInt("OTLP_MMAP_DEMO_LOGS", 50)
	mode := strings.ToLower(envStr("OTLP_MMAP_DEMO_MODE", "normal"))
	durationSecs := envInt("OTLP_MMAP_DEMO_DURATION_SECS", 10)
	readyFile := strings.TrimSpace(os.Getenv("OTLP_MMAP_DEMO_READY_FILE"))

	cfg := mmap.DefaultConfig(mmap.PresetStandard8MiB)
	provider, err := mmapotel.NewProvider(
		mmapFile,
		mmapotel.WithConfig(cfg),
		mmapotel.WithResourceAttributes(
			attribute.String("service.name", serviceName),
		),
		mmapotel.WithObservableInterval(0),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "otlp-mmap-go-demo: init provider (%s): %v\n", mmapFile, err)
		os.Exit(1)
	}

	ctx := context.Background()
	tracer := provider.TracerProvider().Tracer("otlp-mmap-go-demo", trace.WithInstrumentationVersion("2.0.0"))
	meter := provider.MeterProvider().Meter("otlp-mmap-go-demo", metric.WithInstrumentationVersion("2.0.0"))
	logger := provider.LoggerProvider().Logger("otlp-mmap-go-demo", log.WithInstrumentationVersion("2.0.0"))

	reqCounter, err := meter.Int64Counter("demo.requests", metric.WithUnit("{req}"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "otlp-mmap-go-demo: create counter: %v\n", err)
		os.Exit(1)
	}
	latHist, err := meter.Float64Histogram("demo.latency_ms", metric.WithUnit("ms"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "otlp-mmap-go-demo: create histogram: %v\n", err)
		os.Exit(1)
	}

	metricAttrs := attribute.NewSet(
		attribute.String("demo.lang", demoLang),
		attribute.String("http.method", "GET"),
	)
	metricOpt := metric.WithAttributeSet(metricAttrs)

	emitSpan := func(i int) {
		_, sp := tracer.Start(ctx, fmt.Sprintf("span-%d", i),
			trace.WithSpanKind(trace.SpanKindInternal),
			trace.WithAttributes(
				attribute.String("demo.lang", demoLang),
				attribute.Int64("demo.seq", int64(i)),
			),
		)
		sp.AddEvent("work.done")
		sp.SetStatus(codes.Ok, "")
		sp.End()
	}

	emitMetric := func(i int) {
		reqCounter.Add(ctx, 1, metricOpt)
		latHist.Record(ctx, 1.0+float64(i%50), metricOpt)
	}

	emitLog := func(i int) {
		var rec log.Record
		now := time.Now()
		rec.SetTimestamp(now)
		rec.SetObservedTimestamp(now)
		rec.SetSeverity(log.SeverityInfo)
		rec.SetSeverityText("INFO")
		rec.SetEventName("demo.log")
		rec.SetBody(attribute.StringValue(fmt.Sprintf("hello from %s %d", demoLang, i)))
		rec.AddAttributes(attribute.String("demo.lang", demoLang))
		logger.Emit(ctx, rec)
	}

	switch mode {
	case "crash":
		for i := 0; i < numSpans; i++ {
			emitSpan(i)
		}
		for i := 0; i < numLogs; i++ {
			emitLog(i)
		}
		for i := 0; i < numMetrics; i++ {
			emitMetric(i)
		}
		// Traces & logs are already crash-immediate on Codec 0x01; notify wakeup and wait for SIGKILL.
		_ = provider.Writer().Flush()
		if readyFile != "" {
			_ = os.WriteFile(readyFile, []byte("ready\n"), 0o644)
		}
		_, _ = fmt.Fprintln(os.Stdout, "READY_FOR_SIGKILL")
		_ = os.Stdout.Sync()
		time.Sleep(30 * time.Second)

	case "sustained":
		deadline := time.Now().Add(time.Duration(durationSecs) * time.Second)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()

		var spansSent, metricsSent, logsSent int
		for i := 0; time.Now().Before(deadline); i++ {
			emitSpan(i)
			spansSent++
			emitLog(i)
			logsSent++
			emitMetric(i)
			metricsSent++
			<-ticker.C
		}
		if err := provider.Shutdown(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "otlp-mmap-go-demo: shutdown: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("SUSTAINED_DONE spans=%d metrics=%d logs=%d\n", spansSent, metricsSent, logsSent)

	default: // "normal"
		for i := 0; i < numSpans; i++ {
			emitSpan(i)
		}
		for i := 0; i < numMetrics; i++ {
			emitMetric(i)
		}
		for i := 0; i < numLogs; i++ {
			emitLog(i)
		}
		if err := provider.Shutdown(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "otlp-mmap-go-demo: shutdown: %v\n", err)
			os.Exit(1)
		}
	}
}
