package otel

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
)

func TestOTelProviderEndToEndAllSignals(t *testing.T) {
	path := filepath.Join(t.TempDir(), "otel-e2e.otlp")
	p, err := NewProvider(
		path,
		WithPreset(mmap.PresetEdge2MiB),
		WithResourceAttributes(
			attribute.String("service.name", "demo-go"),
			attribute.String("service.version", "2.0.0"),
		),
		WithObservableInterval(0), // drive async callbacks deterministically via Flush/Shutdown
	)
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}

	ctx := context.Background()

	// --- 1. Traces ---
	tr := p.TracerProvider().Tracer("test.tracer", trace.WithInstrumentationVersion("1.0.0"))
	parentCtx, parentSpan := tr.Start(ctx, "parent-op",
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("demo.lang", "go")),
	)
	parentSpan.AddEvent("work.done", trace.WithAttributes(attribute.Int("items", 3)))
	parentSpan.SetAttributes(attribute.Bool("ok", true))
	parentSpan.SetName("parent-op-renamed")
	parentSpan.RecordError(errors.New("transient"))
	parentSpan.SetStatus(codes.Error, "failed once")
	parentSpan.SetStatus(codes.Ok, "recovered") // Ok overrides Error per OTel spec
	parentSpan.SetStatus(codes.Error, "ignored after Ok")

	childCtx, childSpan := tr.Start(parentCtx, "child-op",
		trace.WithLinks(trace.Link{SpanContext: parentSpan.SpanContext()}),
	)
	childSpan.SetStatus(codes.Ok, "")
	childSpan.End()
	childSpan.End() // idempotent!
	parentSpan.End()

	if childSpan.IsRecording() || parentSpan.IsRecording() {
		t.Fatalf("ended spans must not be recording")
	}

	// --- 2. Metrics (sync + async) ---
	m := p.MeterProvider().Meter("test.meter", metric.WithInstrumentationVersion("1.0.0"))
	reqCounter, err := m.Int64Counter("demo.requests", metric.WithUnit("{req}"))
	if err != nil {
		t.Fatalf("Int64Counter: %v", err)
	}
	udCounter, err := m.Int64UpDownCounter("demo.inflight")
	if err != nil {
		t.Fatalf("Int64UpDownCounter: %v", err)
	}
	latHist, err := m.Float64Histogram("demo.latency_ms", metric.WithUnit("ms"))
	if err != nil {
		t.Fatalf("Float64Histogram: %v", err)
	}
	tempGauge, err := m.Float64Gauge("demo.temp")
	if err != nil {
		t.Fatalf("Float64Gauge: %v", err)
	}
	fCounter, _ := m.Float64Counter("demo.bytes")
	fUD, _ := m.Float64UpDownCounter("demo.balance")
	iHist, _ := m.Int64Histogram("demo.size")
	iGauge, _ := m.Int64Gauge("demo.active")

	attrSet := attribute.NewSet(
		attribute.String("demo.lang", "go"),
		attribute.String("http.method", "GET"),
	)
	reqCounter.Add(childCtx, 1, metric.WithAttributeSet(attrSet))
	reqCounter.Add(childCtx, 2, metric.WithAttributeSet(attrSet))
	udCounter.Add(ctx, -1, metric.WithAttributes(attribute.String("demo.lang", "go")))
	latHist.Record(ctx, 12.5, metric.WithAttributeSet(attrSet))
	tempGauge.Record(ctx, 36.6)
	fCounter.Add(ctx, 10.5)
	fUD.Add(ctx, -2.5)
	iHist.Record(ctx, 42)
	iGauge.Record(ctx, 7)

	// Async observable instruments + RegisterCallback + Unregister.
	obsCounter, err := m.Int64ObservableCounter("demo.async_count",
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(55, metric.WithAttributeSet(attrSet))
			return nil
		}),
	)
	if err != nil || obsCounter == nil {
		t.Fatalf("Int64ObservableCounter: %v", err)
	}
	obsGauge, err := m.Float64ObservableGauge("demo.async_gauge")
	if err != nil {
		t.Fatalf("Float64ObservableGauge: %v", err)
	}
	reg, err := m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		o.ObserveFloat64(obsGauge, 99.25)
		return nil
	}, obsGauge)
	if err != nil {
		t.Fatalf("RegisterCallback: %v", err)
	}

	// --- 3. Logs ---
	lg := p.LoggerProvider().Logger("test.logger")
	if !lg.Enabled(ctx, log.EnabledParameters{}) {
		t.Fatalf("logger should be enabled before Shutdown")
	}
	var rec log.Record
	rec.SetTimestamp(time.Now())
	rec.SetObservedTimestamp(time.Now())
	rec.SetSeverity(log.SeverityInfo)
	rec.SetSeverityText("INFO")
	rec.SetEventName("demo.log")
	rec.SetBody(attribute.StringValue("hello from go 0"))
	rec.AddAttributes(
		attribute.String("demo.lang", "go"),
		attribute.Map("nested", attribute.Int("k", 7)),
	)
	lg.Emit(childCtx, rec)

	// Flush async callbacks & columnar metric batcher.
	if err := p.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := reg.Unregister(); err != nil {
		t.Fatalf("Unregister: %v", err)
	}

	// Verify Traces drained from mmap.
	var spanEvents []mmap.SpanEvent
	_, err = p.Writer().DrainAllTraces(func(f mmap.Frame) error {
		ev, err := mmap.DecodeSpanEvent(f.Payload)
		if err != nil {
			return err
		}
		spanEvents = append(spanEvents, ev)
		return nil
	})
	if err != nil {
		t.Fatalf("DrainAllTraces: %v", err)
	}
	if len(spanEvents) < 9 {
		t.Fatalf("expected >= 9 span events (starts, events, rename, attrs, status, link, ends), got %d", len(spanEvents))
	}
	// Verify parent EndSpan has final status OK (not overridden by Error after Ok).
	lastEnd := spanEvents[len(spanEvents)-1]
	if lastEnd.EventKind != mmap.SpanEventEnd || lastEnd.StatusCode != mmap.StatusCodeOK {
		t.Fatalf("parent EndSpan status = %+v, want OK", lastEnd)
	}

	// Verify Metrics drained from mmap (Codec 0x02 rows including async observations!).
	var metricRows []mmap.Measurement
	_, err = p.Writer().DrainAllMetrics(func(f mmap.Frame) error {
		if f.CodecID == mmap.CodecColumnarSoA {
			b, err := mmap.DecodeColumnarMetrics(f.Payload)
			if err != nil {
				return err
			}
			metricRows = append(metricRows, b.Rows...)
		} else {
			dm, err := mmap.DecodeMeasurement(f.Payload)
			if err != nil {
				return err
			}
			metricRows = append(metricRows, dm)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("DrainAllMetrics: %v", err)
	}
	// 9 sync + 2 async = 11 measurements.
	if len(metricRows) != 11 {
		t.Fatalf("expected 11 metric rows (9 sync + 2 async), got %d", len(metricRows))
	}
	// First measurement should carry interned attr_set_ref AND span context exemplar!
	if !metricRows[0].HasAttrSetRef || metricRows[0].AttrSetRef == 0 {
		t.Fatalf("expected interned attr_set_ref on measurement 0, got %+v", metricRows[0])
	}
	if !metricRows[0].HasSpanContext {
		t.Fatalf("expected exemplar span context on measurement 0")
	}

	// Verify Logs drained from mmap.
	var logs []mmap.LogEvent
	_, err = p.Writer().DrainAllLogs(func(f mmap.Frame) error {
		le, err := mmap.DecodeLogEvent(f.Payload)
		if err != nil {
			return err
		}
		logs = append(logs, le)
		return nil
	})
	if err != nil {
		t.Fatalf("DrainAllLogs: %v", err)
	}
	if len(logs) != 1 || logs[0].Body.StringVal != "hello from go 0" || !logs[0].HasSpanContext || !logs[0].HasEventName {
		t.Fatalf("unexpected log events: %+v", logs)
	}

	// Shutdown must transition producer_state to CLOSED (3) on disk.
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile after shutdown: %v", err)
	}
	hdr, err := mmap.DecodeFileHeader(raw)
	if err != nil {
		t.Fatalf("DecodeFileHeader after shutdown: %v", err)
	}
	if hdr.ProducerState != mmap.ProducerStateClosed {
		t.Fatalf("producer_state after Shutdown = %d, want CLOSED (3)", hdr.ProducerState)
	}
}

func TestSpanKindUnspecifiedDefaultsToInternal(t *testing.T) {
	if got := mapSpanKind(trace.SpanKindUnspecified); got != mmap.SpanKindInternal {
		t.Fatalf("mapSpanKind(SpanKindUnspecified) = %d, want %d (INTERNAL)", got, mmap.SpanKindInternal)
	}

	path := filepath.Join(t.TempDir(), "span-kind-default.otlp")
	p, err := NewProvider(path, WithPreset(mmap.PresetEdge2MiB), WithObservableInterval(0))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	tr := p.TracerProvider().Tracer("test.tracer")
	_, sp := tr.Start(context.Background(), "default-kind-op")
	sp.End()

	var startEv *mmap.SpanEvent
	_, err = p.Writer().DrainAllTraces(func(f mmap.Frame) error {
		ev, err := mmap.DecodeSpanEvent(f.Payload)
		if err != nil {
			return err
		}
		if ev.EventKind == mmap.SpanEventStart {
			copyEv := ev
			startEv = &copyEv
		}
		return nil
	})
	if err != nil {
		t.Fatalf("DrainAllTraces: %v", err)
	}
	if startEv == nil {
		t.Fatalf("expected StartSpan event")
	}
	if startEv.SpanKind != mmap.SpanKindInternal {
		t.Fatalf("StartSpan SpanKind = %d, want %d (INTERNAL)", startEv.SpanKind, mmap.SpanKindInternal)
	}
}

func TestLogRecordFlagsAre8BitW3CTraceFlags(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log-flags.otlp")
	p, err := NewProvider(path, WithPreset(mmap.PresetEdge2MiB), WithObservableInterval(0))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	lg := p.LoggerProvider().Logger("test.logger")
	remoteSampledSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	localUnsampledSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1},
		SpanID:     trace.SpanID{8, 7, 6, 5, 4, 3, 2, 1},
		TraceFlags: 0,
		Remote:     false,
	})

	var r1, r2 log.Record
	r1.SetBody(attribute.StringValue("remote-sampled"))
	r2.SetBody(attribute.StringValue("local-unsampled"))
	lg.Emit(trace.ContextWithRemoteSpanContext(context.Background(), remoteSampledSC), r1)
	lg.Emit(trace.ContextWithSpanContext(context.Background(), localUnsampledSC), r2)

	var logs []mmap.LogEvent
	_, err = p.Writer().DrainAllLogs(func(f mmap.Frame) error {
		le, err := mmap.DecodeLogEvent(f.Payload)
		if err != nil {
			return err
		}
		logs = append(logs, le)
		return nil
	})
	if err != nil {
		t.Fatalf("DrainAllLogs: %v", err)
	}
	if len(logs) != 2 {
		t.Fatalf("expected 2 log events, got %d", len(logs))
	}
	if logs[0].SpanContext.Flags != 0x01 {
		t.Fatalf("remote sampled LogRecord.flags = 0x%x, want 0x01 (8-bit W3C flags only)", logs[0].SpanContext.Flags)
	}
	if logs[1].SpanContext.Flags != 0x00 {
		t.Fatalf("local unsampled LogRecord.flags = 0x%x, want 0x00 (8-bit W3C flags only)", logs[1].SpanContext.Flags)
	}
}

func TestLogRecordTimestampsConsistency(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log-timestamps.otlp")
	p, err := NewProvider(path, WithPreset(mmap.PresetEdge2MiB), WithObservableInterval(0))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	lg := p.LoggerProvider().Logger("test.logger")
	ctx := context.Background()

	explicitTS := time.Unix(0, 1_700_000_000_111_000_000)
	explicitObs := time.Unix(0, 1_700_000_000_222_000_000)

	before := safeUnixNano(time.Now())

	// 1. Neither specified -> both populated with the same current timestamp
	var rNeither log.Record
	rNeither.SetBody(attribute.StringValue("neither"))
	lg.Emit(ctx, rNeither)

	// 2. Timestamp only -> preserve Timestamp, set ObservedTimestamp = now
	var rTsOnly log.Record
	rTsOnly.SetTimestamp(explicitTS)
	rTsOnly.SetBody(attribute.StringValue("ts-only"))
	lg.Emit(ctx, rTsOnly)

	// 3. ObservedTimestamp only -> set Timestamp = now, preserve ObservedTimestamp
	var rObsOnly log.Record
	rObsOnly.SetObservedTimestamp(explicitObs)
	rObsOnly.SetBody(attribute.StringValue("obs-only"))
	lg.Emit(ctx, rObsOnly)

	// 4. Both specified -> preserve both untouched
	var rBoth log.Record
	rBoth.SetTimestamp(explicitTS)
	rBoth.SetObservedTimestamp(explicitObs)
	rBoth.SetBody(attribute.StringValue("both"))
	lg.Emit(ctx, rBoth)

	after := safeUnixNano(time.Now())

	var logs []mmap.LogEvent
	_, err = p.Writer().DrainAllLogs(func(f mmap.Frame) error {
		le, err := mmap.DecodeLogEvent(f.Payload)
		if err != nil {
			return err
		}
		logs = append(logs, le)
		return nil
	})
	if err != nil {
		t.Fatalf("DrainAllLogs: %v", err)
	}
	if len(logs) != 4 {
		t.Fatalf("expected 4 log events, got %d", len(logs))
	}

	// 1. Neither
	if !logs[0].HasObservedTS {
		t.Fatalf("neither: expected HasObservedTS=true")
	}
	if logs[0].TimeUnixNano == 0 || logs[0].ObservedTimeUnixNano == 0 {
		t.Fatalf("neither: expected non-zero timestamps, got ts=%d obs=%d", logs[0].TimeUnixNano, logs[0].ObservedTimeUnixNano)
	}
	if logs[0].TimeUnixNano != logs[0].ObservedTimeUnixNano {
		t.Fatalf("neither: expected TimeUnixNano == ObservedTimeUnixNano, got ts=%d obs=%d", logs[0].TimeUnixNano, logs[0].ObservedTimeUnixNano)
	}
	if logs[0].TimeUnixNano < before || logs[0].TimeUnixNano > after {
		t.Fatalf("neither: timestamp %d outside [%d, %d]", logs[0].TimeUnixNano, before, after)
	}

	// 2. Timestamp only
	if !logs[1].HasObservedTS {
		t.Fatalf("ts-only: expected HasObservedTS=true")
	}
	if logs[1].TimeUnixNano != uint64(explicitTS.UnixNano()) {
		t.Fatalf("ts-only: TimeUnixNano = %d, want %d", logs[1].TimeUnixNano, explicitTS.UnixNano())
	}
	if logs[1].ObservedTimeUnixNano < before || logs[1].ObservedTimeUnixNano > after {
		t.Fatalf("ts-only: ObservedTimeUnixNano %d outside [%d, %d]", logs[1].ObservedTimeUnixNano, before, after)
	}

	// 3. ObservedTimestamp only
	if !logs[2].HasObservedTS {
		t.Fatalf("obs-only: expected HasObservedTS=true")
	}
	if logs[2].TimeUnixNano < before || logs[2].TimeUnixNano > after {
		t.Fatalf("obs-only: TimeUnixNano %d outside [%d, %d]", logs[2].TimeUnixNano, before, after)
	}
	if logs[2].ObservedTimeUnixNano != uint64(explicitObs.UnixNano()) {
		t.Fatalf("obs-only: ObservedTimeUnixNano = %d, want %d", logs[2].ObservedTimeUnixNano, explicitObs.UnixNano())
	}

	// 4. Both
	if !logs[3].HasObservedTS {
		t.Fatalf("both: expected HasObservedTS=true")
	}
	if logs[3].TimeUnixNano != uint64(explicitTS.UnixNano()) {
		t.Fatalf("both: TimeUnixNano = %d, want %d", logs[3].TimeUnixNano, explicitTS.UnixNano())
	}
	if logs[3].ObservedTimeUnixNano != uint64(explicitObs.UnixNano()) {
		t.Fatalf("both: ObservedTimeUnixNano = %d, want %d", logs[3].ObservedTimeUnixNano, explicitObs.UnixNano())
	}
}

func TestRemoteParentSetsIsRemoteSpanFlag(t *testing.T) {
	path := filepath.Join(t.TempDir(), "remote-parent-flags.otlp")
	p, err := NewProvider(path, WithPreset(mmap.PresetEdge2MiB), WithObservableInterval(0))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	tr := p.TracerProvider().Tracer("test.tracer")
	remoteParent := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	remoteCtx := trace.ContextWithRemoteSpanContext(context.Background(), remoteParent)

	childCtx, remoteChild := tr.Start(remoteCtx, "from-remote-parent")
	_, localChild := tr.Start(childCtx, "from-local-parent")
	_, newRoot := tr.Start(remoteCtx, "new-root-ignores-remote", trace.WithNewRoot())
	newRoot.End()
	localChild.End()
	remoteChild.End()

	flagsByName := map[string]uint32{}
	_, err = p.Writer().DrainAllTraces(func(f mmap.Frame) error {
		ev, err := mmap.DecodeSpanEvent(f.Payload)
		if err != nil {
			return err
		}
		if ev.EventKind == mmap.SpanEventStart {
			flagsByName[ev.Name] = ev.Flags
		}
		return nil
	})
	if err != nil {
		t.Fatalf("DrainAllTraces: %v", err)
	}
	if got := flagsByName["from-remote-parent"]; got != 0x301 {
		t.Fatalf("from-remote-parent flags = 0x%x, want 0x301 (HAS_IS_REMOTE | IS_REMOTE | SAMPLED)", got)
	}
	if got := flagsByName["from-local-parent"]; got != 0x101 {
		t.Fatalf("from-local-parent flags = 0x%x, want 0x101 (HAS_IS_REMOTE | SAMPLED)", got)
	}
	if got := flagsByName["new-root-ignores-remote"]; got != 0x103 {
		t.Fatalf("new-root-ignores-remote flags = 0x%x, want 0x103 (HAS_IS_REMOTE | SAMPLED | RANDOM)", got)
	}
}

func TestW3CTraceFlagsRandomRootAndParentPropagation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "w3c-trace-flags.otlp")
	p, err := NewProvider(path, WithPreset(mmap.PresetEdge2MiB), WithObservableInterval(0))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	tr := p.TracerProvider().Tracer("test.w3c.flags")

	// 1. Root span with freshly generated random TraceID -> 0x03 (SAMPLED | RANDOM), wire 0x103.
	rootCtx, root := tr.Start(context.Background(), "root.random")
	if got := root.SpanContext().TraceFlags(); got != 0x03 {
		t.Fatalf("root TraceFlags = 0x%02x, want 0x03", got)
	}
	_, childOfRoot := tr.Start(rootCtx, "child.of.root.0x03")
	if got := childOfRoot.SpanContext().TraceFlags(); got != 0x03 {
		t.Fatalf("child of root TraceFlags = 0x%02x, want 0x03", got)
	}
	childOfRoot.End()
	root.End()

	// 2. Child of valid sampled parent WITHOUT RANDOM (0x01) -> inherits 0x01 (does not fabricate 0x02).
	sampledParent01 := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1},
		SpanID:     trace.SpanID{1, 1, 1, 1, 1, 1, 1, 1},
		TraceFlags: trace.FlagsSampled,
		Remote:     false,
	})
	_, childLocal01 := tr.Start(trace.ContextWithSpanContext(context.Background(), sampledParent01), "child.local.0x01")
	if got := childLocal01.SpanContext().TraceFlags(); got != 0x01 {
		t.Fatalf("child.local.0x01 TraceFlags = 0x%02x, want 0x01", got)
	}
	childLocal01.End()

	// 3. Child of valid sampled+random remote parent (0x03) -> inherits 0x03, wire 0x303.
	remoteSampledRandom := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2},
		SpanID:     trace.SpanID{2, 2, 2, 2, 2, 2, 2, 2},
		TraceFlags: trace.TraceFlags(0x03),
		Remote:     true,
	})
	_, childRemote03 := tr.Start(trace.ContextWithRemoteSpanContext(context.Background(), remoteSampledRandom), "child.remote.0x03")
	if got := childRemote03.SpanContext().TraceFlags(); got != 0x03 {
		t.Fatalf("child.remote.0x03 TraceFlags = 0x%02x, want 0x03", got)
	}
	childRemote03.End()

	// 4. Child of valid unsampled parents (0x00 and 0x02) -> MUST NOT force SAMPLED (0x01).
	unsampledLocal00 := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3},
		SpanID:     trace.SpanID{3, 3, 3, 3, 3, 3, 3, 3},
		TraceFlags: 0x00,
		Remote:     false,
	})
	_, childLocal00 := tr.Start(trace.ContextWithSpanContext(context.Background(), unsampledLocal00), "child.local.0x00")
	if got := childLocal00.SpanContext().TraceFlags(); got != 0x00 || childLocal00.SpanContext().IsSampled() {
		t.Fatalf("child.local.0x00 TraceFlags = 0x%02x (IsSampled=%v), want 0x00", got, childLocal00.SpanContext().IsSampled())
	}
	childLocal00.End()

	unsampledRemote02 := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4},
		SpanID:     trace.SpanID{4, 4, 4, 4, 4, 4, 4, 4},
		TraceFlags: trace.TraceFlags(0x02),
		Remote:     true,
	})
	_, childRemote02 := tr.Start(trace.ContextWithRemoteSpanContext(context.Background(), unsampledRemote02), "child.remote.0x02")
	if got := childRemote02.SpanContext().TraceFlags(); got != 0x02 || childRemote02.SpanContext().IsSampled() {
		t.Fatalf("child.remote.0x02 TraceFlags = 0x%02x (IsSampled=%v), want 0x02", got, childRemote02.SpanContext().IsSampled())
	}
	childRemote02.End()

	flagsByName := map[string]uint32{}
	_, err = p.Writer().DrainAllTraces(func(f mmap.Frame) error {
		ev, err := mmap.DecodeSpanEvent(f.Payload)
		if err != nil {
			return err
		}
		if ev.EventKind == mmap.SpanEventStart {
			flagsByName[ev.Name] = ev.Flags
		}
		return nil
	})
	if err != nil {
		t.Fatalf("DrainAllTraces: %v", err)
	}
	want := map[string]uint32{
		"root.random":        0x103,
		"child.of.root.0x03": 0x103,
		"child.local.0x01":   0x101,
		"child.remote.0x03":  0x303,
		"child.local.0x00":   0x100,
		"child.remote.0x02":  0x302,
	}
	for name, w := range want {
		if got := flagsByName[name]; got != w {
			t.Fatalf("%s wire flags = 0x%x, want 0x%x", name, got, w)
		}
	}
}

func TestRecordErrorEmitsExceptionTypeAndMessage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "record-error.otlp")
	p, err := NewProvider(path, WithPreset(mmap.PresetEdge2MiB), WithObservableInterval(0))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	tr := p.TracerProvider().Tracer("test.tracer")
	_, sp := tr.Start(context.Background(), "err-op")
	sp.RecordError(errors.New("disk full"))
	sp.End()

	dict := p.Writer().Dict()
	var excEv *mmap.SpanEvent
	_, err = p.Writer().DrainAllTraces(func(f mmap.Frame) error {
		ev, err := mmap.DecodeSpanEvent(f.Payload)
		if err != nil {
			return err
		}
		if ev.EventKind == mmap.SpanEventAddEvent && ev.Name == "exception" {
			copyEv := ev
			excEv = &copyEv
		}
		return nil
	})
	if err != nil {
		t.Fatalf("DrainAllTraces: %v", err)
	}
	if excEv == nil {
		t.Fatalf("expected exception SpanEventAddEvent")
	}

	gotAttrs := map[string]string{}
	for _, a := range excEv.Attributes {
		ke, err := dict.ReadEntry(uint32(a.KeyRef))
		if err != nil {
			t.Fatalf("ReadEntry(key %d): %v", a.KeyRef, err)
		}
		gotAttrs[ke.String] = a.Value.StringVal
	}
	if gotAttrs["exception.type"] != "*errors.errorString" {
		t.Fatalf("exception.type = %q, want %q", gotAttrs["exception.type"], "*errors.errorString")
	}
	if gotAttrs["exception.message"] != "disk full" {
		t.Fatalf("exception.message = %q, want %q", gotAttrs["exception.message"], "disk full")
	}
}

func TestOTelProviderConcurrentRace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "otel-race.otlp")
	p, err := NewProvider(path, WithPreset(mmap.PresetStandard8MiB), WithResourceAttributes(attribute.String("service.name", "race-go")))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	tr := p.TracerProvider().Tracer("race")
	mt := p.MeterProvider().Meter("race")
	lg := p.LoggerProvider().Logger("race")
	cnt, _ := mt.Int64Counter("race.reqs")
	set := attribute.NewSet(attribute.String("k", "v"))

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			for i := 0; i < 100; i++ {
				sCtx, sp := tr.Start(ctx, "op")
				cnt.Add(sCtx, 1, metric.WithAttributeSet(set))
				var r log.Record
				r.SetSeverity(log.SeverityInfo)
				r.SetBody(attribute.StringValue("msg"))
				lg.Emit(sCtx, r)
				sp.End()
			}
		}()
	}
	wg.Wait()
	if err := p.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

func TestOTelCounterZeroAllocsHotPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "otel-zeroalloc.otlp")
	cfg := mmap.DefaultConfig(mmap.PresetStandard8MiB)
	cfg.EnableColumnarMetrics = false // test direct zero-alloc path
	cfg.HeartbeatInterval = 0
	p, err := NewProvider(path, WithConfig(cfg), WithObservableInterval(0))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	m := p.MeterProvider().Meter("bench")
	cnt, err := m.Int64Counter("bench.reqs")
	if err != nil {
		t.Fatalf("Int64Counter: %v", err)
	}
	set := attribute.NewSet(attribute.String("http.method", "GET"))
	opts := []metric.AddOption{metric.WithAttributeSet(set)}
	ctx := context.Background()

	// Warm caches.
	cnt.Add(ctx, 1, opts...)
	_, _ = p.Writer().DrainAllMetrics(func(mmap.Frame) error { return nil })

	allocs := testing.AllocsPerRun(1000, func() {
		cnt.Add(ctx, 1, opts...)
		_, _ = p.Writer().DrainAllMetrics(func(mmap.Frame) error { return nil })
	})
	if allocs != 0 {
		t.Fatalf("OTel Int64Counter.Add(WithAttributeSet) warm allocs = %.2f, want 0", allocs)
	}
}

func TestObservableInstrumentsSetAggFlagIsAsynchronous(t *testing.T) {
	path := filepath.Join(t.TempDir(), "async-flags.otlp")
	p, err := NewProvider(path, WithPreset(mmap.PresetEdge2MiB), WithObservableInterval(0))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	m := p.MeterProvider().Meter("async-flags-test")

	asyncGaugeI64, err := m.Int64ObservableGauge("async.gauge.i64")
	if err != nil {
		t.Fatalf("Int64ObservableGauge: %v", err)
	}
	asyncGaugeF64, err := m.Float64ObservableGauge("async.gauge.f64")
	if err != nil {
		t.Fatalf("Float64ObservableGauge: %v", err)
	}
	asyncCtrI64, err := m.Int64ObservableCounter("async.counter.i64")
	if err != nil {
		t.Fatalf("Int64ObservableCounter: %v", err)
	}
	asyncCtrF64, err := m.Float64ObservableCounter("async.counter.f64")
	if err != nil {
		t.Fatalf("Float64ObservableCounter: %v", err)
	}
	asyncUdI64, err := m.Int64ObservableUpDownCounter("async.updown.i64")
	if err != nil {
		t.Fatalf("Int64ObservableUpDownCounter: %v", err)
	}
	asyncUdF64, err := m.Float64ObservableUpDownCounter("async.updown.f64")
	if err != nil {
		t.Fatalf("Float64ObservableUpDownCounter: %v", err)
	}

	syncGaugeI64, err := m.Int64Gauge("sync.gauge.i64")
	if err != nil {
		t.Fatalf("Int64Gauge: %v", err)
	}
	syncGaugeF64, err := m.Float64Gauge("sync.gauge.f64")
	if err != nil {
		t.Fatalf("Float64Gauge: %v", err)
	}
	syncCtrI64, err := m.Int64Counter("sync.counter.i64")
	if err != nil {
		t.Fatalf("Int64Counter: %v", err)
	}
	syncCtrF64, err := m.Float64Counter("sync.counter.f64")
	if err != nil {
		t.Fatalf("Float64Counter: %v", err)
	}
	syncUdI64, err := m.Int64UpDownCounter("sync.updown.i64")
	if err != nil {
		t.Fatalf("Int64UpDownCounter: %v", err)
	}
	syncUdF64, err := m.Float64UpDownCounter("sync.updown.f64")
	if err != nil {
		t.Fatalf("Float64UpDownCounter: %v", err)
	}

	dict := p.Writer().Dict()
	checks := []struct {
		name      string
		metricRef uint32
		wantKind  uint8
		wantFlags uint8
	}{
		{"async.gauge.i64", asyncGaugeI64.(*int64ObservableGauge).metricRef, mmap.AggKindGauge, mmap.AggFlagIsAsynchronous},
		{"async.gauge.f64", asyncGaugeF64.(*float64ObservableGauge).metricRef, mmap.AggKindGauge, mmap.AggFlagIsAsynchronous},
		{"async.counter.i64", asyncCtrI64.(*int64ObservableCounter).metricRef, mmap.AggKindSum, mmap.AggFlagIsMonotonic | mmap.AggFlagIsAsynchronous},
		{"async.counter.f64", asyncCtrF64.(*float64ObservableCounter).metricRef, mmap.AggKindSum, mmap.AggFlagIsMonotonic | mmap.AggFlagIsAsynchronous},
		{"async.updown.i64", asyncUdI64.(*int64ObservableUpDownCounter).metricRef, mmap.AggKindSum, mmap.AggFlagIsAsynchronous},
		{"async.updown.f64", asyncUdF64.(*float64ObservableUpDownCounter).metricRef, mmap.AggKindSum, mmap.AggFlagIsAsynchronous},
		{"sync.gauge.i64", syncGaugeI64.(*int64Gauge).metricRef, mmap.AggKindGauge, 0},
		{"sync.gauge.f64", syncGaugeF64.(*float64Gauge).metricRef, mmap.AggKindGauge, 0},
		{"sync.counter.i64", syncCtrI64.(*int64Counter).metricRef, mmap.AggKindSum, mmap.AggFlagIsMonotonic},
		{"sync.counter.f64", syncCtrF64.(*float64Counter).metricRef, mmap.AggKindSum, mmap.AggFlagIsMonotonic},
		{"sync.updown.i64", syncUdI64.(*int64UpDownCounter).metricRef, mmap.AggKindSum, 0},
		{"sync.updown.f64", syncUdF64.(*float64UpDownCounter).metricRef, mmap.AggKindSum, 0},
	}
	for _, tc := range checks {
		entry, err := dict.ReadEntry(tc.metricRef)
		if err != nil {
			t.Fatalf("ReadEntry(%s ref=%d): %v", tc.name, tc.metricRef, err)
		}
		if entry.Kind != mmap.DictKindMetricRef {
			t.Fatalf("%s entry kind = %d, want DictKindMetricRef", tc.name, entry.Kind)
		}
		if entry.MetricRef.AggKind != tc.wantKind {
			t.Fatalf("%s AggKind = %d, want %d", tc.name, entry.MetricRef.AggKind, tc.wantKind)
		}
		if entry.MetricRef.AggFlags != tc.wantFlags {
			t.Fatalf("%s AggFlags = 0x%x, want 0x%x", tc.name, entry.MetricRef.AggFlags, tc.wantFlags)
		}
	}
}

func BenchmarkOTelCounterAdd(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench-otel.otlp")
	cfg := mmap.DefaultConfig(mmap.PresetStandard8MiB)
	cfg.EnableColumnarMetrics = false
	cfg.HeartbeatInterval = 0
	p, err := NewProvider(path, WithConfig(cfg), WithObservableInterval(0))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	m := p.MeterProvider().Meter("bench")
	cnt, _ := m.Int64Counter("bench.reqs")
	set := attribute.NewSet(attribute.String("http.method", "GET"))
	opts := []metric.AddOption{metric.WithAttributeSet(set)}
	ctx := context.Background()

	cnt.Add(ctx, 1, opts...)
	_, _ = p.Writer().DrainAllMetrics(func(mmap.Frame) error { return nil })

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cnt.Add(ctx, 1, opts...)
		if i&1023 == 1023 {
			_, _ = p.Writer().DrainAllMetrics(func(mmap.Frame) error { return nil })
		}
	}
}
