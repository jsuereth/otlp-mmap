package mmap

import (
	"path/filepath"
	"testing"
)

func TestHotPathZeroAllocs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "zeroalloc.otlp")
	cfg := DefaultConfig(PresetStandard8MiB)
	cfg.EnableColumnarMetrics = false
	cfg.HeartbeatInterval = 0
	w, err := CreateWriter(path, cfg)
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	// Warm caches & pools.
	keyRef, err := w.Dict().InternString("http.method")
	if err != nil {
		t.Fatalf("InternString: %v", err)
	}
	m := Measurement{
		MetricRef:     288,
		TimeUnixNano:  vecT1,
		IntValue:      1,
		HasAttrSetRef: true,
		AttrSetRef:    328,
	}
	endSpan := SpanEvent{
		EventKind:   SpanEventEnd,
		ScopeRef:    256,
		TraceID:     vecTraceID,
		SpanID:      vecSpanID,
		TimestampNs: vecT3,
		StatusCode:  StatusCodeOK,
	}
	logEv := LogEvent{
		ScopeRef:       256,
		TimeUnixNano:   vecT1,
		SeverityNumber: 9,
		HasBody:        true,
		Body:           StringValue("hello"),
		Attributes:     []Attr{{KeyRef: uint64(keyRef), Value: StringValue("GET")}},
	}

	// Warm once so SPSC lease + scratchPool are populated.
	_ = w.WriteMeasurementDirect(&m)
	_ = w.WriteSpanEvent(&endSpan)
	_ = w.WriteLogEvent(&logEv)
	_, _ = w.DrainAllMetrics(func(Frame) error { return nil })
	_, _ = w.DrainAllTraces(func(Frame) error { return nil })
	_, _ = w.DrainAllLogs(func(Frame) error { return nil })

	// 1. Dictionary warm string interning: 0 allocs/op.
	allocs := testing.AllocsPerRun(1000, func() {
		_, _ = w.Dict().InternString("http.method")
	})
	if allocs != 0 {
		t.Fatalf("Dict.InternString warm allocs = %.2f, want 0", allocs)
	}

	// 2. Codec 0x01 Measurement direct write: 0 allocs/op.
	allocs = testing.AllocsPerRun(1000, func() {
		if err := w.WriteMeasurementDirect(&m); err != nil {
			t.Fatalf("WriteMeasurementDirect: %v", err)
		}
		_, _ = w.DrainAllMetrics(func(Frame) error { return nil })
	})
	if allocs != 0 {
		t.Fatalf("WriteMeasurementDirect allocs = %.2f, want 0", allocs)
	}

	// 3. Codec 0x01 SpanEvent (EndSpan): 0 allocs/op.
	allocs = testing.AllocsPerRun(1000, func() {
		if err := w.WriteSpanEvent(&endSpan); err != nil {
			t.Fatalf("WriteSpanEvent: %v", err)
		}
		_, _ = w.DrainAllTraces(func(Frame) error { return nil })
	})
	if allocs != 0 {
		t.Fatalf("WriteSpanEvent(EndSpan) allocs = %.2f, want 0", allocs)
	}

	// 4. Codec 0x01 LogEvent: 0 allocs/op.
	allocs = testing.AllocsPerRun(1000, func() {
		if err := w.WriteLogEvent(&logEv); err != nil {
			t.Fatalf("WriteLogEvent: %v", err)
		}
		_, _ = w.DrainAllLogs(func(Frame) error { return nil })
	})
	if allocs != 0 {
		t.Fatalf("WriteLogEvent allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkWriteMeasurementCodec01(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench01.otlp")
	cfg := DefaultConfig(PresetStandard8MiB)
	cfg.EnableColumnarMetrics = false
	cfg.HeartbeatInterval = 0
	w, err := CreateWriter(path, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	m := Measurement{
		MetricRef:     288,
		TimeUnixNano:  vecT1,
		IntValue:      42,
		HasAttrSetRef: true,
		AttrSetRef:    328,
	}
	// Warm pool/shard.
	_ = w.WriteMeasurementDirect(&m)
	_, _ = w.DrainAllMetrics(func(Frame) error { return nil })

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := w.WriteMeasurementDirect(&m); err == ErrRingFull {
			_, _ = w.DrainAllMetrics(func(Frame) error { return nil })
			_ = w.WriteMeasurementDirect(&m)
		}
	}
}

func BenchmarkWriteMeasurementCodec02Batch(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench02.otlp")
	cfg := DefaultConfig(PresetStandard8MiB)
	cfg.EnableColumnarMetrics = true
	cfg.HeartbeatInterval = 0
	w, err := CreateWriter(path, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	m := Measurement{
		MetricRef:     288,
		TimeUnixNano:  vecT1,
		IntValue:      42,
		HasAttrSetRef: true,
		AttrSetRef:    328,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := w.WriteMeasurement(m); err == ErrRingFull {
			_, _ = w.DrainAllMetrics(func(Frame) error { return nil })
			_ = w.WriteMeasurement(m)
		}
		if i&255 == 255 {
			_, _ = w.DrainAllMetrics(func(Frame) error { return nil })
		}
	}
}

func BenchmarkWriteSpanLifecycle(b *testing.B) {
	path := filepath.Join(b.TempDir(), "benchspan.otlp")
	cfg := DefaultConfig(PresetStandard8MiB)
	cfg.EnableColumnarMetrics = false
	cfg.HeartbeatInterval = 0
	w, err := CreateWriter(path, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	kRef, _ := w.Dict().InternString("http.method")
	startEv := SpanEvent{
		EventKind: SpanEventStart, ScopeRef: 256, TraceID: vecTraceID, SpanID: vecSpanID,
		TimestampNs: vecT1, SpanKind: SpanKindServer, Flags: 1, Name: "GET /",
		Attributes: []Attr{{KeyRef: uint64(kRef), Value: StringValue("GET")}},
	}
	endEv := SpanEvent{
		EventKind: SpanEventEnd, ScopeRef: 256, TraceID: vecTraceID, SpanID: vecSpanID,
		TimestampNs: vecT3, StatusCode: StatusCodeOK,
	}

	_ = w.WriteSpanEvent(&startEv)
	_ = w.WriteSpanEvent(&endEv)
	_, _ = w.DrainAllTraces(func(Frame) error { return nil })

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := w.WriteSpanEvent(&startEv); err == ErrRingFull {
			_, _ = w.DrainAllTraces(func(Frame) error { return nil })
			_ = w.WriteSpanEvent(&startEv)
		}
		if err := w.WriteSpanEvent(&endEv); err == ErrRingFull {
			_, _ = w.DrainAllTraces(func(Frame) error { return nil })
			_ = w.WriteSpanEvent(&endEv)
		}
	}
}

func BenchmarkWriteLogEvent(b *testing.B) {
	path := filepath.Join(b.TempDir(), "benchlog.otlp")
	cfg := DefaultConfig(PresetStandard8MiB)
	cfg.EnableColumnarMetrics = false
	cfg.HeartbeatInterval = 0
	w, err := CreateWriter(path, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	kRef, _ := w.Dict().InternString("http.status")
	ev := LogEvent{
		ScopeRef: 256, TimeUnixNano: vecT1, SeverityNumber: 9,
		HasSeverityText: true, SeverityText: "INFO",
		HasBody: true, Body: StringValue("request completed"),
		Attributes: []Attr{{KeyRef: uint64(kRef), Value: IntValue(200)}},
	}

	_ = w.WriteLogEvent(&ev)
	_, _ = w.DrainAllLogs(func(Frame) error { return nil })

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := w.WriteLogEvent(&ev); err == ErrRingFull {
			_, _ = w.DrainAllLogs(func(Frame) error { return nil })
			_ = w.WriteLogEvent(&ev)
		}
	}
}
