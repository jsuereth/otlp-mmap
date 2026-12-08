package otel

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
)

// G-01 & G-02: Concurrent telemetry emission + pre-shutdown spans racing with Provider.Shutdown().
func TestOTelSecurityConcurrentShutdownStress(t *testing.T) {
	for round := 0; round < 4; round++ {
		path := filepath.Join(t.TempDir(), fmt.Sprintf("otel-shutdown-%d.otlp", round))
		p, err := NewProvider(
			path,
			WithPreset(mmap.PresetStandard8MiB),
			WithResourceAttributes(attribute.String("service.name", "stress-go")),
			WithObservableInterval(2*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("NewProvider: %v", err)
		}

		tr := p.TracerProvider().Tracer("stress.tracer")
		mt := p.MeterProvider().Meter("stress.meter")
		lg := p.LoggerProvider().Logger("stress.logger")
		cnt, err := mt.Int64Counter("stress.cnt")
		if err != nil {
			t.Fatalf("Int64Counter: %v", err)
		}
		obs, err := mt.Int64ObservableGauge("stress.obs", metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(1, metric.WithAttributes(attribute.String("k", "v")))
			return nil
		}))
		if err != nil || obs == nil {
			t.Fatalf("Int64ObservableGauge: %v", err)
		}

		// Create a span BEFORE Shutdown and keep it open across Shutdown!
		_, preSpan := tr.Start(context.Background(), "pre-shutdown-span")

		start := make(chan struct{})
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				ctx := context.Background()
				for i := 0; i < 150; i++ {
					sCtx, sp := tr.Start(ctx, "op", trace.WithAttributes(attribute.Int("id", id)))
					sp.SetAttributes(attribute.String("k", fmt.Sprintf("v-%d", i%16)))
					sp.AddEvent("ev", trace.WithAttributes(attribute.Int("i", i)))
					sp.AddLink(trace.Link{SpanContext: preSpan.SpanContext()})
					sp.SetName("renamed")
					sp.RecordError(errors.New("err"))
					sp.SetStatus(codes.Error, "fail")
					cnt.Add(sCtx, 1, metric.WithAttributes(attribute.Int("g", id)))
					var r log.Record
					r.SetSeverity(log.SeverityInfo)
					r.SetBody(attribute.StringValue("log"))
					r.AddAttributes(attribute.Int("i", i))
					lg.Emit(sCtx, r)
					sp.End()
				}
			}(g)
		}

		// Hammer pre-shutdown span concurrently with Shutdown.
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 200; i++ {
				preSpan.SetAttributes(attribute.String(fmt.Sprintf("pre-k-%d", i), "v"))
				preSpan.AddEvent("pre-ev", trace.WithAttributes(attribute.Int("i", i)))
				preSpan.AddLink(trace.Link{SpanContext: preSpan.SpanContext()})
			}
		}()

		// Trigger Shutdown mid-flight.
		var shutWG sync.WaitGroup
		shutWG.Add(1)
		go func() {
			defer shutWG.Done()
			<-start
			time.Sleep(time.Duration(1+round) * time.Millisecond)
			_ = p.Shutdown(context.Background())
		}()

		close(start)
		wg.Wait()
		shutWG.Wait()

		// Post-shutdown mutations on pre-shutdown span, logger, and meter MUST NOT panic.
		if preSpan.IsRecording() {
			t.Fatalf("pre-shutdown span must report IsRecording() == false after Shutdown")
		}
		preSpan.SetAttributes(attribute.String("after.shutdown", "val"))
		preSpan.AddEvent("after.shutdown")
		preSpan.AddLink(trace.Link{SpanContext: preSpan.SpanContext()})
		preSpan.SetName("after.shutdown")
		preSpan.SetStatus(codes.Ok, "after")
		preSpan.RecordError(errors.New("after"))
		preSpan.End()

		if _, err := mt.Int64Counter("after.shutdown"); err != mmap.ErrClosed {
			t.Fatalf("post-shutdown Int64Counter = %v, want ErrClosed", err)
		}
		cnt.Add(context.Background(), 1, metric.WithAttributes(attribute.String("after", "val")))
		var r log.Record
		r.SetBody(attribute.StringValue("after"))
		lg.Emit(context.Background(), r)
	}
}

// G-04: Bounded attrSetCache + inline attribute fallback when cache or dictionary is full.
func TestOTelSecurityG04AttrSetCacheCapAndDictFullFallback(t *testing.T) {
	t.Run("AttrSetCacheCap_InlineFallback", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "cache-cap.otlp")
		cfg := mmap.DefaultConfig(mmap.PresetEdge2MiB)
		cfg.EnableColumnarMetrics = false
		cfg.MaxAttrSetCache = 4
		p, err := NewProvider(path, WithConfig(cfg), WithObservableInterval(0))
		if err != nil {
			t.Fatalf("NewProvider: %v", err)
		}
		defer func() { _ = p.Shutdown(context.Background()) }()

		mt := p.MeterProvider().Meter("cap.test")
		iCnt, err := mt.Int64Counter("cap.int")
		if err != nil {
			t.Fatalf("Int64Counter: %v", err)
		}
		fCnt, err := mt.Float64Counter("cap.float")
		if err != nil {
			t.Fatalf("Float64Counter: %v", err)
		}

		ctx := context.Background()
		for i := 0; i < 8; i++ {
			set := attribute.NewSet(attribute.String("req_id", fmt.Sprintf("r-%d", i)))
			iCnt.Add(ctx, int64(i+1), metric.WithAttributeSet(set))
		}
		// Float64Counter with a 9th distinct set must also fall back inline.
		fCnt.Add(ctx, 2.5, metric.WithAttributeSet(attribute.NewSet(attribute.String("req_id", "r-float"))))

		p.attrSets.mu.RLock()
		cacheSize := len(p.attrSets.refs)
		p.attrSets.mu.RUnlock()
		if cacheSize != 4 {
			t.Fatalf("attrSetCache size = %d, want 4", cacheSize)
		}

		var rows []mmap.Measurement
		_, err = p.Writer().DrainAllMetrics(func(f mmap.Frame) error {
			m, err := mmap.DecodeMeasurement(f.Payload)
			if err != nil {
				return err
			}
			rows = append(rows, m)
			return nil
		})
		if err != nil {
			t.Fatalf("DrainAllMetrics: %v", err)
		}
		if len(rows) != 9 {
			t.Fatalf("got %d measurements, want 9", len(rows))
		}

		// First 4 should use AttrSetRef; remaining 5 MUST fall back to inline Attributes!
		for i := 0; i < 4; i++ {
			if !rows[i].HasAttrSetRef || rows[i].AttrSetRef == 0 {
				t.Fatalf("row %d: expected AttrSetRef, got %+v", i, rows[i])
			}
		}
		for i := 4; i < 9; i++ {
			if rows[i].HasAttrSetRef {
				t.Fatalf("row %d: expected inline fallback (HasAttrSetRef=false), got %+v", i, rows[i])
			}
			if len(rows[i].Attributes) != 1 {
				t.Fatalf("row %d: expected 1 inline attribute on fallback, got %d (%+v)", i, len(rows[i].Attributes), rows[i])
			}
		}
	})

	t.Run("DictFull_InlineFallback", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "dict-full.otlp")
		cfg := mmap.DefaultConfig(mmap.PresetEdge2MiB)
		cfg.EnableColumnarMetrics = false
		cfg.InitialDictCapacity = 4096
		cfg.MaxDictBytes = 4096
		p, err := NewProvider(path, WithConfig(cfg), WithObservableInterval(0))
		if err != nil {
			t.Fatalf("NewProvider: %v", err)
		}
		defer func() { _ = p.Shutdown(context.Background()) }()

		mt := p.MeterProvider().Meter("full.test")
		cnt, err := mt.Int64Counter("full.cnt")
		if err != nil {
			t.Fatalf("Int64Counter: %v", err)
		}

		// Pre-intern the attribute key so it is cached before the dictionary fills.
		if _, err := p.Writer().Dict().InternString("tenant"); err != nil {
			t.Fatalf("InternString: %v", err)
		}
		// Fill the remaining dictionary budget.
		for i := 0; i < 1000; i++ {
			if _, err := p.Writer().Dict().InternString(fmt.Sprintf("filler-%04d-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", i)); err == mmap.ErrDictFull {
				break
			}
		}

		// Record measurement when dictionary is full: InternSet fails with ErrDictFull,
		// MUST fall back to inline Attributes rather than silently dropping "tenant=acme".
		cnt.Add(context.Background(), 42, metric.WithAttributeSet(attribute.NewSet(attribute.String("tenant", "acme"))))

		var rows []mmap.Measurement
		_, err = p.Writer().DrainAllMetrics(func(f mmap.Frame) error {
			m, err := mmap.DecodeMeasurement(f.Payload)
			if err != nil {
				return err
			}
			rows = append(rows, m)
			return nil
		})
		if err != nil {
			t.Fatalf("DrainAllMetrics: %v", err)
		}
		if len(rows) != 1 || rows[0].HasAttrSetRef || len(rows[0].Attributes) != 1 || rows[0].Attributes[0].Value.StringVal != "acme" {
			t.Fatalf("expected inline fallback attribute tenant=acme when dict full, got %+v", rows)
		}
	})
}

// G-08: Async callback panic recovery, nil ctx in tracer.Start, negative timestamp clamp, DroppedAttributesCount.
func TestOTelSecurityG08ResilienceAndInvariants(t *testing.T) {
	path := filepath.Join(t.TempDir(), "g08.otlp")
	cfg := mmap.DefaultConfig(mmap.PresetEdge2MiB)
	cfg.EnableColumnarMetrics = false
	p, err := NewProvider(path, WithConfig(cfg), WithObservableInterval(5*time.Millisecond))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	// 1. Async metric callback panic MUST be recovered and MUST NOT prevent other callbacks from running.
	mt := p.MeterProvider().Meter("panic.test")
	var healthyCalls atomic.Int64
	_, err = mt.Int64ObservableGauge("panic.gauge", metric.WithInt64Callback(func(_ context.Context, _ metric.Int64Observer) error {
		panic("boom from user callback")
	}))
	if err != nil {
		t.Fatalf("panic gauge: %v", err)
	}
	_, err = mt.Int64ObservableGauge("healthy.gauge", metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
		healthyCalls.Add(1)
		o.Observe(7)
		return nil
	}))
	if err != nil {
		t.Fatalf("healthy gauge: %v", err)
	}
	if err := p.Flush(); err != nil {
		t.Fatalf("Flush with panicking callback: %v", err)
	}
	time.Sleep(20 * time.Millisecond) // allow collectLoop ticker to run too
	if healthyCalls.Load() < 2 {
		t.Fatalf("expected healthy callback to keep running alongside panicking callback, calls=%d", healthyCalls.Load())
	}

	// 2. tracer.Start(nil, ...) MUST NOT panic, and pre-1970 timestamps MUST clamp to 0.
	tr := p.TracerProvider().Tracer("nilctx.test")
	preEpoch := time.Unix(-1000, 0)
	badUTF8 := "invalid\xff\xfe"

	//nolint:staticcheck // intentionally testing nil context safety (G-08)
	sCtx, sp := tr.Start(nil, "nil-ctx-span",
		trace.WithTimestamp(preEpoch),
		trace.WithAttributes(
			attribute.String("good", "ok"),
			attribute.String("bad", badUTF8),
		),
	)
	if sCtx == nil || !sp.SpanContext().IsValid() {
		t.Fatalf("Start(nil, ...) returned invalid context or span")
	}
	sp.SetAttributes(
		attribute.String("good2", "ok2"),
		attribute.String("bad2", badUTF8),
	)
	sp.AddEvent("ev",
		trace.WithTimestamp(preEpoch),
		trace.WithAttributes(
			attribute.String("good3", "ok3"),
			attribute.String("bad3", badUTF8),
		),
	)
	sp.AddLink(trace.Link{
		SpanContext: sp.SpanContext(),
		Attributes: []attribute.KeyValue{
			attribute.String("good4", "ok4"),
			attribute.String("bad4", badUTF8),
		},
	})
	sp.End(trace.WithTimestamp(preEpoch))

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
	if len(spanEvents) != 5 {
		t.Fatalf("expected 5 span events (Start, UpdateAttrs, AddEvent, AddLink, End), got %d", len(spanEvents))
	}

	// Verify pre-1970 timestamps clamped to 0 and DroppedAttributesCount == 1 on each event.
	if spanEvents[0].TimestampNs != 0 || !spanEvents[0].HasDroppedAttrs || spanEvents[0].DroppedAttributesCount != 1 || len(spanEvents[0].Attributes) != 1 {
		t.Fatalf("StartSpan mismatch: %+v", spanEvents[0])
	}
	if !spanEvents[1].HasDroppedAttrs || spanEvents[1].DroppedAttributesCount != 1 || len(spanEvents[1].Attributes) != 1 {
		t.Fatalf("UpdateAttributes mismatch: %+v", spanEvents[1])
	}
	if spanEvents[2].TimestampNs != 0 || !spanEvents[2].HasDroppedAttrs || spanEvents[2].DroppedAttributesCount != 1 || len(spanEvents[2].Attributes) != 1 {
		t.Fatalf("AddEvent mismatch: %+v", spanEvents[2])
	}
	if len(spanEvents[3].Links) != 1 || spanEvents[3].Links[0].DroppedAttributesCount != 1 || len(spanEvents[3].Links[0].Attributes) != 1 {
		t.Fatalf("AddLink mismatch: %+v", spanEvents[3])
	}
	if spanEvents[4].TimestampNs != 0 {
		t.Fatalf("EndSpan pre-1970 timestamp not clamped to 0: got %d", spanEvents[4].TimestampNs)
	}

	// 3. Log pre-1970 timestamps clamped to 0 and DroppedAttributesCount recorded.
	lg := p.LoggerProvider().Logger("g08.logger")
	var rec log.Record
	rec.SetTimestamp(preEpoch)
	rec.SetObservedTimestamp(preEpoch)
	rec.SetSeverity(log.SeverityWarn)
	rec.SetBody(attribute.StringValue("hello"))
	rec.AddAttributes(
		attribute.String("ok", "yes"),
		attribute.String("bad", badUTF8),
	)
	lg.Emit(context.Background(), rec)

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
	if len(logs) != 1 {
		t.Fatalf("expected 1 log, got %d", len(logs))
	}
	if logs[0].TimeUnixNano != 0 || logs[0].ObservedTimeUnixNano != 0 {
		t.Fatalf("log pre-1970 timestamps not clamped to 0: ts=%d obs=%d", logs[0].TimeUnixNano, logs[0].ObservedTimeUnixNano)
	}
	if !logs[0].HasDroppedAttrs || logs[0].DroppedAttributesCount != 1 || len(logs[0].Attributes) != 1 {
		t.Fatalf("log dropped attrs mismatch: %+v", logs[0])
	}
}
