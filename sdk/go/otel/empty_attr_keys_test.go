package otel

import (
	"context"
	"path/filepath"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
)

func resolveAttrKeys(t *testing.T, dict *mmap.Dictionary, attrs []mmap.Attr) map[string]mmap.AnyValue {
	t.Helper()
	out := make(map[string]mmap.AnyValue, len(attrs))
	for _, a := range attrs {
		if a.KeyRef == 0 {
			out[""] = a.Value
			continue
		}
		entry, err := dict.ReadEntry(uint32(a.KeyRef))
		if err != nil {
			t.Fatalf("ReadEntry(%d): %v", a.KeyRef, err)
		}
		out[entry.String] = a.Value
	}
	return out
}

func TestDropEmptyAttributeKeysAcrossAllSignals(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty-attr-keys.otlp")
	p, err := NewProvider(
		path,
		WithPreset(mmap.PresetEdge2MiB),
		WithResourceAttributes(
			attribute.String("service.name", "empty-key-go"),
			attribute.String("", "drop-resource"),
			attribute.String("res.empty_val", ""),
		),
		WithObservableInterval(0),
	)
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	ctx := context.Background()
	dict := p.Writer().Dict()

	// 1. Resource attributes
	resEntry, err := dict.ReadEntry(p.resourceRef)
	if err != nil {
		t.Fatalf("ReadEntry(resource): %v", err)
	}
	resMap := resolveAttrKeys(t, dict, resEntry.Resource.Attributes)
	if _, exists := resMap[""]; exists {
		t.Fatalf("Resource must drop empty attribute key, got %+v", resMap)
	}
	if v, ok := resMap["res.empty_val"]; !ok || v.Kind != mmap.ValKindString || v.StringVal != "" {
		t.Fatalf("Resource must preserve empty string value, got %+v", v)
	}

	// 2. Scope + Span + Span Event + Span Link
	tr := p.TracerProvider().Tracer(
		"scope.empty",
		trace.WithInstrumentationAttributes(
			attribute.String("", "drop-scope"),
			attribute.String("scope.empty_val", ""),
		),
	)
	linkSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
	})
	_, sp := tr.Start(ctx, "op.empty_keys",
		trace.WithAttributes(
			attribute.String("", "drop-start"),
			attribute.String("start.empty_val", ""),
		),
		trace.WithLinks(trace.Link{
			SpanContext: linkSC,
			Attributes: []attribute.KeyValue{
				attribute.String("", "drop-link"),
				attribute.String("link.empty_val", ""),
			},
		}),
	)
	sp.SetAttributes(attribute.String("", "drop-only"))
	sp.SetAttributes(
		attribute.String("", "drop-update"),
		attribute.String("update.empty_val", ""),
	)
	sp.AddEvent("ev", trace.WithAttributes(
		attribute.String("", "drop-event"),
		attribute.String("ev.empty_val", ""),
	))
	sp.End()

	// 3. Metrics (sync + async)
	m := p.MeterProvider().Meter("meter.empty")
	c, err := m.Int64Counter("go.empty.counter")
	if err != nil {
		t.Fatalf("Int64Counter: %v", err)
	}
	c.Add(ctx, 3, metric.WithAttributes(attribute.String("", "drop-only")))
	c.Add(ctx, 5, metric.WithAttributes(
		attribute.String("", "drop-metric"),
		attribute.String("metric.empty_val", ""),
	))

	// 4. Logs (top-level empty key dropped, empty value kept, nested Map empty key preserved)
	lg := p.LoggerProvider().Logger("logger.empty")
	var rec log.Record
	rec.SetSeverity(log.SeverityInfo)
	rec.SetBody(attribute.MapValue(
		attribute.String("", "nested-empty-key-ok"),
		attribute.String("inner", ""),
	))
	rec.AddAttributes(
		attribute.String("", "drop-log"),
		attribute.String("log.empty_val", ""),
	)
	lg.Emit(ctx, rec)

	if err := p.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Verify Traces & Scope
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
	if len(spanEvents) == 0 {
		t.Fatalf("expected span events")
	}
	scopeEntry, err := dict.ReadEntry(spanEvents[0].ScopeRef)
	if err != nil {
		t.Fatalf("ReadEntry(scope): %v", err)
	}
	if scopeEntry.Scope.DroppedAttributesCount != 0 {
		t.Fatalf("scope dropped_attributes_count = %d, want 0", scopeEntry.Scope.DroppedAttributesCount)
	}
	scopeMap := resolveAttrKeys(t, dict, scopeEntry.Scope.Attributes)
	if len(scopeMap) != 1 || scopeMap["scope.empty_val"].StringVal != "" {
		t.Fatalf("unexpected scope attributes: %+v", scopeMap)
	}

	var sawStart, sawUpdate, sawEvent, sawLink bool
	for _, ev := range spanEvents {
		if ev.DroppedAttributesCount != 0 {
			t.Fatalf("span event kind=%d dropped_attributes_count=%d, want 0", ev.EventKind, ev.DroppedAttributesCount)
		}
		switch ev.EventKind {
		case mmap.SpanEventStart:
			sawStart = true
			am := resolveAttrKeys(t, dict, ev.Attributes)
			if len(am) != 1 || am["start.empty_val"].StringVal != "" {
				t.Fatalf("unexpected StartSpan attrs: %+v", am)
			}
		case mmap.SpanEventUpdateAttributes:
			sawUpdate = true
			am := resolveAttrKeys(t, dict, ev.Attributes)
			if len(am) != 1 || am["update.empty_val"].StringVal != "" {
				t.Fatalf("unexpected UpdateAttributes attrs: %+v", am)
			}
		case mmap.SpanEventAddEvent:
			sawEvent = true
			am := resolveAttrKeys(t, dict, ev.Attributes)
			if len(am) != 1 || am["ev.empty_val"].StringVal != "" {
				t.Fatalf("unexpected AddEvent attrs: %+v", am)
			}
		case mmap.SpanEventAddLink:
			sawLink = true
			if len(ev.Links) != 1 || ev.Links[0].DroppedAttributesCount != 0 {
				t.Fatalf("unexpected AddLink: %+v", ev.Links)
			}
			am := resolveAttrKeys(t, dict, ev.Links[0].Attributes)
			if len(am) != 1 || am["link.empty_val"].StringVal != "" {
				t.Fatalf("unexpected Link attrs: %+v", am)
			}
		}
	}
	if !sawStart || !sawUpdate || !sawEvent || !sawLink {
		t.Fatalf("missing expected span events: start=%v update=%v event=%v link=%v", sawStart, sawUpdate, sawEvent, sawLink)
	}

	// Verify Metrics
	var rows []mmap.Measurement
	_, err = p.Writer().DrainAllMetrics(func(f mmap.Frame) error {
		if f.CodecID == mmap.CodecColumnarSoA {
			b, err := mmap.DecodeColumnarMetrics(f.Payload)
			if err != nil {
				return err
			}
			rows = append(rows, b.Rows...)
		} else {
			dm, err := mmap.DecodeMeasurement(f.Payload)
			if err != nil {
				return err
			}
			rows = append(rows, dm)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("DrainAllMetrics: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("expected 2 metric rows, got %d", len(rows))
	}
	if rows[0].HasAttrSetRef || len(rows[0].Attributes) != 0 {
		t.Fatalf("row 0 (empty-key-only) should have zero attrs, got %+v", rows[0])
	}
	if !rows[1].HasAttrSetRef || rows[1].AttrSetRef == 0 {
		t.Fatalf("row 1 should use interned attr_set_ref, got %+v", rows[1])
	}
	asetEntry, err := dict.ReadEntry(rows[1].AttrSetRef)
	if err != nil {
		t.Fatalf("ReadEntry(attr_set): %v", err)
	}
	asetMap := resolveAttrKeys(t, dict, asetEntry.AttributeSet.Attributes)
	if len(asetMap) != 1 || asetMap["metric.empty_val"].StringVal != "" {
		t.Fatalf("unexpected metric AttributeSet attrs: %+v", asetMap)
	}

	// Verify Logs + nested Map body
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
	if logs[0].DroppedAttributesCount != 0 {
		t.Fatalf("log dropped_attributes_count = %d, want 0", logs[0].DroppedAttributesCount)
	}
	logMap := resolveAttrKeys(t, dict, logs[0].Attributes)
	if len(logMap) != 1 || logMap["log.empty_val"].StringVal != "" {
		t.Fatalf("unexpected log attributes: %+v", logMap)
	}
	if !logs[0].HasBody || logs[0].Body.Kind != mmap.ValKindKVList {
		t.Fatalf("expected KvList log body, got %+v", logs[0].Body)
	}
	bodyMap := resolveAttrKeys(t, dict, logs[0].Body.KVListVal)
	if v, ok := bodyMap[""]; !ok || v.StringVal != "nested-empty-key-ok" {
		t.Fatalf("nested Map log body must preserve empty key, got %+v", bodyMap)
	}
}
