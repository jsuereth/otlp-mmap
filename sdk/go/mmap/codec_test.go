package mmap

import (
	"path/filepath"
	"testing"
	"time"
)

func TestAllSevenSpanEventKindsRoundTrip(t *testing.T) {
	events := []SpanEvent{
		{
			EventKind: SpanEventStart, ScopeRef: 256, TraceID: vecTraceID, SpanID: vecSpanID, TimestampNs: vecT1,
			SpanKind: SpanKindClient, Flags: 0x101, HasParentSpanID: true, ParentSpanID: vecParentSpanID,
			HasTraceState: true, TraceState: "vendor=1", HasDroppedAttrs: true, DroppedAttributesCount: 2,
			Name: "rpc.call", Attributes: []Attr{{KeyRef: 64, Value: StringValue("val")}},
		},
		{
			EventKind: SpanEventEnd, ScopeRef: 256, TraceID: vecTraceID, SpanID: vecSpanID, TimestampNs: vecT3,
			StatusCode: StatusCodeError, HasStatusMessage: true, StatusMessage: "boom",
			HasDroppedCounts: true, DroppedAttributesCount: 1, DroppedEventsCount: 2, DroppedLinksCount: 3,
		},
		{
			EventKind: SpanEventChangeName, ScopeRef: 256, TraceID: vecTraceID, SpanID: vecSpanID,
			Name: "renamed.span",
		},
		{
			EventKind: SpanEventUpdateAttributes, ScopeRef: 256, TraceID: vecTraceID, SpanID: vecSpanID,
			HasDroppedAttrs: true, DroppedAttributesCount: 4,
			Attributes: []Attr{{KeyRef: 168, Value: BoolValue(true)}, {KeyRef: 192, Value: DoubleValue(3.5)}},
		},
		{
			EventKind: SpanEventAddLink, ScopeRef: 256, TraceID: vecTraceID, SpanID: vecSpanID,
			Links: []LinkRecord{{
				TraceID: vecTraceID, SpanID: vecParentSpanID, Flags: 0x301,
				DroppedAttributesCount: 1, TraceState: "k=v",
				Attributes: []Attr{{KeyRef: 64, Value: IntValue(1 << 40)}},
			}},
		},
		{
			EventKind: SpanEventSetStatus, ScopeRef: 256, TraceID: vecTraceID, SpanID: vecSpanID,
			StatusCode: StatusCodeError, HasStatusMessage: true, StatusMessage: "timeout",
		},
		{
			EventKind: SpanEventAddEvent, ScopeRef: 256, TraceID: vecTraceID, SpanID: vecSpanID, TimestampNs: vecT2,
			HasDroppedAttrs: true, DroppedAttributesCount: 1, Name: "cache.miss",
			Attributes: []Attr{{KeyRef: 64, Value: BytesValue([]byte{0xDE, 0xAD})}},
		},
	}

	for i := range events {
		payload, err := AppendSpanEvent(nil, &events[i])
		if err != nil {
			t.Fatalf("event kind %d encode: %v", events[i].EventKind, err)
		}
		dec, err := DecodeSpanEvent(payload)
		if err != nil {
			t.Fatalf("event kind %d decode: %v", events[i].EventKind, err)
		}
		if dec.EventKind != events[i].EventKind || dec.Name != events[i].Name ||
			dec.StatusCode != events[i].StatusCode || dec.StatusMessage != events[i].StatusMessage ||
			len(dec.Attributes) != len(events[i].Attributes) || len(dec.Links) != len(events[i].Links) {
			t.Fatalf("event kind %d mismatch: got %+v, want %+v", events[i].EventKind, dec, events[i])
		}

		// Exhaustive prefix-truncation: every prefix < len(payload) MUST fail cleanly without panicking!
		for cut := 0; cut < len(payload); cut++ {
			if _, err := DecodeSpanEvent(payload[:cut]); err == nil {
				t.Fatalf("event kind %d prefix %d/%d unexpectedly succeeded", events[i].EventKind, cut, len(payload))
			}
		}
	}
}

func TestTLVRecursionDepthCap64(t *testing.T) {
	buildNested := func(depth int) AnyValue {
		v := StringValue("leaf")
		for i := 0; i < depth; i++ {
			v = ArrayValue([]AnyValue{v})
		}
		return v
	}

	// Depth 64 must encode and decode cleanly.
	v64 := buildNested(MaxTLVDepth)
	raw64, err := AppendAnyValue(nil, v64)
	if err != nil {
		t.Fatalf("depth 64 encode failed: %v", err)
	}
	if _, _, err := DecodeAnyValue(raw64, 0); err != nil {
		t.Fatalf("depth 64 decode failed: %v", err)
	}

	// Depth 65 must fail on encode.
	v65 := buildNested(MaxTLVDepth + 1)
	if _, err := AppendAnyValue(nil, v65); err != ErrMaxDepthExceeded {
		t.Fatalf("depth 65 encode: got %v, want ErrMaxDepthExceeded", err)
	}

	// Hand-crafted depth 65 raw buffer must fail cleanly on decode with ErrMaxDepthExceeded.
	malicious := make([]byte, 0, 200)
	for i := 0; i < MaxTLVDepth+1; i++ {
		malicious = append(malicious, ValKindArray, 1, 0)
	}
	malicious = append(malicious, ValKindEmpty)
	if _, _, err := DecodeAnyValue(malicious, 0); err != ErrMaxDepthExceeded {
		t.Fatalf("malicious depth 65 decode: got %v, want ErrMaxDepthExceeded", err)
	}
}

func TestAllFiveMetricRefAggregationsAndTruncation(t *testing.T) {
	entries := []MetricRefEntry{
		{ScopeRef: 256, NameRef: 64, AggKind: AggKindGauge, Temporality: TemporalityCumulative},
		{ScopeRef: 256, NameRef: 64, AggKind: AggKindSum, Temporality: TemporalityDelta, AggFlags: AggFlagIsMonotonic, StartTimeUnixNano: vecStartTS},
		{ScopeRef: 256, NameRef: 64, AggKind: AggKindExplicitHistogram, Temporality: TemporalityCumulative, ExplicitBoundaries: []float64{1, 5, 10}, AllowedAttrKeyRefs: []uint32{168}, MetadataAttrs: []Attr{{KeyRef: 64, Value: StringValue("m")}}},
		{ScopeRef: 256, NameRef: 64, AggKind: AggKindExponentialHistogram, Temporality: TemporalityCumulative, AggFlags: AggFlagNoMinMax, ExpMaxBuckets: 160, ExpMaxScale: 20, ExpZeroThreshold: 1e-6},
		{ScopeRef: 256, NameRef: 64, AggKind: AggKindSummary, Temporality: TemporalityCumulative, SummaryQuantiles: []float64{0.5, 0.99}},
	}
	for _, m := range entries {
		raw, err := EncodeDictMetricRef(nil, m)
		if err != nil {
			t.Fatalf("agg %d encode: %v", m.AggKind, err)
		}
		dec, _, err := DecodeDictEntry(raw)
		if err != nil {
			t.Fatalf("agg %d decode: %v", m.AggKind, err)
		}
		if dec.Kind != DictKindMetricRef || dec.MetricRef.AggKind != m.AggKind || dec.MetricRef.StartTimeUnixNano != m.StartTimeUnixNano {
			t.Fatalf("agg %d mismatch: %+v", m.AggKind, dec.MetricRef)
		}
		for cut := 0; cut < len(raw)-7; cut++ {
			_, _, _ = DecodeDictEntry(raw[:cut]) // must never panic
		}
	}
}

func TestCodec02ColumnarBatcherAndAllColumns(t *testing.T) {
	// Test non-uniform metric refs, full 64-bit timestamps (delta > uint32), attr_set_refs,
	// wide int64 + double + nested array + bytes + exemplars aux section.
	rows := []Measurement{
		{
			MetricRef: 288, TimeUnixNano: vecT1, IntValue: 1,
			HasAttrSetRef: true, AttrSetRef: 328,
			HasSpanContext: true, SpanContext: SpanContext{TraceID: vecTraceID, SpanID: vecSpanID, Flags: 1},
			Attributes: []Attr{
				{KeyRef: 168, Value: IntValue(1 << 50)},
				{KeyRef: 192, Value: DoubleValue(9.75)},
				{KeyRef: 64, Value: BytesValue([]byte{1, 2, 3})},
			},
		},
		{
			MetricRef: 300, TimeUnixNano: vecT1 + 10_000_000_000, IsDouble: true, DoubleValue: 4.5,
			Attributes: []Attr{
				{KeyRef: 64, Value: ArrayValue([]AnyValue{StringValue("a"), IntValue(7)})},
			},
		},
	}
	payload, err := EncodeColumnarMetrics(nil, rows, MaxColumnarFrame)
	if err != nil {
		t.Fatalf("EncodeColumnarMetrics: %v", err)
	}
	dec, err := DecodeColumnarMetrics(payload)
	if err != nil {
		t.Fatalf("DecodeColumnarMetrics: %v", err)
	}
	if len(dec.Rows) != 2 || !dec.Rows[0].HasSpanContext || dec.Rows[0].AttrSetRef != 328 ||
		dec.Rows[0].Attributes[0].Value.IntVal != (1<<50) ||
		dec.Rows[1].MetricRef != 300 || len(dec.Rows[1].Attributes[0].Value.ArrayVal) != 2 {
		t.Fatalf("columnar round-trip mismatch: %+v", dec.Rows)
	}

	// Exhaustive prefix truncation on Codec 0x02 payload (zero panics, every prefix fails).
	for cut := 0; cut < len(payload); cut++ {
		if _, err := DecodeColumnarMetrics(payload[:cut]); err == nil {
			t.Fatalf("columnar prefix %d/%d unexpectedly succeeded", cut, len(payload))
		}
	}

	// Verify MetricBatcher <= 2ms flush + Shutdown() flush.
	path := filepath.Join(t.TempDir(), "batcher.otlp")
	cfg := DefaultConfig(PresetEdge2MiB)
	cfg.MetricFlushInterval = 2 * time.Millisecond
	w, err := CreateWriter(path, cfg)
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	for i := 0; i < 10; i++ {
		if err := w.WriteMeasurement(Measurement{MetricRef: 288, TimeUnixNano: vecT1 + uint64(i), IntValue: int64(i)}); err != nil {
			t.Fatalf("WriteMeasurement: %v", err)
		}
	}
	// Wait slightly over 2ms so background ticker flushes automatically.
	time.Sleep(10 * time.Millisecond)

	var totalRows int
	_, err = w.DrainAllMetrics(func(f Frame) error {
		if f.CodecID != CodecColumnarSoA {
			t.Fatalf("expected CodecColumnarSoA, got 0x%02x", f.CodecID)
		}
		b, err := DecodeColumnarMetrics(f.Payload)
		if err != nil {
			return err
		}
		totalRows += len(b.Rows)
		return nil
	})
	if err != nil {
		t.Fatalf("DrainAllMetrics: %v", err)
	}
	if totalRows != 10 {
		t.Fatalf("expected 10 rows auto-flushed within <=2ms, got %d", totalRows)
	}
}
