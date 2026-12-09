package mmap

import (
	"bytes"
	"encoding/hex"
	"path/filepath"
	"strings"
	"testing"
)

// Shared constants from spec/CONFORMANCE_VECTORS.md.
const (
	vecStartTS uint64 = 1_700_000_000_000_000_000 // 0x1797_9CFE_362A_0000
	vecT1      uint64 = 1_700_000_001_000_000_000 // 0x1797_9CFE_71C4_CA00
	vecT2      uint64 = 1_700_000_001_000_500_000 // 0x1797_9CFE_71CC_6B20
	vecT3      uint64 = 1_700_000_001_001_000_000 // 0x1797_9CFE_71D4_0C40
)

var (
	vecTraceID      = [16]byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10}
	vecSpanID       = [8]byte{0xA1, 0xA2, 0xA3, 0xA4, 0xA5, 0xA6, 0xA7, 0xA8}
	vecParentSpanID = [8]byte{0xB1, 0xB2, 0xB3, 0xB4, 0xB5, 0xB6, 0xB7, 0xB8}
)

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	var b strings.Builder
	for _, r := range s {
		if (r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F') {
			b.WriteRune(r)
		}
	}
	out, err := hex.DecodeString(b.String())
	if err != nil {
		t.Fatalf("invalid hex literal: %v", err)
	}
	return out
}

func assertBytesEqual(t *testing.T, name string, got, want []byte) {
	t.Helper()
	if !bytes.Equal(got, want) {
		t.Fatalf("%s mismatch:\ngot  (%d B): %X\nwant (%d B): %X", name, len(got), got, len(want), want)
	}
}

// TestConformanceAll20Vectors verifies ALL 20 hex conformance vectors in
// spec/CONFORMANCE_VECTORS.md byte-for-byte for both encoding and decoding.
func TestConformanceAll20Vectors(t *testing.T) {
	// --- Vector 1: File Header (256 B) ---
	t.Run("Vector01_FileHeader", func(t *testing.T) {
		want := mustHex(t, `
			4F 54 4C 50 4D 4D 50 32 02 00 00 00 0B 00 00 00
			00 00 2A 36 FE 9C 97 17 00 01 00 00 00 00 00 00
			00 34 00 00 00 00 00 00 00 00 00 04 00 00 00 00
			08 07 06 05 04 03 02 01 92 10 00 00 00 00 00 00
			00 00 2A 36 FE 9C 97 17 01 00 00 00 00 00 00 00
		`+strings.Repeat("00 ", 176))
		if len(want) != FileHeaderSize {
			t.Fatalf("vector 1 length = %d, want 256", len(want))
		}
		h := FileHeader{
			Version:             2,
			FeatureFlags:        FeatureFutexWakeup | FeatureColumnarSoA | FeatureAttrSetDict,
			StartTimeUnixNano:   vecStartTS,
			LaneDirOffset:       256,
			DictOffset:          13312,
			MaxDictBytes:        67108864,
			FileGeneration:      0x0102030405060708,
			ProducerPID:         4242,
			ProducerHeartbeatNs: vecStartTS,
			ProducerState:       ProducerStateActive,
		}
		copy(h.Magic[:], MagicString)

		got := make([]byte, FileHeaderSize)
		if err := EncodeFileHeader(got, &h); err != nil {
			t.Fatalf("EncodeFileHeader: %v", err)
		}
		assertBytesEqual(t, "Vector 1 FileHeader", got, want)

		dec, err := DecodeFileHeader(want)
		if err != nil {
			t.Fatalf("DecodeFileHeader: %v", err)
		}
		if dec != h {
			t.Fatalf("DecodeFileHeader mismatch: got %+v, want %+v", dec, h)
		}
	})

	// --- Vector 2: Lane Descriptor (64 B) ---
	t.Run("Vector02_LaneDescriptor", func(t *testing.T) {
		want := mustHex(t, `
			01 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
			00 00 00 00 00 00 00 00 C0 01 00 00 00 00 00 00
			00 10 00 00 00 00 00 00 00 02 00 00 02 00 00 00
			00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
		`)
		d := LaneDescriptor{
			SignalKind:    1,
			NumSPSCShards: 0,
			MPSCOffset:    448,
			MPSCCapacity:  4096,
			MaxFrameSize:  512,
			DefaultCodec:  2,
		}
		if err := d.Validate(1); err != nil {
			t.Fatalf("LaneDescriptor.Validate: %v", err)
		}
		got := make([]byte, LaneDescriptorSize)
		if err := EncodeLaneDescriptor(got, &d); err != nil {
			t.Fatalf("EncodeLaneDescriptor: %v", err)
		}
		assertBytesEqual(t, "Vector 2 LaneDescriptor", got, want)

		dec, err := DecodeLaneDescriptor(want)
		if err != nil {
			t.Fatalf("DecodeLaneDescriptor: %v", err)
		}
		if dec != d {
			t.Fatalf("DecodeLaneDescriptor mismatch: got %+v, want %+v", dec, d)
		}
	})

	// --- Vectors 3..9: Dictionary v2 Kind 1 Strings ---
	dictStrings := []struct {
		name string
		ref  uint32
		str  string
		hex  string
	}{
		{"Vector03_DictStr_service_name", 64, "service.name", `
			14 00 00 00 01 00 00 00 73 65 72 76 69 63 65 2E
			6E 61 6D 65 00 00 00 00`},
		{"Vector04_DictStr_otlp_demo", 88, "otlp.demo", `
			11 00 00 00 01 00 00 00 6F 74 6C 70 2E 64 65 6D
			6F 00 00 00 00 00 00 00`},
		{"Vector05_DictStr_version", 112, "1.0.0", `
			0D 00 00 00 01 00 00 00 31 2E 30 2E 30 00 00 00`},
		{"Vector06_DictStr_metric_name", 128, "http.req.count", `
			16 00 00 00 01 00 00 00 68 74 74 70 2E 72 65 71
			2E 63 6F 75 6E 74 00 00`},
		{"Vector07_DictStr_unit", 152, "{req}", `
			0D 00 00 00 01 00 00 00 7B 72 65 71 7D 00 00 00`},
		{"Vector08_DictStr_http_method", 168, "http.method", `
			13 00 00 00 01 00 00 00 68 74 74 70 2E 6D 65 74
			68 6F 64 00 00 00 00 00`},
		{"Vector09_DictStr_http_status", 192, "http.status", `
			13 00 00 00 01 00 00 00 68 74 74 70 2E 73 74 61
			74 75 73 00 00 00 00 00`},
	}

	for _, tc := range dictStrings {
		t.Run(tc.name, func(t *testing.T) {
			want := mustHex(t, tc.hex)
			got := EncodeDictString(nil, tc.str)
			assertBytesEqual(t, tc.name, got, want)

			e, consumed, err := DecodeDictEntry(want)
			if err != nil {
				t.Fatalf("DecodeDictEntry: %v", err)
			}
			if consumed != len(want) || e.Kind != DictKindString || e.String != tc.str {
				t.Fatalf("decoded mismatch: kind=%d str=%q consumed=%d", e.Kind, e.String, consumed)
			}
		})
	}

	// --- Vector 10 (3b): Dictionary v2 Kind 2 Resource (ref=216, 40 B) ---
	t.Run("Vector10_DictResource", func(t *testing.T) {
		want := mustHex(t, `
			22 00 00 00 02 00 00 00 00 00 00 00 00 00 00 00
			01 00 00 00 81 40 00 00 00 08 63 68 65 63 6B 6F
			75 74 00 00 00 00 00 00
		`)
		r := ResourceEntry{
			SchemaURLRef:           0,
			DroppedAttributesCount: 0,
			Attributes: []Attr{
				{KeyRef: 64, Value: StringValue("checkout")},
			},
		}
		got, err := EncodeDictResource(nil, r)
		if err != nil {
			t.Fatalf("EncodeDictResource: %v", err)
		}
		assertBytesEqual(t, "Vector 3b Resource", got, want)

		e, consumed, err := DecodeDictEntry(want)
		if err != nil {
			t.Fatalf("DecodeDictEntry: %v", err)
		}
		if consumed != 40 || e.Kind != DictKindResource || len(e.Resource.Attributes) != 1 ||
			e.Resource.Attributes[0].KeyRef != 64 || e.Resource.Attributes[0].Value.StringVal != "checkout" {
			t.Fatalf("decoded Resource mismatch: %+v", e)
		}
	})

	// --- Vector 11 (3c): Dictionary v2 Kind 3 InstrumentationScope (ref=256, 32 B) ---
	t.Run("Vector11_DictScope", func(t *testing.T) {
		want := mustHex(t, `
			20 00 00 00 03 00 00 00 D8 00 00 00 58 00 00 00
			70 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
		`)
		sc := ScopeEntry{
			ResourceRef: 216,
			NameRef:     88,
			VersionRef:  112,
		}
		got, err := EncodeDictScope(nil, sc)
		if err != nil {
			t.Fatalf("EncodeDictScope: %v", err)
		}
		assertBytesEqual(t, "Vector 3c Scope", got, want)

		e, consumed, err := DecodeDictEntry(want)
		if err != nil {
			t.Fatalf("DecodeDictEntry: %v", err)
		}
		if consumed != 32 || e.Kind != DictKindScope || e.Scope.ResourceRef != 216 ||
			e.Scope.NameRef != 88 || e.Scope.VersionRef != 112 {
			t.Fatalf("decoded Scope mismatch: %+v", e)
		}
	})

	// --- Vector 12 (3d): Dictionary v2 Kind 4 MetricRef (ref=288, 40 B) ---
	t.Run("Vector12_DictMetricRef", func(t *testing.T) {
		want := mustHex(t, `
			28 00 00 00 04 00 00 00 00 01 00 00 80 00 00 00
			00 00 00 00 98 00 00 00 00 00 00 00 00 00 00 00
			02 02 01 00 00 00 00 00
		`)
		m := MetricRefEntry{
			ScopeRef:          256,
			NameRef:           128,
			DescriptionRef:    0,
			UnitRef:           152,
			StartTimeUnixNano: 0,
			AggKind:           AggKindSum,
			Temporality:       TemporalityCumulative,
			AggFlags:          AggFlagIsMonotonic,
		}
		got, err := EncodeDictMetricRef(nil, m)
		if err != nil {
			t.Fatalf("EncodeDictMetricRef: %v", err)
		}
		assertBytesEqual(t, "Vector 3d MetricRef", got, want)

		e, consumed, err := DecodeDictEntry(want)
		if err != nil {
			t.Fatalf("DecodeDictEntry: %v", err)
		}
		if consumed != 40 || e.Kind != DictKindMetricRef || e.MetricRef.ScopeRef != 256 ||
			e.MetricRef.NameRef != 128 || e.MetricRef.UnitRef != 152 ||
			e.MetricRef.AggKind != AggKindSum || e.MetricRef.Temporality != TemporalityCumulative ||
			e.MetricRef.AggFlags != AggFlagIsMonotonic {
			t.Fatalf("decoded MetricRef mismatch: %+v", e)
		}
	})

	// --- Vector 13 (3e): Dictionary v2 Kind 5 AttributeSet (ref=328, 32 B) ---
	t.Run("Vector13_DictAttributeSet", func(t *testing.T) {
		want := mustHex(t, `
			1E 00 00 00 05 00 00 00 02 00 00 00 81 A8 00 00
			00 03 47 45 54 04 C0 00 00 00 C8 00 00 00 00 00
		`)
		as := AttributeSetEntry{
			Attributes: []Attr{
				{KeyRef: 168, Value: StringValue("GET")},
				{KeyRef: 192, Value: IntValue(200)},
			},
		}
		got, err := EncodeDictAttributeSet(nil, as)
		if err != nil {
			t.Fatalf("EncodeDictAttributeSet: %v", err)
		}
		assertBytesEqual(t, "Vector 3e AttributeSet", got, want)

		e, consumed, err := DecodeDictEntry(want)
		if err != nil {
			t.Fatalf("DecodeDictEntry: %v", err)
		}
		if consumed != 32 || e.Kind != DictKindAttributeSet || len(e.AttributeSet.Attributes) != 2 ||
			e.AttributeSet.Attributes[0].Value.StringVal != "GET" ||
			e.AttributeSet.Attributes[1].Value.IntVal != 200 {
			t.Fatalf("decoded AttributeSet mismatch: %+v", e)
		}
	})

	// --- Vector 14 (4a): Codec 0x01 Measurement with attr_set_ref (40 B) ---
	t.Run("Vector14_Codec01_MeasurementAttrSetRef", func(t *testing.T) {
		want := mustHex(t, `
			24 00 00 00 01 01 00 00 04 00 00 00 20 01 00 00
			00 CA C4 71 FE 9C 97 17 2A 00 00 00 00 00 00 00
			48 01 00 00 00 00 00 00
		`)
		m := Measurement{
			MetricRef:     288,
			TimeUnixNano:  vecT1,
			IsDouble:      false,
			IntValue:      42,
			HasAttrSetRef: true,
			AttrSetRef:    328,
		}
		payload, err := AppendMeasurement(nil, &m)
		if err != nil {
			t.Fatalf("AppendMeasurement: %v", err)
		}
		got := WrapFrame(nil, CodecCompactBinary, SignalMetrics, payload)
		assertBytesEqual(t, "Vector 4a Measurement", got, want)

		frame, consumed, err := UnwrapFrame(want)
		if err != nil || consumed != 40 || frame.CodecID != CodecCompactBinary || frame.SignalKind != SignalMetrics {
			t.Fatalf("UnwrapFrame: frame=%+v consumed=%d err=%v", frame, consumed, err)
		}
		dec, err := DecodeMeasurement(frame.Payload)
		if err != nil {
			t.Fatalf("DecodeMeasurement: %v", err)
		}
		if dec.MetricRef != 288 || dec.TimeUnixNano != vecT1 || dec.IntValue != 42 || !dec.HasAttrSetRef || dec.AttrSetRef != 328 {
			t.Fatalf("DecodeMeasurement mismatch: %+v", dec)
		}
	})

	// --- Vector 15 (4b): Codec 0x01 Measurement Double + 2 inline TLV attrs (56 B) ---
	t.Run("Vector15_Codec01_MeasurementDoubleInlineAttrs", func(t *testing.T) {
		want := mustHex(t, `
			32 00 00 00 01 01 00 00 01 02 00 00 20 01 00 00
			00 CA C4 71 FE 9C 97 17 00 00 00 00 00 80 2C 40
			81 A8 00 00 00 03 47 45 54 04 C0 00 00 00 C8 00
			00 00 00 00 00 00 00 00
		`)
		m := Measurement{
			MetricRef:    288,
			TimeUnixNano: vecT1,
			IsDouble:     true,
			DoubleValue:  14.25,
			Attributes: []Attr{
				{KeyRef: 168, Value: StringValue("GET")},
				{KeyRef: 192, Value: IntValue(200)},
			},
		}
		payload, err := AppendMeasurement(nil, &m)
		if err != nil {
			t.Fatalf("AppendMeasurement: %v", err)
		}
		got := WrapFrame(nil, CodecCompactBinary, SignalMetrics, payload)
		assertBytesEqual(t, "Vector 4b Measurement", got, want)

		frame, consumed, err := UnwrapFrame(want)
		if err != nil || consumed != 56 {
			t.Fatalf("UnwrapFrame: consumed=%d err=%v", consumed, err)
		}
		dec, err := DecodeMeasurement(frame.Payload)
		if err != nil {
			t.Fatalf("DecodeMeasurement: %v", err)
		}
		if !dec.IsDouble || dec.DoubleValue != 14.25 || len(dec.Attributes) != 2 ||
			dec.Attributes[0].Value.StringVal != "GET" || dec.Attributes[1].Value.IntVal != 200 {
			t.Fatalf("DecodeMeasurement mismatch: %+v", dec)
		}
	})

	// --- Vector 16 (5a): Codec 0x01 StartSpan (80 B) ---
	t.Run("Vector16_Codec01_StartSpan", func(t *testing.T) {
		want := mustHex(t, `
			50 00 00 00 01 02 00 00 01 01 01 00 00 01 00 00
			01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
			A1 A2 A3 A4 A5 A6 A7 A8 00 CA C4 71 FE 9C 97 17
			02 00 00 00 01 00 00 00 B1 B2 B3 B4 B5 B6 B7 B8
			05 00 47 45 54 20 2F 81 A8 00 00 00 03 47 45 54
		`)
		ev := SpanEvent{
			EventKind:       SpanEventStart,
			ScopeRef:        256,
			TraceID:         vecTraceID,
			SpanID:          vecSpanID,
			TimestampNs:     vecT1,
			SpanKind:        SpanKindServer,
			Flags:           1,
			HasParentSpanID: true,
			ParentSpanID:    vecParentSpanID,
			Name:            "GET /",
			Attributes: []Attr{
				{KeyRef: 168, Value: StringValue("GET")},
			},
		}
		payload, err := AppendSpanEvent(nil, &ev)
		if err != nil {
			t.Fatalf("AppendSpanEvent: %v", err)
		}
		got := WrapFrame(nil, CodecCompactBinary, SignalTraces, payload)
		assertBytesEqual(t, "Vector 5a StartSpan", got, want)

		frame, consumed, err := UnwrapFrame(want)
		if err != nil || consumed != 80 {
			t.Fatalf("UnwrapFrame: consumed=%d err=%v", consumed, err)
		}
		dec, err := DecodeSpanEvent(frame.Payload)
		if err != nil {
			t.Fatalf("DecodeSpanEvent: %v", err)
		}
		if dec.EventKind != SpanEventStart || dec.Name != "GET /" || !dec.HasParentSpanID ||
			dec.ParentSpanID != vecParentSpanID || dec.SpanKind != SpanKindServer || dec.Flags != 1 ||
			len(dec.Attributes) != 1 || dec.Attributes[0].Value.StringVal != "GET" {
			t.Fatalf("DecodeSpanEvent mismatch: %+v", dec)
		}
	})

	// --- Vector 17 (5b): Codec 0x01 AddEvent (64 B) ---
	t.Run("Vector17_Codec01_AddEvent", func(t *testing.T) {
		want := mustHex(t, `
			40 00 00 00 01 02 00 00 07 00 01 00 00 01 00 00
			01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
			A1 A2 A3 A4 A5 A6 A7 A8 20 6B CC 71 FE 9C 97 17
			05 00 64 62 2E 6F 6B 04 C0 00 00 00 C8 00 00 00
		`)
		ev := SpanEvent{
			EventKind:   SpanEventAddEvent,
			ScopeRef:    256,
			TraceID:     vecTraceID,
			SpanID:      vecSpanID,
			TimestampNs: vecT2,
			Name:        "db.ok",
			Attributes: []Attr{
				{KeyRef: 192, Value: IntValue(200)},
			},
		}
		payload, err := AppendSpanEvent(nil, &ev)
		if err != nil {
			t.Fatalf("AppendSpanEvent: %v", err)
		}
		got := WrapFrame(nil, CodecCompactBinary, SignalTraces, payload)
		assertBytesEqual(t, "Vector 5b AddEvent", got, want)

		frame, consumed, err := UnwrapFrame(want)
		if err != nil || consumed != 64 {
			t.Fatalf("UnwrapFrame: consumed=%d err=%v", consumed, err)
		}
		dec, err := DecodeSpanEvent(frame.Payload)
		if err != nil {
			t.Fatalf("DecodeSpanEvent: %v", err)
		}
		if dec.EventKind != SpanEventAddEvent || dec.Name != "db.ok" || dec.TimestampNs != vecT2 ||
			len(dec.Attributes) != 1 || dec.Attributes[0].Value.IntVal != 200 {
			t.Fatalf("DecodeSpanEvent mismatch: %+v", dec)
		}
	})

	// --- Vector 18 (5c): Codec 0x01 EndSpan (56 B) ---
	t.Run("Vector18_Codec01_EndSpan", func(t *testing.T) {
		want := mustHex(t, `
			34 00 00 00 01 02 00 00 02 00 00 00 00 01 00 00
			01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
			A1 A2 A3 A4 A5 A6 A7 A8 40 0C D4 71 FE 9C 97 17
			01 00 00 00 00 00 00 00
		`)
		ev := SpanEvent{
			EventKind:   SpanEventEnd,
			ScopeRef:    256,
			TraceID:     vecTraceID,
			SpanID:      vecSpanID,
			TimestampNs: vecT3,
			StatusCode:  StatusCodeOK,
		}
		payload, err := AppendSpanEvent(nil, &ev)
		if err != nil {
			t.Fatalf("AppendSpanEvent: %v", err)
		}
		got := WrapFrame(nil, CodecCompactBinary, SignalTraces, payload)
		assertBytesEqual(t, "Vector 5c EndSpan", got, want)

		frame, consumed, err := UnwrapFrame(want)
		if err != nil || consumed != 56 {
			t.Fatalf("UnwrapFrame: consumed=%d err=%v", consumed, err)
		}
		dec, err := DecodeSpanEvent(frame.Payload)
		if err != nil {
			t.Fatalf("DecodeSpanEvent: %v", err)
		}
		if dec.EventKind != SpanEventEnd || dec.TimestampNs != vecT3 || dec.StatusCode != StatusCodeOK {
			t.Fatalf("DecodeSpanEvent mismatch: %+v", dec)
		}
	})

	// --- Vector 19 (6): Codec 0x01 LogEvent (88 B) ---
	t.Run("Vector19_Codec01_LogEvent", func(t *testing.T) {
		want := mustHex(t, `
			52 00 00 00 01 03 00 00 1D 09 01 00 00 01 00 00
			00 CA C4 71 FE 9C 97 17 64 CA C4 71 FE 9C 97 17
			01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
			A1 A2 A3 A4 A5 A6 A7 A8 01 00 00 00 04 00 49 4E
			46 4F 81 05 68 65 6C 6C 6F 04 C0 00 00 00 C8 00
			00 00 00 00 00 00 00 00
		`)
		ev := LogEvent{
			ScopeRef:             256,
			TimeUnixNano:         vecT1,
			SeverityNumber:       9,
			HasObservedTS:        true,
			ObservedTimeUnixNano: vecT1 + 100,
			HasSpanContext:       true,
			SpanContext:          SpanContext{TraceID: vecTraceID, SpanID: vecSpanID, Flags: 1},
			HasSeverityText:      true,
			SeverityText:         "INFO",
			HasBody:              true,
			Body:                 StringValue("hello"),
			Attributes: []Attr{
				{KeyRef: 192, Value: IntValue(200)},
			},
		}
		payload, err := AppendLogEvent(nil, &ev)
		if err != nil {
			t.Fatalf("AppendLogEvent: %v", err)
		}
		got := WrapFrame(nil, CodecCompactBinary, SignalLogs, payload)
		assertBytesEqual(t, "Vector 6 LogEvent", got, want)

		frame, consumed, err := UnwrapFrame(want)
		if err != nil || consumed != 88 {
			t.Fatalf("UnwrapFrame: consumed=%d err=%v", consumed, err)
		}
		dec, err := DecodeLogEvent(frame.Payload)
		if err != nil {
			t.Fatalf("DecodeLogEvent: %v", err)
		}
		if dec.SeverityNumber != 9 || dec.ObservedTimeUnixNano != vecT1+100 ||
			dec.SeverityText != "INFO" || dec.Body.StringVal != "hello" ||
			dec.SpanContext.TraceID != vecTraceID || dec.SpanContext.SpanID != vecSpanID ||
			len(dec.Attributes) != 1 || dec.Attributes[0].Value.IntVal != 200 {
			t.Fatalf("DecodeLogEvent mismatch: %+v", dec)
		}
	})

	// --- Vector 20 (7): Codec 0x02 Columnar SoA Metrics Batch N=2 (120 B) ---
	t.Run("Vector20_Codec02_ColumnarSoAMetrics", func(t *testing.T) {
		want := mustHex(t, `
			71 00 00 00 02 01 00 00 02 00 03 00 20 01 00 00
			00 CA C4 71 FE 9C 97 17 04 00 00 00 03 00 00 00
			00 00 00 00 00 00 00 00 0A 00 00 00 00 00 00 00
			00 00 00 00 00 00 04 40 00 00 00 00 E8 03 00 00
			00 01 00 00 A8 00 00 00 C0 00 00 00 A8 00 00 00
			C0 00 00 00 00 00 03 00 C8 00 00 00 00 00 03 00
			C9 00 00 00 00 00 02 00 04 00 01 04 01 04 47 45
			54 00 00 00 00 00 00 00
		`)
		rows := []Measurement{
			{
				MetricRef:    288,
				TimeUnixNano: vecT1,
				IsDouble:     false,
				IntValue:     10,
				Attributes: []Attr{
					{KeyRef: 168, Value: StringValue("GET")},
					{KeyRef: 192, Value: IntValue(200)},
				},
			},
			{
				MetricRef:    288,
				TimeUnixNano: vecT1 + 1000,
				IsDouble:     true,
				DoubleValue:  2.5,
				Attributes: []Attr{
					{KeyRef: 168, Value: StringValue("GET")},
					{KeyRef: 192, Value: IntValue(201)},
				},
			},
		}
		payload, err := EncodeColumnarMetrics(nil, rows, MaxColumnarFrame)
		if err != nil {
			t.Fatalf("EncodeColumnarMetrics: %v", err)
		}
		got := WrapFrame(nil, CodecColumnarSoA, SignalMetrics, payload)
		assertBytesEqual(t, "Vector 7 ColumnarSoA", got, want)

		frame, consumed, err := UnwrapFrame(want)
		if err != nil || consumed != 120 || frame.CodecID != CodecColumnarSoA || frame.SignalKind != SignalMetrics {
			t.Fatalf("UnwrapFrame: frame=%+v consumed=%d err=%v", frame, consumed, err)
		}
		batch, err := DecodeColumnarMetrics(frame.Payload)
		if err != nil {
			t.Fatalf("DecodeColumnarMetrics: %v", err)
		}
		if len(batch.Rows) != 2 {
			t.Fatalf("row count = %d, want 2", len(batch.Rows))
		}
		if batch.Rows[0].IntValue != 10 || batch.Rows[0].TimeUnixNano != vecT1 ||
			batch.Rows[1].DoubleValue != 2.5 || batch.Rows[1].TimeUnixNano != vecT1+1000 ||
			batch.Rows[0].Attributes[0].Value.StringVal != "GET" ||
			batch.Rows[1].Attributes[1].Value.IntVal != 201 {
			t.Fatalf("decoded batch mismatch: %+v", batch.Rows)
		}
	})
}

// TestConformanceLiveMMapLayout verifies that CreateWriter with the minimal S=0
// 4 KiB layout produces the exact FileHeader (Vector 1), LaneDescriptor (Vector 2),
// and coherent Dictionary v2 offsets (end=360, num_entries=11, Vector 3a-3e) on disk.
func TestConformanceLiveMMapLayout(t *testing.T) {
	path := filepath.Join(t.TempDir(), "conformance.otlp")
	cfg := Config{
		Metrics:               LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 512, DefaultCodec: 2},
		Traces:                LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 512, DefaultCodec: 1},
		Logs:                  LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 512, DefaultCodec: 1},
		InitialDictCapacity:   4096,
		MaxDictBytes:          67108864,
		EnableFutexWakeup:     true,
		EnableColumnarMetrics: true,
		EnableAttrSetDict:     true,
		StartTimeUnixNano:     vecStartTS,
		FileGeneration:        0x0102030405060708,
		ProducerPID:           4242,
		HeartbeatInterval:     0, // keep heartbeat pinned to vecStartTS for exact header check
	}
	w, err := CreateWriter(path, cfg)
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	if w.Header().DictOffset != 13312 {
		t.Fatalf("DictOffset = %d, want 13312", w.Header().DictOffset)
	}

	// Verify live FileHeader bytes match Vector 1 byte-for-byte.
	wantHdr := mustHex(t, `
		4F 54 4C 50 4D 4D 50 32 02 00 00 00 0B 00 00 00
		00 00 2A 36 FE 9C 97 17 00 01 00 00 00 00 00 00
		00 34 00 00 00 00 00 00 00 00 00 04 00 00 00 00
		08 07 06 05 04 03 02 01 92 10 00 00 00 00 00 00
		00 00 2A 36 FE 9C 97 17 01 00 00 00 00 00 00 00
	`+strings.Repeat("00 ", 176))
	assertBytesEqual(t, "live FileHeader", w.mmapBuf[:FileHeaderSize], wantHdr)

	// Verify live Metrics LaneDescriptor matches Vector 2 byte-for-byte.
	wantLane := mustHex(t, `
		01 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
		00 00 00 00 00 00 00 00 C0 01 00 00 00 00 00 00
		00 10 00 00 00 00 00 00 00 02 00 00 02 00 00 00
		00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
	`)
	assertBytesEqual(t, "live Metrics LaneDescriptor", w.mmapBuf[256:320], wantLane)

	// Append all 11 entries of Vector 3 in order and verify exact refs & dict end = 360.
	d := w.Dict()
	rServiceName, _ := d.InternString("service.name")
	rScopeName, _ := d.InternString("otlp.demo")
	rVersion, _ := d.InternString("1.0.0")
	rMetricName, _ := d.InternString("http.req.count")
	rUnit, _ := d.InternString("{req}")
	rMethod, _ := d.InternString("http.method")
	rStatus, _ := d.InternString("http.status")

	rRes, _ := d.WriteResource(ResourceEntry{
		Attributes: []Attr{{KeyRef: uint64(rServiceName), Value: StringValue("checkout")}},
	})
	rScope, _ := d.WriteScope(ScopeEntry{
		ResourceRef: rRes, NameRef: rScopeName, VersionRef: rVersion,
	})
	rMetric, _ := d.WriteMetricRef(MetricRefEntry{
		ScopeRef: rScope, NameRef: rMetricName, UnitRef: rUnit,
		AggKind: AggKindSum, Temporality: TemporalityCumulative, AggFlags: AggFlagIsMonotonic,
	})
	rAttrSet, _ := d.InternAttributeSet([]Attr{
		{KeyRef: uint64(rStatus), Value: IntValue(200)}, // intentionally unsorted to test canonical sorting!
		{KeyRef: uint64(rMethod), Value: StringValue("GET")},
	})

	wantRefs := map[string][2]uint32{
		"service.name":   {rServiceName, 64},
		"otlp.demo":      {rScopeName, 88},
		"1.0.0":          {rVersion, 112},
		"http.req.count": {rMetricName, 128},
		"{req}":          {rUnit, 152},
		"http.method":    {rMethod, 168},
		"http.status":    {rStatus, 192},
		"Resource":       {rRes, 216},
		"Scope":          {rScope, 256},
		"MetricRef":      {rMetric, 288},
		"AttributeSet":   {rAttrSet, 328},
	}
	for label, pair := range wantRefs {
		if pair[0] != pair[1] {
			t.Fatalf("dict ref %s = %d, want %d", label, pair[0], pair[1])
		}
	}
	if d.End() != 360 || d.NumEntries() != 11 {
		t.Fatalf("dict end=%d num_entries=%d, want 360, 11", d.End(), d.NumEntries())
	}
}
