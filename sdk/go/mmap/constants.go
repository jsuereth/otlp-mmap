// Package mmap implements the OTLP-MMAP v2 shared-memory binary transport,
// hybrid SPSC/Aeron-MPSC ring buffers, pure-binary Dictionary v2, and wire
// codecs (0x01 Single-Record Compact Binary and 0x02 Columnar SoA) in pure Go
// without cgo or protobuf dependencies.
package mmap

import (
	"errors"
	"math/bits"
	"time"
)

// Protocol identity and structural constants defined in spec/OTLP_MMAP_SPEC.md.
const (
	MagicString = "OTLPMMP2"
	Version     = uint32(2)

	FileHeaderSize     = 256
	LaneDirOffset      = 256
	LaneDescriptorSize = 64
	NumLanes           = 3
	LaneDirSize        = NumLanes * LaneDescriptorSize // 192
	FirstLaneOffset    = FileHeaderSize + LaneDirSize  // 448 (0x01C0)

	SPSCShardHeaderSize = 128
	MPSCShardHeaderSize = 192
	StagingSlabSize     = 4096
	FrameEnvelopeSize   = 8

	DictHeaderSize        = 64
	DictEntryEnvelopeSize = 8
	DictFirstEntryOffset  = 64

	DefaultMaxDictBytes        = uint64(64 * 1024 * 1024) // 64 MiB
	DefaultInitialDictCapacity = uint64(256 * 1024)       // 256 KiB
	DefaultTombstoneTimeoutMs  = uint32(50)
	DefaultMaxStringCache      = 16384
	DefaultMaxAttrSetCache     = 16384
	DefaultDictLockTimeout     = 100 * time.Millisecond

	MinShardCapacity = uint64(4096)
	MinMaxFrameSize  = uint32(64)
	MaxSPSCShards    = uint32(63)
	MaxColumnarRows  = 256
	MaxColumnarAttrs = 4096
	MaxColumnarFrame = 8192
	MaxTLVDepth      = 64
	DefaultSingleMax = uint32(4096)
	DefaultSoAMax    = uint32(8192)
)

// Feature flags in FileHeader.FeatureFlags (Spec §4.1).
const (
	FeatureFutexWakeup        uint32 = 1 << 0 // 0x0000_0001
	FeatureColumnarSoA        uint32 = 1 << 1 // 0x0000_0002
	FeatureMmapStagedSoA      uint32 = 1 << 2 // 0x0000_0004
	FeatureAttrSetDict        uint32 = 1 << 3 // 0x0000_0008
	FeatureUDSDoorbell        uint32 = 1 << 4 // 0x0000_0010
	FeatureBackpressureWakeup uint32 = 1 << 5 // 0x0000_0020
	FeatureFilePriority       uint32 = 1 << 6 // 0x0000_0040
	FeatureValidMask          uint32 = 0x0000_007F
)

// ProducerState lifecycle values in FileHeader CL1 (Spec §3.1, §4).
const (
	ProducerStateInit     uint32 = 0
	ProducerStateActive   uint32 = 1
	ProducerStateDraining uint32 = 2
	ProducerStateClosed   uint32 = 3
)

// WaitState values in FileHeader CL2 (Spec §10.1).
const (
	WaitStateRunning  uint32 = 0
	WaitStateSleeping uint32 = 1
)

// SignalKind identifies the three signal-isolated lanes (Spec §5, §7.1).
const (
	SignalPadding uint8 = 0
	SignalMetrics uint8 = 1
	SignalTraces  uint8 = 2
	SignalLogs    uint8 = 3
)

// CodecID identifies the wire payload format in the 8-byte frame envelope (Spec §7.1).
const (
	CodecCompactBinary uint8 = 0x01
	CodecColumnarSoA   uint8 = 0x02
	CodecLegacyProto   uint8 = 0x03
	CodecPadding       uint8 = 0xFF
)

// Dictionary v2 entry kinds (Spec §9.2, §9.3).
const (
	DictKindString       uint8 = 1
	DictKindResource     uint8 = 2
	DictKindScope        uint8 = 3
	DictKindMetricRef    uint8 = 4
	DictKindAttributeSet uint8 = 5
)

// TLV AnyValue / TlvAttr value kinds (Spec §7.2.C, §7.2.D, §8.2.C).
const (
	ValKindEmpty      uint8 = 0
	ValKindString     uint8 = 1
	ValKindBoolFalse  uint8 = 2
	ValKindBoolTrue   uint8 = 3
	ValKindInt32      uint8 = 4
	ValKindInt64      uint8 = 5
	ValKindDouble     uint8 = 6
	ValKindBytes      uint8 = 7
	ValKindValueRef32 uint8 = 8
	ValKindValueRef64 uint8 = 9
	ValKindArray      uint8 = 10
	ValKindKVList     uint8 = 11

	// In Codec 0x02 attr_val_tags, tag 10 represents NestedTLV (ARRAY/KVLIST in bytes_arena).
	ColTagNestedTLV uint8 = 10

	ValFlagKeyRef64 uint8 = 0x40
	ValFlagShortLen uint8 = 0x80
)

// MetricRef aggregation kinds (Spec §9.3 Kind 4).
const (
	AggKindGauge                uint8 = 1
	AggKindSum                  uint8 = 2
	AggKindExplicitHistogram    uint8 = 3
	AggKindExponentialHistogram uint8 = 4
	AggKindSummary              uint8 = 5
)

// MetricRef aggregation temporality values (Spec §9.3 Kind 4).
const (
	TemporalityUnspecified uint8 = 0
	TemporalityDelta       uint8 = 1
	TemporalityCumulative  uint8 = 2
)

// MetricRef aggregation flags (Spec §9.3 Kind 4).
const (
	AggFlagIsMonotonic    uint8 = 0x01
	AggFlagNoMinMax       uint8 = 0x02
	AggFlagIsAsynchronous uint8 = 0x04
)

// Codec 0x01 Measurement flags (Spec §8.1.A).
const (
	MeasFlagValIsDouble     uint8 = 0x01
	MeasFlagHasSpanCtx      uint8 = 0x02
	MeasFlagHasAttrSetRef   uint8 = 0x04
	MeasFlagNoRecordedValue uint8 = 0x08
)

// Codec 0x01 SpanEvent kinds (Spec §8.1.B).
const (
	SpanEventStart            uint8 = 1
	SpanEventEnd              uint8 = 2
	SpanEventChangeName       uint8 = 3
	SpanEventUpdateAttributes uint8 = 4
	SpanEventAddLink          uint8 = 5
	SpanEventSetStatus        uint8 = 6
	SpanEventAddEvent         uint8 = 7
)

// SpanKind values (Spec §8.1.B).
const (
	SpanKindUnspecified uint8 = 0
	SpanKindInternal    uint8 = 1
	SpanKindServer      uint8 = 2
	SpanKindClient      uint8 = 3
	SpanKindProducer    uint8 = 4
	SpanKindConsumer    uint8 = 5
)

// Span status codes (Spec §8.1.B).
const (
	StatusCodeUnset uint8 = 0
	StatusCodeOK    uint8 = 1
	StatusCodeError uint8 = 2
)

// SpanEvent presence masks (Spec §8.1.B).
const (
	StartSpanHasParentSpanID uint8 = 0x01
	StartSpanHasTraceState   uint8 = 0x02
	StartSpanHasDroppedAttrs uint8 = 0x04

	EndSpanHasStatusMsg     uint8 = 0x01
	EndSpanHasDroppedCounts uint8 = 0x02

	UpdateAttrsHasDroppedAttrs uint8 = 0x01
	SetStatusHasStatusMsg      uint8 = 0x01
	AddEventHasDroppedAttrs    uint8 = 0x01
)

// Codec 0x01 LogEvent presence masks (Spec §8.1.C).
const (
	LogHasObservedTS   uint8 = 0x01
	LogHasEventName    uint8 = 0x02
	LogHasSeverityText uint8 = 0x04
	LogHasSpanCtx      uint8 = 0x08
	LogHasBody         uint8 = 0x10
	LogHasDroppedAttrs uint8 = 0x20
)

// Codec 0x02 Columnar Batch flags and Metrics row flags (Spec §8.2).
const (
	BatchFlagDeltaTSU32  uint16 = 0x0001
	BatchFlagUniformRef  uint16 = 0x0002
	BatchFlagHasAux      uint16 = 0x0004
	BatchFlagHasAttrSets uint16 = 0x0008

	ColMetricRowValIsDouble     uint8 = 0x01
	ColMetricRowHasExemplar     uint8 = 0x02
	ColMetricRowNoRecordedValue uint8 = 0x04
	ColMetricRowUsesAttrSet     uint8 = 0x08
)

// Structured protocol errors. Readers and writers never panic on malformed or truncated data.
var (
	ErrTruncated          = errors.New("otlp-mmap: truncated buffer")
	ErrInvalidMagic       = errors.New("otlp-mmap: invalid magic header")
	ErrUnsupportedVersion = errors.New("otlp-mmap: unsupported protocol version")
	ErrInvalidHeader      = errors.New("otlp-mmap: invalid header or reserved non-zero bits")
	ErrInvalidLane        = errors.New("otlp-mmap: invalid lane descriptor")
	ErrInvalidFrame       = errors.New("otlp-mmap: invalid frame envelope or bounds")
	ErrInvalidValueTag    = errors.New("otlp-mmap: invalid TLV value tag")
	ErrMaxDepthExceeded   = errors.New("otlp-mmap: maximum TLV recursion depth (64) exceeded")
	ErrInvalidUTF8        = errors.New("otlp-mmap: invalid UTF-8 string")
	ErrInvalidDictRef     = errors.New("otlp-mmap: invalid dictionary reference")
	ErrInvalidDictEntry   = errors.New("otlp-mmap: invalid dictionary entry")
	ErrDictFull           = errors.New("otlp-mmap: dictionary capacity budget exceeded")
	ErrRingFull           = errors.New("otlp-mmap: ring buffer full")
	ErrMessageTooLarge    = errors.New("otlp-mmap: frame exceeds lane max_frame_size")
	ErrBatchLimitExceeded = errors.New("otlp-mmap: columnar batch limit exceeded")
	ErrClosed             = errors.New("otlp-mmap: writer is closed")
	ErrStringTooLong      = errors.New("otlp-mmap: string or bytes length exceeds uint16 max")
	ErrDictLockTimeout    = errors.New("otlp-mmap: dictionary write lock acquisition timed out")
)

// AlignUp rounds x up to the next multiple of a (a must be a power of two).
func AlignUp(x, a uint64) uint64 {
	return (x + a - 1) &^ (a - 1)
}

func checkedAlignUp(x, a uint64) (uint64, bool) {
	if !isPowerOfTwo(a) {
		return 0, false
	}
	sum, carry := bits.Add64(x, a-1, 0)
	if carry != 0 {
		return 0, false
	}
	return sum &^ (a - 1), true
}

func safeUnixNano(t time.Time) uint64 {
	ns := t.UnixNano()
	if ns < 0 {
		return 0
	}
	return uint64(ns)
}

func alignUpInt(x, a int) int {
	return (x + a - 1) &^ (a - 1)
}

func isPowerOfTwo(v uint64) bool {
	return v != 0 && (v&(v-1)) == 0
}
