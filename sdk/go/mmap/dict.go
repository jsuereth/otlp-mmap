package mmap

import (
	"encoding/binary"
	"math"
	"math/bits"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

// EntityRef represents an OTel EntityRef inside a Dictionary v2 Resource entry (Spec §9.3 Kind 2).
type EntityRef struct {
	SchemaURLRef uint32
	TypeRef      uint32
	IDKeyRefs    []uint32
	DescKeyRefs  []uint32
}

// ResourceEntry represents Dictionary v2 Kind 2 (Spec §9.3 Kind 2).
type ResourceEntry struct {
	SchemaURLRef           uint32
	DroppedAttributesCount uint32
	Attributes             []Attr
	EntityRefs             []EntityRef
}

// ScopeEntry represents Dictionary v2 Kind 3 InstrumentationScope (Spec §9.3 Kind 3).
type ScopeEntry struct {
	ResourceRef            uint32
	NameRef                uint32
	VersionRef             uint32
	SchemaURLRef           uint32
	DroppedAttributesCount uint32
	Attributes             []Attr
}

// MetricRefEntry represents Dictionary v2 Kind 4 MetricRef (Spec §9.3 Kind 4).
type MetricRefEntry struct {
	ScopeRef          uint32
	NameRef           uint32
	DescriptionRef    uint32
	UnitRef           uint32
	StartTimeUnixNano uint64
	AggKind           uint8
	Temporality       uint8
	AggFlags          uint8
	// Aggregation-specific config:
	ExplicitBoundaries []float64 // AggKindExplicitHistogram (3)
	ExpMaxBuckets      uint32    // AggKindExponentialHistogram (4)
	ExpMaxScale        int32     // AggKindExponentialHistogram (4)
	ExpZeroThreshold   float64   // AggKindExponentialHistogram (4)
	SummaryQuantiles   []float64 // AggKindSummary (5)
	// Trailing optional filters/metadata:
	AllowedAttrKeyRefs []uint32
	MetadataAttrs      []Attr
}

// AttributeSetEntry represents Dictionary v2 Kind 5 AttributeSet (Spec §9.3 Kind 5).
type AttributeSetEntry struct {
	Attributes []Attr
}

// DictEntry holds any decoded Dictionary v2 entry.
type DictEntry struct {
	Kind         uint8
	String       string
	Resource     ResourceEntry
	Scope        ScopeEntry
	MetricRef    MetricRefEntry
	AttributeSet AttributeSetEntry
}

// --- Pure binary encoders & decoders for all 5 Dictionary v2 entry kinds ---

func wrapDictEntry(dst []byte, kind uint8, payload []byte) ([]byte, error) {
	if uint64(len(payload)) > math.MaxUint32-DictEntryEnvelopeSize {
		return dst, ErrInvalidDictEntry
	}
	entryLen := uint64(DictEntryEnvelopeSize) + uint64(len(payload))
	alignedLen, ok := checkedAlignUp(entryLen, 8)
	if !ok || alignedLen > uint64(math.MaxInt) {
		return dst, ErrInvalidDictEntry
	}
	start := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(entryLen))
	dst = append(dst, kind, 0, 0, 0)
	dst = append(dst, payload...)
	for uint64(len(dst)-start) < alignedLen {
		dst = append(dst, 0)
	}
	return dst, nil
}

// EncodeDictString encodes a Dictionary v2 Kind 1 (String) entry with 8-byte alignment.
// Invalid UTF-8 sequences are sanitized to U+FFFD so shared memory never contains invalid UTF-8.
func EncodeDictString(dst []byte, s string) []byte {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	const maxStrLen = math.MaxUint32 - DictEntryEnvelopeSize
	if uint64(len(s)) > maxStrLen {
		s = s[:maxStrLen]
		for len(s) > 0 && !utf8.ValidString(s) {
			s = s[:len(s)-1]
		}
	}
	out, _ := wrapDictEntry(dst, DictKindString, []byte(s))
	return out
}

func validateMetricRef(m *MetricRefEntry) error {
	if m.AggKind < AggKindGauge || m.AggKind > AggKindSummary {
		return ErrInvalidDictEntry
	}
	if m.Temporality > TemporalityCumulative {
		return ErrInvalidDictEntry
	}
	if m.AggFlags&^0x03 != 0 {
		return ErrInvalidDictEntry
	}
	switch m.AggKind {
	case AggKindExplicitHistogram:
		prev := math.Inf(-1)
		for _, b := range m.ExplicitBoundaries {
			if math.IsNaN(b) || b <= prev {
				return ErrInvalidDictEntry
			}
			prev = b
		}
	case AggKindExponentialHistogram:
		if math.IsNaN(m.ExpZeroThreshold) || m.ExpZeroThreshold < 0.0 {
			return ErrInvalidDictEntry
		}
	case AggKindSummary:
		prev := -1.0
		for _, q := range m.SummaryQuantiles {
			if math.IsNaN(q) || q < 0.0 || q > 1.0 || q <= prev {
				return ErrInvalidDictEntry
			}
			prev = q
		}
	}
	return nil
}

// EncodeDictResource encodes a Dictionary v2 Kind 2 (Resource) entry with 8-byte alignment.
func EncodeDictResource(dst []byte, r ResourceEntry) ([]byte, error) {
	if len(r.Attributes) > math.MaxUint16 || len(r.EntityRefs) > math.MaxUint16 {
		return dst, ErrInvalidDictEntry
	}
	var payload []byte
	payload = binary.LittleEndian.AppendUint32(payload, r.SchemaURLRef)
	payload = binary.LittleEndian.AppendUint32(payload, r.DroppedAttributesCount)
	payload = binary.LittleEndian.AppendUint16(payload, uint16(len(r.Attributes)))
	payload = binary.LittleEndian.AppendUint16(payload, uint16(len(r.EntityRefs)))
	var err error
	for _, a := range r.Attributes {
		payload, err = AppendTlvAttr(payload, a)
		if err != nil {
			return dst, err
		}
	}
	for _, er := range r.EntityRefs {
		if len(er.IDKeyRefs) > math.MaxUint16 || len(er.DescKeyRefs) > math.MaxUint16 {
			return dst, ErrInvalidDictEntry
		}
		payload = binary.LittleEndian.AppendUint32(payload, er.SchemaURLRef)
		payload = binary.LittleEndian.AppendUint32(payload, er.TypeRef)
		payload = binary.LittleEndian.AppendUint16(payload, uint16(len(er.IDKeyRefs)))
		payload = binary.LittleEndian.AppendUint16(payload, uint16(len(er.DescKeyRefs)))
		for _, k := range er.IDKeyRefs {
			payload = binary.LittleEndian.AppendUint32(payload, k)
		}
		for _, k := range er.DescKeyRefs {
			payload = binary.LittleEndian.AppendUint32(payload, k)
		}
	}
	return wrapDictEntry(dst, DictKindResource, payload)
}

// EncodeDictScope encodes a Dictionary v2 Kind 3 (InstrumentationScope) entry with 8-byte alignment.
func EncodeDictScope(dst []byte, sc ScopeEntry) ([]byte, error) {
	if len(sc.Attributes) > math.MaxUint16 {
		return dst, ErrInvalidDictEntry
	}
	var payload []byte
	payload = binary.LittleEndian.AppendUint32(payload, sc.ResourceRef)
	payload = binary.LittleEndian.AppendUint32(payload, sc.NameRef)
	payload = binary.LittleEndian.AppendUint32(payload, sc.VersionRef)
	payload = binary.LittleEndian.AppendUint32(payload, sc.SchemaURLRef)
	payload = binary.LittleEndian.AppendUint32(payload, sc.DroppedAttributesCount)
	payload = binary.LittleEndian.AppendUint16(payload, uint16(len(sc.Attributes)))
	payload = binary.LittleEndian.AppendUint16(payload, 0) // reserved
	var err error
	for _, a := range sc.Attributes {
		payload, err = AppendTlvAttr(payload, a)
		if err != nil {
			return dst, err
		}
	}
	return wrapDictEntry(dst, DictKindScope, payload)
}

// EncodeDictMetricRef encodes a Dictionary v2 Kind 4 (MetricRef) entry with 8-byte alignment.
func EncodeDictMetricRef(dst []byte, m MetricRefEntry) ([]byte, error) {
	if err := validateMetricRef(&m); err != nil {
		return dst, err
	}
	if len(m.AllowedAttrKeyRefs) > math.MaxUint16 || len(m.MetadataAttrs) > math.MaxUint16 {
		return dst, ErrInvalidDictEntry
	}
	var payload []byte
	payload = binary.LittleEndian.AppendUint32(payload, m.ScopeRef)
	payload = binary.LittleEndian.AppendUint32(payload, m.NameRef)
	payload = binary.LittleEndian.AppendUint32(payload, m.DescriptionRef)
	payload = binary.LittleEndian.AppendUint32(payload, m.UnitRef)
	payload = binary.LittleEndian.AppendUint64(payload, m.StartTimeUnixNano)
	payload = append(payload, m.AggKind, m.Temporality, m.AggFlags, 0)
	payload = binary.LittleEndian.AppendUint16(payload, uint16(len(m.AllowedAttrKeyRefs)))
	payload = binary.LittleEndian.AppendUint16(payload, uint16(len(m.MetadataAttrs)))

	switch m.AggKind {
	case AggKindGauge, AggKindSum:
		// 0 B
	case AggKindExplicitHistogram:
		if len(m.ExplicitBoundaries) > math.MaxUint16 {
			return dst, ErrInvalidDictEntry
		}
		payload = binary.LittleEndian.AppendUint16(payload, uint16(len(m.ExplicitBoundaries)))
		payload = binary.LittleEndian.AppendUint16(payload, 0)
		for _, b := range m.ExplicitBoundaries {
			payload = binary.LittleEndian.AppendUint64(payload, math.Float64bits(b))
		}
	case AggKindExponentialHistogram:
		payload = binary.LittleEndian.AppendUint32(payload, m.ExpMaxBuckets)
		payload = binary.LittleEndian.AppendUint32(payload, uint32(m.ExpMaxScale))
		payload = binary.LittleEndian.AppendUint64(payload, math.Float64bits(m.ExpZeroThreshold))
	case AggKindSummary:
		if len(m.SummaryQuantiles) > math.MaxUint16 {
			return dst, ErrInvalidDictEntry
		}
		payload = binary.LittleEndian.AppendUint16(payload, uint16(len(m.SummaryQuantiles)))
		payload = binary.LittleEndian.AppendUint16(payload, 0)
		for _, q := range m.SummaryQuantiles {
			payload = binary.LittleEndian.AppendUint64(payload, math.Float64bits(q))
		}
	}

	for _, k := range m.AllowedAttrKeyRefs {
		payload = binary.LittleEndian.AppendUint32(payload, k)
	}
	var err error
	for _, a := range m.MetadataAttrs {
		payload, err = AppendTlvAttr(payload, a)
		if err != nil {
			return dst, err
		}
	}
	return wrapDictEntry(dst, DictKindMetricRef, payload)
}

// EncodeDictAttributeSet encodes a Dictionary v2 Kind 5 (AttributeSet) entry with 8-byte alignment.
func EncodeDictAttributeSet(dst []byte, as AttributeSetEntry) ([]byte, error) {
	if len(as.Attributes) > math.MaxUint16 {
		return dst, ErrInvalidDictEntry
	}
	var payload []byte
	payload = binary.LittleEndian.AppendUint16(payload, uint16(len(as.Attributes)))
	payload = binary.LittleEndian.AppendUint16(payload, 0) // reserved
	var err error
	for _, a := range as.Attributes {
		payload, err = AppendTlvAttr(payload, a)
		if err != nil {
			return dst, err
		}
	}
	return wrapDictEntry(dst, DictKindAttributeSet, payload)
}

// DecodeDictEntry decodes a single Dictionary v2 entry (starting with its 8-byte envelope)
// and returns (entry, alignedBytesConsumed, error).
func DecodeDictEntry(src []byte) (DictEntry, int, error) {
	var e DictEntry
	if len(src) < DictEntryEnvelopeSize {
		return e, 0, ErrTruncated
	}
	entryLen := int(binary.LittleEndian.Uint32(src[0:4]))
	kind := src[4]
	flags := src[5]
	reserved := binary.LittleEndian.Uint16(src[6:8])
	if entryLen < DictEntryEnvelopeSize || flags != 0 || reserved != 0 {
		return e, 0, ErrInvalidDictEntry
	}
	if entryLen > len(src) {
		return e, 0, ErrTruncated
	}
	alignedLen := alignUpInt(entryLen, 8)
	payload := src[DictEntryEnvelopeSize:entryLen]
	e.Kind = kind

	switch kind {
	case DictKindString:
		if !utf8.Valid(payload) {
			return e, 0, ErrInvalidUTF8
		}
		e.String = string(payload)
		return e, alignedLen, nil

	case DictKindResource:
		if len(payload) < 12 {
			return e, 0, ErrTruncated
		}
		r := ResourceEntry{
			SchemaURLRef:           binary.LittleEndian.Uint32(payload[0:4]),
			DroppedAttributesCount: binary.LittleEndian.Uint32(payload[4:8]),
		}
		attrCount := int(binary.LittleEndian.Uint16(payload[8:10]))
		entityCount := int(binary.LittleEndian.Uint16(payload[10:12]))
		off := 12
		if attrCount > 0 {
			if attrCount*5 > len(payload)-off {
				return e, 0, ErrTruncated
			}
			r.Attributes = make([]Attr, attrCount)
			var err error
			for i := 0; i < attrCount; i++ {
				r.Attributes[i], off, err = DecodeTlvAttr(payload, off)
				if err != nil {
					return e, 0, err
				}
			}
		}
		if entityCount > 0 {
			if entityCount*12 > len(payload)-off {
				return e, 0, ErrTruncated
			}
			r.EntityRefs = make([]EntityRef, entityCount)
			for i := 0; i < entityCount; i++ {
				if len(payload)-off < 12 {
					return e, 0, ErrTruncated
				}
				er := EntityRef{
					SchemaURLRef: binary.LittleEndian.Uint32(payload[off : off+4]),
					TypeRef:      binary.LittleEndian.Uint32(payload[off+4 : off+8]),
				}
				idCnt := int(binary.LittleEndian.Uint16(payload[off+8 : off+10]))
				descCnt := int(binary.LittleEndian.Uint16(payload[off+10 : off+12]))
				off += 12
				if (idCnt+descCnt)*4 > len(payload)-off {
					return e, 0, ErrTruncated
				}
				if idCnt > 0 {
					er.IDKeyRefs = make([]uint32, idCnt)
					for j := 0; j < idCnt; j++ {
						er.IDKeyRefs[j] = binary.LittleEndian.Uint32(payload[off : off+4])
						off += 4
					}
				}
				if descCnt > 0 {
					er.DescKeyRefs = make([]uint32, descCnt)
					for j := 0; j < descCnt; j++ {
						er.DescKeyRefs[j] = binary.LittleEndian.Uint32(payload[off : off+4])
						off += 4
					}
				}
				r.EntityRefs[i] = er
			}
		}
		if off != len(payload) {
			return e, 0, ErrInvalidDictEntry
		}
		e.Resource = r
		return e, alignedLen, nil

	case DictKindScope:
		if len(payload) < 24 {
			return e, 0, ErrTruncated
		}
		sc := ScopeEntry{
			ResourceRef:            binary.LittleEndian.Uint32(payload[0:4]),
			NameRef:                binary.LittleEndian.Uint32(payload[4:8]),
			VersionRef:             binary.LittleEndian.Uint32(payload[8:12]),
			SchemaURLRef:           binary.LittleEndian.Uint32(payload[12:16]),
			DroppedAttributesCount: binary.LittleEndian.Uint32(payload[16:20]),
		}
		attrCount := int(binary.LittleEndian.Uint16(payload[20:22]))
		if binary.LittleEndian.Uint16(payload[22:24]) != 0 {
			return e, 0, ErrInvalidDictEntry
		}
		off := 24
		if attrCount > 0 {
			if attrCount*5 > len(payload)-off {
				return e, 0, ErrTruncated
			}
			sc.Attributes = make([]Attr, attrCount)
			var err error
			for i := 0; i < attrCount; i++ {
				sc.Attributes[i], off, err = DecodeTlvAttr(payload, off)
				if err != nil {
					return e, 0, err
				}
			}
		}
		if off != len(payload) {
			return e, 0, ErrInvalidDictEntry
		}
		e.Scope = sc
		return e, alignedLen, nil

	case DictKindMetricRef:
		if len(payload) < 32 {
			return e, 0, ErrTruncated
		}
		m := MetricRefEntry{
			ScopeRef:          binary.LittleEndian.Uint32(payload[0:4]),
			NameRef:           binary.LittleEndian.Uint32(payload[4:8]),
			DescriptionRef:    binary.LittleEndian.Uint32(payload[8:12]),
			UnitRef:           binary.LittleEndian.Uint32(payload[12:16]),
			StartTimeUnixNano: binary.LittleEndian.Uint64(payload[16:24]),
			AggKind:           payload[24],
			Temporality:       payload[25],
			AggFlags:          payload[26],
		}
		if payload[27] != 0 || m.AggFlags&^0x03 != 0 {
			return e, 0, ErrInvalidDictEntry
		}
		allowedCount := int(binary.LittleEndian.Uint16(payload[28:30]))
		metaCount := int(binary.LittleEndian.Uint16(payload[30:32]))
		off := 32
		switch m.AggKind {
		case AggKindGauge, AggKindSum:
			// 0 B
		case AggKindExplicitHistogram:
			if len(payload)-off < 4 {
				return e, 0, ErrTruncated
			}
			bCnt := int(binary.LittleEndian.Uint16(payload[off : off+2]))
			if binary.LittleEndian.Uint16(payload[off+2:off+4]) != 0 {
				return e, 0, ErrInvalidDictEntry
			}
			off += 4
			if bCnt*8 > len(payload)-off {
				return e, 0, ErrTruncated
			}
			if bCnt > 0 {
				m.ExplicitBoundaries = make([]float64, bCnt)
				for i := 0; i < bCnt; i++ {
					m.ExplicitBoundaries[i] = math.Float64frombits(binary.LittleEndian.Uint64(payload[off : off+8]))
					off += 8
				}
			}
		case AggKindExponentialHistogram:
			if len(payload)-off < 16 {
				return e, 0, ErrTruncated
			}
			m.ExpMaxBuckets = binary.LittleEndian.Uint32(payload[off : off+4])
			m.ExpMaxScale = int32(binary.LittleEndian.Uint32(payload[off+4 : off+8]))
			m.ExpZeroThreshold = math.Float64frombits(binary.LittleEndian.Uint64(payload[off+8 : off+16]))
			off += 16
		case AggKindSummary:
			if len(payload)-off < 4 {
				return e, 0, ErrTruncated
			}
			qCnt := int(binary.LittleEndian.Uint16(payload[off : off+2]))
			if binary.LittleEndian.Uint16(payload[off+2:off+4]) != 0 {
				return e, 0, ErrInvalidDictEntry
			}
			off += 4
			if qCnt*8 > len(payload)-off {
				return e, 0, ErrTruncated
			}
			if qCnt > 0 {
				m.SummaryQuantiles = make([]float64, qCnt)
				for i := 0; i < qCnt; i++ {
					m.SummaryQuantiles[i] = math.Float64frombits(binary.LittleEndian.Uint64(payload[off : off+8]))
					off += 8
				}
			}
		default:
			return e, 0, ErrInvalidDictEntry
		}
		if allowedCount > 0 {
			if allowedCount*4 > len(payload)-off {
				return e, 0, ErrTruncated
			}
			m.AllowedAttrKeyRefs = make([]uint32, allowedCount)
			for i := 0; i < allowedCount; i++ {
				m.AllowedAttrKeyRefs[i] = binary.LittleEndian.Uint32(payload[off : off+4])
				off += 4
			}
		}
		if metaCount > 0 {
			if metaCount*5 > len(payload)-off {
				return e, 0, ErrTruncated
			}
			m.MetadataAttrs = make([]Attr, metaCount)
			var err error
			for i := 0; i < metaCount; i++ {
				m.MetadataAttrs[i], off, err = DecodeTlvAttr(payload, off)
				if err != nil {
					return e, 0, err
				}
			}
		}
		if off != len(payload) {
			return e, 0, ErrInvalidDictEntry
		}
		if err := validateMetricRef(&m); err != nil {
			return e, 0, err
		}
		e.MetricRef = m
		return e, alignedLen, nil

	case DictKindAttributeSet:
		if len(payload) < 4 {
			return e, 0, ErrTruncated
		}
		attrCount := int(binary.LittleEndian.Uint16(payload[0:2]))
		if binary.LittleEndian.Uint16(payload[2:4]) != 0 {
			return e, 0, ErrInvalidDictEntry
		}
		off := 4
		as := AttributeSetEntry{}
		if attrCount > 0 {
			if attrCount*5 > len(payload)-off {
				return e, 0, ErrTruncated
			}
			as.Attributes = make([]Attr, attrCount)
			var err error
			for i := 0; i < attrCount; i++ {
				as.Attributes[i], off, err = DecodeTlvAttr(payload, off)
				if err != nil {
					return e, 0, err
				}
			}
		}
		if off != len(payload) {
			return e, 0, ErrInvalidDictEntry
		}
		e.AttributeSet = as
		return e, alignedLen, nil

	default:
		return e, 0, ErrInvalidDictEntry
	}
}

// --- MMap-backed Dictionary v2 Writer & Interning Cache ---

// Dictionary manages the append-only Dictionary v2 slab with concurrent interning
// caches and dynamic ftruncate growth up to maxDictBytes (Spec §9).
type Dictionary struct {
	fd               int
	dictOffset       uint64
	maxDictBytes     uint64
	pageSize         uint64
	writeLockTimeout time.Duration
	maxStringCache   int
	maxAttrSetCache  int

	// mu serializes dictionary appends, reads, closes, and mmap remaps.
	mu       sync.Mutex
	closed   atomic.Bool
	ownMap   []byte // non-nil only when grown beyond the initial file mmap
	buf      []byte // active slice starting at dict_offset, len == capacity
	capacity uint64

	// Concurrent read-heavy interning caches (0 allocs on cache hit).
	strMu    sync.RWMutex
	strToRef map[string]uint32
	refToStr map[uint32]string

	attrSetMu  sync.RWMutex
	attrSetRef map[string]uint32
}

// newDictionary binds and initializes the Dictionary v2 header on an already-mapped file slice.
func newDictionary(fd int, initialMap []byte, dictOffset, initialCap, maxDictBytes uint64, maxStringCache, maxAttrSetCache int) *Dictionary {
	if maxDictBytes == 0 {
		maxDictBytes = DefaultMaxDictBytes
	}
	if maxStringCache <= 0 {
		maxStringCache = DefaultMaxStringCache
	}
	if maxAttrSetCache <= 0 {
		maxAttrSetCache = DefaultMaxAttrSetCache
	}
	slab := initialMap[dictOffset : dictOffset+initialCap]
	clear(slab[:DictHeaderSize])
	atomicU64At(slab, 0).Store(DictFirstEntryOffset) // end = 64
	atomicU64At(slab, 8).Store(0)                    // num_entries = 0
	atomicU64At(slab, 16).Store(initialCap)          // capacity
	atomicU32At(slab, 24).Store(0)                   // write_lock = UNLOCKED

	return &Dictionary{
		fd:               fd,
		dictOffset:       dictOffset,
		maxDictBytes:     maxDictBytes,
		pageSize:         uint64(os.Getpagesize()),
		writeLockTimeout: DefaultDictLockTimeout,
		maxStringCache:   maxStringCache,
		maxAttrSetCache:  maxAttrSetCache,
		buf:              slab,
		capacity:         initialCap,
		strToRef:         make(map[string]uint32, 256),
		refToStr:         make(map[uint32]string, 256),
		attrSetRef:       make(map[string]uint32, 256),
	}
}

func (d *Dictionary) acquireWriteLock() error {
	if d.closed.Load() || d.buf == nil {
		return ErrClosed
	}
	lockWord := atomicU32At(d.buf, 24)
	if lockWord.CompareAndSwap(0, 1) {
		return nil
	}
	timeout := d.writeLockTimeout
	if timeout <= 0 {
		timeout = DefaultDictLockTimeout
	}
	deadline := time.Now().Add(timeout)
	for spins := 0; ; spins++ {
		if d.closed.Load() || d.buf == nil {
			return ErrClosed
		}
		if lockWord.CompareAndSwap(0, 1) {
			return nil
		}
		if spins&63 == 63 {
			if time.Now().After(deadline) {
				return ErrDictLockTimeout
			}
			time.Sleep(100 * time.Microsecond)
		} else {
			runtime.Gosched()
		}
	}
}

func (d *Dictionary) releaseWriteLock() {
	if d.buf != nil {
		atomicU32At(d.buf, 24).Store(0)
	}
}

func (d *Dictionary) growLocked(neededEnd uint64) error {
	if d.closed.Load() || d.buf == nil || d.fd < 0 {
		return ErrClosed
	}
	if neededEnd > d.maxDictBytes {
		return ErrDictFull
	}
	newCap := d.capacity
	if newCap == 0 {
		newCap = d.pageSize
	}
	for newCap < neededEnd {
		hi, doubled := bits.Mul64(newCap, 2)
		if hi != 0 || doubled >= d.maxDictBytes {
			newCap = d.maxDictBytes
			break
		}
		newCap = doubled
	}
	if newCap > d.maxDictBytes {
		newCap = d.maxDictBytes
	}
	aligned, ok := checkedAlignUp(newCap, d.pageSize)
	if !ok || aligned > d.maxDictBytes {
		aligned, ok = checkedAlignUp(neededEnd, 8)
		if !ok || aligned > d.maxDictBytes {
			return ErrDictFull
		}
	}
	newCap = aligned

	newFileLenU64, carry := bits.Add64(d.dictOffset, newCap, 0)
	if carry != 0 || newFileLenU64 > uint64(math.MaxInt64) {
		return ErrDictFull
	}
	pageStart := d.dictOffset &^ (d.pageSize - 1)
	delta := d.dictOffset - pageStart
	mapLenU64, carry := bits.Add64(delta, newCap, 0)
	if carry != 0 || mapLenU64 > uint64(math.MaxInt) {
		return ErrDictFull
	}

	if err := unix.Ftruncate(d.fd, int64(newFileLenU64)); err != nil {
		return err
	}

	mapped, err := unix.Mmap(d.fd, int64(pageStart), int(mapLenU64), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		return err
	}

	oldOwn := d.ownMap
	d.ownMap = mapped
	d.buf = mapped[delta : delta+newCap]
	d.capacity = newCap
	atomicU64At(d.buf, 16).Store(newCap)

	if oldOwn != nil {
		_ = unix.Munmap(oldOwn)
	}
	return nil
}

// appendRaw appends a pre-encoded entry (envelope + payload + pad, 8-byte aligned)
// following Spec §9.1 Writer Protocol, returning its dict-relative ref offset.
func (d *Dictionary) appendRaw(encoded []byte) (uint32, error) {
	if d.closed.Load() {
		return 0, ErrClosed
	}
	if len(encoded) < DictEntryEnvelopeSize || len(encoded)%8 != 0 {
		return 0, ErrInvalidDictEntry
	}
	entryLen := binary.LittleEndian.Uint32(encoded[0:4])
	alignedLen := uint64(len(encoded))

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed.Load() || d.buf == nil {
		return 0, ErrClosed
	}

	if err := d.acquireWriteLock(); err != nil {
		return 0, err
	}
	defer d.releaseWriteLock()

	curEnd := atomicU64At(d.buf, 0).Load()
	if curEnd < DictFirstEntryOffset || curEnd > d.capacity {
		return 0, ErrInvalidDictEntry
	}
	if curEnd > math.MaxUint32 {
		return 0, ErrDictFull
	}
	neededEnd, carry := bits.Add64(curEnd, alignedLen, 0)
	if carry != 0 {
		return 0, ErrDictFull
	}
	if neededEnd > d.capacity {
		if err := d.growLocked(neededEnd); err != nil {
			return 0, err
		}
	}

	// Write bytes 4..alignedLen first (kind, flags, reserved, payload, pad),
	// then publish entry_len with Release, increment num_entries, advance end.
	off := int(curEnd)
	copy(d.buf[off+4:off+len(encoded)], encoded[4:])
	atomicU32At(d.buf, off).Store(entryLen)
	atomicU64At(d.buf, 8).Add(1)
	atomicU64At(d.buf, 0).Store(neededEnd)

	return uint32(curEnd), nil
}

// InternString interns s in Dictionary v2, returning 0 for empty string.
// Cache hits take only a read lock and perform zero heap allocations.
func (d *Dictionary) InternString(s string) (uint32, error) {
	if d.closed.Load() {
		return 0, ErrClosed
	}
	if s == "" {
		return 0, nil
	}
	d.strMu.RLock()
	if ref, ok := d.strToRef[s]; ok {
		d.strMu.RUnlock()
		return ref, nil
	}
	d.strMu.RUnlock()

	if !utf8.ValidString(s) {
		return 0, ErrInvalidUTF8
	}
	encoded, err := wrapDictEntry(nil, DictKindString, []byte(s))
	if err != nil {
		return 0, err
	}

	d.strMu.Lock()
	if d.closed.Load() {
		d.strMu.Unlock()
		return 0, ErrClosed
	}
	if ref, ok := d.strToRef[s]; ok {
		d.strMu.Unlock()
		return ref, nil
	}
	ref, err := d.appendRaw(encoded)
	if err != nil {
		d.strMu.Unlock()
		return 0, err
	}
	if len(d.strToRef) < d.maxStringCache {
		d.strToRef[s] = ref
		d.refToStr[ref] = s
	}
	d.strMu.Unlock()
	return ref, nil
}

// LookupString returns the cached string for ref if previously interned by this writer.
func (d *Dictionary) LookupString(ref uint32) (string, bool) {
	if ref == 0 {
		return "", true
	}
	d.strMu.RLock()
	s, ok := d.refToStr[ref]
	d.strMu.RUnlock()
	return s, ok
}

// WriteResource appends a Kind 2 Resource entry and returns its dict ref.
func (d *Dictionary) WriteResource(r ResourceEntry) (uint32, error) {
	if d.closed.Load() {
		return 0, ErrClosed
	}
	encoded, err := EncodeDictResource(nil, r)
	if err != nil {
		return 0, err
	}
	return d.appendRaw(encoded)
}

// WriteScope appends a Kind 3 InstrumentationScope entry and returns its dict ref.
func (d *Dictionary) WriteScope(sc ScopeEntry) (uint32, error) {
	if d.closed.Load() {
		return 0, ErrClosed
	}
	encoded, err := EncodeDictScope(nil, sc)
	if err != nil {
		return 0, err
	}
	return d.appendRaw(encoded)
}

// WriteMetricRef appends a Kind 4 MetricRef entry and returns its dict ref.
func (d *Dictionary) WriteMetricRef(m MetricRefEntry) (uint32, error) {
	if d.closed.Load() {
		return 0, ErrClosed
	}
	encoded, err := EncodeDictMetricRef(nil, m)
	if err != nil {
		return 0, err
	}
	return d.appendRaw(encoded)
}

// InternAttributeSet canonicalizes (sorts by UTF-8 key bytes, deduplicating last-write-wins),
// encodes as Kind 5 AttributeSet, and interns it in Dictionary v2. Returns 0 for empty set.
func (d *Dictionary) InternAttributeSet(attrs []Attr) (uint32, error) {
	if d.closed.Load() {
		return 0, ErrClosed
	}
	if len(attrs) == 0 {
		return 0, nil
	}
	canonical := make([]Attr, len(attrs))
	copy(canonical, attrs)

	// Sort ascending by resolved UTF-8 key bytes (Spec §9.3 Kind 5).
	d.strMu.RLock()
	sort.SliceStable(canonical, func(i, j int) bool {
		ki := d.refToStr[uint32(canonical[i].KeyRef)]
		kj := d.refToStr[uint32(canonical[j].KeyRef)]
		if ki != kj {
			return ki < kj
		}
		return canonical[i].KeyRef < canonical[j].KeyRef
	})
	d.strMu.RUnlock()

	// Deduplicate identical keys (last-write-wins).
	dedup := canonical[:0]
	for _, a := range canonical {
		if len(dedup) > 0 && dedup[len(dedup)-1].KeyRef == a.KeyRef {
			dedup[len(dedup)-1] = a
		} else {
			dedup = append(dedup, a)
		}
	}

	encoded, err := EncodeDictAttributeSet(nil, AttributeSetEntry{Attributes: dedup})
	if err != nil {
		return 0, err
	}
	cacheKey := string(encoded)

	d.attrSetMu.RLock()
	if ref, ok := d.attrSetRef[cacheKey]; ok {
		d.attrSetMu.RUnlock()
		return ref, nil
	}
	if len(d.attrSetRef) >= d.maxAttrSetCache {
		d.attrSetMu.RUnlock()
		return 0, ErrDictFull
	}
	d.attrSetMu.RUnlock()

	d.attrSetMu.Lock()
	if d.closed.Load() {
		d.attrSetMu.Unlock()
		return 0, ErrClosed
	}
	if ref, ok := d.attrSetRef[cacheKey]; ok {
		d.attrSetMu.Unlock()
		return ref, nil
	}
	if len(d.attrSetRef) >= d.maxAttrSetCache {
		d.attrSetMu.Unlock()
		return 0, ErrDictFull
	}
	ref, err := d.appendRaw(encoded)
	if err != nil {
		d.attrSetMu.Unlock()
		return 0, err
	}
	d.attrSetRef[cacheKey] = ref
	d.attrSetMu.Unlock()
	return ref, nil
}

// ReadEntry decodes the Dictionary v2 entry at ref (Spec §9.1 Reader Protocol).
func (d *Dictionary) ReadEntry(ref uint32) (DictEntry, error) {
	if ref < DictFirstEntryOffset || ref%8 != 0 {
		return DictEntry{}, ErrInvalidDictRef
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed.Load() || d.buf == nil {
		return DictEntry{}, ErrClosed
	}
	curEnd := atomicU64At(d.buf, 0).Load()
	if curEnd > uint64(len(d.buf)) || uint64(ref)+DictEntryEnvelopeSize > curEnd || uint64(ref) >= uint64(len(d.buf)) {
		return DictEntry{}, ErrInvalidDictRef
	}
	entryLen := atomicU32At(d.buf, int(ref)).Load()
	if entryLen < DictEntryEnvelopeSize || uint64(ref)+uint64(entryLen) > curEnd {
		return DictEntry{}, ErrInvalidDictRef
	}
	e, _, err := DecodeDictEntry(d.buf[ref:curEnd])
	return e, err
}

// End returns the current committed dictionary end offset.
func (d *Dictionary) End() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed.Load() || d.buf == nil {
		return 0
	}
	return atomicU64At(d.buf, 0).Load()
}

// NumEntries returns the committed entry count in the dictionary header.
func (d *Dictionary) NumEntries() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed.Load() || d.buf == nil {
		return 0
	}
	return atomicU64At(d.buf, 8).Load()
}

// RawBytes returns a copy of the committed dictionary bytes [0..end) for inspection/testing.
func (d *Dictionary) RawBytes() []byte {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed.Load() || d.buf == nil {
		return nil
	}
	end := atomicU64At(d.buf, 0).Load()
	if end > uint64(len(d.buf)) {
		return nil
	}
	out := make([]byte, end)
	copy(out, d.buf[:end])
	return out
}

func (d *Dictionary) close() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed.Store(true)
	if d.ownMap != nil {
		_ = unix.Munmap(d.ownMap)
		d.ownMap = nil
	}
	d.buf = nil
	d.fd = -1
}
