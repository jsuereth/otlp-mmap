package mmap

import (
	"encoding/binary"
	"math"
	"unicode/utf8"
)

// SpanContext represents the fixed 28-byte W3C + OTLP SpanContext (Spec §7.2.B).
type SpanContext struct {
	TraceID [16]byte
	SpanID  [8]byte
	Flags   uint32
}

// AppendSpanContext appends the 28-byte fixed SpanContext to dst.
func AppendSpanContext(dst []byte, sc SpanContext) []byte {
	dst = append(dst, sc.TraceID[:]...)
	dst = append(dst, sc.SpanID[:]...)
	dst = binary.LittleEndian.AppendUint32(dst, sc.Flags)
	return dst
}

// DecodeSpanContext decodes a 28-byte SpanContext from src[off:].
func DecodeSpanContext(src []byte, off int) (SpanContext, int, error) {
	var sc SpanContext
	if off < 0 || len(src)-off < 28 {
		return sc, off, ErrTruncated
	}
	copy(sc.TraceID[:], src[off:off+16])
	copy(sc.SpanID[:], src[off+16:off+24])
	sc.Flags = binary.LittleEndian.Uint32(src[off+24 : off+28])
	return sc, off + 28, nil
}

// AppendLpStr appends a 2-byte length-prefixed UTF-8 string (Spec §7.2.A).
func AppendLpStr(dst []byte, s string) ([]byte, error) {
	if len(s) > math.MaxUint16 {
		return dst, ErrStringTooLong
	}
	if !utf8.ValidString(s) {
		return dst, ErrInvalidUTF8
	}
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(s)))
	dst = append(dst, s...)
	return dst, nil
}

// DecodeLpStr decodes a length-prefixed UTF-8 string from src[off:] and validates UTF-8.
func DecodeLpStr(src []byte, off int) (string, int, error) {
	if off < 0 || len(src)-off < 2 {
		return "", off, ErrTruncated
	}
	n := int(binary.LittleEndian.Uint16(src[off : off+2]))
	off += 2
	if len(src)-off < n {
		return "", off, ErrTruncated
	}
	raw := src[off : off+n]
	if !utf8.Valid(raw) {
		return "", off, ErrInvalidUTF8
	}
	return string(raw), off + n, nil
}

// AnyValue represents a recursive OTLP value encoded using Spec §7.2.C TLV.
type AnyValue struct {
	Kind      uint8 // ValKindEmpty..ValKindKVList (ValKindBoolFalse/True normalized on decode to Bool)
	BoolVal   bool
	IntVal    int64
	FloatVal  float64
	StringVal string
	BytesVal  []byte
	RefVal    uint64
	ArrayVal  []AnyValue
	KVListVal []Attr
}

// Constructors for AnyValue.
func EmptyValue() AnyValue           { return AnyValue{Kind: ValKindEmpty} }
func StringValue(s string) AnyValue  { return AnyValue{Kind: ValKindString, StringVal: s} }
func BoolValue(b bool) AnyValue      { return AnyValue{Kind: boolKind(b), BoolVal: b} }
func IntValue(v int64) AnyValue      { return AnyValue{Kind: intKind(v), IntVal: v} }
func DoubleValue(v float64) AnyValue { return AnyValue{Kind: ValKindDouble, FloatVal: v} }
func BytesValue(b []byte) AnyValue   { return AnyValue{Kind: ValKindBytes, BytesVal: b} }
func StringRefValue(ref uint64) AnyValue {
	if ref <= math.MaxUint32 {
		return AnyValue{Kind: ValKindValueRef32, RefVal: ref}
	}
	return AnyValue{Kind: ValKindValueRef64, RefVal: ref}
}
func ArrayValue(items []AnyValue) AnyValue { return AnyValue{Kind: ValKindArray, ArrayVal: items} }
func KVListValue(attrs []Attr) AnyValue    { return AnyValue{Kind: ValKindKVList, KVListVal: attrs} }

func boolKind(b bool) uint8 {
	if b {
		return ValKindBoolTrue
	}
	return ValKindBoolFalse
}

func intKind(v int64) uint8 {
	if v >= math.MinInt32 && v <= math.MaxInt32 {
		return ValKindInt32
	}
	return ValKindInt64
}

// Attr represents a key-value TLV attribute referencing a Dictionary String key (Spec §7.2.D).
type Attr struct {
	KeyRef uint64
	Value  AnyValue
}

// AppendAnyValue appends a standalone TLV AnyValue to dst enforcing MaxTLVDepth (64).
func AppendAnyValue(dst []byte, v AnyValue) ([]byte, error) {
	return appendAnyValueDepth(dst, v, 0)
}

func appendAnyValueDepth(dst []byte, v AnyValue, depth int) ([]byte, error) {
	if depth > MaxTLVDepth {
		return dst, ErrMaxDepthExceeded
	}
	tag, err := valueTagAndFlags(v, 0)
	if err != nil {
		return dst, err
	}
	dst = append(dst, tag)
	return appendValuePayload(dst, v, tag, depth)
}

// AppendTlvAttr appends a TlvAttr to dst enforcing MaxTLVDepth (64).
func AppendTlvAttr(dst []byte, a Attr) ([]byte, error) {
	return appendTlvAttrDepth(dst, a, 0)
}

func appendTlvAttrDepth(dst []byte, a Attr, depth int) ([]byte, error) {
	if depth > MaxTLVDepth {
		return dst, ErrMaxDepthExceeded
	}
	extraFlags := uint8(0)
	if a.KeyRef > math.MaxUint32 {
		extraFlags |= ValFlagKeyRef64
	}
	tag, err := valueTagAndFlags(a.Value, extraFlags)
	if err != nil {
		return dst, err
	}
	dst = append(dst, tag)
	if extraFlags&ValFlagKeyRef64 != 0 {
		dst = binary.LittleEndian.AppendUint64(dst, a.KeyRef)
	} else {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(a.KeyRef))
	}
	return appendValuePayload(dst, a.Value, tag, depth)
}

func valueTagAndFlags(v AnyValue, extraFlags uint8) (uint8, error) {
	switch v.Kind {
	case ValKindEmpty:
		return ValKindEmpty | extraFlags, nil
	case ValKindString:
		if len(v.StringVal) > math.MaxUint16 {
			return 0, ErrStringTooLong
		}
		if !utf8.ValidString(v.StringVal) {
			return 0, ErrInvalidUTF8
		}
		tag := ValKindString | extraFlags
		if len(v.StringVal) <= 255 {
			tag |= ValFlagShortLen
		}
		return tag, nil
	case ValKindBoolFalse:
		if v.BoolVal {
			return ValKindBoolTrue | extraFlags, nil
		}
		return ValKindBoolFalse | extraFlags, nil
	case ValKindBoolTrue:
		return ValKindBoolTrue | extraFlags, nil
	case ValKindInt32, ValKindInt64:
		return intKind(v.IntVal) | extraFlags, nil
	case ValKindDouble:
		return ValKindDouble | extraFlags, nil
	case ValKindBytes:
		if len(v.BytesVal) > math.MaxUint16 {
			return 0, ErrStringTooLong
		}
		tag := ValKindBytes | extraFlags
		if len(v.BytesVal) <= 255 {
			tag |= ValFlagShortLen
		}
		return tag, nil
	case ValKindValueRef32, ValKindValueRef64:
		if v.RefVal <= math.MaxUint32 {
			return ValKindValueRef32 | extraFlags, nil
		}
		return ValKindValueRef64 | extraFlags, nil
	case ValKindArray:
		if len(v.ArrayVal) > math.MaxUint16 {
			return 0, ErrInvalidValueTag
		}
		return ValKindArray | extraFlags, nil
	case ValKindKVList:
		if len(v.KVListVal) > math.MaxUint16 {
			return 0, ErrInvalidValueTag
		}
		return ValKindKVList | extraFlags, nil
	default:
		return 0, ErrInvalidValueTag
	}
}

func appendValuePayload(dst []byte, v AnyValue, tag uint8, depth int) ([]byte, error) {
	kind := tag & 0x0F
	shortLen := (tag & ValFlagShortLen) != 0
	switch kind {
	case ValKindEmpty, ValKindBoolFalse, ValKindBoolTrue:
		return dst, nil
	case ValKindString:
		if shortLen {
			dst = append(dst, uint8(len(v.StringVal)))
		} else {
			dst = binary.LittleEndian.AppendUint16(dst, uint16(len(v.StringVal)))
		}
		return append(dst, v.StringVal...), nil
	case ValKindInt32:
		return binary.LittleEndian.AppendUint32(dst, uint32(int32(v.IntVal))), nil
	case ValKindInt64:
		return binary.LittleEndian.AppendUint64(dst, uint64(v.IntVal)), nil
	case ValKindDouble:
		return binary.LittleEndian.AppendUint64(dst, math.Float64bits(v.FloatVal)), nil
	case ValKindBytes:
		if shortLen {
			dst = append(dst, uint8(len(v.BytesVal)))
		} else {
			dst = binary.LittleEndian.AppendUint16(dst, uint16(len(v.BytesVal)))
		}
		return append(dst, v.BytesVal...), nil
	case ValKindValueRef32:
		return binary.LittleEndian.AppendUint32(dst, uint32(v.RefVal)), nil
	case ValKindValueRef64:
		return binary.LittleEndian.AppendUint64(dst, v.RefVal), nil
	case ValKindArray:
		if depth+1 > MaxTLVDepth {
			return dst, ErrMaxDepthExceeded
		}
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(v.ArrayVal)))
		var err error
		for i := range v.ArrayVal {
			dst, err = appendAnyValueDepth(dst, v.ArrayVal[i], depth+1)
			if err != nil {
				return dst, err
			}
		}
		return dst, nil
	case ValKindKVList:
		if depth+1 > MaxTLVDepth {
			return dst, ErrMaxDepthExceeded
		}
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(v.KVListVal)))
		var err error
		for i := range v.KVListVal {
			dst, err = appendTlvAttrDepth(dst, v.KVListVal[i], depth+1)
			if err != nil {
				return dst, err
			}
		}
		return dst, nil
	default:
		return dst, ErrInvalidValueTag
	}
}

// DecodeAnyValue decodes a standalone TLV AnyValue from src[off:] enforcing MaxTLVDepth (64).
func DecodeAnyValue(src []byte, off int) (AnyValue, int, error) {
	return decodeAnyValueDepth(src, off, 0)
}

func decodeAnyValueDepth(src []byte, off int, depth int) (AnyValue, int, error) {
	var zero AnyValue
	if depth > MaxTLVDepth {
		return zero, off, ErrMaxDepthExceeded
	}
	if off < 0 || off >= len(src) {
		return zero, off, ErrTruncated
	}
	tag := src[off]
	off++
	// Bits 4..6 MUST be 0 in standalone AnyValue (Spec §7.2.C).
	if tag&0x70 != 0 {
		return zero, off, ErrInvalidValueTag
	}
	return decodeValuePayload(src, off, tag, depth)
}

// DecodeTlvAttr decodes a TlvAttr from src[off:] enforcing MaxTLVDepth (64).
func DecodeTlvAttr(src []byte, off int) (Attr, int, error) {
	return decodeTlvAttrDepth(src, off, 0)
}

func decodeTlvAttrDepth(src []byte, off int, depth int) (Attr, int, error) {
	var attr Attr
	if depth > MaxTLVDepth {
		return attr, off, ErrMaxDepthExceeded
	}
	if off < 0 || off >= len(src) {
		return attr, off, ErrTruncated
	}
	tag := src[off]
	off++
	// Bits 4..5 MUST be 0 in TlvAttr (Spec §7.2.D).
	if tag&0x30 != 0 {
		return attr, off, ErrInvalidValueTag
	}
	if tag&ValFlagKeyRef64 != 0 {
		if len(src)-off < 8 {
			return attr, off, ErrTruncated
		}
		attr.KeyRef = binary.LittleEndian.Uint64(src[off : off+8])
		off += 8
	} else {
		if len(src)-off < 4 {
			return attr, off, ErrTruncated
		}
		attr.KeyRef = uint64(binary.LittleEndian.Uint32(src[off : off+4]))
		off += 4
	}
	val, nextOff, err := decodeValuePayload(src, off, tag, depth)
	if err != nil {
		return attr, nextOff, err
	}
	attr.Value = val
	return attr, nextOff, nil
}

func decodeValuePayload(src []byte, off int, tag uint8, depth int) (AnyValue, int, error) {
	var v AnyValue
	kind := tag & 0x0F
	shortLen := (tag & ValFlagShortLen) != 0

	// SHORT_LEN MUST be 0 for all kinds except STRING (1) and BYTES (7) (Spec §7.2.C).
	if shortLen && kind != ValKindString && kind != ValKindBytes {
		return v, off, ErrInvalidValueTag
	}

	v.Kind = kind
	switch kind {
	case ValKindEmpty:
		return v, off, nil
	case ValKindBoolFalse:
		v.BoolVal = false
		return v, off, nil
	case ValKindBoolTrue:
		v.BoolVal = true
		return v, off, nil
	case ValKindString:
		var n int
		if shortLen {
			if len(src)-off < 1 {
				return v, off, ErrTruncated
			}
			n = int(src[off])
			off++
		} else {
			if len(src)-off < 2 {
				return v, off, ErrTruncated
			}
			n = int(binary.LittleEndian.Uint16(src[off : off+2]))
			off += 2
		}
		if len(src)-off < n {
			return v, off, ErrTruncated
		}
		raw := src[off : off+n]
		if !utf8.Valid(raw) {
			return v, off, ErrInvalidUTF8
		}
		v.StringVal = string(raw)
		return v, off + n, nil
	case ValKindInt32:
		if len(src)-off < 4 {
			return v, off, ErrTruncated
		}
		v.IntVal = int64(int32(binary.LittleEndian.Uint32(src[off : off+4])))
		return v, off + 4, nil
	case ValKindInt64:
		if len(src)-off < 8 {
			return v, off, ErrTruncated
		}
		v.IntVal = int64(binary.LittleEndian.Uint64(src[off : off+8]))
		return v, off + 8, nil
	case ValKindDouble:
		if len(src)-off < 8 {
			return v, off, ErrTruncated
		}
		v.FloatVal = math.Float64frombits(binary.LittleEndian.Uint64(src[off : off+8]))
		return v, off + 8, nil
	case ValKindBytes:
		var n int
		if shortLen {
			if len(src)-off < 1 {
				return v, off, ErrTruncated
			}
			n = int(src[off])
			off++
		} else {
			if len(src)-off < 2 {
				return v, off, ErrTruncated
			}
			n = int(binary.LittleEndian.Uint16(src[off : off+2]))
			off += 2
		}
		if len(src)-off < n {
			return v, off, ErrTruncated
		}
		out := make([]byte, n)
		copy(out, src[off:off+n])
		v.BytesVal = out
		return v, off + n, nil
	case ValKindValueRef32:
		if len(src)-off < 4 {
			return v, off, ErrTruncated
		}
		v.RefVal = uint64(binary.LittleEndian.Uint32(src[off : off+4]))
		return v, off + 4, nil
	case ValKindValueRef64:
		if len(src)-off < 8 {
			return v, off, ErrTruncated
		}
		v.RefVal = binary.LittleEndian.Uint64(src[off : off+8])
		return v, off + 8, nil
	case ValKindArray:
		if depth+1 > MaxTLVDepth {
			return v, off, ErrMaxDepthExceeded
		}
		if len(src)-off < 2 {
			return v, off, ErrTruncated
		}
		count := int(binary.LittleEndian.Uint16(src[off : off+2]))
		off += 2
		// Quick lower-bound check (at least 1 byte per item) to prevent huge allocations on malicious input.
		if count > len(src)-off {
			return v, off, ErrTruncated
		}
		items := make([]AnyValue, count)
		var err error
		for i := 0; i < count; i++ {
			items[i], off, err = decodeAnyValueDepth(src, off, depth+1)
			if err != nil {
				return v, off, err
			}
		}
		v.ArrayVal = items
		return v, off, nil
	case ValKindKVList:
		if depth+1 > MaxTLVDepth {
			return v, off, ErrMaxDepthExceeded
		}
		if len(src)-off < 2 {
			return v, off, ErrTruncated
		}
		count := int(binary.LittleEndian.Uint16(src[off : off+2]))
		off += 2
		// Each TlvAttr is at least 5 bytes (1 B tag + 4 B key_ref).
		if count*5 > len(src)-off {
			return v, off, ErrTruncated
		}
		attrs := make([]Attr, count)
		var err error
		for i := 0; i < count; i++ {
			attrs[i], off, err = decodeTlvAttrDepth(src, off, depth+1)
			if err != nil {
				return v, off, err
			}
		}
		v.KVListVal = attrs
		return v, off, nil
	default:
		return v, off, ErrInvalidValueTag
	}
}
