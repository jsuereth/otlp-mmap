package mmap

import (
	"encoding/binary"
	"math"
	"unicode/utf8"
)

// WrapFrame prepends the 8-byte frame envelope to payload and zero-pads to 8-byte alignment.
// Used for conformance testing and direct frame serialization.
func WrapFrame(dst []byte, codecID, signalKind uint8, payload []byte) []byte {
	frameLen := FrameEnvelopeSize + len(payload)
	alignedLen := alignUpInt(frameLen, 8)
	start := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(frameLen))
	dst = append(dst, codecID, signalKind, 0, 0)
	dst = append(dst, payload...)
	for len(dst)-start < alignedLen {
		dst = append(dst, 0)
	}
	return dst
}

// UnwrapFrame validates and strips the 8-byte frame envelope from a raw framed slice.
func UnwrapFrame(raw []byte) (Frame, int, error) {
	var f Frame
	if len(raw) < FrameEnvelopeSize {
		return f, 0, ErrTruncated
	}
	frameLen := int32(binary.LittleEndian.Uint32(raw[0:4]))
	if frameLen < FrameEnvelopeSize || int(frameLen) > len(raw) {
		return f, 0, ErrInvalidFrame
	}
	f.CodecID = raw[4]
	f.SignalKind = raw[5]
	f.Flags = binary.LittleEndian.Uint16(raw[6:8])
	if f.Flags != 0 {
		return f, 0, ErrInvalidFrame
	}
	f.Payload = raw[FrameEnvelopeSize:int(frameLen)]
	return f, alignUpInt(int(frameLen), 8), nil
}

// --- Codec 0x01: Measurement (signal_kind = 1, Spec §8.1.A) ---

// Measurement represents a single Codec 0x01 metric measurement.
// Per Spec §8.1.A, Measurement carries NO start_time_unix_nano.
type Measurement struct {
	MetricRef       uint32
	TimeUnixNano    uint64
	IsDouble        bool
	IntValue        int64
	DoubleValue     float64
	NoRecordedValue bool
	HasAttrSetRef   bool
	AttrSetRef      uint32
	HasSpanContext  bool
	SpanContext     SpanContext
	Attributes      []Attr
}

// AppendMeasurement encodes m as a Codec 0x01 payload into dst.
func AppendMeasurement(dst []byte, m *Measurement) ([]byte, error) {
	if len(m.Attributes) > math.MaxUint8 {
		return dst, ErrInvalidFrame
	}
	var flags uint8
	if m.IsDouble {
		flags |= MeasFlagValIsDouble
	}
	if m.HasSpanContext {
		flags |= MeasFlagHasSpanCtx
	}
	if m.HasAttrSetRef {
		flags |= MeasFlagHasAttrSetRef
	}
	if m.NoRecordedValue {
		flags |= MeasFlagNoRecordedValue
	}

	var valBits uint64
	if m.IsDouble {
		valBits = math.Float64bits(m.DoubleValue)
	} else {
		valBits = uint64(m.IntValue)
	}

	dst = append(dst, flags, uint8(len(m.Attributes)), 0, 0)
	dst = binary.LittleEndian.AppendUint32(dst, m.MetricRef)
	dst = binary.LittleEndian.AppendUint64(dst, m.TimeUnixNano)
	dst = binary.LittleEndian.AppendUint64(dst, valBits)

	if m.HasAttrSetRef {
		dst = binary.LittleEndian.AppendUint32(dst, m.AttrSetRef)
	}
	if m.HasSpanContext {
		dst = AppendSpanContext(dst, m.SpanContext)
	}
	var err error
	for i := range m.Attributes {
		dst, err = AppendTlvAttr(dst, m.Attributes[i])
		if err != nil {
			return dst, err
		}
	}
	return dst, nil
}

// DecodeMeasurement decodes a Codec 0x01 Measurement from a frame payload.
func DecodeMeasurement(payload []byte) (Measurement, error) {
	var m Measurement
	if len(payload) < 24 {
		return m, ErrTruncated
	}
	flags := payload[0]
	if flags&^0x0F != 0 {
		return m, ErrInvalidFrame
	}
	attrCount := int(payload[1])
	if binary.LittleEndian.Uint16(payload[2:4]) != 0 {
		return m, ErrInvalidFrame
	}
	m.IsDouble = (flags & MeasFlagValIsDouble) != 0
	m.HasSpanContext = (flags & MeasFlagHasSpanCtx) != 0
	m.HasAttrSetRef = (flags & MeasFlagHasAttrSetRef) != 0
	m.NoRecordedValue = (flags & MeasFlagNoRecordedValue) != 0
	m.MetricRef = binary.LittleEndian.Uint32(payload[4:8])
	m.TimeUnixNano = binary.LittleEndian.Uint64(payload[8:16])
	valBits := binary.LittleEndian.Uint64(payload[16:24])
	if m.IsDouble {
		m.DoubleValue = math.Float64frombits(valBits)
	} else {
		m.IntValue = int64(valBits)
	}

	off := 24
	if m.HasAttrSetRef {
		if len(payload)-off < 4 {
			return m, ErrTruncated
		}
		m.AttrSetRef = binary.LittleEndian.Uint32(payload[off : off+4])
		off += 4
	}
	if m.HasSpanContext {
		var err error
		m.SpanContext, off, err = DecodeSpanContext(payload, off)
		if err != nil {
			return m, err
		}
	}
	if attrCount > 0 {
		if attrCount*5 > len(payload)-off {
			return m, ErrTruncated
		}
		m.Attributes = make([]Attr, attrCount)
		var err error
		for i := 0; i < attrCount; i++ {
			m.Attributes[i], off, err = DecodeTlvAttr(payload, off)
			if err != nil {
				return m, err
			}
		}
	}
	if off != len(payload) {
		return m, ErrInvalidFrame
	}
	return m, nil
}

// --- Codec 0x01: SpanEvent (signal_kind = 2, all 7 kinds, Spec §8.1.B) ---

// LinkRecord represents a span link inside an AddLink SpanEvent (Spec §8.1.B kind 5).
type LinkRecord struct {
	TraceID                [16]byte
	SpanID                 [8]byte
	Flags                  uint32
	DroppedAttributesCount uint32
	TraceState             string
	Attributes             []Attr
}

// SpanEvent represents all 7 Codec 0x01 SpanEvent kinds (Spec §8.1.B).
type SpanEvent struct {
	EventKind   uint8
	ScopeRef    uint32
	TraceID     [16]byte
	SpanID      [8]byte
	TimestampNs uint64

	// StartSpan (kind 1)
	SpanKind               uint8
	Flags                  uint32
	HasParentSpanID        bool
	ParentSpanID           [8]byte
	HasTraceState          bool
	TraceState             string
	HasDroppedAttrs        bool
	DroppedAttributesCount uint32

	// Shared name (StartSpan, ChangeSpanName, AddEvent)
	Name string

	// EndSpan (kind 2) & SetStatus (kind 6)
	StatusCode         uint8
	HasStatusMessage   bool
	StatusMessage      string
	HasDroppedCounts   bool
	DroppedEventsCount uint32
	DroppedLinksCount  uint32

	// Attributes (StartSpan, UpdateAttributes, AddEvent)
	Attributes []Attr

	// AddLink (kind 5)
	Links []LinkRecord
}

// AppendSpanEvent encodes ev as a Codec 0x01 SpanEvent payload into dst.
func AppendSpanEvent(dst []byte, ev *SpanEvent) ([]byte, error) {
	var presenceMask uint8
	var itemCount uint16

	switch ev.EventKind {
	case SpanEventStart:
		if len(ev.Attributes) > math.MaxUint16 {
			return dst, ErrInvalidFrame
		}
		itemCount = uint16(len(ev.Attributes))
		if ev.HasParentSpanID {
			presenceMask |= StartSpanHasParentSpanID
		}
		if ev.HasTraceState {
			presenceMask |= StartSpanHasTraceState
		}
		if ev.HasDroppedAttrs {
			presenceMask |= StartSpanHasDroppedAttrs
		}
	case SpanEventEnd:
		if ev.HasStatusMessage {
			presenceMask |= EndSpanHasStatusMsg
		}
		if ev.HasDroppedCounts {
			presenceMask |= EndSpanHasDroppedCounts
		}
	case SpanEventChangeName:
		// presenceMask = 0, itemCount = 0
	case SpanEventUpdateAttributes:
		if len(ev.Attributes) > math.MaxUint16 {
			return dst, ErrInvalidFrame
		}
		itemCount = uint16(len(ev.Attributes))
		if ev.HasDroppedAttrs {
			presenceMask |= UpdateAttrsHasDroppedAttrs
		}
	case SpanEventAddLink:
		if len(ev.Links) == 0 || len(ev.Links) > math.MaxUint16 {
			return dst, ErrInvalidFrame
		}
		itemCount = uint16(len(ev.Links))
	case SpanEventSetStatus:
		if ev.HasStatusMessage {
			presenceMask |= SetStatusHasStatusMsg
		}
	case SpanEventAddEvent:
		if len(ev.Attributes) > math.MaxUint16 {
			return dst, ErrInvalidFrame
		}
		itemCount = uint16(len(ev.Attributes))
		if ev.HasDroppedAttrs {
			presenceMask |= AddEventHasDroppedAttrs
		}
	default:
		return dst, ErrInvalidFrame
	}

	// Common 40-byte fixed header.
	dst = append(dst, ev.EventKind, presenceMask)
	dst = binary.LittleEndian.AppendUint16(dst, itemCount)
	dst = binary.LittleEndian.AppendUint32(dst, ev.ScopeRef)
	dst = append(dst, ev.TraceID[:]...)
	dst = append(dst, ev.SpanID[:]...)
	dst = binary.LittleEndian.AppendUint64(dst, ev.TimestampNs)

	var err error
	switch ev.EventKind {
	case SpanEventStart:
		dst = append(dst, ev.SpanKind, 0, 0, 0)
		dst = binary.LittleEndian.AppendUint32(dst, ev.Flags)
		if ev.HasParentSpanID {
			dst = append(dst, ev.ParentSpanID[:]...)
		}
		if ev.HasDroppedAttrs {
			dst = binary.LittleEndian.AppendUint32(dst, ev.DroppedAttributesCount)
		}
		dst, err = AppendLpStr(dst, ev.Name)
		if err != nil {
			return dst, err
		}
		if ev.HasTraceState {
			dst, err = AppendLpStr(dst, ev.TraceState)
			if err != nil {
				return dst, err
			}
		}
		for i := range ev.Attributes {
			dst, err = AppendTlvAttr(dst, ev.Attributes[i])
			if err != nil {
				return dst, err
			}
		}

	case SpanEventEnd:
		dst = append(dst, ev.StatusCode, 0, 0, 0)
		if ev.HasDroppedCounts {
			dst = binary.LittleEndian.AppendUint32(dst, ev.DroppedAttributesCount)
			dst = binary.LittleEndian.AppendUint32(dst, ev.DroppedEventsCount)
			dst = binary.LittleEndian.AppendUint32(dst, ev.DroppedLinksCount)
		}
		if ev.HasStatusMessage {
			dst, err = AppendLpStr(dst, ev.StatusMessage)
			if err != nil {
				return dst, err
			}
		}

	case SpanEventChangeName:
		dst, err = AppendLpStr(dst, ev.Name)
		if err != nil {
			return dst, err
		}

	case SpanEventUpdateAttributes:
		if ev.HasDroppedAttrs {
			dst = binary.LittleEndian.AppendUint32(dst, ev.DroppedAttributesCount)
		}
		for i := range ev.Attributes {
			dst, err = AppendTlvAttr(dst, ev.Attributes[i])
			if err != nil {
				return dst, err
			}
		}

	case SpanEventAddLink:
		for i := range ev.Links {
			lk := &ev.Links[i]
			if len(lk.Attributes) > math.MaxUint16 || len(lk.TraceState) > math.MaxUint16 {
				return dst, ErrInvalidFrame
			}
			if !utf8.ValidString(lk.TraceState) {
				return dst, ErrInvalidUTF8
			}
			dst = append(dst, lk.TraceID[:]...)
			dst = append(dst, lk.SpanID[:]...)
			dst = binary.LittleEndian.AppendUint32(dst, lk.Flags)
			dst = binary.LittleEndian.AppendUint32(dst, lk.DroppedAttributesCount)
			dst = binary.LittleEndian.AppendUint16(dst, uint16(len(lk.Attributes)))
			dst = binary.LittleEndian.AppendUint16(dst, uint16(len(lk.TraceState)))
			dst = append(dst, lk.TraceState...)
			for j := range lk.Attributes {
				dst, err = AppendTlvAttr(dst, lk.Attributes[j])
				if err != nil {
					return dst, err
				}
			}
		}

	case SpanEventSetStatus:
		dst = append(dst, ev.StatusCode, 0, 0, 0)
		if ev.HasStatusMessage {
			dst, err = AppendLpStr(dst, ev.StatusMessage)
			if err != nil {
				return dst, err
			}
		}

	case SpanEventAddEvent:
		if ev.HasDroppedAttrs {
			dst = binary.LittleEndian.AppendUint32(dst, ev.DroppedAttributesCount)
		}
		dst, err = AppendLpStr(dst, ev.Name)
		if err != nil {
			return dst, err
		}
		for i := range ev.Attributes {
			dst, err = AppendTlvAttr(dst, ev.Attributes[i])
			if err != nil {
				return dst, err
			}
		}
	}
	return dst, nil
}

// DecodeSpanEvent decodes a Codec 0x01 SpanEvent from a frame payload.
func DecodeSpanEvent(payload []byte) (SpanEvent, error) {
	var ev SpanEvent
	if len(payload) < 40 {
		return ev, ErrTruncated
	}
	ev.EventKind = payload[0]
	presenceMask := payload[1]
	itemCount := int(binary.LittleEndian.Uint16(payload[2:4]))
	ev.ScopeRef = binary.LittleEndian.Uint32(payload[4:8])
	copy(ev.TraceID[:], payload[8:24])
	copy(ev.SpanID[:], payload[24:32])
	ev.TimestampNs = binary.LittleEndian.Uint64(payload[32:40])

	off := 40
	var err error

	switch ev.EventKind {
	case SpanEventStart:
		if presenceMask&^0x07 != 0 {
			return ev, ErrInvalidFrame
		}
		if len(payload)-off < 8 {
			return ev, ErrTruncated
		}
		ev.SpanKind = payload[off]
		if payload[off+1] != 0 || payload[off+2] != 0 || payload[off+3] != 0 {
			return ev, ErrInvalidFrame
		}
		ev.Flags = binary.LittleEndian.Uint32(payload[off+4 : off+8])
		off += 8
		if presenceMask&StartSpanHasParentSpanID != 0 {
			if len(payload)-off < 8 {
				return ev, ErrTruncated
			}
			ev.HasParentSpanID = true
			copy(ev.ParentSpanID[:], payload[off:off+8])
			off += 8
		}
		if presenceMask&StartSpanHasDroppedAttrs != 0 {
			if len(payload)-off < 4 {
				return ev, ErrTruncated
			}
			ev.HasDroppedAttrs = true
			ev.DroppedAttributesCount = binary.LittleEndian.Uint32(payload[off : off+4])
			off += 4
		}
		ev.Name, off, err = DecodeLpStr(payload, off)
		if err != nil {
			return ev, err
		}
		if presenceMask&StartSpanHasTraceState != 0 {
			ev.HasTraceState = true
			ev.TraceState, off, err = DecodeLpStr(payload, off)
			if err != nil {
				return ev, err
			}
		}
		ev.Attributes, off, err = decodeAttrSlice(payload, off, itemCount)
		if err != nil {
			return ev, err
		}

	case SpanEventEnd:
		if presenceMask&^0x03 != 0 || itemCount != 0 {
			return ev, ErrInvalidFrame
		}
		if len(payload)-off < 4 {
			return ev, ErrTruncated
		}
		ev.StatusCode = payload[off]
		if payload[off+1] != 0 || payload[off+2] != 0 || payload[off+3] != 0 {
			return ev, ErrInvalidFrame
		}
		off += 4
		if presenceMask&EndSpanHasDroppedCounts != 0 {
			if len(payload)-off < 12 {
				return ev, ErrTruncated
			}
			ev.HasDroppedCounts = true
			ev.DroppedAttributesCount = binary.LittleEndian.Uint32(payload[off : off+4])
			ev.DroppedEventsCount = binary.LittleEndian.Uint32(payload[off+4 : off+8])
			ev.DroppedLinksCount = binary.LittleEndian.Uint32(payload[off+8 : off+12])
			off += 12
		}
		if presenceMask&EndSpanHasStatusMsg != 0 {
			ev.HasStatusMessage = true
			ev.StatusMessage, off, err = DecodeLpStr(payload, off)
			if err != nil {
				return ev, err
			}
		}

	case SpanEventChangeName:
		if presenceMask != 0 || itemCount != 0 {
			return ev, ErrInvalidFrame
		}
		ev.Name, off, err = DecodeLpStr(payload, off)
		if err != nil {
			return ev, err
		}

	case SpanEventUpdateAttributes:
		if presenceMask&^0x01 != 0 {
			return ev, ErrInvalidFrame
		}
		if presenceMask&UpdateAttrsHasDroppedAttrs != 0 {
			if len(payload)-off < 4 {
				return ev, ErrTruncated
			}
			ev.HasDroppedAttrs = true
			ev.DroppedAttributesCount = binary.LittleEndian.Uint32(payload[off : off+4])
			off += 4
		}
		ev.Attributes, off, err = decodeAttrSlice(payload, off, itemCount)
		if err != nil {
			return ev, err
		}

	case SpanEventAddLink:
		if presenceMask != 0 || itemCount == 0 {
			return ev, ErrInvalidFrame
		}
		if itemCount*36 > len(payload)-off {
			return ev, ErrTruncated
		}
		ev.Links = make([]LinkRecord, itemCount)
		for i := 0; i < itemCount; i++ {
			if len(payload)-off < 36 {
				return ev, ErrTruncated
			}
			var lk LinkRecord
			copy(lk.TraceID[:], payload[off:off+16])
			copy(lk.SpanID[:], payload[off+16:off+24])
			lk.Flags = binary.LittleEndian.Uint32(payload[off+24 : off+28])
			lk.DroppedAttributesCount = binary.LittleEndian.Uint32(payload[off+28 : off+32])
			attrCnt := int(binary.LittleEndian.Uint16(payload[off+32 : off+34]))
			tsLen := int(binary.LittleEndian.Uint16(payload[off+34 : off+36]))
			off += 36
			if len(payload)-off < tsLen {
				return ev, ErrTruncated
			}
			tsBytes := payload[off : off+tsLen]
			if !utf8.Valid(tsBytes) {
				return ev, ErrInvalidUTF8
			}
			lk.TraceState = string(tsBytes)
			off += tsLen
			lk.Attributes, off, err = decodeAttrSlice(payload, off, attrCnt)
			if err != nil {
				return ev, err
			}
			ev.Links[i] = lk
		}

	case SpanEventSetStatus:
		if presenceMask&^0x01 != 0 || itemCount != 0 {
			return ev, ErrInvalidFrame
		}
		if len(payload)-off < 4 {
			return ev, ErrTruncated
		}
		ev.StatusCode = payload[off]
		if payload[off+1] != 0 || payload[off+2] != 0 || payload[off+3] != 0 {
			return ev, ErrInvalidFrame
		}
		off += 4
		if presenceMask&SetStatusHasStatusMsg != 0 {
			ev.HasStatusMessage = true
			ev.StatusMessage, off, err = DecodeLpStr(payload, off)
			if err != nil {
				return ev, err
			}
		}

	case SpanEventAddEvent:
		if presenceMask&^0x01 != 0 {
			return ev, ErrInvalidFrame
		}
		if presenceMask&AddEventHasDroppedAttrs != 0 {
			if len(payload)-off < 4 {
				return ev, ErrTruncated
			}
			ev.HasDroppedAttrs = true
			ev.DroppedAttributesCount = binary.LittleEndian.Uint32(payload[off : off+4])
			off += 4
		}
		ev.Name, off, err = DecodeLpStr(payload, off)
		if err != nil {
			return ev, err
		}
		ev.Attributes, off, err = decodeAttrSlice(payload, off, itemCount)
		if err != nil {
			return ev, err
		}

	default:
		return ev, ErrInvalidFrame
	}

	if off != len(payload) {
		return ev, ErrInvalidFrame
	}
	return ev, nil
}

func decodeAttrSlice(payload []byte, off, count int) ([]Attr, int, error) {
	if count == 0 {
		return nil, off, nil
	}
	if count*5 > len(payload)-off {
		return nil, off, ErrTruncated
	}
	attrs := make([]Attr, count)
	var err error
	for i := 0; i < count; i++ {
		attrs[i], off, err = DecodeTlvAttr(payload, off)
		if err != nil {
			return nil, off, err
		}
	}
	return attrs, off, nil
}

// --- Codec 0x01: LogEvent (signal_kind = 3, Spec §8.1.C) ---

// LogEvent represents a single Codec 0x01 log record (Spec §8.1.C).
type LogEvent struct {
	ScopeRef               uint32
	TimeUnixNano           uint64
	SeverityNumber         uint8
	HasObservedTS          bool
	ObservedTimeUnixNano   uint64
	HasEventName           bool
	EventNameRef           uint32
	HasDroppedAttrs        bool
	DroppedAttributesCount uint32
	HasSpanContext         bool
	SpanContext            SpanContext
	HasSeverityText        bool
	SeverityText           string
	HasBody                bool
	Body                   AnyValue
	Attributes             []Attr
}

// AppendLogEvent encodes logEv as a Codec 0x01 LogEvent payload into dst.
func AppendLogEvent(dst []byte, l *LogEvent) ([]byte, error) {
	if len(l.Attributes) > math.MaxUint16 || l.SeverityNumber > 24 {
		return dst, ErrInvalidFrame
	}
	var mask uint8
	if l.HasObservedTS {
		mask |= LogHasObservedTS
	}
	if l.HasEventName {
		mask |= LogHasEventName
	}
	if l.HasSeverityText {
		mask |= LogHasSeverityText
	}
	if l.HasSpanContext {
		mask |= LogHasSpanCtx
	}
	if l.HasBody {
		mask |= LogHasBody
	}
	if l.HasDroppedAttrs {
		mask |= LogHasDroppedAttrs
	}

	// Fixed 16-byte base header.
	dst = append(dst, mask, l.SeverityNumber)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(l.Attributes)))
	dst = binary.LittleEndian.AppendUint32(dst, l.ScopeRef)
	dst = binary.LittleEndian.AppendUint64(dst, l.TimeUnixNano)

	// Optional trailer in strict Spec §8.1.C order.
	var err error
	if l.HasObservedTS {
		dst = binary.LittleEndian.AppendUint64(dst, l.ObservedTimeUnixNano)
	}
	if l.HasEventName {
		dst = binary.LittleEndian.AppendUint32(dst, l.EventNameRef)
	}
	if l.HasDroppedAttrs {
		dst = binary.LittleEndian.AppendUint32(dst, l.DroppedAttributesCount)
	}
	if l.HasSpanContext {
		dst = AppendSpanContext(dst, l.SpanContext)
	}
	if l.HasSeverityText {
		dst, err = AppendLpStr(dst, l.SeverityText)
		if err != nil {
			return dst, err
		}
	}
	if l.HasBody {
		dst, err = AppendAnyValue(dst, l.Body)
		if err != nil {
			return dst, err
		}
	}
	for i := range l.Attributes {
		dst, err = AppendTlvAttr(dst, l.Attributes[i])
		if err != nil {
			return dst, err
		}
	}
	return dst, nil
}

// DecodeLogEvent decodes a Codec 0x01 LogEvent from a frame payload.
func DecodeLogEvent(payload []byte) (LogEvent, error) {
	var l LogEvent
	if len(payload) < 16 {
		return l, ErrTruncated
	}
	mask := payload[0]
	if mask&^0x3F != 0 {
		return l, ErrInvalidFrame
	}
	l.SeverityNumber = payload[1]
	if l.SeverityNumber > 24 {
		return l, ErrInvalidFrame
	}
	attrCount := int(binary.LittleEndian.Uint16(payload[2:4]))
	l.ScopeRef = binary.LittleEndian.Uint32(payload[4:8])
	l.TimeUnixNano = binary.LittleEndian.Uint64(payload[8:16])

	off := 16
	var err error

	if mask&LogHasObservedTS != 0 {
		if len(payload)-off < 8 {
			return l, ErrTruncated
		}
		l.HasObservedTS = true
		l.ObservedTimeUnixNano = binary.LittleEndian.Uint64(payload[off : off+8])
		off += 8
	}
	if mask&LogHasEventName != 0 {
		if len(payload)-off < 4 {
			return l, ErrTruncated
		}
		l.HasEventName = true
		l.EventNameRef = binary.LittleEndian.Uint32(payload[off : off+4])
		off += 4
	}
	if mask&LogHasDroppedAttrs != 0 {
		if len(payload)-off < 4 {
			return l, ErrTruncated
		}
		l.HasDroppedAttrs = true
		l.DroppedAttributesCount = binary.LittleEndian.Uint32(payload[off : off+4])
		off += 4
	}
	if mask&LogHasSpanCtx != 0 {
		l.HasSpanContext = true
		l.SpanContext, off, err = DecodeSpanContext(payload, off)
		if err != nil {
			return l, err
		}
	}
	if mask&LogHasSeverityText != 0 {
		l.HasSeverityText = true
		l.SeverityText, off, err = DecodeLpStr(payload, off)
		if err != nil {
			return l, err
		}
	}
	if mask&LogHasBody != 0 {
		l.HasBody = true
		l.Body, off, err = DecodeAnyValue(payload, off)
		if err != nil {
			return l, err
		}
	}
	l.Attributes, off, err = decodeAttrSlice(payload, off, attrCount)
	if err != nil {
		return l, err
	}
	if off != len(payload) {
		return l, ErrInvalidFrame
	}
	return l, nil
}
