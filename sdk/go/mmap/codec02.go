package mmap

import (
	"encoding/binary"
	"math"
	"sync"
	"time"
	"unicode/utf8"
)

// ColumnarMetricsBatch represents a Codec 0x02 Metrics micro-batch (Spec §8.2.D).
type ColumnarMetricsBatch struct {
	Rows []Measurement
}

// EncodeColumnarMetrics encodes rows into a Codec 0x02 Columnar SoA Metrics payload (without the 8B frame envelope).
// Enforces hard Spec §2.2 / §8.2 limits: 1 <= row_count <= 256, total_attrs <= 4096, and 8 + payload_len <= maxFrameSize (<= 8192).
func EncodeColumnarMetrics(dst []byte, rows []Measurement, maxFrameSize uint32) ([]byte, error) {
	n := len(rows)
	if n == 0 || n > MaxColumnarRows {
		return dst, ErrBatchLimitExceeded
	}
	if maxFrameSize == 0 || maxFrameSize > MaxColumnarFrame {
		maxFrameSize = MaxColumnarFrame
	}

	// Determine batch flags: DELTA_TS_U32, UNIFORM_REF, HAS_ATTR_SETS, HAS_AUX.
	uniformRef := rows[0].MetricRef
	isUniform := true
	minTS := rows[0].TimeUnixNano
	maxTS := rows[0].TimeUnixNano
	hasAttrSets := false
	totalAttrs := 0
	exemplarCount := 0

	for i := range rows {
		r := &rows[i]
		if r.MetricRef != uniformRef {
			isUniform = false
		}
		if r.TimeUnixNano < minTS {
			minTS = r.TimeUnixNano
		}
		if r.TimeUnixNano > maxTS {
			maxTS = r.TimeUnixNano
		}
		if r.HasAttrSetRef && r.AttrSetRef != 0 {
			hasAttrSets = true
		}
		totalAttrs += len(r.Attributes)
		if r.HasSpanContext {
			exemplarCount++
		}
	}
	if totalAttrs > MaxColumnarAttrs {
		return dst, ErrBatchLimitExceeded
	}

	var batchFlags uint16
	useDeltaTS := (maxTS - minTS) <= math.MaxUint32
	if useDeltaTS {
		batchFlags |= BatchFlagDeltaTSU32
	}
	if isUniform {
		batchFlags |= BatchFlagUniformRef
	}
	if exemplarCount > 0 {
		batchFlags |= BatchFlagHasAux
	}
	if hasAttrSets {
		batchFlags |= BatchFlagHasAttrSets
	}

	// Build CSR attribute columns + wide_vals + arenas (with intra-batch string deduplication).
	var wideVals []uint64
	var attrKeyRefs []uint32
	var attrValU32 []uint32
	var attrOffsets []uint16
	var attrValTags []uint8
	var stringArena []byte
	var bytesArena []byte

	if totalAttrs > 0 {
		attrKeyRefs = make([]uint32, 0, totalAttrs)
		attrValU32 = make([]uint32, 0, totalAttrs)
		attrOffsets = make([]uint16, n+1)
		attrValTags = make([]uint8, 0, totalAttrs)
		strIndex := make(map[string]uint32, 16)

		internArenaString := func(s string) (uint32, error) {
			if !utf8.ValidString(s) {
				return 0, ErrInvalidUTF8
			}
			if packed, ok := strIndex[s]; ok {
				return packed, nil
			}
			if len(stringArena)+len(s) > math.MaxUint16 || len(s) > math.MaxUint16 {
				return 0, ErrBatchLimitExceeded
			}
			off := uint32(len(stringArena))
			stringArena = append(stringArena, s...)
			packed := off | (uint32(len(s)) << 16)
			strIndex[s] = packed
			return packed, nil
		}

		for i := range rows {
			attrOffsets[i] = uint16(len(attrKeyRefs))
			for j := range rows[i].Attributes {
				a := &rows[i].Attributes[j]
				if a.KeyRef > math.MaxUint32 {
					return dst, ErrBatchLimitExceeded
				}
				attrKeyRefs = append(attrKeyRefs, uint32(a.KeyRef))

				tag, valU32, err := encodeColumnarValue(a.Value, &wideVals, internArenaString, &bytesArena)
				if err != nil {
					return dst, err
				}
				attrValTags = append(attrValTags, tag)
				attrValU32 = append(attrValU32, valU32)
			}
		}
		attrOffsets[n] = uint16(len(attrKeyRefs))
	}

	if len(wideVals) > math.MaxUint16 || len(stringArena) > math.MaxUint16 || len(bytesArena) > math.MaxUint16 {
		return dst, ErrBatchLimitExceeded
	}

	startLen := len(dst)
	// Reserve 32-byte Columnar Batch Header.
	dst = append(dst, make([]byte, 32)...)

	padRel := func(align int) {
		rel := len(dst) - startLen
		rem := rel % align
		if rem != 0 {
			for k := 0; k < align-rem; k++ {
				dst = append(dst, 0)
			}
		}
	}

	// 1. values[row_count]: u64[] (align 8)
	padRel(8)
	for i := range rows {
		var bits uint64
		if rows[i].IsDouble {
			bits = math.Float64bits(rows[i].DoubleValue)
		} else {
			bits = uint64(rows[i].IntValue)
		}
		dst = binary.LittleEndian.AppendUint64(dst, bits)
	}

	// 2. timestamps[row_count]
	if useDeltaTS {
		padRel(4)
		for i := range rows {
			dt := uint32(rows[i].TimeUnixNano - minTS)
			dst = binary.LittleEndian.AppendUint32(dst, dt)
		}
	} else {
		padRel(8)
		for i := range rows {
			dst = binary.LittleEndian.AppendUint64(dst, rows[i].TimeUnixNano)
		}
	}

	// 3. metric_refs[row_count]: u32[] (omitted if UNIFORM_REF == 1)
	if !isUniform {
		padRel(4)
		for i := range rows {
			dst = binary.LittleEndian.AppendUint32(dst, rows[i].MetricRef)
		}
	}

	// 4. attr_set_refs[row_count]: u32[] (omitted if HAS_ATTR_SETS == 0)
	if hasAttrSets {
		padRel(4)
		for i := range rows {
			if rows[i].HasAttrSetRef {
				dst = binary.LittleEndian.AppendUint32(dst, rows[i].AttrSetRef)
			} else {
				dst = binary.LittleEndian.AppendUint32(dst, 0)
			}
		}
	}

	// 5. row_flags[row_count]: u8[] (align 1)
	for i := range rows {
		var rf uint8
		if rows[i].IsDouble {
			rf |= ColMetricRowValIsDouble
		}
		if rows[i].HasSpanContext {
			rf |= ColMetricRowHasExemplar
		}
		if rows[i].NoRecordedValue {
			rf |= ColMetricRowNoRecordedValue
		}
		if rows[i].HasAttrSetRef && rows[i].AttrSetRef != 0 {
			rf |= ColMetricRowUsesAttrSet
		}
		dst = append(dst, rf)
	}

	// 6. Shared CSR Attribute & Arena Section (Spec §8.2.C).
	if len(wideVals) > 0 {
		padRel(8)
		for _, w := range wideVals {
			dst = binary.LittleEndian.AppendUint64(dst, w)
		}
	}
	if totalAttrs > 0 {
		padRel(4)
		for _, k := range attrKeyRefs {
			dst = binary.LittleEndian.AppendUint32(dst, k)
		}
		padRel(4)
		for _, v := range attrValU32 {
			dst = binary.LittleEndian.AppendUint32(dst, v)
		}
		padRel(2)
		for _, o := range attrOffsets {
			dst = binary.LittleEndian.AppendUint16(dst, o)
		}
		dst = append(dst, attrValTags...)
	}
	if len(stringArena) > 0 {
		dst = append(dst, stringArena...)
	}
	if len(bytesArena) > 0 {
		dst = append(dst, bytesArena...)
	}

	// 7. Sparse Aux Section — Exemplars (align 4; present iff HAS_AUX == 1).
	var auxOffset uint32
	if exemplarCount > 0 {
		padRel(4)
		auxOffset = uint32(len(dst) - startLen)
		dst = binary.LittleEndian.AppendUint16(dst, uint16(exemplarCount))
		dst = binary.LittleEndian.AppendUint16(dst, 0)
		for i := range rows {
			if rows[i].HasSpanContext {
				dst = binary.LittleEndian.AppendUint16(dst, uint16(i))
				dst = binary.LittleEndian.AppendUint16(dst, 0)
				dst = AppendSpanContext(dst, rows[i].SpanContext)
			}
		}
	}

	payloadLen := len(dst) - startLen
	if uint32(alignUpInt(FrameEnvelopeSize+payloadLen, 8)) > maxFrameSize {
		return dst[:startLen], ErrBatchLimitExceeded
	}

	// Populate 32-byte Columnar Batch Header.
	hdr := dst[startLen : startLen+32]
	binary.LittleEndian.PutUint16(hdr[0:2], uint16(n))
	binary.LittleEndian.PutUint16(hdr[2:4], batchFlags)
	if isUniform {
		binary.LittleEndian.PutUint32(hdr[4:8], uniformRef)
	} else {
		binary.LittleEndian.PutUint32(hdr[4:8], 0)
	}
	if useDeltaTS {
		binary.LittleEndian.PutUint64(hdr[8:16], minTS)
	} else {
		binary.LittleEndian.PutUint64(hdr[8:16], 0)
	}
	binary.LittleEndian.PutUint16(hdr[16:18], uint16(totalAttrs))
	binary.LittleEndian.PutUint16(hdr[18:20], uint16(len(wideVals)))
	binary.LittleEndian.PutUint16(hdr[20:22], uint16(len(stringArena)))
	binary.LittleEndian.PutUint16(hdr[22:24], uint16(len(bytesArena)))
	binary.LittleEndian.PutUint32(hdr[24:28], auxOffset)
	binary.LittleEndian.PutUint32(hdr[28:32], 0)

	return dst, nil
}

func encodeColumnarValue(
	v AnyValue,
	wideVals *[]uint64,
	internStr func(string) (uint32, error),
	bytesArena *[]byte,
) (uint8, uint32, error) {
	switch v.Kind {
	case ValKindEmpty:
		return ValKindEmpty, 0, nil
	case ValKindString:
		packed, err := internStr(v.StringVal)
		return ValKindString, packed, err
	case ValKindBoolFalse:
		if v.BoolVal {
			return ValKindBoolTrue, 0, nil
		}
		return ValKindBoolFalse, 0, nil
	case ValKindBoolTrue:
		return ValKindBoolTrue, 0, nil
	case ValKindInt32, ValKindInt64:
		if v.IntVal >= math.MinInt32 && v.IntVal <= math.MaxInt32 {
			return ValKindInt32, uint32(int32(v.IntVal)), nil
		}
		idx := uint32(len(*wideVals))
		*wideVals = append(*wideVals, uint64(v.IntVal))
		return ValKindInt64, idx, nil
	case ValKindDouble:
		idx := uint32(len(*wideVals))
		*wideVals = append(*wideVals, math.Float64bits(v.FloatVal))
		return ValKindDouble, idx, nil
	case ValKindBytes:
		if len(*bytesArena)+len(v.BytesVal) > math.MaxUint16 || len(v.BytesVal) > math.MaxUint16 {
			return 0, 0, ErrBatchLimitExceeded
		}
		off := uint32(len(*bytesArena))
		*bytesArena = append(*bytesArena, v.BytesVal...)
		return ValKindBytes, off | (uint32(len(v.BytesVal)) << 16), nil
	case ValKindValueRef32, ValKindValueRef64:
		if v.RefVal <= math.MaxUint32 {
			return ValKindValueRef32, uint32(v.RefVal), nil
		}
		idx := uint32(len(*wideVals))
		*wideVals = append(*wideVals, v.RefVal)
		return ValKindValueRef64, idx, nil
	case ValKindArray, ValKindKVList:
		encoded, err := AppendAnyValue(nil, v)
		if err != nil {
			return 0, 0, err
		}
		if len(*bytesArena)+len(encoded) > math.MaxUint16 || len(encoded) > math.MaxUint16 {
			return 0, 0, ErrBatchLimitExceeded
		}
		off := uint32(len(*bytesArena))
		*bytesArena = append(*bytesArena, encoded...)
		return ColTagNestedTLV, off | (uint32(len(encoded)) << 16), nil
	default:
		return 0, 0, ErrInvalidValueTag
	}
}

// DecodeColumnarMetrics decodes a Codec 0x02 Columnar SoA Metrics payload with full
// security bounds validation (row_count <= 256, total_attrs <= 4096, monotonic CSR offsets,
// single-pass UTF-8 validation on string_arena, depth cap 64 on NestedTLV).
func DecodeColumnarMetrics(payload []byte) (ColumnarMetricsBatch, error) {
	var batch ColumnarMetricsBatch
	if len(payload) < 32 {
		return batch, ErrTruncated
	}
	if FrameEnvelopeSize+len(payload) > MaxColumnarFrame {
		return batch, ErrBatchLimitExceeded
	}

	rowCount := int(binary.LittleEndian.Uint16(payload[0:2]))
	batchFlags := binary.LittleEndian.Uint16(payload[2:4])
	uniformRef := binary.LittleEndian.Uint32(payload[4:8])
	baseTS := binary.LittleEndian.Uint64(payload[8:16])
	totalAttrs := int(binary.LittleEndian.Uint16(payload[16:18]))
	wideValCount := int(binary.LittleEndian.Uint16(payload[18:20]))
	stringArenaBytes := int(binary.LittleEndian.Uint16(payload[20:22]))
	bytesArenaBytes := int(binary.LittleEndian.Uint16(payload[22:24]))
	auxSectionOffset := int(binary.LittleEndian.Uint32(payload[24:28]))
	reserved := binary.LittleEndian.Uint32(payload[28:32])

	if rowCount == 0 || rowCount > MaxColumnarRows {
		return batch, ErrBatchLimitExceeded
	}
	if totalAttrs > MaxColumnarAttrs {
		return batch, ErrBatchLimitExceeded
	}
	if batchFlags&^0x000F != 0 || reserved != 0 {
		return batch, ErrInvalidFrame
	}
	useDeltaTS := (batchFlags & BatchFlagDeltaTSU32) != 0
	isUniform := (batchFlags & BatchFlagUniformRef) != 0
	hasAux := (batchFlags & BatchFlagHasAux) != 0
	hasAttrSets := (batchFlags & BatchFlagHasAttrSets) != 0
	if !useDeltaTS && baseTS != 0 {
		return batch, ErrInvalidFrame
	}
	if !isUniform && uniformRef != 0 {
		return batch, ErrInvalidFrame
	}
	if !hasAux && auxSectionOffset != 0 {
		return batch, ErrInvalidFrame
	}

	cur := 32
	alignCur := func(a int) error {
		next := alignUpInt(cur, a)
		if next > len(payload) {
			return ErrTruncated
		}
		for i := cur; i < next; i++ {
			if payload[i] != 0 {
				return ErrInvalidFrame
			}
		}
		cur = next
		return nil
	}

	// 1. values[rowCount]: u64[]
	if err := alignCur(8); err != nil {
		return batch, err
	}
	if len(payload)-cur < rowCount*8 {
		return batch, ErrTruncated
	}
	rawVals := payload[cur : cur+rowCount*8]
	cur += rowCount * 8

	// 2. timestamps[rowCount]
	var tsRaw []byte
	if useDeltaTS {
		if err := alignCur(4); err != nil {
			return batch, err
		}
		if len(payload)-cur < rowCount*4 {
			return batch, ErrTruncated
		}
		tsRaw = payload[cur : cur+rowCount*4]
		cur += rowCount * 4
	} else {
		if err := alignCur(8); err != nil {
			return batch, err
		}
		if len(payload)-cur < rowCount*8 {
			return batch, ErrTruncated
		}
		tsRaw = payload[cur : cur+rowCount*8]
		cur += rowCount * 8
	}

	// 3. metric_refs[rowCount]
	var metricRefsRaw []byte
	if !isUniform {
		if err := alignCur(4); err != nil {
			return batch, err
		}
		if len(payload)-cur < rowCount*4 {
			return batch, ErrTruncated
		}
		metricRefsRaw = payload[cur : cur+rowCount*4]
		cur += rowCount * 4
	}

	// 4. attr_set_refs[rowCount]
	var attrSetRefsRaw []byte
	if hasAttrSets {
		if err := alignCur(4); err != nil {
			return batch, err
		}
		if len(payload)-cur < rowCount*4 {
			return batch, ErrTruncated
		}
		attrSetRefsRaw = payload[cur : cur+rowCount*4]
		cur += rowCount * 4
	}

	// 5. row_flags[rowCount]
	if len(payload)-cur < rowCount {
		return batch, ErrTruncated
	}
	rowFlags := payload[cur : cur+rowCount]
	cur += rowCount

	// 6. Shared CSR Attribute & Arena Section.
	var wideVals []uint64
	if wideValCount > 0 {
		if err := alignCur(8); err != nil {
			return batch, err
		}
		if len(payload)-cur < wideValCount*8 {
			return batch, ErrTruncated
		}
		wideVals = make([]uint64, wideValCount)
		for i := 0; i < wideValCount; i++ {
			wideVals[i] = binary.LittleEndian.Uint64(payload[cur : cur+8])
			cur += 8
		}
	}

	var keyRefsRaw, valU32Raw, offsetsRaw, valTagsRaw []byte
	if totalAttrs > 0 {
		if err := alignCur(4); err != nil {
			return batch, err
		}
		if len(payload)-cur < totalAttrs*4 {
			return batch, ErrTruncated
		}
		keyRefsRaw = payload[cur : cur+totalAttrs*4]
		cur += totalAttrs * 4

		if err := alignCur(4); err != nil {
			return batch, err
		}
		if len(payload)-cur < totalAttrs*4 {
			return batch, ErrTruncated
		}
		valU32Raw = payload[cur : cur+totalAttrs*4]
		cur += totalAttrs * 4

		if err := alignCur(2); err != nil {
			return batch, err
		}
		if len(payload)-cur < (rowCount+1)*2 {
			return batch, ErrTruncated
		}
		offsetsRaw = payload[cur : cur+(rowCount+1)*2]
		cur += (rowCount + 1) * 2

		if len(payload)-cur < totalAttrs {
			return batch, ErrTruncated
		}
		valTagsRaw = payload[cur : cur+totalAttrs]
		cur += totalAttrs
	}

	var stringArena []byte
	if stringArenaBytes > 0 {
		if len(payload)-cur < stringArenaBytes {
			return batch, ErrTruncated
		}
		stringArena = payload[cur : cur+stringArenaBytes]
		cur += stringArenaBytes
		// Mandatory single-pass UTF-8 validation (Spec §8.2.C).
		if !utf8.Valid(stringArena) {
			return batch, ErrInvalidUTF8
		}
	}

	var bytesArena []byte
	if bytesArenaBytes > 0 {
		if len(payload)-cur < bytesArenaBytes {
			return batch, ErrTruncated
		}
		bytesArena = payload[cur : cur+bytesArenaBytes]
		cur += bytesArenaBytes
	}

	// Validate CSR offsets if totalAttrs > 0.
	var offsets []uint16
	if totalAttrs > 0 {
		offsets = make([]uint16, rowCount+1)
		for i := 0; i <= rowCount; i++ {
			offsets[i] = binary.LittleEndian.Uint16(offsetsRaw[i*2 : i*2+2])
		}
		if offsets[0] != 0 || int(offsets[rowCount]) != totalAttrs {
			return batch, ErrInvalidFrame
		}
		for i := 0; i < rowCount; i++ {
			if offsets[i] > offsets[i+1] {
				return batch, ErrInvalidFrame
			}
		}
	}

	// Reconstruct rows.
	rows := make([]Measurement, rowCount)
	for i := 0; i < rowCount; i++ {
		rf := rowFlags[i]
		if rf&^0x0F != 0 {
			return batch, ErrInvalidFrame
		}
		m := &rows[i]
		m.IsDouble = (rf & ColMetricRowValIsDouble) != 0
		m.HasSpanContext = (rf & ColMetricRowHasExemplar) != 0
		m.NoRecordedValue = (rf & ColMetricRowNoRecordedValue) != 0
		bits := binary.LittleEndian.Uint64(rawVals[i*8 : i*8+8])
		if m.IsDouble {
			m.DoubleValue = math.Float64frombits(bits)
		} else {
			m.IntValue = int64(bits)
		}
		if useDeltaTS {
			m.TimeUnixNano = baseTS + uint64(binary.LittleEndian.Uint32(tsRaw[i*4:i*4+4]))
		} else {
			m.TimeUnixNano = binary.LittleEndian.Uint64(tsRaw[i*8 : i*8+8])
		}
		if isUniform {
			m.MetricRef = uniformRef
		} else {
			m.MetricRef = binary.LittleEndian.Uint32(metricRefsRaw[i*4 : i*4+4])
		}
		if hasAttrSets {
			ref := binary.LittleEndian.Uint32(attrSetRefsRaw[i*4 : i*4+4])
			if (rf&ColMetricRowUsesAttrSet) != 0 || ref != 0 {
				m.HasAttrSetRef = true
				m.AttrSetRef = ref
			}
		}

		if totalAttrs > 0 {
			lo, hi := int(offsets[i]), int(offsets[i+1])
			if hi > lo {
				m.Attributes = make([]Attr, hi-lo)
				for idx := lo; idx < hi; idx++ {
					keyRef := uint64(binary.LittleEndian.Uint32(keyRefsRaw[idx*4 : idx*4+4]))
					valU32 := binary.LittleEndian.Uint32(valU32Raw[idx*4 : idx*4+4])
					tag := valTagsRaw[idx]
					val, err := decodeColumnarValue(tag, valU32, wideVals, stringArena, bytesArena)
					if err != nil {
						return batch, err
					}
					m.Attributes[idx-lo] = Attr{KeyRef: keyRef, Value: val}
				}
			}
		}
	}

	// 7. Sparse Aux Section — Exemplars.
	if hasAux {
		if err := alignCur(4); err != nil {
			return batch, err
		}
		if cur != auxSectionOffset {
			return batch, ErrInvalidFrame
		}
		if len(payload)-cur < 4 {
			return batch, ErrTruncated
		}
		exCount := int(binary.LittleEndian.Uint16(payload[cur : cur+2]))
		if binary.LittleEndian.Uint16(payload[cur+2:cur+4]) != 0 {
			return batch, ErrInvalidFrame
		}
		cur += 4
		if len(payload)-cur < exCount*32 {
			return batch, ErrTruncated
		}
		for i := 0; i < exCount; i++ {
			rowIdx := int(binary.LittleEndian.Uint16(payload[cur : cur+2]))
			if binary.LittleEndian.Uint16(payload[cur+2:cur+4]) != 0 || rowIdx >= rowCount {
				return batch, ErrInvalidFrame
			}
			sc, next, err := DecodeSpanContext(payload, cur+4)
			if err != nil {
				return batch, err
			}
			rows[rowIdx].HasSpanContext = true
			rows[rowIdx].SpanContext = sc
			cur = next
		}
	}

	if cur != len(payload) {
		return batch, ErrInvalidFrame
	}
	batch.Rows = rows
	return batch, nil
}

func decodeColumnarValue(tag uint8, valU32 uint32, wideVals []uint64, stringArena, bytesArena []byte) (AnyValue, error) {
	switch tag {
	case ValKindEmpty:
		return EmptyValue(), nil
	case ValKindString:
		off := int(valU32 & 0xFFFF)
		ln := int(valU32 >> 16)
		if off+ln > len(stringArena) {
			return AnyValue{}, ErrInvalidFrame
		}
		s := stringArena[off : off+ln]
		// Verify slice starts and ends on valid UTF-8 rune boundaries.
		if !utf8.Valid(s) {
			return AnyValue{}, ErrInvalidUTF8
		}
		return StringValue(string(s)), nil
	case ValKindBoolFalse:
		return BoolValue(false), nil
	case ValKindBoolTrue:
		return BoolValue(true), nil
	case ValKindInt32:
		return AnyValue{Kind: ValKindInt32, IntVal: int64(int32(valU32))}, nil
	case ValKindInt64:
		if int(valU32) >= len(wideVals) {
			return AnyValue{}, ErrInvalidFrame
		}
		return AnyValue{Kind: ValKindInt64, IntVal: int64(wideVals[valU32])}, nil
	case ValKindDouble:
		if int(valU32) >= len(wideVals) {
			return AnyValue{}, ErrInvalidFrame
		}
		return DoubleValue(math.Float64frombits(wideVals[valU32])), nil
	case ValKindBytes:
		off := int(valU32 & 0xFFFF)
		ln := int(valU32 >> 16)
		if off+ln > len(bytesArena) {
			return AnyValue{}, ErrInvalidFrame
		}
		out := make([]byte, ln)
		copy(out, bytesArena[off:off+ln])
		return BytesValue(out), nil
	case ValKindValueRef32:
		return AnyValue{Kind: ValKindValueRef32, RefVal: uint64(valU32)}, nil
	case ValKindValueRef64:
		if int(valU32) >= len(wideVals) {
			return AnyValue{}, ErrInvalidFrame
		}
		return AnyValue{Kind: ValKindValueRef64, RefVal: wideVals[valU32]}, nil
	case ColTagNestedTLV:
		off := int(valU32 & 0xFFFF)
		ln := int(valU32 >> 16)
		if off+ln > len(bytesArena) {
			return AnyValue{}, ErrInvalidFrame
		}
		v, end, err := DecodeAnyValue(bytesArena[off:off+ln], 0)
		if err != nil {
			return AnyValue{}, err
		}
		if end != ln {
			return AnyValue{}, ErrInvalidFrame
		}
		return v, nil
	default:
		return AnyValue{}, ErrInvalidValueTag
	}
}

// --- Bounded Codec 0x02 Metrics Micro-Batcher (<= 2 ms flush, <= 8 KiB frame cap) ---

// MetricBatcher buffers metric Measurements and flushes them as Codec 0x02 Columnar SoA
// frames within strict row (<= 256), byte (<= maxFrameSize <= 8192), and time (<= 2 ms) bounds.
type MetricBatcher struct {
	lane          *hybridLane
	maxFrameSize  uint32
	maxRows       int
	flushInterval time.Duration

	mu         sync.Mutex
	rows       []Measurement
	totalAttrs int
	estBytes   int
	scratchBuf []byte
	closed     bool
	stopCh     chan struct{}
	doneCh     chan struct{}
}

func newMetricBatcher(lane *hybridLane, flushInterval time.Duration) *MetricBatcher {
	maxFrame := lane.maxFrameSize
	if maxFrame > MaxColumnarFrame {
		maxFrame = MaxColumnarFrame
	}
	if flushInterval <= 0 || flushInterval > 2*time.Millisecond {
		flushInterval = 2 * time.Millisecond
	}
	b := &MetricBatcher{
		lane:          lane,
		maxFrameSize:  maxFrame,
		maxRows:       MaxColumnarRows,
		flushInterval: flushInterval,
		rows:          make([]Measurement, 0, 64),
		scratchBuf:    make([]byte, 0, maxFrame),
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
	go b.flushLoop()
	return b
}

func (b *MetricBatcher) flushLoop() {
	defer close(b.doneCh)
	ticker := time.NewTicker(b.flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			_ = b.Flush()
		case <-b.stopCh:
			_ = b.Flush()
			return
		}
	}
}

func estimateRowBytes(m *Measurement) int {
	// Conservative upper bound per row in Codec 0x02:
	// 8B value + 8B ts + 4B metric_ref + 4B attr_set_ref + 1B row_flag = 25B
	est := 28
	if m.HasSpanContext {
		est += 36
	}
	for i := range m.Attributes {
		est += 16 // key_ref(4) + val_u32(4) + offset(2) + tag(1) + alignment
		switch m.Attributes[i].Value.Kind {
		case ValKindString:
			est += len(m.Attributes[i].Value.StringVal)
		case ValKindBytes:
			est += len(m.Attributes[i].Value.BytesVal)
		case ValKindInt64, ValKindDouble, ValKindValueRef64:
			est += 8
		case ValKindArray, ValKindKVList:
			est += 64
		}
	}
	return est
}

// Add appends a Measurement to the batch, flushing first if adding it would breach
// row_count (256), total_attrs (4096), or frame size (<= 8 KiB) limits.
func (b *MetricBatcher) Add(m Measurement) error {
	rowEst := estimateRowBytes(&m)

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}

	// Copy attributes slice if non-empty so caller can reuse its backing array safely.
	if len(m.Attributes) > 0 {
		copied := make([]Attr, len(m.Attributes))
		copy(copied, m.Attributes)
		m.Attributes = copied
	}

	// Overhead: 8B frame envelope + 32B batch header + 32B alignment/aux padding margin.
	const fixedOverhead = 72
	wouldExceed := len(b.rows) > 0 && (len(b.rows)+1 > b.maxRows ||
		b.totalAttrs+len(m.Attributes) > MaxColumnarAttrs ||
		fixedOverhead+b.estBytes+rowEst > int(b.maxFrameSize)-16)

	if wouldExceed {
		if err := b.flushLocked(); err != nil {
			return err
		}
	}

	// If a single measurement alone exceeds Codec 0x02 budget, fall back directly to Codec 0x01
	// (which enforces lane max_frame_size and drops cleanly if oversized).
	if fixedOverhead+rowEst > int(b.maxFrameSize)-16 || len(m.Attributes) > MaxColumnarAttrs {
		b.scratchBuf = b.scratchBuf[:0]
		var err error
		b.scratchBuf, err = AppendMeasurement(b.scratchBuf, &m)
		if err != nil {
			b.trimScratchLocked()
			b.lane.recordDrop(rowEst)
			return err
		}
		err = b.lane.WriteFrame(CodecCompactBinary, b.scratchBuf)
		b.trimScratchLocked()
		return err
	}

	b.rows = append(b.rows, m)
	b.totalAttrs += len(m.Attributes)
	b.estBytes += rowEst

	if len(b.rows) >= b.maxRows || fixedOverhead+b.estBytes >= int(b.maxFrameSize)-64 {
		return b.flushLocked()
	}
	return nil
}

// Flush immediately encodes and writes any buffered measurements to the Metrics lane.
func (b *MetricBatcher) Flush() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.flushLocked()
}

func (b *MetricBatcher) flushLocked() error {
	if len(b.rows) == 0 {
		return nil
	}
	err := b.emitRowsLocked(b.rows)
	b.rows = b.rows[:0]
	b.totalAttrs = 0
	b.estBytes = 0
	return err
}

func (b *MetricBatcher) emitRowsLocked(rows []Measurement) error {
	b.scratchBuf = b.scratchBuf[:0]
	encoded, err := EncodeColumnarMetrics(b.scratchBuf, rows, b.maxFrameSize)
	if err == nil {
		b.scratchBuf = encoded
		return b.lane.WriteFrame(CodecColumnarSoA, b.scratchBuf)
	}
	// If estimate was slightly tight for a multi-row batch, split in half and emit both halves.
	if err == ErrBatchLimitExceeded && len(rows) > 1 {
		mid := len(rows) / 2
		err1 := b.emitRowsLocked(rows[:mid])
		err2 := b.emitRowsLocked(rows[mid:])
		if err1 != nil {
			return err1
		}
		return err2
	}
	// Single row fallback to Codec 0x01.
	b.scratchBuf = b.scratchBuf[:0]
	encoded, err = AppendMeasurement(b.scratchBuf, &rows[0])
	if err != nil {
		b.scratchBuf = encoded
		b.trimScratchLocked()
		b.lane.recordDrop(0)
		return err
	}
	b.scratchBuf = encoded
	err = b.lane.WriteFrame(CodecCompactBinary, b.scratchBuf)
	b.trimScratchLocked()
	return err
}

func (b *MetricBatcher) trimScratchLocked() {
	if cap(b.scratchBuf) > 2*int(b.maxFrameSize) {
		b.scratchBuf = make([]byte, 0, b.maxFrameSize)
	}
}

// Close stops the background flush timer and flushes all remaining buffered metrics.
func (b *MetricBatcher) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	b.mu.Unlock()

	close(b.stopCh)
	<-b.doneCh
	return nil
}
