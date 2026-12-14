package mmap

import (
	"encoding/binary"
	"math"
	"sync/atomic"
	"unsafe"
)

// FileHeader represents the 256-byte OTLP-MMAP v2 File Header (Spec §4).
type FileHeader struct {
	Magic               [8]byte
	Version             uint32
	FeatureFlags        uint32
	StartTimeUnixNano   uint64
	LaneDirOffset       uint64
	DictOffset          uint64
	MaxDictBytes        uint64
	FileGeneration      uint64
	ProducerPID         uint32
	Reserved0           uint32
	ProducerHeartbeatNs uint64
	ProducerState       uint32
	CollectorPID        uint32
	CollectorHeartbeat  uint64
	DroppedFrames       uint64
	DroppedBytes        uint64
	BackpressureWaits   uint64
	ShedFrames          uint64
	WaitState           uint32
	WakeEpoch           uint32
	ProducerWaiters     uint32
	SpaceEpoch          uint32
}

// EncodeFileHeader serializes h into dst (must be at least 256 bytes).
func EncodeFileHeader(dst []byte, h *FileHeader) error {
	if len(dst) < FileHeaderSize {
		return ErrTruncated
	}
	clear(dst[:FileHeaderSize])
	copy(dst[0:8], h.Magic[:])
	binary.LittleEndian.PutUint32(dst[8:12], h.Version)
	binary.LittleEndian.PutUint32(dst[12:16], h.FeatureFlags)
	binary.LittleEndian.PutUint64(dst[16:24], h.StartTimeUnixNano)
	binary.LittleEndian.PutUint64(dst[24:32], h.LaneDirOffset)
	binary.LittleEndian.PutUint64(dst[32:40], h.DictOffset)
	binary.LittleEndian.PutUint64(dst[40:48], h.MaxDictBytes)
	binary.LittleEndian.PutUint64(dst[48:56], h.FileGeneration)
	binary.LittleEndian.PutUint32(dst[56:60], h.ProducerPID)
	binary.LittleEndian.PutUint32(dst[60:64], h.Reserved0)
	binary.LittleEndian.PutUint64(dst[64:72], h.ProducerHeartbeatNs)
	binary.LittleEndian.PutUint32(dst[72:76], h.ProducerState)
	binary.LittleEndian.PutUint32(dst[76:80], h.CollectorPID)
	binary.LittleEndian.PutUint64(dst[80:88], h.CollectorHeartbeat)
	binary.LittleEndian.PutUint64(dst[88:96], h.DroppedFrames)
	binary.LittleEndian.PutUint64(dst[96:104], h.DroppedBytes)
	binary.LittleEndian.PutUint64(dst[104:112], h.BackpressureWaits)
	binary.LittleEndian.PutUint64(dst[112:120], h.ShedFrames)
	binary.LittleEndian.PutUint32(dst[128:132], h.WaitState)
	binary.LittleEndian.PutUint32(dst[132:136], h.WakeEpoch)
	binary.LittleEndian.PutUint32(dst[136:140], h.ProducerWaiters)
	binary.LittleEndian.PutUint32(dst[140:144], h.SpaceEpoch)
	return nil
}

// DecodeFileHeader validates and decodes a 256-byte FileHeader from src.
func DecodeFileHeader(src []byte) (FileHeader, error) {
	var h FileHeader
	if len(src) < FileHeaderSize {
		return h, ErrTruncated
	}
	copy(h.Magic[:], src[0:8])
	if string(h.Magic[:]) != MagicString {
		return h, ErrInvalidMagic
	}
	h.Version = binary.LittleEndian.Uint32(src[8:12])
	if h.Version != Version {
		return h, ErrUnsupportedVersion
	}
	h.FeatureFlags = binary.LittleEndian.Uint32(src[12:16])
	if h.FeatureFlags&^FeatureValidMask != 0 {
		return h, ErrInvalidHeader
	}
	h.StartTimeUnixNano = binary.LittleEndian.Uint64(src[16:24])
	h.LaneDirOffset = binary.LittleEndian.Uint64(src[24:32])
	if h.LaneDirOffset != LaneDirOffset {
		return h, ErrInvalidHeader
	}
	h.DictOffset = binary.LittleEndian.Uint64(src[32:40])
	if h.DictOffset%64 != 0 || h.DictOffset < FirstLaneOffset {
		return h, ErrInvalidHeader
	}
	h.MaxDictBytes = binary.LittleEndian.Uint64(src[40:48])
	h.FileGeneration = binary.LittleEndian.Uint64(src[48:56])
	h.ProducerPID = binary.LittleEndian.Uint32(src[56:60])
	h.Reserved0 = binary.LittleEndian.Uint32(src[60:64])
	if h.Reserved0 != 0 {
		return h, ErrInvalidHeader
	}
	h.ProducerHeartbeatNs = binary.LittleEndian.Uint64(src[64:72])
	h.ProducerState = binary.LittleEndian.Uint32(src[72:76])
	if h.ProducerState > ProducerStateClosed {
		return h, ErrInvalidHeader
	}
	h.CollectorPID = binary.LittleEndian.Uint32(src[76:80])
	h.CollectorHeartbeat = binary.LittleEndian.Uint64(src[80:88])
	h.DroppedFrames = binary.LittleEndian.Uint64(src[88:96])
	h.DroppedBytes = binary.LittleEndian.Uint64(src[96:104])
	h.BackpressureWaits = binary.LittleEndian.Uint64(src[104:112])
	h.ShedFrames = binary.LittleEndian.Uint64(src[112:120])
	h.WaitState = binary.LittleEndian.Uint32(src[128:132])
	h.WakeEpoch = binary.LittleEndian.Uint32(src[132:136])
	h.ProducerWaiters = binary.LittleEndian.Uint32(src[136:140])
	h.SpaceEpoch = binary.LittleEndian.Uint32(src[140:144])
	return h, nil
}

// LaneDescriptor represents a 64-byte entry in the Lane Directory (Spec §5.1).
type LaneDescriptor struct {
	SignalKind        uint32
	NumSPSCShards     uint32
	SPSCBaseOffset    uint64
	SPSCShardCapacity uint64
	MPSCOffset        uint64
	MPSCCapacity      uint64
	MaxFrameSize      uint32
	DefaultCodec      uint32
	ClaimedSPSCMask   uint64
	LaneDroppedFrames uint64
}

// Validate checks all normative invariants for a LaneDescriptor (Spec §2.2, §5.1).
func (d *LaneDescriptor) Validate(expectedSignal uint32) error {
	if d.SignalKind != expectedSignal {
		return ErrInvalidLane
	}
	if d.NumSPSCShards > MaxSPSCShards {
		return ErrInvalidLane
	}
	if d.NumSPSCShards == 0 {
		if d.SPSCBaseOffset != 0 || d.SPSCShardCapacity != 0 {
			return ErrInvalidLane
		}
	} else {
		if d.SPSCBaseOffset == 0 || d.SPSCBaseOffset%64 != 0 {
			return ErrInvalidLane
		}
		if d.SPSCShardCapacity < MinShardCapacity || !isPowerOfTwo(d.SPSCShardCapacity) {
			return ErrInvalidLane
		}
	}
	if d.MPSCOffset == 0 || d.MPSCOffset%64 != 0 {
		return ErrInvalidLane
	}
	if d.MPSCCapacity < MinShardCapacity || !isPowerOfTwo(d.MPSCCapacity) {
		return ErrInvalidLane
	}
	minCap := d.MPSCCapacity
	if d.NumSPSCShards > 0 && d.SPSCShardCapacity < minCap {
		minCap = d.SPSCShardCapacity
	}
	maxAllowed64 := minCap / 8
	if maxAllowed64 > math.MaxUint32 {
		maxAllowed64 = math.MaxUint32
	}
	maxAllowed := uint32(maxAllowed64)
	if d.MaxFrameSize < MinMaxFrameSize || d.MaxFrameSize%8 != 0 || d.MaxFrameSize > maxAllowed {
		return ErrInvalidLane
	}
	if d.DefaultCodec != uint32(CodecCompactBinary) && d.DefaultCodec != uint32(CodecColumnarSoA) {
		return ErrInvalidLane
	}
	return nil
}

// EncodeLaneDescriptor serializes d into dst (must be at least 64 bytes).
func EncodeLaneDescriptor(dst []byte, d *LaneDescriptor) error {
	if len(dst) < LaneDescriptorSize {
		return ErrTruncated
	}
	binary.LittleEndian.PutUint32(dst[0:4], d.SignalKind)
	binary.LittleEndian.PutUint32(dst[4:8], d.NumSPSCShards)
	binary.LittleEndian.PutUint64(dst[8:16], d.SPSCBaseOffset)
	binary.LittleEndian.PutUint64(dst[16:24], d.SPSCShardCapacity)
	binary.LittleEndian.PutUint64(dst[24:32], d.MPSCOffset)
	binary.LittleEndian.PutUint64(dst[32:40], d.MPSCCapacity)
	binary.LittleEndian.PutUint32(dst[40:44], d.MaxFrameSize)
	binary.LittleEndian.PutUint32(dst[44:48], d.DefaultCodec)
	binary.LittleEndian.PutUint64(dst[48:56], d.ClaimedSPSCMask)
	binary.LittleEndian.PutUint64(dst[56:64], d.LaneDroppedFrames)
	return nil
}

// DecodeLaneDescriptor decodes a 64-byte LaneDescriptor from src.
func DecodeLaneDescriptor(src []byte) (LaneDescriptor, error) {
	var d LaneDescriptor
	if len(src) < LaneDescriptorSize {
		return d, ErrTruncated
	}
	d.SignalKind = binary.LittleEndian.Uint32(src[0:4])
	d.NumSPSCShards = binary.LittleEndian.Uint32(src[4:8])
	d.SPSCBaseOffset = binary.LittleEndian.Uint64(src[8:16])
	d.SPSCShardCapacity = binary.LittleEndian.Uint64(src[16:24])
	d.MPSCOffset = binary.LittleEndian.Uint64(src[24:32])
	d.MPSCCapacity = binary.LittleEndian.Uint64(src[32:40])
	d.MaxFrameSize = binary.LittleEndian.Uint32(src[40:44])
	d.DefaultCodec = binary.LittleEndian.Uint32(src[44:48])
	d.ClaimedSPSCMask = binary.LittleEndian.Uint64(src[48:56])
	d.LaneDroppedFrames = binary.LittleEndian.Uint64(src[56:64])
	return d, nil
}

// Shared-memory atomic word accessors over 64-byte aligned mmap regions.
// All offsets used by these helpers are verified to be naturally aligned.

func atomicU64At(buf []byte, off int) *atomic.Uint64 {
	return (*atomic.Uint64)(unsafe.Pointer(&buf[off]))
}

func atomicU32At(buf []byte, off int) *atomic.Uint32 {
	return (*atomic.Uint32)(unsafe.Pointer(&buf[off]))
}

func atomicI32At(buf []byte, off int) *atomic.Int32 {
	return (*atomic.Int32)(unsafe.Pointer(&buf[off]))
}

// headerAtomics provides lock-free atomic views of mutable FileHeader CL1/CL2 fields.
type headerAtomics struct {
	producerHeartbeat *atomic.Uint64
	producerState     *atomic.Uint32
	collectorPID      *atomic.Uint32
	collectorHB       *atomic.Uint64
	droppedFrames     *atomic.Uint64
	droppedBytes      *atomic.Uint64
	backpressureWaits *atomic.Uint64
	shedFrames        *atomic.Uint64
	waitState         *atomic.Uint32
	wakeEpoch         *atomic.Uint32
	producerWaiters   *atomic.Uint32
	spaceEpoch        *atomic.Uint32
}

func bindHeaderAtomics(mmapBuf []byte) headerAtomics {
	return headerAtomics{
		producerHeartbeat: atomicU64At(mmapBuf, 64),
		producerState:     atomicU32At(mmapBuf, 72),
		collectorPID:      atomicU32At(mmapBuf, 76),
		collectorHB:       atomicU64At(mmapBuf, 80),
		droppedFrames:     atomicU64At(mmapBuf, 88),
		droppedBytes:      atomicU64At(mmapBuf, 96),
		backpressureWaits: atomicU64At(mmapBuf, 104),
		shedFrames:        atomicU64At(mmapBuf, 112),
		waitState:         atomicU32At(mmapBuf, 128),
		wakeEpoch:         atomicU32At(mmapBuf, 132),
		producerWaiters:   atomicU32At(mmapBuf, 136),
		spaceEpoch:        atomicU32At(mmapBuf, 140),
	}
}
