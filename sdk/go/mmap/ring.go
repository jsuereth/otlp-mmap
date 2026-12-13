package mmap

import (
	"encoding/binary"
	"math/bits"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// Frame represents a decoded ringbuffer frame envelope + payload slice.
type Frame struct {
	CodecID    uint8
	SignalKind uint8
	Flags      uint16
	Payload    []byte
}

// spscShard binds a 128-byte SPSC shard header and its contiguous data buffer (Spec §6.1).
type spscShard struct {
	index        uint32
	signalKind   uint8
	maxFrameSize uint32
	cap          uint64
	mask         uint64

	head         *atomic.Uint64
	ackedHead    *atomic.Uint64
	tail         *atomic.Uint64
	ownerTID     *atomic.Uint64
	stagingBytes *atomic.Uint32
	stagingSeq   *atomic.Uint32
	data         []byte
	staging      []byte // non-nil only when HAS_MMAP_STAGED_SOA is set
}

func bindSPSCShard(buf []byte, shardOff uint64, capacity uint64, maxFrameSize uint32, signalKind uint8, index uint32, hasStaging bool) spscShard {
	hdr := buf[shardOff : shardOff+SPSCShardHeaderSize]
	dataStart := shardOff + SPSCShardHeaderSize
	dataEnd := dataStart + capacity
	var staging []byte
	if hasStaging {
		staging = buf[dataEnd : dataEnd+StagingSlabSize]
	}
	return spscShard{
		index:        index,
		signalKind:   signalKind,
		maxFrameSize: maxFrameSize,
		cap:          capacity,
		mask:         capacity - 1,
		head:         atomicU64At(hdr, 0),
		ackedHead:    atomicU64At(hdr, 8),
		tail:         atomicU64At(hdr, 64),
		ownerTID:     atomicU64At(hdr, 72),
		stagingBytes: atomicU32At(hdr, 80),
		stagingSeq:   atomicU32At(hdr, 84),
		data:         buf[dataStart:dataEnd],
		staging:      staging,
	}
}

// spscLease holds exclusive ownership of one SPSC shard plus its local producer cursors.
// Leases are recycled via sync.Pool so goroutines on the same P reuse their shard with zero CAS.
type spscLease struct {
	shard      *spscShard
	localTail  uint64
	cachedHead uint64
}

// write writes a complete frame into the SPSC shard (Spec §6.1).
// Returns (shouldNotify, err). Does NOT increment drop counters (caller handles spill/drop).
func (l *spscLease) write(codecID uint8, payload []byte) (bool, error) {
	s := l.shard
	frameLen := uint64(FrameEnvelopeSize + len(payload))
	alignedLen := AlignUp(frameLen, 8)
	if alignedLen > uint64(s.maxFrameSize) {
		return false, ErrMessageTooLarge
	}

	off := int(l.localTail & s.mask)
	remaining := int(s.cap) - off

	var padBytes uint64
	var writeOff int
	var needed uint64
	if alignedLen <= uint64(remaining) {
		padBytes = 0
		writeOff = off
		needed = alignedLen
	} else {
		padBytes = uint64(remaining)
		writeOff = 0
		needed = padBytes + alignedLen
	}

	// Overflow-safe capacity check (Spec §6.1 step 4).
	if l.localTail+needed > l.cachedHead+s.cap {
		l.cachedHead = s.head.Load()
		if l.localTail+needed > l.cachedHead+s.cap {
			return false, ErrRingFull
		}
	}

	if padBytes > 0 {
		binary.LittleEndian.PutUint32(s.data[off:off+4], uint32(padBytes))
		s.data[off+4] = CodecPadding
		s.data[off+5] = SignalPadding
		s.data[off+6] = 0
		s.data[off+7] = 0
	}

	// Write frame header + payload + zero pad.
	binary.LittleEndian.PutUint32(s.data[writeOff:writeOff+4], uint32(frameLen))
	s.data[writeOff+4] = codecID
	s.data[writeOff+5] = s.signalKind
	s.data[writeOff+6] = 0
	s.data[writeOff+7] = 0
	copy(s.data[writeOff+FrameEnvelopeSize:writeOff+int(frameLen)], payload)
	if alignedLen > frameLen {
		clear(s.data[writeOff+int(frameLen) : writeOff+int(alignedLen)])
	}

	newTail := l.localTail + needed
	s.tail.Store(newTail)
	l.localTail = newTail

	// Empty-transition wakeup guard (Spec §6.1 step 8).
	shouldNotify := l.localTail-l.cachedHead <= needed
	return shouldNotify, nil
}

// drain consumes committed frames from an SPSC shard up to maxBytes (Spec §6.1 consumer).
// Used by tests and verification harnesses.
func (s *spscShard) drain(maxBytes uint64, fn func(Frame) error) (int, error) {
	availTail := s.tail.Load()
	startHead := s.head.Load()
	cur := startHead
	count := 0

	for cur < availTail && (maxBytes == 0 || cur-startHead < maxBytes) {
		off := int(cur & s.mask)
		if off%8 != 0 || off+FrameEnvelopeSize > len(s.data) {
			return count, ErrInvalidFrame
		}
		rawLen := int32(binary.LittleEndian.Uint32(s.data[off : off+4]))
		if rawLen < FrameEnvelopeSize || uint32(rawLen) > s.maxFrameSize {
			return count, ErrInvalidFrame
		}
		codecID := s.data[off+4]
		signalKind := s.data[off+5]
		flags := binary.LittleEndian.Uint16(s.data[off+6 : off+8])

		if codecID == CodecPadding {
			if uint64(rawLen)%8 != 0 || cur+uint64(rawLen) > availTail || off+int(rawLen) > len(s.data) {
				return count, ErrInvalidFrame
			}
			cur += uint64(rawLen)
			continue
		}

		aligned := AlignUp(uint64(rawLen), 8)
		if cur+aligned > availTail || off+int(rawLen) > len(s.data) || off+int(aligned) > len(s.data) {
			return count, ErrInvalidFrame
		}
		frame := Frame{
			CodecID:    codecID,
			SignalKind: signalKind,
			Flags:      flags,
			Payload:    s.data[off+FrameEnvelopeSize : off+int(rawLen)],
		}
		if err := fn(frame); err != nil {
			s.head.Store(cur)
			s.ackedHead.Store(cur)
			return count, err
		}
		count++
		cur += aligned
	}

	if cur > startHead {
		s.head.Store(cur)
		s.ackedHead.Store(cur)
	}
	return count, nil
}

// mpscShard binds a 192-byte Aeron MPSC overflow shard header and its data buffer (Spec §6.2).
type mpscShard struct {
	signalKind         uint8
	cap                uint64
	mask               uint64
	maxFrameSize       uint32
	tombstoneTimeoutMs uint32

	head       *atomic.Uint64
	ackedHead  *atomic.Uint64
	tail       *atomic.Uint64
	cachedHead atomic.Uint64
	data       []byte

	// Consumer-side tombstone tracking (used only by drain in tests/readers).
	tombstonePos   uint64
	tombstoneSince time.Time
}

func initMPSCShardHeader(buf []byte, off uint64, capacity uint64, maxFrameSize uint32, tombstoneTimeoutMs uint32) {
	hdr := buf[off : off+MPSCShardHeaderSize]
	clear(hdr)
	binary.LittleEndian.PutUint64(hdr[0:8], capacity)
	binary.LittleEndian.PutUint32(hdr[8:12], maxFrameSize)
	binary.LittleEndian.PutUint32(hdr[12:16], tombstoneTimeoutMs)
}

func bindMPSCShard(buf []byte, off uint64, capacity uint64, maxFrameSize uint32, signalKind uint8) *mpscShard {
	hdr := buf[off : off+MPSCShardHeaderSize]
	timeoutMs := binary.LittleEndian.Uint32(hdr[12:16])
	if timeoutMs == 0 {
		timeoutMs = DefaultTombstoneTimeoutMs
	}
	dataStart := off + MPSCShardHeaderSize
	m := &mpscShard{
		signalKind:         signalKind,
		cap:                capacity,
		mask:               capacity - 1,
		maxFrameSize:       maxFrameSize,
		tombstoneTimeoutMs: timeoutMs,
		head:               atomicU64At(hdr, 64),
		ackedHead:          atomicU64At(hdr, 72),
		tail:               atomicU64At(hdr, 128),
		data:               buf[dataStart : dataStart+capacity],
	}
	m.cachedHead.Store(m.head.Load())
	return m
}

// write executes the Aeron-style 2-phase negative-length reservation MPSC algorithm (Spec §6.2).
func (m *mpscShard) write(codecID uint8, payload []byte) (bool, error) {
	frameLen := uint64(FrameEnvelopeSize + len(payload))
	alignedLen := AlignUp(frameLen, 8)
	if alignedLen > uint64(m.maxFrameSize) {
		return false, ErrMessageTooLarge
	}

	var cur, padBytes, needed uint64
	var off, writeOff int
	var ch uint64

	// Reservation CAS loop (Spec §6.2 step 2).
	for {
		cur = m.tail.Load()
		off = int(cur & m.mask)
		remaining := int(m.cap) - off
		if alignedLen <= uint64(remaining) {
			padBytes = 0
			writeOff = off
			needed = alignedLen
		} else {
			padBytes = uint64(remaining)
			writeOff = 0
			needed = padBytes + alignedLen
		}

		ch = m.cachedHead.Load()
		// Overflow-safe capacity check: MUST NOT compute cur - ch!
		if cur+needed > ch+m.cap {
			ch = m.head.Load()
			m.cachedHead.Store(ch)
			if cur+needed > ch+m.cap {
				return false, ErrRingFull
			}
		}

		if m.tail.CompareAndSwap(cur, cur+needed) {
			break
		}
	}

	// Phase 1: Negative-length reservation fence (Spec §6.2 step 3).
	atomicI32At(m.data, writeOff).Store(-int32(alignedLen))

	if padBytes > 0 {
		m.data[off+4] = CodecPadding
		m.data[off+5] = SignalPadding
		m.data[off+6] = 0
		m.data[off+7] = 0
		atomicI32At(m.data, off).Store(int32(padBytes))
	}

	// Payload write (Spec §6.2 step 4).
	m.data[writeOff+4] = codecID
	m.data[writeOff+5] = m.signalKind
	m.data[writeOff+6] = 0
	m.data[writeOff+7] = 0
	copy(m.data[writeOff+FrameEnvelopeSize:writeOff+int(frameLen)], payload)
	if alignedLen > frameLen {
		clear(m.data[writeOff+int(frameLen) : writeOff+int(alignedLen)])
	}

	// Phase 2: Commit positive length with Release semantics (Spec §6.2 step 5).
	atomicI32At(m.data, writeOff).Store(int32(frameLen))

	// Empty-transition wakeup guard (Spec §6.2 step 6).
	newTail := cur + needed
	shouldNotify := newTail <= ch+needed
	return shouldNotify, nil
}

// drain consumes committed frames from the MPSC shard with HoL-free tombstone skip
// and mandatory L1-hot batch zeroing prior to advancing head (Spec §6.2 consumer).
func (m *mpscShard) drain(maxBytes uint64, producerDead bool, fn func(Frame) error) (int, error) {
	// Cap each unzeroed sweep strictly below m.cap so cur can never lap startHead
	// and re-read not-yet-zeroed frames when the ring is 100% full.
	batchLimit := m.cap / 2
	if batchLimit < uint64(m.maxFrameSize) {
		batchLimit = m.cap
	}
	if maxBytes > 0 && maxBytes < batchLimit {
		batchLimit = maxBytes
	}

	totalCount := 0
	var totalBytes uint64

	for {
		startHead := m.head.Load()
		cur := startHead
		hitBatchLimit := false

		for cur-startHead < batchLimit {
			if maxBytes > 0 && totalBytes+(cur-startHead) >= maxBytes {
				break
			}
			off := int(cur & m.mask)
			if off%8 != 0 || off+FrameEnvelopeSize > len(m.data) {
				m.zeroAndAdvance(startHead, cur)
				return totalCount, ErrInvalidFrame
			}
			rawLen := atomicI32At(m.data, off).Load()
			if rawLen == 0 {
				break
			}
			if rawLen < 0 {
				skipLen := uint64(-int64(rawLen))
				if skipLen < FrameEnvelopeSize || skipLen%8 != 0 || skipLen > uint64(m.maxFrameSize) || off+int(skipLen) > len(m.data) {
					m.zeroAndAdvance(startHead, cur)
					return totalCount, ErrInvalidFrame
				}
				now := time.Now()
				if producerDead {
					cur += skipLen
					m.tombstoneSince = time.Time{}
					continue
				}
				if m.tombstoneSince.IsZero() || m.tombstonePos != cur {
					m.tombstonePos = cur
					m.tombstoneSince = now
					break
				}
				if now.Sub(m.tombstoneSince) >= time.Duration(m.tombstoneTimeoutMs)*time.Millisecond {
					cur += skipLen
					m.tombstoneSince = time.Time{}
					continue
				}
				break
			}

			// Positive committed frame.
			m.tombstoneSince = time.Time{}
			if rawLen < FrameEnvelopeSize || uint32(rawLen) > m.maxFrameSize {
				m.zeroAndAdvance(startHead, cur)
				return totalCount, ErrInvalidFrame
			}
			codecID := m.data[off+4]
			signalKind := m.data[off+5]
			flags := binary.LittleEndian.Uint16(m.data[off+6 : off+8])

			if codecID == CodecPadding {
				if uint64(rawLen)%8 != 0 || off+int(rawLen) > len(m.data) {
					m.zeroAndAdvance(startHead, cur)
					return totalCount, ErrInvalidFrame
				}
				cur += uint64(rawLen)
				continue
			}

			aligned := AlignUp(uint64(rawLen), 8)
			if off+int(rawLen) > len(m.data) || off+int(aligned) > len(m.data) {
				m.zeroAndAdvance(startHead, cur)
				return totalCount, ErrInvalidFrame
			}
			frame := Frame{
				CodecID:    codecID,
				SignalKind: signalKind,
				Flags:      flags,
				Payload:    m.data[off+FrameEnvelopeSize : off+int(rawLen)],
			}
			if err := fn(frame); err != nil {
				m.zeroAndAdvance(startHead, cur)
				return totalCount, err
			}
			totalCount++
			cur += aligned
		}

		if cur > startHead {
			drained := cur - startHead
			if drained >= batchLimit {
				hitBatchLimit = true
			}
			m.zeroAndAdvance(startHead, cur)
			totalBytes += drained
		}

		if !hitBatchLimit || (maxBytes > 0 && totalBytes >= maxBytes) {
			break
		}
	}
	return totalCount, nil
}

// zeroAndAdvance implements mandatory L1-hot batch zeroing before head.Store (Spec §6.2 step 3).
func (m *mpscShard) zeroAndAdvance(startHead, endHead uint64) {
	if endHead <= startHead {
		return
	}
	total := endHead - startHead
	if total >= m.cap {
		clear(m.data)
	} else {
		startOff := int(startHead & m.mask)
		endOff := int(endHead & m.mask)
		if startOff < endOff {
			clear(m.data[startOff:endOff])
		} else {
			clear(m.data[startOff:])
			clear(m.data[:endOff])
		}
	}
	m.head.Store(endHead)
	m.ackedHead.Store(endHead)
}

// laneReleaseGuard ensures GC cleanup callbacks never touch unmapped memory after Close().
type laneReleaseGuard struct {
	mu          sync.RWMutex
	closed      bool
	claimedMask *atomic.Uint64
	shards      []spscShard
}

func (g *laneReleaseGuard) releaseShard(idx uint32) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.closed || g.claimedMask == nil {
		return
	}
	g.shards[idx].ownerTID.Store(0)
	bit := uint64(1) << idx
	for {
		old := g.claimedMask.Load()
		if old&bit == 0 {
			return
		}
		if g.claimedMask.CompareAndSwap(old, old&^bit) {
			return
		}
	}
}

// hybridLane coordinates SPSC shard leasing via sync.Pool with automatic spillover
// to the lane's Aeron MPSC overflow shard (supporting S=0 pure-MPSC mode).
type hybridLane struct {
	signalKind   uint8
	maxFrameSize uint32
	numSPSC      uint32
	availMask    uint64

	claimedMask *atomic.Uint64
	laneDrops   *atomic.Uint64
	globalDrops *atomic.Uint64
	globalDropB *atomic.Uint64
	hdr         headerAtomics
	notify      *notifier
	overflow    OverflowConfig
	startTimeNs uint64

	spsc      []spscShard
	mpsc      *mpscShard
	shardPool sync.Pool
	guard     *laneReleaseGuard
}

func newHybridLane(
	buf []byte,
	descOff uint64,
	desc LaneDescriptor,
	hdr headerAtomics,
	notify *notifier,
	hasStaging bool,
	overflow OverflowConfig,
	startTimeNs uint64,
) *hybridLane {
	l := &hybridLane{
		signalKind:   uint8(desc.SignalKind),
		maxFrameSize: desc.MaxFrameSize,
		numSPSC:      desc.NumSPSCShards,
		claimedMask:  atomicU64At(buf, int(descOff)+48),
		laneDrops:    atomicU64At(buf, int(descOff)+56),
		globalDrops:  hdr.droppedFrames,
		globalDropB:  hdr.droppedBytes,
		hdr:          hdr,
		notify:       notify,
		overflow:     overflow,
		startTimeNs:  startTimeNs,
		mpsc:         bindMPSCShard(buf, desc.MPSCOffset, desc.MPSCCapacity, desc.MaxFrameSize, uint8(desc.SignalKind)),
	}
	if desc.NumSPSCShards > 0 {
		l.availMask = (uint64(1) << desc.NumSPSCShards) - 1
		l.spsc = make([]spscShard, desc.NumSPSCShards)
		stride := uint64(SPSCShardHeaderSize) + desc.SPSCShardCapacity
		if hasStaging {
			stride += StagingSlabSize
		}
		for i := uint32(0); i < desc.NumSPSCShards; i++ {
			off := desc.SPSCBaseOffset + uint64(i)*stride
			l.spsc[i] = bindSPSCShard(buf, off, desc.SPSCShardCapacity, desc.MaxFrameSize, uint8(desc.SignalKind), i, hasStaging)
		}
	}
	l.guard = &laneReleaseGuard{
		claimedMask: l.claimedMask,
		shards:      l.spsc,
	}
	return l
}

func (l *hybridLane) acquireSPSC() *spscLease {
	if l.numSPSC == 0 {
		return nil
	}
	if v := l.shardPool.Get(); v != nil {
		return v.(*spscLease)
	}
	// Try to claim an unclaimed SPSC shard bit via CAS on claimed_spsc_mask (Spec §5.2).
	for {
		cur := l.claimedMask.Load()
		free := (^cur) & l.availMask
		if free == 0 {
			return nil
		}
		idx := uint32(bits.TrailingZeros64(free))
		bit := uint64(1) << idx
		if l.claimedMask.CompareAndSwap(cur, cur|bit) {
			s := &l.spsc[idx]
			s.ownerTID.Store(uint64(idx + 1))
			lease := &spscLease{
				shard:      s,
				localTail:  s.tail.Load(),
				cachedHead: s.head.Load(),
			}
			guard := l.guard
			runtime.AddCleanup(lease, func(shardIdx uint32) {
				guard.releaseShard(shardIdx)
			}, idx)
			return lease
		}
	}
}

func (l *hybridLane) recordDrop(payloadLen int) {
	l.laneDrops.Add(1)
	l.globalDrops.Add(1)
	l.globalDropB.Add(uint64(payloadLen))
}

func (l *hybridLane) recordShed(estBytes int) {
	l.recordDrop(estBytes)
	if l.hdr.shedFrames != nil {
		l.hdr.shedFrames.Add(1)
	}
}

func (l *hybridLane) isAboveShedWatermark() bool {
	wm := l.overflow.ShedWatermarkPct
	if wm == 0 || l.mpsc == nil || l.mpsc.cap == 0 {
		return false
	}
	t := l.mpsc.tail.Load()
	h := l.mpsc.head.Load()
	if t <= h {
		return false
	}
	pct := ((t - h) * 100) / l.mpsc.cap
	return pct >= uint64(wm)
}

func (l *hybridLane) isCollectorAlive() bool {
	deadMs := l.overflow.DeadCollectorMs
	if deadMs == 0 || l.hdr.collectorHB == nil {
		return true
	}
	hb := l.hdr.collectorHB.Load()
	now := safeUnixNano(time.Now())
	thresh := uint64(deadMs) * 1_000_000
	if hb == 0 {
		return now >= l.startTimeNs && (now-l.startTimeNs) <= thresh
	}
	if now <= hb {
		return true
	}
	return (now - hb) <= thresh
}

func (l *hybridLane) isProducerDraining() bool {
	return l.hdr.producerState != nil && l.hdr.producerState.Load() >= ProducerStateDraining
}

func (l *hybridLane) tryWriteOnce(codecID uint8, payload []byte) (bool, error) {
	if lease := l.acquireSPSC(); lease != nil {
		shouldNotify, err := lease.write(codecID, payload)
		l.shardPool.Put(lease)
		if err == nil {
			return shouldNotify, nil
		}
		if err != ErrRingFull {
			return false, err
		}
	}
	return l.mpsc.write(codecID, payload)
}

func (l *hybridLane) hasAnySpace(alignedLen uint64) bool {
	if l.mpsc != nil {
		t := l.mpsc.tail.Load()
		h := l.mpsc.head.Load()
		off := t & l.mpsc.mask
		rem := l.mpsc.cap - off
		needed := alignedLen
		if alignedLen > rem {
			needed = rem + alignedLen
		}
		if t+needed <= h+l.mpsc.cap {
			return true
		}
	}
	for i := range l.spsc {
		s := &l.spsc[i]
		t := s.tail.Load()
		h := s.head.Load()
		if t+alignedLen <= h+s.cap {
			return true
		}
	}
	return false
}

// WriteFrame writes a framed payload to the lane using a leased SPSC shard (when available)
// with automatic overflow spillover to the Aeron MPSC shard, then applies the lane's configured
// ADR-010 overflow policy (OverflowDrop, OverflowBlockTimeout, or OverflowBlock).
func (l *hybridLane) WriteFrame(codecID uint8, payload []byte) error {
	frameLen := uint64(FrameEnvelopeSize + len(payload))
	alignedLen := AlignUp(frameLen, 8)
	if alignedLen > uint64(l.maxFrameSize) {
		l.recordDrop(len(payload))
		return ErrMessageTooLarge
	}

	shouldNotify, err := l.tryWriteOnce(codecID, payload)
	if err == nil {
		if shouldNotify && l.notify != nil {
			l.notify.Notify()
		}
		return nil
	}
	if err != ErrRingFull {
		l.recordDrop(len(payload))
		return err
	}

	mode := l.overflow.modeForSignal(l.signalKind)
	if mode == OverflowDrop || l.isProducerDraining() || !l.isCollectorAlive() {
		l.recordDrop(len(payload))
		return ErrRingFull
	}

	if l.hdr.backpressureWaits != nil {
		l.hdr.backpressureWaits.Add(1)
	}
	if l.notify != nil {
		l.notify.Notify()
	}

	var deadline time.Time
	hasDeadline := mode == OverflowBlockTimeout
	if hasDeadline {
		deadline = time.Now().Add(l.overflow.timeoutDuration())
	}

	// Phase A: brief adaptive yield loop
	for i := 0; i < 32; i++ {
		if shouldNotify, err := l.tryWriteOnce(codecID, payload); err == nil {
			if shouldNotify && l.notify != nil {
				l.notify.Notify()
			}
			return nil
		} else if err != ErrRingFull {
			l.recordDrop(len(payload))
			return err
		}
		runtime.Gosched()
	}

	// Phase B: goroutine-friendly bounded backoff (never pins OS threads M)
	backoff := 50 * time.Microsecond
	for {
		if l.isProducerDraining() || !l.isCollectorAlive() {
			l.recordDrop(len(payload))
			return ErrRingFull
		}
		waitSlice := 2 * time.Millisecond
		if hasDeadline {
			rem := time.Until(deadline)
			if rem <= 0 {
				l.recordDrop(len(payload))
				return ErrRingFull
			}
			if rem < waitSlice {
				waitSlice = rem
			}
		}
		if l.notify != nil {
			l.notify.Notify()
			l.notify.WaitForSpace(waitSlice, backoff, func() bool {
				return l.hasAnySpace(alignedLen)
			})
		} else {
			time.Sleep(backoff)
		}
		if backoff < 500*time.Microsecond {
			backoff *= 2
		}
		if shouldNotify, err := l.tryWriteOnce(codecID, payload); err == nil {
			if shouldNotify && l.notify != nil {
				l.notify.Notify()
			}
			return nil
		} else if err != ErrRingFull {
			l.recordDrop(len(payload))
			return err
		}
	}
}

// DrainAll drains all SPSC shards and the MPSC overflow shard in this lane.
func (l *hybridLane) DrainAll(producerDead bool, fn func(Frame) error) (int, error) {
	total := 0
	for i := range l.spsc {
		n, err := l.spsc[i].drain(0, fn)
		total += n
		if err != nil {
			return total, err
		}
	}
	n, err := l.mpsc.drain(0, producerDead, fn)
	total += n
	return total, err
}

// close marks the lane closed so any pending GC cleanups become no-ops before unmapping.
func (l *hybridLane) close() {
	l.guard.mu.Lock()
	defer l.guard.mu.Unlock()
	if !l.guard.closed {
		for i := range l.spsc {
			l.spsc[i].ownerTID.Store(0)
		}
		l.claimedMask.Store(0)
		l.guard.closed = true
	}
}
