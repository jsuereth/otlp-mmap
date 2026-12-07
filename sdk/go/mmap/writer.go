package mmap

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// LaneConfig configures capacities and shard count for a single signal lane.
type LaneConfig struct {
	NumSPSCShards      uint32
	SPSCShardCapacity  uint64
	MPSCCapacity       uint64
	MaxFrameSize       uint32
	DefaultCodec       uint32
	TombstoneTimeoutMs uint32
}

// Config controls the layout and runtime behavior of an MMapWriter.
type Config struct {
	Metrics               LaneConfig
	Traces                LaneConfig
	Logs                  LaneConfig
	InitialDictCapacity   uint64
	MaxDictBytes          uint64
	EnableFutexWakeup     bool
	EnableUDSDoorbell     bool
	EnableColumnarMetrics bool
	EnableAttrSetDict     bool
	MetricFlushInterval   time.Duration
	HeartbeatInterval     time.Duration
	StartTimeUnixNano     uint64 // 0 => time.Now().UnixNano()
	FileGeneration        uint64 // 0 => crypto/rand non-zero u64
	ProducerPID           uint32 // 0 => os.Getpid()
}

// SizingPreset represents the 4 recommended Spec §11.3 deployment presets.
type SizingPreset int

const (
	PresetEdge2MiB SizingPreset = iota
	PresetStandard8MiB
	PresetHigh32MiB
	PresetExtreme128MiB
)

// DefaultConfig returns a Config initialized for the given Spec §11.3 sizing preset.
func DefaultConfig(preset SizingPreset) Config {
	cfg := Config{
		InitialDictCapacity:   DefaultInitialDictCapacity,
		EnableFutexWakeup:     true,
		EnableUDSDoorbell:     false,
		EnableColumnarMetrics: true,
		EnableAttrSetDict:     true,
		MetricFlushInterval:   2 * time.Millisecond,
		HeartbeatInterval:     1 * time.Second,
	}

	switch preset {
	case PresetEdge2MiB:
		cfg.MaxDictBytes = 8 * 1024 * 1024
		cfg.Metrics = LaneConfig{NumSPSCShards: 0, MPSCCapacity: 512 * 1024, MaxFrameSize: DefaultSoAMax, DefaultCodec: uint32(CodecColumnarSoA)}
		cfg.Traces = LaneConfig{NumSPSCShards: 0, MPSCCapacity: 1024 * 1024, MaxFrameSize: DefaultSingleMax, DefaultCodec: uint32(CodecCompactBinary)}
		cfg.Logs = LaneConfig{NumSPSCShards: 0, MPSCCapacity: 512 * 1024, MaxFrameSize: DefaultSingleMax, DefaultCodec: uint32(CodecCompactBinary)}
	case PresetHigh32MiB:
		cfg.MaxDictBytes = 64 * 1024 * 1024
		cfg.Metrics = LaneConfig{NumSPSCShards: 8, SPSCShardCapacity: 512 * 1024, MPSCCapacity: 4 * 1024 * 1024, MaxFrameSize: DefaultSoAMax, DefaultCodec: uint32(CodecColumnarSoA)}
		cfg.Traces = LaneConfig{NumSPSCShards: 8, SPSCShardCapacity: 1024 * 1024, MPSCCapacity: 8 * 1024 * 1024, MaxFrameSize: DefaultSingleMax, DefaultCodec: uint32(CodecCompactBinary)}
		cfg.Logs = LaneConfig{NumSPSCShards: 8, SPSCShardCapacity: 512 * 1024, MPSCCapacity: 4 * 1024 * 1024, MaxFrameSize: DefaultSingleMax, DefaultCodec: uint32(CodecCompactBinary)}
	case PresetExtreme128MiB:
		cfg.MaxDictBytes = 128 * 1024 * 1024
		cfg.Metrics = LaneConfig{NumSPSCShards: 16, SPSCShardCapacity: 1024 * 1024, MPSCCapacity: 16 * 1024 * 1024, MaxFrameSize: DefaultSoAMax, DefaultCodec: uint32(CodecColumnarSoA)}
		cfg.Traces = LaneConfig{NumSPSCShards: 16, SPSCShardCapacity: 2 * 1024 * 1024, MPSCCapacity: 32 * 1024 * 1024, MaxFrameSize: DefaultSingleMax, DefaultCodec: uint32(CodecCompactBinary)}
		cfg.Logs = LaneConfig{NumSPSCShards: 16, SPSCShardCapacity: 1024 * 1024, MPSCCapacity: 16 * 1024 * 1024, MaxFrameSize: DefaultSingleMax, DefaultCodec: uint32(CodecCompactBinary)}
	default: // PresetStandard8MiB
		cfg.MaxDictBytes = 32 * 1024 * 1024
		cfg.Metrics = LaneConfig{NumSPSCShards: 4, SPSCShardCapacity: 256 * 1024, MPSCCapacity: 1024 * 1024, MaxFrameSize: DefaultSoAMax, DefaultCodec: uint32(CodecColumnarSoA)}
		cfg.Traces = LaneConfig{NumSPSCShards: 4, SPSCShardCapacity: 512 * 1024, MPSCCapacity: 2 * 1024 * 1024, MaxFrameSize: DefaultSingleMax, DefaultCodec: uint32(CodecCompactBinary)}
		cfg.Logs = LaneConfig{NumSPSCShards: 4, SPSCShardCapacity: 256 * 1024, MPSCCapacity: 1024 * 1024, MaxFrameSize: DefaultSingleMax, DefaultCodec: uint32(CodecCompactBinary)}
	}
	return cfg
}

// Writer owns an OTLP-MMAP v2 shared-memory file, all 3 signal lanes, Dictionary v2,
// optional Codec 0x02 Metrics micro-batcher, and cross-process wakeup doorbell.
type Writer struct {
	path        string
	file        *os.File
	mmapBuf     []byte
	header      FileHeader
	hdrAtomics  headerAtomics
	notify      *notifier
	dict        *Dictionary
	metricsLane *hybridLane
	tracesLane  *hybridLane
	logsLane    *hybridLane
	batcher     *MetricBatcher
	useBatcher  bool

	scratchPool sync.Pool

	closed    atomic.Bool
	closeOnce sync.Once
	hbStopCh  chan struct{}
	hbDoneCh  chan struct{}
}

// CreateWriter creates (or truncates) an OTLP-MMAP v2 file at path, initializes the
// 256 B File Header, 3×64 B Lane Directory, all SPSC/MPSC shards, and Dictionary v2,
// and publishes producer_state = ACTIVE (1) as the final initialization step (Spec §3.1).
func CreateWriter(path string, cfg Config) (*Writer, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("otlp-mmap: mkdir parent: %w", err)
	}

	if cfg.InitialDictCapacity == 0 {
		cfg.InitialDictCapacity = DefaultInitialDictCapacity
	}
	cfg.InitialDictCapacity = AlignUp(cfg.InitialDictCapacity, 64)
	if cfg.InitialDictCapacity < 4096 {
		cfg.InitialDictCapacity = 4096
	}
	if cfg.MaxDictBytes == 0 {
		cfg.MaxDictBytes = DefaultMaxDictBytes
	}
	if cfg.InitialDictCapacity > cfg.MaxDictBytes {
		cfg.InitialDictCapacity = cfg.MaxDictBytes
	}

	var featureFlags uint32
	if cfg.EnableFutexWakeup {
		featureFlags |= FeatureFutexWakeup
	}
	if cfg.EnableColumnarMetrics {
		featureFlags |= FeatureColumnarSoA
	}
	if cfg.EnableAttrSetDict {
		featureFlags |= FeatureAttrSetDict
	}
	if cfg.EnableUDSDoorbell {
		featureFlags |= FeatureUDSDoorbell
	}

	// Compute contiguous 64-byte-aligned layout starting at offset 448 (0x01C0).
	cursor := uint64(FirstLaneOffset)
	laneCfgs := [3]LaneConfig{cfg.Metrics, cfg.Traces, cfg.Logs}
	var descs [3]LaneDescriptor

	for i := 0; i < 3; i++ {
		lc := laneCfgs[i]
		sig := uint32(i + 1)
		if lc.MPSCCapacity == 0 {
			lc.MPSCCapacity = 64 * 1024
		}
		if lc.NumSPSCShards > 0 && lc.SPSCShardCapacity == 0 {
			lc.SPSCShardCapacity = 64 * 1024
		}
		if lc.DefaultCodec == 0 {
			if sig == uint32(SignalMetrics) && cfg.EnableColumnarMetrics {
				lc.DefaultCodec = uint32(CodecColumnarSoA)
			} else {
				lc.DefaultCodec = uint32(CodecCompactBinary)
			}
		}
		minCap := lc.MPSCCapacity
		if lc.NumSPSCShards > 0 && lc.SPSCShardCapacity < minCap {
			minCap = lc.SPSCShardCapacity
		}
		if lc.MaxFrameSize == 0 {
			if lc.DefaultCodec == uint32(CodecColumnarSoA) {
				lc.MaxFrameSize = DefaultSoAMax
			} else {
				lc.MaxFrameSize = DefaultSingleMax
			}
		}
		if maxCap := uint32(minCap / 8); lc.MaxFrameSize > maxCap {
			lc.MaxFrameSize = maxCap &^ 7
		}
		if lc.TombstoneTimeoutMs == 0 {
			lc.TombstoneTimeoutMs = DefaultTombstoneTimeoutMs
		}

		d := LaneDescriptor{
			SignalKind:    sig,
			NumSPSCShards: lc.NumSPSCShards,
			MPSCCapacity:  lc.MPSCCapacity,
			MaxFrameSize:  lc.MaxFrameSize,
			DefaultCodec:  lc.DefaultCodec,
		}
		if lc.NumSPSCShards > 0 {
			d.SPSCBaseOffset = cursor
			d.SPSCShardCapacity = lc.SPSCShardCapacity
			stride := uint64(SPSCShardHeaderSize) + lc.SPSCShardCapacity
			cursor += uint64(lc.NumSPSCShards) * stride
			cursor = AlignUp(cursor, 64)
		}
		d.MPSCOffset = cursor
		cursor += uint64(MPSCShardHeaderSize) + lc.MPSCCapacity
		cursor = AlignUp(cursor, 64)

		if err := d.Validate(sig); err != nil {
			return nil, fmt.Errorf("otlp-mmap: lane %d invalid: %w", sig, err)
		}
		descs[i] = d
		laneCfgs[i] = lc
	}

	dictOffset := AlignUp(cursor, 64)
	initialFileSize := dictOffset + cfg.InitialDictCapacity

	// Open with O_RDWR|O_CREAT|O_TRUNC, extend via ftruncate, and mmap.
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, fmt.Errorf("otlp-mmap: open %s: %w", path, err)
	}
	if err := unix.Ftruncate(int(f.Fd()), int64(initialFileSize)); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("otlp-mmap: ftruncate: %w", err)
	}
	buf, err := unix.Mmap(int(f.Fd()), 0, int(initialFileSize), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("otlp-mmap: mmap: %w", err)
	}

	startTS := cfg.StartTimeUnixNano
	if startTS == 0 {
		startTS = uint64(time.Now().UnixNano())
	}
	gen := cfg.FileGeneration
	if gen == 0 {
		gen = randomNonZeroUint64()
	}
	pid := cfg.ProducerPID
	if pid == 0 {
		pid = uint32(os.Getpid())
	}

	// Step 2 of Spec §3.1: write immutable FileHeader CL0 (producer_state still 0 = INIT).
	hdr := FileHeader{
		Version:             Version,
		FeatureFlags:        featureFlags,
		StartTimeUnixNano:   startTS,
		LaneDirOffset:       LaneDirOffset,
		DictOffset:          dictOffset,
		MaxDictBytes:        cfg.MaxDictBytes,
		FileGeneration:      gen,
		ProducerPID:         pid,
		ProducerHeartbeatNs: startTS,
		ProducerState:       ProducerStateInit,
	}
	copy(hdr.Magic[:], MagicString)
	if err := EncodeFileHeader(buf[:FileHeaderSize], &hdr); err != nil {
		_ = unix.Munmap(buf)
		_ = f.Close()
		return nil, err
	}

	// Write all 3 LaneDescriptors and MPSC shard CL0 configs.
	for i := 0; i < 3; i++ {
		descOff := uint64(LaneDirOffset) + uint64(i)*LaneDescriptorSize
		if err := EncodeLaneDescriptor(buf[descOff:descOff+LaneDescriptorSize], &descs[i]); err != nil {
			_ = unix.Munmap(buf)
			_ = f.Close()
			return nil, err
		}
		initMPSCShardHeader(buf, descs[i].MPSCOffset, descs[i].MPSCCapacity, descs[i].MaxFrameSize, laneCfgs[i].TombstoneTimeoutMs)
	}

	// Initialize Dictionary v2 header.
	dict := newDictionary(int(f.Fd()), buf, dictOffset, cfg.InitialDictCapacity, cfg.MaxDictBytes)

	hdrAtomics := bindHeaderAtomics(buf)
	notify := newNotifier(hdrAtomics, path, featureFlags)

	metricsLane := newHybridLane(buf, LaneDirOffset+0*LaneDescriptorSize, descs[0], hdrAtomics, notify, false)
	tracesLane := newHybridLane(buf, LaneDirOffset+1*LaneDescriptorSize, descs[1], hdrAtomics, notify, false)
	logsLane := newHybridLane(buf, LaneDirOffset+2*LaneDescriptorSize, descs[2], hdrAtomics, notify, false)

	maxScratch := descs[0].MaxFrameSize
	if descs[1].MaxFrameSize > maxScratch {
		maxScratch = descs[1].MaxFrameSize
	}
	if descs[2].MaxFrameSize > maxScratch {
		maxScratch = descs[2].MaxFrameSize
	}

	w := &Writer{
		path:        path,
		file:        f,
		mmapBuf:     buf,
		header:      hdr,
		hdrAtomics:  hdrAtomics,
		notify:      notify,
		dict:        dict,
		metricsLane: metricsLane,
		tracesLane:  tracesLane,
		logsLane:    logsLane,
		useBatcher:  cfg.EnableColumnarMetrics,
		scratchPool: sync.Pool{
			New: func() any {
				b := make([]byte, 0, maxScratch)
				return &b
			},
		},
	}

	if cfg.EnableColumnarMetrics {
		w.batcher = newMetricBatcher(metricsLane, cfg.MetricFlushInterval)
	}

	// Step 3 of Spec §3.1: write producer_heartbeat_ns and publish producer_state = ACTIVE (1) last!
	hdrAtomics.producerHeartbeat.Store(startTS)
	hdrAtomics.producerState.Store(ProducerStateActive)
	w.header.ProducerState = ProducerStateActive

	if cfg.HeartbeatInterval > 0 {
		w.hbStopCh = make(chan struct{})
		w.hbDoneCh = make(chan struct{})
		go w.heartbeatLoop(cfg.HeartbeatInterval)
	}

	return w, nil
}

func (w *Writer) heartbeatLoop(interval time.Duration) {
	defer close(w.hbDoneCh)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if w.closed.Load() {
				return
			}
			w.hdrAtomics.producerHeartbeat.Store(uint64(time.Now().UnixNano()))
		case <-w.hbStopCh:
			return
		}
	}
}

func randomNonZeroUint64() uint64 {
	var b [8]byte
	for {
		_, _ = rand.Read(b[:])
		v := binary.LittleEndian.Uint64(b[:])
		if v != 0 {
			return v
		}
	}
}

// Dict returns the writer's Dictionary v2 handle.
func (w *Writer) Dict() *Dictionary { return w.dict }

// Header returns a snapshot of the FileHeader.
func (w *Writer) Header() FileHeader { return w.header }

// DroppedFrames returns cumulative dropped frames across all lanes.
func (w *Writer) DroppedFrames() uint64 { return w.hdrAtomics.droppedFrames.Load() }

// DroppedBytes returns cumulative dropped payload bytes across all lanes.
func (w *Writer) DroppedBytes() uint64 { return w.hdrAtomics.droppedBytes.Load() }

// MetricsDroppedFrames returns dropped frames on the Metrics lane.
func (w *Writer) MetricsDroppedFrames() uint64 { return w.metricsLane.laneDrops.Load() }

// TracesDroppedFrames returns dropped frames on the Traces lane.
func (w *Writer) TracesDroppedFrames() uint64 { return w.tracesLane.laneDrops.Load() }

// LogsDroppedFrames returns dropped frames on the Logs lane.
func (w *Writer) LogsDroppedFrames() uint64 { return w.logsLane.laneDrops.Load() }

// WriteMeasurementDirect writes a single Measurement immediately using Codec 0x01
// (zero-alloc steady-state hot path via pooled scratch buffer).
func (w *Writer) WriteMeasurementDirect(m *Measurement) error {
	if w.closed.Load() {
		return ErrClosed
	}
	bp := w.scratchPool.Get().(*[]byte)
	buf := (*bp)[:0]
	var err error
	buf, err = AppendMeasurement(buf, m)
	if err != nil {
		*bp = buf
		w.scratchPool.Put(bp)
		w.metricsLane.recordDrop(0)
		return err
	}
	err = w.metricsLane.WriteFrame(CodecCompactBinary, buf)
	*bp = buf
	w.scratchPool.Put(bp)
	return err
}

// WriteMeasurement writes a Measurement using Codec 0x02 micro-batcher if enabled,
// otherwise crash-immediate Codec 0x01.
func (w *Writer) WriteMeasurement(m Measurement) error {
	if w.closed.Load() {
		return ErrClosed
	}
	if w.useBatcher && w.batcher != nil {
		return w.batcher.Add(m)
	}
	return w.WriteMeasurementDirect(&m)
}

// WriteSpanEvent writes a crash-immediate Codec 0x01 SpanEvent to the Traces lane.
// Enforces Spec §2.2 security boundary: if an UpdateAttributes event exceeds max_frame_size,
// it splits into smaller attribute chunks; otherwise drops and increments counters without spilling to dictionary.
func (w *Writer) WriteSpanEvent(ev *SpanEvent) error {
	if w.closed.Load() {
		return ErrClosed
	}
	bp := w.scratchPool.Get().(*[]byte)
	buf := (*bp)[:0]
	var err error
	buf, err = AppendSpanEvent(buf, ev)
	if err != nil {
		*bp = buf
		w.scratchPool.Put(bp)
		w.tracesLane.recordDrop(0)
		return err
	}

	// Spec §2.2: split multi-item UpdateAttributes or AddLink if it exceeds max_frame_size.
	if uint32(alignUpInt(FrameEnvelopeSize+len(buf), 8)) > w.tracesLane.maxFrameSize {
		*bp = buf
		w.scratchPool.Put(bp)
		if ev.EventKind == SpanEventUpdateAttributes && len(ev.Attributes) > 1 {
			mid := len(ev.Attributes) / 2
			first := *ev
			first.Attributes = ev.Attributes[:mid]
			second := *ev
			second.HasDroppedAttrs = false
			second.DroppedAttributesCount = 0
			second.Attributes = ev.Attributes[mid:]
			err1 := w.WriteSpanEvent(&first)
			err2 := w.WriteSpanEvent(&second)
			if err1 != nil {
				return err1
			}
			return err2
		}
		if ev.EventKind == SpanEventAddLink && len(ev.Links) > 1 {
			mid := len(ev.Links) / 2
			first := *ev
			first.Links = ev.Links[:mid]
			second := *ev
			second.Links = ev.Links[mid:]
			err1 := w.WriteSpanEvent(&first)
			err2 := w.WriteSpanEvent(&second)
			if err1 != nil {
				return err1
			}
			return err2
		}
		w.tracesLane.recordDrop(len(buf))
		return ErrMessageTooLarge
	}

	err = w.tracesLane.WriteFrame(CodecCompactBinary, buf)
	*bp = buf
	w.scratchPool.Put(bp)
	return err
}

// WriteLogEvent writes a crash-immediate Codec 0x01 LogEvent to the Logs lane.
func (w *Writer) WriteLogEvent(l *LogEvent) error {
	if w.closed.Load() {
		return ErrClosed
	}
	bp := w.scratchPool.Get().(*[]byte)
	buf := (*bp)[:0]
	var err error
	buf, err = AppendLogEvent(buf, l)
	if err != nil {
		*bp = buf
		w.scratchPool.Put(bp)
		w.logsLane.recordDrop(0)
		return err
	}
	err = w.logsLane.WriteFrame(CodecCompactBinary, buf)
	*bp = buf
	w.scratchPool.Put(bp)
	return err
}

// Flush flushes any buffered Codec 0x02 metrics and wakes the collector.
func (w *Writer) Flush() error {
	if w.closed.Load() {
		return nil
	}
	var err error
	if w.batcher != nil {
		err = w.batcher.Flush()
	}
	if w.notify != nil {
		w.notify.Notify()
	}
	return err
}

// DrainAllMetrics drains all frames on the Metrics lane (helper for tests & verification).
func (w *Writer) DrainAllMetrics(fn func(Frame) error) (int, error) {
	return w.metricsLane.DrainAll(false, fn)
}

// DrainAllTraces drains all frames on the Traces lane (helper for tests & verification).
func (w *Writer) DrainAllTraces(fn func(Frame) error) (int, error) {
	return w.tracesLane.DrainAll(false, fn)
}

// DrainAllLogs drains all frames on the Logs lane (helper for tests & verification).
func (w *Writer) DrainAllLogs(fn func(Frame) error) (int, error) {
	return w.logsLane.DrainAll(false, fn)
}

// Close executes the Spec §3.1 graceful shutdown handshake:
// sets producer_state = DRAINING (2), flushes all staged micro-batches, wakes the collector,
// sets producer_state = CLOSED (3), unmaps memory, and closes the file.
func (w *Writer) Close() error {
	var closeErr error
	w.closeOnce.Do(func() {
		// Transition ACTIVE -> DRAINING (Spec §3.1 step 5).
		w.hdrAtomics.producerState.Store(ProducerStateDraining)

		if w.hbStopCh != nil {
			close(w.hbStopCh)
			<-w.hbDoneCh
		}
		if w.batcher != nil {
			if err := w.batcher.Close(); err != nil && closeErr == nil {
				closeErr = err
			}
		}

		w.closed.Store(true)
		w.hdrAtomics.producerHeartbeat.Store(uint64(time.Now().UnixNano()))
		w.hdrAtomics.producerState.Store(ProducerStateClosed)
		if w.notify != nil {
			w.notify.Notify()
			w.notify.Close()
		}

		w.metricsLane.close()
		w.tracesLane.close()
		w.logsLane.close()
		w.dict.close()

		if w.mmapBuf != nil {
			if err := unix.Munmap(w.mmapBuf); err != nil && closeErr == nil {
				closeErr = err
			}
			w.mmapBuf = nil
		}
		if w.file != nil {
			if err := w.file.Close(); err != nil && closeErr == nil {
				closeErr = err
			}
			w.file = nil
		}
	})
	return closeErr
}
