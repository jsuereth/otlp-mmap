package mmap

import (
	"path/filepath"
	"testing"
	"time"
)

func TestOverflowBlockTimeoutAndDeadCollectorFailOpen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "go_overflow.otlp")

	cfg := DefaultConfig(PresetEdge2MiB)
	cfg.Metrics = LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 512, DefaultCodec: uint32(CodecCompactBinary)}
	cfg.Traces = cfg.Metrics
	cfg.Logs = cfg.Metrics
	cfg.EnableColumnarMetrics = false
	cfg.Overflow = OverflowConfig{
		LaneModes:          [NumLanes]OverflowMode{OverflowBlockTimeout, OverflowBlockTimeout, OverflowBlockTimeout},
		TimeoutMs:          10,
		DeadCollectorMs:    5000,
		ShedWatermarkPct:   0,
		ShedMinLogSeverity: 13,
	}

	w, err := CreateWriter(path, cfg)
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	if w.Header().FeatureFlags&FeatureBackpressureWakeup == 0 {
		t.Fatalf("expected FeatureBackpressureWakeup set for blocking config")
	}

	// Simulate fresh collector heartbeat so BlockTimeout actually waits ~10ms on full ring.
	w.hdrAtomics.collectorHB.Store(safeUnixNano(time.Now()))
	payload := make([]byte, 200)
	t0 := time.Now()
	gotFull := false
	for i := 0; i < 40; i++ {
		if err := w.logsLane.WriteFrame(CodecCompactBinary, payload); err == ErrRingFull {
			gotFull = true
			break
		}
	}
	elapsed := time.Since(t0)
	if !gotFull {
		t.Fatalf("expected ErrRingFull after timeout")
	}
	if elapsed < 8*time.Millisecond || elapsed > 500*time.Millisecond {
		t.Fatalf("expected ~10ms bounded wait, got %v", elapsed)
	}
	if w.BackpressureWaits() == 0 {
		t.Fatalf("expected BackpressureWaits > 0")
	}
}

func TestOverflowWatermarkSheddingLogs(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "go_shed.otlp")

	cfg := DefaultConfig(PresetEdge2MiB)
	cfg.Logs = LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 512, DefaultCodec: uint32(CodecCompactBinary)}
	cfg.Metrics = cfg.Logs
	cfg.Traces = cfg.Logs
	cfg.EnableColumnarMetrics = false
	cfg.Overflow = OverflowConfig{
		LaneModes:          [NumLanes]OverflowMode{OverflowDrop, OverflowDrop, OverflowDrop},
		ShedWatermarkPct:   75,
		ShedMinLogSeverity: 13, // WARN
	}

	w, err := CreateWriter(path, cfg)
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	// Fill >75% of the 4 KiB Logs MPSC ring
	payload := make([]byte, 200)
	for i := 0; i < 16; i++ {
		if err := w.logsLane.WriteFrame(CodecCompactBinary, payload); err != nil {
			t.Fatalf("fill write %d: %v", i, err)
		}
	}

	// INFO (severity 9 < 13) MUST be shed at watermark
	infoLog := &LogEvent{SeverityNumber: 9, Body: StringValue("debug chatter")}
	if err := w.WriteLogEvent(infoLog); err != ErrRingFull {
		t.Fatalf("expected INFO log to be shed (ErrRingFull), got %v", err)
	}
	if w.ShedFrames() != 1 || w.LogsDroppedFrames() != 1 {
		t.Fatalf("expected shed=1, lane_drops=1, got shed=%d drops=%d", w.ShedFrames(), w.LogsDroppedFrames())
	}

	// ERROR (severity 17 >= 13) MUST still fit in the reserved 25% headroom!
	errLog := &LogEvent{SeverityNumber: 17, Body: StringValue("critical error")}
	if err := w.WriteLogEvent(errLog); err != nil {
		t.Fatalf("expected ERROR log to be preserved in headroom, got %v", err)
	}
}
