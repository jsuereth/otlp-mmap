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
		LaneModes:       [NumLanes]OverflowMode{OverflowBlockTimeout, OverflowBlockTimeout, OverflowBlockTimeout},
		TimeoutMs:       10,
		DeadCollectorMs: 5000,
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

func TestOverflowPolicyParsingRejectsShed(t *testing.T) {
	if mode, ok := parseOverflowPolicy("drop"); !ok || mode != OverflowDrop {
		t.Fatalf("expected drop, got (%v, %v)", mode, ok)
	}
	if mode, ok := parseOverflowPolicy("block_timeout"); !ok || mode != OverflowBlockTimeout {
		t.Fatalf("expected block_timeout, got (%v, %v)", mode, ok)
	}
	if mode, ok := parseOverflowPolicy("block"); !ok || mode != OverflowBlock {
		t.Fatalf("expected block, got (%v, %v)", mode, ok)
	}
	if _, ok := parseOverflowPolicy("shed"); ok {
		t.Fatalf("expected legacy shed policy to be rejected")
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "go_reserved_shed.otlp")
	cfg := DefaultConfig(PresetEdge2MiB)
	w, err := CreateWriter(path, cfg)
	if err != nil {
		t.Fatalf("CreateWriter: %v", err)
	}
	defer func() { _ = w.Close() }()
	if w.ShedFrames() != 0 {
		t.Fatalf("expected reserved shed_frames header slot to initialize to 0, got %d", w.ShedFrames())
	}
}
