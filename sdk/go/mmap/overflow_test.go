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

	// Simulate live collector (collector_pid != 0 + fresh heartbeat) so BlockTimeout waits ~10ms.
	w.hdrAtomics.collectorPID.Store(12345)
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

func TestOverflowProfilesDefaultsAndEnvPrecedence(t *testing.T) {
	// Default is Production: metrics=block_timeout, traces=block_timeout, logs=drop (2ms, 5000ms)
	def := DefaultOverflowConfig()
	if def != ProductionOverflowConfig() {
		t.Fatalf("DefaultOverflowConfig() = %+v, want ProductionOverflowConfig()", def)
	}
	if def.LaneModes != [NumLanes]OverflowMode{OverflowBlockTimeout, OverflowBlockTimeout, OverflowDrop} {
		t.Fatalf("unexpected production lane modes: %+v", def.LaneModes)
	}
	if def.TimeoutMs != 2 || def.DeadCollectorMs != 5000 {
		t.Fatalf("unexpected production timings: timeout=%d dead=%d", def.TimeoutMs, def.DeadCollectorMs)
	}

	crit := CriticalOverflowConfig()
	if crit.LaneModes != [NumLanes]OverflowMode{OverflowBlock, OverflowBlock, OverflowBlock} {
		t.Fatalf("unexpected critical lane modes: %+v", crit.LaneModes)
	}
	if crit.DeadCollectorMs != 5000 {
		t.Fatalf("expected critical DeadCollectorMs=5000, got %d", crit.DeadCollectorMs)
	}

	dropAll := DropAllOverflowConfig()
	if dropAll.LaneModes != [NumLanes]OverflowMode{OverflowDrop, OverflowDrop, OverflowDrop} || dropAll.usesBlocking() {
		t.Fatalf("unexpected drop_all config: %+v", dropAll)
	}

	// Clean env -> Production
	for _, k := range []string{
		"OTLP_MMAP_OVERFLOW_PROFILE",
		"OTLP_MMAP_OVERFLOW_POLICY",
		"OTLP_MMAP_METRICS_OVERFLOW_POLICY",
		"OTLP_MMAP_TRACES_OVERFLOW_POLICY",
		"OTLP_MMAP_LOGS_OVERFLOW_POLICY",
		"OTLP_MMAP_OVERFLOW_TIMEOUT_MS",
		"OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS",
	} {
		t.Setenv(k, "")
	}
	if got := OverflowConfigFromEnv(); got != ProductionOverflowConfig() {
		t.Fatalf("empty env got %+v, want Production", got)
	}

	// Profile=critical overridden by logs=drop and timings
	t.Setenv("OTLP_MMAP_OVERFLOW_PROFILE", "critical")
	t.Setenv("OTLP_MMAP_LOGS_OVERFLOW_POLICY", "drop")
	t.Setenv("OTLP_MMAP_OVERFLOW_TIMEOUT_MS", "15")
	t.Setenv("OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS", "0")
	got := OverflowConfigFromEnv()
	want := OverflowConfig{
		LaneModes:       [NumLanes]OverflowMode{OverflowBlock, OverflowBlock, OverflowDrop},
		TimeoutMs:       15,
		DeadCollectorMs: 0,
	}
	if got != want {
		t.Fatalf("critical+override got %+v, want %+v", got, want)
	}

	// Global POLICY overrides PROFILE; per-lane overrides global POLICY
	t.Setenv("OTLP_MMAP_OVERFLOW_POLICY", "drop")
	t.Setenv("OTLP_MMAP_METRICS_OVERFLOW_POLICY", "block_timeout")
	t.Setenv("OTLP_MMAP_LOGS_OVERFLOW_POLICY", "")
	got = OverflowConfigFromEnv()
	if got.LaneModes != [NumLanes]OverflowMode{OverflowBlockTimeout, OverflowDrop, OverflowDrop} {
		t.Fatalf("policy override got %+v", got.LaneModes)
	}
}

func TestUnattachedCollectorPIDZeroFailsOpenImmediately(t *testing.T) {
	for _, tc := range []struct {
		name string
		ov   OverflowConfig
	}{
		{"production", OverflowConfig{
			LaneModes:       ProductionOverflowConfig().LaneModes,
			TimeoutMs:       500,
			DeadCollectorMs: 5000,
		}},
		{"critical", CriticalOverflowConfig()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, tc.name+".otlp")
			cfg := DefaultConfig(PresetEdge2MiB)
			cfg.Metrics = LaneConfig{NumSPSCShards: 0, MPSCCapacity: 4096, MaxFrameSize: 512, DefaultCodec: uint32(CodecCompactBinary)}
			cfg.Traces = cfg.Metrics
			cfg.Logs = cfg.Metrics
			cfg.EnableColumnarMetrics = false
			cfg.Overflow = tc.ov

			w, err := CreateWriter(path, cfg)
			if err != nil {
				t.Fatalf("CreateWriter: %v", err)
			}
			defer func() { _ = w.Close() }()

			if w.hdrAtomics.collectorPID.Load() != 0 {
				t.Fatalf("expected collector_pid == 0")
			}

			payload := make([]byte, 200)
			t0 := time.Now()
			gotFull := false
			for i := 0; i < 40; i++ {
				if err := w.tracesLane.WriteFrame(CodecCompactBinary, payload); err == ErrRingFull {
					gotFull = true
					break
				}
			}
			elapsed := time.Since(t0)
			if !gotFull {
				t.Fatalf("expected ErrRingFull")
			}
			if elapsed > 50*time.Millisecond {
				t.Fatalf("collector_pid == 0 must fail open immediately, got %v", elapsed)
			}
			if w.BackpressureWaits() != 0 {
				t.Fatalf("expected 0 backpressure waits when collector_pid == 0, got %d", w.BackpressureWaits())
			}
		})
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
