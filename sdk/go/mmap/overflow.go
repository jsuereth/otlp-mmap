package mmap

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// OverflowMode selects producer behavior when both SPSC and MPSC overflow shards are full (ADR-010).
type OverflowMode uint8

const (
	// OverflowDrop (Level 0, default): Immediate non-blocking tail-drop.
	OverflowDrop OverflowMode = iota
	// OverflowBlockTimeout (Level 1): Wake collector and wait up to TimeoutMs before failing open.
	OverflowBlockTimeout
	// OverflowBlock (Level 2): Wait until collector frees ring space (subject to DeadCollectorMs).
	OverflowBlock
)

// OverflowConfig configures per-lane overflow backpressure and adaptive watermark shedding (ADR-010).
type OverflowConfig struct {
	LaneModes           [NumLanes]OverflowMode
	TimeoutMs           int64
	DeadCollectorMs     int64
	ShedWatermarkPct    uint8
	ShedMinLogSeverity  uint8
	ShedTraceSampleRate float64
}

// DefaultOverflowConfig returns the zero-stall default (OverflowDrop, 2ms timeout, 5s dead-collector).
func DefaultOverflowConfig() OverflowConfig {
	return OverflowConfig{
		LaneModes:           [NumLanes]OverflowMode{OverflowDrop, OverflowDrop, OverflowDrop},
		TimeoutMs:           2,
		DeadCollectorMs:     5000,
		ShedWatermarkPct:    0,
		ShedMinLogSeverity:  13, // WARN
		ShedTraceSampleRate: 0.0,
	}
}

func parseOverflowPolicy(raw string) (OverflowMode, uint8, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "drop":
		return OverflowDrop, 0, true
	case "block_timeout", "block-timeout", "timeout":
		return OverflowBlockTimeout, 0, true
	case "block":
		return OverflowBlock, 0, true
	case "shed":
		return OverflowDrop, 75, true
	default:
		return OverflowDrop, 0, false
	}
}

// OverflowConfigFromEnv loads ADR-010 environment variables with safe clamping.
func OverflowConfigFromEnv() OverflowConfig {
	cfg := DefaultOverflowConfig()
	if raw := os.Getenv("OTLP_MMAP_OVERFLOW_POLICY"); raw != "" {
		if mode, shedPct, ok := parseOverflowPolicy(raw); ok {
			cfg.LaneModes = [NumLanes]OverflowMode{mode, mode, mode}
			if shedPct > 0 {
				cfg.ShedWatermarkPct = shedPct
			}
		}
	}
	envLanes := [NumLanes]string{
		"OTLP_MMAP_METRICS_OVERFLOW_POLICY",
		"OTLP_MMAP_TRACES_OVERFLOW_POLICY",
		"OTLP_MMAP_LOGS_OVERFLOW_POLICY",
	}
	for i, key := range envLanes {
		if raw := os.Getenv(key); raw != "" {
			if mode, shedPct, ok := parseOverflowPolicy(raw); ok {
				cfg.LaneModes[i] = mode
				if shedPct > 0 && cfg.ShedWatermarkPct == 0 {
					cfg.ShedWatermarkPct = shedPct
				}
			}
		}
	}
	if raw := strings.TrimSpace(os.Getenv("OTLP_MMAP_OVERFLOW_TIMEOUT_MS")); raw != "" {
		if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
			if v < 1 {
				v = 1
			} else if v > 60000 {
				v = 60000
			}
			cfg.TimeoutMs = v
		}
	}
	if raw := strings.TrimSpace(os.Getenv("OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS")); raw != "" {
		if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
			if v == 0 {
				cfg.DeadCollectorMs = 0
			} else if v < 100 {
				cfg.DeadCollectorMs = 100
			} else if v > 300000 {
				cfg.DeadCollectorMs = 300000
			} else {
				cfg.DeadCollectorMs = v
			}
		}
	}
	if raw := strings.TrimSpace(os.Getenv("OTLP_MMAP_SHED_WATERMARK_PCT")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil {
			if v <= 0 {
				cfg.ShedWatermarkPct = 0
			} else if v < 50 {
				cfg.ShedWatermarkPct = 50
			} else if v > 95 {
				cfg.ShedWatermarkPct = 95
			} else {
				cfg.ShedWatermarkPct = uint8(v)
			}
		}
	}
	if raw := strings.TrimSpace(os.Getenv("OTLP_MMAP_SHED_MIN_LOG_SEVERITY")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil {
			if v < 1 {
				v = 1
			} else if v > 24 {
				v = 24
			}
			cfg.ShedMinLogSeverity = uint8(v)
		}
	}
	if raw := strings.TrimSpace(os.Getenv("OTLP_MMAP_SHED_TRACE_SAMPLE_RATE")); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			if v < 0 {
				v = 0
			} else if v > 1 {
				v = 1
			}
			cfg.ShedTraceSampleRate = v
		}
	}
	return cfg
}

func (c OverflowConfig) usesBlocking() bool {
	for _, m := range c.LaneModes {
		if m == OverflowBlockTimeout || m == OverflowBlock {
			return true
		}
	}
	return false
}

func (c OverflowConfig) modeForSignal(signalKind uint8) OverflowMode {
	if signalKind >= 1 && int(signalKind) <= NumLanes {
		return c.LaneModes[signalKind-1]
	}
	return OverflowDrop
}

func (c OverflowConfig) timeoutDuration() time.Duration {
	ms := c.TimeoutMs
	if ms < 1 {
		ms = 2
	}
	return time.Duration(ms) * time.Millisecond
}
