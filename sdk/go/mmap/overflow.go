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

// OverflowConfig configures per-lane overflow backpressure (ADR-010).
type OverflowConfig struct {
	LaneModes       [NumLanes]OverflowMode
	TimeoutMs       int64
	DeadCollectorMs int64
}

// DefaultOverflowConfig returns the zero-stall default (OverflowDrop, 2ms timeout, 5s dead-collector).
func DefaultOverflowConfig() OverflowConfig {
	return OverflowConfig{
		LaneModes:       [NumLanes]OverflowMode{OverflowDrop, OverflowDrop, OverflowDrop},
		TimeoutMs:       2,
		DeadCollectorMs: 5000,
	}
}

func parseOverflowPolicy(raw string) (OverflowMode, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "drop":
		return OverflowDrop, true
	case "block_timeout", "block-timeout", "timeout":
		return OverflowBlockTimeout, true
	case "block":
		return OverflowBlock, true
	default:
		return OverflowDrop, false
	}
}

// OverflowConfigFromEnv loads ADR-010 environment variables with safe clamping.
func OverflowConfigFromEnv() OverflowConfig {
	cfg := DefaultOverflowConfig()
	if raw := os.Getenv("OTLP_MMAP_OVERFLOW_POLICY"); raw != "" {
		if mode, ok := parseOverflowPolicy(raw); ok {
			cfg.LaneModes = [NumLanes]OverflowMode{mode, mode, mode}
		}
	}
	envLanes := [NumLanes]string{
		"OTLP_MMAP_METRICS_OVERFLOW_POLICY",
		"OTLP_MMAP_TRACES_OVERFLOW_POLICY",
		"OTLP_MMAP_LOGS_OVERFLOW_POLICY",
	}
	for i, key := range envLanes {
		if raw := os.Getenv(key); raw != "" {
			if mode, ok := parseOverflowPolicy(raw); ok {
				cfg.LaneModes[i] = mode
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
