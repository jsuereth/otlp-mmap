package mmap

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// OverflowMode selects producer behavior when both SPSC and MPSC overflow shards are full (ADR-010, ADR-015).
type OverflowMode uint8

const (
	// OverflowDrop: Immediate non-blocking drop-newest / tail-drop.
	OverflowDrop OverflowMode = iota
	// OverflowBlockTimeout: Wake collector and wait up to TimeoutMs before failing open.
	OverflowBlockTimeout
	// OverflowBlock: Wait until collector frees ring space (subject to DeadCollectorMs).
	OverflowBlock
)

// OverflowProfile names a built-in producer overflow preset (ADR-015).
type OverflowProfile string

const (
	// OverflowProfileProduction (default): block_timeout (2 ms) on metrics & traces,
	// drop on logs (seqlocked SPSC chunk overwrite planned for v0.4.0).
	OverflowProfileProduction OverflowProfile = "production"
	// OverflowProfileCritical: block on all 3 lanes, still guarded by DeadCollectorMs unless 0.
	OverflowProfileCritical OverflowProfile = "critical"
)

// OverflowConfig configures per-lane overflow backpressure (ADR-010, ADR-015).
type OverflowConfig struct {
	LaneModes       [NumLanes]OverflowMode
	TimeoutMs       int64
	DeadCollectorMs int64
}

// ProductionOverflowConfig returns the default Production profile:
// metrics=block_timeout (2ms), traces=block_timeout (2ms), logs=drop, dead_collector_ms=5000.
func ProductionOverflowConfig() OverflowConfig {
	return OverflowConfig{
		LaneModes:       [NumLanes]OverflowMode{OverflowBlockTimeout, OverflowBlockTimeout, OverflowDrop},
		TimeoutMs:       2,
		DeadCollectorMs: 5000,
	}
}

// CriticalOverflowConfig returns the Critical lossless profile:
// block on all 3 lanes, guarded by dead_collector_ms=5000 unless explicitly set to 0.
func CriticalOverflowConfig() OverflowConfig {
	return OverflowConfig{
		LaneModes:       [NumLanes]OverflowMode{OverflowBlock, OverflowBlock, OverflowBlock},
		TimeoutMs:       2,
		DeadCollectorMs: 5000,
	}
}

// DropAllOverflowConfig returns an explicit ultra-low-latency opt-in: drop on all 3 lanes.
func DropAllOverflowConfig() OverflowConfig {
	return OverflowConfig{
		LaneModes:       [NumLanes]OverflowMode{OverflowDrop, OverflowDrop, OverflowDrop},
		TimeoutMs:       2,
		DeadCollectorMs: 5000,
	}
}

// OverflowConfigForProfile returns the OverflowConfig for the given named profile.
func OverflowConfigForProfile(profile OverflowProfile) OverflowConfig {
	if profile == OverflowProfileCritical {
		return CriticalOverflowConfig()
	}
	return ProductionOverflowConfig()
}

// DefaultOverflowConfig returns the default Production overflow profile (ADR-015).
func DefaultOverflowConfig() OverflowConfig {
	return ProductionOverflowConfig()
}

func parseOverflowProfile(raw string) (OverflowProfile, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "production", "prod":
		return OverflowProfileProduction, true
	case "critical":
		return OverflowProfileCritical, true
	default:
		return OverflowProfileProduction, false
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

// OverflowConfigFromEnv loads ADR-015 / ADR-010 environment variables with safe clamping:
// 1. Starts from ProductionOverflowConfig()
// 2. OTLP_MMAP_OVERFLOW_PROFILE (production | critical)
// 3. OTLP_MMAP_OVERFLOW_POLICY (drop | block_timeout | block)
// 4. OTLP_MMAP_{METRICS,TRACES,LOGS}_OVERFLOW_POLICY
// 5. OTLP_MMAP_OVERFLOW_TIMEOUT_MS & OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS
func OverflowConfigFromEnv() OverflowConfig {
	cfg := ProductionOverflowConfig()
	if raw := os.Getenv("OTLP_MMAP_OVERFLOW_PROFILE"); raw != "" {
		if profile, ok := parseOverflowProfile(raw); ok {
			cfg = OverflowConfigForProfile(profile)
		}
	}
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
