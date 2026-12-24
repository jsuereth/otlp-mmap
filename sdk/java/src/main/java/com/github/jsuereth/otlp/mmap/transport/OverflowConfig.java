package com.github.jsuereth.otlp.mmap.transport;

import java.util.Locale;
import java.util.function.Function;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * Producer-side ring overflow backpressure configuration and named profiles
 * (ADR-010, ADR-015 / Spec Sections 10.3–10.4).
 */
public final class OverflowConfig {

    public enum OverflowMode {
        /** Immediate non-blocking drop-newest / tail-drop (0 ns stall). */
        DROP,
        /** Bounded wait up to {@link #timeoutMs()} before failing open to drop. */
        BLOCK_TIMEOUT,
        /** Indefinite wait until space frees, producer drains/closes, or collector heartbeat goes stale. */
        BLOCK;

        public static OverflowMode parse(String value, OverflowMode fallback) {
            if (value == null) {
                return fallback;
            }
            return switch (value.trim().toLowerCase(Locale.ROOT)) {
                case "drop" -> DROP;
                case "block_timeout", "block-timeout", "timeout" -> BLOCK_TIMEOUT;
                case "block" -> BLOCK;
                default -> fallback;
            };
        }
    }

    public enum OverflowProfile {
        /** Default production profile: {@code block_timeout} (2 ms) on metrics & traces, {@code drop} on logs. */
        PRODUCTION,
        /** Lossless profile: {@code block} on all 3 lanes, still guarded by {@code deadCollectorMs} unless 0. */
        CRITICAL;

        public static OverflowProfile parse(String value) {
            if (value == null) {
                return null;
            }
            return switch (value.trim().toLowerCase(Locale.ROOT)) {
                case "production", "prod" -> PRODUCTION;
                case "critical" -> CRITICAL;
                default -> null;
            };
        }
    }

    private final OverflowMode metricsMode;
    private final OverflowMode tracesMode;
    private final OverflowMode logsMode;
    private final long timeoutMs;
    private final long deadCollectorMs;

    private OverflowConfig(Builder b) {
        this.metricsMode = b.metricsMode != null ? b.metricsMode : OverflowMode.BLOCK_TIMEOUT;
        this.tracesMode = b.tracesMode != null ? b.tracesMode : OverflowMode.BLOCK_TIMEOUT;
        this.logsMode = b.logsMode != null ? b.logsMode : OverflowMode.DROP;
        this.timeoutMs = Math.max(1L, Math.min(60_000L, b.timeoutMs));
        this.deadCollectorMs = b.deadCollectorMs <= 0L ? 0L : Math.max(100L, Math.min(300_000L, b.deadCollectorMs));
    }

    /**
     * Default {@code Production} profile (ADR-015):
     * {@code metrics = BLOCK_TIMEOUT (2 ms)}, {@code traces = BLOCK_TIMEOUT (2 ms)}, {@code logs = DROP},
     * {@code deadCollectorMs = 5000}.
     */
    public static OverflowConfig production() {
        return builder().build();
    }

    /**
     * {@code Critical} lossless profile (ADR-015):
     * {@code BLOCK} on all 3 lanes, guarded by {@code deadCollectorMs = 5000} unless explicitly set to {@code 0}.
     */
    public static OverflowConfig critical() {
        return builder()
                .allLanes(OverflowMode.BLOCK)
                .timeoutMs(2L)
                .deadCollectorMs(5_000L)
                .build();
    }

    /** Explicit ultra-low-latency opt-in: non-blocking {@code DROP} on all 3 lanes. */
    public static OverflowConfig dropAll() {
        return builder()
                .allLanes(OverflowMode.DROP)
                .timeoutMs(2L)
                .deadCollectorMs(5_000L)
                .build();
    }

    /** Builds an {@code OverflowConfig} for the named {@link OverflowProfile}. */
    public static OverflowConfig fromProfile(OverflowProfile profile) {
        return profile == OverflowProfile.CRITICAL ? critical() : production();
    }

    /** Alias for {@link #dropAll()} kept for source compatibility. */
    public static OverflowConfig dropDefault() {
        return dropAll();
    }

    /**
     * Parses overflow profile and per-lane overrides from standard {@code OTLP_MMAP_*} environment variables
     * (ADR-015 / ADR-010).
     */
    public static OverflowConfig fromEnv() {
        return fromEnv(System::getenv);
    }

    public static OverflowConfig fromEnv(Function<String, String> getenv) {
        Builder b = builder();
        OverflowProfile profile = OverflowProfile.parse(getenv.apply("OTLP_MMAP_OVERFLOW_PROFILE"));
        if (profile == OverflowProfile.CRITICAL) {
            b.allLanes(OverflowMode.BLOCK);
        } else if (profile == OverflowProfile.PRODUCTION) {
            b.metricsMode(OverflowMode.BLOCK_TIMEOUT)
                    .tracesMode(OverflowMode.BLOCK_TIMEOUT)
                    .logsMode(OverflowMode.DROP);
        }

        String policy = getenv.apply("OTLP_MMAP_OVERFLOW_POLICY");
        if (policy != null && !policy.isBlank()) {
            OverflowMode parsed = OverflowMode.parse(policy, null);
            if (parsed != null) {
                b.allLanes(parsed);
            }
        }
        String mPol = getenv.apply("OTLP_MMAP_METRICS_OVERFLOW_POLICY");
        if (mPol != null && !mPol.isBlank()) {
            b.metricsMode(OverflowMode.parse(mPol, b.metricsMode));
        }
        String tPol = getenv.apply("OTLP_MMAP_TRACES_OVERFLOW_POLICY");
        if (tPol != null && !tPol.isBlank()) {
            b.tracesMode(OverflowMode.parse(tPol, b.tracesMode));
        }
        String lPol = getenv.apply("OTLP_MMAP_LOGS_OVERFLOW_POLICY");
        if (lPol != null && !lPol.isBlank()) {
            b.logsMode(OverflowMode.parse(lPol, b.logsMode));
        }

        String timeout = getenv.apply("OTLP_MMAP_OVERFLOW_TIMEOUT_MS");
        if (timeout != null && !timeout.isBlank()) {
            try { b.timeoutMs(Long.parseLong(timeout.trim())); } catch (NumberFormatException ignored) {}
        }
        String deadMs = getenv.apply("OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS");
        if (deadMs == null || deadMs.isBlank()) {
            deadMs = getenv.apply("OTLP_MMAP_DEAD_COLLECTOR_MS");
        }
        if (deadMs != null && !deadMs.isBlank()) {
            try { b.deadCollectorMs(Long.parseLong(deadMs.trim())); } catch (NumberFormatException ignored) {}
        }
        return b.build();
    }

    public OverflowMode modeForSignal(int signalKind) {
        return switch (signalKind) {
            case SIGNAL_METRICS -> metricsMode;
            case SIGNAL_TRACES -> tracesMode;
            case SIGNAL_LOGS -> logsMode;
            default -> OverflowMode.DROP;
        };
    }

    public OverflowMode metricsMode() { return metricsMode; }
    public OverflowMode tracesMode() { return tracesMode; }
    public OverflowMode logsMode() { return logsMode; }
    public long timeoutMs() { return timeoutMs; }
    public long deadCollectorMs() { return deadCollectorMs; }

    public boolean usesBlocking() {
        return metricsMode != OverflowMode.DROP
                || tracesMode != OverflowMode.DROP
                || logsMode != OverflowMode.DROP;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private OverflowMode metricsMode = OverflowMode.BLOCK_TIMEOUT;
        private OverflowMode tracesMode = OverflowMode.BLOCK_TIMEOUT;
        private OverflowMode logsMode = OverflowMode.DROP;
        private long timeoutMs = 2L;
        private long deadCollectorMs = 5_000L;

        public Builder profile(OverflowProfile profile) {
            if (profile == OverflowProfile.CRITICAL) {
                return allLanes(OverflowMode.BLOCK);
            }
            this.metricsMode = OverflowMode.BLOCK_TIMEOUT;
            this.tracesMode = OverflowMode.BLOCK_TIMEOUT;
            this.logsMode = OverflowMode.DROP;
            return this;
        }
        public Builder allLanes(OverflowMode mode) {
            this.metricsMode = mode;
            this.tracesMode = mode;
            this.logsMode = mode;
            return this;
        }
        public Builder metricsMode(OverflowMode mode) { this.metricsMode = mode; return this; }
        public Builder tracesMode(OverflowMode mode) { this.tracesMode = mode; return this; }
        public Builder logsMode(OverflowMode mode) { this.logsMode = mode; return this; }
        public Builder timeoutMs(long v) { this.timeoutMs = v; return this; }
        public Builder deadCollectorMs(long v) { this.deadCollectorMs = v; return this; }

        public OverflowConfig build() {
            return new OverflowConfig(this);
        }
    }
}
