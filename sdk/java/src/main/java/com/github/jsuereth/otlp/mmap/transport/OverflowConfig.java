package com.github.jsuereth.otlp.mmap.transport;

import java.util.Locale;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * Producer-side ring overflow backpressure and adaptive watermark shedding configuration
 * (ADR-010 / Spec Sections 10.3–10.4).
 */
public final class OverflowConfig {

    public enum OverflowMode {
        /** Immediate non-blocking drop on ring full (default, 0 ns overhead). */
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

    private final OverflowMode metricsMode;
    private final OverflowMode tracesMode;
    private final OverflowMode logsMode;
    private final long timeoutMs;
    private final long deadCollectorMs;
    private final int shedWatermarkPct;
    private final int shedMinLogSeverity;
    private final double shedTraceSampleRate;

    private OverflowConfig(Builder b) {
        this.metricsMode = b.metricsMode != null ? b.metricsMode : OverflowMode.DROP;
        this.tracesMode = b.tracesMode != null ? b.tracesMode : OverflowMode.DROP;
        this.logsMode = b.logsMode != null ? b.logsMode : OverflowMode.DROP;
        this.timeoutMs = Math.max(1L, b.timeoutMs);
        this.deadCollectorMs = Math.max(0L, b.deadCollectorMs);
        this.shedWatermarkPct = Math.max(0, Math.min(99, b.shedWatermarkPct));
        this.shedMinLogSeverity = Math.max(0, Math.min(24, b.shedMinLogSeverity));
        this.shedTraceSampleRate = Math.max(0.0, Math.min(1.0, b.shedTraceSampleRate));
    }

    /** Default non-blocking drop policy with shedding disabled. */
    public static OverflowConfig dropDefault() {
        return builder().build();
    }

    /**
     * Parses overflow policy from standard {@code OTLP_MMAP_*} environment variables (ADR-010).
     */
    public static OverflowConfig fromEnv() {
        Builder b = builder();
        String policy = System.getenv("OTLP_MMAP_OVERFLOW_POLICY");
        if (policy != null) {
            String trimmed = policy.trim().toLowerCase(Locale.ROOT);
            if ("shed".equals(trimmed)) {
                b.allLanes(OverflowMode.DROP).shedWatermarkPct(75);
            } else {
                b.allLanes(OverflowMode.parse(trimmed, OverflowMode.DROP));
            }
        }
        String mPol = System.getenv("OTLP_MMAP_METRICS_OVERFLOW_POLICY");
        if (mPol != null) b.metricsMode(OverflowMode.parse(mPol, b.metricsMode));
        String tPol = System.getenv("OTLP_MMAP_TRACES_OVERFLOW_POLICY");
        if (tPol != null) b.tracesMode(OverflowMode.parse(tPol, b.tracesMode));
        String lPol = System.getenv("OTLP_MMAP_LOGS_OVERFLOW_POLICY");
        if (lPol != null) b.logsMode(OverflowMode.parse(lPol, b.logsMode));

        String timeout = System.getenv("OTLP_MMAP_OVERFLOW_TIMEOUT_MS");
        if (timeout != null) {
            try { b.timeoutMs(Long.parseLong(timeout.trim())); } catch (NumberFormatException ignored) {}
        }
        String deadMs = System.getenv("OTLP_MMAP_DEAD_COLLECTOR_MS");
        if (deadMs != null) {
            try { b.deadCollectorMs(Long.parseLong(deadMs.trim())); } catch (NumberFormatException ignored) {}
        }
        String wm = System.getenv("OTLP_MMAP_SHED_WATERMARK_PCT");
        if (wm != null) {
            try { b.shedWatermarkPct(Integer.parseInt(wm.trim())); } catch (NumberFormatException ignored) {}
        }
        String sev = System.getenv("OTLP_MMAP_SHED_MIN_LOG_SEVERITY");
        if (sev != null) {
            try { b.shedMinLogSeverity(Integer.parseInt(sev.trim())); } catch (NumberFormatException ignored) {}
        }
        String sr = System.getenv("OTLP_MMAP_SHED_TRACE_SAMPLE_RATE");
        if (sr != null) {
            try { b.shedTraceSampleRate(Double.parseDouble(sr.trim())); } catch (NumberFormatException ignored) {}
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
    public int shedWatermarkPct() { return shedWatermarkPct; }
    public int shedMinLogSeverity() { return shedMinLogSeverity; }
    public double shedTraceSampleRate() { return shedTraceSampleRate; }

    public boolean usesBlocking() {
        return metricsMode != OverflowMode.DROP
                || tracesMode != OverflowMode.DROP
                || logsMode != OverflowMode.DROP;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private OverflowMode metricsMode = OverflowMode.DROP;
        private OverflowMode tracesMode = OverflowMode.DROP;
        private OverflowMode logsMode = OverflowMode.DROP;
        private long timeoutMs = 5L;
        private long deadCollectorMs = 5_000L;
        private int shedWatermarkPct = 0;
        private int shedMinLogSeverity = 13; // WARN
        private double shedTraceSampleRate = 0.05;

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
        public Builder shedWatermarkPct(int v) { this.shedWatermarkPct = v; return this; }
        public Builder shedMinLogSeverity(int v) { this.shedMinLogSeverity = v; return this; }
        public Builder shedTraceSampleRate(double v) { this.shedTraceSampleRate = v; return this; }

        public OverflowConfig build() {
            return new OverflowConfig(this);
        }
    }
}
