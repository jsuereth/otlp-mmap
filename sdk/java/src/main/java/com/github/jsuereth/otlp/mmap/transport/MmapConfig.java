package com.github.jsuereth.otlp.mmap.transport;

import com.github.jsuereth.otlp.mmap.wire.WireException;

import java.util.concurrent.ThreadLocalRandom;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * Configuration and sizing presets for OTLP-MMAP v2 shared-memory files (Spec Section 11.3).
 */
public final class MmapConfig {

    private final int numSpscShards;
    private final long metricsSpscCap;
    private final long metricsMpscCap;
    private final long tracesSpscCap;
    private final long tracesMpscCap;
    private final long logsSpscCap;
    private final long logsMpscCap;
    private final int metricsMaxFrameSize;
    private final int tracesMaxFrameSize;
    private final int logsMaxFrameSize;
    private final long initialDictCapacity;
    private final long maxDictBytes;
    private final int tombstoneTimeoutMs;
    private final boolean futexWakeup;
    private final boolean udsDoorbell;
    private final boolean columnarMetrics;
    private final boolean attrSetDict;
    private final long metricsFlushIntervalMs;
    private final long heartbeatIntervalMs;
    private final int maxInternedAttrSets;
    private final long startTimeUnixNano;
    private final long fileGeneration;
    private final int producerPid;
    private final OverflowConfig overflowConfig;

    private MmapConfig(Builder b) {
        this.numSpscShards = b.numSpscShards;
        this.metricsSpscCap = b.metricsSpscCap;
        this.metricsMpscCap = b.metricsMpscCap;
        this.tracesSpscCap = b.tracesSpscCap;
        this.tracesMpscCap = b.tracesMpscCap;
        this.logsSpscCap = b.logsSpscCap;
        this.logsMpscCap = b.logsMpscCap;
        this.metricsMaxFrameSize = b.metricsMaxFrameSize;
        this.tracesMaxFrameSize = b.tracesMaxFrameSize;
        this.logsMaxFrameSize = b.logsMaxFrameSize;
        this.initialDictCapacity = b.initialDictCapacity;
        this.maxDictBytes = b.maxDictBytes;
        this.tombstoneTimeoutMs = b.tombstoneTimeoutMs;
        this.futexWakeup = b.futexWakeup;
        this.udsDoorbell = b.udsDoorbell;
        this.columnarMetrics = b.columnarMetrics;
        this.attrSetDict = b.attrSetDict;
        this.metricsFlushIntervalMs = b.metricsFlushIntervalMs;
        this.heartbeatIntervalMs = b.heartbeatIntervalMs;
        this.maxInternedAttrSets = b.maxInternedAttrSets;
        this.startTimeUnixNano = b.startTimeUnixNano != 0L ? b.startTimeUnixNano : currentEpochNanos();
        long gen = b.fileGeneration;
        if (gen == 0L) {
            gen = ThreadLocalRandom.current().nextLong();
            if (gen == 0L) gen = 1L;
        }
        this.fileGeneration = gen;
        this.producerPid = b.producerPid >= 0 ? b.producerPid : (int) ProcessHandle.current().pid();
        this.overflowConfig = b.overflowConfig != null ? b.overflowConfig : OverflowConfig.fromEnv();
        validate();
    }

    private void validate() {
        if (numSpscShards < 0 || numSpscShards > MAX_SPSC_SHARDS) {
            throw new WireException(WireException.Code.INVALID_CONFIG, "numSpscShards must be 0..63");
        }
        validateLane("Metrics", metricsSpscCap, metricsMpscCap, metricsMaxFrameSize);
        validateLane("Traces", tracesSpscCap, tracesMpscCap, tracesMaxFrameSize);
        validateLane("Logs", logsSpscCap, logsMpscCap, logsMaxFrameSize);
        if (initialDictCapacity < DICT_HEADER_SIZE || (initialDictCapacity % 64) != 0) {
            throw new WireException(WireException.Code.INVALID_CONFIG, "initialDictCapacity must be >= 64 and 64B aligned");
        }
        long effectiveMaxDict = maxDictBytes == 0 ? DEFAULT_MAX_DICT_BYTES : maxDictBytes;
        if (effectiveMaxDict < initialDictCapacity) {
            throw new WireException(WireException.Code.INVALID_CONFIG, "maxDictBytes < initialDictCapacity");
        }
        if (metricsFlushIntervalMs < 1 || metricsFlushIntervalMs > 2) {
            // Spec Section 2.1: Codec 0x02 flush interval <= 2 ms
            throw new WireException(WireException.Code.INVALID_CONFIG, "metricsFlushIntervalMs must be 1..2 ms");
        }
    }

    private void validateLane(String name, long spscCap, long mpscCap, int maxFrameSize) {
        if (!isPowerOfTwo(mpscCap) || mpscCap < MIN_SHARD_CAPACITY) {
            throw new WireException(WireException.Code.INVALID_CONFIG, name + " mpscCap must be power of two >= 4096");
        }
        long minCap = mpscCap;
        if (numSpscShards > 0) {
            if (!isPowerOfTwo(spscCap) || spscCap < MIN_SHARD_CAPACITY) {
                throw new WireException(WireException.Code.INVALID_CONFIG, name + " spscCap must be power of two >= 4096");
            }
            minCap = Math.min(minCap, spscCap);
        }
        long bound = minCap / 8;
        if (maxFrameSize < MIN_MAX_FRAME_SIZE || (maxFrameSize % 8) != 0 || maxFrameSize > bound) {
            throw new WireException(
                    WireException.Code.INVALID_CONFIG,
                    name + " maxFrameSize (" + maxFrameSize + ") must be multiple of 8 in [64, " + bound + "]");
        }
    }

    private static final long EPOCH_ANCHOR_NS;
    private static final long NANO_ANCHOR;

    static {
        var now = java.time.Instant.now();
        NANO_ANCHOR = System.nanoTime();
        EPOCH_ANCHOR_NS = now.getEpochSecond() * 1_000_000_000L + now.getNano();
    }

    /**
     * Zero-allocation high-resolution UNIX epoch nanoseconds using a monotonic {@code System.nanoTime()} anchor.
     */
    public static long currentEpochNanos() {
        return EPOCH_ANCHOR_NS + (System.nanoTime() - NANO_ANCHOR);
    }

    /** Edge / Light preset: 2 MiB total rings, S = 0 (pure Aeron MPSC), 8 MiB max dict. */
    public static MmapConfig edge2MiB() {
        return builder()
                .numSpscShards(0)
                .metricsMpscCap(512 * 1024L)
                .tracesMpscCap(1024 * 1024L)
                .logsMpscCap(512 * 1024L)
                .metricsMaxFrameSize(8192)
                .tracesMaxFrameSize(4096)
                .logsMaxFrameSize(4096)
                .initialDictCapacity(256 * 1024L)
                .maxDictBytes(8L * 1024L * 1024L)
                .build();
    }

    /**
     * Standard preset (Default): 8 MiB total rings, S = 16 SPSC shards/lane
     * (16x64 KiB + 1 MiB Metrics, 16x128 KiB + 2 MiB Traces, 16x64 KiB + 1 MiB Logs), 32 MiB max dict.
     */
    public static MmapConfig standard8MiB() {
        return builder()
                .numSpscShards(16)
                .metricsSpscCap(64 * 1024L)
                .metricsMpscCap(1024 * 1024L)
                .tracesSpscCap(128 * 1024L)
                .tracesMpscCap(2 * 1024 * 1024L)
                .logsSpscCap(64 * 1024L)
                .logsMpscCap(1024 * 1024L)
                .metricsMaxFrameSize(8192)
                .tracesMaxFrameSize(4096)
                .logsMaxFrameSize(4096)
                .initialDictCapacity(512 * 1024L)
                .maxDictBytes(32L * 1024L * 1024L)
                .build();
    }

    /** High-Throughput preset: 32 MiB total rings, S = 8 SPSC shards/lane, 64 MiB max dict. */
    public static MmapConfig highThroughput32MiB() {
        return builder()
                .numSpscShards(8)
                .metricsSpscCap(512 * 1024L)
                .metricsMpscCap(4 * 1024 * 1024L)
                .tracesSpscCap(1024 * 1024L)
                .tracesMpscCap(8 * 1024 * 1024L)
                .logsSpscCap(512 * 1024L)
                .logsMpscCap(4 * 1024 * 1024L)
                .metricsMaxFrameSize(8192)
                .tracesMaxFrameSize(4096)
                .logsMaxFrameSize(4096)
                .initialDictCapacity(1024 * 1024L)
                .maxDictBytes(64L * 1024L * 1024L)
                .build();
    }

    /** Extreme preset: 128 MiB total rings, S = 16 SPSC shards/lane, 128 MiB max dict. */
    public static MmapConfig extreme128MiB() {
        return builder()
                .numSpscShards(16)
                .metricsSpscCap(1024 * 1024L)
                .metricsMpscCap(16 * 1024 * 1024L)
                .tracesSpscCap(2 * 1024 * 1024L)
                .tracesMpscCap(32 * 1024 * 1024L)
                .logsSpscCap(1024 * 1024L)
                .logsMpscCap(16 * 1024 * 1024L)
                .metricsMaxFrameSize(8192)
                .tracesMaxFrameSize(4096)
                .logsMaxFrameSize(4096)
                .initialDictCapacity(2 * 1024 * 1024L)
                .maxDictBytes(128L * 1024L * 1024L)
                .build();
    }

    /** Minimal pure-MPSC configuration matching CONFORMANCE_VECTORS.md layout. */
    public static MmapConfig minimalPureMpsc() {
        return builder()
                .numSpscShards(0)
                .metricsMpscCap(4096L)
                .tracesMpscCap(4096L)
                .logsMpscCap(4096L)
                .metricsMaxFrameSize(512)
                .tracesMaxFrameSize(512)
                .logsMaxFrameSize(512)
                .initialDictCapacity(4096L)
                .maxDictBytes(DEFAULT_MAX_DICT_BYTES)
                .build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public int numSpscShards() { return numSpscShards; }
    public long metricsSpscCap() { return numSpscShards == 0 ? 0L : metricsSpscCap; }
    public long metricsMpscCap() { return metricsMpscCap; }
    public long tracesSpscCap() { return numSpscShards == 0 ? 0L : tracesSpscCap; }
    public long tracesMpscCap() { return tracesMpscCap; }
    public long logsSpscCap() { return numSpscShards == 0 ? 0L : logsSpscCap; }
    public long logsMpscCap() { return logsMpscCap; }
    public int metricsMaxFrameSize() { return metricsMaxFrameSize; }
    public int tracesMaxFrameSize() { return tracesMaxFrameSize; }
    public int logsMaxFrameSize() { return logsMaxFrameSize; }
    public long initialDictCapacity() { return initialDictCapacity; }
    public long maxDictBytes() { return maxDictBytes; }
    public int tombstoneTimeoutMs() { return tombstoneTimeoutMs; }
    public boolean futexWakeup() { return futexWakeup; }
    public boolean udsDoorbell() { return udsDoorbell; }
    public boolean columnarMetrics() { return columnarMetrics; }
    public boolean attrSetDict() { return attrSetDict; }
    public long metricsFlushIntervalMs() { return metricsFlushIntervalMs; }
    public long heartbeatIntervalMs() { return heartbeatIntervalMs; }
    public int maxInternedAttrSets() { return maxInternedAttrSets; }
    public long startTimeUnixNano() { return startTimeUnixNano; }
    public long fileGeneration() { return fileGeneration; }
    public int producerPid() { return producerPid; }
    public OverflowConfig overflowConfig() { return overflowConfig; }

    public int featureFlags() {
        int flags = 0;
        if (futexWakeup) flags |= FEATURE_HAS_FUTEX_WAKEUP;
        if (columnarMetrics) flags |= FEATURE_HAS_COLUMNAR_SOA;
        if (attrSetDict) flags |= FEATURE_HAS_ATTR_SET_DICT;
        if (udsDoorbell) flags |= FEATURE_HAS_UDS_DOORBELL;
        return flags;
    }

    public static final class Builder {
        private int numSpscShards = 16;
        private long metricsSpscCap = 64 * 1024L;
        private long metricsMpscCap = 1024 * 1024L;
        private long tracesSpscCap = 128 * 1024L;
        private long tracesMpscCap = 2 * 1024 * 1024L;
        private long logsSpscCap = 64 * 1024L;
        private long logsMpscCap = 1024 * 1024L;
        private int metricsMaxFrameSize = 8192;
        private int tracesMaxFrameSize = 4096;
        private int logsMaxFrameSize = 4096;
        private long initialDictCapacity = 512 * 1024L;
        private long maxDictBytes = 32L * 1024L * 1024L;
        private int tombstoneTimeoutMs = DEFAULT_TOMBSTONE_TIMEOUT_MS;
        private boolean futexWakeup = true;
        private boolean udsDoorbell = false;
        private boolean columnarMetrics = true;
        private boolean attrSetDict = true;
        private long metricsFlushIntervalMs = 2L;
        private long heartbeatIntervalMs = 1000L;
        private int maxInternedAttrSets = 4096;
        private long startTimeUnixNano = 0L;
        private long fileGeneration = 0L;
        private int producerPid = -1;
        private OverflowConfig overflowConfig = null;

        public Builder numSpscShards(int v) { this.numSpscShards = v; return this; }
        public Builder metricsSpscCap(long v) { this.metricsSpscCap = v; return this; }
        public Builder metricsMpscCap(long v) { this.metricsMpscCap = v; return this; }
        public Builder tracesSpscCap(long v) { this.tracesSpscCap = v; return this; }
        public Builder tracesMpscCap(long v) { this.tracesMpscCap = v; return this; }
        public Builder logsSpscCap(long v) { this.logsSpscCap = v; return this; }
        public Builder logsMpscCap(long v) { this.logsMpscCap = v; return this; }
        public Builder metricsMaxFrameSize(int v) { this.metricsMaxFrameSize = v; return this; }
        public Builder tracesMaxFrameSize(int v) { this.tracesMaxFrameSize = v; return this; }
        public Builder logsMaxFrameSize(int v) { this.logsMaxFrameSize = v; return this; }
        public Builder initialDictCapacity(long v) { this.initialDictCapacity = v; return this; }
        public Builder maxDictBytes(long v) { this.maxDictBytes = v; return this; }
        public Builder tombstoneTimeoutMs(int v) { this.tombstoneTimeoutMs = v; return this; }
        public Builder futexWakeup(boolean v) { this.futexWakeup = v; return this; }
        public Builder udsDoorbell(boolean v) { this.udsDoorbell = v; return this; }
        public Builder columnarMetrics(boolean v) { this.columnarMetrics = v; return this; }
        public Builder attrSetDict(boolean v) { this.attrSetDict = v; return this; }
        public Builder metricsFlushIntervalMs(long v) { this.metricsFlushIntervalMs = v; return this; }
        public Builder heartbeatIntervalMs(long v) { this.heartbeatIntervalMs = v; return this; }
        public Builder maxInternedAttrSets(int v) { this.maxInternedAttrSets = v; return this; }
        public Builder startTimeUnixNano(long v) { this.startTimeUnixNano = v; return this; }
        public Builder fileGeneration(long v) { this.fileGeneration = v; return this; }
        public Builder producerPid(int v) { this.producerPid = v; return this; }
        public Builder overflowConfig(OverflowConfig v) { this.overflowConfig = v; return this; }

        public MmapConfig build() {
            return new MmapConfig(this);
        }
    }
}
