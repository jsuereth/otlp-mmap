package com.github.jsuereth.otlp.mmap.wire;

import java.nio.charset.StandardCharsets;

/**
 * Normative protocol constants for OTLP-MMAP v2 ({@code FILE_PROTOCOL_V2}).
 */
public final class ProtocolConstants {

    private ProtocolConstants() {}

    // File magic and version
    public static final byte[] MAGIC_BYTES = "OTLPMMP2".getBytes(StandardCharsets.US_ASCII);
    public static final long MAGIC_LE = 0x3250_4D4D_504C_544FL;
    public static final int PROTOCOL_VERSION = 2;

    // Region offsets and sizes
    public static final int FILE_HEADER_SIZE = 256;
    public static final int LANE_DIR_OFFSET = 256;
    public static final int LANE_DESCRIPTOR_SIZE = 64;
    public static final int LANE_COUNT = 3;
    public static final int LANE_DIR_SIZE = LANE_DESCRIPTOR_SIZE * LANE_COUNT; // 192
    public static final int FIRST_LANE_OFFSET = LANE_DIR_OFFSET + LANE_DIR_SIZE; // 448 (0x1C0)
    public static final int CACHE_LINE_SIZE = 64;

    // Shard header sizes
    public static final int SPSC_HEADER_SIZE = 128;
    public static final int SPSC_STAGING_SLAB_SIZE = 4096;
    public static final int MPSC_HEADER_SIZE = 192;
    public static final int DICT_HEADER_SIZE = 64;
    public static final int FRAME_ENVELOPE_SIZE = 8;
    public static final int DICT_ENTRY_ENVELOPE_SIZE = 8;

    // File header field offsets
    public static final int HDR_MAGIC_OFF = 0;
    public static final int HDR_VERSION_OFF = 8;
    public static final int HDR_FEATURE_FLAGS_OFF = 12;
    public static final int HDR_START_TIME_NS_OFF = 16;
    public static final int HDR_LANE_DIR_OFFSET_OFF = 24;
    public static final int HDR_DICT_OFFSET_OFF = 32;
    public static final int HDR_MAX_DICT_BYTES_OFF = 40;
    public static final int HDR_FILE_GENERATION_OFF = 48;
    public static final int HDR_PRODUCER_PID_OFF = 56;
    public static final int HDR_RESERVED_0_OFF = 60;
    public static final int HDR_PRODUCER_HEARTBEAT_NS_OFF = 64;
    public static final int HDR_PRODUCER_STATE_OFF = 72;
    public static final int HDR_COLLECTOR_PID_OFF = 76;
    public static final int HDR_COLLECTOR_HEARTBEAT_NS_OFF = 80;
    public static final int HDR_DROPPED_FRAMES_OFF = 88;
    public static final int HDR_DROPPED_BYTES_OFF = 96;
    public static final int HDR_BACKPRESSURE_WAITS_OFF = 104;
    public static final int HDR_SHED_FRAMES_OFF = 112;
    public static final int HDR_WAIT_STATE_OFF = 128;
    public static final int HDR_WAKE_EPOCH_OFF = 132;
    public static final int HDR_PRODUCER_WAITERS_OFF = 136;
    public static final int HDR_SPACE_EPOCH_OFF = 140;

    // Feature flags
    public static final int FEATURE_HAS_FUTEX_WAKEUP = 0x0000_0001;
    public static final int FEATURE_HAS_COLUMNAR_SOA = 0x0000_0002;
    public static final int FEATURE_HAS_MMAP_STAGED_SOA = 0x0000_0004;
    public static final int FEATURE_HAS_ATTR_SET_DICT = 0x0000_0008;
    public static final int FEATURE_HAS_UDS_DOORBELL = 0x0000_0010;
    public static final int FEATURE_HAS_BACKPRESSURE_WAKEUP = 0x0000_0020;
    public static final int FEATURE_HAS_FILE_PRIORITY = 0x0000_0040;
    public static final int FEATURE_KNOWN_MASK = 0x0000_007F;

    // Producer states
    public static final int STATE_INIT = 0;
    public static final int STATE_ACTIVE = 1;
    public static final int STATE_DRAINING = 2;
    public static final int STATE_CLOSED = 3;

    // Wakeup states
    public static final int WAIT_STATE_RUNNING = 0;
    public static final int WAIT_STATE_SLEEPING = 1;

    // Signal kinds
    public static final int SIGNAL_PADDING = 0;
    public static final int SIGNAL_METRICS = 1;
    public static final int SIGNAL_TRACES = 2;
    public static final int SIGNAL_LOGS = 3;

    // Codec IDs
    public static final int CODEC_BINARY = 0x01;
    public static final int CODEC_COLUMNAR_SOA = 0x02;
    public static final int CODEC_LEGACY_PROTOBUF = 0x03;
    public static final int CODEC_PADDING = 0xFF;

    // LaneDescriptor field offsets (relative to descriptor start)
    public static final int LANE_SIGNAL_KIND_OFF = 0;
    public static final int LANE_NUM_SPSC_SHARDS_OFF = 4;
    public static final int LANE_SPSC_BASE_OFFSET_OFF = 8;
    public static final int LANE_SPSC_SHARD_CAP_OFF = 16;
    public static final int LANE_MPSC_OFFSET_OFF = 24;
    public static final int LANE_MPSC_CAP_OFF = 32;
    public static final int LANE_MAX_FRAME_SIZE_OFF = 40;
    public static final int LANE_DEFAULT_CODEC_OFF = 44;
    public static final int LANE_CLAIMED_SPSC_MASK_OFF = 48;
    public static final int LANE_DROPPED_FRAMES_OFF = 56;

    // SPSC shard header offsets
    public static final int SPSC_HEAD_OFF = 0;
    public static final int SPSC_ACKED_HEAD_OFF = 8;
    public static final int SPSC_TAIL_OFF = 64;
    public static final int SPSC_OWNER_TID_OFF = 72;
    public static final int SPSC_STAGING_BYTES_OFF = 80;
    public static final int SPSC_STAGING_SEQ_OFF = 84;

    // MPSC shard header offsets
    public static final int MPSC_CAPACITY_OFF = 0;
    public static final int MPSC_MAX_FRAME_SIZE_OFF = 8;
    public static final int MPSC_TOMBSTONE_TIMEOUT_MS_OFF = 12;
    public static final int MPSC_HEAD_OFF = 64;
    public static final int MPSC_ACKED_HEAD_OFF = 72;
    public static final int MPSC_TAIL_OFF = 128;

    // Dictionary header offsets (relative to dict_offset)
    public static final int DICT_END_OFF = 0;
    public static final int DICT_NUM_ENTRIES_OFF = 8;
    public static final int DICT_CAPACITY_OFF = 16;
    public static final int DICT_WRITE_LOCK_OFF = 24;

    // Dictionary entry kinds
    public static final int DICT_KIND_STRING = 1;
    public static final int DICT_KIND_RESOURCE = 2;
    public static final int DICT_KIND_SCOPE = 3;
    public static final int DICT_KIND_METRIC_REF = 4;
    public static final int DICT_KIND_ATTRIBUTE_SET = 5;

    // Metric aggregation kinds
    public static final int AGG_GAUGE = 1;
    public static final int AGG_SUM = 2;
    public static final int AGG_EXPLICIT_HISTOGRAM = 3;
    public static final int AGG_EXPONENTIAL_HISTOGRAM = 4;
    public static final int AGG_SUMMARY = 5;

    // Aggregation temporality
    public static final int TEMPORALITY_UNSPECIFIED = 0;
    public static final int TEMPORALITY_DELTA = 1;
    public static final int TEMPORALITY_CUMULATIVE = 2;

    // Metric agg_flags
    public static final int AGG_FLAG_IS_MONOTONIC = 0x01;
    public static final int AGG_FLAG_NO_MIN_MAX = 0x02;
    public static final int AGG_FLAG_IS_ASYNCHRONOUS = 0x04;

    // TLV AnyValue kinds
    public static final int VAL_EMPTY = 0;
    public static final int VAL_STRING = 1;
    public static final int VAL_BOOL_FALSE = 2;
    public static final int VAL_BOOL_TRUE = 3;
    public static final int VAL_INT32 = 4;
    public static final int VAL_INT64 = 5;
    public static final int VAL_DOUBLE = 6;
    public static final int VAL_BYTES = 7;
    public static final int VAL_VALUE_REF32 = 8;
    public static final int VAL_VALUE_REF64 = 9;
    public static final int VAL_ARRAY = 10;
    public static final int VAL_KVLIST = 11;

    // TLV tag bit flags
    public static final int TLV_KIND_MASK = 0x0F;
    public static final int TLV_KEY_REF64_BIT = 0x40;
    public static final int TLV_SHORT_LEN_BIT = 0x80;

    // Codec 0x01 Measurement flags
    public static final int MEAS_FLAG_VAL_IS_DOUBLE = 0x01;
    public static final int MEAS_FLAG_HAS_SPAN_CTX = 0x02;
    public static final int MEAS_FLAG_HAS_ATTR_SET_REF = 0x04;
    public static final int MEAS_FLAG_NO_RECORDED_VALUE = 0x08;

    // Codec 0x01 SpanEvent kinds
    public static final int SPAN_EVENT_START = 1;
    public static final int SPAN_EVENT_END = 2;
    public static final int SPAN_EVENT_CHANGE_NAME = 3;
    public static final int SPAN_EVENT_UPDATE_ATTRS = 4;
    public static final int SPAN_EVENT_ADD_LINK = 5;
    public static final int SPAN_EVENT_SET_STATUS = 6;
    public static final int SPAN_EVENT_ADD_EVENT = 7;

    // StartSpan presence flags
    public static final int START_SPAN_HAS_PARENT_SPAN_ID = 0x01;
    public static final int START_SPAN_HAS_TRACE_STATE = 0x02;
    public static final int START_SPAN_HAS_DROPPED_ATTRS = 0x04;

    // EndSpan presence flags
    public static final int END_SPAN_HAS_STATUS_MSG = 0x01;
    public static final int END_SPAN_HAS_DROPPED_COUNTS = 0x02;

    // Common dropped attrs / status msg flags
    public static final int SPAN_HAS_DROPPED_ATTRS = 0x01;
    public static final int SPAN_HAS_STATUS_MSG = 0x01;

    // LogEvent presence flags
    public static final int LOG_HAS_OBSERVED_TS = 0x01;
    public static final int LOG_HAS_EVENT_NAME = 0x02;
    public static final int LOG_HAS_SEVERITY_TEXT = 0x04;
    public static final int LOG_HAS_SPAN_CTX = 0x08;
    public static final int LOG_HAS_BODY = 0x10;
    public static final int LOG_HAS_DROPPED_ATTRS = 0x20;

    // Codec 0x02 Columnar SoA batch header & flags
    public static final int SOA_BATCH_HEADER_SIZE = 32;
    public static final int SOA_FLAG_DELTA_TS_U32 = 0x0001;
    public static final int SOA_FLAG_UNIFORM_REF = 0x0002;
    public static final int SOA_FLAG_HAS_AUX = 0x0004;
    public static final int SOA_FLAG_HAS_ATTR_SETS = 0x0008;

    // Codec 0x02 Metrics row flags
    public static final int SOA_METRIC_ROW_VAL_IS_DOUBLE = 0x01;
    public static final int SOA_METRIC_ROW_HAS_EXEMPLAR = 0x02;
    public static final int SOA_METRIC_ROW_NO_RECORDED_VALUE = 0x04;
    public static final int SOA_METRIC_ROW_USES_ATTR_SET = 0x08;

    // Codec 0x02 attr_val_tags
    public static final int SOA_TAG_EMPTY = 0;
    public static final int SOA_TAG_STRING = 1;
    public static final int SOA_TAG_BOOL_FALSE = 2;
    public static final int SOA_TAG_BOOL_TRUE = 3;
    public static final int SOA_TAG_INT32 = 4;
    public static final int SOA_TAG_INT64_WIDE = 5;
    public static final int SOA_TAG_DOUBLE_WIDE = 6;
    public static final int SOA_TAG_BYTES = 7;
    public static final int SOA_TAG_VALUE_REF32 = 8;
    public static final int SOA_TAG_VALUE_REF64_WIDE = 9;
    public static final int SOA_TAG_NESTED_TLV = 10;

    // Hard security limits
    public static final int MIN_SHARD_CAPACITY = 4096;
    public static final int MAX_SPSC_SHARDS = 63;
    public static final int MIN_MAX_FRAME_SIZE = 64;
    public static final int MAX_SOA_FRAME_SIZE = 8192;
    public static final int MAX_SOA_ROWS = 256;
    public static final int MAX_SOA_TOTAL_ATTRS = 4096;
    public static final int MAX_TLV_DEPTH = 64;
    public static final int MAX_HISTOGRAM_BOUNDARIES = 1024;
    public static final long DEFAULT_MAX_DICT_BYTES = 64L * 1024L * 1024L; // 64 MiB
    public static final int DEFAULT_TOMBSTONE_TIMEOUT_MS = 50;

    public static int alignUp(int value, int alignment) {
        return (value + alignment - 1) & ~(alignment - 1);
    }

    public static long alignUp(long value, long alignment) {
        return (value + alignment - 1L) & ~(alignment - 1L);
    }

    public static boolean isPowerOfTwo(long value) {
        return value > 0L && (value & (value - 1L)) == 0L;
    }
}
