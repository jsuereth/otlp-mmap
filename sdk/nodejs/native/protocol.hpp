#pragma once

#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>

namespace otlp_mmap {

// ============================================================================
// Normative Protocol Constants (spec/OTLP_MMAP_SPEC.md v2)
// ============================================================================

inline constexpr uint8_t MAGIC[8] = {'O', 'T', 'L', 'P', 'M', 'M', 'P', '2'};
inline constexpr uint32_t PROTOCOL_VERSION = 2;

inline constexpr size_t FILE_HEADER_SIZE = 256;
inline constexpr size_t LANE_DIR_OFFSET = 256;
inline constexpr size_t LANE_DESC_SIZE = 64;
inline constexpr size_t NUM_LANES = 3;
inline constexpr size_t LANE_DIR_SIZE = NUM_LANES * LANE_DESC_SIZE; // 192
inline constexpr size_t FIRST_LANE_OFFSET = LANE_DIR_OFFSET + LANE_DIR_SIZE; // 448 (0x1C0)

inline constexpr size_t SPSC_HEADER_SIZE = 128;
inline constexpr size_t SPSC_STAGING_SLAB_SIZE = 4096;
inline constexpr size_t MPSC_HEADER_SIZE = 192;
inline constexpr size_t DICT_HEADER_SIZE = 64;
inline constexpr size_t FRAME_HEADER_SIZE = 8;
inline constexpr size_t DICT_ENTRY_HEADER_SIZE = 8;

inline constexpr uint32_t MAX_TLV_DEPTH = 64;
inline constexpr uint16_t MAX_SOA_ROWS = 256;
inline constexpr uint16_t MAX_SOA_ATTRS = 4096;
inline constexpr uint32_t MAX_SOA_FRAME_SIZE = 8192;
inline constexpr uint32_t MIN_FRAME_SIZE = 64;
inline constexpr uint64_t MIN_SHARD_CAPACITY = 4096;
inline constexpr uint32_t MAX_SPSC_SHARDS = 63;
inline constexpr uint64_t MAX_FILE_SIZE = 256ULL * 1024ULL * 1024ULL;        // 256 MiB
inline constexpr uint64_t MAX_TOTAL_RING_BYTES = 128ULL * 1024ULL * 1024ULL; // 128 MiB
inline constexpr size_t MAX_DICT_ENTRY_BYTES = 64ULL * 1024ULL;              // 64 KiB
inline constexpr uint64_t DEFAULT_MAX_DICT_BYTES = 64ULL * 1024ULL * 1024ULL; // 67,108,864
inline constexpr uint32_t DEFAULT_TOMBSTONE_TIMEOUT_MS = 50;

// Feature flags (File Header offset 12)
namespace FeatureFlags {
inline constexpr uint32_t HAS_FUTEX_WAKEUP = 0x0000'0001u;
inline constexpr uint32_t HAS_COLUMNAR_SOA = 0x0000'0002u;
inline constexpr uint32_t HAS_MMAP_STAGED_SOA = 0x0000'0004u;
inline constexpr uint32_t HAS_ATTR_SET_DICT = 0x0000'0008u;
inline constexpr uint32_t HAS_UDS_DOORBELL = 0x0000'0010u;
inline constexpr uint32_t HAS_BACKPRESSURE_WAKEUP = 0x0000'0020u;
inline constexpr uint32_t HAS_FILE_PRIORITY = 0x0000'0040u;
inline constexpr uint32_t KNOWN_MASK = 0x0000'007Fu;
} // namespace FeatureFlags

// Producer lifecycle states (File Header offset 72)
namespace ProducerState {
inline constexpr uint32_t INIT = 0;
inline constexpr uint32_t ACTIVE = 1;
inline constexpr uint32_t DRAINING = 2;
inline constexpr uint32_t CLOSED = 3;
} // namespace ProducerState

// Wait states (File Header offset 128)
namespace WaitState {
inline constexpr uint32_t RUNNING = 0;
inline constexpr uint32_t SLEEPING = 1;
} // namespace WaitState

// Signal kinds
namespace SignalKind {
inline constexpr uint8_t PADDING = 0;
inline constexpr uint8_t METRICS = 1;
inline constexpr uint8_t TRACES = 2;
inline constexpr uint8_t LOGS = 3;
} // namespace SignalKind

// Codec IDs
namespace CodecId {
inline constexpr uint8_t COMPACT_BINARY = 0x01;
inline constexpr uint8_t COLUMNAR_SOA = 0x02;
inline constexpr uint8_t LEGACY_PROTO = 0x03;
inline constexpr uint8_t WRAP_PADDING = 0xFF;
} // namespace CodecId

// Dictionary v2 Entry Kinds
namespace DictKind {
inline constexpr uint8_t STRING = 1;
inline constexpr uint8_t RESOURCE = 2;
inline constexpr uint8_t SCOPE = 3;
inline constexpr uint8_t METRIC_REF = 4;
inline constexpr uint8_t ATTRIBUTE_SET = 5;
} // namespace DictKind

// MetricRef Aggregation Kinds
namespace AggKind {
inline constexpr uint8_t GAUGE = 1;
inline constexpr uint8_t SUM = 2;
inline constexpr uint8_t EXPLICIT_HISTOGRAM = 3;
inline constexpr uint8_t EXPONENTIAL_HISTOGRAM = 4;
inline constexpr uint8_t SUMMARY = 5;
} // namespace AggKind

// MetricRef Temporality
namespace Temporality {
inline constexpr uint8_t UNSPECIFIED = 0;
inline constexpr uint8_t DELTA = 1;
inline constexpr uint8_t CUMULATIVE = 2;
} // namespace Temporality

// MetricRef Agg Flags
namespace AggFlags {
inline constexpr uint8_t IS_MONOTONIC = 0x01;
inline constexpr uint8_t NO_MIN_MAX = 0x02;
inline constexpr uint8_t IS_ASYNCHRONOUS = 0x04;
inline constexpr uint8_t KNOWN_MASK = 0x07;
} // namespace AggFlags

// Codec 0x01 Measurement Flags
namespace MeasFlags {
inline constexpr uint8_t VAL_IS_DOUBLE = 0x01;
inline constexpr uint8_t HAS_SPAN_CTX = 0x02;
inline constexpr uint8_t HAS_ATTR_SET_REF = 0x04;
inline constexpr uint8_t NO_RECORDED_VALUE = 0x08;
inline constexpr uint8_t KNOWN_MASK = 0x0F;
} // namespace MeasFlags

// Codec 0x01 SpanEvent Kinds
namespace SpanEventKind {
inline constexpr uint8_t START_SPAN = 1;
inline constexpr uint8_t END_SPAN = 2;
inline constexpr uint8_t CHANGE_SPAN_NAME = 3;
inline constexpr uint8_t UPDATE_ATTRIBUTES = 4;
inline constexpr uint8_t ADD_LINK = 5;
inline constexpr uint8_t SET_STATUS = 6;
inline constexpr uint8_t ADD_EVENT = 7;
} // namespace SpanEventKind

// StartSpan presence_mask
namespace StartSpanMask {
inline constexpr uint8_t HAS_PARENT_SPAN_ID = 0x01;
inline constexpr uint8_t HAS_TRACE_STATE = 0x02;
inline constexpr uint8_t HAS_DROPPED_ATTRS = 0x04;
inline constexpr uint8_t KNOWN_MASK = 0x07;
} // namespace StartSpanMask

// EndSpan presence_mask
namespace EndSpanMask {
inline constexpr uint8_t HAS_STATUS_MSG = 0x01;
inline constexpr uint8_t HAS_DROPPED_COUNTS = 0x02;
inline constexpr uint8_t KNOWN_MASK = 0x03;
} // namespace EndSpanMask

// LogEvent presence_mask
namespace LogPresenceMask {
inline constexpr uint8_t HAS_OBSERVED_TS = 0x01;
inline constexpr uint8_t HAS_EVENT_NAME = 0x02;
inline constexpr uint8_t HAS_SEVERITY_TEXT = 0x04;
inline constexpr uint8_t HAS_SPAN_CTX = 0x08;
inline constexpr uint8_t HAS_BODY = 0x10;
inline constexpr uint8_t HAS_DROPPED_ATTRS = 0x20;
inline constexpr uint8_t KNOWN_MASK = 0x3F;
} // namespace LogPresenceMask

// Codec 0x02 Batch Flags
namespace BatchFlags {
inline constexpr uint16_t DELTA_TS_U32 = 0x0001;
inline constexpr uint16_t UNIFORM_REF = 0x0002;
inline constexpr uint16_t HAS_AUX = 0x0004;
inline constexpr uint16_t HAS_ATTR_SETS = 0x0008;
inline constexpr uint16_t KNOWN_MASK = 0x000F;
} // namespace BatchFlags

// Codec 0x02 Metrics Row Flags
namespace SoaMetricRowFlags {
inline constexpr uint8_t VAL_IS_DOUBLE = 0x01;
inline constexpr uint8_t HAS_EXEMPLAR = 0x02;
inline constexpr uint8_t NO_RECORDED_VALUE = 0x04;
inline constexpr uint8_t USES_ATTR_SET = 0x08;
inline constexpr uint8_t KNOWN_MASK = 0x0F;
} // namespace SoaMetricRowFlags

// TLV Value Kinds
namespace ValKind {
inline constexpr uint8_t EMPTY = 0;
inline constexpr uint8_t STRING = 1;
inline constexpr uint8_t BOOL_FALSE = 2;
inline constexpr uint8_t BOOL_TRUE = 3;
inline constexpr uint8_t INT32 = 4;
inline constexpr uint8_t INT64 = 5;
inline constexpr uint8_t DOUBLE = 6;
inline constexpr uint8_t BYTES = 7;
inline constexpr uint8_t VALUE_REF32 = 8;
inline constexpr uint8_t VALUE_REF64 = 9;
inline constexpr uint8_t ARRAY = 10;
inline constexpr uint8_t KVLIST = 11;
} // namespace ValKind

inline constexpr uint8_t TAG_KEY_REF64 = 0x40;
inline constexpr uint8_t TAG_SHORT_LEN = 0x80;

// ============================================================================
// Alignment, Checked Arithmetic & Little-Endian Helpers
// ============================================================================

class ProtocolError : public std::runtime_error {
  public:
    explicit ProtocolError(const std::string& msg) : std::runtime_error(msg) {}
};

[[nodiscard]] inline constexpr bool is_power_of_two(uint64_t x) noexcept {
    return x != 0 && (x & (x - 1)) == 0;
}

[[nodiscard]] inline bool checked_add_u64(uint64_t a, uint64_t b, uint64_t& out) noexcept {
    return !__builtin_add_overflow(a, b, &out);
}

[[nodiscard]] inline bool checked_mul_u64(uint64_t a, uint64_t b, uint64_t& out) noexcept {
    return !__builtin_mul_overflow(a, b, &out);
}

[[nodiscard]] inline bool checked_align_up_u64(uint64_t x, uint64_t a, uint64_t& out) noexcept {
    if (a == 0 || !is_power_of_two(a)) return false;
    uint64_t tmp = 0;
    if (!checked_add_u64(x, a - 1, tmp)) return false;
    out = tmp & ~(a - 1);
    return true;
}

[[nodiscard]] inline uint64_t align_up_checked(uint64_t x, uint64_t a) {
    uint64_t out = 0;
    if (!checked_align_up_u64(x, a, out)) {
        throw ProtocolError("Integer overflow in align_up");
    }
    return out;
}

[[nodiscard]] inline size_t align_up(size_t x, size_t a) {
    uint64_t out = 0;
    if (!checked_align_up_u64(static_cast<uint64_t>(x), static_cast<uint64_t>(a), out) ||
        out > std::numeric_limits<size_t>::max()) {
        throw ProtocolError("Integer overflow in align_up");
    }
    return static_cast<size_t>(out);
}

inline void put_u16_le(uint8_t* dst, uint16_t v) noexcept {
    dst[0] = static_cast<uint8_t>(v & 0xFFu);
    dst[1] = static_cast<uint8_t>((v >> 8) & 0xFFu);
}

inline void put_u32_le(uint8_t* dst, uint32_t v) noexcept {
    dst[0] = static_cast<uint8_t>(v & 0xFFu);
    dst[1] = static_cast<uint8_t>((v >> 8) & 0xFFu);
    dst[2] = static_cast<uint8_t>((v >> 16) & 0xFFu);
    dst[3] = static_cast<uint8_t>((v >> 24) & 0xFFu);
}

inline void put_i32_le(uint8_t* dst, int32_t v) noexcept {
    put_u32_le(dst, static_cast<uint32_t>(v));
}

inline void put_u64_le(uint8_t* dst, uint64_t v) noexcept {
    dst[0] = static_cast<uint8_t>(v & 0xFFu);
    dst[1] = static_cast<uint8_t>((v >> 8) & 0xFFu);
    dst[2] = static_cast<uint8_t>((v >> 16) & 0xFFu);
    dst[3] = static_cast<uint8_t>((v >> 24) & 0xFFu);
    dst[4] = static_cast<uint8_t>((v >> 32) & 0xFFu);
    dst[5] = static_cast<uint8_t>((v >> 40) & 0xFFu);
    dst[6] = static_cast<uint8_t>((v >> 48) & 0xFFu);
    dst[7] = static_cast<uint8_t>((v >> 56) & 0xFFu);
}

inline void put_i64_le(uint8_t* dst, int64_t v) noexcept {
    put_u64_le(dst, static_cast<uint64_t>(v));
}

inline void put_f64_le(uint8_t* dst, double v) noexcept {
    put_u64_le(dst, std::bit_cast<uint64_t>(v));
}

[[nodiscard]] inline uint16_t get_u16_le(const uint8_t* src) noexcept {
    return static_cast<uint16_t>(src[0]) | (static_cast<uint16_t>(src[1]) << 8);
}

[[nodiscard]] inline uint32_t get_u32_le(const uint8_t* src) noexcept {
    return static_cast<uint32_t>(src[0]) | (static_cast<uint32_t>(src[1]) << 8) |
           (static_cast<uint32_t>(src[2]) << 16) | (static_cast<uint32_t>(src[3]) << 24);
}

[[nodiscard]] inline int32_t get_i32_le(const uint8_t* src) noexcept {
    return static_cast<int32_t>(get_u32_le(src));
}

[[nodiscard]] inline uint64_t get_u64_le(const uint8_t* src) noexcept {
    return static_cast<uint64_t>(src[0]) | (static_cast<uint64_t>(src[1]) << 8) |
           (static_cast<uint64_t>(src[2]) << 16) | (static_cast<uint64_t>(src[3]) << 24) |
           (static_cast<uint64_t>(src[4]) << 32) | (static_cast<uint64_t>(src[5]) << 40) |
           (static_cast<uint64_t>(src[6]) << 48) | (static_cast<uint64_t>(src[7]) << 56);
}

[[nodiscard]] inline int64_t get_i64_le(const uint8_t* src) noexcept {
    return static_cast<int64_t>(get_u64_le(src));
}

[[nodiscard]] inline double get_f64_le(const uint8_t* src) noexcept {
    return std::bit_cast<double>(get_u64_le(src));
}

// ============================================================================
// Shared-Memory Atomic Accessors & Relaxed Snapshot Helpers (C++20 std::atomic_ref)
// ============================================================================

// SAFETY: Callers MUST ensure `base + offset` is aligned to `alignof(T)` (guaranteed when `base`
// is a page-aligned `mmap` pointer and `offset % alignof(T) == 0`) and lies within the live mapped
// range. `std::atomic_ref<uint32_t|int32_t|uint64_t>` is lock-free on all 64-bit targets.
inline std::atomic_ref<uint32_t> atomic_u32_at(uint8_t* base, size_t offset) noexcept {
    return std::atomic_ref<uint32_t>(*reinterpret_cast<uint32_t*>(base + offset));
}

inline std::atomic_ref<int32_t> atomic_i32_at(uint8_t* base, size_t offset) noexcept {
    return std::atomic_ref<int32_t>(*reinterpret_cast<int32_t*>(base + offset));
}

inline std::atomic_ref<uint64_t> atomic_u64_at(uint8_t* base, size_t offset) noexcept {
    return std::atomic_ref<uint64_t>(*reinterpret_cast<uint64_t*>(base + offset));
}

// Overflow- and underflow-safe ring capacity check: returns true iff `cur + needed` does not wrap
// `uint64_t` AND `cur + needed <= head + cap` (in exact integer arithmetic).
[[nodiscard]] inline bool ring_can_advance(uint64_t cur, uint64_t needed, uint64_t head,
                                           uint64_t cap, uint64_t& next_tail) noexcept {
    if (!checked_add_u64(cur, needed, next_tail)) return false;
    return next_tail <= head || (next_tail - head) <= cap;
}

// Atomically snapshots `len` bytes from `[off .. off + len)` of a live `MAP_SHARED` mapping into
// consumer-private memory `dst` using relaxed `std::atomic_ref<uint64_t>` + `std::atomic_ref<uint8_t>`
// loads (OTLP_MMAP_SPEC.md §2.2.7).
//
// SAFETY:
// 1. Bounds `[off .. off + len)` are checked against `map_len` with overflow-safe arithmetic.
// 2. Leading/trailing bytes use `std::atomic_ref<uint8_t>` (alignment 1); the bulk loop only uses
//    `std::atomic_ref<uint64_t>` once `(reinterpret_cast<uintptr_t>(base) + off + i) % 8 == 0`.
// 3. Using atomic loads avoids C++20 data-race UB and TOCTOU re-reads even if an adversarial
//    cross-process producer mutates `MAP_SHARED` concurrently.
// 4. `std::atomic_ref<T>::load()` only emits load instructions (never stores), so it is safe on
//    both `PROT_READ | PROT_WRITE` and `PROT_READ` mappings.
inline void copy_from_shm_relaxed(uint8_t* base, size_t map_len, size_t off, uint8_t* dst,
                                  size_t len) {
    uint64_t end = 0;
    if (!checked_add_u64(static_cast<uint64_t>(off), static_cast<uint64_t>(len), end) ||
        end > static_cast<uint64_t>(map_len)) {
        throw ProtocolError("Shared-memory snapshot copy out of bounds");
    }
    if (len == 0) return;

    const uintptr_t start_addr = reinterpret_cast<uintptr_t>(base) + off;
    size_t i = 0;
    while (i < len && ((start_addr + i) % 8u) != 0) {
        dst[i] = std::atomic_ref<uint8_t>(base[off + i]).load(std::memory_order_relaxed);
        ++i;
    }
    while (i + 8 <= len) {
        uint64_t word =
            std::atomic_ref<uint64_t>(*reinterpret_cast<uint64_t*>(base + off + i))
                .load(std::memory_order_relaxed);
        std::memcpy(dst + i, &word, 8);
        i += 8;
    }
    while (i < len) {
        dst[i] = std::atomic_ref<uint8_t>(base[off + i]).load(std::memory_order_relaxed);
        ++i;
    }
}

// Atomically zeros `[off .. off + len)` of a writable `MAP_SHARED` mapping using relaxed
// `std::atomic_ref<uint64_t>` + `std::atomic_ref<uint8_t>` stores.
//
// SAFETY: Bounds-checked against `map_len`; 8-byte alignment is verified before every
// `std::atomic_ref<uint64_t>` store. Eliminates C++20 data-race UB during MPSC L1-hot zeroing
// even under adversarial concurrent `MAP_SHARED` mutation.
inline void zero_shm_relaxed(uint8_t* base, size_t map_len, size_t off, size_t len) {
    uint64_t end = 0;
    if (!checked_add_u64(static_cast<uint64_t>(off), static_cast<uint64_t>(len), end) ||
        end > static_cast<uint64_t>(map_len)) {
        throw ProtocolError("Shared-memory zero range out of bounds");
    }
    if (len == 0) return;

    const uintptr_t start_addr = reinterpret_cast<uintptr_t>(base) + off;
    size_t i = 0;
    while (i < len && ((start_addr + i) % 8u) != 0) {
        std::atomic_ref<uint8_t>(base[off + i]).store(0, std::memory_order_relaxed);
        ++i;
    }
    while (i + 8 <= len) {
        std::atomic_ref<uint64_t>(*reinterpret_cast<uint64_t*>(base + off + i))
            .store(0, std::memory_order_relaxed);
        i += 8;
    }
    while (i < len) {
        std::atomic_ref<uint8_t>(base[off + i]).store(0, std::memory_order_relaxed);
        ++i;
    }
}

// ============================================================================
// Strict UTF-8 Validator (RFC 3629)
// ============================================================================

[[nodiscard]] inline bool is_valid_utf8(const uint8_t* data, size_t len) noexcept {
    size_t i = 0;
    while (i < len) {
        uint8_t c = data[i];
        if (c <= 0x7Fu) {
            i += 1;
        } else if (c >= 0xC2u && c <= 0xDFu) {
            if (i + 1 >= len) return false;
            if ((data[i + 1] & 0xC0u) != 0x80u) return false;
            i += 2;
        } else if (c == 0xE0u) {
            if (i + 2 >= len) return false;
            if (data[i + 1] < 0xA0u || data[i + 1] > 0xBFu || (data[i + 2] & 0xC0u) != 0x80u)
                return false;
            i += 3;
        } else if ((c >= 0xE1u && c <= 0xECu) || (c >= 0xEEu && c <= 0xEFu)) {
            if (i + 2 >= len) return false;
            if ((data[i + 1] & 0xC0u) != 0x80u || (data[i + 2] & 0xC0u) != 0x80u) return false;
            i += 3;
        } else if (c == 0xEDu) {
            if (i + 2 >= len) return false;
            if (data[i + 1] < 0x80u || data[i + 1] > 0x9Fu || (data[i + 2] & 0xC0u) != 0x80u)
                return false;
            i += 3;
        } else if (c == 0xF0u) {
            if (i + 3 >= len) return false;
            if (data[i + 1] < 0x90u || data[i + 1] > 0xBFu || (data[i + 2] & 0xC0u) != 0x80u ||
                (data[i + 3] & 0xC0u) != 0x80u)
                return false;
            i += 4;
        } else if (c >= 0xF1u && c <= 0xF3u) {
            if (i + 3 >= len) return false;
            if ((data[i + 1] & 0xC0u) != 0x80u || (data[i + 2] & 0xC0u) != 0x80u ||
                (data[i + 3] & 0xC0u) != 0x80u)
                return false;
            i += 4;
        } else if (c == 0xF4u) {
            if (i + 3 >= len) return false;
            if (data[i + 1] < 0x80u || data[i + 1] > 0x8Fu || (data[i + 2] & 0xC0u) != 0x80u ||
                (data[i + 3] & 0xC0u) != 0x80u)
                return false;
            i += 4;
        } else {
            return false;
        }
    }
    return true;
}

} // namespace otlp_mmap
