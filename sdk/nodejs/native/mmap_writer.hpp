#pragma once

#include "codecs.hpp"
#include "protocol.hpp"
#include "tlv.hpp"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstdlib>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <mutex>
#include <random>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <thread>
#include <time.h>
#include <unistd.h>
#include <unordered_map>
#include <vector>

#ifdef __linux__
#include <sys/syscall.h>
#if __has_include(<linux/futex.h>)
#include <linux/futex.h>
#endif
#ifndef FUTEX_WAIT
#define FUTEX_WAIT 0
#endif
#ifndef FUTEX_WAKE
#define FUTEX_WAKE 1
#endif
#endif

namespace otlp_mmap {

// ============================================================================
// Fast Nanosecond Wall Clock & Thread-Local xoshiro256** PRNG
// ============================================================================

inline uint64_t now_unix_nano() noexcept {
    struct timespec ts {};
    clock_gettime(CLOCK_REALTIME, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL + static_cast<uint64_t>(ts.tv_nsec);
}

inline uint64_t current_tid() noexcept {
#ifdef __linux__
    return static_cast<uint64_t>(syscall(SYS_gettid));
#else
    return static_cast<uint64_t>(pthread_self());
#endif
}

class FastPrng {
  public:
    FastPrng() {
        std::random_device rd;
        uint64_t seed = (static_cast<uint64_t>(rd()) << 32) ^ static_cast<uint64_t>(rd()) ^
                        now_unix_nano() ^ (static_cast<uint64_t>(getpid()) << 16) ^ current_tid();
        auto splitmix64 = [](uint64_t& x) -> uint64_t {
            uint64_t z = (x += 0x9E3779B97F4A7C15ULL);
            z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
            z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
            return z ^ (z >> 31);
        };
        for (int i = 0; i < 4; ++i) s_[i] = splitmix64(seed);
    }

    uint64_t next_u64() noexcept {
        uint64_t result = rotl(s_[1] * 5, 7) * 9;
        uint64_t t = s_[1] << 17;
        s_[2] ^= s_[0];
        s_[3] ^= s_[1];
        s_[1] ^= s_[2];
        s_[0] ^= s_[3];
        s_[2] ^= t;
        s_[3] = rotl(s_[3], 45);
        return result;
    }

    std::array<uint8_t, 16> next_trace_id() noexcept {
        uint64_t hi = next_u64();
        uint64_t lo = next_u64();
        if (hi == 0 && lo == 0) lo = 1;
        std::array<uint8_t, 16> out{};
        put_u64_le(out.data(), hi);
        put_u64_le(out.data() + 8, lo);
        return out;
    }

    std::array<uint8_t, 8> next_span_id() noexcept {
        uint64_t v = next_u64();
        if (v == 0) v = 1;
        std::array<uint8_t, 8> out{};
        put_u64_le(out.data(), v);
        return out;
    }

  private:
    static uint64_t rotl(uint64_t x, int k) noexcept { return (x << k) | (x >> (64 - k)); }
    uint64_t s_[4]{};
};

inline FastPrng& thread_prng() {
    thread_local FastPrng prng;
    return prng;
}

// Transparent string_view hashing for zero-alloc dictionary cache lookups
struct StringViewHash {
    using is_transparent = void;
    size_t operator()(std::string_view sv) const noexcept {
        return std::hash<std::string_view>{}(sv);
    }
    size_t operator()(const std::string& s) const noexcept {
        return std::hash<std::string_view>{}(s);
    }
};

struct StringViewEqual {
    using is_transparent = void;
    bool operator()(std::string_view a, std::string_view b) const noexcept { return a == b; }
};

// ============================================================================
// MMap Writer Configuration & Status
// ============================================================================

enum class WriteStatus : uint8_t {
    Ok = 0,
    Full = 1,
    MessageTooLarge = 2,
    Closed = 3,
};

enum class OverflowMode : uint8_t {
    Drop = 0,
    BlockTimeout = 1,
    Block = 2,
};

struct OverflowConfig {
    std::array<OverflowMode, NUM_LANES> lane_modes = {
        OverflowMode::Drop, OverflowMode::Drop, OverflowMode::Drop};
    uint64_t timeout_ms = 2;
    uint64_t dead_collector_ms = 5000;
    uint8_t shed_watermark_pct = 0;
    uint8_t shed_min_log_severity = 13; // WARN
    double shed_trace_sample_rate = 0.0;

    bool uses_blocking() const noexcept {
        for (auto m : lane_modes) {
            if (m == OverflowMode::BlockTimeout || m == OverflowMode::Block) return true;
        }
        return false;
    }

    static bool parse_policy(const char* raw, OverflowMode& mode, uint8_t& implied_shed) noexcept {
        if (!raw || !*raw) return false;
        std::string s(raw);
        std::transform(s.begin(), s.end(), s.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        while (!s.empty() && std::isspace(static_cast<unsigned char>(s.front()))) s.erase(s.begin());
        while (!s.empty() && std::isspace(static_cast<unsigned char>(s.back()))) s.pop_back();
        implied_shed = 0;
        if (s == "drop") {
            mode = OverflowMode::Drop;
            return true;
        }
        if (s == "block_timeout" || s == "block-timeout" || s == "timeout") {
            mode = OverflowMode::BlockTimeout;
            return true;
        }
        if (s == "block") {
            mode = OverflowMode::Block;
            return true;
        }
        if (s == "shed") {
            mode = OverflowMode::Drop;
            implied_shed = 75;
            return true;
        }
        return false;
    }

    static OverflowConfig from_env() noexcept {
        OverflowConfig cfg;
        OverflowMode m = OverflowMode::Drop;
        uint8_t shed = 0;
        if (parse_policy(std::getenv("OTLP_MMAP_OVERFLOW_POLICY"), m, shed)) {
            cfg.lane_modes = {m, m, m};
            if (shed > 0) cfg.shed_watermark_pct = shed;
        }
        const char* lane_vars[NUM_LANES] = {
            "OTLP_MMAP_METRICS_OVERFLOW_POLICY",
            "OTLP_MMAP_TRACES_OVERFLOW_POLICY",
            "OTLP_MMAP_LOGS_OVERFLOW_POLICY",
        };
        for (size_t i = 0; i < NUM_LANES; ++i) {
            if (parse_policy(std::getenv(lane_vars[i]), m, shed)) {
                cfg.lane_modes[i] = m;
                if (shed > 0 && cfg.shed_watermark_pct == 0) cfg.shed_watermark_pct = shed;
            }
        }
        if (const char* v = std::getenv("OTLP_MMAP_OVERFLOW_TIMEOUT_MS"); v && *v) {
            long long n = std::atoll(v);
            if (n < 1) n = 1;
            if (n > 60000) n = 60000;
            cfg.timeout_ms = static_cast<uint64_t>(n);
        }
        if (const char* v = std::getenv("OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS"); v && *v) {
            long long n = std::atoll(v);
            if (n <= 0) {
                cfg.dead_collector_ms = 0;
            } else {
                if (n < 100) n = 100;
                if (n > 300000) n = 300000;
                cfg.dead_collector_ms = static_cast<uint64_t>(n);
            }
        }
        if (const char* v = std::getenv("OTLP_MMAP_SHED_WATERMARK_PCT"); v && *v) {
            int n = std::atoi(v);
            if (n <= 0) {
                cfg.shed_watermark_pct = 0;
            } else {
                if (n < 50) n = 50;
                if (n > 95) n = 95;
                cfg.shed_watermark_pct = static_cast<uint8_t>(n);
            }
        }
        if (const char* v = std::getenv("OTLP_MMAP_SHED_MIN_LOG_SEVERITY"); v && *v) {
            int n = std::atoi(v);
            if (n < 1) n = 1;
            if (n > 24) n = 24;
            cfg.shed_min_log_severity = static_cast<uint8_t>(n);
        }
        if (const char* v = std::getenv("OTLP_MMAP_SHED_TRACE_SAMPLE_RATE"); v && *v) {
            double d = std::atof(v);
            if (d < 0.0) d = 0.0;
            if (d > 1.0) d = 1.0;
            cfg.shed_trace_sample_rate = d;
        }
        return cfg;
    }
};

struct LaneConfig {
    uint32_t num_spsc_shards = 1;
    uint64_t spsc_shard_capacity = 256ULL * 1024ULL;
    uint64_t mpsc_capacity = 1024ULL * 1024ULL;
    uint32_t max_frame_size = 4096;
    uint32_t default_codec = CodecId::COMPACT_BINARY;
};

struct WriterConfig {
    std::string path;
    bool attach = false;
    bool use_columnar_metrics = true;
    uint32_t feature_flags =
        FeatureFlags::HAS_FUTEX_WAKEUP | FeatureFlags::HAS_COLUMNAR_SOA |
        FeatureFlags::HAS_ATTR_SET_DICT | FeatureFlags::HAS_UDS_DOORBELL;
    uint64_t start_time_unix_nano = 0; // 0 => now_unix_nano()
    uint64_t file_generation = 0;      // 0 => random non-zero
    uint32_t producer_pid = 0;         // 0 => getpid()
    uint64_t initial_dict_capacity = 1024ULL * 1024ULL;
    uint64_t max_dict_bytes = DEFAULT_MAX_DICT_BYTES;
    uint32_t max_attr_set_cache = 16384;
    uint32_t max_string_cache = 16384;
    uint32_t dict_lock_timeout_ms = 2000;
    OverflowConfig overflow = OverflowConfig::from_env();

    // 0 = Metrics, 1 = Traces, 2 = Logs
    std::array<LaneConfig, NUM_LANES> lanes = {{
        // Metrics (Standard preset default tuned for Node.js single event loop + worker spill)
        {4, 256ULL * 1024ULL, 1024ULL * 1024ULL, 8192, CodecId::COLUMNAR_SOA},
        // Traces
        {4, 512ULL * 1024ULL, 2ULL * 1024ULL * 1024ULL, 4096, CodecId::COMPACT_BINARY},
        // Logs
        {4, 256ULL * 1024ULL, 1024ULL * 1024ULL, 4096, CodecId::COMPACT_BINARY},
    }};
};

struct WriterStats {
    uint64_t dropped_frames = 0;
    uint64_t dropped_bytes = 0;
    uint64_t backpressure_waits = 0;
    uint64_t shed_frames = 0;
    std::array<uint64_t, NUM_LANES> lane_dropped_frames{0, 0, 0};
    uint64_t dict_end = 0;
    uint64_t dict_entries = 0;
    uint64_t dict_capacity = 0;
    uint32_t producer_state = 0;
    uint32_t wake_epoch = 0;
    uint64_t file_generation = 0;
    uint64_t dict_offset = 0;
};

// ============================================================================
// MmapWriter — Full OTLP-MMAP v2 Producer
// ============================================================================

class MmapWriter {
  public:
    explicit MmapWriter(const WriterConfig& cfg) : cfg_(cfg) {
        if (cfg_.path.empty()) {
            throw ProtocolError("MmapWriter path must not be empty");
        }
        if (cfg_.overflow.uses_blocking() &&
            (cfg_.feature_flags & FeatureFlags::HAS_FUTEX_WAKEUP) != 0) {
            cfg_.feature_flags |= FeatureFlags::HAS_BACKPRESSURE_WAKEUP;
        }
        try {
            if (cfg_.attach) {
                open_attach();
            } else {
                open_create();
            }
            init_uds_doorbell();
            claim_spsc_shards();
            string_cache_.reserve(256);
            batch_rows_.reserve(MAX_SOA_ROWS);
            soa_scratch_.reserve(MAX_SOA_FRAME_SIZE);
        } catch (...) {
            unmap_and_close();
            throw;
        }
    }

    ~MmapWriter() {
        try {
            if (!closed_.load(std::memory_order_acquire)) {
                shutdown();
            }
        } catch (...) {
        }
        unmap_and_close();
    }

    MmapWriter(const MmapWriter&) = delete;
    MmapWriter& operator=(const MmapWriter&) = delete;

    // ------------------------------------------------------------------------
    // Dictionary v2 Operations
    // ------------------------------------------------------------------------

    uint32_t intern_string(std::string_view s) {
        if (closed_.load(std::memory_order_acquire)) {
            throw ProtocolError("MmapWriter is closed");
        }
        if (s.empty()) return 0;
        {
            std::lock_guard<std::mutex> lk(cache_mu_);
            auto it = string_cache_.find(s);
            if (it != string_cache_.end()) return it->second;
        }
        auto entry = encode_dict_string(s);
        uint32_t ref = append_dict_raw(entry);
        {
            std::lock_guard<std::mutex> lk(cache_mu_);
            if (string_cache_.size() < cfg_.max_string_cache) {
                string_cache_.emplace(std::string(s), ref);
            }
        }
        return ref;
    }

    uint32_t intern_resource(const ResourceEntry& r) {
        if (closed_.load(std::memory_order_acquire)) {
            throw ProtocolError("MmapWriter is closed");
        }
        auto entry = encode_dict_resource(r);
        return append_dict_raw(entry);
    }

    uint32_t intern_scope(const ScopeEntry& s) {
        if (closed_.load(std::memory_order_acquire)) {
            throw ProtocolError("MmapWriter is closed");
        }
        auto entry = encode_dict_scope(s);
        return append_dict_raw(entry);
    }

    uint32_t intern_metric_ref(const MetricRefEntry& m) {
        if (closed_.load(std::memory_order_acquire)) {
            throw ProtocolError("MmapWriter is closed");
        }
        auto entry = encode_dict_metric_ref(m);
        return append_dict_raw(entry);
    }

    uint32_t intern_attribute_set(const AttributeSetEntry& aset) {
        if (closed_.load(std::memory_order_acquire)) {
            throw ProtocolError("MmapWriter is closed");
        }
        if (aset.attributes.empty()) return 0;
        auto entry = encode_dict_attr_set(aset);
        std::string key(reinterpret_cast<const char*>(entry.data()), entry.size());
        {
            std::lock_guard<std::mutex> lk(cache_mu_);
            auto it = attr_set_cache_.find(key);
            if (it != attr_set_cache_.end()) return it->second;
            if (attr_set_cache_.size() >= cfg_.max_attr_set_cache) {
                return 0; // Cache cap reached; caller falls back to inline attrs
            }
        }
        uint32_t ref = append_dict_raw(entry);
        {
            std::lock_guard<std::mutex> lk(cache_mu_);
            if (attr_set_cache_.size() < cfg_.max_attr_set_cache) {
                attr_set_cache_.emplace(std::move(key), ref);
            }
        }
        return ref;
    }

    // ------------------------------------------------------------------------
    // Signal Write Methods
    // ------------------------------------------------------------------------

    WriteStatus write_measurement(const MeasurementData& m) {
        if (closed_.load(std::memory_order_acquire)) return WriteStatus::Closed;
        auto payload = encode_measurement_payload(m);
        return write_frame(0, CodecId::COMPACT_BINARY, SignalKind::METRICS, payload.data(),
                           payload.size());
    }

    WriteStatus write_soa_metrics(const std::vector<SoaMetricRow>& rows) {
        if (closed_.load(std::memory_order_acquire)) return WriteStatus::Closed;
        uint32_t max_sz = std::min(lanes_[0].max_frame_size, MAX_SOA_FRAME_SIZE);
        std::vector<uint8_t> payload;
        try {
            payload = encode_soa_metrics_payload(rows, max_sz);
        } catch (const ProtocolError&) {
            record_drop(0, max_sz + 1);
            return WriteStatus::MessageTooLarge;
        }
        return write_frame(0, CodecId::COLUMNAR_SOA, SignalKind::METRICS, payload.data(),
                           payload.size(), /*force_wake=*/true);
    }

    WriteStatus record_metric_batched(SoaMetricRow row) {
        if (closed_.load(std::memory_order_acquire)) return WriteStatus::Closed;
        if (!cfg_.use_columnar_metrics ||
            (feature_flags_ & FeatureFlags::HAS_COLUMNAR_SOA) == 0) {
            return write_single_row_codec01(row);
        }

        std::lock_guard<std::mutex> lk(batch_mu_);
        if (closed_.load(std::memory_order_acquire)) return WriteStatus::Closed;
        uint32_t max_sz = std::min(lanes_[0].max_frame_size, MAX_SOA_FRAME_SIZE);
        uint32_t pre_flush_limit = (max_sz > 64) ? (max_sz - 64) : 0;
        uint32_t post_flush_limit = (max_sz > 128) ? (max_sz - 128) : 0;
        size_t row_attrs = row.attributes.size();
        size_t row_est = estimate_soa_row_bytes(row);

        // Flush existing batch if adding this row would overflow row/attr/size bounds
        if (!batch_rows_.empty() &&
            (batch_rows_.size() >= MAX_SOA_ROWS ||
             batch_attrs_ + row_attrs > MAX_SOA_ATTRS ||
             batch_est_bytes_ + row_est > pre_flush_limit)) {
            flush_metrics_locked();
        }

        // Verify single row fits within strict security boundary
        if (row_attrs > MAX_SOA_ATTRS) {
            record_drop(0, max_sz + 1);
            return WriteStatus::MessageTooLarge;
        }
        if (FRAME_HEADER_SIZE + 32 + row_est > max_sz) {
            // Exact check via encoding single-row SoA payload, then Codec 0x01 fallback
            std::vector<SoaMetricRow> single;
            single.push_back(std::move(row));
            try {
                auto payload = encode_soa_metrics_payload(single, max_sz);
                return write_frame(0, CodecId::COLUMNAR_SOA, SignalKind::METRICS, payload.data(),
                                   payload.size(), /*force_wake=*/true);
            } catch (const ProtocolError&) {
                return write_single_row_codec01(single[0]);
            }
        }

        batch_rows_.push_back(std::move(row));
        batch_attrs_ += row_attrs;
        batch_est_bytes_ += row_est;

        if (batch_rows_.size() >= MAX_SOA_ROWS || batch_est_bytes_ >= post_flush_limit) {
            return flush_metrics_locked();
        }
        return WriteStatus::Ok;
    }

    WriteStatus record_metric_fast(uint32_t metric_ref, bool is_double, int64_t int_val,
                                   double double_val, uint64_t time_unix_nano,
                                   uint32_t attr_set_ref,
                                   const uint8_t* exemplar_id24 = nullptr,
                                   uint32_t exemplar_flags = 0) {
        if (closed_.load(std::memory_order_acquire)) return WriteStatus::Closed;
        if (!cfg_.use_columnar_metrics ||
            (feature_flags_ & FeatureFlags::HAS_COLUMNAR_SOA) == 0) {
            MeasurementData m;
            m.metric_ref = metric_ref;
            m.time_unix_nano = time_unix_nano;
            m.is_double = is_double;
            m.int_value = int_val;
            m.double_value = double_val;
            if (attr_set_ref != 0) m.attr_set_ref = attr_set_ref;
            if (exemplar_id24 != nullptr) {
                SpanContext sc;
                std::memcpy(sc.trace_id.data(), exemplar_id24, 16);
                std::memcpy(sc.span_id.data(), exemplar_id24 + 16, 8);
                sc.flags = exemplar_flags;
                m.span_context = sc;
            }
            return write_measurement(m);
        }

        std::lock_guard<std::mutex> lk(batch_mu_);
        if (closed_.load(std::memory_order_acquire)) return WriteStatus::Closed;
        uint32_t max_sz = std::min(lanes_[0].max_frame_size, MAX_SOA_FRAME_SIZE);
        uint32_t pre_flush_limit = (max_sz > 64) ? (max_sz - 64) : 0;
        uint32_t post_flush_limit = (max_sz > 128) ? (max_sz - 128) : 0;
        size_t row_est = exemplar_id24 ? (25 + 32) : 25;

        if (!batch_rows_.empty() &&
            (batch_rows_.size() >= MAX_SOA_ROWS ||
             batch_est_bytes_ + row_est > pre_flush_limit)) {
            flush_metrics_locked();
        }

        auto& row = batch_rows_.emplace_back();
        row.metric_ref = metric_ref;
        row.time_unix_nano = time_unix_nano;
        row.is_double = is_double;
        row.int_value = int_val;
        row.double_value = double_val;
        row.attr_set_ref = attr_set_ref;
        if (exemplar_id24 != nullptr) {
            SpanContext sc;
            std::memcpy(sc.trace_id.data(), exemplar_id24, 16);
            std::memcpy(sc.span_id.data(), exemplar_id24 + 16, 8);
            sc.flags = exemplar_flags;
            row.exemplar = sc;
        }
        batch_est_bytes_ += row_est;

        if (batch_rows_.size() >= MAX_SOA_ROWS || batch_est_bytes_ >= post_flush_limit) {
            return flush_metrics_locked();
        }
        return WriteStatus::Ok;
    }

    WriteStatus flush_metrics() {
        if (closed_.load(std::memory_order_acquire)) return WriteStatus::Closed;
        std::lock_guard<std::mutex> lk(batch_mu_);
        if (closed_.load(std::memory_order_acquire)) return WriteStatus::Closed;
        return flush_metrics_locked();
    }

    WriteStatus write_span_event(const SpanEventData& ev) {
        if (closed_.load(std::memory_order_acquire)) return WriteStatus::Closed;
        auto payload = encode_span_event_payload(ev);
        return write_frame(1, CodecId::COMPACT_BINARY, SignalKind::TRACES, payload.data(),
                           payload.size());
    }

    WriteStatus write_log_event(const LogEventData& log) {
        if (closed_.load(std::memory_order_acquire)) return WriteStatus::Closed;
        // ADR-010: Adaptive watermark shedding for low-severity logs before encoding.
        if (cfg_.overflow.shed_watermark_pct > 0 &&
            log.severity_number < cfg_.overflow.shed_min_log_severity) {
            std::shared_lock<std::shared_mutex> rlk(map_mu_);
            if (is_above_shed_watermark_locked(2)) {
                record_shed_locked(2, 0);
                return WriteStatus::Full;
            }
        }
        auto payload = encode_log_event_payload(log);
        return write_frame(2, CodecId::COMPACT_BINARY, SignalKind::LOGS, payload.data(),
                           payload.size());
    }

    // Raw frame writer (useful for security boundary tests and direct frame injection)
    WriteStatus write_raw_payload(size_t lane_idx, uint8_t codec_id, uint8_t signal_kind,
                                  const uint8_t* payload, size_t payload_len) {
        if (closed_.load(std::memory_order_acquire)) return WriteStatus::Closed;
        if (lane_idx >= NUM_LANES) throw ProtocolError("Invalid lane index");
        return write_frame(lane_idx, codec_id, signal_kind, payload, payload_len);
    }

    // Public drop counter increment for SDK-layer caught errors (N-07)
    void record_drop(size_t lane_idx, size_t payload_bytes) noexcept {
        if (lane_idx >= NUM_LANES) return;
        std::shared_lock<std::shared_mutex> rlk(map_mu_);
        record_drop_locked(lane_idx, payload_bytes);
    }

    // ------------------------------------------------------------------------
    // Lifecycle & Stats
    // ------------------------------------------------------------------------

    void update_heartbeat(uint64_t ts_ns = 0) noexcept {
        if (closed_.load(std::memory_order_acquire)) return;
        std::shared_lock<std::shared_mutex> rlk(map_mu_);
        if (!base_) return;
        uint64_t t = (ts_ns == 0) ? now_unix_nano() : ts_ns;
        atomic_u64_at(base_, 64).store(t, std::memory_order_relaxed);
    }

    void drain() {
        if (closed_.load(std::memory_order_acquire)) return;
        flush_metrics();
        std::shared_lock<std::shared_mutex> rlk(map_mu_);
        if (!base_ || closed_.load(std::memory_order_acquire)) return;
        if (!cfg_.attach) {
            atomic_u32_at(base_, 72).store(ProducerState::DRAINING, std::memory_order_release);
        }
        notify_collector_locked();
    }

    void shutdown() {
        std::lock_guard<std::mutex> slk(shutdown_mu_);
        if (closed_.load(std::memory_order_acquire)) return;
        {
            std::lock_guard<std::mutex> lk(batch_mu_);
            flush_metrics_locked();
        }
        closed_.store(true, std::memory_order_release);
        std::unique_lock<std::mutex> dlk(dict_append_mu_);
        std::unique_lock<std::shared_mutex> wlk(map_mu_);
        if (base_) {
            if (!cfg_.attach) {
                atomic_u32_at(base_, 72).store(ProducerState::DRAINING,
                                               std::memory_order_release);
            }
            release_spsc_shards_locked();
            if (!cfg_.attach) {
                atomic_u32_at(base_, 72).store(ProducerState::CLOSED,
                                               std::memory_order_release);
            }
            notify_collector_locked();
            final_stats_ = read_stats_locked();
            ::munmap(base_, mapped_len_);
            base_ = nullptr;
            mapped_len_ = 0;
        }
        if (fd_ >= 0) {
            ::close(fd_);
            fd_ = -1;
        }
        if (uds_fd_ >= 0) {
            ::close(uds_fd_);
            uds_fd_ = -1;
        }
    }

    WriterStats get_stats() const {
        std::shared_lock<std::shared_mutex> rlk(map_mu_);
        if (!base_) return final_stats_;
        return read_stats_locked();
    }

    uint64_t start_time_unix_nano() const noexcept { return start_time_ns_; }
    const std::string& path() const noexcept { return cfg_.path; }

  private:
    struct LaneRuntime {
        uint32_t signal_kind = 0;
        uint32_t num_spsc_shards = 0;
        uint64_t spsc_base_offset = 0;
        uint64_t spsc_shard_capacity = 0;
        uint64_t spsc_shard_stride = 0;
        uint64_t mpsc_offset = 0;
        uint64_t mpsc_capacity = 0;
        uint32_t max_frame_size = 0;
        uint32_t default_codec = 0;

        // Per-writer SPSC lease state (-1 if none claimed)
        int32_t leased_shard = -1;
        uint64_t spsc_local_tail = 0;
        uint64_t spsc_cached_head = 0;

        // Cached MPSC head for overflow-safe capacity checks
        uint64_t mpsc_cached_head = 0;
    };

    WriterStats read_stats_locked() const noexcept {
        WriterStats st;
        if (!base_) return st;
        st.dropped_frames = atomic_u64_at(base_, 88).load(std::memory_order_relaxed);
        st.dropped_bytes = atomic_u64_at(base_, 96).load(std::memory_order_relaxed);
        st.backpressure_waits = atomic_u64_at(base_, 104).load(std::memory_order_relaxed);
        st.shed_frames = atomic_u64_at(base_, 112).load(std::memory_order_relaxed);
        for (size_t i = 0; i < NUM_LANES; ++i) {
            size_t ld_off = LANE_DIR_OFFSET + i * LANE_DESC_SIZE;
            st.lane_dropped_frames[i] =
                atomic_u64_at(base_, ld_off + 56).load(std::memory_order_relaxed);
        }
        st.dict_end = atomic_u64_at(base_, dict_offset_ + 0).load(std::memory_order_acquire);
        st.dict_entries = atomic_u64_at(base_, dict_offset_ + 8).load(std::memory_order_relaxed);
        st.dict_capacity =
            atomic_u64_at(base_, dict_offset_ + 16).load(std::memory_order_acquire);
        st.producer_state = atomic_u32_at(base_, 72).load(std::memory_order_acquire);
        st.wake_epoch = atomic_u32_at(base_, 132).load(std::memory_order_relaxed);
        st.file_generation = get_u64_le(base_ + 48);
        st.dict_offset = dict_offset_;
        return st;
    }

    void open_create() {
        if ((cfg_.feature_flags & ~FeatureFlags::KNOWN_MASK) != 0) {
            throw ProtocolError("Unknown feature_flags");
        }
        feature_flags_ = cfg_.feature_flags;
        start_time_ns_ =
            (cfg_.start_time_unix_nano != 0) ? cfg_.start_time_unix_nano : now_unix_nano();
        uint64_t generation = cfg_.file_generation;
        if (generation == 0) {
            generation = thread_prng().next_u64();
            if (generation == 0) generation = 1;
        }
        uint32_t pid =
            (cfg_.producer_pid != 0) ? cfg_.producer_pid : static_cast<uint32_t>(::getpid());
        max_dict_bytes_ =
            (cfg_.max_dict_bytes != 0) ? cfg_.max_dict_bytes : DEFAULT_MAX_DICT_BYTES;
        if (max_dict_bytes_ < 4096ULL) {
            throw ProtocolError("max_dict_bytes must be >= 4096");
        }

        // Refuse to overwrite a symlink target path
        struct stat target_lst {};
        if (::lstat(cfg_.path.c_str(), &target_lst) == 0 && S_ISLNK(target_lst.st_mode)) {
            throw ProtocolError("Refusing to create mmap file over symlink: " + cfg_.path);
        }

        // Compute contiguous 64-byte aligned layout starting at offset 448 (checked arithmetic)
        bool has_staged = (feature_flags_ & FeatureFlags::HAS_MMAP_STAGED_SOA) != 0;
        uint64_t cursor = FIRST_LANE_OFFSET;
        std::array<LaneDescriptorData, NUM_LANES> descs{};

        for (size_t i = 0; i < NUM_LANES; ++i) {
            const auto& lc = cfg_.lanes[i];
            auto& d = descs[i];
            d.signal_kind = static_cast<uint32_t>(i + 1);
            d.num_spsc_shards = lc.num_spsc_shards;
            d.mpsc_capacity = lc.mpsc_capacity;
            d.max_frame_size = lc.max_frame_size;
            d.default_codec = lc.default_codec;

            if (lc.num_spsc_shards > 0) {
                cursor = align_up_checked(cursor, 64);
                d.spsc_base_offset = cursor;
                d.spsc_shard_capacity = lc.spsc_shard_capacity;
                uint64_t raw_stride = 0;
                if (!checked_add_u64(SPSC_HEADER_SIZE, lc.spsc_shard_capacity, raw_stride) ||
                    (has_staged &&
                     !checked_add_u64(raw_stride, SPSC_STAGING_SLAB_SIZE, raw_stride))) {
                    throw ProtocolError("SPSC shard stride overflow");
                }
                uint64_t stride = align_up_checked(raw_stride, 64);
                uint64_t total_spsc = 0;
                if (!checked_mul_u64(static_cast<uint64_t>(lc.num_spsc_shards), stride,
                                     total_spsc) ||
                    !checked_add_u64(cursor, total_spsc, cursor)) {
                    throw ProtocolError("SPSC shard layout offset overflow");
                }
                lanes_[i].spsc_shard_stride = stride;
            } else {
                d.spsc_base_offset = 0;
                d.spsc_shard_capacity = 0;
                lanes_[i].spsc_shard_stride = 0;
            }

            cursor = align_up_checked(cursor, 64);
            d.mpsc_offset = cursor;
            uint64_t mpsc_size = 0;
            if (!checked_add_u64(MPSC_HEADER_SIZE, lc.mpsc_capacity, mpsc_size) ||
                !checked_add_u64(cursor, mpsc_size, cursor)) {
                throw ProtocolError("MPSC layout offset overflow");
            }
            cursor = align_up_checked(cursor, 64);

            validate_lane_descriptor(d);

            lanes_[i].signal_kind = d.signal_kind;
            lanes_[i].num_spsc_shards = d.num_spsc_shards;
            lanes_[i].spsc_base_offset = d.spsc_base_offset;
            lanes_[i].spsc_shard_capacity = d.spsc_shard_capacity;
            lanes_[i].mpsc_offset = d.mpsc_offset;
            lanes_[i].mpsc_capacity = d.mpsc_capacity;
            lanes_[i].max_frame_size = d.max_frame_size;
            lanes_[i].default_codec = d.default_codec;
        }

        dict_offset_ = align_up_checked(cursor, 64);
        uint64_t aligned_init_req = align_up_checked(cfg_.initial_dict_capacity, 64);
        uint64_t init_dict_cap = std::max<uint64_t>(aligned_init_req, 4096ULL);
        if (init_dict_cap > max_dict_bytes_) {
            uint64_t aligned_max = 0;
            if (!checked_align_up_u64(max_dict_bytes_, 64, aligned_max) ||
                aligned_max > max_dict_bytes_) {
                init_dict_cap = max_dict_bytes_ & ~63ULL;
            } else {
                init_dict_cap = aligned_max;
            }
        }
        if (init_dict_cap < 4096ULL) {
            throw ProtocolError("Initial dictionary capacity must be >= 4096");
        }
        uint64_t total_len = 0;
        if (!checked_add_u64(dict_offset_, init_dict_cap, total_len) ||
            total_len > static_cast<uint64_t>(std::numeric_limits<off_t>::max()) ||
            total_len > std::numeric_limits<size_t>::max()) {
            throw ProtocolError("Total mmap file size overflow");
        }
        mapped_len_ = static_cast<size_t>(total_len);

        // Create unique temp file in parent directory with O_EXCL | O_NOFOLLOW | O_CLOEXEC (0660)
        // and atomically rename() after initialization (prevents symlink clobber & collector SIGBUS).
        std::string parent_dir;
        std::string base_name;
        size_t slash = cfg_.path.find_last_of('/');
        if (slash != std::string::npos) {
            parent_dir = cfg_.path.substr(0, slash + 1);
            base_name = cfg_.path.substr(slash + 1);
        } else {
            parent_dir = "./";
            base_name = cfg_.path;
        }
        if (base_name.empty()) {
            throw ProtocolError("MmapWriter path must refer to a file, not a directory");
        }

        std::string tmp_path;
        for (int attempt = 0; attempt < 32; ++attempt) {
            uint64_t rnd = thread_prng().next_u64();
            tmp_path = parent_dir + "." + base_name + ".tmp." + std::to_string(::getpid()) + "." +
                       std::to_string(rnd);
            fd_ = ::open(tmp_path.c_str(), O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC,
                         0660);
            if (fd_ >= 0) break;
            if (errno != EEXIST) {
                throw ProtocolError("Failed to create temp mmap file '" + tmp_path +
                                    "': " + std::strerror(errno));
            }
        }
        if (fd_ < 0) {
            throw ProtocolError("Failed to allocate unique temp mmap file in '" + parent_dir + "'");
        }
        // Explicitly apply 0660 regardless of process umask (e.g. default 0022) so a
        // separate-UID node collector in the shared group retains RW access to ring cursors.
        if (::fchmod(fd_, 0660) != 0) {
            int err = errno;
            ::close(fd_);
            fd_ = -1;
            ::unlink(tmp_path.c_str());
            throw ProtocolError("Failed to fchmod(0660) temp mmap file '" + tmp_path +
                                "': " + std::strerror(err));
        }

        struct TmpGuard {
            std::string path;
            bool committed = false;
            ~TmpGuard() {
                if (!committed && !path.empty()) {
                    ::unlink(path.c_str());
                }
            }
        } tmp_guard{tmp_path, false};

        if (::ftruncate(fd_, static_cast<off_t>(mapped_len_)) != 0) {
            int err = errno;
            throw ProtocolError("ftruncate failed: " + std::string(std::strerror(err)));
        }

        void* ptr = ::mmap(nullptr, mapped_len_, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
        if (ptr == MAP_FAILED) {
            int err = errno;
            throw ProtocolError("mmap failed: " + std::string(std::strerror(err)));
        }
        base_ = static_cast<uint8_t*>(ptr);

        // Step 2 of Init Handshake: producer_state is 0 (INIT) while writing immutable fields
        FileHeaderData hdr;
        hdr.version = PROTOCOL_VERSION;
        hdr.feature_flags = feature_flags_;
        hdr.start_time_unix_nano = start_time_ns_;
        hdr.lane_dir_offset = LANE_DIR_OFFSET;
        hdr.dict_offset = dict_offset_;
        hdr.max_dict_bytes = max_dict_bytes_;
        hdr.file_generation = generation;
        hdr.producer_pid = pid;
        hdr.producer_heartbeat_ns = start_time_ns_;
        hdr.producer_state = ProducerState::INIT;
        auto hdr_bytes = encode_file_header(hdr);
        std::memcpy(base_, hdr_bytes.data(), FILE_HEADER_SIZE);

        // Write 3 LaneDescriptors + MPSC Shard CL0 config headers
        for (size_t i = 0; i < NUM_LANES; ++i) {
            auto ld_bytes = encode_lane_descriptor(descs[i]);
            std::memcpy(base_ + LANE_DIR_OFFSET + i * LANE_DESC_SIZE, ld_bytes.data(),
                        LANE_DESC_SIZE);

            uint8_t* mpsc_hdr = base_ + descs[i].mpsc_offset;
            put_u64_le(mpsc_hdr + 0, descs[i].mpsc_capacity);
            put_u32_le(mpsc_hdr + 8, descs[i].max_frame_size);
            put_u32_le(mpsc_hdr + 12, DEFAULT_TOMBSTONE_TIMEOUT_MS);
        }

        // Write Dictionary v2 Header
        uint8_t* dict_hdr = base_ + dict_offset_;
        atomic_u64_at(dict_hdr, 0).store(DICT_HEADER_SIZE, std::memory_order_relaxed); // end = 64
        atomic_u64_at(dict_hdr, 8).store(0, std::memory_order_relaxed);                // num_entries
        atomic_u64_at(dict_hdr, 16).store(init_dict_cap, std::memory_order_relaxed);   // capacity
        atomic_u32_at(dict_hdr, 24).store(0, std::memory_order_relaxed);               // write_lock

        // Step 3: Publish ACTIVE with Release ordering before exposing via atomic rename()
        atomic_u32_at(base_, 72).store(ProducerState::ACTIVE, std::memory_order_release);

        if (::rename(tmp_path.c_str(), cfg_.path.c_str()) != 0) {
            int err = errno;
            throw ProtocolError("Atomic rename of mmap file failed: " +
                                std::string(std::strerror(err)));
        }
        tmp_guard.committed = true;
    }

    void open_attach() {
        fd_ = ::open(cfg_.path.c_str(), O_RDWR | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
        if (fd_ < 0) {
            throw ProtocolError("Failed to attach to mmap file '" + cfg_.path +
                                "': " + std::strerror(errno));
        }
        struct stat st {};
        if (::fstat(fd_, &st) != 0) {
            throw ProtocolError("fstat failed during attach: " + std::string(std::strerror(errno)));
        }
        if (!S_ISREG(st.st_mode)) {
            throw ProtocolError("Attached mmap path is not a regular file");
        }
        if (st.st_size < static_cast<off_t>(FIRST_LANE_OFFSET) ||
            static_cast<uint64_t>(st.st_size) > std::numeric_limits<size_t>::max()) {
            throw ProtocolError("Attached mmap file size invalid or too small");
        }
        if (static_cast<uint64_t>(st.st_size) > MAX_FILE_SIZE) {
            throw ProtocolError("Attached mmap file exceeds MAX_FILE_SIZE (256 MiB)");
        }
        mapped_len_ = static_cast<size_t>(st.st_size);
        void* ptr = ::mmap(nullptr, mapped_len_, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
        if (ptr == MAP_FAILED) {
            throw ProtocolError("mmap failed during attach");
        }
        base_ = static_cast<uint8_t*>(ptr);

        // Wait for INIT -> ACTIVE transition (bounded) with Acquire ordering BEFORE snapshotting
        // header & lane directory bytes (OTLP_MMAP_SPEC.md §3.1 step 4).
        for (int attempt = 0; attempt < 200; ++attempt) {
            uint32_t state = atomic_u32_at(base_, 72).load(std::memory_order_acquire);
            if (state >= ProducerState::ACTIVE) {
                uint8_t magic_snap[8]{};
                copy_from_shm_relaxed(base_, mapped_len_, 0, magic_snap, 8);
                if (std::memcmp(magic_snap, MAGIC, 8) == 0) {
                    break;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }

        // Snapshot [0 .. FIRST_LANE_OFFSET) atomically into private stack memory to prevent TOCTOU.
        std::array<uint8_t, FIRST_LANE_OFFSET> hdr_snap{};
        copy_from_shm_relaxed(base_, mapped_len_, 0, hdr_snap.data(), hdr_snap.size());

        auto hdr = decode_file_header(hdr_snap.data(), hdr_snap.size());
        if (hdr.producer_state == ProducerState::INIT) {
            throw ProtocolError("Attached file remained in INIT state");
        }
        feature_flags_ = hdr.feature_flags;
        start_time_ns_ = hdr.start_time_unix_nano;
        dict_offset_ = hdr.dict_offset;
        max_dict_bytes_ =
            (hdr.max_dict_bytes != 0) ? hdr.max_dict_bytes : DEFAULT_MAX_DICT_BYTES;
        bool has_staged = (feature_flags_ & FeatureFlags::HAS_MMAP_STAGED_SOA) != 0;

        std::array<LaneDescriptorData, NUM_LANES> descs{};
        for (size_t i = 0; i < NUM_LANES; ++i) {
            descs[i] = decode_lane_descriptor(
                hdr_snap.data() + LANE_DIR_OFFSET + i * LANE_DESC_SIZE, LANE_DESC_SIZE);
        }

        // Validate overflow-safe region bounds, hard ceilings, and non-overlap before any dereference.
        validate_file_layout(hdr, descs, static_cast<uint64_t>(mapped_len_));

        for (size_t i = 0; i < NUM_LANES; ++i) {
            const auto& d = descs[i];
            lanes_[i].signal_kind = d.signal_kind;
            lanes_[i].num_spsc_shards = d.num_spsc_shards;
            lanes_[i].spsc_base_offset = d.spsc_base_offset;
            lanes_[i].spsc_shard_capacity = d.spsc_shard_capacity;
            if (d.num_spsc_shards > 0) {
                uint64_t raw_stride = 0;
                if (!checked_add_u64(SPSC_HEADER_SIZE, d.spsc_shard_capacity, raw_stride) ||
                    (has_staged &&
                     !checked_add_u64(raw_stride, SPSC_STAGING_SLAB_SIZE, raw_stride))) {
                    throw ProtocolError("SPSC shard stride overflow during attach");
                }
                lanes_[i].spsc_shard_stride = align_up_checked(raw_stride, 64);

                // Validate 8-byte alignment of every SPSC shard's head and tail cursors on attach
                // so wraparound padding can never write 4 bytes OOB when remaining < 8.
                for (uint32_t s = 0; s < d.num_spsc_shards; ++s) {
                    size_t sh_off = static_cast<size_t>(
                        d.spsc_base_offset +
                        static_cast<uint64_t>(s) * lanes_[i].spsc_shard_stride);
                    uint64_t sh_head =
                        atomic_u64_at(base_, sh_off + 0).load(std::memory_order_acquire);
                    uint64_t sh_tail =
                        atomic_u64_at(base_, sh_off + 64).load(std::memory_order_acquire);
                    if ((sh_head % 8) != 0 || (sh_tail % 8) != 0) {
                        throw ProtocolError("Unaligned SPSC head or tail cursor on attach");
                    }
                }
            } else {
                lanes_[i].spsc_shard_stride = 0;
            }
            lanes_[i].mpsc_offset = d.mpsc_offset;
            lanes_[i].mpsc_capacity = d.mpsc_capacity;
            lanes_[i].max_frame_size = d.max_frame_size;
            lanes_[i].default_codec = d.default_codec;

            // Validate 8-byte alignment of MPSC head and tail cursors on attach so wraparound
            // padding can never write OOB and `atomic_i32_at(data, off)` is strictly aligned.
            uint64_t mpsc_head =
                atomic_u64_at(base_, d.mpsc_offset + 64).load(std::memory_order_acquire);
            uint64_t mpsc_tail =
                atomic_u64_at(base_, d.mpsc_offset + 128).load(std::memory_order_acquire);
            if ((mpsc_head % 8) != 0 || (mpsc_tail % 8) != 0) {
                throw ProtocolError("Unaligned MPSC head or tail cursor on attach");
            }
            lanes_[i].mpsc_cached_head = mpsc_head;
        }
    }

    void init_uds_doorbell() {
        if ((feature_flags_ & FeatureFlags::HAS_UDS_DOORBELL) == 0) return;
        std::string sock_path = cfg_.path + ".sock";
        if (sock_path.size() >= sizeof(uds_addr_.sun_path)) return;
        uds_fd_ = ::socket(AF_UNIX, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (uds_fd_ < 0) return;
        std::memset(&uds_addr_, 0, sizeof(uds_addr_));
        uds_addr_.sun_family = AF_UNIX;
        std::memcpy(uds_addr_.sun_path, sock_path.data(), sock_path.size());
        uds_addr_len_ =
            static_cast<socklen_t>(offsetof(struct sockaddr_un, sun_path) + sock_path.size() + 1);
    }

    void claim_spsc_shards() {
        uint64_t tid = current_tid();
        for (size_t l = 0; l < NUM_LANES; ++l) {
            auto& lane = lanes_[l];
            if (lane.num_spsc_shards == 0) continue;
            size_t ld_off = LANE_DIR_OFFSET + l * LANE_DESC_SIZE;
            auto mask_ref = atomic_u64_at(base_, ld_off + 48);
            uint64_t cur = mask_ref.load(std::memory_order_relaxed);
            for (;;) {
                int32_t candidate = -1;
                for (uint32_t s = 0; s < lane.num_spsc_shards; ++s) {
                    if ((cur & (1ULL << s)) == 0) {
                        candidate = static_cast<int32_t>(s);
                        break;
                    }
                }
                if (candidate < 0) break; // All SPSC shards claimed; use MPSC overflow
                uint64_t desired = cur | (1ULL << candidate);
                if (mask_ref.compare_exchange_weak(cur, desired, std::memory_order_acq_rel,
                                                   std::memory_order_relaxed)) {
                    lane.leased_shard = candidate;
                    size_t sh_off = lane.spsc_base_offset +
                                    static_cast<uint64_t>(candidate) * lane.spsc_shard_stride;
                    atomic_u64_at(base_, sh_off + 72).store(tid, std::memory_order_relaxed);
                    lane.spsc_local_tail =
                        atomic_u64_at(base_, sh_off + 64).load(std::memory_order_acquire);
                    lane.spsc_cached_head =
                        atomic_u64_at(base_, sh_off + 0).load(std::memory_order_acquire);
                    if ((lane.spsc_local_tail % 8) != 0 || (lane.spsc_cached_head % 8) != 0) {
                        release_spsc_shards_locked();
                        throw ProtocolError("Unaligned SPSC head or tail cursor on shard lease");
                    }
                    break;
                }
            }
        }
    }

    void release_spsc_shards_locked() noexcept {
        for (size_t l = 0; l < NUM_LANES; ++l) {
            auto& lane = lanes_[l];
            if (lane.leased_shard >= 0) {
                size_t sh_off = lane.spsc_base_offset +
                                static_cast<uint64_t>(lane.leased_shard) * lane.spsc_shard_stride;
                atomic_u64_at(base_, sh_off + 72).store(0, std::memory_order_relaxed);
                size_t ld_off = LANE_DIR_OFFSET + l * LANE_DESC_SIZE;
                atomic_u64_at(base_, ld_off + 48)
                    .fetch_and(~(1ULL << lane.leased_shard), std::memory_order_release);
                lane.leased_shard = -1;
            }
        }
    }

    void unmap_and_close() noexcept {
        std::unique_lock<std::shared_mutex> wlk(map_mu_);
        if (base_) {
            ::munmap(base_, mapped_len_);
            base_ = nullptr;
            mapped_len_ = 0;
        }
        if (fd_ >= 0) {
            ::close(fd_);
            fd_ = -1;
        }
        if (uds_fd_ >= 0) {
            ::close(uds_fd_);
            uds_fd_ = -1;
        }
    }

    // ------------------------------------------------------------------------
    // Dictionary Append (Thread-Safe + Growable + Overflow/Bounds Hardened)
    // ------------------------------------------------------------------------

    uint32_t append_dict_raw(const std::vector<uint8_t>& aligned_entry) {
        if (closed_.load(std::memory_order_acquire)) {
            throw ProtocolError("MmapWriter is closed");
        }
        if (aligned_entry.size() < DICT_ENTRY_HEADER_SIZE || (aligned_entry.size() % 8) != 0) {
            throw ProtocolError("Dictionary entry must be 8-byte aligned");
        }
        uint32_t entry_len = get_u32_le(aligned_entry.data());

        // Serialize intra-process dict appends + remap
        std::unique_lock<std::mutex> local_lk(dict_append_mu_);
        if (closed_.load(std::memory_order_acquire)) {
            throw ProtocolError("MmapWriter is closed");
        }

        // Acquire cross-process write_lock (with bounded timeout)
        acquire_dict_lock();
        struct LockGuard {
            MmapWriter* self;
            ~LockGuard() { self->release_dict_lock(); }
        } guard{this};

        // Ensure our local mapping covers current dictionary capacity
        uint64_t cur_end = 0;
        uint64_t cur_cap = 0;
        {
            std::shared_lock<std::shared_mutex> rlk(map_mu_);
            if (!base_ || closed_.load(std::memory_order_acquire)) {
                throw ProtocolError("MmapWriter is closed");
            }
            cur_end = atomic_u64_at(base_, dict_offset_ + 0).load(std::memory_order_acquire);
            cur_cap = atomic_u64_at(base_, dict_offset_ + 16).load(std::memory_order_acquire);
        }

        if (cur_cap < 4096ULL) {
            throw ProtocolError("Corrupt dictionary capacity (< 4096)");
        }
        if (cur_end < DICT_HEADER_SIZE || cur_end > cur_cap || (cur_end % 8) != 0) {
            throw ProtocolError("Corrupt dictionary end pointer");
        }
        if (cur_end > std::numeric_limits<uint32_t>::max()) {
            throw ProtocolError("Dictionary offset exceeds uint32_t reference limit");
        }

        uint64_t cur_mapped_needed = 0;
        if (!checked_add_u64(dict_offset_, cur_cap, cur_mapped_needed) ||
            cur_mapped_needed > std::numeric_limits<size_t>::max()) {
            throw ProtocolError("Dictionary mapped size overflow");
        }
        if (cur_mapped_needed > mapped_len_) {
            remap_file(static_cast<size_t>(cur_mapped_needed));
        }

        uint64_t needed_end = 0;
        if (!checked_add_u64(cur_end, static_cast<uint64_t>(aligned_entry.size()), needed_end)) {
            throw ProtocolError("Dictionary end offset overflow");
        }
        uint64_t effective_max =
            std::min<uint64_t>(max_dict_bytes_, std::numeric_limits<uint32_t>::max());
        if (needed_end > effective_max) {
            throw ProtocolError("Dictionary exceeds max_dict_bytes (" +
                                std::to_string(max_dict_bytes_) + ")");
        }

        if (needed_end > cur_cap) {
            uint64_t new_cap = cur_cap;
            while (new_cap < needed_end) {
                uint64_t doubled = 0;
                if (!checked_mul_u64(new_cap, 2ULL, doubled) || doubled > effective_max) {
                    new_cap = effective_max;
                } else {
                    new_cap = doubled;
                }
                if (new_cap < needed_end && new_cap == effective_max) {
                    throw ProtocolError("Dictionary exceeds max_dict_bytes");
                }
            }
            uint64_t aligned_cap = 0;
            if (checked_align_up_u64(new_cap, 64, aligned_cap) && aligned_cap <= effective_max) {
                new_cap = aligned_cap;
            }
            if (new_cap < needed_end) {
                throw ProtocolError("Dictionary exceeds max_dict_bytes");
            }
            uint64_t new_file_len = 0;
            if (!checked_add_u64(dict_offset_, new_cap, new_file_len) ||
                new_file_len > static_cast<uint64_t>(std::numeric_limits<off_t>::max()) ||
                new_file_len > std::numeric_limits<size_t>::max()) {
                throw ProtocolError("Dictionary growth file size overflow");
            }
            if (::ftruncate(fd_, static_cast<off_t>(new_file_len)) != 0) {
                throw ProtocolError("Dictionary ftruncate growth failed");
            }
            remap_file(static_cast<size_t>(new_file_len));
            std::shared_lock<std::shared_mutex> rlk(map_mu_);
            if (!base_) throw ProtocolError("MmapWriter is closed");
            atomic_u64_at(base_, dict_offset_ + 16).store(new_cap, std::memory_order_release);
        }

        {
            std::shared_lock<std::shared_mutex> rlk(map_mu_);
            if (!base_ || closed_.load(std::memory_order_acquire)) {
                throw ProtocolError("MmapWriter is closed");
            }
            uint64_t write_end = 0;
            if (!checked_add_u64(dict_offset_, needed_end, write_end) || write_end > mapped_len_) {
                throw ProtocolError("Dictionary write exceeds mapped region");
            }
            uint8_t* dst = base_ + dict_offset_ + cur_end;
            // Write header bytes 4..8, payload, and zero pad first; leave entry_len = 0 until Release
            std::memset(dst, 0, aligned_entry.size());
            std::memcpy(dst + 4, aligned_entry.data() + 4, aligned_entry.size() - 4);
            atomic_u32_at(dst, 0).store(entry_len, std::memory_order_release);
            atomic_u64_at(base_, dict_offset_ + 8).fetch_add(1, std::memory_order_relaxed);
            atomic_u64_at(base_, dict_offset_ + 0).store(needed_end, std::memory_order_release);
        }

        return static_cast<uint32_t>(cur_end);
    }

    void acquire_dict_lock() {
        auto timeout_ms = cfg_.dict_lock_timeout_ms > 0 ? cfg_.dict_lock_timeout_ms : 2000u;
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
        for (int spin = 0;; ++spin) {
            {
                std::shared_lock<std::shared_mutex> rlk(map_mu_);
                if (!base_ || closed_.load(std::memory_order_acquire)) {
                    throw ProtocolError("MmapWriter is closed");
                }
                uint32_t expected = 0;
                if (atomic_u32_at(base_, dict_offset_ + 24)
                        .compare_exchange_weak(expected, 1, std::memory_order_acquire,
                                               std::memory_order_relaxed)) {
                    return;
                }
            }
            if (std::chrono::steady_clock::now() >= deadline) {
                throw ProtocolError("Timed out acquiring dictionary write_lock (stale lock)");
            }
            if (spin < 100) {
                std::this_thread::yield();
            } else {
                std::this_thread::sleep_for(std::chrono::microseconds(50));
            }
        }
    }

    void release_dict_lock() noexcept {
        std::shared_lock<std::shared_mutex> rlk(map_mu_);
        if (base_) {
            atomic_u32_at(base_, dict_offset_ + 24).store(0, std::memory_order_release);
        }
    }

    void remap_file(size_t new_len) {
        std::unique_lock<std::shared_mutex> wlk(map_mu_);
        if (!base_ || fd_ < 0 || closed_.load(std::memory_order_acquire)) {
            throw ProtocolError("MmapWriter is closed");
        }
        if (new_len <= mapped_len_) return;
        // Verify actual backing file size via fstat BEFORE mmap to prevent SIGBUS
        struct stat st {};
        if (::fstat(fd_, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0 ||
            static_cast<uint64_t>(st.st_size) < static_cast<uint64_t>(new_len)) {
            throw ProtocolError("Backing file smaller than requested dictionary remap length");
        }
        void* new_ptr = ::mmap(nullptr, new_len, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
        if (new_ptr == MAP_FAILED) {
            throw ProtocolError("mmap failed during dictionary remap");
        }
        if (base_) {
            ::munmap(base_, mapped_len_);
        }
        base_ = static_cast<uint8_t*>(new_ptr);
        mapped_len_ = new_len;
    }

    // ------------------------------------------------------------------------
    // Hybrid Ring Write (SPSC -> Full-Shard MPSC Spill -> Drop)
    // ------------------------------------------------------------------------

    bool is_above_shed_watermark_locked(size_t lane_idx) noexcept {
        uint8_t wm = cfg_.overflow.shed_watermark_pct;
        if (wm == 0 || !base_) return false;
        auto& lane = lanes_[lane_idx];
        uint64_t cap = lane.mpsc_capacity;
        if (cap == 0) return false;
        uint64_t t = atomic_u64_at(base_, lane.mpsc_offset + 128).load(std::memory_order_relaxed);
        uint64_t h = atomic_u64_at(base_, lane.mpsc_offset + 64).load(std::memory_order_acquire);
        if (t <= h) return false;
        uint64_t used = std::min<uint64_t>(t - h, cap);
        return (used * 100ULL) / cap >= wm;
    }

    bool is_collector_alive_locked() noexcept {
        uint64_t dead_ms = cfg_.overflow.dead_collector_ms;
        if (dead_ms == 0 || !base_) return true;
        uint64_t hb = atomic_u64_at(base_, 80).load(std::memory_order_acquire);
        uint64_t now = now_unix_nano();
        uint64_t thresh = dead_ms * 1'000'000ULL;
        if (hb == 0) {
            return now >= start_time_ns_ && (now - start_time_ns_) <= thresh;
        }
        return now <= hb || (now - hb) <= thresh;
    }

    bool is_draining_locked() noexcept {
        if (!base_) return true;
        return atomic_u32_at(base_, 72).load(std::memory_order_acquire) >= ProducerState::DRAINING;
    }

    bool lane_has_space_locked(LaneRuntime& lane, size_t aligned_len) noexcept {
        if (lane.leased_shard >= 0 && (lane.spsc_local_tail % 8) == 0) {
            uint64_t cap = lane.spsc_shard_capacity;
            size_t sh_off = lane.spsc_base_offset +
                            static_cast<uint64_t>(lane.leased_shard) * lane.spsc_shard_stride;
            uint64_t h = atomic_u64_at(base_, sh_off + 0).load(std::memory_order_acquire);
            size_t off = static_cast<size_t>(lane.spsc_local_tail & (cap - 1));
            size_t remaining = static_cast<size_t>(cap) - off;
            uint64_t needed = (aligned_len <= remaining) ? aligned_len : (remaining + aligned_len);
            uint64_t next_tail = 0;
            if (ring_can_advance(lane.spsc_local_tail, needed, h, cap, next_tail)) return true;
        }
        uint64_t cap = lane.mpsc_capacity;
        uint64_t t = atomic_u64_at(base_, lane.mpsc_offset + 128).load(std::memory_order_relaxed);
        if ((t % 8) != 0) return false;
        uint64_t h = atomic_u64_at(base_, lane.mpsc_offset + 64).load(std::memory_order_acquire);
        size_t off = static_cast<size_t>(t & (cap - 1));
        size_t remaining = static_cast<size_t>(cap) - off;
        uint64_t needed = (aligned_len <= remaining) ? aligned_len : (remaining + aligned_len);
        uint64_t next_tail = 0;
        return ring_can_advance(t, needed, h, cap, next_tail);
    }

    WriteStatus write_frame(size_t lane_idx, uint8_t codec_id, uint8_t signal_kind,
                            const uint8_t* payload, size_t payload_len, bool force_wake = false) {
        auto& lane = lanes_[lane_idx];
        if (payload_len > lane.max_frame_size || FRAME_HEADER_SIZE > lane.max_frame_size - payload_len) {
            record_drop(lane_idx, payload_len);
            return WriteStatus::MessageTooLarge;
        }
        size_t frame_len = FRAME_HEADER_SIZE + payload_len;
        size_t aligned_len = align_up(frame_len, 8);

        // Hard Security Boundary: NEVER spill oversized frames into dictionary!
        if (aligned_len > lane.max_frame_size) {
            record_drop(lane_idx, payload_len);
            return WriteStatus::MessageTooLarge;
        }

        auto try_once_locked = [&]() noexcept -> bool {
            if (lane.leased_shard >= 0) {
                if (try_write_spsc_locked(lane, codec_id, signal_kind, payload, payload_len,
                                          frame_len, aligned_len, force_wake)) {
                    return true;
                }
            }
            return try_write_mpsc_locked(lane, codec_id, signal_kind, payload, payload_len,
                                         frame_len, aligned_len, force_wake);
        };

        {
            std::shared_lock<std::shared_mutex> rlk(map_mu_);
            if (!base_ || closed_.load(std::memory_order_acquire)) return WriteStatus::Closed;
            if (try_once_locked()) return WriteStatus::Ok;

            OverflowMode mode = cfg_.overflow.lane_modes[lane_idx];
            if (mode == OverflowMode::Drop || is_draining_locked() ||
                !is_collector_alive_locked()) {
                record_drop_locked(lane_idx, payload_len);
                return WriteStatus::Full;
            }
            atomic_u64_at(base_, 104).fetch_add(1, std::memory_order_relaxed);
            notify_collector_locked();
        }

        OverflowMode mode = cfg_.overflow.lane_modes[lane_idx];
        auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(cfg_.overflow.timeout_ms);
        bool has_deadline = (mode == OverflowMode::BlockTimeout);
        uint64_t backoff_us = 100;

        for (int spin = 0; spin < 32; ++spin) {
            {
                std::shared_lock<std::shared_mutex> rlk(map_mu_);
                if (!base_ || closed_.load(std::memory_order_acquire)) return WriteStatus::Closed;
                if (try_once_locked()) return WriteStatus::Ok;
            }
            std::this_thread::yield();
        }

        for (;;) {
            uint64_t wait_ms = 10;
            if (has_deadline) {
                auto now = std::chrono::steady_clock::now();
                if (now >= deadline) {
                    record_drop(lane_idx, payload_len);
                    return WriteStatus::Full;
                }
                auto rem = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
                if (rem < 1) rem = 1;
                if (rem < 10) wait_ms = static_cast<uint64_t>(rem);
            }

            bool slept_in_futex = false;
            {
                std::shared_lock<std::shared_mutex> rlk(map_mu_);
                if (!base_ || closed_.load(std::memory_order_acquire)) return WriteStatus::Closed;
                if (is_draining_locked() || !is_collector_alive_locked()) {
                    record_drop_locked(lane_idx, payload_len);
                    return WriteStatus::Full;
                }
                if (try_once_locked()) return WriteStatus::Ok;
                notify_collector_locked();
#ifdef __linux__
                if ((feature_flags_ & FeatureFlags::HAS_BACKPRESSURE_WAKEUP) != 0) {
                    auto waiters = atomic_u32_at(base_, 136);
                    auto epoch_ref = atomic_u32_at(base_, 140);
                    waiters.fetch_add(1, std::memory_order_seq_cst);
                    uint32_t epoch = epoch_ref.load(std::memory_order_seq_cst);
                    if (!lane_has_space_locked(lane, aligned_len)) {
                        struct timespec ts {};
                        ts.tv_sec = static_cast<time_t>(wait_ms / 1000);
                        ts.tv_nsec = static_cast<long>((wait_ms % 1000) * 1'000'000ULL);
                        syscall(SYS_futex, reinterpret_cast<uint32_t*>(base_ + 140), FUTEX_WAIT,
                                epoch, &ts, nullptr, 0);
                        slept_in_futex = true;
                    }
                    waiters.fetch_sub(1, std::memory_order_release);
                }
#endif
            }
            if (!slept_in_futex) {
                uint64_t sleep_us = std::min<uint64_t>(backoff_us, wait_ms * 1000ULL);
                std::this_thread::sleep_for(std::chrono::microseconds(sleep_us));
                if (backoff_us < 1000) backoff_us *= 2;
            }
        }
    }

    bool try_write_spsc_locked(LaneRuntime& lane, uint8_t codec_id, uint8_t signal_kind,
                               const uint8_t* payload, size_t payload_len, size_t frame_len,
                               size_t aligned_len, bool force_wake) noexcept {
        uint64_t cap = lane.spsc_shard_capacity;
        uint64_t mask = cap - 1;
        size_t sh_off = lane.spsc_base_offset +
                        static_cast<uint64_t>(lane.leased_shard) * lane.spsc_shard_stride;
        uint8_t* data = base_ + sh_off + SPSC_HEADER_SIZE;

        uint64_t local_tail = lane.spsc_local_tail;
        // SAFETY: Enforce 8-byte tail alignment so `off % 8 == 0`, `remaining % 8 == 0`, and any
        // wraparound padding frame has `pad_bytes >= 8` (eliminating 4-byte OOB write at cap-4).
        if ((local_tail % 8) != 0) return false;

        size_t off = static_cast<size_t>(local_tail & mask);
        size_t remaining = static_cast<size_t>(cap) - off;

        size_t pad_bytes = 0;
        size_t write_off = off;
        uint64_t needed = aligned_len;
        if (aligned_len > remaining) {
            pad_bytes = remaining;
            write_off = 0;
            needed = pad_bytes + aligned_len;
        }

        // Overflow- and underflow-safe capacity check (`local_tail + needed <= cached_head + cap`).
        uint64_t new_tail = 0;
        if (!ring_can_advance(local_tail, needed, lane.spsc_cached_head, cap, new_tail)) {
            lane.spsc_cached_head =
                atomic_u64_at(base_, sh_off + 0).load(std::memory_order_acquire);
            if (!ring_can_advance(local_tail, needed, lane.spsc_cached_head, cap, new_tail)) {
                return false;
            }
        }

        // SAFETY: This writer holds exclusive single-producer ownership of `lane.leased_shard`
        // (acquired via `claimed_spsc_mask` AcqRel CAS), and `[local_tail .. new_tail)` is
        // disjoint from the consumer's active read range `[head .. local_tail)`. Non-atomic
        // payload/header writes below are published strictly before `SPSC_TAIL.store(Release)`.
        if (pad_bytes > 0) {
            put_i32_le(data + off + 0, static_cast<int32_t>(pad_bytes));
            data[off + 4] = CodecId::WRAP_PADDING;
            data[off + 5] = SignalKind::PADDING;
            put_u16_le(data + off + 6, 0);
        }

        put_i32_le(data + write_off + 0, static_cast<int32_t>(frame_len));
        data[write_off + 4] = codec_id;
        data[write_off + 5] = signal_kind;
        put_u16_le(data + write_off + 6, 0);
        if (payload_len > 0) {
            std::memcpy(data + write_off + FRAME_HEADER_SIZE, payload, payload_len);
        }
        if (aligned_len > frame_len) {
            std::memset(data + write_off + frame_len, 0, aligned_len - frame_len);
        }

        atomic_u64_at(base_, sh_off + 64).store(new_tail, std::memory_order_release);
        lane.spsc_local_tail = new_tail;

        // Empty-transition wakeup guard (overflow-safe: `local_tail <= cached_head`).
        if (force_wake || (local_tail <= lane.spsc_cached_head)) {
            notify_collector_locked();
        }
        return true;
    }

    bool try_write_mpsc_locked(LaneRuntime& lane, uint8_t codec_id, uint8_t signal_kind,
                               const uint8_t* payload, size_t payload_len, size_t frame_len,
                               size_t aligned_len, bool force_wake) noexcept {
        uint64_t cap = lane.mpsc_capacity;
        uint64_t mask = cap - 1;
        size_t mpsc_off = lane.mpsc_offset;
        uint8_t* data = base_ + mpsc_off + MPSC_HEADER_SIZE;

        auto head_ref = atomic_u64_at(base_, mpsc_off + 64);
        auto tail_ref = atomic_u64_at(base_, mpsc_off + 128);

        uint64_t cur = tail_ref.load(std::memory_order_relaxed);
        size_t off = 0;
        size_t pad_bytes = 0;
        size_t write_off = 0;
        uint64_t needed = 0;
        uint64_t next_tail = 0;

        for (;;) {
            // SAFETY: Enforce 8-byte alignment of `cur` so `off % 8 == 0`, `write_off % 8 == 0`,
            // and `pad_bytes == 0 || pad_bytes >= 8`. This guarantees `atomic_i32_at(data, ...)`
            // meets `alignof(int32_t)` (preventing `std::atomic_ref` UB) and prevents 4-byte OOB
            // wrap-padding writes past `cap`.
            if ((cur % 8) != 0) return false;

            off = static_cast<size_t>(cur & mask);
            size_t remaining = static_cast<size_t>(cap) - off;
            if (aligned_len <= remaining) {
                pad_bytes = 0;
                write_off = off;
                needed = aligned_len;
            } else {
                pad_bytes = remaining;
                write_off = 0;
                needed = pad_bytes + aligned_len;
            }

            // Overflow- and underflow-safe capacity check (`cur + needed <= cached_head + cap`).
            if (!ring_can_advance(cur, needed, lane.mpsc_cached_head, cap, next_tail)) {
                lane.mpsc_cached_head = head_ref.load(std::memory_order_acquire);
                if (!ring_can_advance(cur, needed, lane.mpsc_cached_head, cap, next_tail)) {
                    return false;
                }
            }

            if (tail_ref.compare_exchange_weak(cur, next_tail, std::memory_order_acq_rel,
                                               std::memory_order_relaxed)) {
                break;
            }
        }

        // SAFETY: The `tail_ref` AcqRel CAS above grants this producer exclusive ownership of
        // `[cur .. next_tail)` (already zeroed by the consumer before `MPSC_HEAD` Release).
        // Both `write_off` and `off` are 8-byte aligned and in `[0 .. cap - 8]`.
        // Phase 1: Negative-length reservation (crash-recovery fence)
        atomic_i32_at(data, write_off)
            .store(-static_cast<int32_t>(aligned_len), std::memory_order_release);

        if (pad_bytes > 0) {
            data[off + 4] = CodecId::WRAP_PADDING;
            data[off + 5] = SignalKind::PADDING;
            put_u16_le(data + off + 6, 0);
            atomic_i32_at(data, off)
                .store(static_cast<int32_t>(pad_bytes), std::memory_order_release);
        }

        // Payload write (strictly before Phase-2 Release commit of positive `frame_len`).
        data[write_off + 4] = codec_id;
        data[write_off + 5] = signal_kind;
        put_u16_le(data + write_off + 6, 0);
        if (payload_len > 0) {
            std::memcpy(data + write_off + FRAME_HEADER_SIZE, payload, payload_len);
        }
        if (aligned_len > frame_len) {
            std::memset(data + write_off + frame_len, 0, aligned_len - frame_len);
        }

        // Phase 2: Commit (flip length positive with Release)
        atomic_i32_at(data, write_off)
            .store(static_cast<int32_t>(frame_len), std::memory_order_release);

        // Empty-transition wakeup guard (overflow-safe)
        if (force_wake || (cur <= lane.mpsc_cached_head)) {
            notify_collector_locked();
        }
        return true;
    }

    void notify_collector_locked() noexcept {
        if (!base_) return;
        std::atomic_thread_fence(std::memory_order_seq_cst);
        auto ws = atomic_u32_at(base_, 128);
        if (ws.load(std::memory_order_relaxed) == WaitState::SLEEPING) {
            atomic_u32_at(base_, 132).fetch_add(1, std::memory_order_relaxed);
            if ((feature_flags_ & FeatureFlags::HAS_FUTEX_WAKEUP) != 0) {
                uint32_t expected = WaitState::SLEEPING;
                if (ws.compare_exchange_strong(expected, WaitState::RUNNING,
                                               std::memory_order_acq_rel,
                                               std::memory_order_relaxed)) {
#ifdef __linux__
                    syscall(SYS_futex, reinterpret_cast<uint32_t*>(base_ + 128), FUTEX_WAKE, 1,
                            nullptr, nullptr, 0);
#endif
                }
            }
            if ((feature_flags_ & FeatureFlags::HAS_UDS_DOORBELL) != 0 && uds_fd_ >= 0) {
                uint8_t byte = 1;
                (void)::sendto(uds_fd_, &byte, 1, MSG_DONTWAIT,
                               reinterpret_cast<const struct sockaddr*>(&uds_addr_),
                               uds_addr_len_);
            }
        }
    }

    void record_drop_locked(size_t lane_idx, size_t payload_bytes) noexcept {
        if (!base_) return;
        atomic_u64_at(base_, 88).fetch_add(1, std::memory_order_relaxed);
        atomic_u64_at(base_, 96).fetch_add(payload_bytes, std::memory_order_relaxed);
        size_t ld_off = LANE_DIR_OFFSET + lane_idx * LANE_DESC_SIZE;
        atomic_u64_at(base_, ld_off + 56).fetch_add(1, std::memory_order_relaxed);
    }

    void record_shed_locked(size_t lane_idx, size_t payload_bytes) noexcept {
        record_drop_locked(lane_idx, payload_bytes);
        if (base_) {
            atomic_u64_at(base_, 112).fetch_add(1, std::memory_order_relaxed);
        }
    }

    static size_t estimate_soa_row_bytes(const SoaMetricRow& r) noexcept {
        size_t est = 8 + 8 + 4 + 4 + 1; // value + ts + metric_ref + attr_set_ref + row_flags
        if (r.exemplar.has_value()) est += 32;
        for (const auto& a : r.attributes) {
            est += 4 + 4 + 2 + 1; // key_ref + val_u32 + offset + tag
            switch (a.value.kind) {
            case ValKind::STRING:
                est += a.value.str_val.size();
                break;
            case ValKind::BYTES:
                est += a.value.bytes_val.size();
                break;
            case ValKind::INT64:
            case ValKind::DOUBLE:
            case ValKind::VALUE_REF64:
                est += 8;
                break;
            case ValKind::ARRAY:
            case ValKind::KVLIST:
                est += 64;
                break;
            default:
                break;
            }
        }
        return est;
    }

    WriteStatus write_single_row_codec01(const SoaMetricRow& row) {
        uint32_t max_sz = lanes_[0].max_frame_size;
        MeasurementData m;
        m.metric_ref = row.metric_ref;
        m.time_unix_nano = row.time_unix_nano;
        m.is_double = row.is_double;
        m.int_value = row.int_value;
        m.double_value = row.double_value;
        m.no_recorded_value = row.no_recorded_value;
        if (row.attr_set_ref != 0) m.attr_set_ref = row.attr_set_ref;
        m.span_context = row.exemplar;
        m.attributes = row.attributes;
        try {
            auto payload = encode_measurement_payload(m);
            return write_frame(0, CodecId::COMPACT_BINARY, SignalKind::METRICS, payload.data(),
                               payload.size(), /*force_wake=*/true);
        } catch (const ProtocolError&) {
            record_drop(0, max_sz + 1);
            return WriteStatus::MessageTooLarge;
        }
    }

    WriteStatus write_soa_rows_recursive(const std::vector<SoaMetricRow>& rows, uint32_t max_sz) {
        if (rows.empty()) return WriteStatus::Ok;
        try {
            encode_soa_metrics_payload_into(rows, soa_scratch_, max_sz);
            return write_frame(0, CodecId::COLUMNAR_SOA, SignalKind::METRICS,
                               soa_scratch_.buf.data(), soa_scratch_.buf.size(),
                               /*force_wake=*/true);
        } catch (const ProtocolError&) {
            if (rows.size() > 1) {
                size_t mid = rows.size() / 2;
                std::vector<SoaMetricRow> left(rows.begin(), rows.begin() + mid);
                std::vector<SoaMetricRow> right(rows.begin() + mid, rows.end());
                WriteStatus s1 = write_soa_rows_recursive(left, max_sz);
                WriteStatus s2 = write_soa_rows_recursive(right, max_sz);
                return (s1 == WriteStatus::Ok) ? s2 : s1;
            }
            // Single row cannot fit in Codec 0x02 SoA -> fallback to Codec 0x01 Measurement
            return write_single_row_codec01(rows[0]);
        }
    }

    WriteStatus flush_metrics_locked() {
        if (batch_rows_.empty()) return WriteStatus::Ok;

        uint32_t max_sz = std::min(lanes_[0].max_frame_size, MAX_SOA_FRAME_SIZE);
        // Fast path: encode directly into reusable soa_scratch_ without releasing batch_rows_ capacity
        try {
            encode_soa_metrics_payload_into(batch_rows_, soa_scratch_, max_sz);
            batch_rows_.clear();
            batch_attrs_ = 0;
            batch_est_bytes_ = 0;
            return write_frame(0, CodecId::COLUMNAR_SOA, SignalKind::METRICS,
                               soa_scratch_.buf.data(), soa_scratch_.buf.size(),
                               /*force_wake=*/true);
        } catch (const ProtocolError&) {
            // Recursively split down to single-row Codec 0x01 fallback
            auto rows = std::move(batch_rows_);
            batch_rows_.clear();
            batch_rows_.reserve(MAX_SOA_ROWS);
            batch_attrs_ = 0;
            batch_est_bytes_ = 0;
            if (rows.size() > 1) {
                size_t mid = rows.size() / 2;
                std::vector<SoaMetricRow> left(std::make_move_iterator(rows.begin()),
                                               std::make_move_iterator(rows.begin() + mid));
                std::vector<SoaMetricRow> right(std::make_move_iterator(rows.begin() + mid),
                                                std::make_move_iterator(rows.end()));
                WriteStatus s1 = write_soa_rows_recursive(left, max_sz);
                WriteStatus s2 = write_soa_rows_recursive(right, max_sz);
                return (s1 == WriteStatus::Ok) ? s2 : s1;
            }
            return write_single_row_codec01(rows[0]);
        }
    }

    WriterConfig cfg_;
    int fd_ = -1;
    uint8_t* base_ = nullptr;
    size_t mapped_len_ = 0;
    mutable std::shared_mutex map_mu_;
    std::mutex dict_append_mu_;
    std::mutex cache_mu_;
    std::mutex batch_mu_;
    std::mutex shutdown_mu_;

    uint32_t feature_flags_ = 0;
    uint64_t start_time_ns_ = 0;
    uint64_t dict_offset_ = 0;
    uint64_t max_dict_bytes_ = DEFAULT_MAX_DICT_BYTES;
    std::array<LaneRuntime, NUM_LANES> lanes_{};

    int uds_fd_ = -1;
    struct sockaddr_un uds_addr_ {};
    socklen_t uds_addr_len_ = 0;

    std::unordered_map<std::string, uint32_t, StringViewHash, StringViewEqual> string_cache_;
    std::unordered_map<std::string, uint32_t> attr_set_cache_;

    std::vector<SoaMetricRow> batch_rows_;
    ByteWriter soa_scratch_;
    size_t batch_attrs_ = 0;
    size_t batch_est_bytes_ = 0;
    std::atomic<bool> closed_{false};
    WriterStats final_stats_{};
};

} // namespace otlp_mmap
