#pragma once

#include "protocol.hpp"
#include "tlv.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace otlp_mmap {

// ============================================================================
// File Header & Lane Descriptor Structs (Vectors 1 & 2)
// ============================================================================

struct FileHeaderData {
    uint32_t version = PROTOCOL_VERSION;
    uint32_t feature_flags = 0;
    uint64_t start_time_unix_nano = 0;
    uint64_t lane_dir_offset = LANE_DIR_OFFSET;
    uint64_t dict_offset = 0;
    uint64_t max_dict_bytes = DEFAULT_MAX_DICT_BYTES;
    uint64_t file_generation = 0;
    uint32_t producer_pid = 0;
    uint64_t producer_heartbeat_ns = 0;
    uint32_t producer_state = ProducerState::INIT;
    uint32_t collector_pid = 0;
    uint64_t collector_heartbeat_ns = 0;
    uint64_t dropped_frames = 0;
    uint64_t dropped_bytes = 0;
    uint32_t wait_state = 0;
    uint32_t wake_epoch = 0;
};

inline std::vector<uint8_t> encode_file_header(const FileHeaderData& h) {
    if (h.version != PROTOCOL_VERSION) {
        throw ProtocolError("Invalid protocol version");
    }
    if ((h.feature_flags & ~FeatureFlags::KNOWN_MASK) != 0) {
        throw ProtocolError("Unknown feature_flags bits set");
    }
    if (h.lane_dir_offset != LANE_DIR_OFFSET) {
        throw ProtocolError("lane_dir_offset must be 256");
    }
    if (h.dict_offset < FIRST_LANE_OFFSET || (h.dict_offset % 64) != 0) {
        throw ProtocolError("dict_offset must be >= 448 and 64-byte aligned");
    }
    std::vector<uint8_t> out(FILE_HEADER_SIZE, 0);
    std::memcpy(out.data(), MAGIC, 8);
    put_u32_le(out.data() + 8, h.version);
    put_u32_le(out.data() + 12, h.feature_flags);
    put_u64_le(out.data() + 16, h.start_time_unix_nano);
    put_u64_le(out.data() + 24, h.lane_dir_offset);
    put_u64_le(out.data() + 32, h.dict_offset);
    put_u64_le(out.data() + 40, h.max_dict_bytes);
    put_u64_le(out.data() + 48, h.file_generation);
    put_u32_le(out.data() + 56, h.producer_pid);
    put_u32_le(out.data() + 60, 0);
    put_u64_le(out.data() + 64, h.producer_heartbeat_ns);
    put_u32_le(out.data() + 72, h.producer_state);
    put_u32_le(out.data() + 76, h.collector_pid);
    put_u64_le(out.data() + 80, h.collector_heartbeat_ns);
    put_u64_le(out.data() + 88, h.dropped_frames);
    put_u64_le(out.data() + 96, h.dropped_bytes);
    put_u32_le(out.data() + 128, h.wait_state);
    put_u32_le(out.data() + 132, h.wake_epoch);
    return out;
}

inline FileHeaderData decode_file_header(const uint8_t* data, size_t len) {
    if (len < FILE_HEADER_SIZE) {
        throw ProtocolError("FileHeader buffer shorter than 256 bytes");
    }
    if (std::memcmp(data, MAGIC, 8) != 0) {
        throw ProtocolError("Invalid OTLPMMP2 magic");
    }
    FileHeaderData h;
    h.version = get_u32_le(data + 8);
    if (h.version != PROTOCOL_VERSION) {
        throw ProtocolError("Unsupported protocol version");
    }
    h.feature_flags = get_u32_le(data + 12);
    if ((h.feature_flags & ~FeatureFlags::KNOWN_MASK) != 0) {
        throw ProtocolError("Unknown feature_flags bits");
    }
    h.start_time_unix_nano = get_u64_le(data + 16);
    h.lane_dir_offset = get_u64_le(data + 24);
    if (h.lane_dir_offset != LANE_DIR_OFFSET) {
        throw ProtocolError("Invalid lane_dir_offset");
    }
    h.dict_offset = get_u64_le(data + 32);
    if (h.dict_offset < FIRST_LANE_OFFSET || (h.dict_offset % 64) != 0) {
        throw ProtocolError("Invalid or unaligned dict_offset");
    }
    h.max_dict_bytes = get_u64_le(data + 40);
    h.file_generation = get_u64_le(data + 48);
    h.producer_pid = get_u32_le(data + 56);
    uint32_t prio_meta = get_u32_le(data + 60);
    if ((h.feature_flags & FeatureFlags::HAS_FILE_PRIORITY) == 0) {
        if (prio_meta != 0) {
            throw ProtocolError("Non-zero reserved_0 in FileHeader");
        }
    } else {
        uint8_t prio = static_cast<uint8_t>(prio_meta & 0xFFu);
        uint8_t policy = static_cast<uint8_t>((prio_meta >> 8) & 0xFFu);
        uint16_t upper = static_cast<uint16_t>(prio_meta >> 16);
        if (prio > 3 || (policy & ~0x01u) != 0 || upper != 0) {
            throw ProtocolError("Invalid priority_meta in FileHeader");
        }
    }
    h.producer_heartbeat_ns = get_u64_le(data + 64);
    h.producer_state = get_u32_le(data + 72);
    if (h.producer_state > ProducerState::CLOSED) {
        throw ProtocolError("Invalid producer_state");
    }
    h.collector_pid = get_u32_le(data + 76);
    h.collector_heartbeat_ns = get_u64_le(data + 80);
    h.dropped_frames = get_u64_le(data + 88);
    h.dropped_bytes = get_u64_le(data + 96);
    h.wait_state = get_u32_le(data + 128);
    h.wake_epoch = get_u32_le(data + 132);
    return h;
}

struct LaneDescriptorData {
    uint32_t signal_kind = SignalKind::METRICS;
    uint32_t num_spsc_shards = 0;
    uint64_t spsc_base_offset = 0;
    uint64_t spsc_shard_capacity = 0;
    uint64_t mpsc_offset = 0;
    uint64_t mpsc_capacity = 0;
    uint32_t max_frame_size = 0;
    uint32_t default_codec = CodecId::COMPACT_BINARY;
    uint64_t claimed_spsc_mask = 0;
    uint64_t lane_dropped_frames = 0;
};

inline void validate_lane_descriptor(const LaneDescriptorData& d) {
    if (d.signal_kind < SignalKind::METRICS || d.signal_kind > SignalKind::LOGS) {
        throw ProtocolError("Invalid lane signal_kind");
    }
    if (d.num_spsc_shards > MAX_SPSC_SHARDS) {
        throw ProtocolError("num_spsc_shards exceeds 63");
    }
    uint64_t min_cap = d.mpsc_capacity;
    if (d.num_spsc_shards == 0) {
        if (d.spsc_base_offset != 0 || d.spsc_shard_capacity != 0) {
            throw ProtocolError("spsc fields must be 0 when num_spsc_shards == 0");
        }
    } else {
        if ((d.spsc_base_offset % 64) != 0) {
            throw ProtocolError("spsc_base_offset must be 64-byte aligned");
        }
        if (d.spsc_shard_capacity < MIN_SHARD_CAPACITY || !is_power_of_two(d.spsc_shard_capacity)) {
            throw ProtocolError("spsc_shard_capacity must be power-of-two >= 4096");
        }
        min_cap = std::min(min_cap, d.spsc_shard_capacity);
    }
    if ((d.mpsc_offset % 64) != 0) {
        throw ProtocolError("mpsc_offset must be 64-byte aligned");
    }
    if (d.mpsc_capacity < MIN_SHARD_CAPACITY || !is_power_of_two(d.mpsc_capacity)) {
        throw ProtocolError("mpsc_capacity must be power-of-two >= 4096");
    }
    if (d.max_frame_size < MIN_FRAME_SIZE || (d.max_frame_size % 8) != 0 ||
        static_cast<uint64_t>(d.max_frame_size) > min_cap / 8) {
        throw ProtocolError("max_frame_size violates security bound [64, min_cap/8] multiple of 8");
    }
    if (d.default_codec != CodecId::COMPACT_BINARY && d.default_codec != CodecId::COLUMNAR_SOA) {
        throw ProtocolError("Invalid default_codec");
    }
}

inline std::vector<uint8_t> encode_lane_descriptor(const LaneDescriptorData& d) {
    validate_lane_descriptor(d);
    std::vector<uint8_t> out(LANE_DESC_SIZE, 0);
    put_u32_le(out.data() + 0, d.signal_kind);
    put_u32_le(out.data() + 4, d.num_spsc_shards);
    put_u64_le(out.data() + 8, d.spsc_base_offset);
    put_u64_le(out.data() + 16, d.spsc_shard_capacity);
    put_u64_le(out.data() + 24, d.mpsc_offset);
    put_u64_le(out.data() + 32, d.mpsc_capacity);
    put_u32_le(out.data() + 40, d.max_frame_size);
    put_u32_le(out.data() + 44, d.default_codec);
    put_u64_le(out.data() + 48, d.claimed_spsc_mask);
    put_u64_le(out.data() + 56, d.lane_dropped_frames);
    return out;
}

inline LaneDescriptorData decode_lane_descriptor(const uint8_t* data, size_t len) {
    if (len < LANE_DESC_SIZE) {
        throw ProtocolError("LaneDescriptor buffer shorter than 64 bytes");
    }
    LaneDescriptorData d;
    d.signal_kind = get_u32_le(data + 0);
    d.num_spsc_shards = get_u32_le(data + 4);
    d.spsc_base_offset = get_u64_le(data + 8);
    d.spsc_shard_capacity = get_u64_le(data + 16);
    d.mpsc_offset = get_u64_le(data + 24);
    d.mpsc_capacity = get_u64_le(data + 32);
    d.max_frame_size = get_u32_le(data + 40);
    d.default_codec = get_u32_le(data + 44);
    d.claimed_spsc_mask = get_u64_le(data + 48);
    d.lane_dropped_frames = get_u64_le(data + 56);
    validate_lane_descriptor(d);
    return d;
}

// Validates all shared-memory region bounds (overflow-safe), hard security ceilings
// (MAX_FILE_SIZE, MAX_TOTAL_RING_BYTES), and pairwise non-overlap.
inline void validate_file_layout(const FileHeaderData& hdr,
                                 const std::array<LaneDescriptorData, NUM_LANES>& lanes,
                                 uint64_t file_len) {
    if (file_len < FIRST_LANE_OFFSET) {
        throw ProtocolError("File smaller than header + lane directory");
    }
    if (file_len > MAX_FILE_SIZE) {
        throw ProtocolError("Mmap file exceeds MAX_FILE_SIZE (256 MiB)");
    }
    if (hdr.dict_offset < FIRST_LANE_OFFSET || (hdr.dict_offset % 64) != 0) {
        throw ProtocolError("dict_offset out of valid range");
    }
    uint64_t dict_hdr_end = 0;
    if (!checked_add_u64(hdr.dict_offset, DICT_HEADER_SIZE, dict_hdr_end) ||
        dict_hdr_end > file_len) {
        throw ProtocolError("Dictionary header out of file bounds");
    }

    bool has_staged = (hdr.feature_flags & FeatureFlags::HAS_MMAP_STAGED_SOA) != 0;
    std::vector<std::pair<uint64_t, uint64_t>> regions;
    regions.reserve(1 + NUM_LANES * 2 + 1);
    regions.emplace_back(0ULL, static_cast<uint64_t>(FIRST_LANE_OFFSET));
    uint64_t total_ring_bytes = 0;

    for (size_t i = 0; i < NUM_LANES; ++i) {
        const auto& ld = lanes[i];
        if (ld.num_spsc_shards > 0) {
            if (ld.spsc_base_offset < FIRST_LANE_OFFSET) {
                throw ProtocolError("SPSC base offset overlaps file header");
            }
            uint64_t spsc_data_bytes = 0;
            if (!checked_mul_u64(static_cast<uint64_t>(ld.num_spsc_shards),
                                 ld.spsc_shard_capacity, spsc_data_bytes) ||
                !checked_add_u64(total_ring_bytes, spsc_data_bytes, total_ring_bytes)) {
                throw ProtocolError("Total ring bytes overflow");
            }
            uint64_t raw_stride = 0;
            if (!checked_add_u64(SPSC_HEADER_SIZE, ld.spsc_shard_capacity, raw_stride)) {
                throw ProtocolError("SPSC stride overflow");
            }
            if (has_staged && !checked_add_u64(raw_stride, SPSC_STAGING_SLAB_SIZE, raw_stride)) {
                throw ProtocolError("SPSC staged stride overflow");
            }
            uint64_t stride = 0;
            if (!checked_align_up_u64(raw_stride, 64, stride)) {
                throw ProtocolError("SPSC stride align overflow");
            }
            uint64_t total_spsc = 0;
            if (!checked_mul_u64(static_cast<uint64_t>(ld.num_spsc_shards), stride, total_spsc)) {
                throw ProtocolError("SPSC region size overflow");
            }
            uint64_t spsc_end = 0;
            if (!checked_add_u64(ld.spsc_base_offset, total_spsc, spsc_end) ||
                spsc_end > file_len) {
                throw ProtocolError("SPSC shard region out of file bounds");
            }
            regions.emplace_back(ld.spsc_base_offset, spsc_end);
        }

        if (ld.mpsc_offset < FIRST_LANE_OFFSET) {
            throw ProtocolError("MPSC offset overlaps file header");
        }
        if (!checked_add_u64(total_ring_bytes, ld.mpsc_capacity, total_ring_bytes)) {
            throw ProtocolError("Total ring bytes overflow");
        }
        uint64_t mpsc_size = 0;
        if (!checked_add_u64(MPSC_HEADER_SIZE, ld.mpsc_capacity, mpsc_size)) {
            throw ProtocolError("MPSC size overflow");
        }
        uint64_t mpsc_end = 0;
        if (!checked_add_u64(ld.mpsc_offset, mpsc_size, mpsc_end) || mpsc_end > file_len) {
            throw ProtocolError("MPSC shard region out of file bounds");
        }
        regions.emplace_back(ld.mpsc_offset, mpsc_end);
    }

    if (total_ring_bytes > MAX_TOTAL_RING_BYTES) {
        throw ProtocolError("Total ring buffer bytes exceed MAX_TOTAL_RING_BYTES (128 MiB)");
    }

    // Dictionary occupies the trailing growable region [dict_offset, file_len)
    regions.emplace_back(hdr.dict_offset, file_len);

    std::sort(regions.begin(), regions.end());
    for (size_t i = 0; i + 1 < regions.size(); ++i) {
        if (regions[i].second > regions[i + 1].first) {
            throw ProtocolError("Overlapping shared-memory regions in mmap file");
        }
    }
}

// ============================================================================
// Dictionary v2 Entries (Vectors 3a..3e)
// ============================================================================

struct EntityRefData {
    uint32_t schema_url_ref = 0;
    uint32_t type_ref = 0;
    std::vector<uint32_t> id_key_refs;
    std::vector<uint32_t> desc_key_refs;
};

struct ResourceEntry {
    uint32_t schema_url_ref = 0;
    uint32_t dropped_attributes_count = 0;
    std::vector<TlvAttr> attributes;
    std::vector<EntityRefData> entity_refs;
};

struct ScopeEntry {
    uint32_t resource_ref = 0;
    uint32_t name_ref = 0;
    uint32_t version_ref = 0;
    uint32_t schema_url_ref = 0;
    uint32_t dropped_attributes_count = 0;
    std::vector<TlvAttr> attributes;
};

struct MetricRefEntry {
    uint32_t scope_ref = 0;
    uint32_t name_ref = 0;
    uint32_t description_ref = 0;
    uint32_t unit_ref = 0;
    uint64_t start_time_unix_nano = 0;
    uint8_t agg_kind = AggKind::SUM;
    uint8_t temporality = Temporality::CUMULATIVE;
    uint8_t agg_flags = 0;
    // ExplicitHistogram
    std::vector<double> boundaries;
    // ExponentialHistogram
    uint32_t max_buckets = 160;
    int32_t max_scale = 20;
    double zero_threshold = 0.0;
    // Summary
    std::vector<double> quantiles;
    // Common trailing
    std::vector<uint32_t> allowed_attr_key_refs;
    std::vector<TlvAttr> metadata_attrs;
};

struct AttributeSetEntry {
    std::vector<TlvAttr> attributes;
};

struct DictEntry {
    uint8_t kind = 0;
    uint32_t entry_len = 0;
    std::string string_val;
    ResourceEntry resource;
    ScopeEntry scope;
    MetricRefEntry metric_ref;
    AttributeSetEntry attr_set;
};

inline std::vector<uint8_t> wrap_dict_entry(uint8_t kind, const std::vector<uint8_t>& payload) {
    if (payload.size() > std::numeric_limits<uint32_t>::max() - DICT_ENTRY_HEADER_SIZE) {
        throw ProtocolError("Dictionary entry exceeds uint32_t max size");
    }
    size_t entry_len = DICT_ENTRY_HEADER_SIZE + payload.size();
    size_t aligned_len = align_up(entry_len, 8);
    std::vector<uint8_t> out(aligned_len, 0);
    put_u32_le(out.data() + 0, static_cast<uint32_t>(entry_len));
    out[4] = kind;
    out[5] = 0; // entry_flags
    put_u16_le(out.data() + 6, 0); // reserved
    if (!payload.empty()) {
        std::memcpy(out.data() + 8, payload.data(), payload.size());
    }
    return out;
}

inline std::vector<uint8_t> encode_dict_string(std::string_view s) {
    if (!is_valid_utf8(reinterpret_cast<const uint8_t*>(s.data()), s.size())) {
        throw ProtocolError("Dictionary String must be valid UTF-8");
    }
    std::vector<uint8_t> payload(s.begin(), s.end());
    return wrap_dict_entry(DictKind::STRING, payload);
}

inline std::vector<uint8_t> encode_dict_resource(const ResourceEntry& r) {
    if (r.attributes.size() > 65535 || r.entity_refs.size() > 65535) {
        throw ProtocolError("Resource attr_count or entity_ref_count overflow");
    }
    ByteWriter w;
    w.write_u32(r.schema_url_ref);
    w.write_u32(r.dropped_attributes_count);
    w.write_u16(static_cast<uint16_t>(r.attributes.size()));
    w.write_u16(static_cast<uint16_t>(r.entity_refs.size()));
    for (const auto& a : r.attributes) {
        encode_tlv_attr(w, a, 0);
    }
    for (const auto& e : r.entity_refs) {
        if (e.id_key_refs.size() > 65535 || e.desc_key_refs.size() > 65535) {
            throw ProtocolError("EntityRef key count overflow");
        }
        w.write_u32(e.schema_url_ref);
        w.write_u32(e.type_ref);
        w.write_u16(static_cast<uint16_t>(e.id_key_refs.size()));
        w.write_u16(static_cast<uint16_t>(e.desc_key_refs.size()));
        for (uint32_t k : e.id_key_refs) w.write_u32(k);
        for (uint32_t k : e.desc_key_refs) w.write_u32(k);
    }
    return wrap_dict_entry(DictKind::RESOURCE, w.buf);
}

inline std::vector<uint8_t> encode_dict_scope(const ScopeEntry& s) {
    if (s.attributes.size() > 65535) {
        throw ProtocolError("Scope attr_count overflow");
    }
    ByteWriter w;
    w.write_u32(s.resource_ref);
    w.write_u32(s.name_ref);
    w.write_u32(s.version_ref);
    w.write_u32(s.schema_url_ref);
    w.write_u32(s.dropped_attributes_count);
    w.write_u16(static_cast<uint16_t>(s.attributes.size()));
    w.write_u16(0); // reserved
    for (const auto& a : s.attributes) {
        encode_tlv_attr(w, a, 0);
    }
    return wrap_dict_entry(DictKind::SCOPE, w.buf);
}

inline std::vector<uint8_t> encode_dict_metric_ref(const MetricRefEntry& m) {
    if (m.agg_kind < AggKind::GAUGE || m.agg_kind > AggKind::SUMMARY) {
        throw ProtocolError("Invalid MetricRef agg_kind");
    }
    if (m.temporality > Temporality::CUMULATIVE) {
        throw ProtocolError("Invalid MetricRef temporality");
    }
    if ((m.agg_flags & ~AggFlags::KNOWN_MASK) != 0) {
        throw ProtocolError("Unknown MetricRef agg_flags");
    }
    if (m.allowed_attr_key_refs.size() > 65535 || m.metadata_attrs.size() > 65535) {
        throw ProtocolError("MetricRef attr count overflow");
    }
    ByteWriter w;
    w.write_u32(m.scope_ref);
    w.write_u32(m.name_ref);
    w.write_u32(m.description_ref);
    w.write_u32(m.unit_ref);
    w.write_u64(m.start_time_unix_nano);
    w.write_u8(m.agg_kind);
    w.write_u8(m.temporality);
    w.write_u8(m.agg_flags);
    w.write_u8(0); // reserved_0
    w.write_u16(static_cast<uint16_t>(m.allowed_attr_key_refs.size()));
    w.write_u16(static_cast<uint16_t>(m.metadata_attrs.size()));

    switch (m.agg_kind) {
    case AggKind::GAUGE:
    case AggKind::SUM:
        break;
    case AggKind::EXPLICIT_HISTOGRAM:
        if (m.boundaries.size() > 65535) {
            throw ProtocolError("Histogram boundary_count overflow");
        }
        w.write_u16(static_cast<uint16_t>(m.boundaries.size()));
        w.write_u16(0);
        for (size_t i = 0; i < m.boundaries.size(); ++i) {
            if (!std::isfinite(m.boundaries[i]) ||
                (i > 0 && !(m.boundaries[i] > m.boundaries[i - 1]))) {
                throw ProtocolError("Histogram boundaries must be finite and strictly increasing");
            }
            w.write_f64(m.boundaries[i]);
        }
        break;
    case AggKind::EXPONENTIAL_HISTOGRAM:
        if (!std::isfinite(m.zero_threshold) || m.zero_threshold < 0.0) {
            throw ProtocolError("ExponentialHistogram zero_threshold must be finite and >= 0");
        }
        w.write_u32(m.max_buckets);
        w.write_i32(m.max_scale);
        w.write_f64(m.zero_threshold);
        break;
    case AggKind::SUMMARY:
        if (m.quantiles.size() > 65535) {
            throw ProtocolError("Summary quantile_count overflow");
        }
        w.write_u16(static_cast<uint16_t>(m.quantiles.size()));
        w.write_u16(0);
        for (size_t i = 0; i < m.quantiles.size(); ++i) {
            if (!std::isfinite(m.quantiles[i]) ||
                !(m.quantiles[i] >= 0.0 && m.quantiles[i] <= 1.0) ||
                (i > 0 && !(m.quantiles[i] > m.quantiles[i - 1]))) {
                throw ProtocolError("Summary quantiles must be finite and strictly increasing in [0.0, 1.0]");
            }
            w.write_f64(m.quantiles[i]);
        }
        break;
    }

    for (uint32_t k : m.allowed_attr_key_refs) {
        w.write_u32(k);
    }
    for (const auto& a : m.metadata_attrs) {
        encode_tlv_attr(w, a, 0);
    }
    return wrap_dict_entry(DictKind::METRIC_REF, w.buf);
}

inline std::vector<uint8_t> encode_dict_attr_set(const AttributeSetEntry& aset) {
    if (aset.attributes.size() > 65535) {
        throw ProtocolError("AttributeSet attr_count overflow");
    }
    ByteWriter w;
    w.write_u16(static_cast<uint16_t>(aset.attributes.size()));
    w.write_u16(0); // reserved
    for (const auto& a : aset.attributes) {
        encode_tlv_attr(w, a, 0);
    }
    return wrap_dict_entry(DictKind::ATTRIBUTE_SET, w.buf);
}

inline DictEntry decode_dict_entry(const uint8_t* data, size_t len) {
    if (len < DICT_ENTRY_HEADER_SIZE) {
        throw ProtocolError("Dictionary entry shorter than 8 bytes");
    }
    uint32_t entry_len = get_u32_le(data + 0);
    uint8_t kind = data[4];
    uint8_t flags = data[5];
    uint16_t reserved = get_u16_le(data + 6);
    if (entry_len < DICT_ENTRY_HEADER_SIZE || entry_len > len) {
        throw ProtocolError("Invalid dictionary entry_len");
    }
    if (flags != 0 || reserved != 0) {
        throw ProtocolError("Non-zero flags or reserved in dictionary entry envelope");
    }
    DictEntry out;
    out.kind = kind;
    out.entry_len = entry_len;
    ByteReader r(data + DICT_ENTRY_HEADER_SIZE, entry_len - DICT_ENTRY_HEADER_SIZE);

    switch (kind) {
    case DictKind::STRING:
        out.string_val = r.read_utf8(r.remaining());
        break;
    case DictKind::RESOURCE: {
        out.resource.schema_url_ref = r.read_u32();
        out.resource.dropped_attributes_count = r.read_u32();
        uint16_t attr_count = r.read_u16();
        uint16_t entity_count = r.read_u16();
        if (static_cast<size_t>(attr_count) * 5 + static_cast<size_t>(entity_count) * 12 >
            r.remaining()) {
            throw ProtocolError("Truncated Resource dictionary entry");
        }
        out.resource.attributes.reserve(attr_count);
        for (uint16_t i = 0; i < attr_count; ++i) {
            out.resource.attributes.push_back(decode_tlv_attr(r, 0));
        }
        if (static_cast<size_t>(entity_count) * 12 > r.remaining()) {
            throw ProtocolError("Truncated Resource entity_refs");
        }
        out.resource.entity_refs.reserve(entity_count);
        for (uint16_t i = 0; i < entity_count; ++i) {
            EntityRefData e;
            e.schema_url_ref = r.read_u32();
            e.type_ref = r.read_u32();
            uint16_t id_cnt = r.read_u16();
            uint16_t desc_cnt = r.read_u16();
            if ((static_cast<size_t>(id_cnt) + static_cast<size_t>(desc_cnt)) * 4 > r.remaining()) {
                throw ProtocolError("Truncated EntityRef key refs");
            }
            e.id_key_refs.reserve(id_cnt);
            for (uint16_t j = 0; j < id_cnt; ++j) e.id_key_refs.push_back(r.read_u32());
            e.desc_key_refs.reserve(desc_cnt);
            for (uint16_t j = 0; j < desc_cnt; ++j) e.desc_key_refs.push_back(r.read_u32());
            out.resource.entity_refs.push_back(std::move(e));
        }
        break;
    }
    case DictKind::SCOPE: {
        out.scope.resource_ref = r.read_u32();
        out.scope.name_ref = r.read_u32();
        out.scope.version_ref = r.read_u32();
        out.scope.schema_url_ref = r.read_u32();
        out.scope.dropped_attributes_count = r.read_u32();
        uint16_t attr_count = r.read_u16();
        uint16_t res = r.read_u16();
        if (res != 0) throw ProtocolError("Non-zero reserved in Scope entry");
        if (static_cast<size_t>(attr_count) * 5 > r.remaining()) {
            throw ProtocolError("Truncated Scope attributes");
        }
        out.scope.attributes.reserve(attr_count);
        for (uint16_t i = 0; i < attr_count; ++i) {
            out.scope.attributes.push_back(decode_tlv_attr(r, 0));
        }
        break;
    }
    case DictKind::METRIC_REF: {
        auto& m = out.metric_ref;
        m.scope_ref = r.read_u32();
        m.name_ref = r.read_u32();
        m.description_ref = r.read_u32();
        m.unit_ref = r.read_u32();
        m.start_time_unix_nano = r.read_u64();
        m.agg_kind = r.read_u8();
        m.temporality = r.read_u8();
        m.agg_flags = r.read_u8();
        uint8_t res0 = r.read_u8();
        if (res0 != 0) throw ProtocolError("Non-zero reserved_0 in MetricRef");
        if ((m.agg_flags & ~AggFlags::KNOWN_MASK) != 0) {
            throw ProtocolError("Unknown agg_flags in MetricRef");
        }
        if (m.temporality > Temporality::CUMULATIVE) {
            throw ProtocolError("Invalid temporality in MetricRef");
        }
        uint16_t allowed_cnt = r.read_u16();
        uint16_t meta_cnt = r.read_u16();
        switch (m.agg_kind) {
        case AggKind::GAUGE:
        case AggKind::SUM:
            break;
        case AggKind::EXPLICIT_HISTOGRAM: {
            uint16_t bcnt = r.read_u16();
            if (r.read_u16() != 0) throw ProtocolError("Non-zero reserved in ExplicitHistogram");
            if (static_cast<size_t>(bcnt) * 8 > r.remaining()) {
                throw ProtocolError("Truncated ExplicitHistogram boundaries");
            }
            m.boundaries.reserve(bcnt);
            for (uint16_t i = 0; i < bcnt; ++i) {
                double b = r.read_f64();
                if (!std::isfinite(b) || (i > 0 && !(b > m.boundaries.back()))) {
                    throw ProtocolError("Non-finite or non-increasing histogram boundaries");
                }
                m.boundaries.push_back(b);
            }
            break;
        }
        case AggKind::EXPONENTIAL_HISTOGRAM:
            m.max_buckets = r.read_u32();
            m.max_scale = r.read_i32();
            m.zero_threshold = r.read_f64();
            if (!std::isfinite(m.zero_threshold) || m.zero_threshold < 0.0) {
                throw ProtocolError("Invalid ExponentialHistogram zero_threshold");
            }
            break;
        case AggKind::SUMMARY: {
            uint16_t qcnt = r.read_u16();
            if (r.read_u16() != 0) throw ProtocolError("Non-zero reserved in Summary");
            if (static_cast<size_t>(qcnt) * 8 > r.remaining()) {
                throw ProtocolError("Truncated Summary quantiles");
            }
            m.quantiles.reserve(qcnt);
            for (uint16_t i = 0; i < qcnt; ++i) {
                double q = r.read_f64();
                if (!std::isfinite(q) || !(q >= 0.0 && q <= 1.0) ||
                    (i > 0 && !(q > m.quantiles.back()))) {
                    throw ProtocolError("Invalid summary quantiles");
                }
                m.quantiles.push_back(q);
            }
            break;
        }
        default:
            throw ProtocolError("Invalid MetricRef agg_kind");
        }
        if (static_cast<size_t>(allowed_cnt) * 4 + static_cast<size_t>(meta_cnt) * 5 >
            r.remaining()) {
            throw ProtocolError("Truncated MetricRef trailing sections");
        }
        m.allowed_attr_key_refs.reserve(allowed_cnt);
        for (uint16_t i = 0; i < allowed_cnt; ++i) {
            m.allowed_attr_key_refs.push_back(r.read_u32());
        }
        if (static_cast<size_t>(meta_cnt) * 5 > r.remaining()) {
            throw ProtocolError("Truncated MetricRef metadata_attrs");
        }
        m.metadata_attrs.reserve(meta_cnt);
        for (uint16_t i = 0; i < meta_cnt; ++i) {
            m.metadata_attrs.push_back(decode_tlv_attr(r, 0));
        }
        break;
    }
    case DictKind::ATTRIBUTE_SET: {
        uint16_t attr_count = r.read_u16();
        if (r.read_u16() != 0) throw ProtocolError("Non-zero reserved in AttributeSet");
        if (static_cast<size_t>(attr_count) * 5 > r.remaining()) {
            throw ProtocolError("Truncated AttributeSet attributes");
        }
        out.attr_set.attributes.reserve(attr_count);
        for (uint16_t i = 0; i < attr_count; ++i) {
            out.attr_set.attributes.push_back(decode_tlv_attr(r, 0));
        }
        break;
    }
    default:
        throw ProtocolError("Unknown dictionary entry_kind");
    }
    if (r.remaining() != 0) {
        throw ProtocolError("Trailing bytes in dictionary entry");
    }
    return out;
}

// ============================================================================
// Frame Envelope Helper
// ============================================================================

inline std::vector<uint8_t> wrap_frame(uint8_t codec_id, uint8_t signal_kind,
                                       const std::vector<uint8_t>& payload) {
    size_t frame_len = FRAME_HEADER_SIZE + payload.size();
    size_t aligned_len = align_up(frame_len, 8);
    std::vector<uint8_t> out(aligned_len, 0);
    put_i32_le(out.data() + 0, static_cast<int32_t>(frame_len));
    out[4] = codec_id;
    out[5] = signal_kind;
    put_u16_le(out.data() + 6, 0); // frame_flags = 0
    if (!payload.empty()) {
        std::memcpy(out.data() + FRAME_HEADER_SIZE, payload.data(), payload.size());
    }
    return out;
}

struct FrameHeaderParsed {
    int32_t frame_len = 0;
    uint8_t codec_id = 0;
    uint8_t signal_kind = 0;
    uint16_t frame_flags = 0;
};

inline FrameHeaderParsed parse_frame_envelope(const uint8_t* data, size_t len,
                                              uint8_t expected_codec, uint8_t expected_signal) {
    if (len < FRAME_HEADER_SIZE) {
        throw ProtocolError("Frame shorter than 8-byte envelope");
    }
    FrameHeaderParsed fh;
    fh.frame_len = get_i32_le(data + 0);
    fh.codec_id = data[4];
    fh.signal_kind = data[5];
    fh.frame_flags = get_u16_le(data + 6);
    if (fh.frame_len < static_cast<int32_t>(FRAME_HEADER_SIZE) ||
        static_cast<size_t>(fh.frame_len) > len) {
        throw ProtocolError("Invalid frame_len in frame envelope");
    }
    if (fh.codec_id != expected_codec) {
        throw ProtocolError("Unexpected codec_id");
    }
    if (fh.signal_kind != expected_signal) {
        throw ProtocolError("Unexpected signal_kind");
    }
    if (fh.frame_flags != 0) {
        throw ProtocolError("Non-zero frame_flags");
    }
    return fh;
}

// ============================================================================
// Codec 0x01 — Measurement (Vectors 4a & 4b)
// ============================================================================

struct MeasurementData {
    uint32_t metric_ref = 0;
    uint64_t time_unix_nano = 0;
    bool is_double = false;
    int64_t int_value = 0;
    double double_value = 0.0;
    bool no_recorded_value = false;
    std::optional<uint32_t> attr_set_ref;
    std::optional<SpanContext> span_context;
    std::vector<TlvAttr> attributes;
};

inline std::vector<uint8_t> encode_measurement_payload(const MeasurementData& m) {
    if (m.attributes.size() > 255) {
        throw ProtocolError("Codec 0x01 Measurement attr_count exceeds 255");
    }
    uint8_t flags = 0;
    if (m.is_double) flags |= MeasFlags::VAL_IS_DOUBLE;
    if (m.span_context.has_value()) flags |= MeasFlags::HAS_SPAN_CTX;
    if (m.attr_set_ref.has_value()) flags |= MeasFlags::HAS_ATTR_SET_REF;
    if (m.no_recorded_value) flags |= MeasFlags::NO_RECORDED_VALUE;

    ByteWriter w;
    w.reserve(64);
    w.write_u8(flags);
    w.write_u8(static_cast<uint8_t>(m.attributes.size()));
    w.write_u16(0); // reserved
    w.write_u32(m.metric_ref);
    w.write_u64(m.time_unix_nano);
    if (m.is_double) {
        w.write_f64(m.double_value);
    } else {
        w.write_i64(m.int_value);
    }
    if (m.attr_set_ref.has_value()) {
        w.write_u32(*m.attr_set_ref);
    }
    if (m.span_context.has_value()) {
        w.write_span_context(*m.span_context);
    }
    for (const auto& a : m.attributes) {
        encode_tlv_attr(w, a, 0);
    }
    return w.buf;
}

inline std::vector<uint8_t> encode_measurement_frame(const MeasurementData& m) {
    return wrap_frame(CodecId::COMPACT_BINARY, SignalKind::METRICS, encode_measurement_payload(m));
}

inline MeasurementData decode_measurement_payload(const uint8_t* payload, size_t len) {
    ByteReader r(payload, len);
    uint8_t flags = r.read_u8();
    if ((flags & ~MeasFlags::KNOWN_MASK) != 0) {
        throw ProtocolError("Unknown meas_flags bits");
    }
    uint8_t attr_count = r.read_u8();
    if (r.read_u16() != 0) {
        throw ProtocolError("Non-zero reserved in Measurement");
    }
    MeasurementData m;
    m.metric_ref = r.read_u32();
    m.time_unix_nano = r.read_u64();
    m.is_double = (flags & MeasFlags::VAL_IS_DOUBLE) != 0;
    m.no_recorded_value = (flags & MeasFlags::NO_RECORDED_VALUE) != 0;
    if (m.is_double) {
        m.double_value = r.read_f64();
    } else {
        m.int_value = r.read_i64();
    }
    if ((flags & MeasFlags::HAS_ATTR_SET_REF) != 0) {
        m.attr_set_ref = r.read_u32();
    }
    if ((flags & MeasFlags::HAS_SPAN_CTX) != 0) {
        m.span_context = r.read_span_context();
    }
    if (static_cast<size_t>(attr_count) * 5 > r.remaining()) {
        throw ProtocolError("Truncated Measurement attributes");
    }
    m.attributes.reserve(attr_count);
    for (uint8_t i = 0; i < attr_count; ++i) {
        m.attributes.push_back(decode_tlv_attr(r, 0));
    }
    if (r.remaining() != 0) {
        throw ProtocolError("Trailing bytes in Measurement payload");
    }
    return m;
}

inline MeasurementData decode_measurement_frame(const uint8_t* data, size_t len) {
    auto fh = parse_frame_envelope(data, len, CodecId::COMPACT_BINARY, SignalKind::METRICS);
    return decode_measurement_payload(data + FRAME_HEADER_SIZE,
                                      static_cast<size_t>(fh.frame_len) - FRAME_HEADER_SIZE);
}

// ============================================================================
// Codec 0x01 — SpanEvent (All 7 Kinds, Vectors 5a, 5b, 5c)
// ============================================================================

struct LinkRecordData {
    std::array<uint8_t, 16> trace_id{};
    std::array<uint8_t, 8> span_id{};
    uint32_t flags = 0;
    uint32_t dropped_attributes_count = 0;
    std::string trace_state;
    std::vector<TlvAttr> attributes;
};

struct SpanEventData {
    uint8_t event_kind = SpanEventKind::START_SPAN;
    uint32_t scope_ref = 0;
    std::array<uint8_t, 16> trace_id{};
    std::array<uint8_t, 8> span_id{};
    uint64_t timestamp_ns = 0;

    // StartSpan
    uint8_t span_kind = 0;
    uint32_t flags = 0;
    std::optional<std::array<uint8_t, 8>> parent_span_id;
    std::optional<std::string> trace_state;

    // Shared name (StartSpan / ChangeSpanName / AddEvent)
    std::string name;

    // Status (EndSpan / SetStatus)
    uint8_t status_code = 0;
    std::optional<std::string> status_message;

    // Dropped counts
    std::optional<uint32_t> dropped_attributes_count;
    bool has_end_dropped_counts = false;
    uint32_t end_dropped_attributes_count = 0;
    uint32_t end_dropped_events_count = 0;
    uint32_t end_dropped_links_count = 0;

    // Attributes (StartSpan / UpdateAttributes / AddEvent)
    std::vector<TlvAttr> attributes;

    // Links (AddLink)
    std::vector<LinkRecordData> links;
};

inline std::vector<uint8_t> encode_span_event_payload(const SpanEventData& ev) {
    uint8_t presence_mask = 0;
    uint16_t item_count = 0;

    switch (ev.event_kind) {
    case SpanEventKind::START_SPAN:
        if (ev.span_kind > 5) throw ProtocolError("Invalid span_kind");
        if (ev.parent_span_id.has_value()) presence_mask |= StartSpanMask::HAS_PARENT_SPAN_ID;
        if (ev.trace_state.has_value()) presence_mask |= StartSpanMask::HAS_TRACE_STATE;
        if (ev.dropped_attributes_count.has_value()) presence_mask |= StartSpanMask::HAS_DROPPED_ATTRS;
        if (ev.attributes.size() > 65535) throw ProtocolError("StartSpan attr_count overflow");
        item_count = static_cast<uint16_t>(ev.attributes.size());
        break;
    case SpanEventKind::END_SPAN:
        if (ev.status_code > 2) throw ProtocolError("Invalid status_code");
        if (ev.status_message.has_value()) presence_mask |= EndSpanMask::HAS_STATUS_MSG;
        if (ev.has_end_dropped_counts) presence_mask |= EndSpanMask::HAS_DROPPED_COUNTS;
        item_count = 0;
        break;
    case SpanEventKind::CHANGE_SPAN_NAME:
        presence_mask = 0;
        item_count = 0;
        break;
    case SpanEventKind::UPDATE_ATTRIBUTES:
        if (ev.dropped_attributes_count.has_value()) presence_mask |= 0x01;
        if (ev.attributes.size() > 65535) throw ProtocolError("UpdateAttributes attr_count overflow");
        item_count = static_cast<uint16_t>(ev.attributes.size());
        break;
    case SpanEventKind::ADD_LINK:
        if (ev.links.empty() || ev.links.size() > 65535) {
            throw ProtocolError("AddLink link_count must be 1..65535");
        }
        presence_mask = 0;
        item_count = static_cast<uint16_t>(ev.links.size());
        break;
    case SpanEventKind::SET_STATUS:
        if (ev.status_code > 2) throw ProtocolError("Invalid status_code");
        if (ev.status_message.has_value()) presence_mask |= 0x01;
        item_count = 0;
        break;
    case SpanEventKind::ADD_EVENT:
        if (ev.dropped_attributes_count.has_value()) presence_mask |= 0x01;
        if (ev.attributes.size() > 65535) throw ProtocolError("AddEvent attr_count overflow");
        item_count = static_cast<uint16_t>(ev.attributes.size());
        break;
    default:
        throw ProtocolError("Invalid SpanEvent event_kind");
    }

    ByteWriter w;
    w.reserve(96);
    // Common 40 B header
    w.write_u8(ev.event_kind);
    w.write_u8(presence_mask);
    w.write_u16(item_count);
    w.write_u32(ev.scope_ref);
    w.write_bytes(ev.trace_id.data(), 16);
    w.write_bytes(ev.span_id.data(), 8);
    w.write_u64(ev.timestamp_ns);

    switch (ev.event_kind) {
    case SpanEventKind::START_SPAN:
        w.write_u8(ev.span_kind);
        w.write_zeros(3);
        w.write_u32(ev.flags);
        if (ev.parent_span_id.has_value()) {
            w.write_bytes(ev.parent_span_id->data(), 8);
        }
        if (ev.dropped_attributes_count.has_value()) {
            w.write_u32(*ev.dropped_attributes_count);
        }
        w.write_lp_str(ev.name);
        if (ev.trace_state.has_value()) {
            w.write_lp_str(*ev.trace_state);
        }
        for (const auto& a : ev.attributes) {
            encode_tlv_attr(w, a, 0);
        }
        break;
    case SpanEventKind::END_SPAN:
        w.write_u8(ev.status_code);
        w.write_zeros(3);
        if (ev.has_end_dropped_counts) {
            w.write_u32(ev.end_dropped_attributes_count);
            w.write_u32(ev.end_dropped_events_count);
            w.write_u32(ev.end_dropped_links_count);
        }
        if (ev.status_message.has_value()) {
            w.write_lp_str(*ev.status_message);
        }
        break;
    case SpanEventKind::CHANGE_SPAN_NAME:
        w.write_lp_str(ev.name);
        break;
    case SpanEventKind::UPDATE_ATTRIBUTES:
        if (ev.dropped_attributes_count.has_value()) {
            w.write_u32(*ev.dropped_attributes_count);
        }
        for (const auto& a : ev.attributes) {
            encode_tlv_attr(w, a, 0);
        }
        break;
    case SpanEventKind::ADD_LINK:
        for (const auto& lk : ev.links) {
            if (lk.attributes.size() > 65535 || lk.trace_state.size() > 65535) {
                throw ProtocolError("LinkRecord field overflow");
            }
            w.write_bytes(lk.trace_id.data(), 16);
            w.write_bytes(lk.span_id.data(), 8);
            w.write_u32(lk.flags);
            w.write_u32(lk.dropped_attributes_count);
            w.write_u16(static_cast<uint16_t>(lk.attributes.size()));
            w.write_u16(static_cast<uint16_t>(lk.trace_state.size()));
            w.write_bytes(reinterpret_cast<const uint8_t*>(lk.trace_state.data()),
                          lk.trace_state.size());
            for (const auto& a : lk.attributes) {
                encode_tlv_attr(w, a, 0);
            }
        }
        break;
    case SpanEventKind::SET_STATUS:
        w.write_u8(ev.status_code);
        w.write_zeros(3);
        if (ev.status_message.has_value()) {
            w.write_lp_str(*ev.status_message);
        }
        break;
    case SpanEventKind::ADD_EVENT:
        if (ev.dropped_attributes_count.has_value()) {
            w.write_u32(*ev.dropped_attributes_count);
        }
        w.write_lp_str(ev.name);
        for (const auto& a : ev.attributes) {
            encode_tlv_attr(w, a, 0);
        }
        break;
    }

    return w.buf;
}

inline std::vector<uint8_t> encode_span_event_frame(const SpanEventData& ev) {
    return wrap_frame(CodecId::COMPACT_BINARY, SignalKind::TRACES, encode_span_event_payload(ev));
}

inline SpanEventData decode_span_event_payload(const uint8_t* payload, size_t len) {
    ByteReader r(payload, len);
    SpanEventData ev;
    ev.event_kind = r.read_u8();
    uint8_t presence_mask = r.read_u8();
    uint16_t item_count = r.read_u16();
    ev.scope_ref = r.read_u32();
    r.read_exact(ev.trace_id.data(), 16);
    r.read_exact(ev.span_id.data(), 8);
    ev.timestamp_ns = r.read_u64();

    switch (ev.event_kind) {
    case SpanEventKind::START_SPAN: {
        if ((presence_mask & ~StartSpanMask::KNOWN_MASK) != 0) {
            throw ProtocolError("Unknown StartSpan presence_mask bits");
        }
        ev.span_kind = r.read_u8();
        if (ev.span_kind > 5) throw ProtocolError("Invalid span_kind");
        uint8_t res[3];
        r.read_exact(res, 3);
        if (res[0] != 0 || res[1] != 0 || res[2] != 0) {
            throw ProtocolError("Non-zero reserved in StartSpan");
        }
        ev.flags = r.read_u32();
        if ((presence_mask & StartSpanMask::HAS_PARENT_SPAN_ID) != 0) {
            std::array<uint8_t, 8> p{};
            r.read_exact(p.data(), 8);
            ev.parent_span_id = p;
        }
        if ((presence_mask & StartSpanMask::HAS_DROPPED_ATTRS) != 0) {
            ev.dropped_attributes_count = r.read_u32();
        }
        ev.name = r.read_lp_str();
        if ((presence_mask & StartSpanMask::HAS_TRACE_STATE) != 0) {
            ev.trace_state = r.read_lp_str();
        }
        if (static_cast<size_t>(item_count) * 5 > r.remaining()) {
            throw ProtocolError("Truncated StartSpan attributes");
        }
        ev.attributes.reserve(item_count);
        for (uint16_t i = 0; i < item_count; ++i) {
            ev.attributes.push_back(decode_tlv_attr(r, 0));
        }
        break;
    }
    case SpanEventKind::END_SPAN: {
        if ((presence_mask & ~EndSpanMask::KNOWN_MASK) != 0 || item_count != 0) {
            throw ProtocolError("Invalid EndSpan mask or item_count");
        }
        ev.status_code = r.read_u8();
        if (ev.status_code > 2) throw ProtocolError("Invalid status_code");
        uint8_t res[3];
        r.read_exact(res, 3);
        if (res[0] != 0 || res[1] != 0 || res[2] != 0) {
            throw ProtocolError("Non-zero reserved in EndSpan");
        }
        if ((presence_mask & EndSpanMask::HAS_DROPPED_COUNTS) != 0) {
            ev.has_end_dropped_counts = true;
            ev.end_dropped_attributes_count = r.read_u32();
            ev.end_dropped_events_count = r.read_u32();
            ev.end_dropped_links_count = r.read_u32();
        }
        if ((presence_mask & EndSpanMask::HAS_STATUS_MSG) != 0) {
            ev.status_message = r.read_lp_str();
        }
        break;
    }
    case SpanEventKind::CHANGE_SPAN_NAME:
        if (presence_mask != 0 || item_count != 0) {
            throw ProtocolError("Invalid ChangeSpanName header");
        }
        ev.name = r.read_lp_str();
        break;
    case SpanEventKind::UPDATE_ATTRIBUTES:
        if ((presence_mask & ~0x01u) != 0) {
            throw ProtocolError("Invalid UpdateAttributes presence_mask");
        }
        if ((presence_mask & 0x01u) != 0) {
            ev.dropped_attributes_count = r.read_u32();
        }
        if (static_cast<size_t>(item_count) * 5 > r.remaining()) {
            throw ProtocolError("Truncated UpdateAttributes");
        }
        ev.attributes.reserve(item_count);
        for (uint16_t i = 0; i < item_count; ++i) {
            ev.attributes.push_back(decode_tlv_attr(r, 0));
        }
        break;
    case SpanEventKind::ADD_LINK:
        if (presence_mask != 0 || item_count == 0) {
            throw ProtocolError("Invalid AddLink header");
        }
        if (static_cast<size_t>(item_count) * 36 > r.remaining()) {
            throw ProtocolError("Truncated AddLink records");
        }
        ev.links.reserve(item_count);
        for (uint16_t i = 0; i < item_count; ++i) {
            LinkRecordData lk;
            r.read_exact(lk.trace_id.data(), 16);
            r.read_exact(lk.span_id.data(), 8);
            lk.flags = r.read_u32();
            lk.dropped_attributes_count = r.read_u32();
            uint16_t lattrs = r.read_u16();
            uint16_t tslen = r.read_u16();
            lk.trace_state = r.read_utf8(tslen);
            if (static_cast<size_t>(lattrs) * 5 > r.remaining()) {
                throw ProtocolError("Truncated AddLink attributes");
            }
            lk.attributes.reserve(lattrs);
            for (uint16_t j = 0; j < lattrs; ++j) {
                lk.attributes.push_back(decode_tlv_attr(r, 0));
            }
            ev.links.push_back(std::move(lk));
        }
        break;
    case SpanEventKind::SET_STATUS: {
        if ((presence_mask & ~0x01u) != 0 || item_count != 0) {
            throw ProtocolError("Invalid SetStatus header");
        }
        ev.status_code = r.read_u8();
        if (ev.status_code > 2) throw ProtocolError("Invalid status_code");
        uint8_t res[3];
        r.read_exact(res, 3);
        if (res[0] != 0 || res[1] != 0 || res[2] != 0) {
            throw ProtocolError("Non-zero reserved in SetStatus");
        }
        if ((presence_mask & 0x01u) != 0) {
            ev.status_message = r.read_lp_str();
        }
        break;
    }
    case SpanEventKind::ADD_EVENT:
        if ((presence_mask & ~0x01u) != 0) {
            throw ProtocolError("Invalid AddEvent presence_mask");
        }
        if ((presence_mask & 0x01u) != 0) {
            ev.dropped_attributes_count = r.read_u32();
        }
        ev.name = r.read_lp_str();
        if (static_cast<size_t>(item_count) * 5 > r.remaining()) {
            throw ProtocolError("Truncated AddEvent attributes");
        }
        ev.attributes.reserve(item_count);
        for (uint16_t i = 0; i < item_count; ++i) {
            ev.attributes.push_back(decode_tlv_attr(r, 0));
        }
        break;
    default:
        throw ProtocolError("Unknown SpanEvent event_kind");
    }

    if (r.remaining() != 0) {
        throw ProtocolError("Trailing bytes in SpanEvent payload");
    }
    return ev;
}

inline SpanEventData decode_span_event_frame(const uint8_t* data, size_t len) {
    auto fh = parse_frame_envelope(data, len, CodecId::COMPACT_BINARY, SignalKind::TRACES);
    return decode_span_event_payload(data + FRAME_HEADER_SIZE,
                                     static_cast<size_t>(fh.frame_len) - FRAME_HEADER_SIZE);
}

// ============================================================================
// Codec 0x01 — LogEvent (Vector 6)
// ============================================================================

struct LogEventData {
    uint8_t severity_number = 0;
    uint32_t scope_ref = 0;
    uint64_t time_unix_nano = 0;
    std::optional<uint64_t> observed_time_unix_nano;
    std::optional<uint32_t> event_name_ref;
    std::optional<uint32_t> dropped_attributes_count;
    std::optional<SpanContext> span_context;
    std::optional<std::string> severity_text;
    std::optional<AnyValue> body;
    std::vector<TlvAttr> attributes;
};

inline std::vector<uint8_t> encode_log_event_payload(const LogEventData& log) {
    if (log.severity_number > 24) {
        throw ProtocolError("Invalid LogEvent severity_number");
    }
    if (log.attributes.size() > 65535) {
        throw ProtocolError("LogEvent attr_count overflow");
    }
    uint8_t mask = 0;
    if (log.observed_time_unix_nano.has_value()) mask |= LogPresenceMask::HAS_OBSERVED_TS;
    if (log.event_name_ref.has_value()) mask |= LogPresenceMask::HAS_EVENT_NAME;
    if (log.severity_text.has_value()) mask |= LogPresenceMask::HAS_SEVERITY_TEXT;
    if (log.span_context.has_value()) mask |= LogPresenceMask::HAS_SPAN_CTX;
    if (log.body.has_value()) mask |= LogPresenceMask::HAS_BODY;
    if (log.dropped_attributes_count.has_value()) mask |= LogPresenceMask::HAS_DROPPED_ATTRS;

    ByteWriter w;
    w.reserve(96);
    w.write_u8(mask);
    w.write_u8(log.severity_number);
    w.write_u16(static_cast<uint16_t>(log.attributes.size()));
    w.write_u32(log.scope_ref);
    w.write_u64(log.time_unix_nano);

    // Strict trailer order (Section 8.1.C)
    if (log.observed_time_unix_nano.has_value()) {
        w.write_u64(*log.observed_time_unix_nano);
    }
    if (log.event_name_ref.has_value()) {
        w.write_u32(*log.event_name_ref);
    }
    if (log.dropped_attributes_count.has_value()) {
        w.write_u32(*log.dropped_attributes_count);
    }
    if (log.span_context.has_value()) {
        w.write_span_context(*log.span_context);
    }
    if (log.severity_text.has_value()) {
        w.write_lp_str(*log.severity_text);
    }
    if (log.body.has_value()) {
        encode_any_value(w, *log.body, 0);
    }
    for (const auto& a : log.attributes) {
        encode_tlv_attr(w, a, 0);
    }
    return w.buf;
}

inline std::vector<uint8_t> encode_log_event_frame(const LogEventData& log) {
    return wrap_frame(CodecId::COMPACT_BINARY, SignalKind::LOGS, encode_log_event_payload(log));
}

inline LogEventData decode_log_event_payload(const uint8_t* payload, size_t len) {
    ByteReader r(payload, len);
    uint8_t mask = r.read_u8();
    if ((mask & ~LogPresenceMask::KNOWN_MASK) != 0) {
        throw ProtocolError("Unknown LogEvent presence_mask bits");
    }
    LogEventData log;
    log.severity_number = r.read_u8();
    if (log.severity_number > 24) {
        throw ProtocolError("Invalid LogEvent severity_number");
    }
    uint16_t attr_count = r.read_u16();
    log.scope_ref = r.read_u32();
    log.time_unix_nano = r.read_u64();

    if ((mask & LogPresenceMask::HAS_OBSERVED_TS) != 0) {
        log.observed_time_unix_nano = r.read_u64();
    }
    if ((mask & LogPresenceMask::HAS_EVENT_NAME) != 0) {
        log.event_name_ref = r.read_u32();
    }
    if ((mask & LogPresenceMask::HAS_DROPPED_ATTRS) != 0) {
        log.dropped_attributes_count = r.read_u32();
    }
    if ((mask & LogPresenceMask::HAS_SPAN_CTX) != 0) {
        log.span_context = r.read_span_context();
    }
    if ((mask & LogPresenceMask::HAS_SEVERITY_TEXT) != 0) {
        log.severity_text = r.read_lp_str();
    }
    if ((mask & LogPresenceMask::HAS_BODY) != 0) {
        log.body = decode_any_value(r, 0);
    }
    if (static_cast<size_t>(attr_count) * 5 > r.remaining()) {
        throw ProtocolError("Truncated LogEvent attributes");
    }
    log.attributes.reserve(attr_count);
    for (uint16_t i = 0; i < attr_count; ++i) {
        log.attributes.push_back(decode_tlv_attr(r, 0));
    }
    if (r.remaining() != 0) {
        throw ProtocolError("Trailing bytes in LogEvent payload");
    }
    return log;
}

inline LogEventData decode_log_event_frame(const uint8_t* data, size_t len) {
    auto fh = parse_frame_envelope(data, len, CodecId::COMPACT_BINARY, SignalKind::LOGS);
    return decode_log_event_payload(data + FRAME_HEADER_SIZE,
                                    static_cast<size_t>(fh.frame_len) - FRAME_HEADER_SIZE);
}

// ============================================================================
// Codec 0x02 — Columnar SoA Metrics (Vector 7)
// ============================================================================

struct SoaMetricRow {
    uint32_t metric_ref = 0;
    uint64_t time_unix_nano = 0;
    bool is_double = false;
    int64_t int_value = 0;
    double double_value = 0.0;
    bool no_recorded_value = false;
    uint32_t attr_set_ref = 0;
    std::optional<SpanContext> exemplar;
    std::vector<TlvAttr> attributes;
};

struct SoaMetricsBatch {
    std::vector<SoaMetricRow> rows;
};

inline void encode_soa_metrics_payload_into(const std::vector<SoaMetricRow>& rows,
                                            ByteWriter& w,
                                            uint32_t max_frame_size = MAX_SOA_FRAME_SIZE) {
    if (rows.empty() || rows.size() > MAX_SOA_ROWS) {
        throw ProtocolError("SoA row_count must be in 1..256");
    }
    uint32_t effective_max = std::min(max_frame_size, MAX_SOA_FRAME_SIZE);
    uint16_t row_count = static_cast<uint16_t>(rows.size());

    // Determine batch flags
    uint32_t first_ref = rows[0].metric_ref;
    bool uniform_ref = true;
    uint64_t min_ts = rows[0].time_unix_nano;
    uint64_t max_ts = rows[0].time_unix_nano;
    bool has_attr_sets = false;
    bool has_aux = false;
    size_t total_attrs_check = 0;

    for (const auto& row : rows) {
        if (row.metric_ref != first_ref) uniform_ref = false;
        if (row.time_unix_nano < min_ts) min_ts = row.time_unix_nano;
        if (row.time_unix_nano > max_ts) max_ts = row.time_unix_nano;
        if (row.attr_set_ref != 0) has_attr_sets = true;
        if (row.exemplar.has_value()) has_aux = true;
        total_attrs_check += row.attributes.size();
    }
    if (total_attrs_check > MAX_SOA_ATTRS) {
        throw ProtocolError("SoA total_attrs exceeds 4096");
    }

    bool delta_ts = (max_ts - min_ts) <= std::numeric_limits<uint32_t>::max();
    uint64_t base_ts = delta_ts ? min_ts : 0;

    uint16_t batch_flags = 0;
    if (delta_ts) batch_flags |= BatchFlags::DELTA_TS_U32;
    if (uniform_ref) batch_flags |= BatchFlags::UNIFORM_REF;
    if (has_aux) batch_flags |= BatchFlags::HAS_AUX;
    if (has_attr_sets) batch_flags |= BatchFlags::HAS_ATTR_SETS;

    // Reserve 32 B Batch Header, then emit core columns with exact natural alignment
    w.buf.clear();
    if (w.buf.capacity() < 512) w.reserve(512);
    w.write_zeros(32);

    // 1. values[row_count]: u64[] (align 8; cursor is 32)
    w.align_to(8);
    for (const auto& row : rows) {
        if (row.is_double) {
            w.write_f64(row.double_value);
        } else {
            w.write_i64(row.int_value);
        }
    }

    // 2. timestamps[row_count]: u32[] (align 4) if DELTA_TS_U32 else u64[] (align 8)
    if (delta_ts) {
        w.align_to(4);
        for (const auto& row : rows) {
            w.write_u32(static_cast<uint32_t>(row.time_unix_nano - base_ts));
        }
    } else {
        w.align_to(8);
        for (const auto& row : rows) {
            w.write_u64(row.time_unix_nano);
        }
    }

    // 3. metric_refs[row_count]: u32[] (align 4; omitted if UNIFORM_REF == 1)
    if (!uniform_ref) {
        w.align_to(4);
        for (const auto& row : rows) {
            w.write_u32(row.metric_ref);
        }
    }

    // 4. attr_set_refs[row_count]: u32[] (align 4; omitted if HAS_ATTR_SETS == 0)
    if (has_attr_sets) {
        w.align_to(4);
        for (const auto& row : rows) {
            w.write_u32(row.attr_set_ref);
        }
    }

    // 5. row_flags[row_count]: u8[] (align 1)
    for (const auto& row : rows) {
        uint8_t rf = 0;
        if (row.is_double) rf |= SoaMetricRowFlags::VAL_IS_DOUBLE;
        if (row.exemplar.has_value()) rf |= SoaMetricRowFlags::HAS_EXEMPLAR;
        if (row.no_recorded_value) rf |= SoaMetricRowFlags::NO_RECORDED_VALUE;
        if (row.attr_set_ref != 0) rf |= SoaMetricRowFlags::USES_ATTR_SET;
        w.write_u8(rf);
    }

    // 6. Shared CSR Attribute & Arena Section (Section 8.2.C) — zero alloc when total_attrs == 0!
    uint16_t wide_val_count = 0;
    uint16_t string_arena_bytes = 0;
    uint16_t bytes_arena_bytes = 0;
    if (total_attrs_check > 0) {
        std::vector<uint64_t> wide_vals;
        std::vector<uint32_t> attr_key_refs;
        std::vector<uint32_t> attr_val_u32;
        std::vector<uint16_t> attr_offsets;
        std::vector<uint8_t> attr_val_tags;
        std::vector<uint8_t> string_arena;
        std::vector<uint8_t> bytes_arena;
        std::unordered_map<std::string, uint32_t> str_dedup;

        auto intern_batch_string = [&](const std::string& s) -> uint32_t {
            auto it = str_dedup.find(s);
            if (it != str_dedup.end()) return it->second;
            if (string_arena.size() + s.size() > 65535 || s.size() > 65535) {
                throw ProtocolError("SoA string_arena overflow");
            }
            uint16_t off = static_cast<uint16_t>(string_arena.size());
            uint16_t slen = static_cast<uint16_t>(s.size());
            string_arena.insert(string_arena.end(), s.begin(), s.end());
            uint32_t packed = static_cast<uint32_t>(off) | (static_cast<uint32_t>(slen) << 16);
            str_dedup.emplace(s, packed);
            return packed;
        };

        auto append_bytes_arena = [&](const uint8_t* ptr, size_t len) -> uint32_t {
            if (bytes_arena.size() + len > 65535 || len > 65535) {
                throw ProtocolError("SoA bytes_arena overflow");
            }
            uint16_t off = static_cast<uint16_t>(bytes_arena.size());
            uint16_t blen = static_cast<uint16_t>(len);
            bytes_arena.insert(bytes_arena.end(), ptr, ptr + len);
            return static_cast<uint32_t>(off) | (static_cast<uint32_t>(blen) << 16);
        };

        attr_key_refs.reserve(total_attrs_check);
        attr_val_u32.reserve(total_attrs_check);
        attr_val_tags.reserve(total_attrs_check);
        attr_offsets.reserve(row_count + 1);
        attr_offsets.push_back(0);
        for (const auto& row : rows) {
            for (const auto& a : row.attributes) {
                if (a.key_ref > std::numeric_limits<uint32_t>::max()) {
                    throw ProtocolError("SoA attr_key_ref exceeds u32");
                }
                attr_key_refs.push_back(static_cast<uint32_t>(a.key_ref));
                const auto& v = a.value;
                switch (v.kind) {
                case ValKind::EMPTY:
                    attr_val_tags.push_back(0);
                    attr_val_u32.push_back(0);
                    break;
                case ValKind::STRING:
                    attr_val_tags.push_back(1);
                    attr_val_u32.push_back(intern_batch_string(v.str_val));
                    break;
                case ValKind::BOOL_FALSE:
                    attr_val_tags.push_back(2);
                    attr_val_u32.push_back(0);
                    break;
                case ValKind::BOOL_TRUE:
                    attr_val_tags.push_back(3);
                    attr_val_u32.push_back(0);
                    break;
                case ValKind::INT32:
                    attr_val_tags.push_back(4);
                    attr_val_u32.push_back(static_cast<uint32_t>(static_cast<int32_t>(v.int_val)));
                    break;
                case ValKind::INT64: {
                    if (wide_vals.size() >= 65535) throw ProtocolError("SoA wide_vals overflow");
                    uint32_t idx = static_cast<uint32_t>(wide_vals.size());
                    wide_vals.push_back(static_cast<uint64_t>(v.int_val));
                    attr_val_tags.push_back(5);
                    attr_val_u32.push_back(idx);
                    break;
                }
                case ValKind::DOUBLE: {
                    if (wide_vals.size() >= 65535) throw ProtocolError("SoA wide_vals overflow");
                    uint32_t idx = static_cast<uint32_t>(wide_vals.size());
                    wide_vals.push_back(std::bit_cast<uint64_t>(v.double_val));
                    attr_val_tags.push_back(6);
                    attr_val_u32.push_back(idx);
                    break;
                }
                case ValKind::BYTES:
                    attr_val_tags.push_back(7);
                    attr_val_u32.push_back(append_bytes_arena(v.bytes_val.data(), v.bytes_val.size()));
                    break;
                case ValKind::VALUE_REF32:
                    attr_val_tags.push_back(8);
                    attr_val_u32.push_back(static_cast<uint32_t>(v.ref_val));
                    break;
                case ValKind::VALUE_REF64: {
                    if (wide_vals.size() >= 65535) throw ProtocolError("SoA wide_vals overflow");
                    uint32_t idx = static_cast<uint32_t>(wide_vals.size());
                    wide_vals.push_back(v.ref_val);
                    attr_val_tags.push_back(9);
                    attr_val_u32.push_back(idx);
                    break;
                }
                case ValKind::ARRAY:
                case ValKind::KVLIST: {
                    ByteWriter nested;
                    encode_any_value(nested, v, 0);
                    attr_val_tags.push_back(10);
                    attr_val_u32.push_back(append_bytes_arena(nested.buf.data(), nested.buf.size()));
                    break;
                }
                default:
                    throw ProtocolError("Invalid attribute value kind in SoA Metrics");
                }
            }
            attr_offsets.push_back(static_cast<uint16_t>(attr_key_refs.size()));
        }

        wide_val_count = static_cast<uint16_t>(wide_vals.size());
        string_arena_bytes = static_cast<uint16_t>(string_arena.size());
        bytes_arena_bytes = static_cast<uint16_t>(bytes_arena.size());

        if (!wide_vals.empty()) {
            w.align_to(8);
            for (uint64_t wv : wide_vals) w.write_u64(wv);
        }
        w.align_to(4);
        for (uint32_t kr : attr_key_refs) w.write_u32(kr);
        w.align_to(4);
        for (uint32_t vu : attr_val_u32) w.write_u32(vu);
        w.align_to(2);
        for (uint16_t ao : attr_offsets) w.write_u16(ao);
        for (uint8_t vt : attr_val_tags) w.write_u8(vt);
        if (!string_arena.empty()) {
            w.write_bytes(string_arena.data(), string_arena.size());
        }
        if (!bytes_arena.empty()) {
            w.write_bytes(bytes_arena.data(), bytes_arena.size());
        }
    }

    // 7. Sparse Aux Section — Exemplars (align 4; iff HAS_AUX == 1)
    uint32_t aux_offset = 0;
    if (has_aux) {
        w.align_to(4);
        aux_offset = static_cast<uint32_t>(w.size());
        uint16_t ex_count = 0;
        for (const auto& row : rows) {
            if (row.exemplar.has_value()) ++ex_count;
        }
        w.write_u16(ex_count);
        w.write_u16(0); // reserved
        for (uint16_t i = 0; i < row_count; ++i) {
            if (rows[i].exemplar.has_value()) {
                w.write_u16(i);
                w.write_u16(0); // reserved
                w.write_span_context(*rows[i].exemplar);
            }
        }
    }

    // Enforce hard framed size cap: 8 + payload_len <= effective_max <= 8192
    if (FRAME_HEADER_SIZE + w.size() > effective_max) {
        throw ProtocolError("SoA Metrics frame exceeds max_frame_size");
    }

    // Patch 32 B Batch Header
    put_u16_le(w.buf.data() + 0, row_count);
    put_u16_le(w.buf.data() + 2, batch_flags);
    put_u32_le(w.buf.data() + 4, uniform_ref ? first_ref : 0u);
    put_u64_le(w.buf.data() + 8, base_ts);
    put_u16_le(w.buf.data() + 16, static_cast<uint16_t>(total_attrs_check));
    put_u16_le(w.buf.data() + 18, wide_val_count);
    put_u16_le(w.buf.data() + 20, string_arena_bytes);
    put_u16_le(w.buf.data() + 22, bytes_arena_bytes);
    put_u32_le(w.buf.data() + 24, aux_offset);
    put_u32_le(w.buf.data() + 28, 0u); // reserved
}

inline std::vector<uint8_t> encode_soa_metrics_payload(const std::vector<SoaMetricRow>& rows,
                                                       uint32_t max_frame_size = MAX_SOA_FRAME_SIZE) {
    ByteWriter w;
    encode_soa_metrics_payload_into(rows, w, max_frame_size);
    return w.buf;
}

inline std::vector<uint8_t> encode_soa_metrics_frame(const std::vector<SoaMetricRow>& rows,
                                                     uint32_t max_frame_size = MAX_SOA_FRAME_SIZE) {
    return wrap_frame(CodecId::COLUMNAR_SOA, SignalKind::METRICS,
                      encode_soa_metrics_payload(rows, max_frame_size));
}

inline std::vector<SoaMetricRow> decode_soa_metrics_payload(const uint8_t* payload, size_t len) {
    if (len < 32 || FRAME_HEADER_SIZE + len > MAX_SOA_FRAME_SIZE) {
        throw ProtocolError("Invalid SoA Metrics payload size");
    }
    ByteReader r(payload, len);
    uint16_t row_count = r.read_u16();
    uint16_t batch_flags = r.read_u16();
    uint32_t uniform_ref = r.read_u32();
    uint64_t base_ts = r.read_u64();
    uint16_t total_attrs = r.read_u16();
    uint16_t wide_val_count = r.read_u16();
    uint16_t string_arena_bytes = r.read_u16();
    uint16_t bytes_arena_bytes = r.read_u16();
    uint32_t aux_section_offset = r.read_u32();
    uint32_t reserved = r.read_u32();

    if (row_count < 1 || row_count > MAX_SOA_ROWS) {
        throw ProtocolError("SoA row_count out of range 1..256");
    }
    if ((batch_flags & ~BatchFlags::KNOWN_MASK) != 0) {
        throw ProtocolError("Unknown SoA batch_flags");
    }
    if (total_attrs > MAX_SOA_ATTRS) {
        throw ProtocolError("SoA total_attrs exceeds 4096");
    }
    if (reserved != 0) {
        throw ProtocolError("Non-zero reserved in SoA Batch Header");
    }

    bool delta_ts = (batch_flags & BatchFlags::DELTA_TS_U32) != 0;
    bool is_uniform = (batch_flags & BatchFlags::UNIFORM_REF) != 0;
    bool has_aux = (batch_flags & BatchFlags::HAS_AUX) != 0;
    bool has_attr_sets = (batch_flags & BatchFlags::HAS_ATTR_SETS) != 0;

    if (!delta_ts && base_ts != 0) {
        throw ProtocolError("base_timestamp_ns must be 0 when DELTA_TS_U32 == 0");
    }
    if (!is_uniform && uniform_ref != 0) {
        throw ProtocolError("uniform_ref must be 0 when UNIFORM_REF == 0");
    }
    if (!has_aux && aux_section_offset != 0) {
        throw ProtocolError("aux_section_offset must be 0 when HAS_AUX == 0");
    }

    auto align_reader = [&](size_t alignment) {
        size_t target = align_up(r.pos, alignment);
        if (target > r.len) throw ProtocolError("Truncated SoA alignment padding");
        for (size_t i = r.pos; i < target; ++i) {
            if (r.data[i] != 0) throw ProtocolError("Non-zero alignment padding in SoA frame");
        }
        r.pos = target;
    };

    // 1. values[row_count]: u64[]
    align_reader(8);
    std::vector<uint64_t> raw_values(row_count);
    for (uint16_t i = 0; i < row_count; ++i) {
        raw_values[i] = r.read_u64();
    }

    // 2. timestamps[row_count]
    std::vector<uint64_t> timestamps(row_count);
    if (delta_ts) {
        align_reader(4);
        for (uint16_t i = 0; i < row_count; ++i) {
            timestamps[i] = base_ts + static_cast<uint64_t>(r.read_u32());
        }
    } else {
        align_reader(8);
        for (uint16_t i = 0; i < row_count; ++i) {
            timestamps[i] = r.read_u64();
        }
    }

    // 3. metric_refs[row_count]
    std::vector<uint32_t> metric_refs(row_count, uniform_ref);
    if (!is_uniform) {
        align_reader(4);
        for (uint16_t i = 0; i < row_count; ++i) {
            metric_refs[i] = r.read_u32();
        }
    }

    // 4. attr_set_refs[row_count]
    std::vector<uint32_t> attr_set_refs(row_count, 0);
    if (has_attr_sets) {
        align_reader(4);
        for (uint16_t i = 0; i < row_count; ++i) {
            attr_set_refs[i] = r.read_u32();
        }
    }

    // 5. row_flags[row_count]
    std::vector<uint8_t> row_flags(row_count);
    for (uint16_t i = 0; i < row_count; ++i) {
        row_flags[i] = r.read_u8();
        if ((row_flags[i] & ~SoaMetricRowFlags::KNOWN_MASK) != 0) {
            throw ProtocolError("Unknown SoA row_flags");
        }
    }

    // 6. Shared CSR Attribute & Arena Section
    std::vector<uint64_t> wide_vals;
    if (wide_val_count > 0) {
        align_reader(8);
        if (static_cast<size_t>(wide_val_count) * 8 > r.remaining()) {
            throw ProtocolError("Truncated SoA wide_vals");
        }
        wide_vals.resize(wide_val_count);
        for (uint16_t i = 0; i < wide_val_count; ++i) {
            wide_vals[i] = r.read_u64();
        }
    }

    std::vector<uint32_t> attr_key_refs;
    std::vector<uint32_t> attr_val_u32;
    std::vector<uint16_t> attr_offsets;
    std::vector<uint8_t> attr_val_tags;
    if (total_attrs > 0) {
        if (static_cast<size_t>(total_attrs) * 9 + static_cast<size_t>(row_count + 1) * 2 >
            r.remaining()) {
            throw ProtocolError("Truncated SoA CSR attribute section");
        }
        attr_key_refs.resize(total_attrs);
        attr_val_u32.resize(total_attrs);
        attr_val_tags.resize(total_attrs);
        align_reader(4);
        for (uint16_t i = 0; i < total_attrs; ++i) attr_key_refs[i] = r.read_u32();
        align_reader(4);
        for (uint16_t i = 0; i < total_attrs; ++i) attr_val_u32[i] = r.read_u32();
        align_reader(2);
        attr_offsets.resize(row_count + 1);
        for (uint16_t i = 0; i <= row_count; ++i) attr_offsets[i] = r.read_u16();
        if (attr_offsets[0] != 0 || attr_offsets[row_count] != total_attrs) {
            throw ProtocolError("Invalid CSR attr_offsets boundaries");
        }
        for (uint16_t i = 0; i < row_count; ++i) {
            if (attr_offsets[i] > attr_offsets[i + 1]) {
                throw ProtocolError("Non-monotonic CSR attr_offsets");
            }
        }
        for (uint16_t i = 0; i < total_attrs; ++i) attr_val_tags[i] = r.read_u8();
    }

    // Single-pass UTF-8 validation on string_arena
    const uint8_t* str_arena_ptr = nullptr;
    if (string_arena_bytes > 0) {
        r.require(string_arena_bytes);
        str_arena_ptr = r.data + r.pos;
        if (!is_valid_utf8(str_arena_ptr, string_arena_bytes)) {
            throw ProtocolError("Invalid UTF-8 in SoA string_arena");
        }
        r.pos += string_arena_bytes;
    }

    const uint8_t* bytes_arena_ptr = nullptr;
    if (bytes_arena_bytes > 0) {
        r.require(bytes_arena_bytes);
        bytes_arena_ptr = r.data + r.pos;
        r.pos += bytes_arena_bytes;
    }

    std::vector<SoaMetricRow> rows(row_count);
    for (uint16_t i = 0; i < row_count; ++i) {
        auto& row = rows[i];
        row.metric_ref = metric_refs[i];
        row.time_unix_nano = timestamps[i];
        row.is_double = (row_flags[i] & SoaMetricRowFlags::VAL_IS_DOUBLE) != 0;
        row.no_recorded_value = (row_flags[i] & SoaMetricRowFlags::NO_RECORDED_VALUE) != 0;
        if (row.is_double) {
            row.double_value = std::bit_cast<double>(raw_values[i]);
        } else {
            row.int_value = static_cast<int64_t>(raw_values[i]);
        }
        if ((row_flags[i] & SoaMetricRowFlags::USES_ATTR_SET) != 0) {
            row.attr_set_ref = attr_set_refs[i];
        }
        if (total_attrs > 0) {
            uint16_t start = attr_offsets[i];
            uint16_t end = attr_offsets[i + 1];
            row.attributes.reserve(end - start);
            for (uint16_t k = start; k < end; ++k) {
                TlvAttr a;
                a.key_ref = attr_key_refs[k];
                uint8_t tag = attr_val_tags[k];
                uint32_t vu = attr_val_u32[k];
                switch (tag) {
                case 0:
                    a.value = AnyValue::make_empty();
                    break;
                case 1: {
                    uint16_t off = static_cast<uint16_t>(vu & 0xFFFFu);
                    uint16_t slen = static_cast<uint16_t>((vu >> 16) & 0xFFFFu);
                    if (static_cast<size_t>(off) + slen > string_arena_bytes) {
                        throw ProtocolError("SoA string slice out of bounds");
                    }
                    if (!is_valid_utf8(str_arena_ptr + off, slen)) {
                        throw ProtocolError("SoA string slice splits UTF-8 codepoint");
                    }
                    a.value = AnyValue::make_string(
                        std::string(reinterpret_cast<const char*>(str_arena_ptr + off), slen));
                    break;
                }
                case 2:
                    a.value = AnyValue::make_bool(false);
                    break;
                case 3:
                    a.value = AnyValue::make_bool(true);
                    break;
                case 4:
                    a.value.kind = ValKind::INT32;
                    a.value.int_val = static_cast<int64_t>(static_cast<int32_t>(vu));
                    break;
                case 5:
                    if (vu >= wide_val_count) throw ProtocolError("SoA wide_vals index OOB");
                    a.value.kind = ValKind::INT64;
                    a.value.int_val = static_cast<int64_t>(wide_vals[vu]);
                    break;
                case 6:
                    if (vu >= wide_val_count) throw ProtocolError("SoA wide_vals index OOB");
                    a.value = AnyValue::make_double(std::bit_cast<double>(wide_vals[vu]));
                    break;
                case 7: {
                    uint16_t off = static_cast<uint16_t>(vu & 0xFFFFu);
                    uint16_t blen = static_cast<uint16_t>((vu >> 16) & 0xFFFFu);
                    if (static_cast<size_t>(off) + blen > bytes_arena_bytes) {
                        throw ProtocolError("SoA bytes slice out of bounds");
                    }
                    a.value = AnyValue::make_bytes(
                        std::vector<uint8_t>(bytes_arena_ptr + off, bytes_arena_ptr + off + blen));
                    break;
                }
                case 8:
                    a.value = AnyValue::make_ref32(vu);
                    break;
                case 9:
                    if (vu >= wide_val_count) throw ProtocolError("SoA wide_vals index OOB");
                    a.value = AnyValue::make_ref64(wide_vals[vu]);
                    break;
                case 10: {
                    uint16_t off = static_cast<uint16_t>(vu & 0xFFFFu);
                    uint16_t nlen = static_cast<uint16_t>((vu >> 16) & 0xFFFFu);
                    if (static_cast<size_t>(off) + nlen > bytes_arena_bytes) {
                        throw ProtocolError("SoA nested TLV slice out of bounds");
                    }
                    ByteReader nr(bytes_arena_ptr + off, nlen);
                    a.value = decode_any_value(nr, 0);
                    if (nr.remaining() != 0) {
                        throw ProtocolError("Trailing bytes in SoA nested TLV");
                    }
                    break;
                }
                default:
                    throw ProtocolError("Invalid SoA attr_val_tag");
                }
                row.attributes.push_back(std::move(a));
            }
        }
    }

    // 7. Sparse Aux Section — Exemplars
    if (has_aux) {
        align_reader(4);
        if (r.pos != aux_section_offset) {
            throw ProtocolError("aux_section_offset mismatch");
        }
        uint16_t ex_count = r.read_u16();
        if (r.read_u16() != 0) throw ProtocolError("Non-zero reserved in SoA aux header");
        if (static_cast<size_t>(ex_count) * 32 > r.remaining()) {
            throw ProtocolError("Truncated SoA exemplar entries");
        }
        for (uint16_t i = 0; i < ex_count; ++i) {
            uint16_t ridx = r.read_u16();
            if (r.read_u16() != 0) throw ProtocolError("Non-zero reserved in ExemplarEntry");
            if (ridx >= row_count) throw ProtocolError("ExemplarEntry row_idx out of bounds");
            rows[ridx].exemplar = r.read_span_context();
        }
    }

    if (r.remaining() != 0) {
        throw ProtocolError("Trailing bytes in SoA Metrics payload");
    }
    return rows;
}

inline std::vector<SoaMetricRow> decode_soa_metrics_frame(const uint8_t* data, size_t len) {
    auto fh = parse_frame_envelope(data, len, CodecId::COLUMNAR_SOA, SignalKind::METRICS);
    return decode_soa_metrics_payload(data + FRAME_HEADER_SIZE,
                                      static_cast<size_t>(fh.frame_len) - FRAME_HEADER_SIZE);
}

} // namespace otlp_mmap
