#pragma once

#include "codecs.hpp"
#include "protocol.hpp"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>
#include <vector>

namespace otlp_mmap {

struct DrainedFrame {
    uint8_t codec_id = 0;
    uint8_t signal_kind = 0;
    std::vector<uint8_t> raw_frame; // 8-byte envelope + payload + pad (exact ring bytes)
    std::vector<uint8_t> payload;
};

struct DrainedDictEntry {
    uint32_t ref = 0;
    DictEntry entry;
};

struct DrainedMmapSnapshot {
    FileHeaderData header;
    std::array<LaneDescriptorData, NUM_LANES> lanes{};
    std::vector<DrainedDictEntry> dict_entries;
    std::array<std::vector<DrainedFrame>, NUM_LANES> lane_frames;
};

// Drains all currently committed frames from SPSC shards and MPSC overflow shards
// (performing mandatory L1-hot zeroing on MPSC before advancing head).
inline DrainedMmapSnapshot drain_mmap_file(const std::string& path, bool advance_heads = true) {
    int fd = ::open(path.c_str(), advance_heads ? O_RDWR : O_RDONLY);
    if (fd < 0) {
        throw ProtocolError("Failed to open mmap file for drain: " + std::string(std::strerror(errno)));
    }
    struct stat st {};
    if (::fstat(fd, &st) != 0 || static_cast<size_t>(st.st_size) < FIRST_LANE_OFFSET) {
        ::close(fd);
        throw ProtocolError("Mmap file too small to drain");
    }
    size_t file_len = static_cast<size_t>(st.st_size);
    int prot = advance_heads ? (PROT_READ | PROT_WRITE) : PROT_READ;
    void* ptr = ::mmap(nullptr, file_len, prot, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        ::close(fd);
        throw ProtocolError("mmap failed during drain");
    }
    struct Cleanup {
        void* p;
        size_t len;
        int f;
        ~Cleanup() {
            ::munmap(p, len);
            ::close(f);
        }
    } cleanup{ptr, file_len, fd};

    uint8_t* base = static_cast<uint8_t*>(ptr);
    DrainedMmapSnapshot snap;
    snap.header = decode_file_header(base, file_len);

    bool has_staged = (snap.header.feature_flags & FeatureFlags::HAS_MMAP_STAGED_SOA) != 0;

    // Decode Lane Directory
    for (size_t i = 0; i < NUM_LANES; ++i) {
        snap.lanes[i] = decode_lane_descriptor(base + LANE_DIR_OFFSET + i * LANE_DESC_SIZE,
                                               LANE_DESC_SIZE);
    }

    // Read Dictionary v2 entries
    if (snap.header.dict_offset + DICT_HEADER_SIZE > file_len) {
        throw ProtocolError("dict_offset out of bounds");
    }
    uint64_t dict_end =
        atomic_u64_at(base, snap.header.dict_offset + 0).load(std::memory_order_acquire);
    if (dict_end < DICT_HEADER_SIZE || snap.header.dict_offset + dict_end > file_len) {
        throw ProtocolError("dict_end out of bounds");
    }
    uint64_t dpos = DICT_HEADER_SIZE;
    while (dpos < dict_end) {
        uint8_t* ep = base + snap.header.dict_offset + dpos;
        uint32_t elen = atomic_u32_at(ep, 0).load(std::memory_order_acquire);
        if (elen < DICT_ENTRY_HEADER_SIZE || dpos + elen > dict_end) {
            throw ProtocolError("Corrupt dictionary entry_len");
        }
        DrainedDictEntry de;
        de.ref = static_cast<uint32_t>(dpos);
        de.entry = decode_dict_entry(ep, elen);
        snap.dict_entries.push_back(std::move(de));
        dpos += align_up(elen, 8);
    }

    // Drain each lane (SPSC shards + MPSC overflow shard)
    for (size_t l = 0; l < NUM_LANES; ++l) {
        const auto& ld = snap.lanes[l];
        auto& frames = snap.lane_frames[l];

        // 1. Drain SPSC shards (Section 6.1 consumer algorithm)
        if (ld.num_spsc_shards > 0) {
            uint64_t stride = align_up(SPSC_HEADER_SIZE + ld.spsc_shard_capacity +
                                           (has_staged ? SPSC_STAGING_SLAB_SIZE : 0),
                                       64);
            uint64_t cap = ld.spsc_shard_capacity;
            uint64_t mask = cap - 1;

            for (uint32_t s = 0; s < ld.num_spsc_shards; ++s) {
                uint64_t sh_off = ld.spsc_base_offset + static_cast<uint64_t>(s) * stride;
                if (sh_off + SPSC_HEADER_SIZE + cap > file_len) {
                    throw ProtocolError("SPSC shard out of bounds");
                }
                uint64_t cur = atomic_u64_at(base, sh_off + 0).load(std::memory_order_relaxed);
                uint64_t avail_tail =
                    atomic_u64_at(base, sh_off + 64).load(std::memory_order_acquire);
                const uint8_t* data = base + sh_off + SPSC_HEADER_SIZE;

                while (cur < avail_tail) {
                    size_t off = static_cast<size_t>(cur & mask);
                    int32_t frame_len = get_i32_le(data + off);
                    uint8_t codec_id = data[off + 4];
                    uint8_t signal_kind = data[off + 5];
                    if (frame_len < static_cast<int32_t>(FRAME_HEADER_SIZE) ||
                        static_cast<uint32_t>(frame_len) > ld.max_frame_size) {
                        throw ProtocolError("Invalid SPSC frame_len");
                    }
                    uint64_t aligned_len = align_up(static_cast<size_t>(frame_len), 8);
                    if (cur + aligned_len > avail_tail) {
                        throw ProtocolError("SPSC frame extends past avail_tail");
                    }
                    if (codec_id == CodecId::WRAP_PADDING) {
                        cur += static_cast<uint64_t>(frame_len);
                        continue;
                    }
                    DrainedFrame df;
                    df.codec_id = codec_id;
                    df.signal_kind = signal_kind;
                    df.raw_frame.assign(data + off, data + off + aligned_len);
                    df.payload.assign(data + off + FRAME_HEADER_SIZE, data + off + frame_len);
                    frames.push_back(std::move(df));
                    cur += aligned_len;
                }

                if (advance_heads && cur > atomic_u64_at(base, sh_off + 0).load(std::memory_order_relaxed)) {
                    atomic_u64_at(base, sh_off + 0).store(cur, std::memory_order_release);
                    atomic_u64_at(base, sh_off + 8).store(cur, std::memory_order_release);
                }
            }
        }

        // 2. Drain MPSC overflow shard (Section 6.2 consumer algorithm + L1-hot zeroing)
        {
            uint64_t cap = ld.mpsc_capacity;
            uint64_t mask = cap - 1;
            uint64_t mpsc_off = ld.mpsc_offset;
            if (mpsc_off + MPSC_HEADER_SIZE + cap > file_len) {
                throw ProtocolError("MPSC shard out of bounds");
            }
            uint64_t start_head =
                atomic_u64_at(base, mpsc_off + 64).load(std::memory_order_relaxed);
            uint64_t cur = start_head;
            uint8_t* data = base + mpsc_off + MPSC_HEADER_SIZE;

            for (;;) {
                size_t off = static_cast<size_t>(cur & mask);
                int32_t raw_len = atomic_i32_at(data, off).load(std::memory_order_acquire);
                if (raw_len == 0) {
                    break;
                }
                if (raw_len < 0) {
                    // In-flight reservation; if producer is CLOSED, tombstone-skip it
                    uint64_t skip_len = static_cast<uint64_t>(-raw_len);
                    if (skip_len < FRAME_HEADER_SIZE || (skip_len % 8) != 0 ||
                        skip_len > ld.max_frame_size) {
                        throw ProtocolError("Invalid MPSC negative reservation length");
                    }
                    if (snap.header.producer_state == ProducerState::CLOSED) {
                        cur += skip_len;
                        continue;
                    }
                    break;
                }
                if (raw_len < static_cast<int32_t>(FRAME_HEADER_SIZE) ||
                    static_cast<uint32_t>(raw_len) > ld.max_frame_size) {
                    throw ProtocolError("Invalid MPSC frame_len");
                }
                uint8_t codec_id = data[off + 4];
                uint8_t signal_kind = data[off + 5];
                if (codec_id == CodecId::WRAP_PADDING) {
                    cur += static_cast<uint64_t>(raw_len);
                    continue;
                }
                uint64_t aligned_len = align_up(static_cast<size_t>(raw_len), 8);
                DrainedFrame df;
                df.codec_id = codec_id;
                df.signal_kind = signal_kind;
                df.raw_frame.assign(data + off, data + off + aligned_len);
                df.payload.assign(data + off + FRAME_HEADER_SIZE, data + off + raw_len);
                frames.push_back(std::move(df));
                cur += aligned_len;
            }

            if (advance_heads && cur > start_head) {
                // Mandatory L1-hot batch zeroing BEFORE advancing head!
                uint64_t drained_bytes = cur - start_head;
                if (drained_bytes >= cap) {
                    std::memset(data, 0, cap);
                } else {
                    size_t start_off = static_cast<size_t>(start_head & mask);
                    size_t end_off = static_cast<size_t>(cur & mask);
                    if (start_off < end_off) {
                        std::memset(data + start_off, 0, end_off - start_off);
                    } else {
                        std::memset(data + start_off, 0, cap - start_off);
                        if (end_off > 0) {
                            std::memset(data, 0, end_off);
                        }
                    }
                }
                atomic_u64_at(base, mpsc_off + 64).store(cur, std::memory_order_release);
                atomic_u64_at(base, mpsc_off + 72).store(cur, std::memory_order_release);
            }
        }
    }

    return snap;
}

} // namespace otlp_mmap
