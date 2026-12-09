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
    int open_flags = (advance_heads ? O_RDWR : O_RDONLY) | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK;
    int fd = ::open(path.c_str(), open_flags);
    if (fd < 0) {
        throw ProtocolError("Failed to open mmap file for drain: " + std::string(std::strerror(errno)));
    }
    struct stat st {};
    if (::fstat(fd, &st) != 0) {
        int err = errno;
        ::close(fd);
        throw ProtocolError("fstat failed on mmap file: " + std::string(std::strerror(err)));
    }
    if (!S_ISREG(st.st_mode)) {
        ::close(fd);
        throw ProtocolError("Mmap path is not a regular file");
    }
    if (st.st_size < static_cast<off_t>(FIRST_LANE_OFFSET) ||
        static_cast<uint64_t>(st.st_size) > std::numeric_limits<size_t>::max()) {
        ::close(fd);
        throw ProtocolError("Mmap file size invalid or too small to drain");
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

    // Validate overflow-safe region bounds and pairwise non-overlap
    validate_file_layout(snap.header, snap.lanes, static_cast<uint64_t>(file_len));

    // Read Dictionary v2 entries
    uint64_t dict_end =
        atomic_u64_at(base, snap.header.dict_offset + 0).load(std::memory_order_acquire);
    uint64_t dict_total_end = 0;
    if (dict_end < DICT_HEADER_SIZE ||
        !checked_add_u64(snap.header.dict_offset, dict_end, dict_total_end) ||
        dict_total_end > file_len) {
        throw ProtocolError("dict_end out of bounds");
    }
    uint64_t dpos = DICT_HEADER_SIZE;
    while (dpos < dict_end) {
        if ((dpos % 8) != 0 || dict_end - dpos < DICT_ENTRY_HEADER_SIZE ||
            dpos > std::numeric_limits<uint32_t>::max()) {
            throw ProtocolError("Corrupt dictionary entry alignment or offset");
        }
        uint8_t* ep = base + snap.header.dict_offset + dpos;
        uint32_t elen = atomic_u32_at(ep, 0).load(std::memory_order_acquire);
        uint64_t aligned_elen = align_up_checked(static_cast<uint64_t>(elen), 8);
        if (elen < DICT_ENTRY_HEADER_SIZE || static_cast<uint64_t>(elen) > dict_end - dpos ||
            aligned_elen > dict_end - dpos) {
            throw ProtocolError("Corrupt dictionary entry_len");
        }
        DrainedDictEntry de;
        de.ref = static_cast<uint32_t>(dpos);
        de.entry = decode_dict_entry(ep, elen);
        snap.dict_entries.push_back(std::move(de));
        dpos += aligned_elen;
    }

    // Drain each lane (SPSC shards + MPSC overflow shard)
    for (size_t l = 0; l < NUM_LANES; ++l) {
        const auto& ld = snap.lanes[l];
        auto& frames = snap.lane_frames[l];

        // 1. Drain SPSC shards (Section 6.1 consumer algorithm)
        if (ld.num_spsc_shards > 0) {
            uint64_t raw_stride = 0;
            if (!checked_add_u64(SPSC_HEADER_SIZE, ld.spsc_shard_capacity, raw_stride) ||
                (has_staged && !checked_add_u64(raw_stride, SPSC_STAGING_SLAB_SIZE, raw_stride))) {
                throw ProtocolError("SPSC stride overflow");
            }
            uint64_t stride = align_up_checked(raw_stride, 64);
            uint64_t cap = ld.spsc_shard_capacity;
            uint64_t mask = cap - 1;

            for (uint32_t s = 0; s < ld.num_spsc_shards; ++s) {
                uint64_t shard_mul = 0;
                uint64_t sh_off = 0;
                uint64_t sh_hdr_end = 0;
                uint64_t sh_end = 0;
                if (!checked_mul_u64(static_cast<uint64_t>(s), stride, shard_mul) ||
                    !checked_add_u64(ld.spsc_base_offset, shard_mul, sh_off) ||
                    !checked_add_u64(sh_off, SPSC_HEADER_SIZE, sh_hdr_end) ||
                    !checked_add_u64(sh_hdr_end, cap, sh_end) || sh_end > file_len) {
                    throw ProtocolError("SPSC shard out of bounds");
                }
                uint64_t start_head =
                    atomic_u64_at(base, sh_off + 0).load(std::memory_order_relaxed);
                uint64_t cur = start_head;
                uint64_t avail_tail =
                    atomic_u64_at(base, sh_off + 64).load(std::memory_order_acquire);
                if ((cur % 8) != 0) {
                    throw ProtocolError("Unaligned SPSC head");
                }
                if (avail_tail > cur && (avail_tail - cur) > cap) {
                    throw ProtocolError("SPSC avail_tail exceeds head + capacity");
                }
                const uint8_t* data = base + sh_off + SPSC_HEADER_SIZE;

                while (cur < avail_tail) {
                    size_t off = static_cast<size_t>(cur & mask);
                    if ((off % 8) != 0 || off + FRAME_HEADER_SIZE > cap) {
                        throw ProtocolError("Unaligned or out-of-bounds SPSC frame header");
                    }
                    int32_t frame_len = get_i32_le(data + off);
                    uint8_t codec_id = data[off + 4];
                    uint8_t signal_kind = data[off + 5];
                    if (frame_len < static_cast<int32_t>(FRAME_HEADER_SIZE) ||
                        static_cast<uint32_t>(frame_len) > ld.max_frame_size) {
                        throw ProtocolError("Invalid SPSC frame_len");
                    }
                    if (codec_id == CodecId::WRAP_PADDING) {
                        uint64_t pad_len = static_cast<uint64_t>(frame_len);
                        if ((pad_len % 8) != 0 || off + pad_len > cap ||
                            pad_len > (avail_tail - cur)) {
                            throw ProtocolError("Invalid SPSC WRAP_PADDING length");
                        }
                        cur += pad_len;
                        continue;
                    }
                    uint64_t aligned_len = align_up_checked(static_cast<uint64_t>(frame_len), 8);
                    if (aligned_len > ld.max_frame_size || off + aligned_len > cap ||
                        aligned_len > (avail_tail - cur)) {
                        throw ProtocolError("SPSC frame extends past shard or avail_tail");
                    }
                    DrainedFrame df;
                    df.codec_id = codec_id;
                    df.signal_kind = signal_kind;
                    df.raw_frame.assign(data + off, data + off + aligned_len);
                    df.payload.assign(data + off + FRAME_HEADER_SIZE, data + off + frame_len);
                    frames.push_back(std::move(df));
                    cur += aligned_len;
                }

                if (advance_heads && cur > start_head) {
                    atomic_u64_at(base, sh_off + 0).store(cur, std::memory_order_release);
                    atomic_u64_at(base, sh_off + 8).store(cur, std::memory_order_release);
                }
            }
        }

        // 2. Drain MPSC overflow shard (Section 6.2 consumer algorithm + bounded cap/2 sweeps)
        {
            uint64_t cap = ld.mpsc_capacity;
            uint64_t mask = cap - 1;
            uint64_t mpsc_off = ld.mpsc_offset;
            uint64_t mpsc_hdr_end = 0;
            uint64_t mpsc_end = 0;
            if (!checked_add_u64(mpsc_off, MPSC_HEADER_SIZE, mpsc_hdr_end) ||
                !checked_add_u64(mpsc_hdr_end, cap, mpsc_end) || mpsc_end > file_len) {
                throw ProtocolError("MPSC shard out of bounds");
            }
            uint64_t start_head =
                atomic_u64_at(base, mpsc_off + 64).load(std::memory_order_relaxed);
            if ((start_head % 8) != 0) {
                throw ProtocolError("Unaligned MPSC head");
            }
            uint64_t sweep_start = start_head;
            uint64_t cur = start_head;
            uint64_t total_drained = 0;
            uint64_t half_cap = cap / 2;
            uint8_t* data = base + mpsc_off + MPSC_HEADER_SIZE;

            auto zero_and_advance = [&](uint64_t from, uint64_t to) {
                if (!advance_heads || to <= from) return;
                uint64_t span = to - from;
                if (span >= cap) {
                    std::memset(data, 0, static_cast<size_t>(cap));
                } else {
                    size_t start_off = static_cast<size_t>(from & mask);
                    size_t end_off = static_cast<size_t>(to & mask);
                    if (start_off < end_off) {
                        std::memset(data + start_off, 0, end_off - start_off);
                    } else {
                        std::memset(data + start_off, 0, static_cast<size_t>(cap) - start_off);
                        if (end_off > 0) {
                            std::memset(data, 0, end_off);
                        }
                    }
                }
                atomic_u64_at(base, mpsc_off + 64).store(to, std::memory_order_release);
                atomic_u64_at(base, mpsc_off + 72).store(to, std::memory_order_release);
            };

            while (total_drained < cap) {
                // Cap unzeroed MPSC sweeps at cap / 2 with incremental L1-hot zeroing
                if (advance_heads && (cur - sweep_start) >= half_cap) {
                    zero_and_advance(sweep_start, cur);
                    sweep_start = cur;
                }

                size_t off = static_cast<size_t>(cur & mask);
                if ((off % 8) != 0 || off + FRAME_HEADER_SIZE > cap) {
                    throw ProtocolError("Unaligned or out-of-bounds MPSC frame header");
                }
                int32_t raw_len = atomic_i32_at(data, off).load(std::memory_order_acquire);
                if (raw_len == 0) {
                    break;
                }
                if (raw_len < 0) {
                    // Widen to int64_t before negation to prevent INT32_MIN signed-overflow UB
                    uint64_t skip_len =
                        static_cast<uint64_t>(-static_cast<int64_t>(raw_len));
                    if (skip_len < FRAME_HEADER_SIZE || (skip_len % 8) != 0 ||
                        skip_len > ld.max_frame_size || off + skip_len > cap ||
                        skip_len > (cap - total_drained)) {
                        throw ProtocolError("Invalid MPSC negative reservation length");
                    }
                    if (snap.header.producer_state == ProducerState::CLOSED) {
                        cur += skip_len;
                        total_drained += skip_len;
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
                    uint64_t pad_len = static_cast<uint64_t>(raw_len);
                    if ((pad_len % 8) != 0 || off + pad_len > cap ||
                        pad_len > (cap - total_drained)) {
                        throw ProtocolError("Invalid MPSC WRAP_PADDING length");
                    }
                    cur += pad_len;
                    total_drained += pad_len;
                    continue;
                }
                uint64_t aligned_len = align_up_checked(static_cast<uint64_t>(raw_len), 8);
                if (aligned_len > ld.max_frame_size || off + aligned_len > cap ||
                    aligned_len > (cap - total_drained)) {
                    throw ProtocolError("MPSC frame extends past shard boundary");
                }
                DrainedFrame df;
                df.codec_id = codec_id;
                df.signal_kind = signal_kind;
                df.raw_frame.assign(data + off, data + off + aligned_len);
                df.payload.assign(data + off + FRAME_HEADER_SIZE, data + off + raw_len);
                frames.push_back(std::move(df));
                cur += aligned_len;
                total_drained += aligned_len;
            }

            if (advance_heads && cur > sweep_start) {
                zero_and_advance(sweep_start, cur);
            }
        }
    }

    return snap;
}

} // namespace otlp_mmap
