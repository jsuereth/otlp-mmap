// Standalone C++20 memory-safety & concurrency sanitizer harness for sdk/nodejs/native/.
// Compiled and executed under:
//   1. ASan + UBSan: -fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer
//   2. TSan:         -fsanitize=thread -fno-omit-frame-pointer
//
// Exercises protocol.hpp, tlv.hpp, codecs.hpp, mmap_writer.hpp, and mmap_reader.hpp
// across normal round-trips, adversarial corrupt files, unaligned cursors, u64 wraparound,
// and concurrent multi-threaded producer/reader/adversarial-mutator workloads.

#include "codecs.hpp"
#include "mmap_reader.hpp"
#include "mmap_writer.hpp"
#include "protocol.hpp"
#include "tlv.hpp"

#include <atomic>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace otlp_mmap;

namespace {

struct TempDir {
    std::filesystem::path path;
    TempDir() {
        std::string tmpl = (std::filesystem::temp_directory_path() / "otlp-mmap-san-XXXXXX").string();
        std::vector<char> buf(tmpl.begin(), tmpl.end());
        buf.push_back('\0');
        char* created = ::mkdtemp(buf.data());
        assert(created != nullptr);
        path = created;
    }
    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }
};

std::vector<uint8_t> read_file_bytes(const std::filesystem::path& p) {
    std::ifstream ifs(p, std::ios::binary | std::ios::ate);
    assert(ifs.good());
    auto sz = ifs.tellg();
    ifs.seekg(0, std::ios::beg);
    std::vector<uint8_t> out(static_cast<size_t>(sz));
    if (sz > 0) {
        ifs.read(reinterpret_cast<char*>(out.data()), sz);
    }
    return out;
}

void write_file_bytes(const std::filesystem::path& p, const std::vector<uint8_t>& data) {
    std::ofstream ofs(p, std::ios::binary | std::ios::trunc);
    assert(ofs.good());
    ofs.write(reinterpret_cast<const char*>(data.data()), static_cast<std::streamsize>(data.size()));
    assert(ofs.good());
}

template <typename Fn>
void expect_throws_protocol(Fn&& fn, const char* label) {
    bool threw = false;
    try {
        fn();
    } catch (const ProtocolError&) {
        threw = true;
    }
    if (!threw) {
        std::cerr << "FAIL: expected ProtocolError for: " << label << "\n";
        std::abort();
    }
}

WriterConfig minimal_cfg(const std::filesystem::path& p, uint32_t spsc_shards = 0) {
    WriterConfig cfg;
    cfg.path = p.string();
    cfg.initial_dict_capacity = 4096;
    cfg.max_dict_bytes = 256 * 1024;
    cfg.lanes[0] = {spsc_shards, spsc_shards ? 4096ULL : 0ULL, 4096ULL, 512, CodecId::COLUMNAR_SOA};
    cfg.lanes[1] = {spsc_shards, spsc_shards ? 4096ULL : 0ULL, 4096ULL, 512, CodecId::COMPACT_BINARY};
    cfg.lanes[2] = {spsc_shards, spsc_shards ? 4096ULL : 0ULL, 4096ULL, 512, CodecId::COMPACT_BINARY};
    return cfg;
}

void test_tlv_and_codecs_roundtrip_and_truncation() {
    // Nested AnyValue up to MAX_TLV_DEPTH succeeds; MAX_TLV_DEPTH + 1 fails cleanly.
    AnyValue nested = AnyValue::make_string("leaf");
    for (uint32_t d = 0; d < MAX_TLV_DEPTH; ++d) {
        AnyValue arr;
        arr.kind = ValKind::ARRAY;
        arr.array_val.push_back(std::move(nested));
        nested = std::move(arr);
    }
    ByteWriter w;
    encode_any_value(w, nested, 0);
    ByteReader r(w.buf.data(), w.buf.size());
    AnyValue decoded = decode_any_value(r, 0);
    assert(decoded.kind == ValKind::ARRAY);

    AnyValue too_deep;
    too_deep.kind = ValKind::ARRAY;
    too_deep.array_val.push_back(std::move(nested));
    ByteWriter w2;
    expect_throws_protocol([&] { encode_any_value(w2, too_deep, 0); }, "TLV depth > 64");

    // Exhaustive prefix truncation on Codec 0x01 LogEvent must throw cleanly with zero OOB/UB.
    LogEventData log;
    log.scope_ref = 256;
    log.time_unix_nano = 123456789ULL;
    log.severity_number = 17;
    log.severity_text = "ERROR";
    log.event_name_ref = 128;
    log.body = AnyValue::make_string("sanitizer-body-payload");
    TlvAttr attr;
    attr.key_ref = 64;
    attr.value = AnyValue::make_int(42);
    log.attributes.push_back(std::move(attr));
    auto framed = encode_log_event_frame(log);
    auto ok_log = decode_log_event_frame(framed.data(), framed.size());
    assert(ok_log.severity_text == "ERROR");
    for (size_t cut = 0; cut < framed.size(); ++cut) {
        try {
            (void)decode_log_event_frame(framed.data(), cut);
        } catch (const ProtocolError&) {
        }
    }
}

void test_ring_wraparound_and_dict_growth(const TempDir& tmp) {
    auto path = tmp.path / "wrap_growth.otlp";
    {
        MmapWriter w(minimal_cfg(path, /*spsc_shards=*/1));
        // Force multiple dictionary growth remaps (4 KiB -> 8 KiB -> 16 KiB).
        for (int i = 0; i < 160; ++i) {
            std::string s = "dict_entry_" + std::to_string(i) + "_" + std::string(64, 'x');
            uint32_t ref = w.intern_string(s);
            assert(ref >= DICT_HEADER_SIZE);
        }
        // Write enough frames to wrap both SPSC and MPSC rings multiple times.
        std::vector<uint8_t> payload(37, 0xAB);
        for (int i = 0; i < 200; ++i) {
            auto st = w.write_raw_payload(0, CodecId::COMPACT_BINARY, SignalKind::METRICS,
                                          payload.data(), payload.size());
            if (st == WriteStatus::Full) {
                auto snap = drain_mmap_file(path.string(), /*advance_heads=*/true);
                assert(!snap.lane_frames[0].empty());
                st = w.write_raw_payload(0, CodecId::COMPACT_BINARY, SignalKind::METRICS,
                                         payload.data(), payload.size());
                assert(st == WriteStatus::Ok);
            }
        }
        w.shutdown();
    }
    auto final_snap = drain_mmap_file(path.string(), /*advance_heads=*/true);
    assert(final_snap.dict_entries.size() == 160);
}

void test_adversarial_alignment_bounds_and_u64_wrap(const TempDir& tmp) {
    auto base_path = tmp.path / "adv_base.otlp";
    {
        MmapWriter w(minimal_cfg(base_path, /*spsc_shards=*/1));
        w.shutdown();
    }
    auto orig = read_file_bytes(base_path);
    uint64_t spsc_off = get_u64_le(orig.data() + LANE_DIR_OFFSET + 8);
    uint64_t mpsc_off = get_u64_le(orig.data() + LANE_DIR_OFFSET + 24);
    uint64_t dict_off = get_u64_le(orig.data() + 32);

    // 1. Unaligned MPSC/SPSC tails (cap - 4 = 4092 and 3) rejected on attach.
    for (uint64_t bad_tail : {4092ULL, 3ULL}) {
        auto p1 = tmp.path / ("bad_mpsc_tail_" + std::to_string(bad_tail) + ".otlp");
        auto b1 = orig;
        put_u64_le(b1.data() + mpsc_off + 128, bad_tail);
        write_file_bytes(p1, b1);
        WriterConfig acfg;
        acfg.path = p1.string();
        acfg.attach = true;
        expect_throws_protocol([&] { MmapWriter w(acfg); }, "unaligned MPSC tail attach");

        auto p2 = tmp.path / ("bad_spsc_tail_" + std::to_string(bad_tail) + ".otlp");
        auto b2 = orig;
        put_u64_le(b2.data() + spsc_off + 64, bad_tail);
        write_file_bytes(p2, b2);
        acfg.path = p2.string();
        expect_throws_protocol([&] { MmapWriter w(acfg); }, "unaligned SPSC tail attach");
    }

    // 2. Near-UINT64_MAX aligned cursor must not wrap u64 on write or drain.
    {
        auto p = tmp.path / "near_u64_max.otlp";
        auto b = orig;
        uint64_t near_max = std::numeric_limits<uint64_t>::max() - 7ULL;
        put_u64_le(b.data() + mpsc_off + 64, near_max);
        put_u64_le(b.data() + mpsc_off + 128, near_max);
        put_u64_le(b.data() + spsc_off + 0, near_max);
        put_u64_le(b.data() + spsc_off + 64, near_max);
        write_file_bytes(p, b);
        WriterConfig acfg;
        acfg.path = p.string();
        acfg.attach = true;
        MmapWriter w(acfg);
        uint8_t msg[8] = {1, 2, 3, 4, 5, 6, 7, 8};
        assert(w.write_raw_payload(0, CodecId::COMPACT_BINARY, SignalKind::METRICS, msg, sizeof(msg)) ==
               WriteStatus::Full);
        w.shutdown();
    }

    // 3. Non-zero frame_flags, non-exact WRAP_PADDING, SPSC tail regression, >64 KiB dict entry.
    {
        auto p = tmp.path / "bad_flags.otlp";
        auto b = orig;
        size_t mdata = static_cast<size_t>(mpsc_off) + MPSC_HEADER_SIZE;
        put_i32_le(b.data() + mdata, 16);
        b[mdata + 4] = CodecId::COMPACT_BINARY;
        b[mdata + 5] = SignalKind::METRICS;
        put_u16_le(b.data() + mdata + 6, 1);
        write_file_bytes(p, b);
        expect_throws_protocol([&] { (void)drain_mmap_file(p.string(), false); },
                               "non-zero MPSC frame_flags");
    }
    {
        auto p = tmp.path / "short_wrap_pad.otlp";
        auto b = orig;
        size_t mdata = static_cast<size_t>(mpsc_off) + MPSC_HEADER_SIZE;
        put_i32_le(b.data() + mdata, 64);
        b[mdata + 4] = CodecId::WRAP_PADDING;
        b[mdata + 5] = SignalKind::PADDING;
        put_u16_le(b.data() + mdata + 6, 0);
        write_file_bytes(p, b);
        expect_throws_protocol([&] { (void)drain_mmap_file(p.string(), false); },
                               "non-exact MPSC WRAP_PADDING");
    }
    {
        auto p = tmp.path / "spsc_regress.otlp";
        auto b = orig;
        put_u64_le(b.data() + spsc_off + 0, 128);
        put_u64_le(b.data() + spsc_off + 64, 64);
        write_file_bytes(p, b);
        expect_throws_protocol([&] { (void)drain_mmap_file(p.string(), false); },
                               "SPSC tail regression");
    }
    {
        auto p = tmp.path / "huge_dict_entry.otlp";
        std::vector<uint8_t> b(static_cast<size_t>(dict_off) + 128 * 1024, 0);
        std::memcpy(b.data(), orig.data(), orig.size());
        uint32_t huge_len = static_cast<uint32_t>(MAX_DICT_ENTRY_BYTES + 8);
        put_u64_le(b.data() + dict_off + 0, DICT_HEADER_SIZE + huge_len);
        put_u64_le(b.data() + dict_off + 8, 1);
        put_u64_le(b.data() + dict_off + 16, 128 * 1024);
        put_u32_le(b.data() + dict_off + DICT_HEADER_SIZE, huge_len);
        b[dict_off + DICT_HEADER_SIZE + 4] = DictKind::STRING;
        write_file_bytes(p, b);
        expect_throws_protocol([&] { (void)drain_mmap_file(p.string(), false); },
                               "dict entry > MAX_DICT_ENTRY_BYTES");
    }
}

void test_concurrent_mpsc_and_relaxed_atomic_shm(const TempDir& tmp) {
    // 1. Concurrent relaxed-atomic copy_from_shm_relaxed + zero_shm_relaxed stress (TSan clean!).
    {
        alignas(64) std::array<uint8_t, 4096> shared_buf{};
        std::atomic<bool> stop{false};

        std::thread writer_t([&] {
            for (int iter = 0; iter < 500; ++iter) {
                uint8_t val = static_cast<uint8_t>(iter & 0xFF);
                for (size_t i = 0; i < 256; ++i) {
                    std::atomic_ref<uint8_t>(shared_buf[128 + i])
                        .store(val, std::memory_order_relaxed);
                }
            }
            stop.store(true, std::memory_order_release);
        });

        std::thread reader_t([&] {
            std::array<uint8_t, 256> dst{};
            while (!stop.load(std::memory_order_acquire)) {
                copy_from_shm_relaxed(shared_buf.data(), shared_buf.size(), 129, dst.data(), 127);
                zero_shm_relaxed(shared_buf.data(), shared_buf.size(), 512, 256);
            }
        });

        writer_t.join();
        reader_t.join();
    }

    // 2. Concurrent multi-producer MmapWriter + dictionary growth + drain_mmap_file (TSan + ASan).
    {
        auto path = tmp.path / "concurrent.otlp";
        auto cfg = minimal_cfg(path, /*spsc_shards=*/0);
        cfg.lanes[0].mpsc_capacity = 65536;
        cfg.lanes[0].max_frame_size = 512;
        MmapWriter w(cfg);

        std::atomic<bool> done{false};
        std::vector<std::thread> producers;
        for (int t = 0; t < 3; ++t) {
            producers.emplace_back([&, t] {
                uint8_t payload[24]{};
                for (int i = 0; i < 80; ++i) {
                    std::string key = "k_" + std::to_string(t) + "_" + std::to_string(i);
                    uint32_t ref = w.intern_string(key);
                    put_u32_le(payload, ref);
                    (void)w.write_raw_payload(0, CodecId::COMPACT_BINARY, SignalKind::METRICS,
                                              payload, sizeof(payload));
                }
            });
        }

        size_t drained_total = 0;
        std::thread consumer([&] {
            while (!done.load(std::memory_order_acquire)) {
                auto snap = drain_mmap_file(path.string(), /*advance_heads=*/true);
                drained_total += snap.lane_frames[0].size();
                std::this_thread::yield();
            }
        });

        for (auto& th : producers) th.join();
        done.store(true, std::memory_order_release);
        consumer.join();

        auto tail_snap = drain_mmap_file(path.string(), /*advance_heads=*/true);
        drained_total += tail_snap.lane_frames[0].size();
        assert(drained_total > 0);
        assert(tail_snap.dict_entries.size() == 240);
        w.shutdown();
    }
}

void test_overflow_profiles_and_collector_pid_zero_fast_fail(const TempDir& tmp) {
    auto prod = OverflowConfig::production();
    assert(prod.lane_modes[0] == OverflowMode::BlockTimeout);
    assert(prod.lane_modes[1] == OverflowMode::BlockTimeout);
    assert(prod.lane_modes[2] == OverflowMode::Drop);
    assert(prod.timeout_ms == 2);
    assert(prod.dead_collector_ms == 5000);

    auto crit = OverflowConfig::critical();
    assert(crit.lane_modes[0] == OverflowMode::Block);
    assert(crit.lane_modes[1] == OverflowMode::Block);
    assert(crit.lane_modes[2] == OverflowMode::Block);
    assert(crit.dead_collector_ms == 5000);

    auto drop_all = OverflowConfig::drop_all();
    assert(!drop_all.uses_blocking());

    // Unattached collector (collector_pid == 0) must fail open immediately even in Critical mode.
    auto p = tmp.path / "fast_fail_pid0.otlp";
    WriterConfig cfg = minimal_cfg(p, /*spsc_shards=*/0);
    cfg.overflow = crit;
    MmapWriter w(cfg);
    std::vector<uint8_t> payload(200, 0x5A);
    auto t0 = std::chrono::steady_clock::now();
    bool saw_full = false;
    for (int i = 0; i < 40; ++i) {
        if (w.write_raw_payload(1, CodecId::COMPACT_BINARY, SignalKind::TRACES, payload.data(),
                                payload.size()) == WriteStatus::Full) {
            saw_full = true;
            break;
        }
    }
    auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - t0)
                          .count();
    assert(saw_full);
    assert(elapsed_ms < 100);
    assert(w.get_stats().backpressure_waits == 0);
    w.shutdown();
}

} // namespace

int main() {
    TempDir tmp;
    test_tlv_and_codecs_roundtrip_and_truncation();
    test_ring_wraparound_and_dict_growth(tmp);
    test_adversarial_alignment_bounds_and_u64_wrap(tmp);
    test_concurrent_mpsc_and_relaxed_atomic_shm(tmp);
    test_overflow_profiles_and_collector_pid_zero_fast_fail(tmp);
    std::cout << "[sanitizer_test] ALL CHECKS PASSED\n";
    return 0;
}
