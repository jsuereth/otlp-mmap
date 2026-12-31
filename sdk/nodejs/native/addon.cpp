#include <node_api.h>

#include "codecs.hpp"
#include "mmap_reader.hpp"
#include "mmap_writer.hpp"
#include "protocol.hpp"
#include "tlv.hpp"

#include <array>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <vector>

namespace {

using namespace otlp_mmap;

// ============================================================================
// N-API Helpers
// ============================================================================

inline void check_napi(napi_env env, napi_status st, const char* msg) {
    if (st != napi_ok) {
        bool pending = false;
        napi_is_exception_pending(env, &pending);
        if (!pending) {
            napi_throw_error(env, nullptr, msg);
        }
        throw ProtocolError(msg);
    }
}

inline bool is_null_or_undef(napi_env env, napi_value v) {
    if (!v) return true;
    napi_valuetype t = napi_undefined;
    if (napi_typeof(env, v, &t) != napi_ok) return true;
    return t == napi_undefined || t == napi_null;
}

inline napi_value get_prop(napi_env env, napi_value obj, const char* key) {
    napi_value out = nullptr;
    if (napi_get_named_property(env, obj, key, &out) != napi_ok) return nullptr;
    return out;
}

inline bool has_prop(napi_env env, napi_value obj, const char* key) {
    napi_value v = get_prop(env, obj, key);
    return !is_null_or_undef(env, v);
}

inline std::string to_string(napi_env env, napi_value v) {
    if (!v) throw ProtocolError("Expected string");
    size_t len = 0;
    check_napi(env, napi_get_value_string_utf8(env, v, nullptr, 0, &len), "Expected string");
    std::string s(len, '\0');
    size_t copied = 0;
    check_napi(env, napi_get_value_string_utf8(env, v, s.data(), len + 1, &copied),
               "Failed to read UTF-8 string");
    s.resize(copied);
    return s;
}

inline bool to_bool(napi_env env, napi_value v) {
    if (!v) throw ProtocolError("Expected boolean");
    bool b = false;
    check_napi(env, napi_get_value_bool(env, v, &b), "Expected boolean");
    return b;
}

inline uint32_t to_u32_typed(napi_env env, napi_value v, napi_valuetype t) {
    if (!v) throw ProtocolError("Expected uint32 or bigint");
    if (t == napi_number) {
        double d = 0.0;
        check_napi(env, napi_get_value_double(env, v, &d), "Expected uint32");
        if (!std::isfinite(d) || d < 0.0 || d > 4294967295.0) {
            throw ProtocolError("Expected finite uint32 in [0, 2^32 - 1]");
        }
        return static_cast<uint32_t>(d);
    }
    if (t == napi_bigint) {
        uint64_t val = 0;
        bool lossless = false;
        check_napi(env, napi_get_value_bigint_uint64(env, v, &val, &lossless), "Expected uint64");
        if (!lossless || val > std::numeric_limits<uint32_t>::max()) {
            throw ProtocolError("BigInt out of uint32 range");
        }
        return static_cast<uint32_t>(val);
    }
    throw ProtocolError("Expected uint32 or bigint");
}

inline uint32_t to_u32(napi_env env, napi_value v) {
    if (!v) throw ProtocolError("Expected uint32");
    napi_valuetype t = napi_undefined;
    check_napi(env, napi_typeof(env, v, &t), "Failed typeof");
    return to_u32_typed(env, v, t);
}

inline int32_t to_i32(napi_env env, napi_value v) {
    if (!v) throw ProtocolError("Expected int32");
    napi_valuetype t = napi_undefined;
    check_napi(env, napi_typeof(env, v, &t), "Failed typeof");
    if (t == napi_bigint) {
        int64_t val = 0;
        bool lossless = false;
        check_napi(env, napi_get_value_bigint_int64(env, v, &val, &lossless), "Expected int32");
        if (!lossless || val < std::numeric_limits<int32_t>::min() ||
            val > std::numeric_limits<int32_t>::max()) {
            throw ProtocolError("BigInt out of int32 range");
        }
        return static_cast<int32_t>(val);
    }
    double d = 0.0;
    check_napi(env, napi_get_value_double(env, v, &d), "Expected int32");
    if (!std::isfinite(d) || d < -2147483648.0 || d > 2147483647.0) {
        throw ProtocolError("Expected finite int32 in [-2^31, 2^31 - 1]");
    }
    return static_cast<int32_t>(d);
}

inline uint64_t to_u64_typed(napi_env env, napi_value v, napi_valuetype t) {
    if (!v) throw ProtocolError("Expected number or bigint");
    if (t == napi_bigint) {
        uint64_t val = 0;
        bool lossless = false;
        check_napi(env, napi_get_value_bigint_uint64(env, v, &val, &lossless), "Expected bigint u64");
        if (!lossless) {
            throw ProtocolError("BigInt out of uint64 range");
        }
        return val;
    }
    if (t == napi_number) {
        double d = 0.0;
        check_napi(env, napi_get_value_double(env, v, &d), "Expected number");
        if (!std::isfinite(d) || d < 0.0 || d >= 18446744073709551616.0) {
            throw ProtocolError("Expected non-negative finite uint64 < 2^64");
        }
        return static_cast<uint64_t>(d);
    }
    throw ProtocolError("Expected number or bigint");
}

inline uint64_t to_u64(napi_env env, napi_value v) {
    if (!v) throw ProtocolError("Expected uint64");
    napi_valuetype t = napi_undefined;
    check_napi(env, napi_typeof(env, v, &t), "Failed typeof");
    return to_u64_typed(env, v, t);
}

inline int64_t to_i64_typed(napi_env env, napi_value v, napi_valuetype t) {
    if (!v) throw ProtocolError("Expected int64 or bigint");
    if (t == napi_number) {
        double d = 0.0;
        check_napi(env, napi_get_value_double(env, v, &d), "Expected int64");
        if (!std::isfinite(d) || d < -9223372036854775808.0 || d >= 9223372036854775808.0) {
            throw ProtocolError("Expected finite int64 in [-2^63, 2^63)");
        }
        return static_cast<int64_t>(d);
    }
    if (t == napi_bigint) {
        int64_t val = 0;
        bool lossless = false;
        check_napi(env, napi_get_value_bigint_int64(env, v, &val, &lossless), "Expected bigint i64");
        if (!lossless) {
            throw ProtocolError("BigInt out of int64 range");
        }
        return val;
    }
    throw ProtocolError("Expected int64 or bigint");
}

inline int64_t to_i64(napi_env env, napi_value v) {
    if (!v) throw ProtocolError("Expected int64");
    napi_valuetype t = napi_undefined;
    check_napi(env, napi_typeof(env, v, &t), "Failed typeof");
    return to_i64_typed(env, v, t);
}

inline double to_f64(napi_env env, napi_value v) {
    if (!v) throw ProtocolError("Expected number");
    double d = 0.0;
    check_napi(env, napi_get_value_double(env, v, &d), "Expected number");
    return d;
}

inline bool get_prop_val(napi_env env, napi_value obj, const char* key, napi_value& out,
                         napi_valuetype& type) noexcept {
    if (!obj) return false;
    if (napi_get_named_property(env, obj, key, &out) != napi_ok || !out) return false;
    if (napi_typeof(env, out, &type) != napi_ok) return false;
    return type != napi_undefined && type != napi_null;
}

inline uint32_t to_u32_fast(napi_env env, napi_value v) {
    if (!v) throw ProtocolError("Expected uint32");
    double d = 0.0;
    if (napi_get_value_double(env, v, &d) == napi_ok) {
        if (!std::isfinite(d) || d < 0.0 || d > 4294967295.0) {
            throw ProtocolError("Expected finite uint32 in [0, 2^32 - 1]");
        }
        return static_cast<uint32_t>(d);
    }
    return to_u32(env, v);
}

inline void get_bytes_view(napi_env env, napi_value v, const uint8_t*& ptr, size_t& len) {
    if (!v) throw ProtocolError("Expected Buffer or Uint8Array");
    void* data = nullptr;
    if (napi_get_buffer_info(env, v, &data, &len) == napi_ok) {
        ptr = static_cast<const uint8_t*>(data);
        return;
    }
    bool is_ta = false;
    if (napi_is_typedarray(env, v, &is_ta) == napi_ok && is_ta) {
        napi_typedarray_type type;
        napi_value ab = nullptr;
        size_t byte_off = 0;
        check_napi(env, napi_get_typedarray_info(env, v, &type, &len, &data, &ab, &byte_off),
                   "Failed get_typedarray_info");
        if (type != napi_uint8_array && type != napi_uint8_clamped_array) {
            throw ProtocolError("Expected Uint8Array or Buffer");
        }
        ptr = static_cast<const uint8_t*>(data);
        return;
    }
    throw ProtocolError("Expected Buffer or Uint8Array");
}

inline uint8_t* get_fixed_bytes_mut_ptr(napi_env env, napi_value v, size_t expected_len) {
    if (!v) throw ProtocolError("Expected writable Buffer");
    void* data = nullptr;
    size_t len = 0;
    if (napi_get_buffer_info(env, v, &data, &len) == napi_ok) {
        if (len != expected_len) {
            throw ProtocolError("Expected exactly " + std::to_string(expected_len) + " bytes");
        }
        return static_cast<uint8_t*>(data);
    }
    throw ProtocolError("Expected writable Buffer");
}

template <size_t N>
inline const uint8_t* get_fixed_bytes_ptr(napi_env env, napi_value v) {
    const uint8_t* ptr = nullptr;
    size_t len = 0;
    get_bytes_view(env, v, ptr, len);
    if (len != N) {
        throw ProtocolError("Expected exactly " + std::to_string(N) + " bytes, got " +
                            std::to_string(len));
    }
    return ptr;
}

inline std::vector<uint8_t> to_bytes(napi_env env, napi_value v) {
    const uint8_t* ptr = nullptr;
    size_t len = 0;
    get_bytes_view(env, v, ptr, len);
    return std::vector<uint8_t>(ptr, ptr + len);
}

template <size_t N>
inline std::array<uint8_t, N> to_fixed_bytes(napi_env env, napi_value v) {
    const uint8_t* ptr = get_fixed_bytes_ptr<N>(env, v);
    std::array<uint8_t, N> out{};
    std::memcpy(out.data(), ptr, N);
    return out;
}

// Re-entrancy-safe scratch buffer guard: uses thread_local ByteWriter on the common
// non-reentrant path and transparently falls back to a local ByteWriter if a JS getter
// re-enters a native writer callback mid-encoding (N-03).
class ScratchGuard {
  public:
    ScratchGuard() {
        if (!in_use()) {
            in_use() = true;
            owns_tl_ = true;
            auto& tl = tl_buf();
            tl.buf.clear();
            bw_ = &tl;
        } else {
            local_.reserve(512);
            bw_ = &local_;
        }
    }

    ~ScratchGuard() {
        if (owns_tl_) {
            auto& tl = tl_buf();
            if (tl.buf.capacity() > 65536) {
                std::vector<uint8_t>().swap(tl.buf);
                tl.buf.reserve(4096);
            }
            in_use() = false;
        }
    }

    ScratchGuard(const ScratchGuard&) = delete;
    ScratchGuard& operator=(const ScratchGuard&) = delete;

    ByteWriter& get() noexcept { return *bw_; }

  private:
    static bool& in_use() noexcept {
        thread_local bool busy = false;
        return busy;
    }

    static ByteWriter& tl_buf() {
        thread_local ByteWriter bw = [] {
            ByteWriter init;
            init.reserve(4096);
            return init;
        }();
        return bw;
    }

    ByteWriter* bw_ = nullptr;
    ByteWriter local_;
    bool owns_tl_ = false;
};

inline uint32_t intern_js_string(MmapWriter* writer, napi_env env, napi_value v) {
    if (!writer) return 0;
    char stack_buf[256];
    size_t copied = 0;
    check_napi(env, napi_get_value_string_utf8(env, v, stack_buf, sizeof(stack_buf), &copied),
               "Expected string");
    // N-API never splits a multi-byte UTF-8 sequence (up to 4 bytes) at the end of `stack_buf`.
    // Therefore `copied` is guaranteed untruncated iff at least 4 payload bytes + 1 NUL byte
    // remained unused (`copied < sizeof(stack_buf) - 4`). Otherwise fall back to exact length.
    if (copied < sizeof(stack_buf) - 4) {
        if (copied == 0) return 0;
        return writer->intern_string(std::string_view(stack_buf, copied));
    }
    std::string full = to_string(env, v);
    return writer->intern_string(full);
}

inline void write_js_lp_str(ByteWriter& w, napi_env env, napi_value v) {
    char stack_buf[512];
    size_t copied = 0;
    check_napi(env, napi_get_value_string_utf8(env, v, stack_buf, sizeof(stack_buf), &copied),
               "Expected string");
    // Require >= 4 unused payload bytes + NUL so a trailing 2/3/4-byte UTF-8 char cannot be dropped.
    if (copied < sizeof(stack_buf) - 4) {
        w.write_u16(static_cast<uint16_t>(copied));
        if (copied > 0) {
            w.write_bytes(reinterpret_cast<const uint8_t*>(stack_buf), copied);
        }
        return;
    }
    size_t full_len = 0;
    check_napi(env, napi_get_value_string_utf8(env, v, nullptr, 0, &full_len), "Expected string");
    if (full_len > 65535) {
        throw ProtocolError("LpStr exceeds 65535 bytes");
    }
    w.write_u16(static_cast<uint16_t>(full_len));
    size_t pos = w.buf.size();
    w.buf.resize(pos + full_len + 1);
    size_t written = 0;
    check_napi(env,
               napi_get_value_string_utf8(env, v, reinterpret_cast<char*>(w.buf.data() + pos),
                                          full_len + 1, &written),
               "Failed to read UTF-8 string");
    w.buf.resize(pos + written);
}

inline napi_value make_buffer(napi_env env, const uint8_t* data, size_t len) {
    void* dst = nullptr;
    napi_value out = nullptr;
    check_napi(env, napi_create_buffer_copy(env, len, data, &dst, &out),
               "Failed napi_create_buffer_copy");
    return out;
}

inline napi_value make_string(napi_env env, std::string_view s) {
    napi_value out = nullptr;
    check_napi(env, napi_create_string_utf8(env, s.data(), s.size(), &out),
               "Failed napi_create_string_utf8");
    return out;
}

inline napi_value make_u32(napi_env env, uint32_t v) {
    napi_value out = nullptr;
    check_napi(env, napi_create_uint32(env, v, &out), "Failed napi_create_uint32");
    return out;
}

inline napi_value make_i32(napi_env env, int32_t v) {
    napi_value out = nullptr;
    check_napi(env, napi_create_int32(env, v, &out), "Failed napi_create_int32");
    return out;
}

inline napi_value make_u64_bigint(napi_env env, uint64_t v) {
    napi_value out = nullptr;
    check_napi(env, napi_create_bigint_uint64(env, v, &out), "Failed napi_create_bigint_uint64");
    return out;
}

inline napi_value make_i64_bigint(napi_env env, int64_t v) {
    napi_value out = nullptr;
    check_napi(env, napi_create_bigint_int64(env, v, &out), "Failed napi_create_bigint_int64");
    return out;
}

inline napi_value make_f64(napi_env env, double v) {
    napi_value out = nullptr;
    check_napi(env, napi_create_double(env, v, &out), "Failed napi_create_double");
    return out;
}

inline napi_value make_bool(napi_env env, bool v) {
    napi_value out = nullptr;
    check_napi(env, napi_get_boolean(env, v, &out), "Failed napi_get_boolean");
    return out;
}

inline void set_prop(napi_env env, napi_value obj, const char* key, napi_value val) {
    check_napi(env, napi_set_named_property(env, obj, key, val), "Failed napi_set_named_property");
}

// ============================================================================
// JS <-> C++ Struct Conversions (AnyValue, TlvAttr, SpanContext, etc.)
// ============================================================================

inline TlvAttr js_to_tlv_attr(napi_env env, napi_value obj, MmapWriter* writer, uint32_t depth);

inline AnyValue js_to_any_value(napi_env env, napi_value v, MmapWriter* writer, uint32_t depth) {
    if (is_null_or_undef(env, v)) return AnyValue::make_empty();
    napi_valuetype t = napi_undefined;
    check_napi(env, napi_typeof(env, v, &t), "typeof failed");

    if (t == napi_string) return AnyValue::make_string(to_string(env, v));
    if (t == napi_boolean) return AnyValue::make_bool(to_bool(env, v));
    if (t == napi_bigint) return AnyValue::make_int(to_i64(env, v));
    if (t == napi_number) {
        double d = to_f64(env, v);
        // If finite integral number within safe JS int range, treat as int (int32 if fits)
        if (std::isfinite(d) && std::trunc(d) == d &&
            d >= -9007199254740991.0 && d <= 9007199254740991.0 &&
            !(d == 0.0 && std::signbit(d))) {
            return AnyValue::make_int(static_cast<int64_t>(d));
        }
        return AnyValue::make_double(d);
    }
    if (t == napi_object) {
        bool is_buf = false;
        check_napi(env, napi_is_buffer(env, v, &is_buf), "is_buffer failed");
        bool is_ta = false;
        check_napi(env, napi_is_typedarray(env, v, &is_ta), "is_typedarray failed");
        if (is_buf || is_ta) {
            return AnyValue::make_bytes(to_bytes(env, v));
        }
        bool is_arr = false;
        check_napi(env, napi_is_array(env, v, &is_arr), "is_array failed");
        if (is_arr) {
            if (depth >= MAX_TLV_DEPTH) {
                throw ProtocolError("TLV recursion depth exceeds 64");
            }
            uint32_t n = 0;
            check_napi(env, napi_get_array_length(env, v, &n), "get_array_length failed");
            AnyValue out;
            out.kind = ValKind::ARRAY;
            out.array_val.reserve(n);
            for (uint32_t i = 0; i < n; ++i) {
                napi_value elem = nullptr;
                check_napi(env, napi_get_element(env, v, i, &elem), "get_element failed");
                out.array_val.push_back(js_to_any_value(env, elem, writer, depth + 1));
            }
            return out;
        }
        // Check explicit tagged AnyValue object: { __tlvKind: number, value?: ... }
        if (has_prop(env, v, "__tlvKind")) {
            uint32_t k_u32 = to_u32(env, get_prop(env, v, "__tlvKind"));
            if (k_u32 > ValKind::KVLIST) {
                throw ProtocolError("Invalid __tlvKind");
            }
            uint8_t k = static_cast<uint8_t>(k_u32);
            napi_value inner = get_prop(env, v, "value");
            switch (k) {
            case ValKind::EMPTY:
                return AnyValue::make_empty();
            case ValKind::STRING:
                return AnyValue::make_string(to_string(env, inner));
            case ValKind::BOOL_FALSE:
                return AnyValue::make_bool(false);
            case ValKind::BOOL_TRUE:
                return AnyValue::make_bool(true);
            case ValKind::INT32: {
                AnyValue av;
                av.kind = ValKind::INT32;
                av.int_val = to_i32(env, inner);
                return av;
            }
            case ValKind::INT64:
                return AnyValue::make_int64_explicit(to_i64(env, inner));
            case ValKind::DOUBLE:
                return AnyValue::make_double(to_f64(env, inner));
            case ValKind::BYTES:
                return AnyValue::make_bytes(to_bytes(env, inner));
            case ValKind::VALUE_REF32:
                return AnyValue::make_ref32(to_u32(env, inner));
            case ValKind::VALUE_REF64:
                return AnyValue::make_ref64(to_u64(env, inner));
            case ValKind::ARRAY:
                if (depth >= MAX_TLV_DEPTH) {
                    throw ProtocolError("TLV recursion depth exceeds 64");
                }
                return js_to_any_value(env, inner, writer, depth + 1);
            case ValKind::KVLIST: {
                if (depth >= MAX_TLV_DEPTH) {
                    throw ProtocolError("TLV recursion depth exceeds 64");
                }
                AnyValue av;
                av.kind = ValKind::KVLIST;
                uint32_t n = 0;
                check_napi(env, napi_get_array_length(env, inner, &n), "Expected kvlist array");
                av.kvlist_val.reserve(n);
                for (uint32_t i = 0; i < n; ++i) {
                    napi_value el = nullptr;
                    check_napi(env, napi_get_element(env, inner, i, &el), "get_element failed");
                    av.kvlist_val.push_back(js_to_tlv_attr(env, el, writer, depth + 1));
                }
                return av;
            }
            default:
                throw ProtocolError("Invalid __tlvKind");
            }
        }
        // Plain JS object -> KVLIST (own enumerable non-symbol properties only; N-11)
        if (depth >= MAX_TLV_DEPTH) {
            throw ProtocolError("TLV recursion depth exceeds 64");
        }
        napi_value keys = nullptr;
        check_napi(env,
                   napi_get_all_property_names(
                       env, v, napi_key_own_only,
                       static_cast<napi_key_filter>(napi_key_enumerable | napi_key_skip_symbols),
                       napi_key_numbers_to_strings, &keys),
                   "get_all_property_names failed");
        uint32_t n = 0;
        check_napi(env, napi_get_array_length(env, keys, &n), "get_array_length failed");
        AnyValue out;
        out.kind = ValKind::KVLIST;
        out.kvlist_val.reserve(n);
        for (uint32_t i = 0; i < n; ++i) {
            napi_value k = nullptr;
            check_napi(env, napi_get_element(env, keys, i, &k), "get_element failed");
            std::string ks = to_string(env, k);
            napi_value val = nullptr;
            check_napi(env, napi_get_property(env, v, k, &val), "get_property failed");
            TlvAttr a;
            a.key_ref = writer ? writer->intern_string(ks) : 0;
            a.value = js_to_any_value(env, val, writer, depth + 1);
            out.kvlist_val.push_back(std::move(a));
        }
        return out;
    }
    return AnyValue::make_empty();
}

inline TlvAttr js_to_tlv_attr(napi_env env, napi_value obj, MmapWriter* writer, uint32_t depth) {
    TlvAttr a;
    if (has_prop(env, obj, "keyRef")) {
        a.key_ref = to_u64(env, get_prop(env, obj, "keyRef"));
        if (has_prop(env, obj, "keyRef64")) {
            a.key_ref64 = to_bool(env, get_prop(env, obj, "keyRef64"));
        }
    } else if (has_prop(env, obj, "key")) {
        std::string k = to_string(env, get_prop(env, obj, "key"));
        a.key_ref = writer ? writer->intern_string(k) : 0;
    }
    a.value = js_to_any_value(env, get_prop(env, obj, "value"), writer, depth);
    return a;
}

inline std::vector<TlvAttr> js_to_attrs(napi_env env, napi_value v, MmapWriter* writer) {
    std::vector<TlvAttr> out;
    if (is_null_or_undef(env, v)) return out;
    bool is_arr = false;
    check_napi(env, napi_is_array(env, v, &is_arr), "is_array failed");
    if (is_arr) {
        uint32_t n = 0;
        check_napi(env, napi_get_array_length(env, v, &n), "get_array_length failed");
        out.reserve(n);
        for (uint32_t i = 0; i < n; ++i) {
            napi_value el = nullptr;
            check_napi(env, napi_get_element(env, v, i, &el), "get_element failed");
            out.push_back(js_to_tlv_attr(env, el, writer, 0));
        }
        return out;
    }
    // Plain object { key: value } -> own enumerable properties only, sorted ascending by UTF-8 key
    napi_value keys = nullptr;
    check_napi(env,
               napi_get_all_property_names(
                   env, v, napi_key_own_only,
                   static_cast<napi_key_filter>(napi_key_enumerable | napi_key_skip_symbols),
                   napi_key_numbers_to_strings, &keys),
               "get_all_property_names failed");
    uint32_t n = 0;
    check_napi(env, napi_get_array_length(env, keys, &n), "get_array_length failed");
    std::vector<std::pair<std::string, napi_value>> pairs;
    pairs.reserve(n);
    for (uint32_t i = 0; i < n; ++i) {
        napi_value k = nullptr;
        check_napi(env, napi_get_element(env, keys, i, &k), "get_element failed");
        napi_value val = nullptr;
        check_napi(env, napi_get_property(env, v, k, &val), "get_property failed");
        if (is_null_or_undef(env, val)) continue;
        std::string ks = to_string(env, k);
        if (ks.empty()) continue;
        pairs.emplace_back(std::move(ks), val);
    }
    std::sort(pairs.begin(), pairs.end(),
              [](const auto& a, const auto& b) { return a.first < b.first; });
    out.reserve(pairs.size());
    for (const auto& [ks, val] : pairs) {
        TlvAttr a;
        a.key_ref = writer ? writer->intern_string(ks) : 0;
        a.value = js_to_any_value(env, val, writer, 0);
        out.push_back(std::move(a));
    }
    return out;
}

// ============================================================================
// Direct Zero-Alloc JS -> ByteWriter Encoders (Codec 0x01 Fast Paths)
// ============================================================================

inline void encode_js_any_value_direct(ByteWriter& w, napi_env env, napi_value v,
                                       MmapWriter* writer, uint32_t depth = 0) {
    if (!v) {
        w.write_u8(ValKind::EMPTY);
        return;
    }
    napi_valuetype t = napi_undefined;
    check_napi(env, napi_typeof(env, v, &t), "typeof failed");
    switch (t) {
    case napi_undefined:
    case napi_null:
        w.write_u8(ValKind::EMPTY);
        return;
    case napi_boolean: {
        bool b = false;
        check_napi(env, napi_get_value_bool(env, v, &b), "Expected boolean");
        w.write_u8(b ? ValKind::BOOL_TRUE : ValKind::BOOL_FALSE);
        return;
    }
    case napi_number: {
        double d = 0.0;
        check_napi(env, napi_get_value_double(env, v, &d), "Expected number");
        if (std::isfinite(d) && std::trunc(d) == d &&
            d >= -9007199254740991.0 && d <= 9007199254740991.0 &&
            !(d == 0.0 && std::signbit(d))) {
            int64_t i = static_cast<int64_t>(d);
            if (i >= std::numeric_limits<int32_t>::min() &&
                i <= std::numeric_limits<int32_t>::max()) {
                w.write_u8(ValKind::INT32);
                w.write_i32(static_cast<int32_t>(i));
            } else {
                w.write_u8(ValKind::INT64);
                w.write_i64(i);
            }
        } else {
            w.write_u8(ValKind::DOUBLE);
            w.write_f64(d);
        }
        return;
    }
    case napi_string: {
        char stack_buf[512];
        size_t copied = 0;
        check_napi(env, napi_get_value_string_utf8(env, v, stack_buf, sizeof(stack_buf), &copied),
                   "Expected string");
        // Require >= 4 unused payload bytes + NUL so a trailing 2/3/4-byte UTF-8 char cannot be dropped.
        if (copied < sizeof(stack_buf) - 4) {
            if (copied <= 255) {
                w.write_u8(static_cast<uint8_t>(ValKind::STRING | TAG_SHORT_LEN));
                w.write_u8(static_cast<uint8_t>(copied));
            } else {
                w.write_u8(ValKind::STRING);
                w.write_u16(static_cast<uint16_t>(copied));
            }
            if (copied > 0) {
                w.write_bytes(reinterpret_cast<const uint8_t*>(stack_buf), copied);
            }
            return;
        }
        size_t full_len = 0;
        check_napi(env, napi_get_value_string_utf8(env, v, nullptr, 0, &full_len), "Expected string");
        if (full_len > 65535) {
            throw ProtocolError("TLV string exceeds 65535 bytes");
        }
        w.write_u8(ValKind::STRING);
        w.write_u16(static_cast<uint16_t>(full_len));
        size_t pos = w.buf.size();
        w.buf.resize(pos + full_len + 1);
        size_t written = 0;
        check_napi(env,
                   napi_get_value_string_utf8(env, v, reinterpret_cast<char*>(w.buf.data() + pos),
                                              full_len + 1, &written),
                   "Failed to read UTF-8 string");
        w.buf.resize(pos + written);
        return;
    }
    case napi_bigint: {
        int64_t i = to_i64_typed(env, v, t);
        if (i >= std::numeric_limits<int32_t>::min() &&
            i <= std::numeric_limits<int32_t>::max()) {
            w.write_u8(ValKind::INT32);
            w.write_i32(static_cast<int32_t>(i));
        } else {
            w.write_u8(ValKind::INT64);
            w.write_i64(i);
        }
        return;
    }
    case napi_object: {
        auto av = js_to_any_value(env, v, writer, depth);
        encode_any_value(w, av, depth);
        return;
    }
    default:
        w.write_u8(ValKind::EMPTY);
        return;
    }
}

inline void encode_js_tlv_attr_direct(ByteWriter& w, napi_env env, uint64_t key_ref,
                                      bool key_ref64, napi_value val, MmapWriter* writer) {
    bool use_ref64 = key_ref64 || (key_ref > std::numeric_limits<uint32_t>::max());
    uint8_t key_flag = use_ref64 ? TAG_KEY_REF64 : 0;

    auto write_key = [&]() {
        if (use_ref64) {
            w.write_u64(key_ref);
        } else {
            w.write_u32(static_cast<uint32_t>(key_ref));
        }
    };

    if (!val) {
        w.write_u8(static_cast<uint8_t>(ValKind::EMPTY | key_flag));
        write_key();
        return;
    }
    napi_valuetype t = napi_undefined;
    check_napi(env, napi_typeof(env, val, &t), "typeof failed");
    switch (t) {
    case napi_undefined:
    case napi_null:
        w.write_u8(static_cast<uint8_t>(ValKind::EMPTY | key_flag));
        write_key();
        return;
    case napi_boolean: {
        bool b = false;
        check_napi(env, napi_get_value_bool(env, val, &b), "Expected boolean");
        w.write_u8(static_cast<uint8_t>((b ? ValKind::BOOL_TRUE : ValKind::BOOL_FALSE) | key_flag));
        write_key();
        return;
    }
    case napi_number: {
        double d = 0.0;
        check_napi(env, napi_get_value_double(env, val, &d), "Expected number");
        if (std::isfinite(d) && std::trunc(d) == d &&
            d >= -9007199254740991.0 && d <= 9007199254740991.0 &&
            !(d == 0.0 && std::signbit(d))) {
            int64_t i = static_cast<int64_t>(d);
            if (i >= std::numeric_limits<int32_t>::min() &&
                i <= std::numeric_limits<int32_t>::max()) {
                w.write_u8(static_cast<uint8_t>(ValKind::INT32 | key_flag));
                write_key();
                w.write_i32(static_cast<int32_t>(i));
            } else {
                w.write_u8(static_cast<uint8_t>(ValKind::INT64 | key_flag));
                write_key();
                w.write_i64(i);
            }
        } else {
            w.write_u8(static_cast<uint8_t>(ValKind::DOUBLE | key_flag));
            write_key();
            w.write_f64(d);
        }
        return;
    }
    case napi_string: {
        char stack_buf[512];
        size_t copied = 0;
        check_napi(env, napi_get_value_string_utf8(env, val, stack_buf, sizeof(stack_buf), &copied),
                   "Expected string");
        // Require >= 4 unused payload bytes + NUL so a trailing 2/3/4-byte UTF-8 char cannot be dropped.
        if (copied < sizeof(stack_buf) - 4) {
            if (copied <= 255) {
                w.write_u8(static_cast<uint8_t>(ValKind::STRING | key_flag | TAG_SHORT_LEN));
                write_key();
                w.write_u8(static_cast<uint8_t>(copied));
            } else {
                w.write_u8(static_cast<uint8_t>(ValKind::STRING | key_flag));
                write_key();
                w.write_u16(static_cast<uint16_t>(copied));
            }
            if (copied > 0) {
                w.write_bytes(reinterpret_cast<const uint8_t*>(stack_buf), copied);
            }
            return;
        }
        size_t full_len = 0;
        check_napi(env, napi_get_value_string_utf8(env, val, nullptr, 0, &full_len), "Expected string");
        if (full_len > 65535) {
            throw ProtocolError("TLV string exceeds 65535 bytes");
        }
        w.write_u8(static_cast<uint8_t>(ValKind::STRING | key_flag));
        write_key();
        w.write_u16(static_cast<uint16_t>(full_len));
        size_t pos = w.buf.size();
        w.buf.resize(pos + full_len + 1);
        size_t written = 0;
        check_napi(env,
                   napi_get_value_string_utf8(env, val, reinterpret_cast<char*>(w.buf.data() + pos),
                                              full_len + 1, &written),
                   "Failed to read UTF-8 string");
        w.buf.resize(pos + written);
        return;
    }
    case napi_bigint: {
        int64_t i = to_i64_typed(env, val, t);
        if (i >= std::numeric_limits<int32_t>::min() &&
            i <= std::numeric_limits<int32_t>::max()) {
            w.write_u8(static_cast<uint8_t>(ValKind::INT32 | key_flag));
            write_key();
            w.write_i32(static_cast<int32_t>(i));
        } else {
            w.write_u8(static_cast<uint8_t>(ValKind::INT64 | key_flag));
            write_key();
            w.write_i64(i);
        }
        return;
    }
    case napi_object: {
        TlvAttr a;
        a.key_ref = key_ref;
        a.key_ref64 = key_ref64;
        a.value = js_to_any_value(env, val, writer, 0);
        encode_tlv_attr(w, a, 0);
        return;
    }
    default:
        w.write_u8(static_cast<uint8_t>(ValKind::EMPTY | key_flag));
        write_key();
        return;
    }
}

// Encodes Codec 0x01 inline TLV attributes directly into ByteWriter WITHOUT sorting or heap churn.
inline uint16_t encode_js_attrs_direct(ByteWriter& w, napi_env env, napi_value v,
                                       MmapWriter* writer) {
    if (!v) return 0;
    napi_valuetype vt = napi_undefined;
    if (napi_typeof(env, v, &vt) != napi_ok || vt == napi_undefined || vt == napi_null) {
        return 0;
    }
    bool is_arr = false;
    check_napi(env, napi_is_array(env, v, &is_arr), "is_array failed");
    if (is_arr) {
        uint32_t n = 0;
        check_napi(env, napi_get_array_length(env, v, &n), "get_array_length failed");
        if (n > 65535) throw ProtocolError("Attribute count exceeds 65535");
        for (uint32_t i = 0; i < n; ++i) {
            napi_value el = nullptr;
            check_napi(env, napi_get_element(env, v, i, &el), "get_element failed");
            uint64_t key_ref = 0;
            bool key_ref64 = false;
            napi_value kr_val = nullptr;
            napi_valuetype kr_t = napi_undefined;
            if (get_prop_val(env, el, "keyRef", kr_val, kr_t)) {
                key_ref = to_u64_typed(env, kr_val, kr_t);
                napi_value kr64_val = nullptr;
                napi_valuetype kr64_t = napi_undefined;
                if (get_prop_val(env, el, "keyRef64", kr64_val, kr64_t)) {
                    key_ref64 = to_bool(env, kr64_val);
                }
            } else {
                napi_value k_val = nullptr;
                napi_valuetype k_t = napi_undefined;
                if (get_prop_val(env, el, "key", k_val, k_t)) {
                    key_ref = intern_js_string(writer, env, k_val);
                }
            }
            napi_value val = get_prop(env, el, "value");
            encode_js_tlv_attr_direct(w, env, key_ref, key_ref64, val, writer);
        }
        return static_cast<uint16_t>(n);
    }

    // Plain object { key: value } -> stream directly in JS property order (no sort, no std::vector!)
    napi_value keys = nullptr;
    check_napi(env,
               napi_get_all_property_names(
                   env, v, napi_key_own_only,
                   static_cast<napi_key_filter>(napi_key_enumerable | napi_key_skip_symbols),
                   napi_key_numbers_to_strings, &keys),
               "get_all_property_names failed");
    uint32_t n = 0;
    check_napi(env, napi_get_array_length(env, keys, &n), "get_array_length failed");
    uint32_t count = 0;
    for (uint32_t i = 0; i < n; ++i) {
        napi_value k = nullptr;
        check_napi(env, napi_get_element(env, keys, i, &k), "get_element failed");
        napi_value val = nullptr;
        check_napi(env, napi_get_property(env, v, k, &val), "get_property failed");
        napi_valuetype val_t = napi_undefined;
        if (napi_typeof(env, val, &val_t) != napi_ok || val_t == napi_undefined ||
            val_t == napi_null) {
            continue;
        }
        if (count >= 65535) throw ProtocolError("Attribute count exceeds 65535");
        uint32_t key_ref = intern_js_string(writer, env, k);
        if (key_ref == 0) continue;
        encode_js_tlv_attr_direct(w, env, key_ref, false, val, writer);
        ++count;
    }
    return static_cast<uint16_t>(count);
}

inline SpanContext js_to_span_context(napi_env env, napi_value obj) {
    SpanContext ctx;
    ctx.trace_id = to_fixed_bytes<16>(env, get_prop(env, obj, "traceId"));
    ctx.span_id = to_fixed_bytes<8>(env, get_prop(env, obj, "spanId"));
    if (has_prop(env, obj, "flags")) {
        ctx.flags = to_u32(env, get_prop(env, obj, "flags"));
    }
    return ctx;
}

inline napi_value any_value_to_js(napi_env env, const AnyValue& v);

inline napi_value tlv_attr_to_js(napi_env env, const TlvAttr& a) {
    napi_value obj = nullptr;
    check_napi(env, napi_create_object(env, &obj), "create_object failed");
    if (a.key_ref64 || a.key_ref > std::numeric_limits<uint32_t>::max()) {
        set_prop(env, obj, "keyRef", make_u64_bigint(env, a.key_ref));
        set_prop(env, obj, "keyRef64", make_bool(env, true));
    } else {
        set_prop(env, obj, "keyRef", make_u32(env, static_cast<uint32_t>(a.key_ref)));
    }
    set_prop(env, obj, "valKind", make_u32(env, a.value.kind));
    set_prop(env, obj, "value", any_value_to_js(env, a.value));
    return obj;
}

inline napi_value any_value_to_js(napi_env env, const AnyValue& v) {
    switch (v.kind) {
    case ValKind::EMPTY: {
        napi_value u = nullptr;
        napi_get_undefined(env, &u);
        return u;
    }
    case ValKind::STRING:
        return make_string(env, v.str_val);
    case ValKind::BOOL_FALSE:
        return make_bool(env, false);
    case ValKind::BOOL_TRUE:
        return make_bool(env, true);
    case ValKind::INT32:
        return make_i32(env, static_cast<int32_t>(v.int_val));
    case ValKind::INT64:
        return make_i64_bigint(env, v.int_val);
    case ValKind::DOUBLE:
        return make_f64(env, v.double_val);
    case ValKind::BYTES:
        return make_buffer(env, v.bytes_val.data(), v.bytes_val.size());
    case ValKind::VALUE_REF32:
        return make_u32(env, static_cast<uint32_t>(v.ref_val));
    case ValKind::VALUE_REF64:
        return make_u64_bigint(env, v.ref_val);
    case ValKind::ARRAY: {
        napi_value arr = nullptr;
        check_napi(env, napi_create_array_with_length(env, v.array_val.size(), &arr),
                   "create_array failed");
        for (size_t i = 0; i < v.array_val.size(); ++i) {
            check_napi(env, napi_set_element(env, arr, static_cast<uint32_t>(i),
                                             any_value_to_js(env, v.array_val[i])),
                       "set_element failed");
        }
        return arr;
    }
    case ValKind::KVLIST: {
        napi_value arr = nullptr;
        check_napi(env, napi_create_array_with_length(env, v.kvlist_val.size(), &arr),
                   "create_array failed");
        for (size_t i = 0; i < v.kvlist_val.size(); ++i) {
            check_napi(env, napi_set_element(env, arr, static_cast<uint32_t>(i),
                                             tlv_attr_to_js(env, v.kvlist_val[i])),
                       "set_element failed");
        }
        return arr;
    }
    default: {
        napi_value u = nullptr;
        napi_get_undefined(env, &u);
        return u;
    }
    }
}

inline napi_value attrs_to_js(napi_env env, const std::vector<TlvAttr>& attrs) {
    napi_value arr = nullptr;
    check_napi(env, napi_create_array_with_length(env, attrs.size(), &arr), "create_array failed");
    for (size_t i = 0; i < attrs.size(); ++i) {
        check_napi(env, napi_set_element(env, arr, static_cast<uint32_t>(i),
                                         tlv_attr_to_js(env, attrs[i])),
                   "set_element failed");
    }
    return arr;
}

inline napi_value span_context_to_js(napi_env env, const SpanContext& ctx) {
    napi_value obj = nullptr;
    check_napi(env, napi_create_object(env, &obj), "create_object failed");
    set_prop(env, obj, "traceId", make_buffer(env, ctx.trace_id.data(), 16));
    set_prop(env, obj, "spanId", make_buffer(env, ctx.span_id.data(), 8));
    set_prop(env, obj, "flags", make_u32(env, ctx.flags));
    return obj;
}

inline napi_value file_header_to_js(napi_env env, const FileHeaderData& h) {
    napi_value obj = nullptr;
    check_napi(env, napi_create_object(env, &obj), "create_object failed");
    set_prop(env, obj, "version", make_u32(env, h.version));
    set_prop(env, obj, "featureFlags", make_u32(env, h.feature_flags));
    set_prop(env, obj, "startTimeUnixNano", make_u64_bigint(env, h.start_time_unix_nano));
    set_prop(env, obj, "laneDirOffset", make_u64_bigint(env, h.lane_dir_offset));
    set_prop(env, obj, "dictOffset", make_u64_bigint(env, h.dict_offset));
    set_prop(env, obj, "maxDictBytes", make_u64_bigint(env, h.max_dict_bytes));
    set_prop(env, obj, "fileGeneration", make_u64_bigint(env, h.file_generation));
    set_prop(env, obj, "producerPid", make_u32(env, h.producer_pid));
    set_prop(env, obj, "producerHeartbeatNs", make_u64_bigint(env, h.producer_heartbeat_ns));
    set_prop(env, obj, "producerState", make_u32(env, h.producer_state));
    set_prop(env, obj, "collectorPid", make_u32(env, h.collector_pid));
    set_prop(env, obj, "collectorHeartbeatNs", make_u64_bigint(env, h.collector_heartbeat_ns));
    set_prop(env, obj, "droppedFrames", make_u64_bigint(env, h.dropped_frames));
    set_prop(env, obj, "droppedBytes", make_u64_bigint(env, h.dropped_bytes));
    set_prop(env, obj, "waitState", make_u32(env, h.wait_state));
    set_prop(env, obj, "wakeEpoch", make_u32(env, h.wake_epoch));
    return obj;
}

inline napi_value lane_desc_to_js(napi_env env, const LaneDescriptorData& d) {
    napi_value obj = nullptr;
    check_napi(env, napi_create_object(env, &obj), "create_object failed");
    set_prop(env, obj, "signalKind", make_u32(env, d.signal_kind));
    set_prop(env, obj, "numSpscShards", make_u32(env, d.num_spsc_shards));
    set_prop(env, obj, "spscBaseOffset", make_u64_bigint(env, d.spsc_base_offset));
    set_prop(env, obj, "spscShardCapacity", make_u64_bigint(env, d.spsc_shard_capacity));
    set_prop(env, obj, "mpscOffset", make_u64_bigint(env, d.mpsc_offset));
    set_prop(env, obj, "mpscCapacity", make_u64_bigint(env, d.mpsc_capacity));
    set_prop(env, obj, "maxFrameSize", make_u32(env, d.max_frame_size));
    set_prop(env, obj, "defaultCodec", make_u32(env, d.default_codec));
    set_prop(env, obj, "claimedSpscMask", make_u64_bigint(env, d.claimed_spsc_mask));
    set_prop(env, obj, "laneDroppedFrames", make_u64_bigint(env, d.lane_dropped_frames));
    return obj;
}

inline napi_value dict_entry_to_js(napi_env env, const DictEntry& de) {
    napi_value obj = nullptr;
    check_napi(env, napi_create_object(env, &obj), "create_object failed");
    set_prop(env, obj, "kind", make_u32(env, de.kind));
    set_prop(env, obj, "entryLen", make_u32(env, de.entry_len));
    switch (de.kind) {
    case DictKind::STRING:
        set_prop(env, obj, "value", make_string(env, de.string_val));
        break;
    case DictKind::RESOURCE:
        set_prop(env, obj, "schemaUrlRef", make_u32(env, de.resource.schema_url_ref));
        set_prop(env, obj, "droppedAttributesCount",
                 make_u32(env, de.resource.dropped_attributes_count));
        set_prop(env, obj, "attributes", attrs_to_js(env, de.resource.attributes));
        break;
    case DictKind::SCOPE:
        set_prop(env, obj, "resourceRef", make_u32(env, de.scope.resource_ref));
        set_prop(env, obj, "nameRef", make_u32(env, de.scope.name_ref));
        set_prop(env, obj, "versionRef", make_u32(env, de.scope.version_ref));
        set_prop(env, obj, "schemaUrlRef", make_u32(env, de.scope.schema_url_ref));
        set_prop(env, obj, "droppedAttributesCount",
                 make_u32(env, de.scope.dropped_attributes_count));
        set_prop(env, obj, "attributes", attrs_to_js(env, de.scope.attributes));
        break;
    case DictKind::METRIC_REF: {
        const auto& m = de.metric_ref;
        set_prop(env, obj, "scopeRef", make_u32(env, m.scope_ref));
        set_prop(env, obj, "nameRef", make_u32(env, m.name_ref));
        set_prop(env, obj, "descriptionRef", make_u32(env, m.description_ref));
        set_prop(env, obj, "unitRef", make_u32(env, m.unit_ref));
        set_prop(env, obj, "startTimeUnixNano", make_u64_bigint(env, m.start_time_unix_nano));
        set_prop(env, obj, "aggKind", make_u32(env, m.agg_kind));
        set_prop(env, obj, "temporality", make_u32(env, m.temporality));
        set_prop(env, obj, "aggFlags", make_u32(env, m.agg_flags));
        set_prop(env, obj, "isAsync", make_bool(env, (m.agg_flags & AggFlags::IS_ASYNCHRONOUS) != 0));
        if (m.agg_kind == AggKind::EXPLICIT_HISTOGRAM) {
            napi_value arr = nullptr;
            check_napi(env, napi_create_array_with_length(env, m.boundaries.size(), &arr), "arr");
            for (size_t i = 0; i < m.boundaries.size(); ++i) {
                check_napi(env,
                           napi_set_element(env, arr, static_cast<uint32_t>(i),
                                            make_f64(env, m.boundaries[i])),
                           "set_element failed");
            }
            set_prop(env, obj, "boundaries", arr);
        } else if (m.agg_kind == AggKind::EXPONENTIAL_HISTOGRAM) {
            set_prop(env, obj, "maxBuckets", make_u32(env, m.max_buckets));
            set_prop(env, obj, "maxScale", make_i32(env, m.max_scale));
            set_prop(env, obj, "zeroThreshold", make_f64(env, m.zero_threshold));
        } else if (m.agg_kind == AggKind::SUMMARY) {
            napi_value arr = nullptr;
            check_napi(env, napi_create_array_with_length(env, m.quantiles.size(), &arr), "arr");
            for (size_t i = 0; i < m.quantiles.size(); ++i) {
                check_napi(env,
                           napi_set_element(env, arr, static_cast<uint32_t>(i),
                                            make_f64(env, m.quantiles[i])),
                           "set_element failed");
            }
            set_prop(env, obj, "quantiles", arr);
        }
        break;
    }
    case DictKind::ATTRIBUTE_SET:
        set_prop(env, obj, "attributes", attrs_to_js(env, de.attr_set.attributes));
        break;
    }
    return obj;
}

inline MetricRefEntry js_to_metric_ref(napi_env env, napi_value obj, MmapWriter* writer) {
    MetricRefEntry m;
    if (has_prop(env, obj, "scopeRef")) m.scope_ref = to_u32(env, get_prop(env, obj, "scopeRef"));
    if (has_prop(env, obj, "nameRef")) {
        m.name_ref = to_u32(env, get_prop(env, obj, "nameRef"));
    } else if (has_prop(env, obj, "name") && writer) {
        m.name_ref = writer->intern_string(to_string(env, get_prop(env, obj, "name")));
    }
    if (has_prop(env, obj, "descriptionRef")) {
        m.description_ref = to_u32(env, get_prop(env, obj, "descriptionRef"));
    } else if (has_prop(env, obj, "description") && writer) {
        m.description_ref = writer->intern_string(to_string(env, get_prop(env, obj, "description")));
    }
    if (has_prop(env, obj, "unitRef")) {
        m.unit_ref = to_u32(env, get_prop(env, obj, "unitRef"));
    } else if (has_prop(env, obj, "unit") && writer) {
        m.unit_ref = writer->intern_string(to_string(env, get_prop(env, obj, "unit")));
    }
    if (has_prop(env, obj, "startTimeUnixNano")) {
        m.start_time_unix_nano = to_u64(env, get_prop(env, obj, "startTimeUnixNano"));
    }
    if (has_prop(env, obj, "aggKind")) {
        uint32_t ak = to_u32(env, get_prop(env, obj, "aggKind"));
        if (ak < AggKind::GAUGE || ak > AggKind::SUMMARY) {
            throw ProtocolError("Invalid MetricRef agg_kind");
        }
        m.agg_kind = static_cast<uint8_t>(ak);
    }
    if (has_prop(env, obj, "temporality")) {
        uint32_t tmp = to_u32(env, get_prop(env, obj, "temporality"));
        if (tmp > Temporality::CUMULATIVE) {
            throw ProtocolError("Invalid MetricRef temporality");
        }
        m.temporality = static_cast<uint8_t>(tmp);
    }
    if (has_prop(env, obj, "aggFlags")) {
        uint32_t af = to_u32(env, get_prop(env, obj, "aggFlags"));
        if ((af & ~static_cast<uint32_t>(AggFlags::KNOWN_MASK)) != 0) {
            throw ProtocolError("Unknown MetricRef agg_flags");
        }
        m.agg_flags = static_cast<uint8_t>(af);
    }
    if (has_prop(env, obj, "isAsync") && to_bool(env, get_prop(env, obj, "isAsync"))) {
        m.agg_flags |= AggFlags::IS_ASYNCHRONOUS;
    }
    if (has_prop(env, obj, "boundaries")) {
        napi_value arr = get_prop(env, obj, "boundaries");
        uint32_t n = 0;
        check_napi(env, napi_get_array_length(env, arr, &n), "boundaries array");
        m.boundaries.reserve(n);
        for (uint32_t i = 0; i < n; ++i) {
            napi_value el = nullptr;
            check_napi(env, napi_get_element(env, arr, i, &el), "boundaries get_element failed");
            m.boundaries.push_back(to_f64(env, el));
        }
    }
    if (has_prop(env, obj, "maxBuckets")) {
        m.max_buckets = to_u32(env, get_prop(env, obj, "maxBuckets"));
    }
    if (has_prop(env, obj, "maxScale")) {
        m.max_scale = to_i32(env, get_prop(env, obj, "maxScale"));
    }
    if (has_prop(env, obj, "zeroThreshold")) {
        m.zero_threshold = to_f64(env, get_prop(env, obj, "zeroThreshold"));
    }
    if (has_prop(env, obj, "quantiles")) {
        napi_value arr = get_prop(env, obj, "quantiles");
        uint32_t n = 0;
        check_napi(env, napi_get_array_length(env, arr, &n), "quantiles array");
        m.quantiles.reserve(n);
        for (uint32_t i = 0; i < n; ++i) {
            napi_value el = nullptr;
            check_napi(env, napi_get_element(env, arr, i, &el), "quantiles get_element failed");
            m.quantiles.push_back(to_f64(env, el));
        }
    }
    if (has_prop(env, obj, "allowedAttrKeyRefs")) {
        napi_value arr = get_prop(env, obj, "allowedAttrKeyRefs");
        uint32_t n = 0;
        check_napi(env, napi_get_array_length(env, arr, &n), "allowedAttrKeyRefs array");
        m.allowed_attr_key_refs.reserve(n);
        for (uint32_t i = 0; i < n; ++i) {
            napi_value el = nullptr;
            check_napi(env, napi_get_element(env, arr, i, &el),
                       "allowedAttrKeyRefs get_element failed");
            m.allowed_attr_key_refs.push_back(to_u32(env, el));
        }
    }
    if (has_prop(env, obj, "metadataAttrs")) {
        m.metadata_attrs = js_to_attrs(env, get_prop(env, obj, "metadataAttrs"), writer);
    }
    return m;
}

inline MeasurementData js_to_measurement(napi_env env, napi_value obj, MmapWriter* writer) {
    MeasurementData m;
    m.metric_ref = to_u32(env, get_prop(env, obj, "metricRef"));
    m.time_unix_nano = to_u64(env, get_prop(env, obj, "timeUnixNano"));
    m.is_double = has_prop(env, obj, "isDouble") && to_bool(env, get_prop(env, obj, "isDouble"));
    if (m.is_double) {
        m.double_value = to_f64(env, get_prop(env, obj, "value"));
    } else {
        m.int_value = to_i64(env, get_prop(env, obj, "value"));
    }
    if (has_prop(env, obj, "noRecordedValue")) {
        m.no_recorded_value = to_bool(env, get_prop(env, obj, "noRecordedValue"));
    }
    if (has_prop(env, obj, "attrSetRef")) {
        uint32_t r = to_u32(env, get_prop(env, obj, "attrSetRef"));
        if (r != 0) m.attr_set_ref = r;
    }
    if (has_prop(env, obj, "spanContext")) {
        m.span_context = js_to_span_context(env, get_prop(env, obj, "spanContext"));
    }
    if (has_prop(env, obj, "attributes")) {
        m.attributes = js_to_attrs(env, get_prop(env, obj, "attributes"), writer);
    }
    return m;
}

inline napi_value measurement_to_js(napi_env env, const MeasurementData& m) {
    napi_value obj = nullptr;
    check_napi(env, napi_create_object(env, &obj), "obj");
    set_prop(env, obj, "metricRef", make_u32(env, m.metric_ref));
    set_prop(env, obj, "timeUnixNano", make_u64_bigint(env, m.time_unix_nano));
    set_prop(env, obj, "isDouble", make_bool(env, m.is_double));
    set_prop(env, obj, "value",
             m.is_double ? make_f64(env, m.double_value) : make_i64_bigint(env, m.int_value));
    set_prop(env, obj, "noRecordedValue", make_bool(env, m.no_recorded_value));
    if (m.attr_set_ref.has_value()) {
        set_prop(env, obj, "attrSetRef", make_u32(env, *m.attr_set_ref));
    }
    if (m.span_context.has_value()) {
        set_prop(env, obj, "spanContext", span_context_to_js(env, *m.span_context));
    }
    set_prop(env, obj, "attributes", attrs_to_js(env, m.attributes));
    return obj;
}

inline SpanEventData js_to_span_event(napi_env env, napi_value obj, MmapWriter* writer) {
    SpanEventData ev;
    uint32_t ek = to_u32(env, get_prop(env, obj, "eventKind"));
    if (ek < SpanEventKind::START_SPAN || ek > SpanEventKind::ADD_EVENT) {
        throw ProtocolError("Invalid SpanEvent event_kind");
    }
    ev.event_kind = static_cast<uint8_t>(ek);
    if (has_prop(env, obj, "scopeRef")) ev.scope_ref = to_u32(env, get_prop(env, obj, "scopeRef"));
    ev.trace_id = to_fixed_bytes<16>(env, get_prop(env, obj, "traceId"));
    ev.span_id = to_fixed_bytes<8>(env, get_prop(env, obj, "spanId"));
    if (has_prop(env, obj, "timestampNs")) {
        ev.timestamp_ns = to_u64(env, get_prop(env, obj, "timestampNs"));
    }
    if (has_prop(env, obj, "spanKind")) {
        uint32_t sk = to_u32(env, get_prop(env, obj, "spanKind"));
        if (sk > 5) throw ProtocolError("Invalid span_kind");
        ev.span_kind = static_cast<uint8_t>(sk);
    }
    if (has_prop(env, obj, "flags")) ev.flags = to_u32(env, get_prop(env, obj, "flags"));
    if (has_prop(env, obj, "parentSpanId")) {
        ev.parent_span_id = to_fixed_bytes<8>(env, get_prop(env, obj, "parentSpanId"));
    }
    if (has_prop(env, obj, "traceState")) {
        ev.trace_state = to_string(env, get_prop(env, obj, "traceState"));
    }
    if (has_prop(env, obj, "name")) ev.name = to_string(env, get_prop(env, obj, "name"));
    if (has_prop(env, obj, "statusCode")) {
        uint32_t sc = to_u32(env, get_prop(env, obj, "statusCode"));
        if (sc > 2) throw ProtocolError("Invalid status_code");
        ev.status_code = static_cast<uint8_t>(sc);
    }
    if (has_prop(env, obj, "statusMessage")) {
        ev.status_message = to_string(env, get_prop(env, obj, "statusMessage"));
    }
    if (has_prop(env, obj, "droppedAttributesCount")) {
        ev.dropped_attributes_count = to_u32(env, get_prop(env, obj, "droppedAttributesCount"));
    }
    if (has_prop(env, obj, "endDroppedCounts")) {
        napi_value dc = get_prop(env, obj, "endDroppedCounts");
        ev.has_end_dropped_counts = true;
        if (has_prop(env, dc, "attributes")) {
            ev.end_dropped_attributes_count = to_u32(env, get_prop(env, dc, "attributes"));
        }
        if (has_prop(env, dc, "events")) {
            ev.end_dropped_events_count = to_u32(env, get_prop(env, dc, "events"));
        }
        if (has_prop(env, dc, "links")) {
            ev.end_dropped_links_count = to_u32(env, get_prop(env, dc, "links"));
        }
    }
    if (has_prop(env, obj, "attributes")) {
        ev.attributes = js_to_attrs(env, get_prop(env, obj, "attributes"), writer);
    }
    if (has_prop(env, obj, "links")) {
        napi_value arr = get_prop(env, obj, "links");
        uint32_t n = 0;
        check_napi(env, napi_get_array_length(env, arr, &n), "links array");
        ev.links.reserve(n);
        for (uint32_t i = 0; i < n; ++i) {
            napi_value el = nullptr;
            check_napi(env, napi_get_element(env, arr, i, &el), "links get_element failed");
            LinkRecordData lk;
            lk.trace_id = to_fixed_bytes<16>(env, get_prop(env, el, "traceId"));
            lk.span_id = to_fixed_bytes<8>(env, get_prop(env, el, "spanId"));
            if (has_prop(env, el, "flags")) lk.flags = to_u32(env, get_prop(env, el, "flags"));
            if (has_prop(env, el, "droppedAttributesCount")) {
                lk.dropped_attributes_count =
                    to_u32(env, get_prop(env, el, "droppedAttributesCount"));
            }
            if (has_prop(env, el, "traceState")) {
                lk.trace_state = to_string(env, get_prop(env, el, "traceState"));
            }
            if (has_prop(env, el, "attributes")) {
                lk.attributes = js_to_attrs(env, get_prop(env, el, "attributes"), writer);
            }
            ev.links.push_back(std::move(lk));
        }
    }
    return ev;
}

inline napi_value span_event_to_js(napi_env env, const SpanEventData& ev) {
    napi_value obj = nullptr;
    check_napi(env, napi_create_object(env, &obj), "obj");
    set_prop(env, obj, "eventKind", make_u32(env, ev.event_kind));
    set_prop(env, obj, "scopeRef", make_u32(env, ev.scope_ref));
    set_prop(env, obj, "traceId", make_buffer(env, ev.trace_id.data(), 16));
    set_prop(env, obj, "spanId", make_buffer(env, ev.span_id.data(), 8));
    set_prop(env, obj, "timestampNs", make_u64_bigint(env, ev.timestamp_ns));
    if (ev.event_kind == SpanEventKind::START_SPAN) {
        set_prop(env, obj, "spanKind", make_u32(env, ev.span_kind));
        set_prop(env, obj, "flags", make_u32(env, ev.flags));
        if (ev.parent_span_id.has_value()) {
            set_prop(env, obj, "parentSpanId", make_buffer(env, ev.parent_span_id->data(), 8));
        }
        if (ev.trace_state.has_value()) {
            set_prop(env, obj, "traceState", make_string(env, *ev.trace_state));
        }
        set_prop(env, obj, "name", make_string(env, ev.name));
    } else if (ev.event_kind == SpanEventKind::END_SPAN ||
               ev.event_kind == SpanEventKind::SET_STATUS) {
        set_prop(env, obj, "statusCode", make_u32(env, ev.status_code));
        if (ev.status_message.has_value()) {
            set_prop(env, obj, "statusMessage", make_string(env, *ev.status_message));
        }
        if (ev.has_end_dropped_counts) {
            napi_value dc = nullptr;
            check_napi(env, napi_create_object(env, &dc), "dc");
            set_prop(env, dc, "attributes", make_u32(env, ev.end_dropped_attributes_count));
            set_prop(env, dc, "events", make_u32(env, ev.end_dropped_events_count));
            set_prop(env, dc, "links", make_u32(env, ev.end_dropped_links_count));
            set_prop(env, obj, "endDroppedCounts", dc);
        }
    } else if (ev.event_kind == SpanEventKind::CHANGE_SPAN_NAME ||
               ev.event_kind == SpanEventKind::ADD_EVENT) {
        set_prop(env, obj, "name", make_string(env, ev.name));
    }
    if (ev.dropped_attributes_count.has_value()) {
        set_prop(env, obj, "droppedAttributesCount", make_u32(env, *ev.dropped_attributes_count));
    }
    if (!ev.attributes.empty() || ev.event_kind == SpanEventKind::START_SPAN ||
        ev.event_kind == SpanEventKind::UPDATE_ATTRIBUTES ||
        ev.event_kind == SpanEventKind::ADD_EVENT) {
        set_prop(env, obj, "attributes", attrs_to_js(env, ev.attributes));
    }
    if (ev.event_kind == SpanEventKind::ADD_LINK) {
        napi_value larr = nullptr;
        check_napi(env, napi_create_array_with_length(env, ev.links.size(), &larr), "larr");
        for (size_t i = 0; i < ev.links.size(); ++i) {
            const auto& lk = ev.links[i];
            napi_value lo = nullptr;
            check_napi(env, napi_create_object(env, &lo), "lo");
            set_prop(env, lo, "traceId", make_buffer(env, lk.trace_id.data(), 16));
            set_prop(env, lo, "spanId", make_buffer(env, lk.span_id.data(), 8));
            set_prop(env, lo, "flags", make_u32(env, lk.flags));
            set_prop(env, lo, "droppedAttributesCount",
                     make_u32(env, lk.dropped_attributes_count));
            set_prop(env, lo, "traceState", make_string(env, lk.trace_state));
            set_prop(env, lo, "attributes", attrs_to_js(env, lk.attributes));
            napi_set_element(env, larr, static_cast<uint32_t>(i), lo);
        }
        set_prop(env, obj, "links", larr);
    }
    return obj;
}

inline LogEventData js_to_log_event(napi_env env, napi_value obj, MmapWriter* writer) {
    LogEventData log;
    if (has_prop(env, obj, "severityNumber")) {
        uint32_t sev = to_u32(env, get_prop(env, obj, "severityNumber"));
        if (sev > 24) throw ProtocolError("Invalid LogEvent severity_number");
        log.severity_number = static_cast<uint8_t>(sev);
    }
    if (has_prop(env, obj, "scopeRef")) {
        log.scope_ref = to_u32(env, get_prop(env, obj, "scopeRef"));
    }
    if (has_prop(env, obj, "timeUnixNano")) {
        log.time_unix_nano = to_u64(env, get_prop(env, obj, "timeUnixNano"));
    }
    if (has_prop(env, obj, "observedTimeUnixNano")) {
        log.observed_time_unix_nano = to_u64(env, get_prop(env, obj, "observedTimeUnixNano"));
    }
    if (has_prop(env, obj, "eventNameRef")) {
        uint32_t r = to_u32(env, get_prop(env, obj, "eventNameRef"));
        if (r != 0) log.event_name_ref = r;
    } else if (has_prop(env, obj, "eventName") && writer) {
        std::string en = to_string(env, get_prop(env, obj, "eventName"));
        if (!en.empty()) log.event_name_ref = writer->intern_string(en);
    }
    if (has_prop(env, obj, "droppedAttributesCount")) {
        log.dropped_attributes_count = to_u32(env, get_prop(env, obj, "droppedAttributesCount"));
    }
    if (has_prop(env, obj, "spanContext")) {
        log.span_context = js_to_span_context(env, get_prop(env, obj, "spanContext"));
    }
    if (has_prop(env, obj, "severityText")) {
        log.severity_text = to_string(env, get_prop(env, obj, "severityText"));
    }
    if (has_prop(env, obj, "body")) {
        log.body = js_to_any_value(env, get_prop(env, obj, "body"), writer, 0);
    }
    if (has_prop(env, obj, "attributes")) {
        log.attributes = js_to_attrs(env, get_prop(env, obj, "attributes"), writer);
    }
    return log;
}

inline napi_value log_event_to_js(napi_env env, const LogEventData& log) {
    napi_value obj = nullptr;
    check_napi(env, napi_create_object(env, &obj), "obj");
    set_prop(env, obj, "severityNumber", make_u32(env, log.severity_number));
    set_prop(env, obj, "scopeRef", make_u32(env, log.scope_ref));
    set_prop(env, obj, "timeUnixNano", make_u64_bigint(env, log.time_unix_nano));
    if (log.observed_time_unix_nano.has_value()) {
        set_prop(env, obj, "observedTimeUnixNano",
                 make_u64_bigint(env, *log.observed_time_unix_nano));
    }
    if (log.event_name_ref.has_value()) {
        set_prop(env, obj, "eventNameRef", make_u32(env, *log.event_name_ref));
    }
    if (log.dropped_attributes_count.has_value()) {
        set_prop(env, obj, "droppedAttributesCount",
                 make_u32(env, *log.dropped_attributes_count));
    }
    if (log.span_context.has_value()) {
        set_prop(env, obj, "spanContext", span_context_to_js(env, *log.span_context));
    }
    if (log.severity_text.has_value()) {
        set_prop(env, obj, "severityText", make_string(env, *log.severity_text));
    }
    if (log.body.has_value()) {
        set_prop(env, obj, "body", any_value_to_js(env, *log.body));
    }
    set_prop(env, obj, "attributes", attrs_to_js(env, log.attributes));
    return obj;
}

inline SoaMetricRow js_to_soa_row(napi_env env, napi_value obj, MmapWriter* writer) {
    SoaMetricRow row;
    row.metric_ref = to_u32(env, get_prop(env, obj, "metricRef"));
    row.time_unix_nano = to_u64(env, get_prop(env, obj, "timeUnixNano"));
    row.is_double = has_prop(env, obj, "isDouble") && to_bool(env, get_prop(env, obj, "isDouble"));
    if (row.is_double) {
        row.double_value = to_f64(env, get_prop(env, obj, "value"));
    } else {
        row.int_value = to_i64(env, get_prop(env, obj, "value"));
    }
    if (has_prop(env, obj, "noRecordedValue")) {
        row.no_recorded_value = to_bool(env, get_prop(env, obj, "noRecordedValue"));
    }
    if (has_prop(env, obj, "attrSetRef")) {
        row.attr_set_ref = to_u32(env, get_prop(env, obj, "attrSetRef"));
    }
    if (has_prop(env, obj, "exemplar")) {
        row.exemplar = js_to_span_context(env, get_prop(env, obj, "exemplar"));
    }
    if (has_prop(env, obj, "attributes")) {
        row.attributes = js_to_attrs(env, get_prop(env, obj, "attributes"), writer);
    }
    return row;
}

inline napi_value soa_rows_to_js(napi_env env, const std::vector<SoaMetricRow>& rows) {
    napi_value arr = nullptr;
    check_napi(env, napi_create_array_with_length(env, rows.size(), &arr), "arr");
    for (size_t i = 0; i < rows.size(); ++i) {
        const auto& r = rows[i];
        napi_value o = nullptr;
        check_napi(env, napi_create_object(env, &o), "o");
        set_prop(env, o, "metricRef", make_u32(env, r.metric_ref));
        set_prop(env, o, "timeUnixNano", make_u64_bigint(env, r.time_unix_nano));
        set_prop(env, o, "isDouble", make_bool(env, r.is_double));
        set_prop(env, o, "value",
                 r.is_double ? make_f64(env, r.double_value) : make_i64_bigint(env, r.int_value));
        set_prop(env, o, "noRecordedValue", make_bool(env, r.no_recorded_value));
        set_prop(env, o, "attrSetRef", make_u32(env, r.attr_set_ref));
        if (r.exemplar.has_value()) {
            set_prop(env, o, "exemplar", span_context_to_js(env, *r.exemplar));
        }
        set_prop(env, o, "attributes", attrs_to_js(env, r.attributes));
        napi_set_element(env, arr, static_cast<uint32_t>(i), o);
    }
    return arr;
}

// ============================================================================
// Native MmapWriter Class Wrapping
// ============================================================================

void writer_finalizer(napi_env /*env*/, void* data, void* /*hint*/) {
    delete static_cast<MmapWriter*>(data);
}

inline MmapWriter* unwrap_writer(napi_env env, napi_value this_arg) {
    void* ptr = nullptr;
    check_napi(env, napi_unwrap(env, this_arg, &ptr), "Invalid MmapWriter instance");
    if (!ptr) throw ProtocolError("MmapWriter already destroyed");
    return static_cast<MmapWriter*>(ptr);
}

void apply_preset(WriterConfig& cfg, std::string_view preset) {
    if (preset == "light" || preset == "edge") {
        cfg.max_dict_bytes = 8ULL * 1024ULL * 1024ULL;
        cfg.initial_dict_capacity = 256ULL * 1024ULL;
        cfg.lanes[0] = {0, 0, 512ULL * 1024ULL, 8192, CodecId::COLUMNAR_SOA};
        cfg.lanes[1] = {0, 0, 1024ULL * 1024ULL, 4096, CodecId::COMPACT_BINARY};
        cfg.lanes[2] = {0, 0, 512ULL * 1024ULL, 4096, CodecId::COMPACT_BINARY};
    } else if (preset == "standard") {
        cfg.max_dict_bytes = 32ULL * 1024ULL * 1024ULL;
        cfg.initial_dict_capacity = 1024ULL * 1024ULL;
        cfg.lanes[0] = {4, 256ULL * 1024ULL, 1024ULL * 1024ULL, 8192, CodecId::COLUMNAR_SOA};
        cfg.lanes[1] = {4, 512ULL * 1024ULL, 2ULL * 1024ULL * 1024ULL, 4096, CodecId::COMPACT_BINARY};
        cfg.lanes[2] = {4, 256ULL * 1024ULL, 1024ULL * 1024ULL, 4096, CodecId::COMPACT_BINARY};
    } else if (preset == "high") {
        cfg.max_dict_bytes = 64ULL * 1024ULL * 1024ULL;
        cfg.initial_dict_capacity = 2ULL * 1024ULL * 1024ULL;
        cfg.lanes[0] = {8, 512ULL * 1024ULL, 4ULL * 1024ULL * 1024ULL, 8192, CodecId::COLUMNAR_SOA};
        cfg.lanes[1] = {8, 1024ULL * 1024ULL, 8ULL * 1024ULL * 1024ULL, 4096, CodecId::COMPACT_BINARY};
        cfg.lanes[2] = {8, 512ULL * 1024ULL, 4ULL * 1024ULL * 1024ULL, 4096, CodecId::COMPACT_BINARY};
    } else if (preset == "extreme") {
        cfg.max_dict_bytes = 128ULL * 1024ULL * 1024ULL;
        cfg.initial_dict_capacity = 4ULL * 1024ULL * 1024ULL;
        cfg.lanes[0] = {16, 1024ULL * 1024ULL, 16ULL * 1024ULL * 1024ULL, 8192, CodecId::COLUMNAR_SOA};
        cfg.lanes[1] = {16, 2ULL * 1024ULL * 1024ULL, 32ULL * 1024ULL * 1024ULL, 4096, CodecId::COMPACT_BINARY};
        cfg.lanes[2] = {16, 1024ULL * 1024ULL, 16ULL * 1024ULL * 1024ULL, 4096, CodecId::COMPACT_BINARY};
    } else if (preset == "minimal") {
        // Exact CONFORMANCE_VECTORS.md layout: S=0, 4 KiB per lane, maxFrameSize=512
        cfg.max_dict_bytes = DEFAULT_MAX_DICT_BYTES;
        cfg.initial_dict_capacity = 4096;
        cfg.lanes[0] = {0, 0, 4096, 512, CodecId::COLUMNAR_SOA};
        cfg.lanes[1] = {0, 0, 4096, 512, CodecId::COMPACT_BINARY};
        cfg.lanes[2] = {0, 0, 4096, 512, CodecId::COMPACT_BINARY};
    } else {
        throw ProtocolError("Unknown sizing preset: " + std::string(preset));
    }
}

OverflowConfig parse_js_overflow_config(napi_env env, napi_value val) {
    napi_valuetype t = napi_undefined;
    check_napi(env, napi_typeof(env, val, &t), "overflow typeof");
    if (t == napi_string) {
        std::string s = to_string(env, val);
        OverflowProfile prof = OverflowProfile::Production;
        if (OverflowConfig::parse_profile(s.c_str(), prof)) {
            return OverflowConfig::from_profile(prof);
        }
        std::string low = s;
        std::transform(low.begin(), low.end(), low.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        if (low == "drop_all" || low == "drop-all" || low == "all_drop" || low == "all-drop") {
            return OverflowConfig::drop_all();
        }
        throw ProtocolError("Unknown overflow profile: " + s);
    }
    if (t != napi_object) {
        throw ProtocolError("overflow option must be a profile string or object");
    }

    OverflowConfig cfg = OverflowConfig::production();
    if (has_prop(env, val, "profile")) {
        std::string ps = to_string(env, get_prop(env, val, "profile"));
        OverflowProfile prof = OverflowProfile::Production;
        if (OverflowConfig::parse_profile(ps.c_str(), prof)) {
            cfg = OverflowConfig::from_profile(prof);
        } else {
            std::string low = ps;
            std::transform(low.begin(), low.end(), low.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
            if (low == "drop_all" || low == "drop-all" || low == "all_drop" || low == "all-drop") {
                cfg = OverflowConfig::drop_all();
            } else {
                throw ProtocolError("Unknown overflow.profile: " + ps);
            }
        }
    }
    auto parse_mode_str = [](const std::string& s, const char* field) -> OverflowMode {
        OverflowMode m = OverflowMode::Drop;
        if (!OverflowConfig::parse_policy(s.c_str(), m)) {
            throw ProtocolError(std::string("Unknown overflow.") + field + ": " + s);
        }
        return m;
    };
    if (has_prop(env, val, "policy")) {
        OverflowMode m = parse_mode_str(to_string(env, get_prop(env, val, "policy")), "policy");
        cfg.lane_modes = {m, m, m};
    }
    if (has_prop(env, val, "metrics")) {
        cfg.lane_modes[0] =
            parse_mode_str(to_string(env, get_prop(env, val, "metrics")), "metrics");
    }
    if (has_prop(env, val, "traces")) {
        cfg.lane_modes[1] =
            parse_mode_str(to_string(env, get_prop(env, val, "traces")), "traces");
    }
    if (has_prop(env, val, "logs")) {
        cfg.lane_modes[2] = parse_mode_str(to_string(env, get_prop(env, val, "logs")), "logs");
    }
    if (has_prop(env, val, "timeoutMs")) {
        uint64_t ms = to_u64(env, get_prop(env, val, "timeoutMs"));
        if (ms < 1) ms = 1;
        if (ms > 60000) ms = 60000;
        cfg.timeout_ms = ms;
    }
    if (has_prop(env, val, "deadCollectorMs")) {
        uint64_t ms = to_u64(env, get_prop(env, val, "deadCollectorMs"));
        if (ms == 0) {
            cfg.dead_collector_ms = 0;
        } else {
            if (ms < 100) ms = 100;
            if (ms > 300000) ms = 300000;
            cfg.dead_collector_ms = ms;
        }
    }
    return cfg;
}

napi_value js_writer_ctor(napi_env env, napi_callback_info info) {
    try {
        napi_value new_target = nullptr;
        check_napi(env, napi_get_new_target(env, info, &new_target), "napi_get_new_target failed");
        if (!new_target) {
            napi_throw_type_error(env, nullptr,
                                  "Class constructor MmapWriter cannot be invoked without 'new'");
            return nullptr;
        }
        size_t argc = 1;
        napi_value argv[1] = {nullptr};
        napi_value this_arg = nullptr;
        check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
        if (argc < 1 || is_null_or_undef(env, argv[0])) {
            throw ProtocolError("MmapWriter requires options object");
        }
        napi_value opts = argv[0];
        WriterConfig cfg;
        cfg.path = to_string(env, get_prop(env, opts, "path"));
        if (has_prop(env, opts, "preset")) {
            apply_preset(cfg, to_string(env, get_prop(env, opts, "preset")));
        }
        if (has_prop(env, opts, "attach")) {
            cfg.attach = to_bool(env, get_prop(env, opts, "attach"));
        }
        if (has_prop(env, opts, "useColumnarMetrics")) {
            cfg.use_columnar_metrics = to_bool(env, get_prop(env, opts, "useColumnarMetrics"));
        }
        if (has_prop(env, opts, "featureFlags")) {
            cfg.feature_flags = to_u32(env, get_prop(env, opts, "featureFlags"));
        }
        if (has_prop(env, opts, "startTimeUnixNano")) {
            cfg.start_time_unix_nano = to_u64(env, get_prop(env, opts, "startTimeUnixNano"));
        }
        if (has_prop(env, opts, "fileGeneration")) {
            cfg.file_generation = to_u64(env, get_prop(env, opts, "fileGeneration"));
        }
        if (has_prop(env, opts, "producerPid")) {
            cfg.producer_pid = to_u32(env, get_prop(env, opts, "producerPid"));
        }
        if (has_prop(env, opts, "initialDictCapacity")) {
            cfg.initial_dict_capacity = to_u64(env, get_prop(env, opts, "initialDictCapacity"));
        }
        if (has_prop(env, opts, "maxDictBytes")) {
            cfg.max_dict_bytes = to_u64(env, get_prop(env, opts, "maxDictBytes"));
        }
        if (has_prop(env, opts, "maxAttrSetCache")) {
            cfg.max_attr_set_cache = to_u32(env, get_prop(env, opts, "maxAttrSetCache"));
        }
        if (has_prop(env, opts, "maxStringCache")) {
            cfg.max_string_cache = to_u32(env, get_prop(env, opts, "maxStringCache"));
        }
        if (has_prop(env, opts, "dictLockTimeoutMs")) {
            cfg.dict_lock_timeout_ms = to_u32(env, get_prop(env, opts, "dictLockTimeoutMs"));
        }
        if (has_prop(env, opts, "overflow")) {
            cfg.overflow = parse_js_overflow_config(env, get_prop(env, opts, "overflow"));
        }
        if (has_prop(env, opts, "lanes")) {
            napi_value larr = get_prop(env, opts, "lanes");
            uint32_t n = 0;
            check_napi(env, napi_get_array_length(env, larr, &n), "lanes array");
            if (n != NUM_LANES) throw ProtocolError("lanes must have exactly 3 entries");
            for (uint32_t i = 0; i < NUM_LANES; ++i) {
                napi_value lo = nullptr;
                check_napi(env, napi_get_element(env, larr, i, &lo), "lanes get_element failed");
                if (has_prop(env, lo, "numSpscShards")) {
                    cfg.lanes[i].num_spsc_shards = to_u32(env, get_prop(env, lo, "numSpscShards"));
                }
                if (has_prop(env, lo, "spscShardCapacity")) {
                    cfg.lanes[i].spsc_shard_capacity =
                        to_u64(env, get_prop(env, lo, "spscShardCapacity"));
                }
                if (has_prop(env, lo, "mpscCapacity")) {
                    cfg.lanes[i].mpsc_capacity = to_u64(env, get_prop(env, lo, "mpscCapacity"));
                }
                if (has_prop(env, lo, "maxFrameSize")) {
                    cfg.lanes[i].max_frame_size = to_u32(env, get_prop(env, lo, "maxFrameSize"));
                }
                if (has_prop(env, lo, "defaultCodec")) {
                    cfg.lanes[i].default_codec = to_u32(env, get_prop(env, lo, "defaultCodec"));
                }
            }
        }

        auto* writer = new MmapWriter(cfg);
        napi_status st = napi_wrap(env, this_arg, writer, writer_finalizer, nullptr, nullptr);
        if (st != napi_ok) {
            delete writer;
            throw ProtocolError("napi_wrap failed");
        }
        return this_arg;
    } catch (const std::exception& e) {
        bool pending = false;
        napi_is_exception_pending(env, &pending);
        if (!pending) napi_throw_error(env, nullptr, e.what());
        return nullptr;
    } catch (...) {
        bool pending = false;
        napi_is_exception_pending(env, &pending);
        if (!pending) napi_throw_error(env, nullptr, "Unknown native C++ exception");
        return nullptr;
    }
}

#define NAPI_TRY_BEGIN try {
#define NAPI_TRY_END(env)                                                                          \
    } catch (const std::exception& e) {                                                            \
        bool pending = false;                                                                      \
        napi_is_exception_pending(env, &pending);                                                  \
        if (!pending) napi_throw_error(env, nullptr, e.what());                                    \
        return nullptr;                                                                            \
    } catch (...) {                                                                                \
        bool pending = false;                                                                      \
        napi_is_exception_pending(env, &pending);                                                  \
        if (!pending) napi_throw_error(env, nullptr, "Unknown native C++ exception");              \
        return nullptr;                                                                            \
    }

napi_value js_intern_string(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 1 || is_null_or_undef(env, argv[0])) return make_u32(env, 0);
    return make_u32(env, intern_js_string(w, env, argv[0]));
    NAPI_TRY_END(env)
}

napi_value js_intern_resource(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    ResourceEntry r;
    if (argc >= 1 && !is_null_or_undef(env, argv[0])) {
        napi_value o = argv[0];
        if (has_prop(env, o, "schemaUrlRef")) {
            r.schema_url_ref = to_u32(env, get_prop(env, o, "schemaUrlRef"));
        } else if (has_prop(env, o, "schemaUrl")) {
            r.schema_url_ref = w->intern_string(to_string(env, get_prop(env, o, "schemaUrl")));
        }
        if (has_prop(env, o, "droppedAttributesCount")) {
            r.dropped_attributes_count = to_u32(env, get_prop(env, o, "droppedAttributesCount"));
        }
        if (has_prop(env, o, "attributes")) {
            r.attributes = js_to_attrs(env, get_prop(env, o, "attributes"), w);
        }
    }
    return make_u32(env, w->intern_resource(r));
    NAPI_TRY_END(env)
}

napi_value js_intern_scope(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    ScopeEntry s;
    if (argc >= 1 && !is_null_or_undef(env, argv[0])) {
        napi_value o = argv[0];
        if (has_prop(env, o, "resourceRef")) s.resource_ref = to_u32(env, get_prop(env, o, "resourceRef"));
        if (has_prop(env, o, "nameRef")) {
            s.name_ref = to_u32(env, get_prop(env, o, "nameRef"));
        } else if (has_prop(env, o, "name")) {
            s.name_ref = w->intern_string(to_string(env, get_prop(env, o, "name")));
        }
        if (has_prop(env, o, "versionRef")) {
            s.version_ref = to_u32(env, get_prop(env, o, "versionRef"));
        } else if (has_prop(env, o, "version")) {
            s.version_ref = w->intern_string(to_string(env, get_prop(env, o, "version")));
        }
        if (has_prop(env, o, "schemaUrlRef")) {
            s.schema_url_ref = to_u32(env, get_prop(env, o, "schemaUrlRef"));
        } else if (has_prop(env, o, "schemaUrl")) {
            s.schema_url_ref = w->intern_string(to_string(env, get_prop(env, o, "schemaUrl")));
        }
        if (has_prop(env, o, "droppedAttributesCount")) {
            s.dropped_attributes_count = to_u32(env, get_prop(env, o, "droppedAttributesCount"));
        }
        if (has_prop(env, o, "attributes")) {
            s.attributes = js_to_attrs(env, get_prop(env, o, "attributes"), w);
        }
    }
    return make_u32(env, w->intern_scope(s));
    NAPI_TRY_END(env)
}

napi_value js_intern_metric_ref(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("internMetricRef requires options");
    }
    auto m = js_to_metric_ref(env, argv[0], w);
    return make_u32(env, w->intern_metric_ref(m));
    NAPI_TRY_END(env)
}

napi_value js_intern_attribute_set(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 1 || is_null_or_undef(env, argv[0])) return make_u32(env, 0);
    AttributeSetEntry aset;
    aset.attributes = js_to_attrs(env, argv[0], w);
    return make_u32(env, w->intern_attribute_set(aset));
    NAPI_TRY_END(env)
}

napi_value js_write_measurement(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("writeMeasurement requires measurement object");
    }
    napi_value obj = argv[0];

    napi_value v = nullptr;
    napi_valuetype vt = napi_undefined;
    uint32_t metric_ref = to_u32_fast(env, get_prop(env, obj, "metricRef"));
    uint64_t time_ns = to_u64(env, get_prop(env, obj, "timeUnixNano"));
    bool is_double = get_prop_val(env, obj, "isDouble", v, vt) && to_bool(env, v);
    bool no_rec = get_prop_val(env, obj, "noRecordedValue", v, vt) && to_bool(env, v);

    uint32_t attr_set_ref = 0;
    if (get_prop_val(env, obj, "attrSetRef", v, vt)) {
        attr_set_ref = to_u32_typed(env, v, vt);
    }
    napi_value sc_val = nullptr;
    napi_valuetype sc_t = napi_undefined;
    bool has_sc = get_prop_val(env, obj, "spanContext", sc_val, sc_t);
    napi_value attrs_val = nullptr;
    napi_valuetype attrs_t = napi_undefined;
    bool has_attrs = get_prop_val(env, obj, "attributes", attrs_val, attrs_t);

    uint8_t flags = 0;
    if (is_double) flags |= MeasFlags::VAL_IS_DOUBLE;
    if (has_sc) flags |= MeasFlags::HAS_SPAN_CTX;
    if (attr_set_ref != 0) flags |= MeasFlags::HAS_ATTR_SET_REF;
    if (no_rec) flags |= MeasFlags::NO_RECORDED_VALUE;

    ScratchGuard scratch;
    auto& bw = scratch.get();
    bw.write_u8(flags);
    bw.write_u8(0); // attr_count patched below
    bw.write_u16(0); // reserved
    bw.write_u32(metric_ref);
    bw.write_u64(time_ns);
    napi_value val_prop = get_prop(env, obj, "value");
    if (is_double) {
        bw.write_f64(to_f64(env, val_prop));
    } else {
        bw.write_i64(to_i64(env, val_prop));
    }
    if (attr_set_ref != 0) {
        bw.write_u32(attr_set_ref);
    }
    if (has_sc) {
        // Copy fixed-size traceId/spanId to stack BEFORE further napi_get_* calls (N-03)
        auto tid = to_fixed_bytes<16>(env, get_prop(env, sc_val, "traceId"));
        auto sid = to_fixed_bytes<8>(env, get_prop(env, sc_val, "spanId"));
        uint32_t sc_flags = 0;
        if (get_prop_val(env, sc_val, "flags", v, vt)) {
            sc_flags = to_u32_typed(env, v, vt);
        }
        bw.write_bytes(tid.data(), 16);
        bw.write_bytes(sid.data(), 8);
        bw.write_u32(sc_flags);
    }
    if (has_attrs) {
        uint16_t cnt = encode_js_attrs_direct(bw, env, attrs_val, w);
        if (cnt > 255) throw ProtocolError("Codec 0x01 Measurement attr_count exceeds 255");
        bw.buf[1] = static_cast<uint8_t>(cnt);
    }
    return make_u32(env, static_cast<uint32_t>(w->write_raw_payload(
                             0, CodecId::COMPACT_BINARY, SignalKind::METRICS, bw.buf.data(),
                             bw.buf.size())));
    NAPI_TRY_END(env)
}

napi_value js_record_metric_batched(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("recordMetricBatched requires row object");
    }
    auto row = js_to_soa_row(env, argv[0], w);
    return make_u32(env, static_cast<uint32_t>(w->record_metric_batched(std::move(row))));
    NAPI_TRY_END(env)
}

// Fast positional metric write:
// recordMetricFast(metricRef, value, isDouble, timeNs?, attrSetRef?, exemplarIdBuf24?, exemplarFlags?)
napi_value js_record_metric_fast(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 7;
    napi_value argv[7] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 2) {
        throw ProtocolError("recordMetricFast requires at least metricRef and value");
    }

    uint32_t metric_ref = to_u32_fast(env, argv[0]);
    bool is_double = true;
    if (argc >= 3 && !is_null_or_undef(env, argv[2])) {
        check_napi(env, napi_get_value_bool(env, argv[2], &is_double), "Expected boolean");
    }
    int64_t int_val = 0;
    double dbl_val = 0.0;
    if (is_double) {
        check_napi(env, napi_get_value_double(env, argv[1], &dbl_val), "Expected number");
    } else {
        int_val = to_i64(env, argv[1]);
    }
    uint64_t ts_ns = 0;
    if (argc >= 4) {
        napi_valuetype t = napi_undefined;
        check_napi(env, napi_typeof(env, argv[3], &t), "typeof failed");
        if (t == napi_undefined || t == napi_null) {
            ts_ns = now_unix_nano();
        } else {
            ts_ns = to_u64_typed(env, argv[3], t);
        }
    } else {
        ts_ns = now_unix_nano();
    }
    uint32_t attr_set_ref = 0;
    if (argc >= 5 && !is_null_or_undef(env, argv[4])) {
        attr_set_ref = to_u32_fast(env, argv[4]);
    }
    std::array<uint8_t, 24> exemplar_buf{};
    bool has_exemplar = false;
    uint32_t exemplar_flags = 0;
    if (argc >= 6 && !is_null_or_undef(env, argv[5])) {
        exemplar_buf = to_fixed_bytes<24>(env, argv[5]);
        has_exemplar = true;
        if (argc >= 7 && !is_null_or_undef(env, argv[6])) {
            exemplar_flags = to_u32_fast(env, argv[6]);
        }
    }
    return make_u32(env, static_cast<uint32_t>(w->record_metric_fast(
                             metric_ref, is_double, int_val, dbl_val, ts_ns, attr_set_ref,
                             has_exemplar ? exemplar_buf.data() : nullptr, exemplar_flags)));
    NAPI_TRY_END(env)
}

napi_value js_flush_metrics(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, nullptr, nullptr, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    return make_u32(env, static_cast<uint32_t>(w->flush_metrics()));
    NAPI_TRY_END(env)
}

// ============================================================================
// Positional Zero-Object Fast Paths for Spans & Logs
// ============================================================================

inline uint16_t append_pre_encoded_attrs(ByteWriter& bw, napi_env env, napi_value buf_val,
                                         napi_value len_val) {
    uint32_t pre_len = to_u32_fast(env, len_val);
    if (pre_len < 2) return 0;
    const uint8_t* ptr = nullptr;
    size_t buf_len = 0;
    get_bytes_view(env, buf_val, ptr, buf_len);
    if (pre_len > buf_len) {
        throw ProtocolError("preAttrsLen exceeds buffer length");
    }
    uint16_t cnt = get_u16_le(ptr);
    // Validate wire integrity of pre-encoded TlvAttr bytes before splicing into frame (N-08)
    ByteReader vr(ptr + 2, static_cast<size_t>(pre_len) - 2);
    if (static_cast<size_t>(cnt) * 5 > vr.remaining()) {
        throw ProtocolError("preAttrsBuf truncated for declared attribute count");
    }
    for (uint16_t i = 0; i < cnt; ++i) {
        validate_tlv_attr_wire(vr, 0);
    }
    if (vr.remaining() != 0) {
        throw ProtocolError("Trailing bytes in preAttrsBuf");
    }
    if (pre_len > 2) {
        bw.write_bytes(ptr + 2, static_cast<size_t>(pre_len) - 2);
    }
    return cnt;
}

// startSpanFast(outIdBuf24, scopeRef, name, spanKind, parentIdBuf24?, flags?, traceState?,
//               startTimeNs?, preAttrsBuf?, preAttrsLen?, rawAttrsObj?) -> WriteStatusCode
napi_value js_start_span_fast(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 11;
    napi_value argv[11] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 4) {
        throw ProtocolError("startSpanFast requires outIdBuf24, scopeRef, name, spanKind");
    }

    uint8_t* id24 = get_fixed_bytes_mut_ptr(env, argv[0], 24);
    uint32_t scope_ref = to_u32_fast(env, argv[1]);
    uint32_t span_kind_u32 = to_u32_fast(env, argv[3]);
    if (span_kind_u32 > 5) {
        throw ProtocolError("Invalid span_kind");
    }
    uint8_t span_kind = static_cast<uint8_t>(span_kind_u32);
    uint32_t flags = (argc >= 6 && !is_null_or_undef(env, argv[5])) ? to_u32_fast(env, argv[5]) : 0;

    // Copy parentIdBuf24 into stack array BEFORE overwriting id24 (prevents aliasing UB & UAF)
    std::array<uint8_t, 24> parent_copy{};
    bool has_parent = false;
    uint8_t presence_mask = 0;
    if (argc >= 5 && !is_null_or_undef(env, argv[4])) {
        parent_copy = to_fixed_bytes<24>(env, argv[4]);
        has_parent = true;
        presence_mask |= StartSpanMask::HAS_PARENT_SPAN_ID;
    }

    std::array<uint8_t, 24> out_id_copy{};
    if (has_parent) {
        std::memcpy(out_id_copy.data(), parent_copy.data(), 16);
    } else {
        auto tid = thread_prng().next_trace_id();
        std::memcpy(out_id_copy.data(), tid.data(), 16);
    }
    {
        auto sid = thread_prng().next_span_id();
        std::memcpy(out_id_copy.data() + 16, sid.data(), 8);
    }
    // Re-fetch id24? No JS callbacks ran since argv[0] extraction; safe to copy out_id_copy into id24
    std::memmove(id24, out_id_copy.data(), 24);

    bool has_trace_state = (argc >= 7 && !is_null_or_undef(env, argv[6]));
    if (has_trace_state) presence_mask |= StartSpanMask::HAS_TRACE_STATE;

    uint64_t ts_ns = 0;
    if (argc >= 8) {
        napi_valuetype t = napi_undefined;
        check_napi(env, napi_typeof(env, argv[7], &t), "typeof failed");
        ts_ns = (t == napi_undefined || t == napi_null) ? now_unix_nano() : to_u64_typed(env, argv[7], t);
    } else {
        ts_ns = now_unix_nano();
    }

    ScratchGuard scratch;
    auto& bw = scratch.get();
    // 40B common SpanEvent header
    bw.write_u8(SpanEventKind::START_SPAN);
    bw.write_u8(presence_mask);
    bw.write_u16(0); // item_count patched below
    bw.write_u32(scope_ref);
    bw.write_bytes(out_id_copy.data(), 24); // traceId(16) + spanId(8) from stack copy
    bw.write_u64(ts_ns);

    // StartSpan fields
    bw.write_u8(span_kind);
    bw.write_zeros(3);
    bw.write_u32(flags);
    if (has_parent) {
        bw.write_bytes(parent_copy.data() + 16, 8);
    }
    write_js_lp_str(bw, env, argv[2]);
    if (has_trace_state) {
        write_js_lp_str(bw, env, argv[6]);
    }
    if (argc >= 10 && !is_null_or_undef(env, argv[8])) {
        uint16_t cnt = append_pre_encoded_attrs(bw, env, argv[8], argv[9]);
        put_u16_le(bw.buf.data() + 2, cnt);
    } else if (argc >= 11 && !is_null_or_undef(env, argv[10])) {
        uint16_t cnt = encode_js_attrs_direct(bw, env, argv[10], w);
        put_u16_le(bw.buf.data() + 2, cnt);
    }

    return make_u32(env, static_cast<uint32_t>(w->write_raw_payload(
                             1, CodecId::COMPACT_BINARY, SignalKind::TRACES, bw.buf.data(),
                             bw.buf.size())));
    NAPI_TRY_END(env)
}

// setAttributeFast(scopeRef, idBuf24, keyRefOrKeyStr, value) -> WriteStatusCode
napi_value js_set_attribute_fast(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 4;
    napi_value argv[4] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 4) {
        throw ProtocolError("setAttributeFast requires scopeRef, idBuf24, key, value");
    }

    if (is_null_or_undef(env, argv[3])) {
        return make_u32(env, static_cast<uint32_t>(WriteStatus::Ok));
    }

    uint32_t scope_ref = to_u32_fast(env, argv[0]);
    auto id24 = to_fixed_bytes<24>(env, argv[1]);
    uint32_t key_ref = 0;
    napi_valuetype kt = napi_undefined;
    check_napi(env, napi_typeof(env, argv[2], &kt), "typeof failed");
    if (kt == napi_number || kt == napi_bigint) {
        key_ref = to_u32_typed(env, argv[2], kt);
    } else {
        key_ref = intern_js_string(w, env, argv[2]);
    }
    if (key_ref == 0) {
        return make_u32(env, static_cast<uint32_t>(WriteStatus::Ok));
    }

    ScratchGuard scratch;
    auto& bw = scratch.get();
    bw.write_u8(SpanEventKind::UPDATE_ATTRIBUTES);
    bw.write_u8(0); // presence_mask
    bw.write_u16(1); // item_count = 1
    bw.write_u32(scope_ref);
    bw.write_bytes(id24.data(), 24);
    bw.write_u64(0); // timestamp_ns = 0
    encode_js_tlv_attr_direct(bw, env, key_ref, false, argv[3], w);

    return make_u32(env, static_cast<uint32_t>(w->write_raw_payload(
                             1, CodecId::COMPACT_BINARY, SignalKind::TRACES, bw.buf.data(),
                             bw.buf.size())));
    NAPI_TRY_END(env)
}

// updateAttributesFast(scopeRef, idBuf24, preAttrsBuf?, preAttrsLen?, rawAttrsObj?) -> WriteStatusCode
napi_value js_update_attributes_fast(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 5;
    napi_value argv[5] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 2) {
        throw ProtocolError("updateAttributesFast requires scopeRef and idBuf24");
    }

    uint32_t scope_ref = to_u32_fast(env, argv[0]);
    auto id24 = to_fixed_bytes<24>(env, argv[1]);

    ScratchGuard scratch;
    auto& bw = scratch.get();
    bw.write_u8(SpanEventKind::UPDATE_ATTRIBUTES);
    bw.write_u8(0);
    bw.write_u16(0); // patched below
    bw.write_u32(scope_ref);
    bw.write_bytes(id24.data(), 24);
    bw.write_u64(0);
    uint16_t cnt = 0;
    if (argc >= 4 && !is_null_or_undef(env, argv[2])) {
        cnt = append_pre_encoded_attrs(bw, env, argv[2], argv[3]);
    } else if (argc >= 5 && !is_null_or_undef(env, argv[4])) {
        cnt = encode_js_attrs_direct(bw, env, argv[4], w);
    }
    if (cnt == 0) {
        return make_u32(env, static_cast<uint32_t>(WriteStatus::Ok));
    }
    put_u16_le(bw.buf.data() + 2, cnt);

    return make_u32(env, static_cast<uint32_t>(w->write_raw_payload(
                             1, CodecId::COMPACT_BINARY, SignalKind::TRACES, bw.buf.data(),
                             bw.buf.size())));
    NAPI_TRY_END(env)
}

// addEventFast(scopeRef, idBuf24, name, timestampNs?, preAttrsBuf?, preAttrsLen?, rawAttrsObj?)
napi_value js_add_event_fast(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 7;
    napi_value argv[7] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 3) {
        throw ProtocolError("addEventFast requires scopeRef, idBuf24, name");
    }

    uint32_t scope_ref = to_u32_fast(env, argv[0]);
    auto id24 = to_fixed_bytes<24>(env, argv[1]);
    uint64_t ts_ns = 0;
    if (argc >= 4) {
        napi_valuetype t = napi_undefined;
        check_napi(env, napi_typeof(env, argv[3], &t), "typeof failed");
        ts_ns = (t == napi_undefined || t == napi_null) ? now_unix_nano() : to_u64_typed(env, argv[3], t);
    } else {
        ts_ns = now_unix_nano();
    }

    ScratchGuard scratch;
    auto& bw = scratch.get();
    bw.write_u8(SpanEventKind::ADD_EVENT);
    bw.write_u8(0);
    bw.write_u16(0); // patched below
    bw.write_u32(scope_ref);
    bw.write_bytes(id24.data(), 24);
    bw.write_u64(ts_ns);
    write_js_lp_str(bw, env, argv[2]);
    if (argc >= 6 && !is_null_or_undef(env, argv[4])) {
        uint16_t cnt = append_pre_encoded_attrs(bw, env, argv[4], argv[5]);
        put_u16_le(bw.buf.data() + 2, cnt);
    } else if (argc >= 7 && !is_null_or_undef(env, argv[6])) {
        uint16_t cnt = encode_js_attrs_direct(bw, env, argv[6], w);
        put_u16_le(bw.buf.data() + 2, cnt);
    }

    return make_u32(env, static_cast<uint32_t>(w->write_raw_payload(
                             1, CodecId::COMPACT_BINARY, SignalKind::TRACES, bw.buf.data(),
                             bw.buf.size())));
    NAPI_TRY_END(env)
}

// updateNameFast(scopeRef, idBuf24, name) -> WriteStatusCode
napi_value js_update_name_fast(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 3;
    napi_value argv[3] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 3) {
        throw ProtocolError("updateNameFast requires scopeRef, idBuf24, name");
    }

    uint32_t scope_ref = to_u32_fast(env, argv[0]);
    auto id24 = to_fixed_bytes<24>(env, argv[1]);

    ScratchGuard scratch;
    auto& bw = scratch.get();
    bw.write_u8(SpanEventKind::CHANGE_SPAN_NAME);
    bw.write_u8(0);
    bw.write_u16(0);
    bw.write_u32(scope_ref);
    bw.write_bytes(id24.data(), 24);
    bw.write_u64(0);
    write_js_lp_str(bw, env, argv[2]);

    return make_u32(env, static_cast<uint32_t>(w->write_raw_payload(
                             1, CodecId::COMPACT_BINARY, SignalKind::TRACES, bw.buf.data(),
                             bw.buf.size())));
    NAPI_TRY_END(env)
}

// setStatusFast(scopeRef, idBuf24, statusCode, statusMsgOrUndef) -> WriteStatusCode
napi_value js_set_status_fast(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 4;
    napi_value argv[4] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 3) {
        throw ProtocolError("setStatusFast requires scopeRef, idBuf24, statusCode");
    }

    uint32_t scope_ref = to_u32_fast(env, argv[0]);
    auto id24 = to_fixed_bytes<24>(env, argv[1]);
    uint32_t sc_u32 = to_u32_fast(env, argv[2]);
    if (sc_u32 > 2) {
        throw ProtocolError("Invalid status_code");
    }
    uint8_t status_code = static_cast<uint8_t>(sc_u32);
    bool has_msg = (argc >= 4 && !is_null_or_undef(env, argv[3]));

    if (!has_msg) {
        uint8_t stack_payload[44];
        stack_payload[0] = SpanEventKind::SET_STATUS;
        stack_payload[1] = 0;
        put_u16_le(stack_payload + 2, 0);
        put_u32_le(stack_payload + 4, scope_ref);
        std::memcpy(stack_payload + 8, id24.data(), 24);
        put_u64_le(stack_payload + 32, 0);
        stack_payload[40] = status_code;
        stack_payload[41] = 0;
        stack_payload[42] = 0;
        stack_payload[43] = 0;
        return make_u32(env, static_cast<uint32_t>(w->write_raw_payload(
                                 1, CodecId::COMPACT_BINARY, SignalKind::TRACES, stack_payload,
                                 sizeof(stack_payload))));
    }

    ScratchGuard scratch;
    auto& bw = scratch.get();
    bw.write_u8(SpanEventKind::SET_STATUS);
    bw.write_u8(0x01);
    bw.write_u16(0);
    bw.write_u32(scope_ref);
    bw.write_bytes(id24.data(), 24);
    bw.write_u64(0);
    bw.write_u8(status_code);
    bw.write_zeros(3);
    write_js_lp_str(bw, env, argv[3]);

    return make_u32(env, static_cast<uint32_t>(w->write_raw_payload(
                             1, CodecId::COMPACT_BINARY, SignalKind::TRACES, bw.buf.data(),
                             bw.buf.size())));
    NAPI_TRY_END(env)
}

// endSpanFast(scopeRef, idBuf24, statusCode, statusMsgOrUndef?, endTimeNsOrUndef?) -> WriteStatusCode
napi_value js_end_span_fast(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 5;
    napi_value argv[5] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 3) {
        throw ProtocolError("endSpanFast requires scopeRef, idBuf24, statusCode");
    }

    uint32_t scope_ref = to_u32_fast(env, argv[0]);
    auto id24 = to_fixed_bytes<24>(env, argv[1]);
    uint32_t sc_u32 = to_u32_fast(env, argv[2]);
    if (sc_u32 > 2) {
        throw ProtocolError("Invalid status_code");
    }
    uint8_t status_code = static_cast<uint8_t>(sc_u32);
    bool has_msg = (argc >= 4 && !is_null_or_undef(env, argv[3]));
    uint64_t ts_ns = 0;
    if (argc >= 5) {
        napi_valuetype t = napi_undefined;
        check_napi(env, napi_typeof(env, argv[4], &t), "typeof failed");
        ts_ns = (t == napi_undefined || t == napi_null) ? now_unix_nano() : to_u64_typed(env, argv[4], t);
    } else {
        ts_ns = now_unix_nano();
    }

    if (!has_msg) {
        uint8_t stack_payload[44];
        stack_payload[0] = SpanEventKind::END_SPAN;
        stack_payload[1] = 0;
        put_u16_le(stack_payload + 2, 0);
        put_u32_le(stack_payload + 4, scope_ref);
        std::memcpy(stack_payload + 8, id24.data(), 24);
        put_u64_le(stack_payload + 32, ts_ns);
        stack_payload[40] = status_code;
        stack_payload[41] = 0;
        stack_payload[42] = 0;
        stack_payload[43] = 0;
        return make_u32(env, static_cast<uint32_t>(w->write_raw_payload(
                                 1, CodecId::COMPACT_BINARY, SignalKind::TRACES, stack_payload,
                                 sizeof(stack_payload))));
    }

    ScratchGuard scratch;
    auto& bw = scratch.get();
    bw.write_u8(SpanEventKind::END_SPAN);
    bw.write_u8(EndSpanMask::HAS_STATUS_MSG);
    bw.write_u16(0);
    bw.write_u32(scope_ref);
    bw.write_bytes(id24.data(), 24);
    bw.write_u64(ts_ns);
    bw.write_u8(status_code);
    bw.write_zeros(3);
    write_js_lp_str(bw, env, argv[3]);

    return make_u32(env, static_cast<uint32_t>(w->write_raw_payload(
                             1, CodecId::COMPACT_BINARY, SignalKind::TRACES, bw.buf.data(),
                             bw.buf.size())));
    NAPI_TRY_END(env)
}

// writeLogFast(scopeRef, severityNumber, severityText?, eventNameRefOrStr?, body?,
//              idBuf24?, traceFlags?, preAttrsBuf?, preAttrsLen?, rawAttrsObj?,
//              timeNs?, observedTimeNs?)
napi_value js_write_log_fast(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 12;
    napi_value argv[12] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 2) {
        throw ProtocolError("writeLogFast requires scopeRef and severityNumber");
    }

    uint32_t scope_ref = to_u32_fast(env, argv[0]);
    uint32_t sev_u32 = to_u32_fast(env, argv[1]);
    if (sev_u32 > 24) {
        throw ProtocolError("Invalid LogEvent severity_number");
    }
    uint8_t severity_number = static_cast<uint8_t>(sev_u32);

    bool has_sev_text = (argc >= 3 && !is_null_or_undef(env, argv[2]));
    uint32_t event_name_ref = 0;
    if (argc >= 4 && !is_null_or_undef(env, argv[3])) {
        napi_valuetype et = napi_undefined;
        check_napi(env, napi_typeof(env, argv[3], &et), "typeof failed");
        if (et == napi_number || et == napi_bigint) {
            event_name_ref = to_u32_typed(env, argv[3], et);
        } else {
            event_name_ref = intern_js_string(w, env, argv[3]);
        }
    }
    bool has_body = (argc >= 5 && !is_null_or_undef(env, argv[4]));

    std::array<uint8_t, 24> id24{};
    bool has_id24 = false;
    uint32_t trace_flags = 0;
    if (argc >= 6 && !is_null_or_undef(env, argv[5])) {
        id24 = to_fixed_bytes<24>(env, argv[5]);
        has_id24 = true;
        if (argc >= 7 && !is_null_or_undef(env, argv[6])) {
            trace_flags = to_u32_fast(env, argv[6]);
        }
    }

    uint64_t time_ns = 0;
    uint64_t obs_ns = 0;
    bool has_explicit_ts = false;
    bool has_explicit_obs = false;
    if (argc >= 11) {
        napi_valuetype t = napi_undefined;
        check_napi(env, napi_typeof(env, argv[10], &t), "typeof failed");
        if (t != napi_undefined && t != napi_null) {
            time_ns = to_u64_typed(env, argv[10], t);
            has_explicit_ts = true;
        }
    }
    if (argc >= 12) {
        napi_valuetype t = napi_undefined;
        check_napi(env, napi_typeof(env, argv[11], &t), "typeof failed");
        if (t != napi_undefined && t != napi_null) {
            obs_ns = to_u64_typed(env, argv[11], t);
            has_explicit_obs = true;
        }
    }
    if (!has_explicit_ts || !has_explicit_obs) {
        uint64_t now = now_unix_nano();
        if (!has_explicit_ts) time_ns = now;
        if (!has_explicit_obs) obs_ns = now;
    }

    uint8_t mask = LogPresenceMask::HAS_OBSERVED_TS;
    if (event_name_ref != 0) mask |= LogPresenceMask::HAS_EVENT_NAME;
    if (has_sev_text) mask |= LogPresenceMask::HAS_SEVERITY_TEXT;
    if (has_id24) mask |= LogPresenceMask::HAS_SPAN_CTX;
    if (has_body) mask |= LogPresenceMask::HAS_BODY;

    ScratchGuard scratch;
    auto& bw = scratch.get();
    bw.write_u8(mask);
    bw.write_u8(severity_number);
    bw.write_u16(0); // attr_count patched below
    bw.write_u32(scope_ref);
    bw.write_u64(time_ns);

    // Strict trailer order (Section 8.1.C)
    bw.write_u64(obs_ns);
    if (event_name_ref != 0) {
        bw.write_u32(event_name_ref);
    }
    if (has_id24) {
        bw.write_bytes(id24.data(), 24);
        bw.write_u32(trace_flags);
    }
    if (has_sev_text) {
        write_js_lp_str(bw, env, argv[2]);
    }
    if (has_body) {
        encode_js_any_value_direct(bw, env, argv[4], w, 0);
    }
    if (argc >= 9 && !is_null_or_undef(env, argv[7])) {
        uint16_t cnt = append_pre_encoded_attrs(bw, env, argv[7], argv[8]);
        put_u16_le(bw.buf.data() + 2, cnt);
    } else if (argc >= 10 && !is_null_or_undef(env, argv[9])) {
        uint16_t cnt = encode_js_attrs_direct(bw, env, argv[9], w);
        put_u16_le(bw.buf.data() + 2, cnt);
    }

    return make_u32(env, static_cast<uint32_t>(w->write_raw_payload(
                             2, CodecId::COMPACT_BINARY, SignalKind::LOGS, bw.buf.data(),
                             bw.buf.size())));
    NAPI_TRY_END(env)
}

napi_value js_write_span_event(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("writeSpanEvent requires event object");
    }
    napi_value obj = argv[0];

    uint32_t ek_u32 = to_u32_fast(env, get_prop(env, obj, "eventKind"));
    if (ek_u32 < SpanEventKind::START_SPAN || ek_u32 > SpanEventKind::ADD_EVENT) {
        throw ProtocolError("Invalid SpanEvent event_kind");
    }
    uint8_t event_kind = static_cast<uint8_t>(ek_u32);
    if (event_kind == SpanEventKind::ADD_LINK) {
        auto ev = js_to_span_event(env, obj, w);
        return make_u32(env, static_cast<uint32_t>(w->write_span_event(ev)));
    }

    napi_value v = nullptr;
    napi_valuetype vt = napi_undefined;
    uint32_t scope_ref = 0;
    if (get_prop_val(env, obj, "scopeRef", v, vt)) scope_ref = to_u32_typed(env, v, vt);
    // Copy traceId/spanId to stack BEFORE any further JS property reads (N-03)
    auto tid = to_fixed_bytes<16>(env, get_prop(env, obj, "traceId"));
    auto sid = to_fixed_bytes<8>(env, get_prop(env, obj, "spanId"));
    uint64_t ts_ns = 0;
    if (get_prop_val(env, obj, "timestampNs", v, vt)) ts_ns = to_u64_typed(env, v, vt);

    ScratchGuard scratch;
    auto& bw = scratch.get();
    bw.write_u8(event_kind);
    bw.write_u8(0);  // presence_mask patched below
    bw.write_u16(0); // item_count patched below
    bw.write_u32(scope_ref);
    bw.write_bytes(tid.data(), 16);
    bw.write_bytes(sid.data(), 8);
    bw.write_u64(ts_ns);

    uint8_t presence_mask = 0;
    switch (event_kind) {
    case SpanEventKind::START_SPAN: {
        uint8_t span_kind = 0;
        if (get_prop_val(env, obj, "spanKind", v, vt)) {
            uint32_t sk = to_u32_typed(env, v, vt);
            if (sk > 5) throw ProtocolError("Invalid span_kind");
            span_kind = static_cast<uint8_t>(sk);
        }
        uint32_t flags = 0;
        if (get_prop_val(env, obj, "flags", v, vt)) flags = to_u32_typed(env, v, vt);
        bw.write_u8(span_kind);
        bw.write_zeros(3);
        bw.write_u32(flags);

        if (get_prop_val(env, obj, "parentSpanId", v, vt)) {
            presence_mask |= StartSpanMask::HAS_PARENT_SPAN_ID;
            auto psid = to_fixed_bytes<8>(env, v);
            bw.write_bytes(psid.data(), 8);
        }
        if (get_prop_val(env, obj, "droppedAttributesCount", v, vt)) {
            presence_mask |= StartSpanMask::HAS_DROPPED_ATTRS;
            bw.write_u32(to_u32_typed(env, v, vt));
        }
        if (get_prop_val(env, obj, "name", v, vt)) {
            write_js_lp_str(bw, env, v);
        } else {
            bw.write_u16(0);
        }
        if (get_prop_val(env, obj, "traceState", v, vt)) {
            presence_mask |= StartSpanMask::HAS_TRACE_STATE;
            write_js_lp_str(bw, env, v);
        }
        if (get_prop_val(env, obj, "attributes", v, vt)) {
            uint16_t cnt = encode_js_attrs_direct(bw, env, v, w);
            put_u16_le(bw.buf.data() + 2, cnt);
        }
        break;
    }
    case SpanEventKind::END_SPAN: {
        uint8_t status_code = 0;
        if (get_prop_val(env, obj, "statusCode", v, vt)) {
            uint32_t sc = to_u32_typed(env, v, vt);
            if (sc > 2) throw ProtocolError("Invalid status_code");
            status_code = static_cast<uint8_t>(sc);
        }
        bw.write_u8(status_code);
        bw.write_zeros(3);
        if (get_prop_val(env, obj, "endDroppedCounts", v, vt)) {
            presence_mask |= EndSpanMask::HAS_DROPPED_COUNTS;
            napi_value dv = nullptr;
            napi_valuetype dvt = napi_undefined;
            uint32_t da = get_prop_val(env, v, "attributes", dv, dvt) ? to_u32_typed(env, dv, dvt) : 0;
            uint32_t de = get_prop_val(env, v, "events", dv, dvt) ? to_u32_typed(env, dv, dvt) : 0;
            uint32_t dl = get_prop_val(env, v, "links", dv, dvt) ? to_u32_typed(env, dv, dvt) : 0;
            bw.write_u32(da);
            bw.write_u32(de);
            bw.write_u32(dl);
        }
        if (get_prop_val(env, obj, "statusMessage", v, vt)) {
            presence_mask |= EndSpanMask::HAS_STATUS_MSG;
            write_js_lp_str(bw, env, v);
        }
        break;
    }
    case SpanEventKind::CHANGE_SPAN_NAME: {
        if (get_prop_val(env, obj, "name", v, vt)) {
            write_js_lp_str(bw, env, v);
        } else {
            bw.write_u16(0);
        }
        break;
    }
    case SpanEventKind::UPDATE_ATTRIBUTES: {
        if (get_prop_val(env, obj, "droppedAttributesCount", v, vt)) {
            presence_mask |= 0x01;
            bw.write_u32(to_u32_typed(env, v, vt));
        }
        if (get_prop_val(env, obj, "attributes", v, vt)) {
            uint16_t cnt = encode_js_attrs_direct(bw, env, v, w);
            put_u16_le(bw.buf.data() + 2, cnt);
        }
        break;
    }
    case SpanEventKind::SET_STATUS: {
        uint8_t status_code = 0;
        if (get_prop_val(env, obj, "statusCode", v, vt)) {
            uint32_t sc = to_u32_typed(env, v, vt);
            if (sc > 2) throw ProtocolError("Invalid status_code");
            status_code = static_cast<uint8_t>(sc);
        }
        bw.write_u8(status_code);
        bw.write_zeros(3);
        if (get_prop_val(env, obj, "statusMessage", v, vt)) {
            presence_mask |= 0x01;
            write_js_lp_str(bw, env, v);
        }
        break;
    }
    case SpanEventKind::ADD_EVENT: {
        if (get_prop_val(env, obj, "droppedAttributesCount", v, vt)) {
            presence_mask |= 0x01;
            bw.write_u32(to_u32_typed(env, v, vt));
        }
        if (get_prop_val(env, obj, "name", v, vt)) {
            write_js_lp_str(bw, env, v);
        } else {
            bw.write_u16(0);
        }
        if (get_prop_val(env, obj, "attributes", v, vt)) {
            uint16_t cnt = encode_js_attrs_direct(bw, env, v, w);
            put_u16_le(bw.buf.data() + 2, cnt);
        }
        break;
    }
    default:
        throw ProtocolError("Invalid SpanEvent event_kind");
    }
    bw.buf[1] = presence_mask;

    return make_u32(env, static_cast<uint32_t>(w->write_raw_payload(
                             1, CodecId::COMPACT_BINARY, SignalKind::TRACES, bw.buf.data(),
                             bw.buf.size())));
    NAPI_TRY_END(env)
}

napi_value js_write_log_event(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("writeLogEvent requires log object");
    }
    napi_value obj = argv[0];

    napi_value v = nullptr;
    napi_valuetype vt = napi_undefined;
    uint8_t severity_number = 0;
    if (get_prop_val(env, obj, "severityNumber", v, vt)) {
        uint32_t sev = to_u32_typed(env, v, vt);
        if (sev > 24) throw ProtocolError("Invalid LogEvent severity_number");
        severity_number = static_cast<uint8_t>(sev);
    }
    uint32_t scope_ref = 0;
    if (get_prop_val(env, obj, "scopeRef", v, vt)) scope_ref = to_u32_typed(env, v, vt);
    uint64_t time_ns = 0;
    if (get_prop_val(env, obj, "timeUnixNano", v, vt)) time_ns = to_u64_typed(env, v, vt);

    ScratchGuard scratch;
    auto& bw = scratch.get();
    bw.write_u8(0); // presence_mask patched below
    bw.write_u8(severity_number);
    bw.write_u16(0); // attr_count patched below
    bw.write_u32(scope_ref);
    bw.write_u64(time_ns);

    uint8_t mask = 0;
    // Strict trailer order (Section 8.1.C)
    if (get_prop_val(env, obj, "observedTimeUnixNano", v, vt)) {
        mask |= LogPresenceMask::HAS_OBSERVED_TS;
        bw.write_u64(to_u64_typed(env, v, vt));
    }
    if (get_prop_val(env, obj, "eventNameRef", v, vt)) {
        uint32_t r = to_u32_typed(env, v, vt);
        if (r != 0) {
            mask |= LogPresenceMask::HAS_EVENT_NAME;
            bw.write_u32(r);
        }
    } else if (get_prop_val(env, obj, "eventName", v, vt)) {
        uint32_t r = intern_js_string(w, env, v);
        if (r != 0) {
            mask |= LogPresenceMask::HAS_EVENT_NAME;
            bw.write_u32(r);
        }
    }
    if (get_prop_val(env, obj, "droppedAttributesCount", v, vt)) {
        mask |= LogPresenceMask::HAS_DROPPED_ATTRS;
        bw.write_u32(to_u32_typed(env, v, vt));
    }
    if (get_prop_val(env, obj, "spanContext", v, vt)) {
        mask |= LogPresenceMask::HAS_SPAN_CTX;
        // Copy fixed-size traceId/spanId to stack BEFORE reading flags (N-03)
        auto tid = to_fixed_bytes<16>(env, get_prop(env, v, "traceId"));
        auto sid = to_fixed_bytes<8>(env, get_prop(env, v, "spanId"));
        napi_value fv = nullptr;
        napi_valuetype fvt = napi_undefined;
        uint32_t sc_flags = get_prop_val(env, v, "flags", fv, fvt) ? to_u32_typed(env, fv, fvt) : 0;
        bw.write_bytes(tid.data(), 16);
        bw.write_bytes(sid.data(), 8);
        bw.write_u32(sc_flags);
    }
    if (get_prop_val(env, obj, "severityText", v, vt)) {
        mask |= LogPresenceMask::HAS_SEVERITY_TEXT;
        write_js_lp_str(bw, env, v);
    }
    if (get_prop_val(env, obj, "body", v, vt)) {
        mask |= LogPresenceMask::HAS_BODY;
        encode_js_any_value_direct(bw, env, v, w, 0);
    }
    if (get_prop_val(env, obj, "attributes", v, vt)) {
        uint16_t cnt = encode_js_attrs_direct(bw, env, v, w);
        put_u16_le(bw.buf.data() + 2, cnt);
    }
    bw.buf[0] = mask;

    return make_u32(env, static_cast<uint32_t>(w->write_raw_payload(
                             2, CodecId::COMPACT_BINARY, SignalKind::LOGS, bw.buf.data(),
                             bw.buf.size())));
    NAPI_TRY_END(env)
}

napi_value js_write_raw_payload(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 4;
    napi_value argv[4] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 4) {
        throw ProtocolError("writeRawPayload requires laneIdx, codecId, signalKind, payload");
    }
    size_t lane_idx = to_u32_fast(env, argv[0]);
    uint32_t codec_u32 = to_u32_fast(env, argv[1]);
    uint32_t sig_u32 = to_u32_fast(env, argv[2]);
    if (codec_u32 > 0xFFu || sig_u32 > 0xFFu) {
        throw ProtocolError("codecId and signalKind must fit in uint8");
    }
    const uint8_t* ptr = nullptr;
    size_t len = 0;
    get_bytes_view(env, argv[3], ptr, len);
    return make_u32(env, static_cast<uint32_t>(w->write_raw_payload(
                             lane_idx, static_cast<uint8_t>(codec_u32),
                             static_cast<uint8_t>(sig_u32), ptr, len)));
    NAPI_TRY_END(env)
}

napi_value js_record_drop(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 2;
    napi_value argv[2] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    if (argc < 1) {
        throw ProtocolError("recordDrop requires laneIdx");
    }
    size_t lane_idx = to_u32_fast(env, argv[0]);
    size_t bytes = (argc >= 2 && !is_null_or_undef(env, argv[1])) ? static_cast<size_t>(to_u64(env, argv[1])) : 0;
    w->record_drop(lane_idx, bytes);
    napi_value undef = nullptr;
    napi_get_undefined(env, &undef);
    return undef;
    NAPI_TRY_END(env)
}

napi_value js_update_heartbeat(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    uint64_t ts = (argc >= 1 && !is_null_or_undef(env, argv[0])) ? to_u64(env, argv[0]) : 0;
    w->update_heartbeat(ts);
    napi_value undef = nullptr;
    napi_get_undefined(env, &undef);
    return undef;
    NAPI_TRY_END(env)
}

napi_value js_drain(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, nullptr, nullptr, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    w->drain();
    napi_value undef = nullptr;
    napi_get_undefined(env, &undef);
    return undef;
    NAPI_TRY_END(env)
}

napi_value js_shutdown(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, nullptr, nullptr, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    w->shutdown();
    napi_value undef = nullptr;
    napi_get_undefined(env, &undef);
    return undef;
    NAPI_TRY_END(env)
}

napi_value js_get_stats(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, nullptr, nullptr, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    auto st = w->get_stats();
    napi_value obj = nullptr;
    check_napi(env, napi_create_object(env, &obj), "obj");
    set_prop(env, obj, "droppedFrames", make_u64_bigint(env, st.dropped_frames));
    set_prop(env, obj, "droppedBytes", make_u64_bigint(env, st.dropped_bytes));
    set_prop(env, obj, "backpressureWaits", make_u64_bigint(env, st.backpressure_waits));
    set_prop(env, obj, "shedFrames", make_u64_bigint(env, st.shed_frames));
    napi_value ld = nullptr;
    check_napi(env, napi_create_array_with_length(env, NUM_LANES, &ld), "ld");
    for (size_t i = 0; i < NUM_LANES; ++i) {
        napi_set_element(env, ld, static_cast<uint32_t>(i),
                         make_u64_bigint(env, st.lane_dropped_frames[i]));
    }
    set_prop(env, obj, "laneDroppedFrames", ld);
    set_prop(env, obj, "dictEnd", make_u64_bigint(env, st.dict_end));
    set_prop(env, obj, "dictEntries", make_u64_bigint(env, st.dict_entries));
    set_prop(env, obj, "dictCapacity", make_u64_bigint(env, st.dict_capacity));
    set_prop(env, obj, "producerState", make_u32(env, st.producer_state));
    set_prop(env, obj, "wakeEpoch", make_u32(env, st.wake_epoch));
    set_prop(env, obj, "fileGeneration", make_u64_bigint(env, st.file_generation));
    set_prop(env, obj, "dictOffset", make_u64_bigint(env, st.dict_offset));
    return obj;
    NAPI_TRY_END(env)
}

napi_value js_get_overflow_config(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    napi_value this_arg = nullptr;
    check_napi(env, napi_get_cb_info(env, info, nullptr, nullptr, &this_arg, nullptr), "cb_info");
    auto* w = unwrap_writer(env, this_arg);
    const auto& ov = w->overflow_config();
    napi_value obj = nullptr;
    check_napi(env, napi_create_object(env, &obj), "obj");
    set_prop(env, obj, "metrics", make_string(env, overflow_mode_to_str(ov.lane_modes[0])));
    set_prop(env, obj, "traces", make_string(env, overflow_mode_to_str(ov.lane_modes[1])));
    set_prop(env, obj, "logs", make_string(env, overflow_mode_to_str(ov.lane_modes[2])));
    set_prop(env, obj, "timeoutMs", make_u32(env, static_cast<uint32_t>(ov.timeout_ms)));
    set_prop(env, obj, "deadCollectorMs",
             make_u32(env, static_cast<uint32_t>(ov.dead_collector_ms)));
    return obj;
    NAPI_TRY_END(env)
}

// ============================================================================
// Standalone Utility & Conformance Codec Functions
// ============================================================================

napi_value js_now_unix_nano(napi_env env, napi_callback_info /*info*/) {
    NAPI_TRY_BEGIN
    return make_u64_bigint(env, now_unix_nano());
    NAPI_TRY_END(env)
}

napi_value js_generate_trace_id(napi_env env, napi_callback_info /*info*/) {
    NAPI_TRY_BEGIN
    auto id = thread_prng().next_trace_id();
    return make_buffer(env, id.data(), 16);
    NAPI_TRY_END(env)
}

napi_value js_generate_span_id(napi_env env, napi_callback_info /*info*/) {
    NAPI_TRY_BEGIN
    auto id = thread_prng().next_span_id();
    return make_buffer(env, id.data(), 8);
    NAPI_TRY_END(env)
}

napi_value js_encode_file_header(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("encodeFileHeader requires options object");
    }
    napi_value o = argv[0];
    FileHeaderData h;
    if (has_prop(env, o, "version")) h.version = to_u32(env, get_prop(env, o, "version"));
    if (has_prop(env, o, "featureFlags")) h.feature_flags = to_u32(env, get_prop(env, o, "featureFlags"));
    if (has_prop(env, o, "startTimeUnixNano")) {
        h.start_time_unix_nano = to_u64(env, get_prop(env, o, "startTimeUnixNano"));
    }
    if (has_prop(env, o, "laneDirOffset")) h.lane_dir_offset = to_u64(env, get_prop(env, o, "laneDirOffset"));
    if (has_prop(env, o, "dictOffset")) h.dict_offset = to_u64(env, get_prop(env, o, "dictOffset"));
    if (has_prop(env, o, "maxDictBytes")) h.max_dict_bytes = to_u64(env, get_prop(env, o, "maxDictBytes"));
    if (has_prop(env, o, "fileGeneration")) h.file_generation = to_u64(env, get_prop(env, o, "fileGeneration"));
    if (has_prop(env, o, "producerPid")) h.producer_pid = to_u32(env, get_prop(env, o, "producerPid"));
    if (has_prop(env, o, "producerHeartbeatNs")) {
        h.producer_heartbeat_ns = to_u64(env, get_prop(env, o, "producerHeartbeatNs"));
    }
    if (has_prop(env, o, "producerState")) h.producer_state = to_u32(env, get_prop(env, o, "producerState"));
    if (has_prop(env, o, "collectorPid")) h.collector_pid = to_u32(env, get_prop(env, o, "collectorPid"));
    if (has_prop(env, o, "collectorHeartbeatNs")) {
        h.collector_heartbeat_ns = to_u64(env, get_prop(env, o, "collectorHeartbeatNs"));
    }
    if (has_prop(env, o, "droppedFrames")) h.dropped_frames = to_u64(env, get_prop(env, o, "droppedFrames"));
    if (has_prop(env, o, "droppedBytes")) h.dropped_bytes = to_u64(env, get_prop(env, o, "droppedBytes"));
    if (has_prop(env, o, "waitState")) h.wait_state = to_u32(env, get_prop(env, o, "waitState"));
    if (has_prop(env, o, "wakeEpoch")) h.wake_epoch = to_u32(env, get_prop(env, o, "wakeEpoch"));
    auto bytes = encode_file_header(h);
    return make_buffer(env, bytes.data(), bytes.size());
    NAPI_TRY_END(env)
}

napi_value js_decode_file_header(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("decodeFileHeader requires buffer");
    }
    auto bytes = to_bytes(env, argv[0]);
    return file_header_to_js(env, decode_file_header(bytes.data(), bytes.size()));
    NAPI_TRY_END(env)
}

napi_value js_encode_lane_descriptor(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("encodeLaneDescriptor requires options object");
    }
    napi_value o = argv[0];
    LaneDescriptorData d;
    d.signal_kind = to_u32(env, get_prop(env, o, "signalKind"));
    if (has_prop(env, o, "numSpscShards")) d.num_spsc_shards = to_u32(env, get_prop(env, o, "numSpscShards"));
    if (has_prop(env, o, "spscBaseOffset")) d.spsc_base_offset = to_u64(env, get_prop(env, o, "spscBaseOffset"));
    if (has_prop(env, o, "spscShardCapacity")) {
        d.spsc_shard_capacity = to_u64(env, get_prop(env, o, "spscShardCapacity"));
    }
    d.mpsc_offset = to_u64(env, get_prop(env, o, "mpscOffset"));
    d.mpsc_capacity = to_u64(env, get_prop(env, o, "mpscCapacity"));
    d.max_frame_size = to_u32(env, get_prop(env, o, "maxFrameSize"));
    d.default_codec = to_u32(env, get_prop(env, o, "defaultCodec"));
    if (has_prop(env, o, "claimedSpscMask")) d.claimed_spsc_mask = to_u64(env, get_prop(env, o, "claimedSpscMask"));
    if (has_prop(env, o, "laneDroppedFrames")) {
        d.lane_dropped_frames = to_u64(env, get_prop(env, o, "laneDroppedFrames"));
    }
    auto bytes = encode_lane_descriptor(d);
    return make_buffer(env, bytes.data(), bytes.size());
    NAPI_TRY_END(env)
}

napi_value js_decode_lane_descriptor(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("decodeLaneDescriptor requires buffer");
    }
    auto bytes = to_bytes(env, argv[0]);
    return lane_desc_to_js(env, decode_lane_descriptor(bytes.data(), bytes.size()));
    NAPI_TRY_END(env)
}

napi_value js_encode_dict_entry(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("encodeDictEntry requires entry object");
    }
    napi_value o = argv[0];
    uint32_t kind_u32 = to_u32(env, get_prop(env, o, "kind"));
    if (kind_u32 < DictKind::STRING || kind_u32 > DictKind::ATTRIBUTE_SET) {
        throw ProtocolError("Unknown dict kind");
    }
    uint8_t kind = static_cast<uint8_t>(kind_u32);
    std::vector<uint8_t> bytes;
    switch (kind) {
    case DictKind::STRING:
        bytes = encode_dict_string(to_string(env, get_prop(env, o, "value")));
        break;
    case DictKind::RESOURCE: {
        ResourceEntry r;
        if (has_prop(env, o, "schemaUrlRef")) r.schema_url_ref = to_u32(env, get_prop(env, o, "schemaUrlRef"));
        if (has_prop(env, o, "droppedAttributesCount")) {
            r.dropped_attributes_count = to_u32(env, get_prop(env, o, "droppedAttributesCount"));
        }
        if (has_prop(env, o, "attributes")) r.attributes = js_to_attrs(env, get_prop(env, o, "attributes"), nullptr);
        bytes = encode_dict_resource(r);
        break;
    }
    case DictKind::SCOPE: {
        ScopeEntry s;
        if (has_prop(env, o, "resourceRef")) s.resource_ref = to_u32(env, get_prop(env, o, "resourceRef"));
        if (has_prop(env, o, "nameRef")) s.name_ref = to_u32(env, get_prop(env, o, "nameRef"));
        if (has_prop(env, o, "versionRef")) s.version_ref = to_u32(env, get_prop(env, o, "versionRef"));
        if (has_prop(env, o, "schemaUrlRef")) s.schema_url_ref = to_u32(env, get_prop(env, o, "schemaUrlRef"));
        if (has_prop(env, o, "droppedAttributesCount")) {
            s.dropped_attributes_count = to_u32(env, get_prop(env, o, "droppedAttributesCount"));
        }
        if (has_prop(env, o, "attributes")) s.attributes = js_to_attrs(env, get_prop(env, o, "attributes"), nullptr);
        bytes = encode_dict_scope(s);
        break;
    }
    case DictKind::METRIC_REF:
        bytes = encode_dict_metric_ref(js_to_metric_ref(env, o, nullptr));
        break;
    case DictKind::ATTRIBUTE_SET: {
        AttributeSetEntry aset;
        if (has_prop(env, o, "attributes")) aset.attributes = js_to_attrs(env, get_prop(env, o, "attributes"), nullptr);
        bytes = encode_dict_attr_set(aset);
        break;
    }
    default:
        throw ProtocolError("Unknown dict kind");
    }
    return make_buffer(env, bytes.data(), bytes.size());
    NAPI_TRY_END(env)
}

napi_value js_decode_dict_entry(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("decodeDictEntry requires buffer");
    }
    auto bytes = to_bytes(env, argv[0]);
    return dict_entry_to_js(env, decode_dict_entry(bytes.data(), bytes.size()));
    NAPI_TRY_END(env)
}

napi_value js_encode_measurement_frame(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("encodeMeasurementFrame requires measurement object");
    }
    auto bytes = encode_measurement_frame(js_to_measurement(env, argv[0], nullptr));
    return make_buffer(env, bytes.data(), bytes.size());
    NAPI_TRY_END(env)
}

napi_value js_decode_measurement_frame(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("decodeMeasurementFrame requires buffer");
    }
    auto bytes = to_bytes(env, argv[0]);
    return measurement_to_js(env, decode_measurement_frame(bytes.data(), bytes.size()));
    NAPI_TRY_END(env)
}

napi_value js_encode_span_event_frame(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("encodeSpanEventFrame requires event object");
    }
    auto bytes = encode_span_event_frame(js_to_span_event(env, argv[0], nullptr));
    return make_buffer(env, bytes.data(), bytes.size());
    NAPI_TRY_END(env)
}

napi_value js_decode_span_event_frame(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("decodeSpanEventFrame requires buffer");
    }
    auto bytes = to_bytes(env, argv[0]);
    return span_event_to_js(env, decode_span_event_frame(bytes.data(), bytes.size()));
    NAPI_TRY_END(env)
}

napi_value js_encode_log_event_frame(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("encodeLogEventFrame requires log object");
    }
    auto bytes = encode_log_event_frame(js_to_log_event(env, argv[0], nullptr));
    return make_buffer(env, bytes.data(), bytes.size());
    NAPI_TRY_END(env)
}

napi_value js_decode_log_event_frame(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("decodeLogEventFrame requires buffer");
    }
    auto bytes = to_bytes(env, argv[0]);
    return log_event_to_js(env, decode_log_event_frame(bytes.data(), bytes.size()));
    NAPI_TRY_END(env)
}

napi_value js_encode_soa_metrics_frame(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 2;
    napi_value argv[2] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("encodeSoaMetricsFrame requires rows array");
    }
    uint32_t n = 0;
    check_napi(env, napi_get_array_length(env, argv[0], &n), "rows array");
    if (n > MAX_SOA_ROWS) {
        throw ProtocolError("SoA row_count exceeds 256");
    }
    std::vector<SoaMetricRow> rows;
    rows.reserve(n);
    for (uint32_t i = 0; i < n; ++i) {
        napi_value el = nullptr;
        check_napi(env, napi_get_element(env, argv[0], i, &el), "get_element failed");
        rows.push_back(js_to_soa_row(env, el, nullptr));
    }
    uint32_t max_sz = (argc >= 2 && !is_null_or_undef(env, argv[1])) ? to_u32(env, argv[1])
                                                                     : MAX_SOA_FRAME_SIZE;
    auto bytes = encode_soa_metrics_frame(rows, max_sz);
    return make_buffer(env, bytes.data(), bytes.size());
    NAPI_TRY_END(env)
}

napi_value js_decode_soa_metrics_frame(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 1;
    napi_value argv[1] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("decodeSoaMetricsFrame requires buffer");
    }
    auto bytes = to_bytes(env, argv[0]);
    return soa_rows_to_js(env, decode_soa_metrics_frame(bytes.data(), bytes.size()));
    NAPI_TRY_END(env)
}

napi_value js_drain_mmap_file(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 2;
    napi_value argv[2] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 1 || is_null_or_undef(env, argv[0])) {
        throw ProtocolError("drainMmapFile requires path");
    }
    std::string path = to_string(env, argv[0]);
    bool advance = (argc >= 2 && !is_null_or_undef(env, argv[1])) ? to_bool(env, argv[1]) : true;
    auto snap = drain_mmap_file(path, advance);

    napi_value out = nullptr;
    check_napi(env, napi_create_object(env, &out), "out");
    set_prop(env, out, "header", file_header_to_js(env, snap.header));

    napi_value lanes_arr = nullptr;
    check_napi(env, napi_create_array_with_length(env, NUM_LANES, &lanes_arr), "lanes");
    for (size_t i = 0; i < NUM_LANES; ++i) {
        check_napi(env,
                   napi_set_element(env, lanes_arr, static_cast<uint32_t>(i),
                                    lane_desc_to_js(env, snap.lanes[i])),
                   "set_element lanes");
    }
    set_prop(env, out, "lanes", lanes_arr);

    napi_value dict_arr = nullptr;
    check_napi(env, napi_create_array_with_length(env, snap.dict_entries.size(), &dict_arr), "dict");
    for (size_t i = 0; i < snap.dict_entries.size(); ++i) {
        napi_value de_obj = dict_entry_to_js(env, snap.dict_entries[i].entry);
        set_prop(env, de_obj, "ref", make_u32(env, snap.dict_entries[i].ref));
        check_napi(env, napi_set_element(env, dict_arr, static_cast<uint32_t>(i), de_obj),
                   "set_element dict");
    }
    set_prop(env, out, "dictEntries", dict_arr);

    const char* lane_names[NUM_LANES] = {"metricsFrames", "tracesFrames", "logsFrames"};
    for (size_t l = 0; l < NUM_LANES; ++l) {
        const auto& frames = snap.lane_frames[l];
        napi_value farr = nullptr;
        check_napi(env, napi_create_array_with_length(env, frames.size(), &farr), "farr");
        for (size_t i = 0; i < frames.size(); ++i) {
            napi_value fo = nullptr;
            check_napi(env, napi_create_object(env, &fo), "fo");
            set_prop(env, fo, "codecId", make_u32(env, frames[i].codec_id));
            set_prop(env, fo, "signalKind", make_u32(env, frames[i].signal_kind));
            set_prop(env, fo, "rawFrame",
                     make_buffer(env, frames[i].raw_frame.data(), frames[i].raw_frame.size()));
            set_prop(env, fo, "payload",
                     make_buffer(env, frames[i].payload.data(), frames[i].payload.size()));
            check_napi(env, napi_set_element(env, farr, static_cast<uint32_t>(i), fo),
                       "set_element frame");
        }
        set_prop(env, out, lane_names[l], farr);
    }
    return out;
    NAPI_TRY_END(env)
}

// Helper for wakeup protocol testing: atomically sets FileHeader.wait_state
napi_value js_set_wait_state(napi_env env, napi_callback_info info) {
    NAPI_TRY_BEGIN
    size_t argc = 2;
    napi_value argv[2] = {nullptr};
    check_napi(env, napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr), "cb_info");
    if (argc < 2) {
        throw ProtocolError("setWaitState requires path and state");
    }
    std::string path = to_string(env, argv[0]);
    uint32_t state = to_u32(env, argv[1]);
    int fd = ::open(path.c_str(), O_RDWR | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
    if (fd < 0) {
        throw ProtocolError("Failed to open mmap file for setWaitState: " +
                            std::string(std::strerror(errno)));
    }
    struct stat st {};
    if (::fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 132) {
        ::close(fd);
        throw ProtocolError("setWaitState target must be a regular file >= 132 bytes");
    }
    size_t map_len = std::min<size_t>(static_cast<size_t>(st.st_size), FILE_HEADER_SIZE);
    void* ptr = ::mmap(nullptr, map_len, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        ::close(fd);
        throw ProtocolError("mmap failed in setWaitState");
    }
    atomic_u32_at(static_cast<uint8_t*>(ptr), 128).store(state, std::memory_order_seq_cst);
    ::munmap(ptr, map_len);
    ::close(fd);
    napi_value undef = nullptr;
    napi_get_undefined(env, &undef);
    return undef;
    NAPI_TRY_END(env)
}

// ============================================================================
// Module Registration
// ============================================================================

napi_value init_module(napi_env env, napi_value exports) {
    napi_property_descriptor writer_methods[] = {
        {"internString", nullptr, js_intern_string, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"internResource", nullptr, js_intern_resource, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"internScope", nullptr, js_intern_scope, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"internMetricRef", nullptr, js_intern_metric_ref, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"internAttributeSet", nullptr, js_intern_attribute_set, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"writeMeasurement", nullptr, js_write_measurement, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"recordMetricBatched", nullptr, js_record_metric_batched, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"recordMetricFast", nullptr, js_record_metric_fast, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"flushMetrics", nullptr, js_flush_metrics, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"writeSpanEvent", nullptr, js_write_span_event, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"writeLogEvent", nullptr, js_write_log_event, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"startSpanFast", nullptr, js_start_span_fast, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"setAttributeFast", nullptr, js_set_attribute_fast, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"updateAttributesFast", nullptr, js_update_attributes_fast, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"addEventFast", nullptr, js_add_event_fast, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"updateNameFast", nullptr, js_update_name_fast, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"setStatusFast", nullptr, js_set_status_fast, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"endSpanFast", nullptr, js_end_span_fast, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"writeLogFast", nullptr, js_write_log_fast, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"writeRawPayload", nullptr, js_write_raw_payload, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"recordDrop", nullptr, js_record_drop, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"updateHeartbeat", nullptr, js_update_heartbeat, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"drain", nullptr, js_drain, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"shutdown", nullptr, js_shutdown, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"getStats", nullptr, js_get_stats, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"getOverflowConfig", nullptr, js_get_overflow_config, nullptr, nullptr, nullptr,
         napi_default, nullptr},
    };

    napi_value writer_ctor = nullptr;
    napi_define_class(env, "MmapWriter", NAPI_AUTO_LENGTH, js_writer_ctor, nullptr,
                      sizeof(writer_methods) / sizeof(writer_methods[0]), writer_methods,
                      &writer_ctor);
    napi_set_named_property(env, exports, "MmapWriter", writer_ctor);

    napi_property_descriptor fns[] = {
        {"nowUnixNano", nullptr, js_now_unix_nano, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"generateTraceId", nullptr, js_generate_trace_id, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"generateSpanId", nullptr, js_generate_span_id, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"encodeFileHeader", nullptr, js_encode_file_header, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"decodeFileHeader", nullptr, js_decode_file_header, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"encodeLaneDescriptor", nullptr, js_encode_lane_descriptor, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"decodeLaneDescriptor", nullptr, js_decode_lane_descriptor, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"encodeDictEntry", nullptr, js_encode_dict_entry, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"decodeDictEntry", nullptr, js_decode_dict_entry, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"encodeMeasurementFrame", nullptr, js_encode_measurement_frame, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"decodeMeasurementFrame", nullptr, js_decode_measurement_frame, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"encodeSpanEventFrame", nullptr, js_encode_span_event_frame, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"decodeSpanEventFrame", nullptr, js_decode_span_event_frame, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"encodeLogEventFrame", nullptr, js_encode_log_event_frame, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"decodeLogEventFrame", nullptr, js_decode_log_event_frame, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"encodeSoaMetricsFrame", nullptr, js_encode_soa_metrics_frame, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"decodeSoaMetricsFrame", nullptr, js_decode_soa_metrics_frame, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"drainMmapFile", nullptr, js_drain_mmap_file, nullptr, nullptr, nullptr, napi_default, nullptr},
        {"setWaitState", nullptr, js_set_wait_state, nullptr, nullptr, nullptr, napi_default, nullptr},
    };
    napi_define_properties(env, exports, sizeof(fns) / sizeof(fns[0]), fns);

    return exports;
}

} // namespace

NAPI_MODULE(NODE_GYP_MODULE_NAME, init_module)
