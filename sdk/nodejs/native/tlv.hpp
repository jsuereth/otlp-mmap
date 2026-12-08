#pragma once

#include "protocol.hpp"

#include <array>
#include <limits>
#include <string>
#include <vector>

namespace otlp_mmap {

struct TlvAttr;

struct AnyValue {
    uint8_t kind = ValKind::EMPTY;
    bool bool_val = false;
    int64_t int_val = 0;
    double double_val = 0.0;
    uint64_t ref_val = 0;
    std::string str_val;
    std::vector<uint8_t> bytes_val;
    std::vector<AnyValue> array_val;
    std::vector<TlvAttr> kvlist_val;

    static AnyValue make_empty() { return AnyValue{}; }
    static AnyValue make_bool(bool b) {
        AnyValue v;
        v.kind = b ? ValKind::BOOL_TRUE : ValKind::BOOL_FALSE;
        v.bool_val = b;
        return v;
    }
    static AnyValue make_int(int64_t i) {
        AnyValue v;
        if (i >= std::numeric_limits<int32_t>::min() && i <= std::numeric_limits<int32_t>::max()) {
            v.kind = ValKind::INT32;
        } else {
            v.kind = ValKind::INT64;
        }
        v.int_val = i;
        return v;
    }
    static AnyValue make_int64_explicit(int64_t i) {
        AnyValue v;
        v.kind = ValKind::INT64;
        v.int_val = i;
        return v;
    }
    static AnyValue make_double(double d) {
        AnyValue v;
        v.kind = ValKind::DOUBLE;
        v.double_val = d;
        return v;
    }
    static AnyValue make_string(std::string s) {
        AnyValue v;
        v.kind = ValKind::STRING;
        v.str_val = std::move(s);
        return v;
    }
    static AnyValue make_bytes(std::vector<uint8_t> b) {
        AnyValue v;
        v.kind = ValKind::BYTES;
        v.bytes_val = std::move(b);
        return v;
    }
    static AnyValue make_ref32(uint32_t r) {
        AnyValue v;
        v.kind = ValKind::VALUE_REF32;
        v.ref_val = r;
        return v;
    }
    static AnyValue make_ref64(uint64_t r) {
        AnyValue v;
        v.kind = ValKind::VALUE_REF64;
        v.ref_val = r;
        return v;
    }
};

struct TlvAttr {
    uint64_t key_ref = 0;
    bool key_ref64 = false;
    AnyValue value;
};

struct SpanContext {
    std::array<uint8_t, 16> trace_id{};
    std::array<uint8_t, 8> span_id{};
    uint32_t flags = 0;
};

// ============================================================================
// Byte Buffer Writer / Reader Helpers
// ============================================================================

class ByteWriter {
  public:
    std::vector<uint8_t> buf;

    void reserve(size_t n) { buf.reserve(n); }
    size_t size() const noexcept { return buf.size(); }

    void write_u8(uint8_t v) { buf.push_back(v); }

    void write_u16(uint16_t v) {
        size_t pos = buf.size();
        buf.resize(pos + 2);
        put_u16_le(buf.data() + pos, v);
    }

    void write_u32(uint32_t v) {
        size_t pos = buf.size();
        buf.resize(pos + 4);
        put_u32_le(buf.data() + pos, v);
    }

    void write_i32(int32_t v) {
        size_t pos = buf.size();
        buf.resize(pos + 4);
        put_i32_le(buf.data() + pos, v);
    }

    void write_u64(uint64_t v) {
        size_t pos = buf.size();
        buf.resize(pos + 8);
        put_u64_le(buf.data() + pos, v);
    }

    void write_i64(int64_t v) {
        size_t pos = buf.size();
        buf.resize(pos + 8);
        put_i64_le(buf.data() + pos, v);
    }

    void write_f64(double v) {
        size_t pos = buf.size();
        buf.resize(pos + 8);
        put_f64_le(buf.data() + pos, v);
    }

    void write_bytes(const uint8_t* data, size_t len) {
        if (len > 0) {
            size_t pos = buf.size();
            buf.resize(pos + len);
            std::memcpy(buf.data() + pos, data, len);
        }
    }

    void write_zeros(size_t n) {
        if (n > 0) {
            buf.resize(buf.size() + n, 0);
        }
    }

    void align_to(size_t alignment) {
        size_t target = align_up(buf.size(), alignment);
        if (target > buf.size()) {
            buf.resize(target, 0);
        }
    }

    void write_lp_str(std::string_view s) {
        if (s.size() > 65535) {
            throw ProtocolError("LpStr exceeds 65535 bytes");
        }
        write_u16(static_cast<uint16_t>(s.size()));
        write_bytes(reinterpret_cast<const uint8_t*>(s.data()), s.size());
    }

    void write_span_context(const SpanContext& ctx) {
        write_bytes(ctx.trace_id.data(), 16);
        write_bytes(ctx.span_id.data(), 8);
        write_u32(ctx.flags);
    }
};

class ByteReader {
  public:
    const uint8_t* data;
    size_t len;
    size_t pos = 0;

    ByteReader(const uint8_t* d, size_t l) noexcept : data(d), len(l) {}

    size_t remaining() const noexcept { return len - pos; }

    void require(size_t n) const {
        if (n > remaining()) {
            throw ProtocolError("Unexpected EOF while reading binary frame");
        }
    }

    uint8_t read_u8() {
        require(1);
        return data[pos++];
    }

    uint16_t read_u16() {
        require(2);
        uint16_t v = get_u16_le(data + pos);
        pos += 2;
        return v;
    }

    uint32_t read_u32() {
        require(4);
        uint32_t v = get_u32_le(data + pos);
        pos += 4;
        return v;
    }

    int32_t read_i32() {
        require(4);
        int32_t v = get_i32_le(data + pos);
        pos += 4;
        return v;
    }

    uint64_t read_u64() {
        require(8);
        uint64_t v = get_u64_le(data + pos);
        pos += 8;
        return v;
    }

    int64_t read_i64() {
        require(8);
        int64_t v = get_i64_le(data + pos);
        pos += 8;
        return v;
    }

    double read_f64() {
        require(8);
        double v = get_f64_le(data + pos);
        pos += 8;
        return v;
    }

    void read_exact(uint8_t* dst, size_t n) {
        require(n);
        if (n > 0) {
            std::memcpy(dst, data + pos, n);
            pos += n;
        }
    }

    std::string read_utf8(size_t n) {
        require(n);
        if (!is_valid_utf8(data + pos, n)) {
            throw ProtocolError("Invalid UTF-8 bytes");
        }
        std::string s(reinterpret_cast<const char*>(data + pos), n);
        pos += n;
        return s;
    }

    std::string read_lp_str() {
        uint16_t n = read_u16();
        return read_utf8(n);
    }

    SpanContext read_span_context() {
        SpanContext ctx;
        read_exact(ctx.trace_id.data(), 16);
        read_exact(ctx.span_id.data(), 8);
        ctx.flags = read_u32();
        return ctx;
    }
};

// ============================================================================
// Recursive TLV AnyValue & TlvAttr Encode / Decode (Depth Cap = 64)
// ============================================================================

inline void encode_tlv_attr(ByteWriter& w, const TlvAttr& attr, uint32_t depth);

inline void encode_any_value_payload(ByteWriter& w, const AnyValue& v, bool short_len,
                                     uint32_t depth) {
    switch (v.kind) {
    case ValKind::EMPTY:
    case ValKind::BOOL_FALSE:
    case ValKind::BOOL_TRUE:
        break;
    case ValKind::STRING:
        if (short_len) {
            w.write_u8(static_cast<uint8_t>(v.str_val.size()));
        } else {
            if (v.str_val.size() > 65535) {
                throw ProtocolError("TLV string exceeds 65535 bytes");
            }
            w.write_u16(static_cast<uint16_t>(v.str_val.size()));
        }
        w.write_bytes(reinterpret_cast<const uint8_t*>(v.str_val.data()), v.str_val.size());
        break;
    case ValKind::INT32:
        w.write_i32(static_cast<int32_t>(v.int_val));
        break;
    case ValKind::INT64:
        w.write_i64(v.int_val);
        break;
    case ValKind::DOUBLE:
        w.write_f64(v.double_val);
        break;
    case ValKind::BYTES:
        if (short_len) {
            w.write_u8(static_cast<uint8_t>(v.bytes_val.size()));
        } else {
            if (v.bytes_val.size() > 65535) {
                throw ProtocolError("TLV bytes exceed 65535 bytes");
            }
            w.write_u16(static_cast<uint16_t>(v.bytes_val.size()));
        }
        w.write_bytes(v.bytes_val.data(), v.bytes_val.size());
        break;
    case ValKind::VALUE_REF32:
        w.write_u32(static_cast<uint32_t>(v.ref_val));
        break;
    case ValKind::VALUE_REF64:
        w.write_u64(v.ref_val);
        break;
    case ValKind::ARRAY: {
        if (depth >= MAX_TLV_DEPTH) {
            throw ProtocolError("TLV recursion depth exceeds 64");
        }
        if (v.array_val.size() > 65535) {
            throw ProtocolError("TLV array count exceeds 65535");
        }
        w.write_u16(static_cast<uint16_t>(v.array_val.size()));
        for (const auto& elem : v.array_val) {
            bool elem_short = (elem.kind == ValKind::STRING && elem.str_val.size() <= 255) ||
                              (elem.kind == ValKind::BYTES && elem.bytes_val.size() <= 255);
            uint8_t tag = static_cast<uint8_t>((elem.kind & 0x0Fu) | (elem_short ? TAG_SHORT_LEN : 0));
            w.write_u8(tag);
            encode_any_value_payload(w, elem, elem_short, depth + 1);
        }
        break;
    }
    case ValKind::KVLIST: {
        if (depth >= MAX_TLV_DEPTH) {
            throw ProtocolError("TLV recursion depth exceeds 64");
        }
        if (v.kvlist_val.size() > 65535) {
            throw ProtocolError("TLV kvlist count exceeds 65535");
        }
        w.write_u16(static_cast<uint16_t>(v.kvlist_val.size()));
        for (const auto& kv : v.kvlist_val) {
            encode_tlv_attr(w, kv, depth + 1);
        }
        break;
    }
    default:
        throw ProtocolError("Invalid AnyValue kind");
    }
}

inline void encode_any_value(ByteWriter& w, const AnyValue& v, uint32_t depth = 0) {
    if (v.kind > ValKind::KVLIST) {
        throw ProtocolError("Invalid AnyValue kind");
    }
    bool short_len = (v.kind == ValKind::STRING && v.str_val.size() <= 255) ||
                     (v.kind == ValKind::BYTES && v.bytes_val.size() <= 255);
    uint8_t tag = static_cast<uint8_t>((v.kind & 0x0Fu) | (short_len ? TAG_SHORT_LEN : 0));
    w.write_u8(tag);
    encode_any_value_payload(w, v, short_len, depth);
}

inline void encode_tlv_attr(ByteWriter& w, const TlvAttr& attr, uint32_t depth = 0) {
    if (attr.value.kind > ValKind::KVLIST) {
        throw ProtocolError("Invalid TlvAttr value kind");
    }
    bool short_len = (attr.value.kind == ValKind::STRING && attr.value.str_val.size() <= 255) ||
                     (attr.value.kind == ValKind::BYTES && attr.value.bytes_val.size() <= 255);
    bool use_ref64 = attr.key_ref64 || (attr.key_ref > std::numeric_limits<uint32_t>::max());
    uint8_t tag = static_cast<uint8_t>((attr.value.kind & 0x0Fu) |
                                       (use_ref64 ? TAG_KEY_REF64 : 0) |
                                       (short_len ? TAG_SHORT_LEN : 0));
    w.write_u8(tag);
    if (use_ref64) {
        w.write_u64(attr.key_ref);
    } else {
        w.write_u32(static_cast<uint32_t>(attr.key_ref));
    }
    encode_any_value_payload(w, attr.value, short_len, depth);
}

inline TlvAttr decode_tlv_attr(ByteReader& r, uint32_t depth);

inline AnyValue decode_any_value_payload(ByteReader& r, uint8_t val_kind, bool short_len,
                                         uint32_t depth) {
    if (short_len && val_kind != ValKind::STRING && val_kind != ValKind::BYTES) {
        throw ProtocolError("SHORT_LEN flag set on non-string/bytes value");
    }
    AnyValue v;
    v.kind = val_kind;
    switch (val_kind) {
    case ValKind::EMPTY:
        return v;
    case ValKind::BOOL_FALSE:
        v.bool_val = false;
        return v;
    case ValKind::BOOL_TRUE:
        v.bool_val = true;
        return v;
    case ValKind::STRING: {
        size_t n = short_len ? static_cast<size_t>(r.read_u8()) : static_cast<size_t>(r.read_u16());
        v.str_val = r.read_utf8(n);
        return v;
    }
    case ValKind::INT32:
        v.int_val = static_cast<int64_t>(r.read_i32());
        return v;
    case ValKind::INT64:
        v.int_val = r.read_i64();
        return v;
    case ValKind::DOUBLE:
        v.double_val = r.read_f64();
        return v;
    case ValKind::BYTES: {
        size_t n = short_len ? static_cast<size_t>(r.read_u8()) : static_cast<size_t>(r.read_u16());
        r.require(n);
        v.bytes_val.resize(n);
        r.read_exact(v.bytes_val.data(), n);
        return v;
    }
    case ValKind::VALUE_REF32:
        v.ref_val = r.read_u32();
        return v;
    case ValKind::VALUE_REF64:
        v.ref_val = r.read_u64();
        return v;
    case ValKind::ARRAY: {
        if (depth >= MAX_TLV_DEPTH) {
            throw ProtocolError("TLV recursion depth exceeds 64");
        }
        uint16_t count = r.read_u16();
        // Each AnyValue element requires at least 1 byte (its tag)
        if (static_cast<size_t>(count) > r.remaining()) {
            throw ProtocolError("Truncated TLV array");
        }
        v.array_val.reserve(count);
        for (uint16_t i = 0; i < count; ++i) {
            uint8_t tag = r.read_u8();
            if ((tag & 0x70u) != 0) {
                throw ProtocolError("Reserved bits set in AnyValue tag");
            }
            uint8_t child_kind = tag & 0x0Fu;
            if (child_kind > ValKind::KVLIST) {
                throw ProtocolError("InvalidValueTag");
            }
            bool child_short = (tag & TAG_SHORT_LEN) != 0;
            v.array_val.push_back(decode_any_value_payload(r, child_kind, child_short, depth + 1));
        }
        return v;
    }
    case ValKind::KVLIST: {
        if (depth >= MAX_TLV_DEPTH) {
            throw ProtocolError("TLV recursion depth exceeds 64");
        }
        uint16_t count = r.read_u16();
        // Each TlvAttr requires at least 5 bytes (1B tag + 4B key_ref)
        if (static_cast<size_t>(count) * 5 > r.remaining()) {
            throw ProtocolError("Truncated TLV kvlist");
        }
        v.kvlist_val.reserve(count);
        for (uint16_t i = 0; i < count; ++i) {
            v.kvlist_val.push_back(decode_tlv_attr(r, depth + 1));
        }
        return v;
    }
    default:
        throw ProtocolError("InvalidValueTag");
    }
}

inline AnyValue decode_any_value(ByteReader& r, uint32_t depth = 0) {
    uint8_t tag = r.read_u8();
    if ((tag & 0x70u) != 0) {
        throw ProtocolError("Reserved bits set in standalone AnyValue tag");
    }
    uint8_t val_kind = tag & 0x0Fu;
    if (val_kind > ValKind::KVLIST) {
        throw ProtocolError("InvalidValueTag");
    }
    bool short_len = (tag & TAG_SHORT_LEN) != 0;
    return decode_any_value_payload(r, val_kind, short_len, depth);
}

inline TlvAttr decode_tlv_attr(ByteReader& r, uint32_t depth = 0) {
    uint8_t tag = r.read_u8();
    if ((tag & 0x30u) != 0) {
        throw ProtocolError("Reserved bits set in TlvAttr tag");
    }
    uint8_t val_kind = tag & 0x0Fu;
    if (val_kind > ValKind::KVLIST) {
        throw ProtocolError("InvalidValueTag");
    }
    bool key_ref64 = (tag & TAG_KEY_REF64) != 0;
    bool short_len = (tag & TAG_SHORT_LEN) != 0;
    TlvAttr attr;
    attr.key_ref64 = key_ref64;
    attr.key_ref = key_ref64 ? r.read_u64() : static_cast<uint64_t>(r.read_u32());
    attr.value = decode_any_value_payload(r, val_kind, short_len, depth);
    return attr;
}

// Zero-allocation wire validator for pre-encoded TlvAttr sequences
inline void validate_tlv_attr_wire(ByteReader& r, uint32_t depth);

inline void validate_any_value_payload_wire(ByteReader& r, uint8_t val_kind, bool short_len,
                                            uint32_t depth) {
    if (short_len && val_kind != ValKind::STRING && val_kind != ValKind::BYTES) {
        throw ProtocolError("SHORT_LEN flag set on non-string/bytes value");
    }
    switch (val_kind) {
    case ValKind::EMPTY:
    case ValKind::BOOL_FALSE:
    case ValKind::BOOL_TRUE:
        return;
    case ValKind::STRING: {
        size_t n = short_len ? static_cast<size_t>(r.read_u8()) : static_cast<size_t>(r.read_u16());
        r.require(n);
        if (!is_valid_utf8(r.data + r.pos, n)) {
            throw ProtocolError("Invalid UTF-8 bytes in pre-encoded attributes");
        }
        r.pos += n;
        return;
    }
    case ValKind::INT32:
    case ValKind::VALUE_REF32:
        r.require(4);
        r.pos += 4;
        return;
    case ValKind::INT64:
    case ValKind::DOUBLE:
    case ValKind::VALUE_REF64:
        r.require(8);
        r.pos += 8;
        return;
    case ValKind::BYTES: {
        size_t n = short_len ? static_cast<size_t>(r.read_u8()) : static_cast<size_t>(r.read_u16());
        r.require(n);
        r.pos += n;
        return;
    }
    case ValKind::ARRAY: {
        if (depth >= MAX_TLV_DEPTH) {
            throw ProtocolError("TLV recursion depth exceeds 64");
        }
        uint16_t count = r.read_u16();
        if (static_cast<size_t>(count) > r.remaining()) {
            throw ProtocolError("Truncated TLV array");
        }
        for (uint16_t i = 0; i < count; ++i) {
            uint8_t tag = r.read_u8();
            if ((tag & 0x70u) != 0) throw ProtocolError("Reserved bits set in AnyValue tag");
            uint8_t child_kind = tag & 0x0Fu;
            if (child_kind > ValKind::KVLIST) throw ProtocolError("InvalidValueTag");
            validate_any_value_payload_wire(r, child_kind, (tag & TAG_SHORT_LEN) != 0, depth + 1);
        }
        return;
    }
    case ValKind::KVLIST: {
        if (depth >= MAX_TLV_DEPTH) {
            throw ProtocolError("TLV recursion depth exceeds 64");
        }
        uint16_t count = r.read_u16();
        if (static_cast<size_t>(count) * 5 > r.remaining()) {
            throw ProtocolError("Truncated TLV kvlist");
        }
        for (uint16_t i = 0; i < count; ++i) {
            validate_tlv_attr_wire(r, depth + 1);
        }
        return;
    }
    default:
        throw ProtocolError("InvalidValueTag");
    }
}

inline void validate_tlv_attr_wire(ByteReader& r, uint32_t depth = 0) {
    uint8_t tag = r.read_u8();
    if ((tag & 0x30u) != 0) {
        throw ProtocolError("Reserved bits set in TlvAttr tag");
    }
    uint8_t val_kind = tag & 0x0Fu;
    if (val_kind > ValKind::KVLIST) {
        throw ProtocolError("InvalidValueTag");
    }
    size_t key_bytes = ((tag & TAG_KEY_REF64) != 0) ? 8 : 4;
    r.require(key_bytes);
    r.pos += key_bytes;
    validate_any_value_payload_wire(r, val_kind, (tag & TAG_SHORT_LEN) != 0, depth);
}

} // namespace otlp_mmap
