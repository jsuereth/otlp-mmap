package com.github.jsuereth.otlp.mmap.wire;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * Pure binary Dictionary v2 encoder and decoder covering all 5 entry kinds (zero protobuf).
 */
public final class DictionaryCodec {

    private DictionaryCodec() {}

    public sealed interface Entry {
        int kind();
    }

    public record StringEntry(String value) implements Entry {
        public StringEntry {
            Objects.requireNonNull(value, "value");
        }

        @Override
        public int kind() {
            return DICT_KIND_STRING;
        }
    }

    public record EntityRef(
            int schemaUrlRef,
            int typeRef,
            int[] idKeyRefs,
            int[] descriptionKeyRefs) {
        public EntityRef {
            idKeyRefs = idKeyRefs == null ? new int[0] : idKeyRefs.clone();
            descriptionKeyRefs = descriptionKeyRefs == null ? new int[0] : descriptionKeyRefs.clone();
        }

        @Override
        public int[] idKeyRefs() {
            return idKeyRefs.clone();
        }

        @Override
        public int[] descriptionKeyRefs() {
            return descriptionKeyRefs.clone();
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof EntityRef other
                    && schemaUrlRef == other.schemaUrlRef
                    && typeRef == other.typeRef
                    && Arrays.equals(idKeyRefs, other.idKeyRefs)
                    && Arrays.equals(descriptionKeyRefs, other.descriptionKeyRefs);
        }

        @Override
        public int hashCode() {
            int r = Integer.hashCode(schemaUrlRef);
            r = 31 * r + Integer.hashCode(typeRef);
            r = 31 * r + Arrays.hashCode(idKeyRefs);
            r = 31 * r + Arrays.hashCode(descriptionKeyRefs);
            return r;
        }
    }

    public record ResourceEntry(
            int schemaUrlRef,
            int droppedAttributesCount,
            List<AnyValue.TlvAttr> attributes,
            List<EntityRef> entityRefs) implements Entry {
        public ResourceEntry {
            attributes = List.copyOf(attributes);
            entityRefs = List.copyOf(entityRefs);
        }

        @Override
        public int kind() {
            return DICT_KIND_RESOURCE;
        }
    }

    public record ScopeEntry(
            int resourceRef,
            int nameRef,
            int versionRef,
            int schemaUrlRef,
            int droppedAttributesCount,
            List<AnyValue.TlvAttr> attributes) implements Entry {
        public ScopeEntry {
            attributes = List.copyOf(attributes);
        }

        @Override
        public int kind() {
            return DICT_KIND_SCOPE;
        }
    }

    public sealed interface AggConfig {
        int aggKind();
    }

    public record GaugeConfig() implements AggConfig {
        public static final GaugeConfig INSTANCE = new GaugeConfig();

        @Override
        public int aggKind() {
            return AGG_GAUGE;
        }
    }

    public record SumConfig() implements AggConfig {
        public static final SumConfig INSTANCE = new SumConfig();

        @Override
        public int aggKind() {
            return AGG_SUM;
        }
    }

    public record ExplicitHistogramConfig(double[] boundaries) implements AggConfig {
        public ExplicitHistogramConfig {
            boundaries = boundaries == null ? new double[0] : boundaries.clone();
        }

        @Override
        public double[] boundaries() {
            return boundaries.clone();
        }

        double[] rawBoundaries() {
            return boundaries;
        }

        @Override
        public int aggKind() {
            return AGG_EXPLICIT_HISTOGRAM;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof ExplicitHistogramConfig other && Arrays.equals(boundaries, other.boundaries);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(boundaries);
        }
    }

    public record ExponentialHistogramConfig(int maxBuckets, int maxScale, double zeroThreshold) implements AggConfig {
        @Override
        public int aggKind() {
            return AGG_EXPONENTIAL_HISTOGRAM;
        }
    }

    public record SummaryConfig(double[] quantiles) implements AggConfig {
        public SummaryConfig {
            quantiles = quantiles == null ? new double[0] : quantiles.clone();
        }

        @Override
        public double[] quantiles() {
            return quantiles.clone();
        }

        double[] rawQuantiles() {
            return quantiles;
        }

        @Override
        public int aggKind() {
            return AGG_SUMMARY;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof SummaryConfig other && Arrays.equals(quantiles, other.quantiles);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(quantiles);
        }
    }

    public record MetricRefEntry(
            int scopeRef,
            int nameRef,
            int descriptionRef,
            int unitRef,
            long startTimeUnixNano,
            int temporality,
            int aggFlags,
            AggConfig aggConfig,
            int[] allowedAttrKeyRefs,
            List<AnyValue.TlvAttr> metadataAttrs) implements Entry {
        public MetricRefEntry {
            Objects.requireNonNull(aggConfig, "aggConfig");
            allowedAttrKeyRefs = allowedAttrKeyRefs == null ? new int[0] : allowedAttrKeyRefs.clone();
            metadataAttrs = List.copyOf(metadataAttrs);
        }

        @Override
        public int[] allowedAttrKeyRefs() {
            return allowedAttrKeyRefs.clone();
        }

        int[] rawAllowedAttrKeyRefs() {
            return allowedAttrKeyRefs;
        }

        @Override
        public int kind() {
            return DICT_KIND_METRIC_REF;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof MetricRefEntry other
                    && scopeRef == other.scopeRef
                    && nameRef == other.nameRef
                    && descriptionRef == other.descriptionRef
                    && unitRef == other.unitRef
                    && startTimeUnixNano == other.startTimeUnixNano
                    && temporality == other.temporality
                    && aggFlags == other.aggFlags
                    && aggConfig.equals(other.aggConfig)
                    && Arrays.equals(allowedAttrKeyRefs, other.allowedAttrKeyRefs)
                    && metadataAttrs.equals(other.metadataAttrs);
        }

        @Override
        public int hashCode() {
            int r = Integer.hashCode(scopeRef);
            r = 31 * r + Integer.hashCode(nameRef);
            r = 31 * r + Integer.hashCode(descriptionRef);
            r = 31 * r + Integer.hashCode(unitRef);
            r = 31 * r + Long.hashCode(startTimeUnixNano);
            r = 31 * r + Integer.hashCode(temporality);
            r = 31 * r + Integer.hashCode(aggFlags);
            r = 31 * r + aggConfig.hashCode();
            r = 31 * r + Arrays.hashCode(allowedAttrKeyRefs);
            r = 31 * r + metadataAttrs.hashCode();
            return r;
        }
    }

    public record AttributeSetEntry(List<AnyValue.TlvAttr> attributes) implements Entry {
        public AttributeSetEntry {
            attributes = List.copyOf(attributes);
        }

        @Override
        public int kind() {
            return DICT_KIND_ATTRIBUTE_SET;
        }
    }

    /**
     * Result of encoding a dictionary entry into a buffer: exact {@code entryLen} and 8-byte {@code alignedLen}.
     */
    public record EncodedEntry(int entryLen, int alignedLen) {}

    /**
     * Encodes a complete Dictionary v2 entry (8-byte envelope + payload + 0..7B zero pad) into {@code seg} at {@code off}.
     * Note: writes {@code entry_len} at offset 0 as a plain little-endian int; mmap writer should write payload first
     * and publish {@code entry_len} with Release semantics.
     */
    public static EncodedEntry encodeEntry(MemorySegment seg, long off, long limit, Entry entry) {
        long payloadStart = off + DICT_ENTRY_ENVELOPE_SIZE;
        WireBuffer.checkWritable(off, DICT_ENTRY_ENVELOPE_SIZE, limit, "DictEntry.envelope");
        long end = encodePayload(seg, payloadStart, limit, entry);
        int entryLen = (int) (end - off);
        int alignedLen = alignUp(entryLen, 8);
        WireBuffer.checkWritable(off, alignedLen, limit, "DictEntry.pad");
        WireBuffer.putZeroes(seg, end, alignedLen - entryLen);
        WireBuffer.putI32(seg, off, entryLen);
        WireBuffer.putU8(seg, off + 4, entry.kind());
        WireBuffer.putU8(seg, off + 5, 0);
        WireBuffer.putU16(seg, off + 6, 0);
        return new EncodedEntry(entryLen, alignedLen);
    }

    /**
     * Encodes only the dictionary entry payload starting at {@code payloadStart} and returns the end offset.
     */
    public static long encodePayload(MemorySegment seg, long payloadStart, long limit, Entry entry) {
        long p = payloadStart;
        switch (entry) {
            case StringEntry se -> {
                int len = WireBuffer.writeUtf8(seg, p, limit, se.value());
                return p + len;
            }
            case ResourceEntry re -> {
                checkU16Count(re.attributes().size(), "Resource.attributes");
                checkU16Count(re.entityRefs().size(), "Resource.entityRefs");
                WireBuffer.checkWritable(p, 12, limit, "Resource.header");
                WireBuffer.putI32(seg, p, re.schemaUrlRef());
                WireBuffer.putI32(seg, p + 4, re.droppedAttributesCount());
                WireBuffer.putU16(seg, p + 8, re.attributes().size());
                WireBuffer.putU16(seg, p + 10, re.entityRefs().size());
                p += 12;
                for (AnyValue.TlvAttr attr : re.attributes()) {
                    p = TlvCodec.writeTlvAttr(seg, p, limit, attr);
                }
                for (EntityRef er : re.entityRefs()) {
                    int[] ids = er.idKeyRefs();
                    int[] descs = er.descriptionKeyRefs();
                    checkU16Count(ids.length, "EntityRef.idKeyRefs");
                    checkU16Count(descs.length, "EntityRef.descriptionKeyRefs");
                    WireBuffer.checkWritable(p, 12L + 4L * ((long) ids.length + (long) descs.length), limit, "EntityRef");
                    WireBuffer.putI32(seg, p, er.schemaUrlRef());
                    WireBuffer.putI32(seg, p + 4, er.typeRef());
                    WireBuffer.putU16(seg, p + 8, ids.length);
                    WireBuffer.putU16(seg, p + 10, descs.length);
                    p += 12;
                    for (int id : ids) {
                        WireBuffer.putI32(seg, p, id);
                        p += 4;
                    }
                    for (int d : descs) {
                        WireBuffer.putI32(seg, p, d);
                        p += 4;
                    }
                }
                return p;
            }
            case ScopeEntry sc -> {
                checkU16Count(sc.attributes().size(), "Scope.attributes");
                WireBuffer.checkWritable(p, 24, limit, "Scope.header");
                WireBuffer.putI32(seg, p, sc.resourceRef());
                WireBuffer.putI32(seg, p + 4, sc.nameRef());
                WireBuffer.putI32(seg, p + 8, sc.versionRef());
                WireBuffer.putI32(seg, p + 12, sc.schemaUrlRef());
                WireBuffer.putI32(seg, p + 16, sc.droppedAttributesCount());
                WireBuffer.putU16(seg, p + 20, sc.attributes().size());
                WireBuffer.putU16(seg, p + 22, 0);
                p += 24;
                for (AnyValue.TlvAttr attr : sc.attributes()) {
                    p = TlvCodec.writeTlvAttr(seg, p, limit, attr);
                }
                return p;
            }
            case MetricRefEntry mr -> {
                int[] allowed = mr.rawAllowedAttrKeyRefs();
                checkU16Count(allowed.length, "MetricRef.allowedAttrKeyRefs");
                checkU16Count(mr.metadataAttrs().size(), "MetricRef.metadataAttrs");
                WireBuffer.checkWritable(p, 32, limit, "MetricRef.header");
                WireBuffer.putI32(seg, p, mr.scopeRef());
                WireBuffer.putI32(seg, p + 4, mr.nameRef());
                WireBuffer.putI32(seg, p + 8, mr.descriptionRef());
                WireBuffer.putI32(seg, p + 12, mr.unitRef());
                WireBuffer.putI64(seg, p + 16, mr.startTimeUnixNano());
                WireBuffer.putU8(seg, p + 24, mr.aggConfig().aggKind());
                WireBuffer.putU8(seg, p + 25, mr.temporality());
                WireBuffer.putU8(seg, p + 26, mr.aggFlags());
                WireBuffer.putU8(seg, p + 27, 0);
                WireBuffer.putU16(seg, p + 28, allowed.length);
                WireBuffer.putU16(seg, p + 30, mr.metadataAttrs().size());
                p += 32;
                switch (mr.aggConfig()) {
                    case GaugeConfig _, SumConfig _ -> {
                        // 0 bytes
                    }
                    case ExplicitHistogramConfig eh -> {
                        double[] b = eh.rawBoundaries();
                        checkU16Count(b.length, "ExplicitHistogram.boundaries");
                        WireBuffer.checkWritable(p, 4L + 8L * b.length, limit, "MetricRef.ExplicitHistogram");
                        WireBuffer.putU16(seg, p, b.length);
                        WireBuffer.putU16(seg, p + 2, 0);
                        p += 4;
                        for (double v : b) {
                            WireBuffer.putF64(seg, p, v);
                            p += 8;
                        }
                    }
                    case ExponentialHistogramConfig ex -> {
                        WireBuffer.checkWritable(p, 16, limit, "MetricRef.ExponentialHistogram");
                        WireBuffer.putI32(seg, p, ex.maxBuckets());
                        WireBuffer.putI32(seg, p + 4, ex.maxScale());
                        WireBuffer.putF64(seg, p + 8, ex.zeroThreshold());
                        p += 16;
                    }
                    case SummaryConfig su -> {
                        double[] q = su.rawQuantiles();
                        checkU16Count(q.length, "Summary.quantiles");
                        WireBuffer.checkWritable(p, 4L + 8L * q.length, limit, "MetricRef.Summary");
                        WireBuffer.putU16(seg, p, q.length);
                        WireBuffer.putU16(seg, p + 2, 0);
                        p += 4;
                        for (double v : q) {
                            WireBuffer.putF64(seg, p, v);
                            p += 8;
                        }
                    }
                }
                WireBuffer.checkWritable(p, 4L * allowed.length, limit, "MetricRef.allowedAttrKeyRefs");
                for (int k : allowed) {
                    WireBuffer.putI32(seg, p, k);
                    p += 4;
                }
                for (AnyValue.TlvAttr meta : mr.metadataAttrs()) {
                    p = TlvCodec.writeTlvAttr(seg, p, limit, meta);
                }
                return p;
            }
            case AttributeSetEntry as -> {
                checkU16Count(as.attributes().size(), "AttributeSet.attributes");
                WireBuffer.checkWritable(p, 4, limit, "AttributeSet.header");
                WireBuffer.putU16(seg, p, as.attributes().size());
                WireBuffer.putU16(seg, p + 2, 0);
                p += 4;
                for (AnyValue.TlvAttr attr : as.attributes()) {
                    p = TlvCodec.writeTlvAttr(seg, p, limit, attr);
                }
                return p;
            }
        }
    }

    /**
     * Decodes a Dictionary v2 entry starting at envelope offset {@code off} within {@code [off, limit)}.
     */
    public static Entry decodeEntry(MemorySegment seg, long off, long limit) {
        WireBuffer.checkRemaining(off, DICT_ENTRY_ENVELOPE_SIZE, limit, "DictEntry.envelope");
        int entryLen = WireBuffer.getI32(seg, off);
        if (entryLen < DICT_ENTRY_ENVELOPE_SIZE) {
            throw new WireException(WireException.Code.INVALID_DICTIONARY_REF, "entry_len < 8: " + entryLen);
        }
        WireBuffer.checkRemaining(off, entryLen, limit, "DictEntry.body");
        int kind = WireBuffer.getU8(seg, off + 4);
        int flags = WireBuffer.getU8(seg, off + 5);
        int reserved = WireBuffer.getU16(seg, off + 6);
        if (flags != 0 || reserved != 0) {
            throw new WireException(WireException.Code.INVALID_FLAGS, "Non-zero dict entry flags/reserved");
        }
        return decodePayload(seg, kind, off + DICT_ENTRY_ENVELOPE_SIZE, off + entryLen);
    }

    public static Entry decodePayload(MemorySegment seg, int kind, long payloadStart, long payloadEnd) {
        WireBuffer.Cursor cur = new WireBuffer.Cursor(payloadStart, payloadEnd);
        Entry result = switch (kind) {
            case DICT_KIND_STRING -> {
                int len = (int) cur.remaining();
                String s = WireBuffer.decodeUtf8(seg, cur.pos, len);
                cur.pos += len;
                yield new StringEntry(s);
            }
            case DICT_KIND_RESOURCE -> {
                cur.require(12, "Resource.header");
                int schemaRef = WireBuffer.getI32(seg, cur.pos);
                int dropped = WireBuffer.getI32(seg, cur.pos + 4);
                int attrCount = WireBuffer.getU16(seg, cur.pos + 8);
                int entityCount = WireBuffer.getU16(seg, cur.pos + 10);
                cur.pos += 12;
                List<AnyValue.TlvAttr> attrs = new ArrayList<>(Math.min(attrCount, 32));
                for (int i = 0; i < attrCount; i++) {
                    attrs.add(TlvCodec.readTlvAttr(seg, cur));
                }
                List<EntityRef> entities = new ArrayList<>(Math.min(entityCount, 8));
                for (int i = 0; i < entityCount; i++) {
                    cur.require(12, "EntityRef.header");
                    int eSchema = WireBuffer.getI32(seg, cur.pos);
                    int eType = WireBuffer.getI32(seg, cur.pos + 4);
                    int idCount = WireBuffer.getU16(seg, cur.pos + 8);
                    int descCount = WireBuffer.getU16(seg, cur.pos + 10);
                    cur.pos += 12;
                    cur.require(4L * (idCount + descCount), "EntityRef.keys");
                    int[] ids = new int[idCount];
                    for (int j = 0; j < idCount; j++) {
                        ids[j] = WireBuffer.getI32(seg, cur.pos);
                        cur.pos += 4;
                    }
                    int[] descs = new int[descCount];
                    for (int j = 0; j < descCount; j++) {
                        descs[j] = WireBuffer.getI32(seg, cur.pos);
                        cur.pos += 4;
                    }
                    entities.add(new EntityRef(eSchema, eType, ids, descs));
                }
                yield new ResourceEntry(schemaRef, dropped, attrs, entities);
            }
            case DICT_KIND_SCOPE -> {
                cur.require(24, "Scope.header");
                int resRef = WireBuffer.getI32(seg, cur.pos);
                int nameRef = WireBuffer.getI32(seg, cur.pos + 4);
                int verRef = WireBuffer.getI32(seg, cur.pos + 8);
                int schemaRef = WireBuffer.getI32(seg, cur.pos + 12);
                int dropped = WireBuffer.getI32(seg, cur.pos + 16);
                int attrCount = WireBuffer.getU16(seg, cur.pos + 20);
                int reserved = WireBuffer.getU16(seg, cur.pos + 22);
                if (reserved != 0) {
                    throw new WireException(WireException.Code.INVALID_FLAGS, "Scope reserved != 0");
                }
                cur.pos += 24;
                List<AnyValue.TlvAttr> attrs = new ArrayList<>(Math.min(attrCount, 32));
                for (int i = 0; i < attrCount; i++) {
                    attrs.add(TlvCodec.readTlvAttr(seg, cur));
                }
                yield new ScopeEntry(resRef, nameRef, verRef, schemaRef, dropped, attrs);
            }
            case DICT_KIND_METRIC_REF -> {
                cur.require(32, "MetricRef.header");
                int scopeRef = WireBuffer.getI32(seg, cur.pos);
                int nameRef = WireBuffer.getI32(seg, cur.pos + 4);
                int descRef = WireBuffer.getI32(seg, cur.pos + 8);
                int unitRef = WireBuffer.getI32(seg, cur.pos + 12);
                long startTs = WireBuffer.getI64(seg, cur.pos + 16);
                int aggKind = WireBuffer.getU8(seg, cur.pos + 24);
                int temporality = WireBuffer.getU8(seg, cur.pos + 25);
                int aggFlags = WireBuffer.getU8(seg, cur.pos + 26);
                int reserved0 = WireBuffer.getU8(seg, cur.pos + 27);
                int allowedCount = WireBuffer.getU16(seg, cur.pos + 28);
                int metaCount = WireBuffer.getU16(seg, cur.pos + 30);
                if (reserved0 != 0 || (aggFlags & ~0x03) != 0) {
                    throw new WireException(WireException.Code.INVALID_FLAGS, "MetricRef reserved/aggFlags invalid");
                }
                cur.pos += 32;
                AggConfig aggConfig = switch (aggKind) {
                    case AGG_GAUGE -> GaugeConfig.INSTANCE;
                    case AGG_SUM -> SumConfig.INSTANCE;
                    case AGG_EXPLICIT_HISTOGRAM -> {
                        cur.require(4, "ExplicitHistogram.header");
                        int bCount = WireBuffer.getU16(seg, cur.pos);
                        int res = WireBuffer.getU16(seg, cur.pos + 2);
                        if (res != 0) {
                            throw new WireException(WireException.Code.INVALID_FLAGS, "ExplicitHistogram reserved != 0");
                        }
                        cur.pos += 4;
                        cur.require(8L * bCount, "ExplicitHistogram.boundaries");
                        double[] bounds = new double[bCount];
                        for (int i = 0; i < bCount; i++) {
                            bounds[i] = WireBuffer.getF64(seg, cur.pos);
                            cur.pos += 8;
                        }
                        yield new ExplicitHistogramConfig(bounds);
                    }
                    case AGG_EXPONENTIAL_HISTOGRAM -> {
                        cur.require(16, "ExponentialHistogram.config");
                        int maxBuckets = WireBuffer.getI32(seg, cur.pos);
                        int maxScale = WireBuffer.getI32(seg, cur.pos + 4);
                        double zeroThreshold = WireBuffer.getF64(seg, cur.pos + 8);
                        cur.pos += 16;
                        yield new ExponentialHistogramConfig(maxBuckets, maxScale, zeroThreshold);
                    }
                    case AGG_SUMMARY -> {
                        cur.require(4, "Summary.header");
                        int qCount = WireBuffer.getU16(seg, cur.pos);
                        int res = WireBuffer.getU16(seg, cur.pos + 2);
                        if (res != 0) {
                            throw new WireException(WireException.Code.INVALID_FLAGS, "Summary reserved != 0");
                        }
                        cur.pos += 4;
                        cur.require(8L * qCount, "Summary.quantiles");
                        double[] quantiles = new double[qCount];
                        for (int i = 0; i < qCount; i++) {
                            quantiles[i] = WireBuffer.getF64(seg, cur.pos);
                            cur.pos += 8;
                        }
                        yield new SummaryConfig(quantiles);
                    }
                    default -> throw new WireException(WireException.Code.INVALID_DICTIONARY_KIND, "Unknown agg_kind: " + aggKind);
                };
                cur.require(4L * allowedCount, "MetricRef.allowedAttrKeyRefs");
                int[] allowed = new int[allowedCount];
                for (int i = 0; i < allowedCount; i++) {
                    allowed[i] = WireBuffer.getI32(seg, cur.pos);
                    cur.pos += 4;
                }
                List<AnyValue.TlvAttr> meta = new ArrayList<>(Math.min(metaCount, 16));
                for (int i = 0; i < metaCount; i++) {
                    meta.add(TlvCodec.readTlvAttr(seg, cur));
                }
                yield new MetricRefEntry(scopeRef, nameRef, descRef, unitRef, startTs, temporality, aggFlags, aggConfig, allowed, meta);
            }
            case DICT_KIND_ATTRIBUTE_SET -> {
                cur.require(4, "AttributeSet.header");
                int attrCount = WireBuffer.getU16(seg, cur.pos);
                int reserved = WireBuffer.getU16(seg, cur.pos + 2);
                if (reserved != 0) {
                    throw new WireException(WireException.Code.INVALID_FLAGS, "AttributeSet reserved != 0");
                }
                cur.pos += 4;
                List<AnyValue.TlvAttr> attrs = new ArrayList<>(Math.min(attrCount, 32));
                for (int i = 0; i < attrCount; i++) {
                    attrs.add(TlvCodec.readTlvAttr(seg, cur));
                }
                yield new AttributeSetEntry(attrs);
            }
            default -> throw new WireException(WireException.Code.INVALID_DICTIONARY_KIND, "Unknown dict entry kind: " + kind);
        };
        if (cur.pos != payloadEnd) {
            throw new WireException(WireException.Code.INVALID_DICTIONARY_REF,
                    "Trailing bytes in dict entry: read " + (cur.pos - payloadStart) + ", expected " + (payloadEnd - payloadStart));
        }
        return result;
    }

    private static void checkU16Count(int count, String what) {
        if (count < 0 || count > 0xFFFF) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, what + " count exceeds 65535: " + count);
        }
    }

    /**
     * Computes exact unpadded payload size in bytes for pre-checking capacity.
     */
    public static int estimatePayloadSize(Entry entry) {
        try {
            return switch (entry) {
                case StringEntry se -> WireBuffer.utf8Length(se.value());
                case ResourceEntry re -> {
                    checkU16Count(re.attributes().size(), "Resource.attributes");
                    checkU16Count(re.entityRefs().size(), "Resource.entityRefs");
                    int s = 12;
                    for (AnyValue.TlvAttr a : re.attributes()) {
                        s = Math.addExact(s, TlvCodec.encodedSize(a));
                    }
                    for (EntityRef er : re.entityRefs()) {
                        int[] ids = er.idKeyRefs();
                        int[] descs = er.descriptionKeyRefs();
                        checkU16Count(ids.length, "EntityRef.idKeyRefs");
                        checkU16Count(descs.length, "EntityRef.descriptionKeyRefs");
                        int keysBytes = Math.multiplyExact(4, Math.addExact(ids.length, descs.length));
                        s = Math.addExact(s, Math.addExact(12, keysBytes));
                    }
                    yield s;
                }
                case ScopeEntry sc -> {
                    checkU16Count(sc.attributes().size(), "Scope.attributes");
                    int s = 24;
                    for (AnyValue.TlvAttr a : sc.attributes()) {
                        s = Math.addExact(s, TlvCodec.encodedSize(a));
                    }
                    yield s;
                }
                case MetricRefEntry mr -> {
                    int[] allowed = mr.rawAllowedAttrKeyRefs();
                    checkU16Count(allowed.length, "MetricRef.allowedAttrKeyRefs");
                    checkU16Count(mr.metadataAttrs().size(), "MetricRef.metadataAttrs");
                    int s = 32;
                    int aggBytes = switch (mr.aggConfig()) {
                        case GaugeConfig _, SumConfig _ -> 0;
                        case ExplicitHistogramConfig eh -> {
                            int len = eh.rawBoundaries().length;
                            checkU16Count(len, "ExplicitHistogram.boundaries");
                            yield Math.addExact(4, Math.multiplyExact(8, len));
                        }
                        case ExponentialHistogramConfig _ -> 16;
                        case SummaryConfig su -> {
                            int len = su.rawQuantiles().length;
                            checkU16Count(len, "Summary.quantiles");
                            yield Math.addExact(4, Math.multiplyExact(8, len));
                        }
                    };
                    s = Math.addExact(s, aggBytes);
                    s = Math.addExact(s, Math.multiplyExact(4, allowed.length));
                    for (AnyValue.TlvAttr a : mr.metadataAttrs()) {
                        s = Math.addExact(s, TlvCodec.encodedSize(a));
                    }
                    yield s;
                }
                case AttributeSetEntry as -> {
                    checkU16Count(as.attributes().size(), "AttributeSet.attributes");
                    int s = 4;
                    for (AnyValue.TlvAttr a : as.attributes()) {
                        s = Math.addExact(s, TlvCodec.encodedSize(a));
                    }
                    yield s;
                }
            };
        } catch (ArithmeticException overflow) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Dictionary payload size overflow");
        }
    }
}
