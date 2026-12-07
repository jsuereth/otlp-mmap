package io.opentelemetry.mmap.otel;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.TracerBuilder;
import io.opentelemetry.api.trace.TracerProvider;
import io.opentelemetry.context.Context;
import io.opentelemetry.mmap.transport.DictionaryStore;
import io.opentelemetry.mmap.transport.MmapConfig;
import io.opentelemetry.mmap.transport.MmapFile;
import io.opentelemetry.mmap.wire.AnyValue;
import io.opentelemetry.mmap.wire.Codec01;
import io.opentelemetry.mmap.wire.DictionaryCodec;
import io.opentelemetry.mmap.wire.SpanContextData;
import io.opentelemetry.mmap.wire.TlvCodec;
import io.opentelemetry.mmap.wire.WireBuffer;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * OpenTelemetry {@link TracerProvider} backed by OTLP-MMAP v2 crash-immediate Codec {@code 0x01} SpanEvents.
 */
public final class MmapTracerProvider implements TracerProvider {

    private final MmapFile mmapFile;
    private final int resourceRef;
    private final ConcurrentHashMap<ScopeKey, MmapTracer> tracers = new ConcurrentHashMap<>();
    private final ThreadLocal<MmapSpanBuilder> localSpanBuilder =
            ThreadLocal.withInitial(() -> new MmapSpanBuilder(Thread.currentThread()));

    MmapTracerProvider(MmapFile mmapFile, int resourceRef) {
        this.mmapFile = mmapFile;
        this.resourceRef = resourceRef;
    }

    @Override
    public Tracer get(String instrumentationScopeName) {
        return tracerBuilder(instrumentationScopeName).build();
    }

    @Override
    public Tracer get(String instrumentationScopeName, String instrumentationScopeVersion) {
        return tracerBuilder(instrumentationScopeName)
                .setInstrumentationVersion(instrumentationScopeVersion)
                .build();
    }

    @Override
    public TracerBuilder tracerBuilder(String instrumentationScopeName) {
        String name = (instrumentationScopeName == null || instrumentationScopeName.isEmpty())
                ? "unknown"
                : instrumentationScopeName;
        return new MmapTracerBuilder(name);
    }

    private record ScopeKey(String name, String version, String schemaUrl) {}

    private final class MmapTracerBuilder implements TracerBuilder {
        private final String name;
        private String version = "";
        private String schemaUrl = "";

        MmapTracerBuilder(String name) {
            this.name = name;
        }

        @Override
        public TracerBuilder setSchemaUrl(String schemaUrl) {
            this.schemaUrl = schemaUrl == null ? "" : schemaUrl;
            return this;
        }

        @Override
        public TracerBuilder setInstrumentationVersion(String instrumentationScopeVersion) {
            this.version = instrumentationScopeVersion == null ? "" : instrumentationScopeVersion;
            return this;
        }

        @Override
        public Tracer build() {
            ScopeKey key = new ScopeKey(name, version, schemaUrl);
            return tracers.computeIfAbsent(key, k -> {
                DictionaryStore dict = mmapFile.dictionary();
                int nameRef = dict.internString(k.name());
                int verRef = dict.internString(k.version());
                int schemaRef = dict.internString(k.schemaUrl());
                int scopeRef = dict.internScope(
                        new DictionaryCodec.ScopeEntry(resourceRef, nameRef, verRef, schemaRef, 0, List.of()));
                return new MmapTracer(scopeRef);
            });
        }
    }

    private final class MmapTracer implements Tracer {
        private final int scopeRef;

        MmapTracer(int scopeRef) {
            this.scopeRef = scopeRef;
        }

        @Override
        public SpanBuilder spanBuilder(String spanName) {
            String n = spanName == null ? "" : spanName;
            if (!Thread.currentThread().isVirtual()) {
                MmapSpanBuilder b = localSpanBuilder.get();
                if (!b.inUse) {
                    b.reset(scopeRef, n);
                    return b;
                }
            }
            return new MmapSpanBuilder(scopeRef, n);
        }
    }

    private final class MmapSpanBuilder implements SpanBuilder {
        private final Thread ownerThread; // non-null only for thread-local pooled builder
        private boolean inUse;
        private int scopeRef;
        private String name;
        private Context parentContext;
        private boolean noParent = false;
        private SpanKind spanKind = SpanKind.INTERNAL;
        private long startTimeNanos = 0L;

        // 4 inline attribute slots (zero ArrayList/TlvAttr/AnyValue allocation on common 0..4-attr spans)
        private int inlineCount = 0;
        private int k0, k1, k2, k3;
        private byte t0, t1, t2, t3;
        private String o0, o1, o2, o3;
        private long v0, v1, v2, v3;
        private List<AnyValue.TlvAttr> extraAttrs;
        private List<Codec01.LinkRecord> links;

        MmapSpanBuilder(Thread ownerThread) {
            this.ownerThread = ownerThread;
            this.inUse = false;
        }

        MmapSpanBuilder(int scopeRef, String name) {
            this.ownerThread = null;
            this.inUse = true;
            this.scopeRef = scopeRef;
            this.name = name;
        }

        void reset(int scopeRef, String name) {
            this.inUse = true;
            this.scopeRef = scopeRef;
            this.name = name;
            this.parentContext = null;
            this.noParent = false;
            this.spanKind = SpanKind.INTERNAL;
            this.startTimeNanos = 0L;
            this.inlineCount = 0;
        }

        private void releaseIfPooled() {
            if (ownerThread == Thread.currentThread()) {
                this.name = null;
                this.parentContext = null;
                this.o0 = null;
                this.o1 = null;
                this.o2 = null;
                this.o3 = null;
                this.extraAttrs = null;
                this.links = null;
                this.inlineCount = 0;
                this.inUse = false;
            }
        }

        @Override
        public SpanBuilder setParent(Context context) {
            this.parentContext = context;
            this.noParent = false;
            return this;
        }

        @Override
        public SpanBuilder setNoParent() {
            this.noParent = true;
            this.parentContext = null;
            return this;
        }

        @Override
        public SpanBuilder addLink(SpanContext spanContext) {
            return addLink(spanContext, Attributes.empty());
        }

        @Override
        public SpanBuilder addLink(SpanContext spanContext, Attributes linkAttrs) {
            if (spanContext != null && spanContext.isValid()) {
                int flags = Byte.toUnsignedInt(spanContext.getTraceFlags().asByte()) | 0x100
                        | (spanContext.isRemote() ? 0x200 : 0);
                String ts = OtelConverters.formatTraceState(spanContext.getTraceState());
                if (links == null) {
                    links = new ArrayList<>(2);
                }
                links.add(new Codec01.LinkRecord(
                        spanContext.getTraceIdBytes(),
                        spanContext.getSpanIdBytes(),
                        flags,
                        0,
                        ts == null ? "" : ts,
                        OtelConverters.toTlvAttrs(mmapFile.dictionary(), linkAttrs)));
            }
            return this;
        }

        @Override
        public SpanBuilder setAttribute(String key, String value) {
            if (key != null && !key.isEmpty() && value != null) {
                addInlineAttr(mmapFile.dictionary().internString(key), TlvCodec.INLINE_STRING, value, 0L);
            }
            return this;
        }

        @Override
        public SpanBuilder setAttribute(String key, long value) {
            if (key != null && !key.isEmpty()) {
                addInlineAttr(mmapFile.dictionary().internString(key), TlvCodec.INLINE_LONG, null, value);
            }
            return this;
        }

        @Override
        public SpanBuilder setAttribute(String key, double value) {
            if (key != null && !key.isEmpty()) {
                addInlineAttr(mmapFile.dictionary().internString(key), TlvCodec.INLINE_DOUBLE, null, Double.doubleToRawLongBits(value));
            }
            return this;
        }

        @Override
        public SpanBuilder setAttribute(String key, boolean value) {
            if (key != null && !key.isEmpty()) {
                addInlineAttr(mmapFile.dictionary().internString(key), TlvCodec.INLINE_BOOL, null, value ? 1L : 0L);
            }
            return this;
        }

        @Override
        public <T> SpanBuilder setAttribute(AttributeKey<T> key, T value) {
            if (key == null || key.getKey().isEmpty() || value == null) {
                return this;
            }
            int keyRef = mmapFile.dictionary().internString(key.getKey());
            switch (key.getType()) {
                case STRING -> addInlineAttr(keyRef, TlvCodec.INLINE_STRING, (String) value, 0L);
                case LONG -> addInlineAttr(keyRef, TlvCodec.INLINE_LONG, null, ((Long) value).longValue());
                case DOUBLE -> addInlineAttr(keyRef, TlvCodec.INLINE_DOUBLE, null, Double.doubleToRawLongBits(((Double) value).doubleValue()));
                case BOOLEAN -> addInlineAttr(keyRef, TlvCodec.INLINE_BOOL, null, ((Boolean) value).booleanValue() ? 1L : 0L);
                default -> addExtraAttr(keyRef, OtelConverters.attributeToAnyValue(key, value));
            }
            return this;
        }

        private void addInlineAttr(int keyRef, byte type, String strVal, long longVal) {
            switch (inlineCount) {
                case 0 -> { k0 = keyRef; t0 = type; o0 = strVal; v0 = longVal; inlineCount = 1; }
                case 1 -> { k1 = keyRef; t1 = type; o1 = strVal; v1 = longVal; inlineCount = 2; }
                case 2 -> { k2 = keyRef; t2 = type; o2 = strVal; v2 = longVal; inlineCount = 3; }
                case 3 -> { k3 = keyRef; t3 = type; o3 = strVal; v3 = longVal; inlineCount = 4; }
                default -> addExtraAttr(keyRef, inlineToAnyValue(type, strVal, longVal));
            }
        }

        private void addExtraAttr(int keyRef, AnyValue val) {
            if (extraAttrs == null) {
                extraAttrs = new ArrayList<>(4);
            }
            extraAttrs.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(keyRef), val));
        }

        private List<AnyValue.TlvAttr> materializeAllAttrs() {
            int total = inlineCount + (extraAttrs != null ? extraAttrs.size() : 0);
            List<AnyValue.TlvAttr> out = new ArrayList<>(total);
            if (inlineCount > 0) out.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(k0), inlineToAnyValue(t0, o0, v0)));
            if (inlineCount > 1) out.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(k1), inlineToAnyValue(t1, o1, v1)));
            if (inlineCount > 2) out.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(k2), inlineToAnyValue(t2, o2, v2)));
            if (inlineCount > 3) out.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(k3), inlineToAnyValue(t3, o3, v3)));
            if (extraAttrs != null) {
                out.addAll(extraAttrs);
            }
            return out;
        }

        @Override
        public SpanBuilder setSpanKind(SpanKind spanKind) {
            if (spanKind != null) {
                this.spanKind = spanKind;
            }
            return this;
        }

        @Override
        public SpanBuilder setStartTimestamp(long startTimestamp, TimeUnit unit) {
            if (startTimestamp >= 0 && unit != null) {
                this.startTimeNanos = unit.toNanos(startTimestamp);
            }
            return this;
        }

        @Override
        public Span startSpan() {
            try {
                if (!noParent && parentContext == null) {
                    Context ctx = Context.current();
                    if (ctx == Context.root() && extraAttrs == null && links == null && inlineCount == 0) {
                        ThreadLocalRandom rng = ThreadLocalRandom.current();
                        long hi = rng.nextLong();
                        long lo = rng.nextLong();
                        if (hi == 0L && lo == 0L) lo = nonZeroLong(rng);
                        long sid = rng.nextLong();
                        if (sid == 0L) sid = nonZeroLong(rng);
                        long startNs = startTimeNanos != 0L ? startTimeNanos : MmapConfig.currentEpochNanos();
                        int maxPayload = mmapFile.tracesLane().maxPayloadSize();
                        if (50 + WireBuffer.utf8Length(name) <= maxPayload) {
                            mmapFile.tracesLane().writeStartSpanNoAttrsFast(
                                    scopeRef, hi, lo, sid, startNs,
                                    OtelConverters.toWireSpanKind(spanKind),
                                    OtelConverters.SPAN_FLAG_SAMPLED_LOCAL,
                                    false, 0L, name, null);
                            return new MmapSpan(MmapTracerProvider.this, scopeRef, hi, lo, sid, TraceState.getDefault());
                        }
                    }
                }
                return startSpanGeneral();
            } finally {
                releaseIfPooled();
            }
        }

        private static long nonZeroLong(ThreadLocalRandom rng) {
            long v;
            do {
                v = rng.nextLong();
            } while (v == 0L);
            return v;
        }

        private Span startSpanGeneral() {
            long traceIdHi = 0L;
            long traceIdLo = 0L;
            long parentSpanId = 0L;
            boolean hasParent = false;
            TraceState traceState = TraceState.getDefault();

            if (!noParent) {
                Context ctx = parentContext != null ? parentContext : Context.current();
                if (ctx != Context.root()) {
                    Span parentSpan = Span.fromContextOrNull(ctx);
                    if (parentSpan instanceof MmapSpan mp) {
                        traceIdHi = mp.traceIdHi;
                        traceIdLo = mp.traceIdLo;
                        parentSpanId = mp.spanId;
                        hasParent = true;
                        traceState = mp.traceState;
                    } else if (parentSpan != null) {
                        SpanContext psc = parentSpan.getSpanContext();
                        if (psc.isValid()) {
                            byte[] pt = psc.getTraceIdBytes();
                            byte[] ps = psc.getSpanIdBytes();
                            traceIdHi = OtelConverters.getBigEndianLong(pt, 0);
                            traceIdLo = OtelConverters.getBigEndianLong(pt, 8);
                            parentSpanId = OtelConverters.getBigEndianLong(ps, 0);
                            hasParent = true;
                            traceState = psc.getTraceState();
                        }
                    }
                }
            }

            ThreadLocalRandom rng = ThreadLocalRandom.current();
            if (!hasParent) {
                traceIdHi = rng.nextLong();
                traceIdLo = rng.nextLong();
                if (traceIdHi == 0L && traceIdLo == 0L) traceIdLo = nonZeroLong(rng);
            }
            long spanId = rng.nextLong();
            if (spanId == 0L) spanId = nonZeroLong(rng);

            String traceStateStr = OtelConverters.formatTraceState(traceState);
            long startNs = startTimeNanos != 0L ? startTimeNanos : MmapConfig.currentEpochNanos();
            int wireKind = OtelConverters.toWireSpanKind(spanKind);

            int maxPayload = mmapFile.tracesLane().maxPayloadSize();
            int baseSize = 48
                    + (hasParent ? 8 : 0)
                    + 2 + WireBuffer.utf8Length(name)
                    + (traceStateStr != null ? 2 + WireBuffer.utf8Length(traceStateStr) : 0);

            if (extraAttrs == null && links == null) {
                int inlineSize = 0;
                if (inlineCount > 0) inlineSize += TlvCodec.encodedInlineAttrSize(t0, o0, v0);
                if (inlineCount > 1) inlineSize += TlvCodec.encodedInlineAttrSize(t1, o1, v1);
                if (inlineCount > 2) inlineSize += TlvCodec.encodedInlineAttrSize(t2, o2, v2);
                if (inlineCount > 3) inlineSize += TlvCodec.encodedInlineAttrSize(t3, o3, v3);

                if (baseSize + inlineSize <= maxPayload) {
                    mmapFile.tracesLane().writeStartSpanInlineFast(
                            scopeRef, traceIdHi, traceIdLo, spanId, startNs,
                            wireKind, OtelConverters.SPAN_FLAG_SAMPLED_LOCAL,
                            hasParent, parentSpanId, name, traceStateStr,
                            inlineCount,
                            k0, t0, o0, v0,
                            k1, t1, o1, v1,
                            k2, t2, o2, v2,
                            k3, t3, o3, v3);
                    return new MmapSpan(MmapTracerProvider.this, scopeRef, traceIdHi, traceIdLo, spanId, traceState);
                }
            }

            return startSpanSlow(traceIdHi, traceIdLo, spanId, hasParent, parentSpanId,
                    traceState, traceStateStr, startNs, wireKind, baseSize, maxPayload);
        }

        private Span startSpanSlow(
                long traceIdHi, long traceIdLo, long spanId, boolean hasParent, long parentSpanId,
                TraceState traceState, String traceStateStr, long startNs, int wireKind, int baseSize, int maxPayload) {
            byte[] traceIdBytes = new byte[16];
            OtelConverters.putBigEndianLong(traceIdBytes, 0, traceIdHi);
            OtelConverters.putBigEndianLong(traceIdBytes, 8, traceIdLo);
            byte[] spanIdBytes = new byte[8];
            OtelConverters.putBigEndianLong(spanIdBytes, 0, spanId);
            byte[] parentBytes = null;
            if (hasParent) {
                parentBytes = new byte[8];
                OtelConverters.putBigEndianLong(parentBytes, 0, parentSpanId);
            }

            List<AnyValue.TlvAttr> allAttrs = (inlineCount == 0 && extraAttrs == null)
                    ? List.of()
                    : materializeAllAttrs();

            List<AnyValue.TlvAttr> firstBatch = allAttrs.isEmpty() ? List.of() : new ArrayList<>(allAttrs.size());
            int idx = 0;
            int used = baseSize;
            while (idx < allAttrs.size()) {
                AnyValue.TlvAttr attr = allAttrs.get(idx);
                int sz = TlvCodec.encodedSize(attr);
                if (used + sz > maxPayload) {
                    break;
                }
                firstBatch.add(attr);
                used += sz;
                idx++;
            }

            mmapFile.writeSpanEvent(new Codec01.StartSpan(
                    scopeRef, traceIdBytes, spanIdBytes, startNs,
                    wireKind, OtelConverters.SPAN_FLAG_SAMPLED_LOCAL,
                    parentBytes, 0, name, traceStateStr, firstBatch));

            if (idx < allAttrs.size()) {
                emitSplitAttributes(scopeRef, traceIdBytes, spanIdBytes, allAttrs.subList(idx, allAttrs.size()));
            }
            if (links != null && !links.isEmpty()) {
                emitSplitLinks(scopeRef, traceIdBytes, spanIdBytes, links);
            }

            return new MmapSpan(MmapTracerProvider.this, scopeRef, traceIdHi, traceIdLo, spanId, traceState);
        }
    }

    static AnyValue inlineToAnyValue(byte type, String strVal, long longVal) {
        return switch (type) {
            case TlvCodec.INLINE_STRING -> AnyValue.ofString(strVal);
            case TlvCodec.INLINE_LONG -> AnyValue.ofLong(longVal);
            case TlvCodec.INLINE_DOUBLE -> AnyValue.ofDouble(Double.longBitsToDouble(longVal));
            case TlvCodec.INLINE_BOOL -> AnyValue.ofBoolean(longVal != 0L);
            default -> AnyValue.Empty.INSTANCE;
        };
    }

    private void emitSplitAttributes(int scopeRef, byte[] traceId, byte[] spanId, List<AnyValue.TlvAttr> attrs) {
        int maxPayload = mmapFile.tracesLane().maxPayloadSize();
        int idx = 0;
        while (idx < attrs.size()) {
            List<AnyValue.TlvAttr> chunk = new ArrayList<>();
            int used = 40; // SpanEvent common header
            while (idx < attrs.size()) {
                AnyValue.TlvAttr attr = attrs.get(idx);
                int sz = TlvCodec.encodedSize(attr);
                if (used + sz > maxPayload) {
                    if (chunk.isEmpty()) {
                        // Single attribute exceeds maxPayload: drop per security boundary (never spill to dict!)
                        mmapFile.tracesLane().recordDrop(used + sz);
                        idx++;
                    }
                    break;
                }
                chunk.add(attr);
                used += sz;
                idx++;
            }
            if (!chunk.isEmpty()) {
                mmapFile.writeSpanEvent(new Codec01.UpdateAttributes(scopeRef, traceId, spanId, 0, chunk));
            }
        }
    }

    private void emitSplitLinks(int scopeRef, byte[] traceId, byte[] spanId, List<Codec01.LinkRecord> links) {
        int maxPayload = mmapFile.tracesLane().maxPayloadSize();
        int idx = 0;
        while (idx < links.size()) {
            List<Codec01.LinkRecord> chunk = new ArrayList<>();
            int used = 40;
            while (idx < links.size()) {
                Codec01.LinkRecord lr = links.get(idx);
                int sz = 36 + WireBuffer.utf8Length(lr.traceState());
                for (AnyValue.TlvAttr a : lr.attributes()) {
                    sz += TlvCodec.encodedSize(a);
                }
                if (used + sz > maxPayload) {
                    if (chunk.isEmpty()) {
                        mmapFile.tracesLane().recordDrop(used + sz);
                        idx++;
                    }
                    break;
                }
                chunk.add(lr);
                used += sz;
                idx++;
            }
            if (!chunk.isEmpty()) {
                mmapFile.writeSpanEvent(new Codec01.AddLink(scopeRef, traceId, spanId, chunk));
            }
        }
    }

    static final class MmapSpan implements Span {

        private static final VarHandle ENDED_VH;

        static {
            try {
                ENDED_VH = MethodHandles.lookup().findVarHandle(MmapSpan.class, "ended", int.class);
            } catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }

        private final MmapTracerProvider provider;
        private final int scopeRef;
        final long traceIdHi;
        final long traceIdLo;
        final long spanId;
        final TraceState traceState;

        @SuppressWarnings("unused") // accessed via ENDED_VH
        private volatile int ended = 0;
        private volatile int statusCode = 0; // 0=UNSET, 1=OK, 2=ERROR
        private volatile String statusMessage = null;
        private MmapSpanContext cachedSpanContext;

        MmapSpan(MmapTracerProvider provider, int scopeRef, long traceIdHi, long traceIdLo, long spanId, TraceState traceState) {
            this.provider = provider;
            this.scopeRef = scopeRef;
            this.traceIdHi = traceIdHi;
            this.traceIdLo = traceIdLo;
            this.spanId = spanId;
            this.traceState = traceState;
        }

        byte[] traceIdBytes() {
            byte[] out = new byte[16];
            OtelConverters.putBigEndianLong(out, 0, traceIdHi);
            OtelConverters.putBigEndianLong(out, 8, traceIdLo);
            return out;
        }

        byte[] spanIdBytes() {
            byte[] out = new byte[8];
            OtelConverters.putBigEndianLong(out, 0, spanId);
            return out;
        }

        SpanContextData toSpanContextData() {
            return new SpanContextData(traceIdBytes(), spanIdBytes(), OtelConverters.SPAN_FLAG_SAMPLED_LOCAL);
        }

        private void emitSingleInlineAttr(int keyRef, byte type, String strVal, long longVal) {
            int maxPayload = provider.mmapFile.tracesLane().maxPayloadSize();
            int size = 40 + TlvCodec.encodedInlineAttrSize(type, strVal, longVal);
            if (size > maxPayload) {
                provider.mmapFile.tracesLane().recordDrop(size);
                return;
            }
            provider.mmapFile.tracesLane().writeUpdateSingleAttrFast(
                    scopeRef, traceIdHi, traceIdLo, spanId, keyRef, type, strVal, longVal);
        }

        @Override
        public Span setAttribute(String key, String value) {
            if (ended != 0 || key == null || key.isEmpty() || value == null) {
                return this;
            }
            emitSingleInlineAttr(provider.mmapFile.dictionary().internString(key), TlvCodec.INLINE_STRING, value, 0L);
            return this;
        }

        @Override
        public Span setAttribute(String key, long value) {
            if (ended != 0 || key == null || key.isEmpty()) {
                return this;
            }
            emitSingleInlineAttr(provider.mmapFile.dictionary().internString(key), TlvCodec.INLINE_LONG, null, value);
            return this;
        }

        @Override
        public Span setAttribute(String key, double value) {
            if (ended != 0 || key == null || key.isEmpty()) {
                return this;
            }
            emitSingleInlineAttr(
                    provider.mmapFile.dictionary().internString(key),
                    TlvCodec.INLINE_DOUBLE,
                    null,
                    Double.doubleToRawLongBits(value));
            return this;
        }

        @Override
        public Span setAttribute(String key, boolean value) {
            if (ended != 0 || key == null || key.isEmpty()) {
                return this;
            }
            emitSingleInlineAttr(provider.mmapFile.dictionary().internString(key), TlvCodec.INLINE_BOOL, null, value ? 1L : 0L);
            return this;
        }

        @Override
        public <T> Span setAttribute(AttributeKey<T> key, T value) {
            if (ended != 0 || key == null || key.getKey().isEmpty() || value == null) {
                return this;
            }
            int keyRef = provider.mmapFile.dictionary().internString(key.getKey());
            switch (key.getType()) {
                case STRING -> emitSingleInlineAttr(keyRef, TlvCodec.INLINE_STRING, (String) value, 0L);
                case LONG -> emitSingleInlineAttr(keyRef, TlvCodec.INLINE_LONG, null, ((Long) value).longValue());
                case DOUBLE -> emitSingleInlineAttr(keyRef, TlvCodec.INLINE_DOUBLE, null, Double.doubleToRawLongBits(((Double) value).doubleValue()));
                case BOOLEAN -> emitSingleInlineAttr(keyRef, TlvCodec.INLINE_BOOL, null, ((Boolean) value).booleanValue() ? 1L : 0L);
                default -> {
                    AnyValue.TlvAttr attr = new AnyValue.TlvAttr(
                            Integer.toUnsignedLong(keyRef), OtelConverters.attributeToAnyValue(key, value));
                    provider.emitSplitAttributes(scopeRef, traceIdBytes(), spanIdBytes(), List.of(attr));
                }
            }
            return this;
        }

        @Override
        public Span setAllAttributes(Attributes attributes) {
            if (ended != 0 || attributes == null || attributes.isEmpty()) {
                return this;
            }
            List<AnyValue.TlvAttr> attrs = OtelConverters.toTlvAttrs(provider.mmapFile.dictionary(), attributes);
            provider.emitSplitAttributes(scopeRef, traceIdBytes(), spanIdBytes(), attrs);
            return this;
        }

        @Override
        public Span addEvent(String name) {
            if (ended != 0 || name == null) {
                return this;
            }
            long tsNs = MmapConfig.currentEpochNanos();
            int size = 40 + 2 + WireBuffer.utf8Length(name);
            if (size > provider.mmapFile.tracesLane().maxPayloadSize()) {
                provider.mmapFile.tracesLane().recordDrop(size);
                return this;
            }
            provider.mmapFile.tracesLane().writeAddEventEmptyFast(scopeRef, traceIdHi, traceIdLo, spanId, tsNs, name);
            return this;
        }

        @Override
        public Span addEvent(String name, Attributes attributes) {
            return addEvent(name, attributes, MmapConfig.currentEpochNanos(), TimeUnit.NANOSECONDS);
        }

        @Override
        public Span addEvent(String name, Attributes attributes, long timestamp, TimeUnit unit) {
            if (ended != 0 || name == null) {
                return this;
            }
            long tsNs = unit != null ? unit.toNanos(timestamp) : MmapConfig.currentEpochNanos();
            int maxPayload = provider.mmapFile.tracesLane().maxPayloadSize();
            int size = 40 + 2 + WireBuffer.utf8Length(name);

            if (attributes == null || attributes.isEmpty()) {
                if (size > maxPayload) {
                    provider.mmapFile.tracesLane().recordDrop(size);
                    return this;
                }
                provider.mmapFile.tracesLane().writeAddEventEmptyFast(scopeRef, traceIdHi, traceIdLo, spanId, tsNs, name);
                return this;
            }

            List<AnyValue.TlvAttr> attrs = OtelConverters.toTlvAttrs(provider.mmapFile.dictionary(), attributes);
            List<AnyValue.TlvAttr> fitted = new ArrayList<>(attrs.size());
            int dropped = 0;
            for (AnyValue.TlvAttr a : attrs) {
                int sz = TlvCodec.encodedSize(a);
                if (size + sz <= maxPayload - (dropped > 0 ? 4 : 0)) {
                    fitted.add(a);
                    size += sz;
                } else {
                    dropped++;
                }
            }
            if (size + (dropped > 0 ? 4 : 0) > maxPayload) {
                provider.mmapFile.tracesLane().recordDrop(size);
                return this;
            }
            provider.mmapFile.writeSpanEvent(
                    new Codec01.AddEvent(scopeRef, traceIdBytes(), spanIdBytes(), tsNs, dropped, name, fitted));
            return this;
        }

        @Override
        public Span setStatus(StatusCode statusCode, String description) {
            if (ended != 0 || statusCode == null || statusCode == StatusCode.UNSET) {
                return this;
            }
            // Per OpenTelemetry spec, once status is OK, further status updates are ignored.
            if (this.statusCode == 1) {
                return this;
            }
            if (statusCode == StatusCode.OK) {
                // Coalesce OK into EndSpan (EndSpan already carries status_code) to avoid an extra frame per span.
                this.statusCode = 1;
                this.statusMessage = null;
                return this;
            }
            // StatusCode.ERROR: emit SetStatus immediately for crash durability!
            this.statusCode = 2;
            this.statusMessage = description;
            provider.mmapFile.tracesLane().writeSetStatusFast(scopeRef, traceIdHi, traceIdLo, spanId, 2, description);
            return this;
        }

        @Override
        public Span recordException(Throwable exception, Attributes additionalAttributes) {
            if (ended != 0 || exception == null) {
                return this;
            }
            var ab = Attributes.builder();
            if (additionalAttributes != null) {
                ab.putAll(additionalAttributes);
            }
            ab.put("exception.type", exception.getClass().getName());
            if (exception.getMessage() != null) {
                ab.put("exception.message", exception.getMessage());
            }
            StringWriter sw = new StringWriter();
            exception.printStackTrace(new PrintWriter(sw));
            String stack = sw.toString();
            if (stack.length() > 1024) {
                stack = stack.substring(0, 1024);
            }
            ab.put("exception.stacktrace", stack);
            return addEvent("exception", ab.build());
        }

        @Override
        public Span updateName(String name) {
            if (ended != 0 || name == null) {
                return this;
            }
            provider.mmapFile.tracesLane().writeChangeSpanNameFast(scopeRef, traceIdHi, traceIdLo, spanId, name);
            return this;
        }

        @Override
        public Span addLink(SpanContext spanContext, Attributes attributes) {
            if (ended != 0 || spanContext == null || !spanContext.isValid()) {
                return this;
            }
            int flags = Byte.toUnsignedInt(spanContext.getTraceFlags().asByte()) | 0x100
                    | (spanContext.isRemote() ? 0x200 : 0);
            String ts = OtelConverters.formatTraceState(spanContext.getTraceState());
            Codec01.LinkRecord lr = new Codec01.LinkRecord(
                    spanContext.getTraceIdBytes(),
                    spanContext.getSpanIdBytes(),
                    flags,
                    0,
                    ts == null ? "" : ts,
                    OtelConverters.toTlvAttrs(provider.mmapFile.dictionary(), attributes));
            provider.emitSplitLinks(scopeRef, traceIdBytes(), spanIdBytes(), List.of(lr));
            return this;
        }

        @Override
        public void end() {
            if (!ENDED_VH.compareAndSet(this, 0, 1)) {
                return;
            }
            provider.mmapFile.tracesLane().writeEndSpanFast(
                    scopeRef, traceIdHi, traceIdLo, spanId, MmapConfig.currentEpochNanos(), statusCode, statusMessage);
        }

        @Override
        public void end(long timestamp, TimeUnit unit) {
            if (!ENDED_VH.compareAndSet(this, 0, 1)) {
                return;
            }
            long endNs = unit != null ? unit.toNanos(timestamp) : MmapConfig.currentEpochNanos();
            provider.mmapFile.tracesLane().writeEndSpanFast(
                    scopeRef, traceIdHi, traceIdLo, spanId, endNs, statusCode, statusMessage);
        }

        @Override
        public SpanContext getSpanContext() {
            MmapSpanContext ctx = cachedSpanContext;
            if (ctx == null) {
                ctx = new MmapSpanContext(traceIdHi, traceIdLo, spanId, traceState);
                cachedSpanContext = ctx;
            }
            return ctx;
        }

        @Override
        public boolean isRecording() {
            return ended == 0;
        }
    }

    /**
     * Lazy-hex {@link SpanContext} avoiding eager hex string formatting and validation unless requested.
     */
    private static final class MmapSpanContext implements SpanContext {
        private final long traceIdHi;
        private final long traceIdLo;
        private final long spanId;
        private final TraceState traceState;
        private String traceIdHex;
        private String spanIdHex;

        MmapSpanContext(long traceIdHi, long traceIdLo, long spanId, TraceState traceState) {
            this.traceIdHi = traceIdHi;
            this.traceIdLo = traceIdLo;
            this.spanId = spanId;
            this.traceState = traceState;
        }

        @Override
        public String getTraceId() {
            String hex = traceIdHex;
            if (hex == null) {
                hex = OtelConverters.traceIdToHex(traceIdHi, traceIdLo);
                traceIdHex = hex;
            }
            return hex;
        }

        @Override
        public byte[] getTraceIdBytes() {
            byte[] out = new byte[16];
            OtelConverters.putBigEndianLong(out, 0, traceIdHi);
            OtelConverters.putBigEndianLong(out, 8, traceIdLo);
            return out;
        }

        @Override
        public String getSpanId() {
            String hex = spanIdHex;
            if (hex == null) {
                hex = OtelConverters.spanIdToHex(spanId);
                spanIdHex = hex;
            }
            return hex;
        }

        @Override
        public byte[] getSpanIdBytes() {
            byte[] out = new byte[8];
            OtelConverters.putBigEndianLong(out, 0, spanId);
            return out;
        }

        @Override
        public TraceFlags getTraceFlags() {
            return TraceFlags.getSampled();
        }

        @Override
        public TraceState getTraceState() {
            return traceState;
        }

        @Override
        public boolean isRemote() {
            return false;
        }

        @Override
        public boolean isValid() {
            return true;
        }

        @Override
        public boolean isSampled() {
            return true;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o instanceof MmapSpanContext other) {
                return traceIdHi == other.traceIdHi
                        && traceIdLo == other.traceIdLo
                        && spanId == other.spanId
                        && Objects.equals(traceState, other.traceState);
            }
            if (o instanceof SpanContext other) {
                return !other.isRemote()
                        && TraceFlags.getSampled().equals(other.getTraceFlags())
                        && Objects.equals(traceState, other.getTraceState())
                        && getTraceId().equals(other.getTraceId())
                        && getSpanId().equals(other.getSpanId());
            }
            return false;
        }

        @Override
        public int hashCode() {
            int h = Long.hashCode(traceIdHi);
            h = 31 * h + Long.hashCode(traceIdLo);
            h = 31 * h + Long.hashCode(spanId);
            h = 31 * h + Objects.hashCode(traceState);
            return h;
        }
    }
}
