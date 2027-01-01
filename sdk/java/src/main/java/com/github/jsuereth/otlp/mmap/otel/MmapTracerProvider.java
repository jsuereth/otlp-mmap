package com.github.jsuereth.otlp.mmap.otel;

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
import com.github.jsuereth.otlp.mmap.transport.DictionaryStore;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import com.github.jsuereth.otlp.mmap.transport.MmapFile;
import com.github.jsuereth.otlp.mmap.transport.RateLimitedLogger;
import com.github.jsuereth.otlp.mmap.wire.AnyValue;
import com.github.jsuereth.otlp.mmap.wire.Codec01;
import com.github.jsuereth.otlp.mmap.wire.DictionaryCodec;
import com.github.jsuereth.otlp.mmap.wire.SpanContextData;
import com.github.jsuereth.otlp.mmap.wire.TlvCodec;
import com.github.jsuereth.otlp.mmap.wire.WireBuffer;
import com.github.jsuereth.otlp.mmap.wire.WireException;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

/**
 * OpenTelemetry {@link TracerProvider} backed by OTLP-MMAP v2 crash-immediate Codec {@code 0x01} SpanEvents.
 */
public final class MmapTracerProvider implements TracerProvider {

    private static final Logger LOG = Logger.getLogger(MmapTracerProvider.class.getName());
    private final RateLimitedLogger writeErrLog = new RateLimitedLogger(LOG);

    public static final int MAX_SCOPES = 4_096;

    private final MmapFile mmapFile;
    private final int resourceRef;
    private final ConcurrentHashMap<ScopeKey, MmapTracer> tracers = new ConcurrentHashMap<>();
    private final AtomicInteger tracersSize = new AtomicInteger(0);
    // Take-and-return single-slot ThreadLocal of static builders: abandoned builders are never retained,
    // and parked builders clear all references (including provider) so closed MmapFiles are GC-able.
    private final ThreadLocal<MmapSpanBuilder> localSpanBuilder = new ThreadLocal<>();

    MmapTracerProvider(MmapFile mmapFile, int resourceRef) {
        this.mmapFile = mmapFile;
        this.resourceRef = resourceRef;
    }

    void clearCaches() {
        tracers.clear();
        tracersSize.set(0);
    }

    public int cachedScopeCount() {
        return tracers.size();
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
    private record PendingAttr(String key, AnyValue value) {}
    private record PendingLink(byte[] traceId, byte[] spanId, int flags, String traceState, Attributes attributes) {}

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
            MmapTracer cached = tracers.get(key);
            if (cached != null) {
                return cached;
            }
            if (tracersSize.get() >= MAX_SCOPES || mmapFile.isClosed()) {
                return TracerProvider.noop().get(name);
            }
            try {
                DictionaryStore dict = mmapFile.dictionary();
                int nameRef = dict.internString(key.name());
                int verRef = dict.internString(key.version());
                int schemaRef = dict.internString(key.schemaUrl());
                int scopeRef = dict.internScope(
                        new DictionaryCodec.ScopeEntry(resourceRef, nameRef, verRef, schemaRef, 0, List.of()));
                MmapTracer created = new MmapTracer(scopeRef);
                if (tracersSize.get() < MAX_SCOPES) {
                    MmapTracer existing = tracers.putIfAbsent(key, created);
                    if (existing != null) {
                        return existing;
                    }
                    tracersSize.incrementAndGet();
                }
                return created;
            } catch (WireException | IllegalStateException e) {
                if (!mmapFile.isClosed()) {
                    writeErrLog.logWarning("Failed to register tracer scope " + name, e);
                }
                mmapFile.tracesLane().recordDrop(0);
                return TracerProvider.noop().get(name);
            }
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
                if (b != null) {
                    localSpanBuilder.set(null); // Take from slot: abandoned builders never leak
                    b.reset(MmapTracerProvider.this, scopeRef, n);
                    return b;
                }
                return new MmapSpanBuilder(Thread.currentThread(), MmapTracerProvider.this, scopeRef, n);
            }
            return new MmapSpanBuilder(null, MmapTracerProvider.this, scopeRef, n);
        }
    }

    private static final class MmapSpanBuilder implements SpanBuilder {
        private final Thread ownerThread; // non-null only for platform-thread poolable builder
        private MmapTracerProvider provider;
        private int scopeRef;
        private String name;
        private Context parentContext;
        private boolean noParent = false;
        private SpanKind spanKind = SpanKind.INTERNAL;
        private long startTimeNanos = 0L;

        // 4 inline attribute slots with deferred key interning (zero pre-drop dictionary spilling!)
        private int inlineCount = 0;
        private String ks0, ks1, ks2, ks3;
        private byte t0, t1, t2, t3;
        private String o0, o1, o2, o3;
        private long v0, v1, v2, v3;
        private List<PendingAttr> extraAttrs;
        private List<PendingLink> links;

        MmapSpanBuilder(Thread ownerThread, MmapTracerProvider provider, int scopeRef, String name) {
            this.ownerThread = ownerThread;
            reset(provider, scopeRef, name);
        }

        void reset(MmapTracerProvider provider, int scopeRef, String name) {
            this.provider = provider;
            this.scopeRef = scopeRef;
            this.name = name;
            this.parentContext = null;
            this.noParent = false;
            this.spanKind = SpanKind.INTERNAL;
            this.startTimeNanos = 0L;
            this.inlineCount = 0;
            this.ks0 = null;
            this.ks1 = null;
            this.ks2 = null;
            this.ks3 = null;
            this.o0 = null;
            this.o1 = null;
            this.o2 = null;
            this.o3 = null;
            this.extraAttrs = null;
            this.links = null;
        }

        private void releaseIfPooled() {
            MmapTracerProvider p = this.provider;
            this.provider = null;
            this.name = null;
            this.parentContext = null;
            this.ks0 = null;
            this.ks1 = null;
            this.ks2 = null;
            this.ks3 = null;
            this.o0 = null;
            this.o1 = null;
            this.o2 = null;
            this.o3 = null;
            this.extraAttrs = null;
            this.links = null;
            this.inlineCount = 0;
            if (ownerThread == Thread.currentThread() && p != null && !p.mmapFile.isClosed()) {
                p.localSpanBuilder.set(this);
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
                links.add(new PendingLink(
                        spanContext.getTraceIdBytes(),
                        spanContext.getSpanIdBytes(),
                        flags,
                        ts == null ? "" : ts,
                        linkAttrs));
            }
            return this;
        }

        @Override
        public SpanBuilder setAttribute(String key, String value) {
            if (key != null && !key.isEmpty() && value != null) {
                addInlineAttr(key, TlvCodec.INLINE_STRING, value, 0L);
            }
            return this;
        }

        @Override
        public SpanBuilder setAttribute(String key, long value) {
            if (key != null && !key.isEmpty()) {
                addInlineAttr(key, TlvCodec.INLINE_LONG, null, value);
            }
            return this;
        }

        @Override
        public SpanBuilder setAttribute(String key, double value) {
            if (key != null && !key.isEmpty()) {
                addInlineAttr(key, TlvCodec.INLINE_DOUBLE, null, Double.doubleToRawLongBits(value));
            }
            return this;
        }

        @Override
        public SpanBuilder setAttribute(String key, boolean value) {
            if (key != null && !key.isEmpty()) {
                addInlineAttr(key, TlvCodec.INLINE_BOOL, null, value ? 1L : 0L);
            }
            return this;
        }

        @Override
        public <T> SpanBuilder setAttribute(AttributeKey<T> key, T value) {
            if (key == null || key.getKey().isEmpty() || value == null) {
                return this;
            }
            String k = key.getKey();
            switch (key.getType()) {
                case STRING -> addInlineAttr(k, TlvCodec.INLINE_STRING, (String) value, 0L);
                case LONG -> addInlineAttr(k, TlvCodec.INLINE_LONG, null, ((Long) value).longValue());
                case DOUBLE -> addInlineAttr(k, TlvCodec.INLINE_DOUBLE, null, Double.doubleToRawLongBits(((Double) value).doubleValue()));
                case BOOLEAN -> addInlineAttr(k, TlvCodec.INLINE_BOOL, null, ((Boolean) value).booleanValue() ? 1L : 0L);
                default -> {
                    MmapTracerProvider p = this.provider;
                    if (p != null && !p.mmapFile.isClosed()) {
                        addExtraAttr(k, OtelConverters.attributeToAnyValue(p.mmapFile.dictionary(), key, value));
                    }
                }
            }
            return this;
        }

        private void addInlineAttr(String key, byte type, String strVal, long longVal) {
            if (extraAttrs != null) {
                addExtraAttr(key, inlineToAnyValue(type, strVal, longVal));
                return;
            }
            switch (inlineCount) {
                case 0 -> { ks0 = key; t0 = type; o0 = strVal; v0 = longVal; inlineCount = 1; }
                case 1 -> { ks1 = key; t1 = type; o1 = strVal; v1 = longVal; inlineCount = 2; }
                case 2 -> { ks2 = key; t2 = type; o2 = strVal; v2 = longVal; inlineCount = 3; }
                case 3 -> { ks3 = key; t3 = type; o3 = strVal; v3 = longVal; inlineCount = 4; }
                default -> addExtraAttr(key, inlineToAnyValue(type, strVal, longVal));
            }
        }

        private void addExtraAttr(String key, AnyValue val) {
            if (extraAttrs == null) {
                extraAttrs = new ArrayList<>(4);
            }
            extraAttrs.add(new PendingAttr(key, val));
        }

        private List<PendingAttr> collectAllPendingAttrs() {
            int total = inlineCount + (extraAttrs != null ? extraAttrs.size() : 0);
            List<PendingAttr> out = new ArrayList<>(total);
            if (inlineCount > 0) out.add(new PendingAttr(ks0, inlineToAnyValue(t0, o0, v0)));
            if (inlineCount > 1) out.add(new PendingAttr(ks1, inlineToAnyValue(t1, o1, v1)));
            if (inlineCount > 2) out.add(new PendingAttr(ks2, inlineToAnyValue(t2, o2, v2)));
            if (inlineCount > 3) out.add(new PendingAttr(ks3, inlineToAnyValue(t3, o3, v3)));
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
        public SpanBuilder setStartTimestamp(Instant startTimestamp) {
            if (startTimestamp != null) {
                long ns = OtelConverters.instantToEpochNanos(startTimestamp);
                if (ns >= 0L) {
                    this.startTimeNanos = ns;
                }
            }
            return this;
        }

        @Override
        public Span startSpan() {
            MmapTracerProvider p = this.provider;
            if (p == null) {
                return Span.getInvalid();
            }
            try {
                if (p.mmapFile.isClosed()) {
                    return Span.getInvalid();
                }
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
                        int maxPayload = p.mmapFile.tracesLane().maxPayloadSize();
                        int nameLen = WireBuffer.utf8Length(name);
                        if (nameLen <= 0xFFFF && 50 + nameLen <= maxPayload) {
                            p.mmapFile.tracesLane().writeStartSpanNoAttrsFast(
                                    scopeRef, hi, lo, sid, startNs,
                                    OtelConverters.toWireSpanKind(spanKind),
                                    OtelConverters.SPAN_FLAG_ROOT_LOCAL,
                                    false, 0L, name, null);
                            return new MmapSpan(p, scopeRef, hi, lo, sid, OtelConverters.TRACE_FLAGS_ROOT, TraceState.getDefault());
                        }
                    }
                }
                return startSpanGeneral(p);
            } catch (WireException | IllegalStateException e) {
                if (!p.mmapFile.isClosed()) {
                    p.writeErrLog.logWarning("Failed to start span", e);
                }
                p.mmapFile.tracesLane().recordDrop(0);
                return Span.getInvalid();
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

        private Span startSpanGeneral(MmapTracerProvider p) {
            long traceIdHi = 0L;
            long traceIdLo = 0L;
            long parentSpanId = 0L;
            boolean hasParent = false;
            boolean parentIsRemote = false;
            byte traceFlags = OtelConverters.TRACE_FLAGS_ROOT;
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
                        traceFlags = mp.traceFlags;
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
                            parentIsRemote = psc.isRemote();
                            traceFlags = (byte) (psc.getTraceFlags().asByte() & OtelConverters.TRACE_FLAGS_W3C_MASK);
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
            int spanFlags = Byte.toUnsignedInt(traceFlags)
                    | OtelConverters.SPAN_FLAG_HAS_IS_REMOTE
                    | (parentIsRemote ? OtelConverters.SPAN_FLAG_IS_REMOTE : 0);

            int maxPayload = p.mmapFile.tracesLane().maxPayloadSize();
            int nameBytes = WireBuffer.utf8Length(name);
            int tsBytes = traceStateStr != null ? WireBuffer.utf8Length(traceStateStr) : 0;
            if (nameBytes > 0xFFFF || tsBytes > 0xFFFF) {
                p.mmapFile.tracesLane().recordDrop(Math.min(Integer.MAX_VALUE, 50 + nameBytes));
                return Span.getInvalid();
            }
            int baseSize = 48
                    + (hasParent ? 8 : 0)
                    + 2 + nameBytes
                    + (traceStateStr != null ? 2 + tsBytes : 0);
            if (baseSize > maxPayload) {
                // Zero pre-drop dictionary spilling: do not intern any attribute/link keys!
                p.mmapFile.tracesLane().recordDrop(baseSize);
                return Span.getInvalid();
            }

            if (extraAttrs == null && links == null) {
                int inlineSize = 0;
                if (inlineCount > 0) inlineSize += TlvCodec.encodedInlineAttrSize(t0, o0, v0);
                if (inlineCount > 1) inlineSize += TlvCodec.encodedInlineAttrSize(t1, o1, v1);
                if (inlineCount > 2) inlineSize += TlvCodec.encodedInlineAttrSize(t2, o2, v2);
                if (inlineCount > 3) inlineSize += TlvCodec.encodedInlineAttrSize(t3, o3, v3);

                if (baseSize + inlineSize <= maxPayload) {
                    DictionaryStore dict = p.mmapFile.dictionary();
                    int k0 = inlineCount > 0 ? dict.internString(ks0) : 0;
                    int k1 = inlineCount > 1 ? dict.internString(ks1) : 0;
                    int k2 = inlineCount > 2 ? dict.internString(ks2) : 0;
                    int k3 = inlineCount > 3 ? dict.internString(ks3) : 0;
                    p.mmapFile.tracesLane().writeStartSpanInlineFast(
                            scopeRef, traceIdHi, traceIdLo, spanId, startNs,
                            wireKind, spanFlags,
                            hasParent, parentSpanId, name, traceStateStr,
                            inlineCount,
                            k0, t0, o0, v0,
                            k1, t1, o1, v1,
                            k2, t2, o2, v2,
                            k3, t3, o3, v3);
                    return new MmapSpan(p, scopeRef, traceIdHi, traceIdLo, spanId, traceFlags, traceState);
                }
            }

            return startSpanSlow(p, traceIdHi, traceIdLo, spanId, hasParent, parentSpanId,
                    traceFlags, traceState, traceStateStr, startNs, wireKind, spanFlags, baseSize, maxPayload);
        }

        private Span startSpanSlow(
                MmapTracerProvider p,
                long traceIdHi, long traceIdLo, long spanId, boolean hasParent, long parentSpanId,
                byte traceFlags, TraceState traceState, String traceStateStr, long startNs, int wireKind, int spanFlags, int baseSize, int maxPayload) {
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

            List<PendingAttr> pendingAttrs = (inlineCount == 0 && extraAttrs == null)
                    ? List.of()
                    : collectAllPendingAttrs();

            DictionaryStore dict = p.mmapFile.dictionary();
            List<AnyValue.TlvAttr> firstBatch = pendingAttrs.isEmpty() ? List.of() : new ArrayList<>(pendingAttrs.size());
            int idx = 0;
            int used = baseSize;
            while (idx < pendingAttrs.size()) {
                PendingAttr pa = pendingAttrs.get(idx);
                int sz = TlvCodec.encodedAttrSizeKeyRef32(pa.value());
                if (used + sz > maxPayload) {
                    break;
                }
                int keyRef = dict.internString(pa.key());
                firstBatch.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(keyRef), pa.value()));
                used += sz;
                idx++;
            }

            p.mmapFile.writeSpanEvent(new Codec01.StartSpan(
                    scopeRef, traceIdBytes, spanIdBytes, startNs,
                    wireKind, spanFlags,
                    parentBytes, 0, name, traceStateStr, firstBatch));

            if (idx < pendingAttrs.size()) {
                p.emitSplitPendingAttributes(scopeRef, traceIdBytes, spanIdBytes, pendingAttrs.subList(idx, pendingAttrs.size()));
            }
            if (links != null && !links.isEmpty()) {
                p.emitSplitPendingLinks(scopeRef, traceIdBytes, spanIdBytes, links);
            }

            return new MmapSpan(p, scopeRef, traceIdHi, traceIdLo, spanId, traceFlags, traceState);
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

    private void emitSplitPendingAttributes(int scopeRef, byte[] traceId, byte[] spanId, List<PendingAttr> attrs) {
        int maxPayload = mmapFile.tracesLane().maxPayloadSize();
        DictionaryStore dict = mmapFile.dictionary();
        int idx = 0;
        while (idx < attrs.size()) {
            List<AnyValue.TlvAttr> chunk = new ArrayList<>();
            int used = 40; // SpanEvent common header
            while (idx < attrs.size()) {
                PendingAttr pa = attrs.get(idx);
                int sz = TlvCodec.encodedAttrSizeKeyRef32(pa.value());
                if (used + sz > maxPayload) {
                    if (chunk.isEmpty()) {
                        // Single attribute exceeds maxPayload: drop without interning its key (zero dict spill!)
                        mmapFile.tracesLane().recordDrop(used + sz);
                        idx++;
                    }
                    break;
                }
                int keyRef = dict.internString(pa.key());
                chunk.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(keyRef), pa.value()));
                used += sz;
                idx++;
            }
            if (!chunk.isEmpty()) {
                mmapFile.writeSpanEvent(new Codec01.UpdateAttributes(scopeRef, traceId, spanId, 0, chunk));
            }
        }
    }

    private void emitSplitPendingLinks(int scopeRef, byte[] traceId, byte[] spanId, List<PendingLink> links) {
        int maxPayload = mmapFile.tracesLane().maxPayloadSize();
        DictionaryStore dict = mmapFile.dictionary();
        int idx = 0;
        while (idx < links.size()) {
            List<Codec01.LinkRecord> chunk = new ArrayList<>();
            int used = 40;
            while (idx < links.size()) {
                PendingLink pl = links.get(idx);
                int tsLen = WireBuffer.utf8Length(pl.traceState());
                int attrsEst = OtelConverters.estimateTlvAttrsSize(pl.attributes());
                long szLong = 36L + tsLen + attrsEst;
                if (tsLen > 0xFFFF || szLong > maxPayload || used + szLong > maxPayload) {
                    if (chunk.isEmpty()) {
                        mmapFile.tracesLane().recordDrop((int) Math.min(Integer.MAX_VALUE, used + szLong));
                        idx++;
                    }
                    break;
                }
                List<AnyValue.TlvAttr> tlvAttrs = OtelConverters.toTlvAttrs(dict, pl.attributes());
                chunk.add(new Codec01.LinkRecord(pl.traceId(), pl.spanId(), pl.flags(), 0, pl.traceState(), tlvAttrs));
                used += (int) szLong;
                idx++;
            }
            if (!chunk.isEmpty()) {
                mmapFile.writeSpanEvent(new Codec01.AddLink(scopeRef, traceId, spanId, chunk));
            }
        }
    }

    static final class MmapSpan implements Span {

        private record StatusState(int code, String message) {
            static final StatusState UNSET = new StatusState(0, null);
            static final StatusState OK = new StatusState(1, null);
        }

        private static final VarHandle ENDED_VH;
        private static final VarHandle STATUS_VH;

        static {
            try {
                ENDED_VH = MethodHandles.lookup().findVarHandle(MmapSpan.class, "ended", int.class);
                STATUS_VH = MethodHandles.lookup().findVarHandle(MmapSpan.class, "status", StatusState.class);
            } catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }

        private final MmapTracerProvider provider;
        private final int scopeRef;
        final long traceIdHi;
        final long traceIdLo;
        final long spanId;
        final byte traceFlags;
        final TraceState traceState;

        @SuppressWarnings("unused") // accessed via ENDED_VH
        private volatile int ended = 0;
        @SuppressWarnings("unused") // accessed via STATUS_VH
        private volatile StatusState status = StatusState.UNSET;
        private MmapSpanContext cachedSpanContext;

        MmapSpan(MmapTracerProvider provider, int scopeRef, long traceIdHi, long traceIdLo, long spanId, byte traceFlags, TraceState traceState) {
            this.provider = provider;
            this.scopeRef = scopeRef;
            this.traceIdHi = traceIdHi;
            this.traceIdLo = traceIdLo;
            this.spanId = spanId;
            this.traceFlags = traceFlags;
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
            return new SpanContextData(
                    traceIdBytes(),
                    spanIdBytes(),
                    Byte.toUnsignedInt(traceFlags) | OtelConverters.SPAN_FLAG_HAS_IS_REMOTE);
        }

        private void emitSingleInlineAttr(String key, byte type, String strVal, long longVal) {
            try {
                if (provider.mmapFile.isClosed()) {
                    return;
                }
                int maxPayload = provider.mmapFile.tracesLane().maxPayloadSize();
                int size = 40 + TlvCodec.encodedInlineAttrSize(type, strVal, longVal);
                if (size > maxPayload) {
                    // Check bounds BEFORE interning key (zero pre-drop dictionary spilling)
                    provider.mmapFile.tracesLane().recordDrop(size);
                    return;
                }
                int keyRef = provider.mmapFile.dictionary().internString(key);
                provider.mmapFile.tracesLane().writeUpdateSingleAttrFast(
                        scopeRef, traceIdHi, traceIdLo, spanId, keyRef, type, strVal, longVal);
            } catch (WireException | IllegalStateException e) {
                if (!provider.mmapFile.isClosed()) {
                    provider.writeErrLog.logWarning("Failed to emit span event", e);
                }
                provider.mmapFile.tracesLane().recordDrop(0);
            }
        }

        @Override
        public Span setAttribute(String key, String value) {
            if (ended != 0 || key == null || key.isEmpty() || value == null) {
                return this;
            }
            emitSingleInlineAttr(key, TlvCodec.INLINE_STRING, value, 0L);
            return this;
        }

        @Override
        public Span setAttribute(String key, long value) {
            if (ended != 0 || key == null || key.isEmpty()) {
                return this;
            }
            emitSingleInlineAttr(key, TlvCodec.INLINE_LONG, null, value);
            return this;
        }

        @Override
        public Span setAttribute(String key, double value) {
            if (ended != 0 || key == null || key.isEmpty()) {
                return this;
            }
            emitSingleInlineAttr(key, TlvCodec.INLINE_DOUBLE, null, Double.doubleToRawLongBits(value));
            return this;
        }

        @Override
        public Span setAttribute(String key, boolean value) {
            if (ended != 0 || key == null || key.isEmpty()) {
                return this;
            }
            emitSingleInlineAttr(key, TlvCodec.INLINE_BOOL, null, value ? 1L : 0L);
            return this;
        }

        @Override
        public <T> Span setAttribute(AttributeKey<T> key, T value) {
            if (ended != 0 || key == null || key.getKey().isEmpty() || value == null) {
                return this;
            }
            String k = key.getKey();
            switch (key.getType()) {
                case STRING -> emitSingleInlineAttr(k, TlvCodec.INLINE_STRING, (String) value, 0L);
                case LONG -> emitSingleInlineAttr(k, TlvCodec.INLINE_LONG, null, ((Long) value).longValue());
                case DOUBLE -> emitSingleInlineAttr(k, TlvCodec.INLINE_DOUBLE, null, Double.doubleToRawLongBits(((Double) value).doubleValue()));
                case BOOLEAN -> emitSingleInlineAttr(k, TlvCodec.INLINE_BOOL, null, ((Boolean) value).booleanValue() ? 1L : 0L);
                default -> {
                    try {
                        if (provider.mmapFile.isClosed()) {
                            return this;
                        }
                        AnyValue av = OtelConverters.attributeToAnyValue(provider.mmapFile.dictionary(), key, value);
                        provider.emitSplitPendingAttributes(
                                scopeRef, traceIdBytes(), spanIdBytes(), List.of(new PendingAttr(k, av)));
                    } catch (WireException | IllegalStateException e) {
                        if (!provider.mmapFile.isClosed()) {
                            provider.writeErrLog.logWarning("Failed to set span attribute", e);
                        }
                        provider.mmapFile.tracesLane().recordDrop(0);
                    }
                }
            }
            return this;
        }

        @Override
        public Span setAllAttributes(Attributes attributes) {
            if (ended != 0 || attributes == null || attributes.isEmpty()) {
                return this;
            }
            try {
                if (provider.mmapFile.isClosed()) {
                    return this;
                }
                List<PendingAttr> pending = new ArrayList<>(attributes.size());
                attributes.forEach((key, val) -> {
                    if (key != null && !key.getKey().isEmpty() && val != null) {
                        pending.add(new PendingAttr(key.getKey(), OtelConverters.attributeToAnyValue(provider.mmapFile.dictionary(), key, val)));
                    }
                });
                provider.emitSplitPendingAttributes(scopeRef, traceIdBytes(), spanIdBytes(), pending);
            } catch (WireException | IllegalStateException e) {
                if (!provider.mmapFile.isClosed()) {
                    provider.writeErrLog.logWarning("Failed to emit span event", e);
                }
                provider.mmapFile.tracesLane().recordDrop(0);
            }
            return this;
        }

        @Override
        public Span addEvent(String name) {
            if (ended != 0 || name == null) {
                return this;
            }
            try {
                if (provider.mmapFile.isClosed()) {
                    return this;
                }
                long tsNs = MmapConfig.currentEpochNanos();
                int nameBytes = WireBuffer.utf8Length(name);
                int size = 40 + 2 + nameBytes;
                if (nameBytes > 0xFFFF || size > provider.mmapFile.tracesLane().maxPayloadSize()) {
                    provider.mmapFile.tracesLane().recordDrop(size);
                    return this;
                }
                provider.mmapFile.tracesLane().writeAddEventEmptyFast(scopeRef, traceIdHi, traceIdLo, spanId, tsNs, name);
            } catch (WireException | IllegalStateException e) {
                if (!provider.mmapFile.isClosed()) {
                    provider.writeErrLog.logWarning("Failed to emit span event", e);
                }
                provider.mmapFile.tracesLane().recordDrop(0);
            }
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
            try {
                if (provider.mmapFile.isClosed()) {
                    return this;
                }
                long tsNs = unit != null ? unit.toNanos(timestamp) : MmapConfig.currentEpochNanos();
                int maxPayload = provider.mmapFile.tracesLane().maxPayloadSize();
                int nameBytes = WireBuffer.utf8Length(name);
                int size = 40 + 2 + nameBytes;
                if (nameBytes > 0xFFFF || size > maxPayload) {
                    // Check event name bounds BEFORE interning ANY attribute keys!
                    provider.mmapFile.tracesLane().recordDrop(size);
                    return this;
                }

                if (attributes == null || attributes.isEmpty()) {
                    provider.mmapFile.tracesLane().writeAddEventEmptyFast(scopeRef, traceIdHi, traceIdLo, spanId, tsNs, name);
                    return this;
                }

                List<PendingAttr> pending = new ArrayList<>(attributes.size());
                attributes.forEach((key, val) -> {
                    if (key != null && !key.getKey().isEmpty() && val != null) {
                        pending.add(new PendingAttr(key.getKey(), OtelConverters.attributeToAnyValue(provider.mmapFile.dictionary(), key, val)));
                    }
                });
                DictionaryStore dict = provider.mmapFile.dictionary();
                List<AnyValue.TlvAttr> fitted = new ArrayList<>(pending.size());
                int dropped = 0;
                for (PendingAttr pa : pending) {
                    int sz = TlvCodec.encodedAttrSizeKeyRef32(pa.value());
                    if (size + sz <= maxPayload - (dropped > 0 ? 4 : 0)) {
                        int keyRef = dict.internString(pa.key());
                        fitted.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(keyRef), pa.value()));
                        size += sz;
                    } else {
                        dropped++;
                    }
                }
                if (dropped > 0 && size + 4 > maxPayload) {
                    while (!fitted.isEmpty() && size + 4 > maxPayload) {
                        AnyValue.TlvAttr removed = fitted.remove(fitted.size() - 1);
                        size -= TlvCodec.encodedSize(removed);
                        dropped++;
                    }
                    if (size + 4 > maxPayload) {
                        provider.mmapFile.tracesLane().recordDrop(size + 4);
                        return this;
                    }
                }
                provider.mmapFile.writeSpanEvent(
                        new Codec01.AddEvent(scopeRef, traceIdBytes(), spanIdBytes(), tsNs, dropped, name, fitted));
            } catch (WireException | IllegalStateException e) {
                if (!provider.mmapFile.isClosed()) {
                    provider.writeErrLog.logWarning("Failed to emit span event", e);
                }
                provider.mmapFile.tracesLane().recordDrop(0);
            }
            return this;
        }

        @Override
        public Span setStatus(StatusCode statusCode, String description) {
            if (ended != 0 || statusCode == null || statusCode == StatusCode.UNSET) {
                return this;
            }
            try {
                if (statusCode == StatusCode.OK) {
                    // Per OpenTelemetry spec, once status is OK, further status updates are ignored.
                    // Coalesce OK into EndSpan atomically via CAS.
                    while (true) {
                        StatusState cur = this.status;
                        if (cur.code() == 1) {
                            return this;
                        }
                        if (STATUS_VH.compareAndSet(this, cur, StatusState.OK)) {
                            return this;
                        }
                    }
                }
                // StatusCode.ERROR: check bounds BEFORE updating/emitting
                if (provider.mmapFile.isClosed()) {
                    return this;
                }
                int maxPayload = provider.mmapFile.tracesLane().maxPayloadSize();
                int msgBytes = (description != null && !description.isEmpty()) ? WireBuffer.utf8Length(description) : 0;
                int size = 44 + (msgBytes > 0 ? 2 + msgBytes : 0);
                if (msgBytes > 0xFFFF || size > maxPayload) {
                    provider.mmapFile.tracesLane().recordDrop(size);
                    return this;
                }
                StatusState next = new StatusState(2, description);
                while (true) {
                    StatusState cur = this.status;
                    if (cur.code() == 1 || ended != 0) {
                        return this;
                    }
                    if (STATUS_VH.compareAndSet(this, cur, next)) {
                        break;
                    }
                }
                // Emit SetStatus immediately for crash durability
                provider.mmapFile.tracesLane().writeSetStatusFast(scopeRef, traceIdHi, traceIdLo, spanId, 2, description);
            } catch (WireException | IllegalStateException e) {
                if (!provider.mmapFile.isClosed()) {
                    provider.writeErrLog.logWarning("Failed to emit span event", e);
                }
                provider.mmapFile.tracesLane().recordDrop(0);
            }
            return this;
        }

        @Override
        public Span recordException(Throwable exception, Attributes additionalAttributes) {
            if (ended != 0 || exception == null) {
                return this;
            }
            try {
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
            } catch (WireException | IllegalStateException e) {
                if (!provider.mmapFile.isClosed()) {
                    provider.writeErrLog.logWarning("Failed to record span exception", e);
                }
                provider.mmapFile.tracesLane().recordDrop(0);
                return this;
            }
        }

        @Override
        public Span updateName(String name) {
            if (ended != 0 || name == null) {
                return this;
            }
            try {
                if (provider.mmapFile.isClosed()) {
                    return this;
                }
                int nameBytes = WireBuffer.utf8Length(name);
                int size = 40 + 2 + nameBytes;
                if (nameBytes > 0xFFFF || size > provider.mmapFile.tracesLane().maxPayloadSize()) {
                    provider.mmapFile.tracesLane().recordDrop(size);
                    return this;
                }
                provider.mmapFile.tracesLane().writeChangeSpanNameFast(scopeRef, traceIdHi, traceIdLo, spanId, name);
            } catch (WireException | IllegalStateException e) {
                if (!provider.mmapFile.isClosed()) {
                    provider.writeErrLog.logWarning("Failed to emit span event", e);
                }
                provider.mmapFile.tracesLane().recordDrop(0);
            }
            return this;
        }

        @Override
        public Span addLink(SpanContext spanContext, Attributes attributes) {
            if (ended != 0 || spanContext == null || !spanContext.isValid()) {
                return this;
            }
            try {
                if (provider.mmapFile.isClosed()) {
                    return this;
                }
                int flags = Byte.toUnsignedInt(spanContext.getTraceFlags().asByte()) | 0x100
                        | (spanContext.isRemote() ? 0x200 : 0);
                String ts = OtelConverters.formatTraceState(spanContext.getTraceState());
                PendingLink pl = new PendingLink(
                        spanContext.getTraceIdBytes(),
                        spanContext.getSpanIdBytes(),
                        flags,
                        ts == null ? "" : ts,
                        attributes);
                provider.emitSplitPendingLinks(scopeRef, traceIdBytes(), spanIdBytes(), List.of(pl));
            } catch (WireException | IllegalStateException e) {
                if (!provider.mmapFile.isClosed()) {
                    provider.writeErrLog.logWarning("Failed to emit span event", e);
                }
                provider.mmapFile.tracesLane().recordDrop(0);
            }
            return this;
        }

        @Override
        public void end() {
            if (!ENDED_VH.compareAndSet(this, 0, 1)) {
                return;
            }
            emitEndSpan(MmapConfig.currentEpochNanos());
        }

        @Override
        public void end(long timestamp, TimeUnit unit) {
            if (!ENDED_VH.compareAndSet(this, 0, 1)) {
                return;
            }
            long endNs = unit != null ? unit.toNanos(timestamp) : MmapConfig.currentEpochNanos();
            emitEndSpan(endNs);
        }

        @Override
        public void end(Instant timestamp) {
            if (!ENDED_VH.compareAndSet(this, 0, 1)) {
                return;
            }
            long endNs = timestamp != null
                    ? OtelConverters.instantToEpochNanos(timestamp)
                    : MmapConfig.currentEpochNanos();
            emitEndSpan(endNs);
        }

        private void emitEndSpan(long endNs) {
            try {
                if (provider.mmapFile.isClosed()) {
                    return;
                }
                StatusState st = this.status;
                String msg = st.message();
                int maxPayload = provider.mmapFile.tracesLane().maxPayloadSize();
                int msgBytes = (msg != null && !msg.isEmpty()) ? WireBuffer.utf8Length(msg) : 0;
                int size = 44 + (msgBytes > 0 ? 2 + msgBytes : 0);
                if (msgBytes > 0xFFFF || size > maxPayload) {
                    provider.mmapFile.tracesLane().recordDrop(size);
                    return;
                }
                provider.mmapFile.tracesLane().writeEndSpanFast(
                        scopeRef, traceIdHi, traceIdLo, spanId, endNs, st.code(), msg);
            } catch (WireException | IllegalStateException e) {
                if (!provider.mmapFile.isClosed()) {
                    provider.writeErrLog.logWarning("Failed to emit span event", e);
                }
                provider.mmapFile.tracesLane().recordDrop(0);
            }
        }

        @Override
        public SpanContext getSpanContext() {
            MmapSpanContext ctx = cachedSpanContext;
            if (ctx == null) {
                ctx = new MmapSpanContext(traceIdHi, traceIdLo, spanId, traceFlags, traceState);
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
        private final TraceFlags traceFlags;
        private final TraceState traceState;
        private String traceIdHex;
        private String spanIdHex;

        MmapSpanContext(long traceIdHi, long traceIdLo, long spanId, byte traceFlags, TraceState traceState) {
            this.traceIdHi = traceIdHi;
            this.traceIdLo = traceIdLo;
            this.spanId = spanId;
            this.traceFlags = TraceFlags.fromByte(traceFlags);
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
            return traceFlags;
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
            return traceFlags.isSampled();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o instanceof MmapSpanContext other) {
                return traceIdHi == other.traceIdHi
                        && traceIdLo == other.traceIdLo
                        && spanId == other.spanId
                        && Objects.equals(traceFlags, other.traceFlags)
                        && Objects.equals(traceState, other.traceState);
            }
            if (o instanceof SpanContext other) {
                return !other.isRemote()
                        && Objects.equals(traceFlags, other.getTraceFlags())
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
            h = 31 * h + Objects.hashCode(traceFlags);
            h = 31 * h + Objects.hashCode(traceState);
            return h;
        }
    }
}
