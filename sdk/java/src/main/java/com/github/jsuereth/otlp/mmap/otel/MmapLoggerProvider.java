package com.github.jsuereth.otlp.mmap.otel;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Value;
import io.opentelemetry.api.logs.LogRecordBuilder;
import io.opentelemetry.api.logs.Logger;
import io.opentelemetry.api.logs.LoggerBuilder;
import io.opentelemetry.api.logs.LoggerProvider;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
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

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * OpenTelemetry {@link LoggerProvider} backed by OTLP-MMAP v2 crash-immediate Codec {@code 0x01} LogEvents.
 */
public final class MmapLoggerProvider implements LoggerProvider {

    private static final java.util.logging.Logger LOG =
            java.util.logging.Logger.getLogger(MmapLoggerProvider.class.getName());
    private final RateLimitedLogger writeErrLog = new RateLimitedLogger(LOG);

    public static final int MAX_SCOPES = 4_096;

    private final MmapFile mmapFile;
    private final int resourceRef;
    private final ConcurrentHashMap<ScopeKey, MmapLogger> loggers = new ConcurrentHashMap<>();
    private final AtomicInteger loggersSize = new AtomicInteger(0);
    private final MmapLogger droppingLogger = new MmapLogger(0);
    // Take-and-return single-slot ThreadLocal of static builders: abandoned builders are never retained,
    // and parked builders clear all references (including provider) so closed MmapFiles are GC-able.
    private final ThreadLocal<MmapLogRecordBuilder> localLogBuilder = new ThreadLocal<>();

    MmapLoggerProvider(MmapFile mmapFile, int resourceRef) {
        this.mmapFile = mmapFile;
        this.resourceRef = resourceRef;
    }

    void clearCaches() {
        loggers.clear();
        loggersSize.set(0);
    }

    public int cachedScopeCount() {
        return loggers.size();
    }

    @Override
    public MmapLogger get(String instrumentationScopeName) {
        return (MmapLogger) loggerBuilder(instrumentationScopeName).build();
    }

    @Override
    public LoggerBuilder loggerBuilder(String instrumentationScopeName) {
        String name = (instrumentationScopeName == null || instrumentationScopeName.isEmpty())
                ? "unknown"
                : instrumentationScopeName;
        return new MmapLoggerBuilder(name);
    }

    private record ScopeKey(String name, String version, String schemaUrl) {}
    private record PendingAttr(String key, AnyValue value) {}

    private final class MmapLoggerBuilder implements LoggerBuilder {
        private final String name;
        private String version = "";
        private String schemaUrl = "";

        MmapLoggerBuilder(String name) {
            this.name = name;
        }

        @Override
        public LoggerBuilder setSchemaUrl(String schemaUrl) {
            this.schemaUrl = schemaUrl == null ? "" : schemaUrl;
            return this;
        }

        @Override
        public LoggerBuilder setInstrumentationVersion(String instrumentationScopeVersion) {
            this.version = instrumentationScopeVersion == null ? "" : instrumentationScopeVersion;
            return this;
        }

        @Override
        public Logger build() {
            ScopeKey key = new ScopeKey(name, version, schemaUrl);
            MmapLogger cached = loggers.get(key);
            if (cached != null) {
                return cached;
            }
            if (loggersSize.get() >= MAX_SCOPES || mmapFile.isClosed()) {
                return droppingLogger;
            }
            try {
                DictionaryStore dict = mmapFile.dictionary();
                int nameRef = dict.internString(key.name());
                int verRef = dict.internString(key.version());
                int schemaRef = dict.internString(key.schemaUrl());
                int scopeRef = dict.internScope(
                        new DictionaryCodec.ScopeEntry(resourceRef, nameRef, verRef, schemaRef, 0, List.of()));
                MmapLogger created = new MmapLogger(scopeRef);
                if (loggersSize.get() < MAX_SCOPES) {
                    MmapLogger existing = loggers.putIfAbsent(key, created);
                    if (existing != null) {
                        return existing;
                    }
                    loggersSize.incrementAndGet();
                }
                return created;
            } catch (WireException | IllegalStateException e) {
                if (!mmapFile.isClosed()) {
                    writeErrLog.logWarning("Failed to register logger scope " + name, e);
                }
                mmapFile.logsLane().recordDrop(0);
                return droppingLogger;
            }
        }
    }

    public final class MmapLogger implements Logger {
        private final int scopeRef;

        MmapLogger(int scopeRef) {
            this.scopeRef = scopeRef;
        }

        @Override
        public MmapLogRecordBuilder logRecordBuilder() {
            if (!Thread.currentThread().isVirtual()) {
                MmapLogRecordBuilder b = localLogBuilder.get();
                if (b != null) {
                    localLogBuilder.set(null); // Take from slot: abandoned builders never leak
                    b.reset(MmapLoggerProvider.this, scopeRef);
                    return b;
                }
                return new MmapLogRecordBuilder(Thread.currentThread(), MmapLoggerProvider.this, scopeRef);
            }
            return new MmapLogRecordBuilder(null, MmapLoggerProvider.this, scopeRef);
        }
    }

    public static final class MmapLogRecordBuilder implements LogRecordBuilder {
        private final Thread ownerThread; // non-null only for platform-thread poolable builder
        private MmapLoggerProvider provider;
        private int scopeRef;
        private long timestampNs = 0L;
        private long observedTimestampNs = 0L;
        private boolean hasObservedTs = false;
        private Context context;
        private int severityNumber = 0;
        private String severityText;
        private String eventName;
        private String bodyString;
        private Value<?> rawBodyValue;

        // 4 inline attribute slots with deferred key interning (zero pre-drop dictionary spilling!)
        private int inlineCount = 0;
        private String ks0, ks1, ks2, ks3;
        private byte t0, t1, t2, t3;
        private String o0, o1, o2, o3;
        private long v0, v1, v2, v3;
        private List<PendingAttr> extraAttrs;

        MmapLogRecordBuilder(Thread ownerThread, MmapLoggerProvider provider, int scopeRef) {
            this.ownerThread = ownerThread;
            reset(provider, scopeRef);
        }

        void reset(MmapLoggerProvider provider, int scopeRef) {
            this.provider = provider;
            this.scopeRef = scopeRef;
            this.timestampNs = 0L;
            this.observedTimestampNs = 0L;
            this.hasObservedTs = false;
            this.context = null;
            this.severityNumber = 0;
            this.severityText = null;
            this.eventName = null;
            this.bodyString = null;
            this.rawBodyValue = null;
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
        }

        private void releaseIfPooled() {
            MmapLoggerProvider p = this.provider;
            this.provider = null;
            this.context = null;
            this.severityText = null;
            this.eventName = null;
            this.bodyString = null;
            this.rawBodyValue = null;
            this.ks0 = null;
            this.ks1 = null;
            this.ks2 = null;
            this.ks3 = null;
            this.o0 = null;
            this.o1 = null;
            this.o2 = null;
            this.o3 = null;
            this.extraAttrs = null;
            this.inlineCount = 0;
            if (ownerThread == Thread.currentThread() && p != null && !p.mmapFile.isClosed()) {
                p.localLogBuilder.set(this);
            }
        }

        public MmapLogRecordBuilder setEventName(String eventName) {
            this.eventName = eventName;
            return this;
        }

        @Override
        public MmapLogRecordBuilder setTimestamp(long timestamp, TimeUnit unit) {
            if (unit != null) {
                this.timestampNs = unit.toNanos(timestamp);
            }
            return this;
        }

        @Override
        public MmapLogRecordBuilder setTimestamp(Instant instant) {
            if (instant != null) {
                this.timestampNs = OtelConverters.instantToEpochNanos(instant);
            }
            return this;
        }

        @Override
        public MmapLogRecordBuilder setObservedTimestamp(long timestamp, TimeUnit unit) {
            if (unit != null) {
                this.observedTimestampNs = unit.toNanos(timestamp);
                this.hasObservedTs = true;
            }
            return this;
        }

        @Override
        public MmapLogRecordBuilder setObservedTimestamp(Instant instant) {
            if (instant != null) {
                this.observedTimestampNs = OtelConverters.instantToEpochNanos(instant);
                this.hasObservedTs = true;
            }
            return this;
        }

        @Override
        public MmapLogRecordBuilder setContext(Context context) {
            this.context = context;
            return this;
        }

        @Override
        public MmapLogRecordBuilder setSeverity(Severity severity) {
            if (severity != null) {
                this.severityNumber = severity.getSeverityNumber();
            }
            return this;
        }

        @Override
        public MmapLogRecordBuilder setSeverityText(String severityText) {
            this.severityText = severityText;
            return this;
        }

        @Override
        public MmapLogRecordBuilder setBody(String body) {
            this.bodyString = body;
            this.rawBodyValue = null;
            return this;
        }

        @Override
        public MmapLogRecordBuilder setBody(Value<?> body) {
            this.bodyString = null;
            this.rawBodyValue = body;
            return this;
        }

        @Override
        public <T> MmapLogRecordBuilder setAttribute(AttributeKey<T> key, T value) {
            if (key == null || key.getKey().isEmpty() || value == null) {
                return this;
            }
            String k = key.getKey();
            switch (key.getType()) {
                case STRING -> {
                    String s = (String) value;
                    addInlineAttr(k, TlvCodec.INLINE_STRING, s, 0L);
                    if (eventName == null && "event.name".equals(k)) {
                        eventName = s;
                    }
                }
                case LONG -> addInlineAttr(k, TlvCodec.INLINE_LONG, null, ((Long) value).longValue());
                case DOUBLE -> addInlineAttr(k, TlvCodec.INLINE_DOUBLE, null, Double.doubleToRawLongBits(((Double) value).doubleValue()));
                case BOOLEAN -> addInlineAttr(k, TlvCodec.INLINE_BOOL, null, ((Boolean) value).booleanValue() ? 1L : 0L);
                default -> {
                    MmapLoggerProvider p = this.provider;
                    if (p != null && !p.mmapFile.isClosed()) {
                        addExtraAttr(k, OtelConverters.attributeToAnyValue(p.mmapFile.dictionary(), key, value));
                    }
                }
            }
            return this;
        }

        private void addInlineAttr(String key, byte type, String strVal, long longVal) {
            if (extraAttrs != null) {
                addExtraAttr(key, MmapTracerProvider.inlineToAnyValue(type, strVal, longVal));
                return;
            }
            switch (inlineCount) {
                case 0 -> { ks0 = key; t0 = type; o0 = strVal; v0 = longVal; inlineCount = 1; }
                case 1 -> { ks1 = key; t1 = type; o1 = strVal; v1 = longVal; inlineCount = 2; }
                case 2 -> { ks2 = key; t2 = type; o2 = strVal; v2 = longVal; inlineCount = 3; }
                case 3 -> { ks3 = key; t3 = type; o3 = strVal; v3 = longVal; inlineCount = 4; }
                default -> addExtraAttr(key, MmapTracerProvider.inlineToAnyValue(type, strVal, longVal));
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
            if (inlineCount > 0) out.add(new PendingAttr(ks0, MmapTracerProvider.inlineToAnyValue(t0, o0, v0)));
            if (inlineCount > 1) out.add(new PendingAttr(ks1, MmapTracerProvider.inlineToAnyValue(t1, o1, v1)));
            if (inlineCount > 2) out.add(new PendingAttr(ks2, MmapTracerProvider.inlineToAnyValue(t2, o2, v2)));
            if (inlineCount > 3) out.add(new PendingAttr(ks3, MmapTracerProvider.inlineToAnyValue(t3, o3, v3)));
            if (extraAttrs != null) {
                out.addAll(extraAttrs);
            }
            return out;
        }

        @Override
        public void emit() {
            MmapLoggerProvider p = this.provider;
            if (p == null) {
                return;
            }
            try {
                if (p.mmapFile.isClosed()) {
                    return;
                }
                if (scopeRef == 0) {
                    p.mmapFile.logsLane().recordDrop(0);
                    return;
                }
                if (rawBodyValue == null && extraAttrs == null && inlineCount == 0 && eventName == null && context == null) {
                    Context ctx = Context.current();
                    if (ctx == Context.root()) {
                        long nowNs = MmapConfig.currentEpochNanos();
                        long ts = timestampNs != 0L ? timestampNs : nowNs;
                        long obsTs = hasObservedTs ? observedTimestampNs : nowNs;
                        int sevBytes = (severityText != null && !severityText.isEmpty()) ? WireBuffer.utf8Length(severityText) : 0;
                        int bodyStrBytes = bodyString != null ? WireBuffer.utf8Length(bodyString) : 0;
                        if (sevBytes > 0xFFFF || bodyStrBytes > 0xFFFF) {
                            p.mmapFile.logsLane().recordDrop(Math.min(Integer.MAX_VALUE, 24 + sevBytes + bodyStrBytes));
                            return;
                        }
                        int totalSize = 24
                                + (sevBytes > 0 ? 2 + sevBytes : 0)
                                + (bodyString != null ? (bodyStrBytes <= 255 ? 2 : 3) + bodyStrBytes : 0);
                        if (totalSize <= p.mmapFile.logsLane().maxPayloadSize()) {
                            p.mmapFile.logsLane().writeLogEventNoAttrsFast(
                                    scopeRef, ts, severityNumber, obsTs, 0,
                                    false, 0L, 0L, 0L, 0,
                                    severityText, bodyString);
                            return;
                        }
                    }
                }
                emitGeneral(p);
            } catch (WireException | IllegalStateException e) {
                if (!p.mmapFile.isClosed()) {
                    p.writeErrLog.logWarning("Failed to emit log record", e);
                }
                p.mmapFile.logsLane().recordDrop(0);
            } finally {
                releaseIfPooled();
            }
        }

        private void emitGeneral(MmapLoggerProvider p) {
            long nowNs = MmapConfig.currentEpochNanos();
            long ts = timestampNs != 0L ? timestampNs : nowNs;
            long obsTs = hasObservedTs ? observedTimestampNs : nowNs;

            boolean hasSpanCtx = false;
            long traceIdHi = 0L;
            long traceIdLo = 0L;
            long spanId = 0L;
            int spanFlags = 0;
            SpanContextData fallbackSpanCtx = null;

            Context ctx = context != null ? context : Context.current();
            if (ctx != Context.root()) {
                Span span = Span.fromContextOrNull(ctx);
                if (span instanceof MmapTracerProvider.MmapSpan ms) {
                    hasSpanCtx = true;
                    traceIdHi = ms.traceIdHi;
                    traceIdLo = ms.traceIdLo;
                    spanId = ms.spanId;
                    spanFlags = Byte.toUnsignedInt(ms.traceFlags);
                } else if (span != null) {
                    SpanContext sc = span.getSpanContext();
                    if (sc.isValid()) {
                        fallbackSpanCtx = OtelConverters.toSpanContextData(sc);
                        hasSpanCtx = fallbackSpanCtx != null;
                    }
                }
            }

            boolean hasEventName = eventName != null && !eventName.isEmpty();
            int maxPayload = p.mmapFile.logsLane().maxPayloadSize();
            int sevBytes = (severityText != null && !severityText.isEmpty()) ? WireBuffer.utf8Length(severityText) : 0;
            if (sevBytes > 0xFFFF) {
                p.mmapFile.logsLane().recordDrop(sevBytes);
                return;
            }
            int baseSize = 24 // 16 header + 8 observed_ts
                    + (hasEventName ? 4 : 0)
                    + (hasSpanCtx ? SpanContextData.WIRE_SIZE : 0)
                    + (sevBytes > 0 ? 2 + sevBytes : 0);

            int estBodySize;
            if (rawBodyValue != null) {
                estBodySize = OtelConverters.estimateValueSize(rawBodyValue);
            } else if (bodyString != null) {
                int bodyStrBytes = WireBuffer.utf8Length(bodyString);
                if (bodyStrBytes > 0xFFFF) {
                    p.mmapFile.logsLane().recordDrop(bodyStrBytes);
                    return;
                }
                estBodySize = (bodyStrBytes <= 255 ? 2 : 3) + bodyStrBytes;
            } else {
                estBodySize = 0;
            }

            int fullBaseSize = baseSize + estBodySize;
            if (fullBaseSize > maxPayload) {
                // Zero pre-drop dictionary spilling: drop BEFORE interning eventName, body KV keys, or attr keys!
                p.mmapFile.logsLane().recordDrop(fullBaseSize);
                return;
            }

            DictionaryStore dict = p.mmapFile.dictionary();
            if (rawBodyValue == null && extraAttrs == null && fallbackSpanCtx == null) {
                int totalSize = fullBaseSize;
                if (inlineCount > 0) totalSize += TlvCodec.encodedInlineAttrSize(t0, o0, v0);
                if (inlineCount > 1) totalSize += TlvCodec.encodedInlineAttrSize(t1, o1, v1);
                if (inlineCount > 2) totalSize += TlvCodec.encodedInlineAttrSize(t2, o2, v2);
                if (inlineCount > 3) totalSize += TlvCodec.encodedInlineAttrSize(t3, o3, v3);

                if (totalSize <= maxPayload) {
                    int eventNameRef = hasEventName ? dict.internString(eventName) : 0;
                    int k0 = inlineCount > 0 ? dict.internString(ks0) : 0;
                    int k1 = inlineCount > 1 ? dict.internString(ks1) : 0;
                    int k2 = inlineCount > 2 ? dict.internString(ks2) : 0;
                    int k3 = inlineCount > 3 ? dict.internString(ks3) : 0;
                    p.mmapFile.logsLane().writeLogEventInlineFast(
                            scopeRef, ts, severityNumber, obsTs, eventNameRef,
                            hasSpanCtx, traceIdHi, traceIdLo, spanId, spanFlags,
                            severityText, bodyString, inlineCount,
                            k0, t0, o0, v0,
                            k1, t1, o1, v1,
                            k2, t2, o2, v2,
                            k3, t3, o3, v3);
                    return;
                }
            }

            emitSlow(p, dict, ts, obsTs, hasEventName, hasSpanCtx, traceIdHi, traceIdLo, spanId, spanFlags,
                    fallbackSpanCtx, fullBaseSize, maxPayload);
        }

        private void emitSlow(
                MmapLoggerProvider p, DictionaryStore dict,
                long ts, long obsTs, boolean hasEventName, boolean hasSpanCtx,
                long traceIdHi, long traceIdLo, long spanId, int spanFlags,
                SpanContextData fallbackSpanCtx, int fullBaseSize, int maxPayload) {
            int eventNameRef = hasEventName ? dict.internString(eventName) : 0;
            AnyValue body = rawBodyValue != null
                    ? OtelConverters.valueToAnyValue(dict, rawBodyValue)
                    : (bodyString != null ? AnyValue.ofString(bodyString) : null);

            if (hasSpanCtx && fallbackSpanCtx == null) {
                byte[] tid = new byte[16];
                OtelConverters.putBigEndianLong(tid, 0, traceIdHi);
                OtelConverters.putBigEndianLong(tid, 8, traceIdLo);
                byte[] sid = new byte[8];
                OtelConverters.putBigEndianLong(sid, 0, spanId);
                fallbackSpanCtx = new SpanContextData(tid, sid, spanFlags);
            }

            List<PendingAttr> pendingAttrs = (inlineCount == 0 && extraAttrs == null)
                    ? List.of()
                    : collectAllPendingAttrs();
            List<AnyValue.TlvAttr> fitted = pendingAttrs.isEmpty() ? List.of() : new ArrayList<>(pendingAttrs.size());
            int used = fullBaseSize;
            int dropped = 0;
            for (PendingAttr pa : pendingAttrs) {
                int sz = TlvCodec.encodedAttrSizeKeyRef32(pa.value());
                if (used + sz <= maxPayload - (dropped > 0 ? 4 : 0)) {
                    int keyRef = dict.internString(pa.key());
                    fitted.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(keyRef), pa.value()));
                    used += sz;
                } else {
                    dropped++;
                }
            }
            if (dropped > 0 && used + 4 > maxPayload) {
                while (!fitted.isEmpty() && used + 4 > maxPayload) {
                    AnyValue.TlvAttr removed = fitted.remove(fitted.size() - 1);
                    used -= TlvCodec.encodedSize(removed);
                    dropped++;
                }
                if (used + 4 > maxPayload) {
                    p.mmapFile.logsLane().recordDrop(used + 4);
                    return;
                }
            }

            p.mmapFile.writeLogEvent(new Codec01.LogEvent(
                    scopeRef, ts, severityNumber, obsTs, true,
                    eventNameRef, dropped, fallbackSpanCtx, severityText, body, fitted));
        }
    }
}
