package io.opentelemetry.mmap.otel;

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
import io.opentelemetry.mmap.transport.DictionaryStore;
import io.opentelemetry.mmap.transport.MmapConfig;
import io.opentelemetry.mmap.transport.MmapFile;
import io.opentelemetry.mmap.wire.AnyValue;
import io.opentelemetry.mmap.wire.Codec01;
import io.opentelemetry.mmap.wire.DictionaryCodec;
import io.opentelemetry.mmap.wire.SpanContextData;
import io.opentelemetry.mmap.wire.TlvCodec;
import io.opentelemetry.mmap.wire.WireBuffer;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * OpenTelemetry {@link LoggerProvider} backed by OTLP-MMAP v2 crash-immediate Codec {@code 0x01} LogEvents.
 */
public final class MmapLoggerProvider implements LoggerProvider {

    private final MmapFile mmapFile;
    private final int resourceRef;
    private final ConcurrentHashMap<ScopeKey, MmapLogger> loggers = new ConcurrentHashMap<>();
    private final ThreadLocal<MmapLogRecordBuilder> localLogBuilder =
            ThreadLocal.withInitial(() -> new MmapLogRecordBuilder(Thread.currentThread()));

    MmapLoggerProvider(MmapFile mmapFile, int resourceRef) {
        this.mmapFile = mmapFile;
        this.resourceRef = resourceRef;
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
            return loggers.computeIfAbsent(key, k -> {
                DictionaryStore dict = mmapFile.dictionary();
                int nameRef = dict.internString(k.name());
                int verRef = dict.internString(k.version());
                int schemaRef = dict.internString(k.schemaUrl());
                int scopeRef = dict.internScope(
                        new DictionaryCodec.ScopeEntry(resourceRef, nameRef, verRef, schemaRef, 0, List.of()));
                return new MmapLogger(scopeRef);
            });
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
                if (!b.inUse) {
                    b.reset(scopeRef);
                    return b;
                }
            }
            return new MmapLogRecordBuilder(scopeRef);
        }
    }

    public final class MmapLogRecordBuilder implements LogRecordBuilder {
        private final Thread ownerThread; // non-null only for thread-local pooled builder
        private boolean inUse;
        private int scopeRef;
        private long timestampNs = 0L;
        private long observedTimestampNs = 0L;
        private boolean hasObservedTs = false;
        private Context context;
        private int severityNumber = 0;
        private String severityText;
        private String eventName;
        private String bodyString;
        private AnyValue bodyValue;

        // 4 inline attribute slots (zero ArrayList/TlvAttr/AnyValue allocation on common 0..4-attr logs)
        private int inlineCount = 0;
        private int k0, k1, k2, k3;
        private byte t0, t1, t2, t3;
        private String o0, o1, o2, o3;
        private long v0, v1, v2, v3;
        private List<AnyValue.TlvAttr> extraAttrs;

        MmapLogRecordBuilder(Thread ownerThread) {
            this.ownerThread = ownerThread;
            this.inUse = false;
        }

        MmapLogRecordBuilder(int scopeRef) {
            this.ownerThread = null;
            this.inUse = true;
            this.scopeRef = scopeRef;
        }

        void reset(int scopeRef) {
            this.inUse = true;
            this.scopeRef = scopeRef;
            this.timestampNs = 0L;
            this.observedTimestampNs = 0L;
            this.hasObservedTs = false;
            this.context = null;
            this.severityNumber = 0;
            this.severityText = null;
            this.eventName = null;
            this.bodyString = null;
            this.bodyValue = null;
            this.inlineCount = 0;
        }

        private void releaseIfPooled() {
            if (ownerThread == Thread.currentThread()) {
                this.context = null;
                this.severityText = null;
                this.eventName = null;
                this.bodyString = null;
                this.bodyValue = null;
                this.o0 = null;
                this.o1 = null;
                this.o2 = null;
                this.o3 = null;
                this.extraAttrs = null;
                this.inlineCount = 0;
                this.inUse = false;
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
                this.timestampNs = instant.getEpochSecond() * 1_000_000_000L + instant.getNano();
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
                this.observedTimestampNs = instant.getEpochSecond() * 1_000_000_000L + instant.getNano();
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
            this.bodyValue = null;
            return this;
        }

        @Override
        public MmapLogRecordBuilder setBody(Value<?> body) {
            this.bodyString = null;
            this.bodyValue = body == null ? null : OtelConverters.valueToAnyValue(mmapFile.dictionary(), body);
            return this;
        }

        @Override
        public <T> MmapLogRecordBuilder setAttribute(AttributeKey<T> key, T value) {
            if (key == null || key.getKey().isEmpty() || value == null) {
                return this;
            }
            int keyRef = mmapFile.dictionary().internString(key.getKey());
            switch (key.getType()) {
                case STRING -> {
                    String s = (String) value;
                    addInlineAttr(keyRef, TlvCodec.INLINE_STRING, s, 0L);
                    if (eventName == null && "event.name".equals(key.getKey())) {
                        eventName = s;
                    }
                }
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
                default -> addExtraAttr(keyRef, MmapTracerProvider.inlineToAnyValue(type, strVal, longVal));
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
            if (inlineCount > 0) out.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(k0), MmapTracerProvider.inlineToAnyValue(t0, o0, v0)));
            if (inlineCount > 1) out.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(k1), MmapTracerProvider.inlineToAnyValue(t1, o1, v1)));
            if (inlineCount > 2) out.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(k2), MmapTracerProvider.inlineToAnyValue(t2, o2, v2)));
            if (inlineCount > 3) out.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(k3), MmapTracerProvider.inlineToAnyValue(t3, o3, v3)));
            if (extraAttrs != null) {
                out.addAll(extraAttrs);
            }
            return out;
        }

        @Override
        public void emit() {
            try {
                if (bodyValue == null && extraAttrs == null && inlineCount == 0 && eventName == null && context == null) {
                    Context ctx = Context.current();
                    if (ctx == Context.root()) {
                        long nowNs = MmapConfig.currentEpochNanos();
                        long ts = timestampNs != 0L ? timestampNs : nowNs;
                        long obsTs = hasObservedTs ? observedTimestampNs : nowNs;
                        int totalSize = 24
                                + (severityText != null && !severityText.isEmpty() ? 2 + WireBuffer.utf8Length(severityText) : 0)
                                + (bodyString != null ? TlvCodec.encodedStringAnyValueSize(bodyString) : 0);
                        if (totalSize <= mmapFile.logsLane().maxPayloadSize()) {
                            mmapFile.logsLane().writeLogEventNoAttrsFast(
                                    scopeRef, ts, severityNumber, obsTs, 0,
                                    false, 0L, 0L, 0L, 0,
                                    severityText, bodyString);
                            return;
                        }
                    }
                }
                emitGeneral();
            } finally {
                releaseIfPooled();
            }
        }

        private void emitGeneral() {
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
                    spanFlags = OtelConverters.SPAN_FLAG_SAMPLED_LOCAL;
                } else if (span != null) {
                    SpanContext sc = span.getSpanContext();
                    if (sc.isValid()) {
                        fallbackSpanCtx = OtelConverters.toSpanContextData(sc);
                        hasSpanCtx = fallbackSpanCtx != null;
                    }
                }
            }

            int eventNameRef = (eventName != null && !eventName.isEmpty())
                    ? mmapFile.dictionary().internString(eventName)
                    : 0;

            int maxPayload = mmapFile.logsLane().maxPayloadSize();
            int baseSize = 24 // 16 header + 8 observed_ts
                    + (eventNameRef != 0 ? 4 : 0)
                    + (hasSpanCtx ? SpanContextData.WIRE_SIZE : 0)
                    + (severityText != null && !severityText.isEmpty() ? 2 + WireBuffer.utf8Length(severityText) : 0);

            if (bodyValue == null && extraAttrs == null && fallbackSpanCtx == null) {
                int totalSize = baseSize + (bodyString != null ? TlvCodec.encodedStringAnyValueSize(bodyString) : 0);
                if (inlineCount > 0) totalSize += TlvCodec.encodedInlineAttrSize(t0, o0, v0);
                if (inlineCount > 1) totalSize += TlvCodec.encodedInlineAttrSize(t1, o1, v1);
                if (inlineCount > 2) totalSize += TlvCodec.encodedInlineAttrSize(t2, o2, v2);
                if (inlineCount > 3) totalSize += TlvCodec.encodedInlineAttrSize(t3, o3, v3);

                if (totalSize <= maxPayload) {
                    mmapFile.logsLane().writeLogEventInlineFast(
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

            emitSlow(ts, obsTs, eventNameRef, hasSpanCtx, traceIdHi, traceIdLo, spanId, spanFlags,
                    fallbackSpanCtx, baseSize, maxPayload);
        }

        private void emitSlow(
                long ts, long obsTs, int eventNameRef, boolean hasSpanCtx,
                long traceIdHi, long traceIdLo, long spanId, int spanFlags,
                SpanContextData fallbackSpanCtx, int baseSize, int maxPayload) {
            AnyValue body = bodyValue != null ? bodyValue : (bodyString != null ? AnyValue.ofString(bodyString) : null);
            int fullBaseSize = baseSize + (body != null ? TlvCodec.encodedSize(body) : 0);
            if (fullBaseSize > maxPayload) {
                mmapFile.logsLane().recordDrop(fullBaseSize);
                return;
            }

            if (hasSpanCtx && fallbackSpanCtx == null) {
                byte[] tid = new byte[16];
                OtelConverters.putBigEndianLong(tid, 0, traceIdHi);
                OtelConverters.putBigEndianLong(tid, 8, traceIdLo);
                byte[] sid = new byte[8];
                OtelConverters.putBigEndianLong(sid, 0, spanId);
                fallbackSpanCtx = new SpanContextData(tid, sid, spanFlags);
            }

            List<AnyValue.TlvAttr> allAttrs = (inlineCount == 0 && extraAttrs == null)
                    ? List.of()
                    : materializeAllAttrs();
            List<AnyValue.TlvAttr> fitted = allAttrs.isEmpty() ? List.of() : new ArrayList<>(allAttrs.size());
            int used = fullBaseSize;
            int dropped = 0;
            for (AnyValue.TlvAttr attr : allAttrs) {
                int sz = TlvCodec.encodedSize(attr);
                if (used + sz <= maxPayload - (dropped > 0 ? 4 : 0)) {
                    fitted.add(attr);
                    used += sz;
                } else {
                    dropped++;
                }
            }
            if (dropped > 0 && used + 4 > maxPayload && !fitted.isEmpty()) {
                fitted.remove(fitted.size() - 1);
                dropped++;
            }

            mmapFile.writeLogEvent(new Codec01.LogEvent(
                    scopeRef, ts, severityNumber, obsTs, true,
                    eventNameRef, dropped, fallbackSpanCtx, severityText, body, fitted));
        }
    }
}
