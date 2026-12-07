package io.opentelemetry.mmap.otel;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Value;
import io.opentelemetry.api.logs.LogRecordBuilder;
import io.opentelemetry.api.logs.Logger;
import io.opentelemetry.api.logs.LoggerBuilder;
import io.opentelemetry.api.logs.LoggerProvider;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.trace.Span;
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
            return new MmapLogRecordBuilder(scopeRef);
        }
    }

    public final class MmapLogRecordBuilder implements LogRecordBuilder {
        private final int scopeRef;
        private long timestampNs = 0L;
        private long observedTimestampNs = 0L;
        private boolean hasObservedTs = false;
        private Context context;
        private int severityNumber = 0;
        private String severityText;
        private String eventName;
        private AnyValue body;
        private final List<AnyValue.TlvAttr> attributes = new ArrayList<>();

        MmapLogRecordBuilder(int scopeRef) {
            this.scopeRef = scopeRef;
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
            this.body = body == null ? null : AnyValue.ofString(body);
            return this;
        }

        @Override
        public MmapLogRecordBuilder setBody(Value<?> body) {
            this.body = body == null ? null : OtelConverters.valueToAnyValue(mmapFile.dictionary(), body);
            return this;
        }

        @Override
        public <T> MmapLogRecordBuilder setAttribute(AttributeKey<T> key, T value) {
            if (key != null && !key.getKey().isEmpty() && value != null) {
                int keyRef = mmapFile.dictionary().internString(key.getKey());
                attributes.add(new AnyValue.TlvAttr(
                        Integer.toUnsignedLong(keyRef),
                        OtelConverters.attributeToAnyValue(key, value)));
                if (eventName == null && "event.name".equals(key.getKey()) && value instanceof String s) {
                    eventName = s;
                }
            }
            return this;
        }

        @Override
        public void emit() {
            long nowNs = MmapConfig.currentEpochNanos();
            long ts = timestampNs != 0L ? timestampNs : nowNs;
            long obsTs = hasObservedTs ? observedTimestampNs : nowNs;

            Context ctx = context != null ? context : Context.current();
            Span span = Span.fromContextOrNull(ctx);
            SpanContextData spanCtx = span != null ? OtelConverters.toSpanContextData(span.getSpanContext()) : null;

            int eventNameRef = (eventName != null && !eventName.isEmpty())
                    ? mmapFile.dictionary().internString(eventName)
                    : 0;

            // Enforce max_frame_size cleanly (never spill to dictionary!)
            int maxPayload = mmapFile.logsLane().maxPayloadSize();
            int baseSize = 16
                    + 8 // observed_ts
                    + (eventNameRef != 0 ? 4 : 0)
                    + (spanCtx != null ? SpanContextData.WIRE_SIZE : 0)
                    + (severityText != null && !severityText.isEmpty() ? 2 + WireBuffer.utf8Length(severityText) : 0)
                    + (body != null ? TlvCodec.encodedSize(body) : 0);

            if (baseSize > maxPayload) {
                mmapFile.logsLane().recordDrop(baseSize);
                return;
            }

            List<AnyValue.TlvAttr> fitted = new ArrayList<>(attributes.size());
            int used = baseSize;
            int dropped = 0;
            for (AnyValue.TlvAttr attr : attributes) {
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
                    eventNameRef, dropped, spanCtx, severityText, body, fitted));
        }
    }
}
