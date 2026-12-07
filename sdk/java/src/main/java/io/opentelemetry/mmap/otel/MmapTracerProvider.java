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
import io.opentelemetry.mmap.wire.TlvCodec;
import io.opentelemetry.mmap.wire.WireBuffer;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * OpenTelemetry {@link TracerProvider} backed by OTLP-MMAP v2 crash-immediate Codec {@code 0x01} SpanEvents.
 */
public final class MmapTracerProvider implements TracerProvider {

    private final MmapFile mmapFile;
    private final int resourceRef;
    private final ConcurrentHashMap<ScopeKey, MmapTracer> tracers = new ConcurrentHashMap<>();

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
            return new MmapSpanBuilder(scopeRef, spanName == null ? "" : spanName);
        }
    }

    private final class MmapSpanBuilder implements SpanBuilder {
        private final int scopeRef;
        private final String name;
        private Context parentContext;
        private boolean noParent = false;
        private SpanKind spanKind = SpanKind.INTERNAL;
        private long startTimeNanos = 0L;
        private final List<AnyValue.TlvAttr> attributes = new ArrayList<>();
        private final List<Codec01.LinkRecord> links = new ArrayList<>();

        MmapSpanBuilder(int scopeRef, String name) {
            this.scopeRef = scopeRef;
            this.name = name;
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
                addAttr(key, AnyValue.ofString(value));
            }
            return this;
        }

        @Override
        public SpanBuilder setAttribute(String key, long value) {
            if (key != null && !key.isEmpty()) {
                addAttr(key, AnyValue.ofLong(value));
            }
            return this;
        }

        @Override
        public SpanBuilder setAttribute(String key, double value) {
            if (key != null && !key.isEmpty()) {
                addAttr(key, AnyValue.ofDouble(value));
            }
            return this;
        }

        @Override
        public SpanBuilder setAttribute(String key, boolean value) {
            if (key != null && !key.isEmpty()) {
                addAttr(key, AnyValue.ofBoolean(value));
            }
            return this;
        }

        @Override
        public <T> SpanBuilder setAttribute(AttributeKey<T> key, T value) {
            if (key != null && !key.getKey().isEmpty() && value != null) {
                addAttr(key.getKey(), OtelConverters.attributeToAnyValue(key, value));
            }
            return this;
        }

        private void addAttr(String key, AnyValue val) {
            int keyRef = mmapFile.dictionary().internString(key);
            attributes.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(keyRef), val));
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
            SpanContext parentSpanCtx = null;
            if (!noParent) {
                Context ctx = parentContext != null ? parentContext : Context.current();
                Span parentSpan = Span.fromContext(ctx);
                if (parentSpan != null && parentSpan.getSpanContext().isValid()) {
                    parentSpanCtx = parentSpan.getSpanContext();
                }
            }

            byte[] traceId = parentSpanCtx != null ? parentSpanCtx.getTraceIdBytes() : OtelConverters.randomTraceId();
            byte[] spanId = OtelConverters.randomSpanId();
            byte[] parentSpanId = parentSpanCtx != null ? parentSpanCtx.getSpanIdBytes() : null;
            TraceState traceState = parentSpanCtx != null ? parentSpanCtx.getTraceState() : TraceState.getDefault();
            String traceStateStr = OtelConverters.formatTraceState(traceState);
            int flags = 0x01 | 0x100; // SAMPLED | HAS_IS_REMOTE (IS_REMOTE=0)
            long startNs = startTimeNanos != 0L ? startTimeNanos : MmapConfig.currentEpochNanos();

            SpanContext spanContext = SpanContext.create(
                    OtelConverters.toHex(traceId),
                    OtelConverters.toHex(spanId),
                    TraceFlags.getSampled(),
                    traceState);

            // Split initial attributes if needed to strictly respect max_frame_size (zero dictionary spilling!)
            int maxPayload = mmapFile.tracesLane().maxPayloadSize();
            int baseSize = 48
                    + (parentSpanId != null ? 8 : 0)
                    + 2 + WireBuffer.utf8Length(name)
                    + (traceStateStr != null ? 2 + WireBuffer.utf8Length(traceStateStr) : 0);

            List<AnyValue.TlvAttr> firstBatch = new ArrayList<>();
            int idx = 0;
            int used = baseSize;
            while (idx < attributes.size()) {
                AnyValue.TlvAttr attr = attributes.get(idx);
                int sz = TlvCodec.encodedSize(attr);
                if (used + sz > maxPayload) {
                    break;
                }
                firstBatch.add(attr);
                used += sz;
                idx++;
            }

            mmapFile.writeSpanEvent(new Codec01.StartSpan(
                    scopeRef, traceId, spanId, startNs,
                    OtelConverters.toWireSpanKind(spanKind), flags,
                    parentSpanId, 0, name, traceStateStr, firstBatch));

            // Emit remaining attributes in split UpdateAttributes frames
            if (idx < attributes.size()) {
                emitSplitAttributes(scopeRef, traceId, spanId, attributes.subList(idx, attributes.size()));
            }

            // Emit links (splitting one per frame if needed)
            if (!links.isEmpty()) {
                emitSplitLinks(scopeRef, traceId, spanId, links);
            }

            return new MmapSpan(scopeRef, traceId, spanId, spanContext);
        }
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

    private final class MmapSpan implements Span {
        private final int scopeRef;
        private final byte[] traceId;
        private final byte[] spanId;
        private final SpanContext spanContext;
        private final AtomicBoolean ended = new AtomicBoolean(false);
        private volatile int statusCode = 0; // UNSET
        private volatile String statusMessage = null;

        MmapSpan(int scopeRef, byte[] traceId, byte[] spanId, SpanContext spanContext) {
            this.scopeRef = scopeRef;
            this.traceId = traceId;
            this.spanId = spanId;
            this.spanContext = spanContext;
        }

        @Override
        public <T> Span setAttribute(AttributeKey<T> key, T value) {
            if (ended.get() || key == null || key.getKey().isEmpty() || value == null) {
                return this;
            }
            int keyRef = mmapFile.dictionary().internString(key.getKey());
            AnyValue.TlvAttr attr = new AnyValue.TlvAttr(
                    Integer.toUnsignedLong(keyRef), OtelConverters.attributeToAnyValue(key, value));
            emitSplitAttributes(scopeRef, traceId, spanId, List.of(attr));
            return this;
        }

        @Override
        public Span setAllAttributes(Attributes attributes) {
            if (ended.get() || attributes == null || attributes.isEmpty()) {
                return this;
            }
            List<AnyValue.TlvAttr> attrs = OtelConverters.toTlvAttrs(mmapFile.dictionary(), attributes);
            emitSplitAttributes(scopeRef, traceId, spanId, attrs);
            return this;
        }

        @Override
        public Span addEvent(String name, Attributes attributes) {
            return addEvent(name, attributes, MmapConfig.currentEpochNanos(), TimeUnit.NANOSECONDS);
        }

        @Override
        public Span addEvent(String name, Attributes attributes, long timestamp, TimeUnit unit) {
            if (ended.get() || name == null) {
                return this;
            }
            long tsNs = unit != null ? unit.toNanos(timestamp) : MmapConfig.currentEpochNanos();
            List<AnyValue.TlvAttr> attrs = OtelConverters.toTlvAttrs(mmapFile.dictionary(), attributes);
            int maxPayload = mmapFile.tracesLane().maxPayloadSize();
            int size = 40 + 2 + WireBuffer.utf8Length(name);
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
                mmapFile.tracesLane().recordDrop(size);
                return this;
            }
            mmapFile.writeSpanEvent(new Codec01.AddEvent(scopeRef, traceId, spanId, tsNs, dropped, name, fitted));
            return this;
        }

        @Override
        public Span setStatus(StatusCode statusCode, String description) {
            if (ended.get() || statusCode == null) {
                return this;
            }
            int code = OtelConverters.toWireStatusCode(statusCode);
            this.statusCode = code;
            this.statusMessage = (statusCode == StatusCode.ERROR) ? description : null;
            mmapFile.writeSpanEvent(new Codec01.SetStatus(scopeRef, traceId, spanId, code, this.statusMessage));
            return this;
        }

        @Override
        public Span recordException(Throwable exception, Attributes additionalAttributes) {
            if (ended.get() || exception == null) {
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
            if (ended.get() || name == null) {
                return this;
            }
            mmapFile.writeSpanEvent(new Codec01.ChangeSpanName(scopeRef, traceId, spanId, name));
            return this;
        }

        @Override
        public Span addLink(SpanContext spanContext, Attributes attributes) {
            if (ended.get() || spanContext == null || !spanContext.isValid()) {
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
                    OtelConverters.toTlvAttrs(mmapFile.dictionary(), attributes));
            emitSplitLinks(scopeRef, traceId, spanId, List.of(lr));
            return this;
        }

        @Override
        public void end() {
            end(MmapConfig.currentEpochNanos(), TimeUnit.NANOSECONDS);
        }

        @Override
        public void end(long timestamp, TimeUnit unit) {
            if (!ended.compareAndSet(false, true)) {
                return;
            }
            long endNs = unit != null ? unit.toNanos(timestamp) : MmapConfig.currentEpochNanos();
            mmapFile.writeSpanEvent(new Codec01.EndSpan(
                    scopeRef, traceId, spanId, endNs, statusCode, false, 0, 0, 0, statusMessage));
        }

        @Override
        public SpanContext getSpanContext() {
            return spanContext;
        }

        @Override
        public boolean isRecording() {
            return !ended.get();
        }
    }
}
