package otel

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/embedded"
	"go.opentelemetry.io/otel/trace"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
)

// LoggerProvider implements go.opentelemetry.io/otel/log.LoggerProvider.
type LoggerProvider struct {
	embedded.LoggerProvider
	provider *Provider
}

func newLoggerProvider(p *Provider) *LoggerProvider {
	return &LoggerProvider{provider: p}
}

// Logger returns an OpenTelemetry log.Logger bound to an interned InstrumentationScope.
func (lp *LoggerProvider) Logger(name string, options ...log.LoggerOption) log.Logger {
	cfg := log.NewLoggerConfig(options...)
	scopeRef := lp.provider.internScope(
		name,
		cfg.InstrumentationVersion(),
		cfg.SchemaURL(),
		cfg.InstrumentationAttributes(),
	)
	return &logger{
		provider: lp.provider,
		scopeRef: scopeRef,
	}
}

type logger struct {
	embedded.Logger
	provider *Provider
	scopeRef uint32
}

func (l *logger) Enabled(_ context.Context, _ log.EnabledParameters) bool {
	return !l.provider.closed.Load()
}

func (l *logger) Emit(ctx context.Context, record log.Record) {
	if l.provider.closed.Load() {
		return
	}

	dict := l.provider.writer.Dict()
	ev := mmap.LogEvent{
		ScopeRef: l.scopeRef,
	}

	ts := record.Timestamp()
	obsTS := record.ObservedTimestamp()
	var now uint64
	if ts.IsZero() || obsTS.IsZero() {
		now = safeUnixNano(time.Now())
	}
	if !ts.IsZero() {
		ev.TimeUnixNano = safeUnixNano(ts)
	} else {
		ev.TimeUnixNano = now
	}

	ev.HasObservedTS = true
	if !obsTS.IsZero() {
		ev.ObservedTimeUnixNano = safeUnixNano(obsTS)
	} else {
		ev.ObservedTimeUnixNano = now
	}

	sev := int(record.Severity())
	if sev >= 0 && sev <= 24 {
		ev.SeverityNumber = uint8(sev)
	}

	if sevText := record.SeverityText(); sevText != "" {
		ev.HasSeverityText = true
		ev.SeverityText = sevText
	}

	if eventName := record.EventName(); eventName != "" {
		if ref, err := dict.InternString(eventName); err == nil && ref != 0 {
			ev.HasEventName = true
			ev.EventNameRef = ref
		} else if err != nil {
			l.provider.handleWriteError(err)
		}
	}

	if ctx != nil {
		if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
			ev.HasSpanContext = true
			// Per OTLP Logs proto spec, LogRecord.flags carries only the 8-bit W3C trace flags (bits 0..7).
			var wsc mmap.SpanContext
			tid := sc.TraceID()
			sid := sc.SpanID()
			copy(wsc.TraceID[:], tid[:])
			copy(wsc.SpanID[:], sid[:])
			wsc.Flags = uint32(sc.TraceFlags())
			ev.SpanContext = wsc
		}
	}

	body := record.Body()
	if body.Type() != attribute.EMPTY {
		if wireBody, err := convertValue(dict, body, 0); err == nil {
			ev.HasBody = true
			ev.Body = wireBody
		} else {
			l.provider.handleWriteError(err)
		}
	}

	if n := record.AttributesLen(); n > 0 {
		attrs := make([]mmap.Attr, 0, n)
		var dropped uint32
		record.WalkAttributes(func(kv attribute.KeyValue) bool {
			if kv.Key == "" {
				return true
			}
			if a, err := convertKeyValue(dict, kv); err == nil {
				attrs = append(attrs, a)
			} else {
				dropped++
			}
			return true
		})
		ev.Attributes = attrs
		if dropped > 0 {
			ev.HasDroppedAttrs = true
			ev.DroppedAttributesCount = dropped
		}
	}

	if l.provider.closed.Load() {
		return
	}
	if err := l.provider.writer.WriteLogEvent(&ev); err != nil {
		l.provider.handleWriteError(err)
	}
}
