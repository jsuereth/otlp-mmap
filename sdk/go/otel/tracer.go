package otel

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/embedded"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
)

// fastIDGen generates W3C 128-bit TraceIDs and 64-bit SpanIDs using splitmix64/xorshift64*
// seeded once from crypto/rand (zero OS syscalls and zero allocations per span).
type fastIDGen struct {
	state atomic.Uint64
}

func newFastIDGen() *fastIDGen {
	var seed [8]byte
	_, _ = rand.Read(seed[:])
	s := binary.LittleEndian.Uint64(seed[:])
	if s == 0 {
		s = uint64(time.Now().UnixNano()) | 1
	}
	g := &fastIDGen{}
	g.state.Store(s)
	return g
}

func (g *fastIDGen) nextU64() uint64 {
	x := g.state.Add(0x9E3779B97F4A7C15)
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	x ^= x >> 31
	if x == 0 {
		return 1
	}
	return x
}

func (g *fastIDGen) newTraceID() trace.TraceID {
	var tid trace.TraceID
	binary.LittleEndian.PutUint64(tid[0:8], g.nextU64())
	binary.LittleEndian.PutUint64(tid[8:16], g.nextU64())
	return tid
}

func (g *fastIDGen) newSpanID() trace.SpanID {
	var sid trace.SpanID
	binary.LittleEndian.PutUint64(sid[0:8], g.nextU64())
	return sid
}

// TracerProvider implements go.opentelemetry.io/otel/trace.TracerProvider.
type TracerProvider struct {
	embedded.TracerProvider
	provider *Provider
	idGen    *fastIDGen
}

func newTracerProvider(p *Provider) *TracerProvider {
	return &TracerProvider{
		provider: p,
		idGen:    newFastIDGen(),
	}
}

// Tracer returns an OpenTelemetry trace.Tracer bound to an interned InstrumentationScope.
func (tp *TracerProvider) Tracer(name string, options ...trace.TracerOption) trace.Tracer {
	cfg := trace.NewTracerConfig(options...)
	scopeRef := tp.provider.internScope(
		name,
		cfg.InstrumentationVersion(),
		cfg.SchemaURL(),
		cfg.InstrumentationAttributes(),
	)
	return &tracer{
		tp:       tp,
		scopeRef: scopeRef,
	}
}

type tracer struct {
	embedded.Tracer
	tp       *TracerProvider
	scopeRef uint32
}

const (
	// traceFlagsRandom is the W3C Trace Context Level 2 RANDOM trace flag bit (0x02).
	traceFlagsRandom trace.TraceFlags = 0x02
	// traceFlagsW3CMask masks recognized W3C Trace Context Level 2 trace flags (SAMPLED | RANDOM).
	traceFlagsW3CMask trace.TraceFlags = trace.FlagsSampled | traceFlagsRandom
)

func (t *tracer) Start(ctx context.Context, spanName string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg := trace.NewSpanStartConfig(opts...)

	var traceID trace.TraceID
	var parentSpanID [8]byte
	var hasParent bool
	var parentIsRemote bool
	var traceState trace.TraceState
	traceFlags := traceFlagsW3CMask

	if !cfg.NewRoot() {
		parentSC := trace.SpanContextFromContext(ctx)
		if parentSC.IsValid() {
			traceID = parentSC.TraceID()
			psid := parentSC.SpanID()
			copy(parentSpanID[:], psid[:])
			hasParent = true
			parentIsRemote = parentSC.IsRemote()
			traceFlags = parentSC.TraceFlags() & traceFlagsW3CMask
			traceState = parentSC.TraceState()
		}
	}
	if !traceID.IsValid() {
		traceID = t.tp.idGen.newTraceID()
		traceFlags = traceFlagsW3CMask
	}
	spanID := t.tp.idGen.newSpanID()

	recording := !t.tp.provider.closed.Load()
	if !recording {
		traceFlags &^= trace.FlagsSampled
	}

	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: traceFlags,
		TraceState: traceState,
		Remote:     false,
	})

	startTime := cfg.Timestamp()
	if startTime.IsZero() {
		startTime = time.Now()
	}

	s := &span{
		tracer:    t,
		sc:        sc,
		recording: recording,
	}

	if s.recording && !t.tp.provider.closed.Load() {
		dict := t.tp.provider.writer.Dict()
		attrs, dropped := convertKeyValuesWithDrops(dict, cfg.Attributes())

		tsStr := traceState.String()
		flags := uint32(sc.TraceFlags()) | 0x100 // CONTEXT_HAS_IS_REMOTE_MASK
		if parentIsRemote {
			flags |= 0x200 // CONTEXT_IS_REMOTE_MASK
		}
		ev := mmap.SpanEvent{
			EventKind:              mmap.SpanEventStart,
			ScopeRef:               t.scopeRef,
			TimestampNs:            safeUnixNano(startTime),
			SpanKind:               mapSpanKind(cfg.SpanKind()),
			Flags:                  flags,
			HasParentSpanID:        hasParent,
			ParentSpanID:           parentSpanID,
			HasTraceState:          tsStr != "",
			TraceState:             tsStr,
			HasDroppedAttrs:        dropped > 0,
			DroppedAttributesCount: dropped,
			Name:                   spanName,
			Attributes:             attrs,
		}
		copy(ev.TraceID[:], traceID[:])
		copy(ev.SpanID[:], spanID[:])
		if err := t.tp.provider.writer.WriteSpanEvent(&ev); err != nil {
			t.tp.provider.handleWriteError(err)
		}

		if links := cfg.Links(); len(links) > 0 {
			s.emitLinks(links)
		}
	}

	return trace.ContextWithSpan(ctx, s), s
}

func mapSpanKind(k trace.SpanKind) uint8 {
	switch k {
	case trace.SpanKindUnspecified, trace.SpanKindInternal:
		return mmap.SpanKindInternal
	case trace.SpanKindServer:
		return mmap.SpanKindServer
	case trace.SpanKindClient:
		return mmap.SpanKindClient
	case trace.SpanKindProducer:
		return mmap.SpanKindProducer
	case trace.SpanKindConsumer:
		return mmap.SpanKindConsumer
	default:
		return mmap.SpanKindInternal
	}
}

func mapStatusCode(c codes.Code) uint8 {
	switch c {
	case codes.Ok:
		return mmap.StatusCodeOK
	case codes.Error:
		return mmap.StatusCodeError
	default:
		return mmap.StatusCodeUnset
	}
}

type span struct {
	embedded.Span
	tracer *tracer
	sc     trace.SpanContext

	mu         sync.Mutex
	recording  bool
	statusCode codes.Code
	statusDesc string
}

func (s *span) IsRecording() bool {
	if s.tracer.tp.provider.closed.Load() {
		return false
	}
	s.mu.Lock()
	r := s.recording
	s.mu.Unlock()
	return r
}

func (s *span) SpanContext() trace.SpanContext { return s.sc }

func (s *span) TracerProvider() trace.TracerProvider { return s.tracer.tp }

func (s *span) SetName(name string) {
	if s.tracer.tp.provider.closed.Load() {
		return
	}
	s.mu.Lock()
	if !s.recording {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	ev := mmap.SpanEvent{
		EventKind: mmap.SpanEventChangeName,
		ScopeRef:  s.tracer.scopeRef,
		Name:      name,
	}
	tid := s.sc.TraceID()
	sid := s.sc.SpanID()
	copy(ev.TraceID[:], tid[:])
	copy(ev.SpanID[:], sid[:])
	if err := s.tracer.tp.provider.writer.WriteSpanEvent(&ev); err != nil {
		s.tracer.tp.provider.handleWriteError(err)
	}
}

func (s *span) SetAttributes(kv ...attribute.KeyValue) {
	if len(kv) == 0 || s.tracer.tp.provider.closed.Load() {
		return
	}
	s.mu.Lock()
	if !s.recording {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	attrs, dropped := convertKeyValuesWithDrops(s.tracer.tp.provider.writer.Dict(), kv)
	if len(attrs) == 0 && dropped == 0 {
		return
	}
	if s.tracer.tp.provider.closed.Load() {
		return
	}
	ev := mmap.SpanEvent{
		EventKind:              mmap.SpanEventUpdateAttributes,
		ScopeRef:               s.tracer.scopeRef,
		HasDroppedAttrs:        dropped > 0,
		DroppedAttributesCount: dropped,
		Attributes:             attrs,
	}
	tid := s.sc.TraceID()
	sid := s.sc.SpanID()
	copy(ev.TraceID[:], tid[:])
	copy(ev.SpanID[:], sid[:])
	if err := s.tracer.tp.provider.writer.WriteSpanEvent(&ev); err != nil {
		s.tracer.tp.provider.handleWriteError(err)
	}
}

func (s *span) SetStatus(code codes.Code, description string) {
	if s.tracer.tp.provider.closed.Load() {
		return
	}
	s.mu.Lock()
	if !s.recording {
		s.mu.Unlock()
		return
	}
	// OTel status precedence: Ok > Error > Unset.
	if s.statusCode == codes.Ok {
		s.mu.Unlock()
		return
	}
	if code == codes.Unset {
		s.mu.Unlock()
		return
	}
	s.statusCode = code
	if code == codes.Error {
		s.statusDesc = description
	} else {
		s.statusDesc = ""
	}
	wireCode := mapStatusCode(s.statusCode)
	wireDesc := s.statusDesc
	s.mu.Unlock()

	ev := mmap.SpanEvent{
		EventKind:        mmap.SpanEventSetStatus,
		ScopeRef:         s.tracer.scopeRef,
		StatusCode:       wireCode,
		HasStatusMessage: wireDesc != "",
		StatusMessage:    wireDesc,
	}
	tid := s.sc.TraceID()
	sid := s.sc.SpanID()
	copy(ev.TraceID[:], tid[:])
	copy(ev.SpanID[:], sid[:])
	if err := s.tracer.tp.provider.writer.WriteSpanEvent(&ev); err != nil {
		s.tracer.tp.provider.handleWriteError(err)
	}
}

func (s *span) AddEvent(name string, options ...trace.EventOption) {
	if s.tracer.tp.provider.closed.Load() {
		return
	}
	s.mu.Lock()
	if !s.recording {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	cfg := trace.NewEventConfig(options...)
	ts := cfg.Timestamp()
	if ts.IsZero() {
		ts = time.Now()
	}
	attrs, dropped := convertKeyValuesWithDrops(s.tracer.tp.provider.writer.Dict(), cfg.Attributes())
	if s.tracer.tp.provider.closed.Load() {
		return
	}
	ev := mmap.SpanEvent{
		EventKind:              mmap.SpanEventAddEvent,
		ScopeRef:               s.tracer.scopeRef,
		TimestampNs:            safeUnixNano(ts),
		HasDroppedAttrs:        dropped > 0,
		DroppedAttributesCount: dropped,
		Name:                   name,
		Attributes:             attrs,
	}
	tid := s.sc.TraceID()
	sid := s.sc.SpanID()
	copy(ev.TraceID[:], tid[:])
	copy(ev.SpanID[:], sid[:])
	if err := s.tracer.tp.provider.writer.WriteSpanEvent(&ev); err != nil {
		s.tracer.tp.provider.handleWriteError(err)
	}
}

func (s *span) RecordError(err error, options ...trace.EventOption) {
	if err == nil || s.tracer.tp.provider.closed.Load() {
		return
	}
	s.mu.Lock()
	if !s.recording {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	cfg := trace.NewEventConfig(options...)
	attrs := make([]attribute.KeyValue, 0, len(cfg.Attributes())+2)
	if t := reflect.TypeOf(err); t != nil {
		attrs = append(attrs, attribute.String("exception.type", t.String()))
	}
	attrs = append(attrs,
		attribute.String("exception.message", err.Error()),
	)
	attrs = append(attrs, cfg.Attributes()...)
	s.AddEvent("exception", trace.WithTimestamp(cfg.Timestamp()), trace.WithAttributes(attrs...))
}

func (s *span) AddLink(link trace.Link) {
	if s.tracer.tp.provider.closed.Load() {
		return
	}
	s.mu.Lock()
	if !s.recording {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	s.emitLinks([]trace.Link{link})
}

func (s *span) emitLinks(links []trace.Link) {
	if s.tracer.tp.provider.closed.Load() {
		return
	}
	dict := s.tracer.tp.provider.writer.Dict()
	recs := make([]mmap.LinkRecord, 0, len(links))
	for _, lk := range links {
		if !lk.SpanContext.IsValid() {
			continue
		}
		attrs, dropped := convertKeyValuesWithDrops(dict, lk.Attributes)
		rec := mmap.LinkRecord{
			Flags:                  uint32(lk.SpanContext.TraceFlags()) | 0x100,
			DroppedAttributesCount: dropped,
			TraceState:             lk.SpanContext.TraceState().String(),
			Attributes:             attrs,
		}
		if lk.SpanContext.IsRemote() {
			rec.Flags |= 0x200
		}
		ltid := lk.SpanContext.TraceID()
		lsid := lk.SpanContext.SpanID()
		copy(rec.TraceID[:], ltid[:])
		copy(rec.SpanID[:], lsid[:])
		recs = append(recs, rec)
	}
	if len(recs) == 0 || s.tracer.tp.provider.closed.Load() {
		return
	}
	ev := mmap.SpanEvent{
		EventKind: mmap.SpanEventAddLink,
		ScopeRef:  s.tracer.scopeRef,
		Links:     recs,
	}
	tid := s.sc.TraceID()
	sid := s.sc.SpanID()
	copy(ev.TraceID[:], tid[:])
	copy(ev.SpanID[:], sid[:])
	if err := s.tracer.tp.provider.writer.WriteSpanEvent(&ev); err != nil {
		s.tracer.tp.provider.handleWriteError(err)
	}
}

func (s *span) End(options ...trace.SpanEndOption) {
	s.mu.Lock()
	if !s.recording {
		s.mu.Unlock()
		return
	}
	s.recording = false
	wireCode := mapStatusCode(s.statusCode)
	wireDesc := s.statusDesc
	s.mu.Unlock()

	if s.tracer.tp.provider.closed.Load() {
		return
	}

	cfg := trace.NewSpanEndConfig(options...)
	endTime := cfg.Timestamp()
	if endTime.IsZero() {
		endTime = time.Now()
	}

	ev := mmap.SpanEvent{
		EventKind:        mmap.SpanEventEnd,
		ScopeRef:         s.tracer.scopeRef,
		TimestampNs:      safeUnixNano(endTime),
		StatusCode:       wireCode,
		HasStatusMessage: wireDesc != "",
		StatusMessage:    wireDesc,
	}
	tid := s.sc.TraceID()
	sid := s.sc.SpanID()
	copy(ev.TraceID[:], tid[:])
	copy(ev.SpanID[:], sid[:])
	if err := s.tracer.tp.provider.writer.WriteSpanEvent(&ev); err != nil {
		s.tracer.tp.provider.handleWriteError(err)
	}
}
