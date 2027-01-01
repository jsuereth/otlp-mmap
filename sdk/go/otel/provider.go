// Package otel provides idiomatic OpenTelemetry Go TracerProvider, MeterProvider,
// and LoggerProvider implementations backed by the pure-Go OTLP-MMAP v2 transport.
package otel

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	otelapi "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
)

// Option configures a Provider created via NewProvider.
type Option func(*providerOptions)

type providerOptions struct {
	mmapCfg            mmap.Config
	hasCustomCfg       bool
	preset             mmap.SizingPreset
	resourceAttrs      []attribute.KeyValue
	resourceSchemaURL  string
	observableInterval time.Duration
}

// WithConfig sets an explicit mmap.Config for the underlying MMap writer.
func WithConfig(cfg mmap.Config) Option {
	return func(o *providerOptions) {
		o.mmapCfg = cfg
		o.hasCustomCfg = true
	}
}

// WithPreset selects one of the 4 Spec §11.3 sizing presets (default: PresetStandard8MiB).
func WithPreset(preset mmap.SizingPreset) Option {
	return func(o *providerOptions) {
		o.preset = preset
		o.hasCustomCfg = false
	}
}

// WithResourceAttributes appends resource attributes (e.g., service.name) to the
// shared Dictionary v2 Resource entry.
func WithResourceAttributes(attrs ...attribute.KeyValue) Option {
	return func(o *providerOptions) {
		o.resourceAttrs = append(o.resourceAttrs, attrs...)
	}
}

// WithResourceSchemaURL sets the OTel Resource schema URL.
func WithResourceSchemaURL(url string) Option {
	return func(o *providerOptions) {
		o.resourceSchemaURL = url
	}
}

// WithObservableInterval sets the periodic collection interval for async metric callbacks
// (default 1s; set <= 0 to disable background polling and collect only on Flush/Shutdown).
func WithObservableInterval(d time.Duration) Option {
	return func(o *providerOptions) {
		o.observableInterval = d
	}
}

type scopeKey struct {
	name      string
	version   string
	schemaURL string
	attrsEq   attribute.Distinct
}

// Provider is the unified entry point exposing OpenTelemetry TracerProvider,
// MeterProvider, and LoggerProvider over a single OTLP-MMAP v2 shared-memory file.
type Provider struct {
	writer      *mmap.Writer
	resourceRef uint32
	attrSets    *attrSetCache

	scopeMu sync.RWMutex
	scopes  map[scopeKey]uint32

	tracerProvider *TracerProvider
	meterProvider  *MeterProvider
	loggerProvider *LoggerProvider

	writeErrLimiter *errorRateLimiter

	closed    atomic.Bool
	closeOnce sync.Once
}

// handleWriteError routes unexpected non-saturation transport/codec errors to
// go.opentelemetry.io/otel's user-configurable error handler with lock-free
// rate limiting, avoiding spam during normal ring saturation (mmap.ErrRingFull),
// benign shutdown races (mmap.ErrClosed), or sustained write error bursts.
func (p *Provider) handleWriteError(err error) {
	if err == nil || errors.Is(err, mmap.ErrRingFull) || errors.Is(err, mmap.ErrClosed) {
		return
	}
	p.writeErrLimiter.handle(err)
}

func (p *Provider) handleFormattedWriteError(suppressed int64, format string, args ...any) {
	err := fmt.Errorf(format, args...)
	if suppressed > 0 {
		otelapi.Handle(fmt.Errorf("%w (suppressed %d similar errors)", err, suppressed))
		return
	}
	otelapi.Handle(err)
}

// NewProvider initializes a new OTLP-MMAP v2 file at path and returns a Provider
// implementing trace.TracerProvider, metric.MeterProvider, and log.LoggerProvider.
func NewProvider(path string, opts ...Option) (*Provider, error) {
	o := providerOptions{
		preset:             mmap.PresetStandard8MiB,
		observableInterval: 1 * time.Second,
	}
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}

	cfg := o.mmapCfg
	if !o.hasCustomCfg {
		cfg = mmap.DefaultConfig(o.preset)
	}

	w, err := mmap.CreateWriter(path, cfg)
	if err != nil {
		return nil, err
	}

	dict := w.Dict()
	schemaRef, err := dict.InternString(o.resourceSchemaURL)
	if err != nil {
		_ = w.Close()
		return nil, err
	}
	resolvedAttrs := resolveResourceAttributes(o.resourceAttrs, os.LookupEnv, defaultServiceName())
	resAttrs, err := convertKeyValues(dict, resolvedAttrs)
	if err != nil {
		_ = w.Close()
		return nil, err
	}
	resRef, err := dict.WriteResource(mmap.ResourceEntry{
		SchemaURLRef: schemaRef,
		Attributes:   resAttrs,
	})
	if err != nil {
		_ = w.Close()
		return nil, err
	}

	p := &Provider{
		writer:          w,
		resourceRef:     resRef,
		attrSets:        newAttrSetCache(dict, cfg.MaxAttrSetCache),
		scopes:          make(map[scopeKey]uint32, 16),
		writeErrLimiter: newDefaultErrorRateLimiter(),
	}
	p.tracerProvider = newTracerProvider(p)
	p.meterProvider = newMeterProvider(p, o.observableInterval)
	p.loggerProvider = newLoggerProvider(p)
	return p, nil
}

const maxScopeCache = 4096

func (p *Provider) internScope(name, version, schemaURL string, attrs attribute.Set) uint32 {
	if p.closed.Load() {
		return 0
	}
	k := scopeKey{
		name:      name,
		version:   version,
		schemaURL: schemaURL,
		attrsEq:   attrs.Equivalent(),
	}
	p.scopeMu.RLock()
	if ref, ok := p.scopes[k]; ok {
		p.scopeMu.RUnlock()
		return ref
	}
	p.scopeMu.RUnlock()

	p.scopeMu.Lock()
	defer p.scopeMu.Unlock()
	if p.closed.Load() {
		return 0
	}
	if ref, ok := p.scopes[k]; ok {
		return ref
	}

	dict := p.writer.Dict()
	nameRef, err := dict.InternString(name)
	if err != nil {
		if ok, sup := p.writeErrLimiter.allow(); ok {
			p.handleFormattedWriteError(sup, "otlp-mmap: intern scope name %q: %w", name, err)
		}
	}
	verRef, err := dict.InternString(version)
	if err != nil {
		if ok, sup := p.writeErrLimiter.allow(); ok {
			p.handleFormattedWriteError(sup, "otlp-mmap: intern scope version %q: %w", version, err)
		}
	}
	schemaRef, err := dict.InternString(schemaURL)
	if err != nil {
		if ok, sup := p.writeErrLimiter.allow(); ok {
			p.handleFormattedWriteError(sup, "otlp-mmap: intern scope schema_url %q: %w", schemaURL, err)
		}
	}
	scopeAttrs, dropped := convertAttrSetWithDrops(dict, attrs)
	ref, err := dict.WriteScope(mmap.ScopeEntry{
		ResourceRef:            p.resourceRef,
		NameRef:                nameRef,
		VersionRef:             verRef,
		SchemaURLRef:           schemaRef,
		DroppedAttributesCount: dropped,
		Attributes:             scopeAttrs,
	})
	if err != nil {
		if ok, sup := p.writeErrLimiter.allow(); ok {
			p.handleFormattedWriteError(sup, "otlp-mmap: write scope %q: %w", name, err)
		}
		return 0
	}
	if len(p.scopes) < maxScopeCache {
		p.scopes[k] = ref
	}
	return ref
}

// TracerProvider returns the OpenTelemetry trace.TracerProvider.
func (p *Provider) TracerProvider() trace.TracerProvider { return p.tracerProvider }

// MeterProvider returns the OpenTelemetry metric.MeterProvider.
func (p *Provider) MeterProvider() metric.MeterProvider { return p.meterProvider }

// LoggerProvider returns the OpenTelemetry log.LoggerProvider.
func (p *Provider) LoggerProvider() log.LoggerProvider { return p.loggerProvider }

// Writer returns the underlying low-level mmap.Writer.
func (p *Provider) Writer() *mmap.Writer { return p.writer }

// Flush collects all registered async metric callbacks and flushes buffered metrics
// and wakeup notifications to shared memory.
func (p *Provider) Flush() error {
	if p.closed.Load() {
		return nil
	}
	p.meterProvider.collectCallbacks(context.Background())
	return p.writer.Flush()
}

// Shutdown collects final async metric observations, flushes all staged telemetry,
// transitions producer_state to DRAINING -> CLOSED, and unmaps the file.
func (p *Provider) Shutdown(ctx context.Context) error {
	var shutdownErr error
	p.closeOnce.Do(func() {
		p.meterProvider.stop(ctx)
		p.closed.Store(true)
		shutdownErr = p.writer.Close()
	})
	return shutdownErr
}
