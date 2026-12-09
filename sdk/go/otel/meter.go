package otel

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/embedded"
	"go.opentelemetry.io/otel/trace"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
)

var defaultHistogramBoundaries = []float64{
	0, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500, 5000, 7500, 10000,
}

type callbackEntry struct {
	id          uint64
	fn          metric.Callback
	instruments map[metric.Observable]struct{}
}

// MeterProvider implements go.opentelemetry.io/otel/metric.MeterProvider.
type MeterProvider struct {
	embedded.MeterProvider
	provider *Provider

	cbMu     sync.Mutex
	nextCBID uint64
	cbs      map[uint64]*callbackEntry

	stopCh chan struct{}
	doneCh chan struct{}
}

func newMeterProvider(p *Provider, observableInterval time.Duration) *MeterProvider {
	mp := &MeterProvider{
		provider: p,
		cbs:      make(map[uint64]*callbackEntry),
	}
	if observableInterval > 0 {
		mp.stopCh = make(chan struct{})
		mp.doneCh = make(chan struct{})
		go mp.collectLoop(observableInterval)
	}
	return mp
}

func (mp *MeterProvider) collectLoop(interval time.Duration) {
	defer close(mp.doneCh)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			mp.collectCallbacks(context.Background())
		case <-mp.stopCh:
			return
		}
	}
}

func (mp *MeterProvider) stop(ctx context.Context) {
	if mp.stopCh != nil {
		close(mp.stopCh)
		<-mp.doneCh
		mp.stopCh = nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	mp.collectCallbacks(ctx)
}

func (mp *MeterProvider) registerCallback(fn metric.Callback, instruments ...metric.Observable) (metric.Registration, error) {
	if mp.provider.closed.Load() || fn == nil || len(instruments) == 0 {
		return &callbackRegistration{}, nil
	}
	allowed := make(map[metric.Observable]struct{}, len(instruments))
	for _, inst := range instruments {
		if inst != nil {
			allowed[inst] = struct{}{}
		}
	}
	if len(allowed) == 0 {
		return &callbackRegistration{}, nil
	}

	mp.cbMu.Lock()
	mp.nextCBID++
	id := mp.nextCBID
	mp.cbs[id] = &callbackEntry{id: id, fn: fn, instruments: allowed}
	mp.cbMu.Unlock()

	return &callbackRegistration{mp: mp, id: id}, nil
}

func invokeCallbackSafely(ctx context.Context, fn metric.Callback, obs metric.Observer) {
	defer func() {
		_ = recover()
	}()
	_ = fn(ctx, obs)
}

func (mp *MeterProvider) collectCallbacks(ctx context.Context) {
	if mp.provider.closed.Load() {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	mp.cbMu.Lock()
	if len(mp.cbs) == 0 {
		mp.cbMu.Unlock()
		return
	}
	entries := make([]*callbackEntry, 0, len(mp.cbs))
	for _, e := range mp.cbs {
		entries = append(entries, e)
	}
	mp.cbMu.Unlock()

	for _, e := range entries {
		obs := &multiObserver{
			provider: mp.provider,
			allowed:  e.instruments,
		}
		invokeCallbackSafely(ctx, e.fn, obs)
	}
}

type callbackRegistration struct {
	embedded.Registration
	mp *MeterProvider
	id uint64
}

func (r *callbackRegistration) Unregister() error {
	if r.mp == nil || r.id == 0 {
		return nil
	}
	r.mp.cbMu.Lock()
	delete(r.mp.cbs, r.id)
	r.mp.cbMu.Unlock()
	return nil
}

// Meter returns an OpenTelemetry metric.Meter bound to an interned InstrumentationScope.
func (mp *MeterProvider) Meter(name string, opts ...metric.MeterOption) metric.Meter {
	cfg := metric.NewMeterConfig(opts...)
	scopeRef := mp.provider.internScope(
		name,
		cfg.InstrumentationVersion(),
		cfg.SchemaURL(),
		cfg.InstrumentationAttributes(),
	)
	return &meter{
		mp:       mp,
		scopeRef: scopeRef,
	}
}

type meter struct {
	embedded.Meter
	mp       *MeterProvider
	scopeRef uint32
}

func (m *meter) registerMetric(name, desc, unit string, aggKind, temporality, aggFlags uint8, boundaries []float64) (uint32, error) {
	if m.mp.provider.closed.Load() {
		return 0, mmap.ErrClosed
	}
	dict := m.mp.provider.writer.Dict()
	nameRef, err := dict.InternString(name)
	if err != nil {
		return 0, err
	}
	descRef, err := dict.InternString(desc)
	if err != nil {
		return 0, err
	}
	unitRef, err := dict.InternString(unit)
	if err != nil {
		return 0, err
	}
	entry := mmap.MetricRefEntry{
		ScopeRef:           m.scopeRef,
		NameRef:            nameRef,
		DescriptionRef:     descRef,
		UnitRef:            unitRef,
		StartTimeUnixNano:  0, // inherit FileHeader.StartTimeUnixNano
		AggKind:            aggKind,
		Temporality:        temporality,
		AggFlags:           aggFlags,
		ExplicitBoundaries: boundaries,
	}
	return dict.WriteMetricRef(entry)
}

func (p *Provider) recordInt64(ctx context.Context, metricRef uint32, val int64, set attribute.Set) {
	if p.closed.Load() {
		return
	}
	meas := mmap.Measurement{
		MetricRef:    metricRef,
		TimeUnixNano: safeUnixNano(time.Now()),
		IsDouble:     false,
		IntValue:     val,
	}
	if set.Len() > 0 {
		if attrRef, err := p.attrSets.InternSet(set); err == nil && attrRef != 0 {
			meas.HasAttrSetRef = true
			meas.AttrSetRef = attrRef
		} else if !p.closed.Load() {
			if inlineAttrs, _ := convertAttrSetWithDrops(p.writer.Dict(), set); len(inlineAttrs) > 0 {
				meas.Attributes = inlineAttrs
			}
		}
	}
	if ctx != nil {
		if sc := trace.SpanContextFromContext(ctx); sc.IsValid() && sc.IsSampled() {
			meas.HasSpanContext = true
			meas.SpanContext = spanContextToWire(sc)
		}
	}
	_ = p.writer.WriteMeasurement(meas)
}

func (p *Provider) recordFloat64(ctx context.Context, metricRef uint32, val float64, set attribute.Set) {
	if p.closed.Load() {
		return
	}
	meas := mmap.Measurement{
		MetricRef:    metricRef,
		TimeUnixNano: safeUnixNano(time.Now()),
		IsDouble:     true,
		DoubleValue:  val,
	}
	if set.Len() > 0 {
		if attrRef, err := p.attrSets.InternSet(set); err == nil && attrRef != 0 {
			meas.HasAttrSetRef = true
			meas.AttrSetRef = attrRef
		} else if !p.closed.Load() {
			if inlineAttrs, _ := convertAttrSetWithDrops(p.writer.Dict(), set); len(inlineAttrs) > 0 {
				meas.Attributes = inlineAttrs
			}
		}
	}
	if ctx != nil {
		if sc := trace.SpanContextFromContext(ctx); sc.IsValid() && sc.IsSampled() {
			meas.HasSpanContext = true
			meas.SpanContext = spanContextToWire(sc)
		}
	}
	_ = p.writer.WriteMeasurement(meas)
}

// --- Synchronous Instruments ---

func (m *meter) Int64Counter(name string, options ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	cfg := metric.NewInt64CounterConfig(options...)
	ref, err := m.registerMetric(name, cfg.Description(), cfg.Unit(), mmap.AggKindSum, mmap.TemporalityCumulative, mmap.AggFlagIsMonotonic, nil)
	if err != nil {
		return nil, err
	}
	return &int64Counter{provider: m.mp.provider, metricRef: ref}, nil
}

func (m *meter) Int64UpDownCounter(name string, options ...metric.Int64UpDownCounterOption) (metric.Int64UpDownCounter, error) {
	cfg := metric.NewInt64UpDownCounterConfig(options...)
	ref, err := m.registerMetric(name, cfg.Description(), cfg.Unit(), mmap.AggKindSum, mmap.TemporalityCumulative, 0, nil)
	if err != nil {
		return nil, err
	}
	return &int64UpDownCounter{provider: m.mp.provider, metricRef: ref}, nil
}

func (m *meter) Int64Histogram(name string, options ...metric.Int64HistogramOption) (metric.Int64Histogram, error) {
	cfg := metric.NewInt64HistogramConfig(options...)
	bounds := cfg.ExplicitBucketBoundaries()
	if len(bounds) == 0 {
		bounds = defaultHistogramBoundaries
	}
	ref, err := m.registerMetric(name, cfg.Description(), cfg.Unit(), mmap.AggKindExplicitHistogram, mmap.TemporalityCumulative, 0, bounds)
	if err != nil {
		return nil, err
	}
	return &int64Histogram{provider: m.mp.provider, metricRef: ref}, nil
}

func (m *meter) Int64Gauge(name string, options ...metric.Int64GaugeOption) (metric.Int64Gauge, error) {
	cfg := metric.NewInt64GaugeConfig(options...)
	ref, err := m.registerMetric(name, cfg.Description(), cfg.Unit(), mmap.AggKindGauge, mmap.TemporalityCumulative, 0, nil)
	if err != nil {
		return nil, err
	}
	return &int64Gauge{provider: m.mp.provider, metricRef: ref}, nil
}

func (m *meter) Float64Counter(name string, options ...metric.Float64CounterOption) (metric.Float64Counter, error) {
	cfg := metric.NewFloat64CounterConfig(options...)
	ref, err := m.registerMetric(name, cfg.Description(), cfg.Unit(), mmap.AggKindSum, mmap.TemporalityCumulative, mmap.AggFlagIsMonotonic, nil)
	if err != nil {
		return nil, err
	}
	return &float64Counter{provider: m.mp.provider, metricRef: ref}, nil
}

func (m *meter) Float64UpDownCounter(name string, options ...metric.Float64UpDownCounterOption) (metric.Float64UpDownCounter, error) {
	cfg := metric.NewFloat64UpDownCounterConfig(options...)
	ref, err := m.registerMetric(name, cfg.Description(), cfg.Unit(), mmap.AggKindSum, mmap.TemporalityCumulative, 0, nil)
	if err != nil {
		return nil, err
	}
	return &float64UpDownCounter{provider: m.mp.provider, metricRef: ref}, nil
}

func (m *meter) Float64Histogram(name string, options ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	cfg := metric.NewFloat64HistogramConfig(options...)
	bounds := cfg.ExplicitBucketBoundaries()
	if len(bounds) == 0 {
		bounds = defaultHistogramBoundaries
	}
	ref, err := m.registerMetric(name, cfg.Description(), cfg.Unit(), mmap.AggKindExplicitHistogram, mmap.TemporalityCumulative, 0, bounds)
	if err != nil {
		return nil, err
	}
	return &float64Histogram{provider: m.mp.provider, metricRef: ref}, nil
}

func (m *meter) Float64Gauge(name string, options ...metric.Float64GaugeOption) (metric.Float64Gauge, error) {
	cfg := metric.NewFloat64GaugeConfig(options...)
	ref, err := m.registerMetric(name, cfg.Description(), cfg.Unit(), mmap.AggKindGauge, mmap.TemporalityCumulative, 0, nil)
	if err != nil {
		return nil, err
	}
	return &float64Gauge{provider: m.mp.provider, metricRef: ref}, nil
}

// --- Asynchronous (Observable) Instruments ---

func (m *meter) Int64ObservableCounter(name string, options ...metric.Int64ObservableCounterOption) (metric.Int64ObservableCounter, error) {
	cfg := metric.NewInt64ObservableCounterConfig(options...)
	ref, err := m.registerMetric(name, cfg.Description(), cfg.Unit(), mmap.AggKindSum, mmap.TemporalityCumulative, mmap.AggFlagIsMonotonic, nil)
	if err != nil {
		return nil, err
	}
	inst := &int64ObservableCounter{observableBase: observableBase{provider: m.mp.provider, metricRef: ref}}
	for _, cb := range cfg.Callbacks() {
		cbCopy := cb
		_, _ = m.mp.registerCallback(func(ctx context.Context, o metric.Observer) error {
			return cbCopy(ctx, &singleInt64Observer{obs: o, inst: inst})
		}, inst)
	}
	return inst, nil
}

func (m *meter) Int64ObservableUpDownCounter(name string, options ...metric.Int64ObservableUpDownCounterOption) (metric.Int64ObservableUpDownCounter, error) {
	cfg := metric.NewInt64ObservableUpDownCounterConfig(options...)
	ref, err := m.registerMetric(name, cfg.Description(), cfg.Unit(), mmap.AggKindSum, mmap.TemporalityCumulative, 0, nil)
	if err != nil {
		return nil, err
	}
	inst := &int64ObservableUpDownCounter{observableBase: observableBase{provider: m.mp.provider, metricRef: ref}}
	for _, cb := range cfg.Callbacks() {
		cbCopy := cb
		_, _ = m.mp.registerCallback(func(ctx context.Context, o metric.Observer) error {
			return cbCopy(ctx, &singleInt64Observer{obs: o, inst: inst})
		}, inst)
	}
	return inst, nil
}

func (m *meter) Int64ObservableGauge(name string, options ...metric.Int64ObservableGaugeOption) (metric.Int64ObservableGauge, error) {
	cfg := metric.NewInt64ObservableGaugeConfig(options...)
	ref, err := m.registerMetric(name, cfg.Description(), cfg.Unit(), mmap.AggKindGauge, mmap.TemporalityCumulative, 0, nil)
	if err != nil {
		return nil, err
	}
	inst := &int64ObservableGauge{observableBase: observableBase{provider: m.mp.provider, metricRef: ref}}
	for _, cb := range cfg.Callbacks() {
		cbCopy := cb
		_, _ = m.mp.registerCallback(func(ctx context.Context, o metric.Observer) error {
			return cbCopy(ctx, &singleInt64Observer{obs: o, inst: inst})
		}, inst)
	}
	return inst, nil
}

func (m *meter) Float64ObservableCounter(name string, options ...metric.Float64ObservableCounterOption) (metric.Float64ObservableCounter, error) {
	cfg := metric.NewFloat64ObservableCounterConfig(options...)
	ref, err := m.registerMetric(name, cfg.Description(), cfg.Unit(), mmap.AggKindSum, mmap.TemporalityCumulative, mmap.AggFlagIsMonotonic, nil)
	if err != nil {
		return nil, err
	}
	inst := &float64ObservableCounter{observableBase: observableBase{provider: m.mp.provider, metricRef: ref}}
	for _, cb := range cfg.Callbacks() {
		cbCopy := cb
		_, _ = m.mp.registerCallback(func(ctx context.Context, o metric.Observer) error {
			return cbCopy(ctx, &singleFloat64Observer{obs: o, inst: inst})
		}, inst)
	}
	return inst, nil
}

func (m *meter) Float64ObservableUpDownCounter(name string, options ...metric.Float64ObservableUpDownCounterOption) (metric.Float64ObservableUpDownCounter, error) {
	cfg := metric.NewFloat64ObservableUpDownCounterConfig(options...)
	ref, err := m.registerMetric(name, cfg.Description(), cfg.Unit(), mmap.AggKindSum, mmap.TemporalityCumulative, 0, nil)
	if err != nil {
		return nil, err
	}
	inst := &float64ObservableUpDownCounter{observableBase: observableBase{provider: m.mp.provider, metricRef: ref}}
	for _, cb := range cfg.Callbacks() {
		cbCopy := cb
		_, _ = m.mp.registerCallback(func(ctx context.Context, o metric.Observer) error {
			return cbCopy(ctx, &singleFloat64Observer{obs: o, inst: inst})
		}, inst)
	}
	return inst, nil
}

func (m *meter) Float64ObservableGauge(name string, options ...metric.Float64ObservableGaugeOption) (metric.Float64ObservableGauge, error) {
	cfg := metric.NewFloat64ObservableGaugeConfig(options...)
	ref, err := m.registerMetric(name, cfg.Description(), cfg.Unit(), mmap.AggKindGauge, mmap.TemporalityCumulative, 0, nil)
	if err != nil {
		return nil, err
	}
	inst := &float64ObservableGauge{observableBase: observableBase{provider: m.mp.provider, metricRef: ref}}
	for _, cb := range cfg.Callbacks() {
		cbCopy := cb
		_, _ = m.mp.registerCallback(func(ctx context.Context, o metric.Observer) error {
			return cbCopy(ctx, &singleFloat64Observer{obs: o, inst: inst})
		}, inst)
	}
	return inst, nil
}

func (m *meter) RegisterCallback(f metric.Callback, instruments ...metric.Observable) (metric.Registration, error) {
	return m.mp.registerCallback(f, instruments...)
}

// --- Concrete Sync Instrument Implementations ---

type int64Counter struct {
	embedded.Int64Counter
	provider  *Provider
	metricRef uint32
}

func (i *int64Counter) Add(ctx context.Context, incr int64, opts ...metric.AddOption) {
	cfg := metric.NewAddConfig(opts)
	i.provider.recordInt64(ctx, i.metricRef, incr, cfg.Attributes())
}
func (i *int64Counter) Enabled(context.Context) bool { return !i.provider.closed.Load() }

type int64UpDownCounter struct {
	embedded.Int64UpDownCounter
	provider  *Provider
	metricRef uint32
}

func (i *int64UpDownCounter) Add(ctx context.Context, incr int64, opts ...metric.AddOption) {
	cfg := metric.NewAddConfig(opts)
	i.provider.recordInt64(ctx, i.metricRef, incr, cfg.Attributes())
}
func (i *int64UpDownCounter) Enabled(context.Context) bool { return !i.provider.closed.Load() }

type int64Histogram struct {
	embedded.Int64Histogram
	provider  *Provider
	metricRef uint32
}

func (i *int64Histogram) Record(ctx context.Context, incr int64, opts ...metric.RecordOption) {
	cfg := metric.NewRecordConfig(opts)
	i.provider.recordInt64(ctx, i.metricRef, incr, cfg.Attributes())
}
func (i *int64Histogram) Enabled(context.Context) bool { return !i.provider.closed.Load() }

type int64Gauge struct {
	embedded.Int64Gauge
	provider  *Provider
	metricRef uint32
}

func (i *int64Gauge) Record(ctx context.Context, value int64, opts ...metric.RecordOption) {
	cfg := metric.NewRecordConfig(opts)
	i.provider.recordInt64(ctx, i.metricRef, value, cfg.Attributes())
}
func (i *int64Gauge) Enabled(context.Context) bool { return !i.provider.closed.Load() }

type float64Counter struct {
	embedded.Float64Counter
	provider  *Provider
	metricRef uint32
}

func (i *float64Counter) Add(ctx context.Context, incr float64, opts ...metric.AddOption) {
	cfg := metric.NewAddConfig(opts)
	i.provider.recordFloat64(ctx, i.metricRef, incr, cfg.Attributes())
}
func (i *float64Counter) Enabled(context.Context) bool { return !i.provider.closed.Load() }

type float64UpDownCounter struct {
	embedded.Float64UpDownCounter
	provider  *Provider
	metricRef uint32
}

func (i *float64UpDownCounter) Add(ctx context.Context, incr float64, opts ...metric.AddOption) {
	cfg := metric.NewAddConfig(opts)
	i.provider.recordFloat64(ctx, i.metricRef, incr, cfg.Attributes())
}
func (i *float64UpDownCounter) Enabled(context.Context) bool { return !i.provider.closed.Load() }

type float64Histogram struct {
	embedded.Float64Histogram
	provider  *Provider
	metricRef uint32
}

func (i *float64Histogram) Record(ctx context.Context, incr float64, opts ...metric.RecordOption) {
	cfg := metric.NewRecordConfig(opts)
	i.provider.recordFloat64(ctx, i.metricRef, incr, cfg.Attributes())
}
func (i *float64Histogram) Enabled(context.Context) bool { return !i.provider.closed.Load() }

type float64Gauge struct {
	embedded.Float64Gauge
	provider  *Provider
	metricRef uint32
}

func (i *float64Gauge) Record(ctx context.Context, value float64, opts ...metric.RecordOption) {
	cfg := metric.NewRecordConfig(opts)
	i.provider.recordFloat64(ctx, i.metricRef, value, cfg.Attributes())
}
func (i *float64Gauge) Enabled(context.Context) bool { return !i.provider.closed.Load() }

// --- Concrete Async Observable Instruments & Observers ---

type observableMetricRef interface {
	metricRefID() uint32
}

type observableBase struct {
	provider  *Provider
	metricRef uint32
}

func (o *observableBase) metricRefID() uint32 { return o.metricRef }

type int64ObservableCounter struct {
	embedded.Int64ObservableCounter
	metric.Int64Observable
	observableBase
}

type int64ObservableUpDownCounter struct {
	embedded.Int64ObservableUpDownCounter
	metric.Int64Observable
	observableBase
}

type int64ObservableGauge struct {
	embedded.Int64ObservableGauge
	metric.Int64Observable
	observableBase
}

type float64ObservableCounter struct {
	embedded.Float64ObservableCounter
	metric.Float64Observable
	observableBase
}

type float64ObservableUpDownCounter struct {
	embedded.Float64ObservableUpDownCounter
	metric.Float64Observable
	observableBase
}

type float64ObservableGauge struct {
	embedded.Float64ObservableGauge
	metric.Float64Observable
	observableBase
}

type multiObserver struct {
	embedded.Observer
	provider *Provider
	allowed  map[metric.Observable]struct{}
}

func (o *multiObserver) ObserveInt64(obsrv metric.Int64Observable, value int64, opts ...metric.ObserveOption) {
	if _, ok := o.allowed[obsrv]; !ok {
		return
	}
	if mr, ok := obsrv.(observableMetricRef); ok {
		cfg := metric.NewObserveConfig(opts)
		o.provider.recordInt64(context.Background(), mr.metricRefID(), value, cfg.Attributes())
	}
}

func (o *multiObserver) ObserveFloat64(obsrv metric.Float64Observable, value float64, opts ...metric.ObserveOption) {
	if _, ok := o.allowed[obsrv]; !ok {
		return
	}
	if mr, ok := obsrv.(observableMetricRef); ok {
		cfg := metric.NewObserveConfig(opts)
		o.provider.recordFloat64(context.Background(), mr.metricRefID(), value, cfg.Attributes())
	}
}

type singleInt64Observer struct {
	embedded.Int64Observer
	obs  metric.Observer
	inst metric.Int64Observable
}

func (s *singleInt64Observer) Observe(value int64, opts ...metric.ObserveOption) {
	s.obs.ObserveInt64(s.inst, value, opts...)
}

type singleFloat64Observer struct {
	embedded.Float64Observer
	obs  metric.Observer
	inst metric.Float64Observable
}

func (s *singleFloat64Observer) Observe(value float64, opts ...metric.ObserveOption) {
	s.obs.ObserveFloat64(s.inst, value, opts...)
}
