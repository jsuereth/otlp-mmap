package harness

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/log"
	lognoop "go.opentelemetry.io/otel/log/noop"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/exemplar"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/jsuereth/otlp-mmap/tests/equivalence/runners/go/internal/config"
	"github.com/jsuereth/otlp-mmap/tests/equivalence/runners/go/scenarios"
)

// Options configures a runner execution.
type Options struct {
	Mode       string
	ScenarioID string
	Endpoint   string
	MmapFile   string
	MmapDir    string
	ConfigPath string
	// FlushSleep overrides the post-flush sleep duration (0 uses mode default: 50ms reference, 350ms mmap).
	FlushSleep time.Duration
}

// StripScheme removes http:// or https:// from an endpoint URL for OTLP gRPC WithEndpoint().
func StripScheme(endpoint string) string {
	ep := strings.TrimSpace(endpoint)
	ep = strings.TrimPrefix(ep, "http://")
	ep = strings.TrimPrefix(ep, "https://")
	ep = strings.TrimSuffix(ep, "/")
	return ep
}

// RunReference executes a scenario against the official OpenTelemetry Go SDK exporting
// over OTLP/gRPC to opts.Endpoint.
func RunReference(ctx context.Context, desc scenarios.Descriptor, opts Options) error {
	if opts.Endpoint == "" {
		return errors.New("--endpoint is required in reference mode")
	}

	var doc *config.Document
	var err error
	if opts.ConfigPath != "" {
		doc, err = config.LoadFile(opts.ConfigPath)
		if err != nil {
			return fmt.Errorf("load config: %w", err)
		}
	} else {
		doc = defaultConfigForScenario(desc.ID)
	}

	// H1_disabled: disabled: true exports zero telemetry.
	if doc != nil && doc.Disabled != nil && *doc.Disabled {
		return desc.Run(
			ctx,
			tracenoop.NewTracerProvider(),
			metricnoop.NewMeterProvider(),
			lognoop.NewLoggerProvider(),
			func(context.Context) error { return nil },
		)
	}

	res := buildReferenceResource(desc.ID, doc)
	ep := StripScheme(opts.Endpoint)

	// --- TracerProvider ---
	spanExp, err := otlptracegrpc.New(ctx,
		otlptracegrpc.WithEndpoint(ep),
		otlptracegrpc.WithInsecure(),
	)
	if err != nil {
		return fmt.Errorf("create otlptracegrpc exporter: %w", err)
	}
	tp := buildReferenceTracerProvider(res, doc, spanExp)

	// --- MeterProvider ---
	metricExpOpts := []otlpmetricgrpc.Option{
		otlpmetricgrpc.WithEndpoint(ep),
		otlpmetricgrpc.WithInsecure(),
	}
	if tempSel := selectTemporality(doc); tempSel != nil {
		metricExpOpts = append(metricExpOpts, otlpmetricgrpc.WithTemporalitySelector(tempSel))
	}
	metricExp, err := otlpmetricgrpc.New(ctx, metricExpOpts...)
	if err != nil {
		_ = tp.Shutdown(ctx)
		return fmt.Errorf("create otlpmetricgrpc exporter: %w", err)
	}
	mp := buildReferenceMeterProvider(res, doc, metricExp, desc.MultiCycle)

	// --- LoggerProvider ---
	logExp, err := otlploggrpc.New(ctx,
		otlploggrpc.WithEndpoint(ep),
		otlploggrpc.WithInsecure(),
	)
	if err != nil {
		_ = mp.Shutdown(ctx)
		_ = tp.Shutdown(ctx)
		return fmt.Errorf("create otlploggrpc exporter: %w", err)
	}
	lp := buildReferenceLoggerProvider(res, doc, logExp)

	flushSleep := opts.FlushSleep
	if flushSleep == 0 {
		flushSleep = 50 * time.Millisecond
	}
	flushFn := func(fctx context.Context) error {
		if err := mp.ForceFlush(fctx); err != nil {
			return err
		}
		if flushSleep > 0 {
			time.Sleep(flushSleep)
		}
		return nil
	}

	runErr := desc.Run(ctx, tp, mp, lp, flushFn)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	shutErr := errors.Join(
		tp.Shutdown(shutdownCtx),
		mp.Shutdown(shutdownCtx),
		lp.Shutdown(shutdownCtx),
	)
	return errors.Join(runErr, shutErr)
}

func buildReferenceResource(scenarioID string, doc *config.Document) *resource.Resource {
	sdkSchema, sdkAttrs := SDKResource(scenarioID)
	if doc == nil || doc.Resource == nil {
		if sdkSchema != "" {
			return resource.NewWithAttributes(sdkSchema, sdkAttrs...)
		}
		return resource.NewSchemaless(sdkAttrs...)
	}

	mode := "fill_missing"
	if doc.Distribution != nil && doc.Distribution.OTLPMmap != nil && doc.Distribution.OTLPMmap.ResourceMergeMode != "" {
		mode = strings.ToLower(strings.TrimSpace(doc.Distribution.OTLPMmap.ResourceMergeMode))
	}
	if mode == "sdk_only" {
		if sdkSchema != "" {
			return resource.NewWithAttributes(sdkSchema, sdkAttrs...)
		}
		return resource.NewSchemaless(sdkAttrs...)
	}

	cfgAttrs := doc.Resource.ParseResourceAttributes()
	byKey := make(map[string]attribute.KeyValue, len(sdkAttrs)+len(cfgAttrs))
	var order []string
	setKV := func(kv attribute.KeyValue) {
		k := string(kv.Key)
		if _, exists := byKey[k]; !exists {
			order = append(order, k)
		}
		byKey[k] = kv
	}

	for _, kv := range sdkAttrs {
		setKV(kv)
	}
	for _, kv := range cfgAttrs {
		k := string(kv.Key)
		if mode == "override" {
			setKV(kv)
		} else if _, exists := byKey[k]; !exists {
			setKV(kv)
		}
	}

	merged := make([]attribute.KeyValue, 0, len(order))
	for _, k := range order {
		merged = append(merged, byKey[k])
	}

	// OTel Resource Merge schema_url rules:
	// - one empty -> non-empty
	// - equal -> shared
	// - both non-empty and unequal -> empty
	cfgSchema := strings.TrimSpace(doc.Resource.SchemaURL)
	mergedSchema := sdkSchema
	if cfgSchema != "" {
		if mergedSchema == "" {
			mergedSchema = cfgSchema
		} else if mergedSchema != cfgSchema {
			mergedSchema = ""
		}
	}

	if mergedSchema != "" {
		return resource.NewWithAttributes(mergedSchema, merged...)
	}
	return resource.NewSchemaless(merged...)
}

func buildReferenceTracerProvider(res *resource.Resource, doc *config.Document, exp sdktrace.SpanExporter) *sdktrace.TracerProvider {
	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
	}

	// SpanLimits: apply global attribute_limits first, then tracer_provider.limits overrides.
	limits := sdktrace.NewSpanLimits()
	hasLimits := false
	if doc != nil && doc.AttributeLimits != nil {
		if doc.AttributeLimits.AttributeValueLengthLimit != nil {
			limits.AttributeValueLengthLimit = *doc.AttributeLimits.AttributeValueLengthLimit
			hasLimits = true
		}
		if doc.AttributeLimits.AttributeCountLimit != nil {
			limits.AttributeCountLimit = *doc.AttributeLimits.AttributeCountLimit
			hasLimits = true
		}
	}
	if doc != nil && doc.TracerProvider != nil && doc.TracerProvider.Limits != nil {
		tl := doc.TracerProvider.Limits
		if tl.AttributeValueLengthLimit != nil {
			limits.AttributeValueLengthLimit = *tl.AttributeValueLengthLimit
			hasLimits = true
		}
		if tl.AttributeCountLimit != nil {
			limits.AttributeCountLimit = *tl.AttributeCountLimit
			hasLimits = true
		}
		if tl.EventCountLimit != nil {
			limits.EventCountLimit = *tl.EventCountLimit
			hasLimits = true
		}
		if tl.LinkCountLimit != nil {
			limits.LinkCountLimit = *tl.LinkCountLimit
			hasLimits = true
		}
		if tl.EventAttributeCountLimit != nil {
			limits.AttributePerEventCountLimit = *tl.EventAttributeCountLimit
			hasLimits = true
		}
		if tl.LinkAttributeCountLimit != nil {
			limits.AttributePerLinkCountLimit = *tl.LinkAttributeCountLimit
			hasLimits = true
		}
	}
	if hasLimits {
		opts = append(opts, sdktrace.WithRawSpanLimits(limits))
	}

	// Sampler
	if doc != nil && doc.TracerProvider != nil && doc.TracerProvider.Sampler != nil {
		if s := buildSampler(doc.TracerProvider.Sampler); s != nil {
			opts = append(opts, sdktrace.WithSampler(s))
		}
	} else {
		opts = append(opts, sdktrace.WithSampler(sdktrace.AlwaysSample()))
	}

	// Processor (batch vs simple)
	useSimple := false
	bspOpts := []sdktrace.BatchSpanProcessorOption{
		sdktrace.WithBatchTimeout(100 * time.Millisecond),
	}
	if doc != nil && doc.TracerProvider != nil && len(doc.TracerProvider.Processors) > 0 {
		p := doc.TracerProvider.Processors[0]
		if p.Simple != nil {
			useSimple = true
		} else if p.Batch != nil {
			if p.Batch.ScheduleDelay != nil && *p.Batch.ScheduleDelay > 0 {
				bspOpts = append(bspOpts, sdktrace.WithBatchTimeout(time.Duration(*p.Batch.ScheduleDelay)*time.Millisecond))
			}
			if p.Batch.ExportTimeout != nil && *p.Batch.ExportTimeout > 0 {
				bspOpts = append(bspOpts, sdktrace.WithExportTimeout(time.Duration(*p.Batch.ExportTimeout)*time.Millisecond))
			}
			if p.Batch.MaxQueueSize != nil && *p.Batch.MaxQueueSize > 0 {
				bspOpts = append(bspOpts, sdktrace.WithMaxQueueSize(*p.Batch.MaxQueueSize))
			}
			if p.Batch.MaxExportBatchSize != nil && *p.Batch.MaxExportBatchSize > 0 {
				bspOpts = append(bspOpts, sdktrace.WithMaxExportBatchSize(*p.Batch.MaxExportBatchSize))
			}
		}
	}

	if useSimple {
		opts = append(opts, sdktrace.WithSyncer(exp))
	} else {
		opts = append(opts, sdktrace.WithBatcher(exp, bspOpts...))
	}

	return sdktrace.NewTracerProvider(opts...)
}

func buildSampler(s *config.SamplerUnionCfg) sdktrace.Sampler {
	if s == nil {
		return nil
	}
	switch {
	case s.AlwaysOn != nil:
		return sdktrace.AlwaysSample()
	case s.AlwaysOff != nil:
		return sdktrace.NeverSample()
	case s.TraceIDRatioBased != nil:
		ratio := 1.0
		if s.TraceIDRatioBased.Ratio != nil {
			ratio = *s.TraceIDRatioBased.Ratio
		}
		return sdktrace.TraceIDRatioBased(ratio)
	case s.ParentBased != nil:
		root := buildSampler(s.ParentBased.Root)
		if root == nil {
			root = sdktrace.AlwaysSample()
		}
		var pbOpts []sdktrace.ParentBasedSamplerOption
		if sub := buildSampler(s.ParentBased.RemoteParentSampled); sub != nil {
			pbOpts = append(pbOpts, sdktrace.WithRemoteParentSampled(sub))
		}
		if sub := buildSampler(s.ParentBased.RemoteParentNotSampled); sub != nil {
			pbOpts = append(pbOpts, sdktrace.WithRemoteParentNotSampled(sub))
		}
		if sub := buildSampler(s.ParentBased.LocalParentSampled); sub != nil {
			pbOpts = append(pbOpts, sdktrace.WithLocalParentSampled(sub))
		}
		if sub := buildSampler(s.ParentBased.LocalParentNotSampled); sub != nil {
			pbOpts = append(pbOpts, sdktrace.WithLocalParentNotSampled(sub))
		}
		return sdktrace.ParentBased(root, pbOpts...)
	default:
		return nil
	}
}

func selectTemporality(doc *config.Document) sdkmetric.TemporalitySelector {
	if doc == nil || doc.MeterProvider == nil {
		return sdkmetric.CumulativeTemporalitySelector
	}
	for _, r := range doc.MeterProvider.Readers {
		if r.Periodic != nil && r.Periodic.Exporter != nil {
			var pref string
			if r.Periodic.Exporter.OTLPGRPC != nil {
				pref = r.Periodic.Exporter.OTLPGRPC.TemporalityPreference
			} else if r.Periodic.Exporter.OTAPGRPC != nil {
				pref = r.Periodic.Exporter.OTAPGRPC.TemporalityPreference
			}
			switch strings.ToLower(strings.TrimSpace(pref)) {
			case "delta":
				return sdkmetric.DeltaTemporalitySelector
			case "low_memory", "lowmemory":
				return sdkmetric.LowMemoryTemporalitySelector
			case "cumulative":
				return sdkmetric.CumulativeTemporalitySelector
			}
		}
	}
	return sdkmetric.CumulativeTemporalitySelector
}

func buildReferenceMeterProvider(
	res *resource.Resource,
	doc *config.Document,
	exp sdkmetric.Exporter,
	multiCycle bool,
) *sdkmetric.MeterProvider {
	opts := []sdkmetric.Option{
		sdkmetric.WithResource(res),
	}

	// Reader options: in multi-cycle tests disable background timer drift by using a long
	// interval so exports happen strictly on deterministic flushFn / Shutdown calls.
	interval := 10 * time.Minute
	if !multiCycle && doc != nil && doc.MeterProvider != nil && len(doc.MeterProvider.Readers) > 0 {
		if r := doc.MeterProvider.Readers[0].Periodic; r != nil && r.Interval != nil && *r.Interval > 0 {
			interval = time.Duration(*r.Interval) * time.Millisecond
		}
	}
	readerOpts := []sdkmetric.PeriodicReaderOption{
		sdkmetric.WithInterval(interval),
	}

	// Cardinality limits from reader config (and view-level fallback when reader doesn't override).
	var cardLimits *config.CardinalityLimitCfg
	if doc != nil && doc.MeterProvider != nil && len(doc.MeterProvider.Readers) > 0 {
		if r := doc.MeterProvider.Readers[0].Periodic; r != nil {
			cardLimits = r.CardinalityLimits
		}
	}
	if cardLimits != nil {
		if cardLimits.Default != nil {
			opts = append(opts, sdkmetric.WithCardinalityLimit(*cardLimits.Default))
		}
		selector := buildCardinalityLimitSelector(cardLimits)
		if selector != nil {
			readerOpts = append(readerOpts, sdkmetric.WithCardinalityLimitSelector(selector))
		}
	}

	reader := sdkmetric.NewPeriodicReader(exp, readerOpts...)
	opts = append(opts, sdkmetric.WithReader(reader))

	// Exemplar filter
	if doc != nil && doc.MeterProvider != nil && doc.MeterProvider.ExemplarFilter != "" {
		switch strings.ToLower(strings.TrimSpace(doc.MeterProvider.ExemplarFilter)) {
		case "always_off":
			opts = append(opts, sdkmetric.WithExemplarFilter(exemplar.AlwaysOffFilter))
		case "always_on":
			opts = append(opts, sdkmetric.WithExemplarFilter(exemplar.AlwaysOnFilter))
		case "trace_based":
			opts = append(opts, sdkmetric.WithExemplarFilter(exemplar.TraceBasedFilter))
		}
	}

	// Views
	if doc != nil && doc.MeterProvider != nil && len(doc.MeterProvider.Views) > 0 {
		views := make([]sdkmetric.View, 0, len(doc.MeterProvider.Views))
		for _, v := range doc.MeterProvider.Views {
			views = append(views, compileView(v))
		}
		opts = append(opts, sdkmetric.WithView(views...))
	}

	return sdkmetric.NewMeterProvider(opts...)
}

func buildCardinalityLimitSelector(cl *config.CardinalityLimitCfg) sdkmetric.CardinalityLimitSelector {
	if cl == nil {
		return nil
	}
	hasPerKind := cl.Counter != nil || cl.UpDownCounter != nil || cl.Histogram != nil ||
		cl.Gauge != nil || cl.ObservableCounter != nil || cl.ObservableUpDownCounter != nil ||
		cl.ObservableGauge != nil
	if !hasPerKind {
		return nil
	}
	return func(k sdkmetric.InstrumentKind) (int, bool) {
		switch k {
		case sdkmetric.InstrumentKindCounter:
			if cl.Counter != nil {
				return *cl.Counter, false
			}
		case sdkmetric.InstrumentKindUpDownCounter:
			if cl.UpDownCounter != nil {
				return *cl.UpDownCounter, false
			}
		case sdkmetric.InstrumentKindHistogram:
			if cl.Histogram != nil {
				return *cl.Histogram, false
			}
		case sdkmetric.InstrumentKindGauge:
			if cl.Gauge != nil {
				return *cl.Gauge, false
			}
		case sdkmetric.InstrumentKindObservableCounter:
			if cl.ObservableCounter != nil {
				return *cl.ObservableCounter, false
			}
		case sdkmetric.InstrumentKindObservableUpDownCounter:
			if cl.ObservableUpDownCounter != nil {
				return *cl.ObservableUpDownCounter, false
			}
		case sdkmetric.InstrumentKindObservableGauge:
			if cl.ObservableGauge != nil {
				return *cl.ObservableGauge, false
			}
		}
		return 0, true
	}
}

func compileView(vc config.ViewCfg) sdkmetric.View {
	sel := vc.Selector
	st := vc.Stream

	return func(inst sdkmetric.Instrument) (sdkmetric.Stream, bool) {
		// OTel 1.0 View Selector matching:
		// instrument_name is ASCII case-insensitive glob (* and ?).
		if sel.InstrumentName != "" && !config.MatchGlob(sel.InstrumentName, inst.Name, true) {
			return sdkmetric.Stream{}, false
		}
		if sel.InstrumentType != "" && !matchesInstrumentType(sel.InstrumentType, inst.Kind) {
			return sdkmetric.Stream{}, false
		}
		if sel.Unit != "" && inst.Unit != sel.Unit {
			return sdkmetric.Stream{}, false
		}
		if sel.MeterName != "" && inst.Scope.Name != sel.MeterName {
			return sdkmetric.Stream{}, false
		}
		if sel.MeterVersion != "" && inst.Scope.Version != sel.MeterVersion {
			return sdkmetric.Stream{}, false
		}
		if sel.MeterSchemaURL != "" && inst.Scope.SchemaURL != sel.MeterSchemaURL {
			return sdkmetric.Stream{}, false
		}

		out := sdkmetric.Stream{
			Name:        inst.Name,
			Description: inst.Description,
			Unit:        inst.Unit,
		}
		if st.Name != "" {
			out.Name = st.Name
		}
		if st.Description != "" {
			out.Description = st.Description
		}
		if st.AttributeKeys != nil {
			inc := st.AttributeKeys.Included
			exc := st.AttributeKeys.Excluded
			out.AttributeFilter = func(kv attribute.KeyValue) bool {
				k := string(kv.Key)
				if len(inc) > 0 {
					matched := false
					for _, pat := range inc {
						if config.MatchGlob(pat, k, false) {
							matched = true
							break
						}
					}
					if !matched {
						return false
					}
				}
				for _, pat := range exc {
					if config.MatchGlob(pat, k, false) {
						return false
					}
				}
				return true
			}
		}
		if st.Aggregation != nil {
			out.Aggregation = compileAggregation(st.Aggregation)
		}
		return out, true
	}
}

func matchesInstrumentType(want string, kind sdkmetric.InstrumentKind) bool {
	switch strings.ToLower(strings.TrimSpace(want)) {
	case "counter":
		return kind == sdkmetric.InstrumentKindCounter
	case "up_down_counter":
		return kind == sdkmetric.InstrumentKindUpDownCounter
	case "histogram":
		return kind == sdkmetric.InstrumentKindHistogram
	case "gauge":
		return kind == sdkmetric.InstrumentKindGauge
	case "observable_counter":
		return kind == sdkmetric.InstrumentKindObservableCounter
	case "observable_up_down_counter":
		return kind == sdkmetric.InstrumentKindObservableUpDownCounter
	case "observable_gauge":
		return kind == sdkmetric.InstrumentKindObservableGauge
	default:
		return false
	}
}

func compileAggregation(a *config.ViewAggregationCfg) sdkmetric.Aggregation {
	switch {
	case a.Drop != nil:
		return sdkmetric.AggregationDrop{}
	case a.Sum != nil:
		return sdkmetric.AggregationSum{}
	case a.LastValue != nil:
		return sdkmetric.AggregationLastValue{}
	case a.ExplicitBucketHistogram != nil:
		agg := sdkmetric.AggregationExplicitBucketHistogram{}
		if a.ExplicitBucketHistogram.Boundaries != nil {
			agg.Boundaries = *a.ExplicitBucketHistogram.Boundaries
		}
		if a.ExplicitBucketHistogram.RecordMinMax != nil {
			agg.NoMinMax = !*a.ExplicitBucketHistogram.RecordMinMax
		}
		return agg
	case a.Base2ExponentialBucketHistogram != nil:
		agg := sdkmetric.AggregationBase2ExponentialHistogram{
			MaxSize:  160,
			MaxScale: 20,
		}
		if a.Base2ExponentialBucketHistogram.MaxSize != nil {
			agg.MaxSize = *a.Base2ExponentialBucketHistogram.MaxSize
		}
		if a.Base2ExponentialBucketHistogram.MaxScale != nil {
			agg.MaxScale = *a.Base2ExponentialBucketHistogram.MaxScale
		}
		if a.Base2ExponentialBucketHistogram.RecordMinMax != nil {
			agg.NoMinMax = !*a.Base2ExponentialBucketHistogram.RecordMinMax
		}
		return agg
	default:
		return sdkmetric.AggregationDefault{}
	}
}

func buildReferenceLoggerProvider(res *resource.Resource, doc *config.Document, exp sdklog.Exporter) *sdklog.LoggerProvider {
	opts := []sdklog.LoggerProviderOption{
		sdklog.WithResource(res),
	}

	// Attribute limits: global attribute_limits, then logger_provider.limits overrides.
	if doc != nil && doc.AttributeLimits != nil {
		if doc.AttributeLimits.AttributeCountLimit != nil {
			opts = append(opts, sdklog.WithAttributeCountLimit(*doc.AttributeLimits.AttributeCountLimit))
		}
		if doc.AttributeLimits.AttributeValueLengthLimit != nil {
			opts = append(opts, sdklog.WithAttributeValueLengthLimit(*doc.AttributeLimits.AttributeValueLengthLimit))
		}
	}
	if doc != nil && doc.LoggerProvider != nil && doc.LoggerProvider.Limits != nil {
		if doc.LoggerProvider.Limits.AttributeCountLimit != nil {
			opts = append(opts, sdklog.WithAttributeCountLimit(*doc.LoggerProvider.Limits.AttributeCountLimit))
		}
		if doc.LoggerProvider.Limits.AttributeValueLengthLimit != nil {
			opts = append(opts, sdklog.WithAttributeValueLengthLimit(*doc.LoggerProvider.Limits.AttributeValueLengthLimit))
		}
	}

	var proc sdklog.Processor = sdklog.NewBatchProcessor(exp,
		sdklog.WithExportInterval(100*time.Millisecond),
	)
	if doc != nil && doc.LoggerProvider != nil {
		cfg := doc.LoggerProvider.LoggerConfiguratorDev
		if cfg == nil {
			cfg = doc.LoggerProvider.LoggerConfigurator
		}
		if cfg != nil {
			proc = newLoggerConfiguratorProcessor(proc, cfg)
		}
	}
	opts = append(opts, sdklog.WithProcessor(proc))

	return sdklog.NewLoggerProvider(opts...)
}

// loggerConfiguratorProcessor implements OTel 1.0 LoggerConfigurator filtering semantics
// on top of an upstream sdklog.Processor for the Reference Go SDK.
type loggerConfiguratorProcessor struct {
	next        sdklog.Processor
	defaultRule resolvedLoggerRule
	rules       []namedCompiledRule
}

type resolvedLoggerRule struct {
	enabled     bool
	minSeverity log.Severity
	traceBased  bool
}

type namedCompiledRule struct {
	pattern string
	rule    resolvedLoggerRule
}

func resolveRule(r *config.LoggerRuleCfg) resolvedLoggerRule {
	out := resolvedLoggerRule{
		enabled:     true,
		minSeverity: log.SeverityUndefined,
		traceBased:  false,
	}
	if r == nil {
		return out
	}
	if r.Enabled != nil {
		out.enabled = *r.Enabled
	}
	if sev, ok := config.ParseSeverity(&r.MinimumSeverity); ok {
		out.minSeverity = sev
	}
	if r.TraceBased != nil {
		out.traceBased = *r.TraceBased
	}
	return out
}

func newLoggerConfiguratorProcessor(next sdklog.Processor, cfg *config.LoggerConfiguratorCfg) *loggerConfiguratorProcessor {
	p := &loggerConfiguratorProcessor{
		next:        next,
		defaultRule: resolveRule(cfg.DefaultConfig),
		rules:       make([]namedCompiledRule, 0, len(cfg.Loggers)),
	}
	for _, lr := range cfg.Loggers {
		rCopy := lr.Config
		p.rules = append(p.rules, namedCompiledRule{
			pattern: lr.Name,
			rule:    resolveRule(&rCopy),
		})
	}
	return p
}

func (p *loggerConfiguratorProcessor) ruleFor(scopeName string) resolvedLoggerRule {
	for _, r := range p.rules {
		if config.MatchGlob(r.pattern, scopeName, false) {
			return r.rule
		}
	}
	return p.defaultRule
}

func (p *loggerConfiguratorProcessor) shouldKeep(scopeName string, sev log.Severity, sc trace.SpanContext) bool {
	r := p.ruleFor(scopeName)
	if !r.enabled {
		return false
	}
	// Per OTel Logs spec: UNSPECIFIED (0) bypasses minimum_severity filtering.
	if r.minSeverity > 0 && sev > 0 && sev < r.minSeverity {
		return false
	}
	if r.traceBased && sc.IsValid() && !sc.IsSampled() {
		return false
	}
	return true
}

func (p *loggerConfiguratorProcessor) Enabled(ctx context.Context, param sdklog.EnabledParameters) bool {
	sc := trace.SpanContextFromContext(ctx)
	if !p.shouldKeep(param.InstrumentationScope.Name, param.Severity, sc) {
		return false
	}
	return p.next.Enabled(ctx, param)
}

func (p *loggerConfiguratorProcessor) OnEmit(ctx context.Context, record *sdklog.Record) error {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() && record.TraceID().IsValid() && record.SpanID().IsValid() {
		sc = trace.NewSpanContext(trace.SpanContextConfig{
			TraceID:    record.TraceID(),
			SpanID:     record.SpanID(),
			TraceFlags: record.TraceFlags(),
		})
	}
	if !p.shouldKeep(record.InstrumentationScope().Name, record.Severity(), sc) {
		return nil
	}
	return p.next.OnEmit(ctx, record)
}

func (p *loggerConfiguratorProcessor) Shutdown(ctx context.Context) error {
	return p.next.Shutdown(ctx)
}

func (p *loggerConfiguratorProcessor) ForceFlush(ctx context.Context) error {
	return p.next.ForceFlush(ctx)
}

// defaultConfigForScenario provides programmatic fallback defaults if --config is omitted.
func defaultConfigForScenario(id string) *config.Document {
	intPtr := func(v int) *int { return &v }
	int32Ptr := func(v int32) *int32 { return &v }
	boolPtr := func(v bool) *bool { return &v }
	floatSlicePtr := func(v ...float64) *[]float64 { return &v }

	switch id {
	case "B5":
		return &config.Document{
			AttributeLimits: &config.AttributeLimits{
				AttributeValueLengthLimit: intPtr(8),
			},
			TracerProvider: &config.TracerProviderCfg{
				Limits: &config.SpanLimitsCfg{
					AttributeCountLimit:      intPtr(3),
					EventCountLimit:          intPtr(2),
					LinkCountLimit:           intPtr(2),
					EventAttributeCountLimit: intPtr(2),
					LinkAttributeCountLimit:  intPtr(2),
				},
			},
		}
	case "B6_post_sample_off":
		return &config.Document{
			TracerProvider: &config.TracerProviderCfg{
				Sampler: &config.SamplerUnionCfg{AlwaysOff: &struct{}{}},
			},
		}
	case "B7":
		return &config.Document{
			TracerProvider: &config.TracerProviderCfg{
				Processors: []config.ProcessorUnion{{
					Batch: &config.BatchProcessorCfg{
						ScheduleDelay:      intPtr(5000),
						MaxExportBatchSize: intPtr(16),
					},
				}},
			},
		}
	case "C5":
		return &config.Document{
			MeterProvider: &config.MeterProviderCfg{
				Views: []config.ViewCfg{{
					Selector: config.ViewSelectorCfg{InstrumentName: "exp.latency*"},
					Stream: config.ViewStreamCfg{
						Aggregation: &config.ViewAggregationCfg{
							Base2ExponentialBucketHistogram: &config.ExponentialHistCfg{
								MaxSize:      int32Ptr(20),
								MaxScale:     int32Ptr(20),
								RecordMinMax: boolPtr(true),
							},
						},
					},
				}},
			},
		}
	case "D2":
		return &config.Document{
			MeterProvider: &config.MeterProviderCfg{
				Readers: []config.MetricReaderCfg{{
					Periodic: &config.PeriodicReaderCfg{
						Exporter: &config.ExporterUnionCfg{
							OTLPGRPC: &config.OTLPGRPCExporterCfg{TemporalityPreference: "delta"},
						},
					},
				}},
				Views: []config.ViewCfg{{
					Selector: config.ViewSelectorCfg{InstrumentName: "d2.exp_hist"},
					Stream: config.ViewStreamCfg{
						Aggregation: &config.ViewAggregationCfg{
							Base2ExponentialBucketHistogram: &config.ExponentialHistCfg{
								MaxSize:      int32Ptr(20),
								MaxScale:     int32Ptr(20),
								RecordMinMax: boolPtr(true),
							},
						},
					},
				}},
			},
		}
	case "D3":
		return &config.Document{
			MeterProvider: &config.MeterProviderCfg{
				Readers: []config.MetricReaderCfg{{
					Periodic: &config.PeriodicReaderCfg{
						Exporter: &config.ExporterUnionCfg{
							OTLPGRPC: &config.OTLPGRPCExporterCfg{TemporalityPreference: "low_memory"},
						},
					},
				}},
			},
		}
	case "E1":
		return &config.Document{
			MeterProvider: &config.MeterProviderCfg{
				Views: []config.ViewCfg{
					{
						Selector: config.ViewSelectorCfg{InstrumentName: "http.server.*"},
						Stream: config.ViewStreamCfg{
							Name:        "http.server.renamed",
							Description: "Renamed via wildcard view",
						},
					},
					{
						Selector: config.ViewSelectorCfg{
							InstrumentName: "db.?.time",
							Unit:           "ms",
						},
						Stream: config.ViewStreamCfg{
							Name:        "db.query.time_ms",
							Description: "Matched single-char glob and unit",
						},
					},
					{
						Selector: config.ViewSelectorCfg{
							InstrumentType: "counter",
							MeterName:      "e1.special.meter",
							MeterVersion:   "2.0.0",
							MeterSchemaURL: DefaultSchemaURL,
						},
						Stream: config.ViewStreamCfg{
							Name:        "e1.meter.matched",
							Description: "Matched by full meter identity",
						},
					},
				},
			},
		}
	case "E2":
		return &config.Document{
			MeterProvider: &config.MeterProviderCfg{
				Views: []config.ViewCfg{
					{
						Selector: config.ViewSelectorCfg{InstrumentName: "internal.debug.*"},
						Stream:   config.ViewStreamCfg{Aggregation: &config.ViewAggregationCfg{Drop: &struct{}{}}},
					},
					{
						Selector: config.ViewSelectorCfg{InstrumentName: "rpc.duration"},
						Stream: config.ViewStreamCfg{
							Name: "rpc.duration.explicit",
							Aggregation: &config.ViewAggregationCfg{
								ExplicitBucketHistogram: &config.ExplicitHistogramCfg{
									Boundaries:   floatSlicePtr(10, 50, 100),
									RecordMinMax: boolPtr(true),
								},
							},
						},
					},
					{
						Selector: config.ViewSelectorCfg{InstrumentName: "rpc.duration"},
						Stream: config.ViewStreamCfg{
							Name: "rpc.duration.exp",
							Aggregation: &config.ViewAggregationCfg{
								Base2ExponentialBucketHistogram: &config.ExponentialHistCfg{
									MaxSize:      int32Ptr(20),
									MaxScale:     int32Ptr(20),
									RecordMinMax: boolPtr(true),
								},
							},
						},
					},
				},
			},
		}
	case "E3":
		return &config.Document{
			MeterProvider: &config.MeterProviderCfg{
				Views: []config.ViewCfg{{
					Selector: config.ViewSelectorCfg{InstrumentName: "http.requests"},
					Stream: config.ViewStreamCfg{
						AttributeKeys: &config.IncludeExcludeCfg{
							Included: []string{"http.method", "http.status_code", "tenant"},
							Excluded: []string{"tenant"},
						},
					},
				}},
			},
		}
	case "E4":
		return &config.Document{
			MeterProvider: &config.MeterProviderCfg{
				Views: []config.ViewCfg{
					{
						Selector: config.ViewSelectorCfg{InstrumentName: "e4.hist.custom"},
						Stream: config.ViewStreamCfg{
							Aggregation: &config.ViewAggregationCfg{
								ExplicitBucketHistogram: &config.ExplicitHistogramCfg{
									Boundaries:   floatSlicePtr(1.0, 10.0, 100.0),
									RecordMinMax: boolPtr(false),
								},
							},
						},
					},
					{
						Selector: config.ViewSelectorCfg{InstrumentName: "e4.counter.as_gauge"},
						Stream: config.ViewStreamCfg{
							Aggregation: &config.ViewAggregationCfg{LastValue: &struct{}{}},
						},
					},
					{
						Selector: config.ViewSelectorCfg{InstrumentName: "e4.hist.empty_bounds"},
						Stream: config.ViewStreamCfg{
							Aggregation: &config.ViewAggregationCfg{
								ExplicitBucketHistogram: &config.ExplicitHistogramCfg{
									Boundaries:   floatSlicePtr(),
									RecordMinMax: boolPtr(true),
								},
							},
						},
					},
				},
			},
		}
	case "E5":
		return &config.Document{
			MeterProvider: &config.MeterProviderCfg{
				Readers: []config.MetricReaderCfg{{
					Periodic: &config.PeriodicReaderCfg{
						CardinalityLimits: &config.CardinalityLimitCfg{Default: intPtr(5)},
					},
				}},
			},
		}
	case "F1_always_off":
		return &config.Document{MeterProvider: &config.MeterProviderCfg{ExemplarFilter: "always_off"}}
	case "F1_always_on":
		return &config.Document{MeterProvider: &config.MeterProviderCfg{ExemplarFilter: "always_on"}}
	case "F1_trace_based":
		return &config.Document{MeterProvider: &config.MeterProviderCfg{ExemplarFilter: "trace_based"}}
	case "F2":
		return &config.Document{
			MeterProvider: &config.MeterProviderCfg{
				ExemplarFilter: "trace_based",
				Views: []config.ViewCfg{{
					Selector: config.ViewSelectorCfg{InstrumentName: "f2.http.requests"},
					Stream: config.ViewStreamCfg{
						AttributeKeys: &config.IncludeExcludeCfg{
							Included: []string{"http.method"},
						},
					},
				}},
			},
		}
	case "F3":
		return &config.Document{
			MeterProvider: &config.MeterProviderCfg{
				ExemplarFilter: "trace_based",
				Views: []config.ViewCfg{{
					Selector: config.ViewSelectorCfg{InstrumentName: "f3.exp_hist"},
					Stream: config.ViewStreamCfg{
						Aggregation: &config.ViewAggregationCfg{
							Base2ExponentialBucketHistogram: &config.ExponentialHistCfg{
								MaxSize:      int32Ptr(20),
								MaxScale:     int32Ptr(20),
								RecordMinMax: boolPtr(true),
							},
						},
					},
				}},
			},
		}
	case "G3":
		doc, _ := config.Parse([]byte(`
file_format: "1.0"
logger_provider:
  logger_configurator/development:
    default_config:
      minimum_severity: info
    loggers:
      - name: "noisy.*"
        config: { enabled: false }
      - name: "audit.*"
        config: { minimum_severity: debug }
      - name: "sampled.*"
        config: { trace_based: true }
`), func(string) (string, bool) { return "", false })
		return doc
	case "G4":
		return &config.Document{
			LoggerProvider: &config.LoggerProviderCfg{
				Limits: &config.LogLimitsCfg{
					AttributeCountLimit:       intPtr(2),
					AttributeValueLengthLimit: intPtr(8),
				},
			},
		}
	case "H1_disabled":
		return &config.Document{Disabled: boolPtr(true)}
	default:
		return nil
	}
}
