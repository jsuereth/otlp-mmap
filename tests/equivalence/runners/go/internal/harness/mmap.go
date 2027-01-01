package harness

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
	mmapotel "github.com/jsuereth/otlp-mmap/sdk/go/otel"
	"github.com/jsuereth/otlp-mmap/tests/equivalence/runners/go/scenarios"
)

// RunMmap executes a scenario against the OTLP-MMAP Go SDK writing to opts.MmapFile
// (or opts.MmapDir for multi-file scenario H2).
func RunMmap(ctx context.Context, desc scenarios.Descriptor, opts Options) error {
	if desc.ID == "H2" {
		return runMmapMultiFileH2(ctx, desc, opts)
	}
	if opts.MmapFile == "" {
		return errors.New("--mmap-file is required in mmap mode")
	}
	if err := os.MkdirAll(filepath.Dir(opts.MmapFile), 0o755); err != nil {
		return fmt.Errorf("mkdir for mmap file: %w", err)
	}

	// A4 exercises Dictionary v2 Resource EntityRefs. Because Go OTel API v1.48.0
	// and sdk/go/otel do not yet expose EntityRef options on Provider, we emit the
	// A4 ResourceEntry with EntityRefs directly via sdk/go/mmap.
	if desc.ID == "A4" {
		return runMmapEntitiesA4(opts.MmapFile)
	}

	schemaURL, resAttrs := SDKResource(desc.ID)
	provOpts := []mmapotel.Option{
		mmapotel.WithResourceAttributes(resAttrs...),
		mmapotel.WithObservableInterval(0), // deterministic async collection strictly on Flush()
	}
	if schemaURL != "" {
		provOpts = append(provOpts, mmapotel.WithResourceSchemaURL(schemaURL))
	}

	prov, err := mmapotel.NewProvider(opts.MmapFile, provOpts...)
	if err != nil {
		return fmt.Errorf("create mmap provider %s: %w", opts.MmapFile, err)
	}

	flushSleep := opts.FlushSleep
	if flushSleep == 0 {
		// Allow collector's 150ms periodic reader to harvest the cycle cleanly before the next cycle.
		flushSleep = 350 * time.Millisecond
	}
	flushFn := func(_ context.Context) error {
		if err := prov.Flush(); err != nil {
			return err
		}
		if flushSleep > 0 {
			time.Sleep(flushSleep)
		}
		return nil
	}

	runErr := desc.Run(
		ctx,
		prov.TracerProvider(),
		prov.MeterProvider(),
		prov.LoggerProvider(),
		flushFn,
	)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	shutErr := prov.Shutdown(shutdownCtx)
	return errors.Join(runErr, shutErr)
}

// runMmapMultiFileH2 writes both audit-app.otlp (critical policy via file_starts_with: "audit-")
// and app.otlp (best_effort policy via file_glob: "*.otlp") inside opts.MmapDir.
func runMmapMultiFileH2(ctx context.Context, desc scenarios.Descriptor, opts Options) error {
	dir := opts.MmapDir
	if dir == "" && opts.MmapFile != "" {
		dir = filepath.Dir(opts.MmapFile)
	}
	if dir == "" {
		return errors.New("--mmap-dir (or --mmap-file) is required for scenario H2")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir for H2 mmap dir: %w", err)
	}

	files := []struct {
		filename    string
		serviceName string
	}{
		{filename: "audit-app.otlp", serviceName: "audit-svc"},
		{filename: "app.otlp", serviceName: DefaultServiceName},
	}

	var errs []error
	for _, f := range files {
		path := filepath.Join(dir, f.filename)
		prov, err := mmapotel.NewProvider(
			path,
			mmapotel.WithResourceAttributes(attribute.String("service.name", f.serviceName)),
			mmapotel.WithObservableInterval(0),
		)
		if err != nil {
			errs = append(errs, fmt.Errorf("create H2 provider %s: %w", path, err))
			continue
		}
		flushFn := func(_ context.Context) error {
			return prov.Flush()
		}
		if err := desc.Run(ctx, prov.TracerProvider(), prov.MeterProvider(), prov.LoggerProvider(), flushFn); err != nil {
			errs = append(errs, fmt.Errorf("run H2 workload on %s: %w", f.filename, err))
		}
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := prov.Shutdown(shutdownCtx); err != nil {
			errs = append(errs, fmt.Errorf("shutdown H2 provider %s: %w", f.filename, err))
		}
		cancel()
	}
	return errors.Join(errs...)
}

// runMmapEntitiesA4 writes a Dictionary v2 ResourceEntry containing an OTel EntityRef
// (type="service", id_keys=["service.name"], description_keys=["service.version"])
// alongside a span, counter measurement, and log record referencing that resource.
func runMmapEntitiesA4(path string) error {
	w, err := mmap.CreateWriter(path, mmap.DefaultConfig(mmap.PresetStandard8MiB))
	if err != nil {
		return fmt.Errorf("create A4 mmap writer: %w", err)
	}
	defer func() { _ = w.Close() }()

	dict := w.Dict()
	schemaRef, err := dict.InternString(DefaultSchemaURL)
	if err != nil {
		return err
	}
	typeRef, err := dict.InternString("service")
	if err != nil {
		return err
	}
	kSvcName, err := dict.InternString("service.name")
	if err != nil {
		return err
	}
	kSvcVer, err := dict.InternString("service.version")
	if err != nil {
		return err
	}
	kSdkName, err := dict.InternString("telemetry.sdk.name")
	if err != nil {
		return err
	}
	kSdkLang, err := dict.InternString("telemetry.sdk.language")
	if err != nil {
		return err
	}
	kSdkVer, err := dict.InternString("telemetry.sdk.version")
	if err != nil {
		return err
	}

	resRef, err := dict.WriteResource(mmap.ResourceEntry{
		SchemaURLRef: schemaRef,
		Attributes: []mmap.Attr{
			{KeyRef: uint64(kSvcName), Value: mmap.StringValue(DefaultServiceName)},
			{KeyRef: uint64(kSvcVer), Value: mmap.StringValue("1.0.0")},
			{KeyRef: uint64(kSdkName), Value: mmap.StringValue(mmapotel.TelemetrySDKName)},
			{KeyRef: uint64(kSdkLang), Value: mmap.StringValue(mmapotel.TelemetrySDKLanguage)},
			{KeyRef: uint64(kSdkVer), Value: mmap.StringValue(mmapotel.TelemetrySDKVersion)},
		},
		EntityRefs: []mmap.EntityRef{
			{
				SchemaURLRef: schemaRef,
				TypeRef:      typeRef,
				IDKeyRefs:    []uint32{kSvcName},
				DescKeyRefs:  []uint32{kSvcVer},
			},
		},
	})
	if err != nil {
		return fmt.Errorf("write A4 resource with entity_refs: %w", err)
	}

	scopeNameRef, err := dict.InternString("conformance.a4")
	if err != nil {
		return err
	}
	scopeRef, err := dict.WriteScope(mmap.ScopeEntry{
		ResourceRef: resRef,
		NameRef:     scopeNameRef,
	})
	if err != nil {
		return fmt.Errorf("write A4 scope: %w", err)
	}

	// Emit one span, one counter measurement, and one log record carrying the EntityRef resource.
	nowNs := uint64(time.Now().UnixNano())
	traceID := [16]byte{0xA4, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	spanID := [8]byte{0xA4, 1, 2, 3, 4, 5, 6, 7}

	if err := w.WriteSpanEvent(&mmap.SpanEvent{
		EventKind:   mmap.SpanEventStart,
		ScopeRef:    scopeRef,
		TraceID:     traceID,
		SpanID:      spanID,
		TimestampNs: nowNs,
		SpanKind:    mmap.SpanKindInternal,
		Flags:       0x101,
		Name:        "a4.entity.span",
	}); err != nil {
		return err
	}
	if err := w.WriteSpanEvent(&mmap.SpanEvent{
		EventKind:   mmap.SpanEventEnd,
		ScopeRef:    scopeRef,
		TraceID:     traceID,
		SpanID:      spanID,
		TimestampNs: nowNs + 1_000_000,
		StatusCode:  mmap.StatusCodeOK,
	}); err != nil {
		return err
	}

	mNameRef, err := dict.InternString("a4.entity.counter")
	if err != nil {
		return err
	}
	metricRef, err := dict.WriteMetricRef(mmap.MetricRefEntry{
		ScopeRef:    scopeRef,
		NameRef:     mNameRef,
		AggKind:     mmap.AggKindSum,
		Temporality: mmap.TemporalityCumulative,
		AggFlags:    mmap.AggFlagIsMonotonic,
	})
	if err != nil {
		return err
	}
	if err := w.WriteMeasurement(mmap.Measurement{
		MetricRef:    metricRef,
		TimeUnixNano: nowNs,
		IntValue:     1,
	}); err != nil {
		return err
	}

	if err := w.WriteLogEvent(&mmap.LogEvent{
		ScopeRef:       scopeRef,
		TimeUnixNano:   nowNs,
		SeverityNumber: 9, // INFO
		HasBody:        true,
		Body:           mmap.StringValue("a4 entity log"),
	}); err != nil {
		return err
	}

	return w.Flush()
}
