package equivalence_test

import (
	"context"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/jsuereth/otlp-mmap/tests/equivalence/runners/go/internal/harness"
	"github.com/jsuereth/otlp-mmap/tests/equivalence/runners/go/scenarios"
)

// TestScenariosHaveZeroOtlpMmapImports enforces the critical architectural invariant
// that every scenario function in scenarios/ depends strictly on standard OTel APIs.
func TestScenariosHaveZeroOtlpMmapImports(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("scenarios", "*.go"))
	if err != nil {
		t.Fatalf("glob scenarios/*.go: %v", err)
	}
	if len(files) == 0 {
		t.Fatal("expected scenario source files in scenarios/")
	}
	fset := token.NewFileSet()
	for _, f := range files {
		parsed, err := parser.ParseFile(fset, f, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", f, err)
		}
		for _, imp := range parsed.Imports {
			path := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(path, "otlp-mmap") {
				t.Errorf("%s imports forbidden package %q (scenarios/ must use OTel API only)", f, path)
			}
		}
	}
}

// TestScenarioRegistryComplete verifies all 45 canonical scenario IDs (covering A1–H2)
// and short aliases resolve cleanly.
func TestScenarioRegistryComplete(t *testing.T) {
	expectedCanonical := []string{
		"A1", "A2", "A3_fill_missing", "A3_override", "A3_sdk_only", "A4", "A5",
		"B1", "B2", "B3", "B4", "B5", "B6_shared_sdk", "B6_post_sample_off", "B6_post_sample_on", "B7",
		"C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8",
		"D1", "D2", "D3",
		"E1", "E2", "E3", "E4", "E5",
		"F1_trace_based", "F1_always_off", "F1_always_on", "F2", "F3", "F4",
		"G1", "G2", "G3", "G4",
		"H1_disabled", "H1_otap", "H2",
	}
	for _, id := range expectedCanonical {
		desc, err := scenarios.Resolve(id)
		if err != nil {
			t.Errorf("missing scenario %q: %v", id, err)
			continue
		}
		if desc.ID != id {
			t.Errorf("Resolve(%q) returned ID %q", id, desc.ID)
		}
		if desc.Run == nil {
			t.Errorf("scenario %q has nil Run function", id)
		}
	}

	shortAliases := map[string]string{
		"A3": "A3_fill_missing",
		"B6": "B6_shared_sdk",
		"F1": "F1_trace_based",
		"H1": "H1_otap",
	}
	for alias, want := range shortAliases {
		desc, err := scenarios.Resolve(alias)
		if err != nil {
			t.Errorf("alias %q failed to resolve: %v", alias, err)
			continue
		}
		if desc.ID != want {
			t.Errorf("alias %q resolved to %q, want %q", alias, desc.ID, want)
		}
	}
}

// TestAllScenariosMmapSelfCheck runs every scenario through the OTLP-MMAP Go SDK
// and verifies clean execution and non-empty shared-memory output.
// Known unfixed P1 scenarios are skipped unless OTLP_MMAP_RUN_PENDING=1 is set.
func TestAllScenariosMmapSelfCheck(t *testing.T) {
	runPending := os.Getenv("OTLP_MMAP_RUN_PENDING") == "1"

	for _, desc := range scenarios.All() {
		desc := desc
		t.Run(desc.ID, func(t *testing.T) {
			if desc.PendingReason != "" && !runPending {
				t.Skip(desc.PendingReason)
			}
			tmpDir := t.TempDir()
			opts := harness.Options{
				Mode:       "mmap",
				ScenarioID: desc.ID,
				MmapFile:   filepath.Join(tmpDir, desc.ID+".otlp"),
				MmapDir:    tmpDir,
				FlushSleep: time.Millisecond, // fast self-check without external collector
			}
			if err := harness.RunMmap(context.Background(), desc, opts); err != nil {
				t.Fatalf("RunMmap(%s) failed: %v", desc.ID, err)
			}

			if desc.ID == "H2" {
				for _, name := range []string{"audit-app.otlp", "app.otlp"} {
					fi, err := os.Stat(filepath.Join(tmpDir, name))
					if err != nil {
						t.Fatalf("H2 missing expected file %s: %v", name, err)
					}
					if fi.Size() == 0 {
						t.Fatalf("H2 file %s is empty", name)
					}
				}
				return
			}

			fi, err := os.Stat(opts.MmapFile)
			if err != nil {
				t.Fatalf("stat %s: %v", opts.MmapFile, err)
			}
			if fi.Size() == 0 {
				t.Fatalf("mmap file %s is empty", opts.MmapFile)
			}
		})
	}
}

type nopLogExporter struct{}

func (nopLogExporter) Export(context.Context, []sdklog.Record) error { return nil }
func (nopLogExporter) Shutdown(context.Context) error                { return nil }
func (nopLogExporter) ForceFlush(context.Context) error              { return nil }

// TestAllScenariosReferenceSelfCheck executes every scenario workload against in-process
// official OpenTelemetry Go SDK providers to guarantee clean API conformance.
func TestAllScenariosReferenceSelfCheck(t *testing.T) {
	runPending := os.Getenv("OTLP_MMAP_RUN_PENDING") == "1"

	for _, desc := range scenarios.All() {
		desc := desc
		t.Run(desc.ID, func(t *testing.T) {
			if desc.PendingReason != "" && !runPending {
				t.Skip(desc.PendingReason)
			}
			ctx := context.Background()
			schemaURL, attrs := harness.SDKResource(desc.ID)
			var res *resource.Resource
			if schemaURL != "" {
				res = resource.NewWithAttributes(schemaURL, attrs...)
			} else {
				res = resource.NewSchemaless(attrs...)
			}

			spanExp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(
				sdktrace.WithResource(res),
				sdktrace.WithSyncer(spanExp),
			)
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(
				sdkmetric.WithResource(res),
				sdkmetric.WithReader(reader),
			)
			lp := sdklog.NewLoggerProvider(
				sdklog.WithResource(res),
				sdklog.WithProcessor(sdklog.NewSimpleProcessor(nopLogExporter{})),
			)

			flush := func(fctx context.Context) error {
				var rm metricdata.ResourceMetrics
				return reader.Collect(fctx, &rm)
			}

			if err := desc.Run(ctx, tp, mp, lp, flush); err != nil {
				t.Fatalf("scenario %s failed against reference Go SDK: %v", desc.ID, err)
			}
			var finalRM metricdata.ResourceMetrics
			if err := reader.Collect(ctx, &finalRM); err != nil {
				t.Fatalf("collect metrics for %s: %v", desc.ID, err)
			}
			if err := tp.Shutdown(ctx); err != nil {
				t.Fatalf("tp.Shutdown: %v", err)
			}
			if err := mp.Shutdown(ctx); err != nil {
				t.Fatalf("mp.Shutdown: %v", err)
			}
			if err := lp.Shutdown(ctx); err != nil {
				t.Fatalf("lp.Shutdown: %v", err)
			}
		})
	}
}

func TestStripScheme(t *testing.T) {
	cases := map[string]string{
		"http://127.0.0.1:4317":  "127.0.0.1:4317",
		"https://localhost:4317": "localhost:4317",
		"127.0.0.1:4317/":        "127.0.0.1:4317",
	}
	for in, want := range cases {
		if got := harness.StripScheme(in); got != want {
			t.Errorf("StripScheme(%q) = %q, want %q", in, got, want)
		}
	}
}
