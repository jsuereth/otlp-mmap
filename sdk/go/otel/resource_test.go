package otel

import (
	"context"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
)

func TestResolveSDKVersionFromBuildInfo(t *testing.T) {
	// Main module with tagged version strips leading 'v'
	if got := resolveSDKVersionFromBuildInfo(&debug.BuildInfo{
		Main: debug.Module{Path: sdkModulePath, Version: "v1.4.2"},
	}); got != "1.4.2" {
		t.Fatalf("Main tagged version: got %q, want 1.4.2", got)
	}

	// Dependency module with tagged version strips leading 'v'
	if got := resolveSDKVersionFromBuildInfo(&debug.BuildInfo{
		Main: debug.Module{Path: "example.com/app", Version: "(devel)"},
		Deps: []*debug.Module{
			{Path: "example.com/other", Version: "v9.9.9"},
			{Path: sdkModulePath, Version: "v0.9.1"},
		},
	}); got != "0.9.1" {
		t.Fatalf("Dep tagged version: got %q, want 0.9.1", got)
	}

	// (devel) and nil BuildInfo fall back to Version constant
	if got := resolveSDKVersionFromBuildInfo(&debug.BuildInfo{
		Main: debug.Module{Path: sdkModulePath, Version: "(devel)"},
	}); got != Version {
		t.Fatalf("(devel) fallback: got %q, want %q", got, Version)
	}
	if got := resolveSDKVersionFromBuildInfo(nil); got != Version {
		t.Fatalf("nil BuildInfo fallback: got %q, want %q", got, Version)
	}
}

func TestDefaultServiceNameFromExecutable(t *testing.T) {
	if got := defaultServiceNameFromExecutable("/usr/local/bin/my-service"); got != "unknown_service:my-service" {
		t.Fatalf("got %q, want unknown_service:my-service", got)
	}
	if got := defaultServiceNameFromExecutable(""); got != "unknown_service" {
		t.Fatalf("got %q, want unknown_service", got)
	}
	if got := defaultServiceNameFromExecutable("   "); got != "unknown_service" {
		t.Fatalf("got %q, want unknown_service", got)
	}
	if got := defaultServiceNameFromExecutable("/"); got != "unknown_service" {
		t.Fatalf("got %q, want unknown_service", got)
	}
}

func TestParseOtelResourceAttributes(t *testing.T) {
	raw := " cloud.region = us%20east%2C1 , eq.val = a%3Db , utf8.val = %E6%97%A5%E6%9C%AC%E8%AA%9E%F0%9F%9A%80 , plus.val = a+b , padded = %20hi%20 , empty.val = , no_equals , =empty_key , bad.hex = %ZZ , bad.trunc = %2 , bad.utf8 = %FF%FE , , dup = first , dup = second "
	parsed := parseOtelResourceAttributes(raw)
	got := make(map[string]string, len(parsed))
	for _, kv := range parsed {
		got[string(kv.Key)] = kv.Value.AsString()
	}

	want := map[string]string{
		"cloud.region": "us east,1",
		"eq.val":       "a=b",
		"utf8.val":     "日本語🚀",
		"plus.val":     "a+b",
		"padded":       " hi ",
		"empty.val":    "",
		"dup":          "second",
	}
	if len(got) != len(want) {
		t.Fatalf("parsed %d attrs (%v), want %d (%v)", len(got), got, len(want), want)
	}
	for k, wv := range want {
		if gv, ok := got[k]; !ok || gv != wv {
			t.Errorf("key %q: got %q (ok=%v), want %q", k, gv, ok, wv)
		}
	}
}

func TestResolveResourceAttributesPrecedence(t *testing.T) {
	mkEnv := func(m map[string]string) func(string) (string, bool) {
		return func(k string) (string, bool) {
			v, ok := m[k]
			return v, ok
		}
	}
	toMap := func(kvs []attribute.KeyValue) map[string]attribute.Value {
		m := make(map[string]attribute.Value, len(kvs))
		for _, kv := range kvs {
			m[string(kv.Key)] = kv.Value
		}
		return m
	}

	// 1. Defaults only
	defaults := resolveResourceAttributes(nil, mkEnv(nil), "unknown_service:worker")
	dm := toMap(defaults)
	if len(defaults) != 4 || len(dm) != 4 {
		t.Fatalf("expected 4 unique default attrs, got %d (%v)", len(defaults), defaults)
	}
	if dm["service.name"].AsString() != "unknown_service:worker" {
		t.Errorf("service.name = %q", dm["service.name"].AsString())
	}
	if dm["telemetry.sdk.name"].AsString() != "otlp-mmap" {
		t.Errorf("telemetry.sdk.name = %q", dm["telemetry.sdk.name"].AsString())
	}
	if dm["telemetry.sdk.language"].AsString() != "go" {
		t.Errorf("telemetry.sdk.language = %q", dm["telemetry.sdk.language"].AsString())
	}
	if dm["telemetry.sdk.version"].AsString() != TelemetrySDKVersion {
		t.Errorf("telemetry.sdk.version = %q", dm["telemetry.sdk.version"].AsString())
	}

	// 2. OTEL_RESOURCE_ATTRIBUTES overrides default service.name
	envOnly := resolveResourceAttributes(nil, mkEnv(map[string]string{
		"OTEL_RESOURCE_ATTRIBUTES": "service.name=from-attr,deployment.environment.name=staging",
	}), "unknown_service:worker")
	em := toMap(envOnly)
	if em["service.name"].AsString() != "from-attr" {
		t.Errorf("service.name = %q, want from-attr", em["service.name"].AsString())
	}
	if em["deployment.environment.name"].AsString() != "staging" {
		t.Errorf("deployment.environment.name = %q, want staging", em["deployment.environment.name"].AsString())
	}

	// 3. OTEL_SERVICE_NAME overrides OTEL_RESOURCE_ATTRIBUTES service.name
	svcEnv := resolveResourceAttributes(nil, mkEnv(map[string]string{
		"OTEL_RESOURCE_ATTRIBUTES": "service.name=from-attr,env=prod",
		"OTEL_SERVICE_NAME":        "from-service-env",
	}), "unknown_service:worker")
	sm := toMap(svcEnv)
	if sm["service.name"].AsString() != "from-service-env" {
		t.Errorf("service.name = %q, want from-service-env", sm["service.name"].AsString())
	}
	if sm["env"].AsString() != "prod" {
		t.Errorf("env = %q, want prod", sm["env"].AsString())
	}

	// 4. Empty OTEL_SERVICE_NAME is ignored
	emptySvcEnv := resolveResourceAttributes(nil, mkEnv(map[string]string{
		"OTEL_RESOURCE_ATTRIBUTES": "service.name=from-attr",
		"OTEL_SERVICE_NAME":        "   ",
	}), "unknown_service:worker")
	if toMap(emptySvcEnv)["service.name"].AsString() != "from-attr" {
		t.Errorf("empty OTEL_SERVICE_NAME should not override OTEL_RESOURCE_ATTRIBUTES")
	}

	// 5. Explicit programmatic attributes win over everything (including cross-type override)
	prog := resolveResourceAttributes(
		[]attribute.KeyValue{
			attribute.String("service.name", "explicit-svc"),
			attribute.String("env", "override"),
			attribute.Int64("count", 42),
		},
		mkEnv(map[string]string{
			"OTEL_RESOURCE_ATTRIBUTES": "service.name=from-attr,env=prod,count=99",
			"OTEL_SERVICE_NAME":        "from-service-env",
		}),
		"unknown_service:worker",
	)
	pm := toMap(prog)
	if len(prog) != len(pm) {
		t.Fatalf("duplicate keys found in resolved attributes: %v", prog)
	}
	if pm["service.name"].AsString() != "explicit-svc" {
		t.Errorf("service.name = %q, want explicit-svc", pm["service.name"].AsString())
	}
	if pm["env"].AsString() != "override" {
		t.Errorf("env = %q, want override", pm["env"].AsString())
	}
	if pm["count"].AsInt64() != 42 {
		t.Errorf("count = %v, want 42", pm["count"])
	}
}

func readResourceAttrsFromMmap(t *testing.T, p *Provider) map[string]mmap.AnyValue {
	t.Helper()
	dict := p.Writer().Dict()
	entry, err := dict.ReadEntry(p.resourceRef)
	if err != nil {
		t.Fatalf("ReadEntry(resourceRef=%d): %v", p.resourceRef, err)
	}
	if entry.Kind != mmap.DictKindResource {
		t.Fatalf("expected DictKindResource, got %d", entry.Kind)
	}
	out := make(map[string]mmap.AnyValue, len(entry.Resource.Attributes))
	for _, a := range entry.Resource.Attributes {
		keyEntry, err := dict.ReadEntry(uint32(a.KeyRef))
		if err != nil {
			t.Fatalf("ReadEntry(keyRef=%d): %v", a.KeyRef, err)
		}
		k := keyEntry.String
		if _, dup := out[k]; dup {
			t.Fatalf("duplicate resource attribute key %q in Dictionary v2", k)
		}
		out[k] = a.Value
	}
	return out
}

func TestNewProviderWritesDefaultAndEnvResourceAttributes(t *testing.T) {
	t.Run("defaults only", func(t *testing.T) {
		t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "")
		t.Setenv("OTEL_SERVICE_NAME", "")
		path := filepath.Join(t.TempDir(), "defaults.otlp")
		p, err := NewProvider(path, WithPreset(mmap.PresetEdge2MiB), WithObservableInterval(0))
		if err != nil {
			t.Fatalf("NewProvider: %v", err)
		}
		defer func() { _ = p.Shutdown(context.Background()) }()

		attrs := readResourceAttrsFromMmap(t, p)
		if !strings.HasPrefix(attrs["service.name"].StringVal, "unknown_service") {
			t.Errorf("expected unknown_service* default, got %q", attrs["service.name"].StringVal)
		}
		if attrs["telemetry.sdk.name"].StringVal != "otlp-mmap" {
			t.Errorf("telemetry.sdk.name = %q", attrs["telemetry.sdk.name"].StringVal)
		}
		if attrs["telemetry.sdk.language"].StringVal != "go" {
			t.Errorf("telemetry.sdk.language = %q", attrs["telemetry.sdk.language"].StringVal)
		}
		if attrs["telemetry.sdk.version"].StringVal != TelemetrySDKVersion {
			t.Errorf("telemetry.sdk.version = %q", attrs["telemetry.sdk.version"].StringVal)
		}
	})

	t.Run("env vars and programmatic override", func(t *testing.T) {
		t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "service.name=attr-svc,cloud.region=us%20east%2C1,team=obs")
		t.Setenv("OTEL_SERVICE_NAME", "env-svc")

		// Without explicit service.name: OTEL_SERVICE_NAME wins
		p1, err := NewProvider(
			filepath.Join(t.TempDir(), "env.otlp"),
			WithPreset(mmap.PresetEdge2MiB),
			WithObservableInterval(0),
		)
		if err != nil {
			t.Fatalf("NewProvider: %v", err)
		}
		defer func() { _ = p1.Shutdown(context.Background()) }()
		a1 := readResourceAttrsFromMmap(t, p1)
		if a1["service.name"].StringVal != "env-svc" {
			t.Errorf("service.name = %q, want env-svc", a1["service.name"].StringVal)
		}
		if a1["cloud.region"].StringVal != "us east,1" {
			t.Errorf("cloud.region = %q, want 'us east,1'", a1["cloud.region"].StringVal)
		}
		if a1["team"].StringVal != "obs" {
			t.Errorf("team = %q, want obs", a1["team"].StringVal)
		}

		// With explicit service.name: programmatic attribute wins
		p2, err := NewProvider(
			filepath.Join(t.TempDir(), "override.otlp"),
			WithPreset(mmap.PresetEdge2MiB),
			WithObservableInterval(0),
			WithResourceAttributes(
				attribute.String("service.name", "code-svc"),
				attribute.String("team", "platform"),
			),
		)
		if err != nil {
			t.Fatalf("NewProvider: %v", err)
		}
		defer func() { _ = p2.Shutdown(context.Background()) }()
		a2 := readResourceAttrsFromMmap(t, p2)
		if a2["service.name"].StringVal != "code-svc" {
			t.Errorf("service.name = %q, want code-svc", a2["service.name"].StringVal)
		}
		if a2["team"].StringVal != "platform" {
			t.Errorf("team = %q, want platform", a2["team"].StringVal)
		}
		if a2["cloud.region"].StringVal != "us east,1" {
			t.Errorf("cloud.region = %q, want 'us east,1'", a2["cloud.region"].StringVal)
		}
	})
}
