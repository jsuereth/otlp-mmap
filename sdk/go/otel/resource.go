package otel

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"unicode/utf8"

	otelapi "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

// OpenTelemetry SDK default resource attribute identifiers.
const (
	TelemetrySDKName     = "otlp-mmap"
	TelemetrySDKLanguage = "go"

	sdkModulePath = "github.com/jsuereth/otlp-mmap/sdk/go"

	// Version is the fallback semantic version used when Go module build info
	// reports "(devel)" or is unavailable. Kept in sync with root VERSION and
	// CI-enforced by scripts/bump_version.py --check.
	Version = "0.2.0"
)

// TelemetrySDKVersion is the resolved telemetry.sdk.version string, derived
// from runtime/debug.ReadBuildInfo() when available and falling back to Version.
var TelemetrySDKVersion = resolveSDKVersion()

func resolveSDKVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return Version
	}
	return resolveSDKVersionFromBuildInfo(info)
}

func resolveSDKVersionFromBuildInfo(info *debug.BuildInfo) string {
	if info == nil {
		return Version
	}
	if v, ok := normalizeModuleVersion(info.Main.Path, info.Main.Version); ok {
		return v
	}
	for _, dep := range info.Deps {
		if dep == nil {
			continue
		}
		if v, ok := normalizeModuleVersion(dep.Path, dep.Version); ok {
			return v
		}
	}
	return Version
}

func normalizeModuleVersion(modPath, modVersion string) (string, bool) {
	if modPath != sdkModulePath {
		return "", false
	}
	v := strings.TrimSpace(modVersion)
	if v == "" || v == "(devel)" {
		return "", false
	}
	return strings.TrimPrefix(v, "v"), true
}

func defaultServiceName() string {
	exe, err := os.Executable()
	if err != nil || exe == "" {
		if len(os.Args) > 0 {
			exe = os.Args[0]
		}
	}
	return defaultServiceNameFromExecutable(exe)
}

func defaultServiceNameFromExecutable(exe string) string {
	exe = strings.TrimSpace(exe)
	if exe == "" {
		return "unknown_service"
	}
	base := filepath.Base(exe)
	if base == "" || base == "." || base == string(filepath.Separator) || base == "/" {
		return "unknown_service"
	}
	return "unknown_service:" + base
}

func hexNibble(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}

// percentDecode strictly decodes RFC 3986 percent-encoded UTF-8 strings (%XX).
// Unlike application/x-www-form-urlencoded decoding, '+' is preserved literally.
func percentDecode(s string) (string, bool) {
	if strings.IndexByte(s, '%') < 0 {
		return s, utf8.ValidString(s)
	}
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); {
		if s[i] == '%' {
			if i+2 >= len(s) {
				return "", false
			}
			hi, ok1 := hexNibble(s[i+1])
			lo, ok2 := hexNibble(s[i+2])
			if !ok1 || !ok2 {
				return "", false
			}
			out = append(out, (hi<<4)|lo)
			i += 3
		} else {
			out = append(out, s[i])
			i++
		}
	}
	if !utf8.Valid(out) {
		return "", false
	}
	return string(out), true
}

// parseOtelResourceAttributes parses OTEL_RESOURCE_ATTRIBUTES per the OTel Resource SDK spec.
// Trims unencoded whitespace around pairs, keys, and values before percent-decoding so
// percent-encoded boundary whitespace (e.g. %20) is preserved. Malformed pairs are ignored.
func parseOtelResourceAttributes(raw string) []attribute.KeyValue {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []attribute.KeyValue
	idxByKey := make(map[string]int)
	for _, entry := range strings.Split(raw, ",") {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			continue
		}
		rawKey, rawVal, found := strings.Cut(trimmed, "=")
		if !found {
			otelapi.Handle(fmt.Errorf("otlp-mmap: ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry %q (missing '=')", trimmed))
			continue
		}
		rawKey = strings.TrimSpace(rawKey)
		if rawKey == "" {
			otelapi.Handle(fmt.Errorf("otlp-mmap: ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry %q (empty key)", trimmed))
			continue
		}
		rawVal = strings.TrimSpace(rawVal)
		key, ok := percentDecode(rawKey)
		if !ok || key == "" {
			otelapi.Handle(fmt.Errorf("otlp-mmap: ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry %q (invalid key encoding)", trimmed))
			continue
		}
		val, ok := percentDecode(rawVal)
		if !ok {
			otelapi.Handle(fmt.Errorf("otlp-mmap: ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry %q (invalid value encoding)", trimmed))
			continue
		}
		kv := attribute.String(key, val)
		if idx, exists := idxByKey[key]; exists {
			out[idx] = kv
		} else {
			idxByKey[key] = len(out)
			out = append(out, kv)
		}
	}
	return out
}

// resolveResourceAttributes merges resource attributes in strict OpenTelemetry precedence order:
// SDK defaults < OTEL_RESOURCE_ATTRIBUTES < OTEL_SERVICE_NAME < explicit programmatic attributes.
func resolveResourceAttributes(
	userAttrs []attribute.KeyValue,
	envLookup func(string) (string, bool),
	defaultSvc string,
) []attribute.KeyValue {
	out := make([]attribute.KeyValue, 0, 4+len(userAttrs))
	idxByKey := make(map[string]int, 4+len(userAttrs))

	upsert := func(kv attribute.KeyValue) {
		k := string(kv.Key)
		if k == "" {
			return
		}
		if idx, exists := idxByKey[k]; exists {
			out[idx] = kv
		} else {
			idxByKey[k] = len(out)
			out = append(out, kv)
		}
	}

	// 1. SDK defaults
	upsert(attribute.String("service.name", defaultSvc))
	upsert(attribute.String("telemetry.sdk.name", TelemetrySDKName))
	upsert(attribute.String("telemetry.sdk.language", TelemetrySDKLanguage))
	upsert(attribute.String("telemetry.sdk.version", TelemetrySDKVersion))

	// 2. OTEL_RESOURCE_ATTRIBUTES
	if raw, ok := envLookup("OTEL_RESOURCE_ATTRIBUTES"); ok && strings.TrimSpace(raw) != "" {
		for _, kv := range parseOtelResourceAttributes(raw) {
			upsert(kv)
		}
	}

	// 3. OTEL_SERVICE_NAME (overrides OTEL_RESOURCE_ATTRIBUTES service.name)
	if svc, ok := envLookup("OTEL_SERVICE_NAME"); ok {
		trimmed := strings.TrimSpace(svc)
		if trimmed != "" {
			upsert(attribute.String("service.name", trimmed))
		}
	}

	// 4. Explicit programmatic attributes (highest precedence)
	for _, kv := range userAttrs {
		upsert(kv)
	}

	return out
}
