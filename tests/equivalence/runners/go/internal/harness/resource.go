package harness

import (
	"go.opentelemetry.io/otel/attribute"
)

// DefaultServiceName is the default service.name attached to SDK resources across scenarios.
const DefaultServiceName = "conformance-svc"

// DefaultSchemaURL is the default OTel schema URL used when a scenario explicitly sets one.
const DefaultSchemaURL = "https://opentelemetry.io/schemas/1.28.0"

// SDKResource returns the base SDK resource schema URL and attributes for a given canonical scenario ID.
// Both Reference and OTLP-MMAP modes use this identical resource definition.
func SDKResource(scenarioID string) (string, []attribute.KeyValue) {
	base := []attribute.KeyValue{
		attribute.String("service.name", DefaultServiceName),
	}

	switch scenarioID {
	case "A1":
		return "", append(base,
			attribute.String("res.str", "hello-resource"),
			attribute.Bool("res.bool", true),
			attribute.Int64("res.int64", 42),
			attribute.Float64("res.float64", 3.14159),
			attribute.StringSlice("res.str_arr", []string{"alpha", "beta", ""}),
			attribute.BoolSlice("res.bool_arr", []bool{true, false, true}),
			attribute.Int64Slice("res.int64_arr", []int64{-1, 0, 9007199254740991}),
			attribute.Float64Slice("res.float64_arr", []float64{-0.5, 0.0, 2.5}),
			attribute.String("res.empty_str", ""),
			attribute.String("res.utf8", "日本語🚀"),
		)
	case "A3_fill_missing", "A3_override", "A3_sdk_only":
		return DefaultSchemaURL, append(base,
			attribute.String("sdk.only.attr", "from-sdk"),
		)
	case "A4":
		return DefaultSchemaURL, append(base,
			attribute.String("service.version", "1.0.0"),
		)
	default:
		return "", base
	}
}
