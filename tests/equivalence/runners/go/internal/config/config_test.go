package config

import (
	"testing"

	"go.opentelemetry.io/otel/attribute"
)

func TestEnvSubstitutionAndResourceParsing(t *testing.T) {
	env := map[string]string{
		"OTLP_EQ_ENV_SVC":             "env-service",
		"OTLP_EQ_ENV_INT":             "42",
		"OTLP_EQ_ENV_BOOL":            "true",
		"OTLP_EQ_ENV_DOUBLE":          "3.25",
		"OTLP_EQ_NO_DOUBLE_SUB":       "${OTLP_EQ_ENV_SVC}",
		"_OTLP_EQ_LEADING_UNDERSCORE": "underscore-ok",
	}
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}

	raw := []byte(`
file_format: "1.0"
resource:
  attributes_list: "deployment.environment.name=from_list,cloud.region=us%20east%2C1,team.owner=observability"
  attributes:
    - name: deployment.environment.name
      value: staging
    - name: env.svc
      value: ${OTLP_EQ_ENV_SVC}
    - name: env.fallback
      value: ${OTLP_EQ_UNSET:-fallback-val}
    - name: env.unset
      value: ${OTLP_EQ_UNSET}
    - name: env.escaped
      value: "$$LITERAL"
    - name: env.leading_underscore
      value: ${_OTLP_EQ_LEADING_UNDERSCORE}
    - name: env.no_double_sub
      value: ${OTLP_EQ_NO_DOUBLE_SUB}
    - name: env.int
      value: ${OTLP_EQ_ENV_INT}
    - name: env.bool
      value: ${OTLP_EQ_ENV_BOOL}
    - name: env.double
      value: ${OTLP_EQ_ENV_DOUBLE}
    - name: env.str_coerced
      type: string
      value: ${OTLP_EQ_ENV_INT}
`)

	doc, err := Parse(raw, lookup)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	attrs := doc.Resource.ParseResourceAttributes()
	got := make(map[string]attribute.Value, len(attrs))
	for _, kv := range attrs {
		got[string(kv.Key)] = kv.Value
	}

	if got["deployment.environment.name"].AsString() != "staging" {
		t.Fatalf("expected structured attribute precedence 'staging', got %v", got["deployment.environment.name"])
	}
	if got["cloud.region"].AsString() != "us east,1" {
		t.Fatalf("expected percent-decoded 'us east,1', got %q", got["cloud.region"].AsString())
	}
	if got["team.owner"].AsString() != "observability" {
		t.Fatalf("expected 'observability', got %q", got["team.owner"].AsString())
	}
	if got["env.svc"].AsString() != "env-service" {
		t.Fatalf("expected 'env-service', got %q", got["env.svc"].AsString())
	}
	if got["env.fallback"].AsString() != "fallback-val" {
		t.Fatalf("expected 'fallback-val', got %q", got["env.fallback"].AsString())
	}
	if _, exists := got["env.unset"]; exists {
		t.Fatalf("expected unset env var to resolve to null and be omitted, got %v", got["env.unset"])
	}
	if got["env.escaped"].AsString() != "$LITERAL" {
		t.Fatalf("expected '$LITERAL', got %q", got["env.escaped"].AsString())
	}
	if got["env.leading_underscore"].AsString() != "underscore-ok" {
		t.Fatalf("expected 'underscore-ok', got %q", got["env.leading_underscore"].AsString())
	}
	if got["env.no_double_sub"].AsString() != "${OTLP_EQ_ENV_SVC}" {
		t.Fatalf("expected no double substitution, got %q", got["env.no_double_sub"].AsString())
	}
	if got["env.int"].Type() != attribute.INT64 || got["env.int"].AsInt64() != 42 {
		t.Fatalf("expected int64(42), got %v (%v)", got["env.int"], got["env.int"].Type())
	}
	if got["env.bool"].Type() != attribute.BOOL || !got["env.bool"].AsBool() {
		t.Fatalf("expected bool(true), got %v (%v)", got["env.bool"], got["env.bool"].Type())
	}
	if got["env.double"].Type() != attribute.FLOAT64 || got["env.double"].AsFloat64() != 3.25 {
		t.Fatalf("expected float64(3.25), got %v (%v)", got["env.double"], got["env.double"].Type())
	}
	if got["env.str_coerced"].Type() != attribute.STRING || got["env.str_coerced"].AsString() != "42" {
		t.Fatalf("expected string(\"42\"), got %v (%v)", got["env.str_coerced"], got["env.str_coerced"].Type())
	}
}

func TestMatchGlob(t *testing.T) {
	if !MatchGlob("http.server.*", "HTTP.Server.Duration", true) {
		t.Fatal("expected case-insensitive wildcard match")
	}
	if MatchGlob("http.server.*", "HTTP.Server.Duration", false) {
		t.Fatal("expected case-sensitive mismatch")
	}
	if !MatchGlob("db.?.time", "db.q.time", false) {
		t.Fatal("expected single-char ? match")
	}
	if MatchGlob("db.?.time", "db.query.time", false) {
		t.Fatal("expected single-char ? not to match multiple chars")
	}
}
