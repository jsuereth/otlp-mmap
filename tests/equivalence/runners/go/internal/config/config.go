// Package config parses OpenTelemetry Declarative Configuration ("1.0") YAML files
// with OTel-compliant scalar environment variable substitution (${VAR:-default} and $$)
// and glob pattern matching so the reference Go SDK can mirror scenario YAML configs accurately.
package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"unicode"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"gopkg.in/yaml.v3"
)

// Document mirrors the OpenTelemetry Declarative Configuration 1.0 schema.
type Document struct {
	FileFormat      string              `yaml:"file_format"`
	Disabled        *bool               `yaml:"disabled"`
	Resource        *ResourceConfig     `yaml:"resource"`
	AttributeLimits *AttributeLimits    `yaml:"attribute_limits"`
	TracerProvider  *TracerProviderCfg  `yaml:"tracer_provider"`
	MeterProvider   *MeterProviderCfg   `yaml:"meter_provider"`
	LoggerProvider  *LoggerProviderCfg  `yaml:"logger_provider"`
	Distribution    *DistributionConfig `yaml:"distribution"`
}

type ResourceConfig struct {
	Attributes     []AttributeEntry `yaml:"attributes"`
	AttributesList string           `yaml:"attributes_list"`
	SchemaURL      string           `yaml:"schema_url"`
}

type AttributeEntry struct {
	Name  string    `yaml:"name"`
	Value yaml.Node `yaml:"value"`
	Type  string    `yaml:"type"`
}

type AttributeLimits struct {
	AttributeValueLengthLimit *int `yaml:"attribute_value_length_limit"`
	AttributeCountLimit       *int `yaml:"attribute_count_limit"`
}

type TracerProviderCfg struct {
	Limits     *SpanLimitsCfg   `yaml:"limits"`
	Sampler    *SamplerUnionCfg `yaml:"sampler"`
	Processors []ProcessorUnion `yaml:"processors"`
}

type SpanLimitsCfg struct {
	AttributeValueLengthLimit *int `yaml:"attribute_value_length_limit"`
	AttributeCountLimit       *int `yaml:"attribute_count_limit"`
	EventCountLimit           *int `yaml:"event_count_limit"`
	LinkCountLimit            *int `yaml:"link_count_limit"`
	EventAttributeCountLimit  *int `yaml:"event_attribute_count_limit"`
	LinkAttributeCountLimit   *int `yaml:"link_attribute_count_limit"`
}

type SamplerUnionCfg struct {
	AlwaysOn          *struct{}        `yaml:"always_on"`
	AlwaysOff         *struct{}        `yaml:"always_off"`
	TraceIDRatioBased *TraceIDRatioCfg `yaml:"trace_id_ratio_based"`
	ParentBased       *ParentBasedCfg  `yaml:"parent_based"`
}

type TraceIDRatioCfg struct {
	Ratio *float64 `yaml:"ratio"`
}

type ParentBasedCfg struct {
	Root                   *SamplerUnionCfg `yaml:"root"`
	RemoteParentSampled    *SamplerUnionCfg `yaml:"remote_parent_sampled"`
	RemoteParentNotSampled *SamplerUnionCfg `yaml:"remote_parent_not_sampled"`
	LocalParentSampled     *SamplerUnionCfg `yaml:"local_parent_sampled"`
	LocalParentNotSampled  *SamplerUnionCfg `yaml:"local_parent_not_sampled"`
}

type ProcessorUnion struct {
	Batch  *BatchProcessorCfg  `yaml:"batch"`
	Simple *SimpleProcessorCfg `yaml:"simple"`
}

type BatchProcessorCfg struct {
	ScheduleDelay      *int `yaml:"schedule_delay"`
	ExportTimeout      *int `yaml:"export_timeout"`
	MaxQueueSize       *int `yaml:"max_queue_size"`
	MaxExportBatchSize *int `yaml:"max_export_batch_size"`
}

type SimpleProcessorCfg struct{}

type MeterProviderCfg struct {
	ExemplarFilter string            `yaml:"exemplar_filter"`
	Readers        []MetricReaderCfg `yaml:"readers"`
	Views          []ViewCfg         `yaml:"views"`
}

type MetricReaderCfg struct {
	Periodic *PeriodicReaderCfg `yaml:"periodic"`
}

type PeriodicReaderCfg struct {
	Interval          *int                 `yaml:"interval"`
	Timeout           *int                 `yaml:"timeout"`
	Exporter          *ExporterUnionCfg    `yaml:"exporter"`
	CardinalityLimits *CardinalityLimitCfg `yaml:"cardinality_limits"`
}

type ExporterUnionCfg struct {
	OTLPGRPC *OTLPGRPCExporterCfg `yaml:"otlp_grpc"`
	OTAPGRPC *OTLPGRPCExporterCfg `yaml:"otap_grpc"`
}

type OTLPGRPCExporterCfg struct {
	Endpoint                    string `yaml:"endpoint"`
	TemporalityPreference       string `yaml:"temporality_preference"`
	DefaultHistogramAggregation string `yaml:"default_histogram_aggregation"`
}

type CardinalityLimitCfg struct {
	Default                 *int `yaml:"default"`
	Counter                 *int `yaml:"counter"`
	UpDownCounter           *int `yaml:"up_down_counter"`
	Histogram               *int `yaml:"histogram"`
	Gauge                   *int `yaml:"gauge"`
	ObservableCounter       *int `yaml:"observable_counter"`
	ObservableUpDownCounter *int `yaml:"observable_up_down_counter"`
	ObservableGauge         *int `yaml:"observable_gauge"`
}

type ViewCfg struct {
	Selector ViewSelectorCfg `yaml:"selector"`
	Stream   ViewStreamCfg   `yaml:"stream"`
}

type ViewSelectorCfg struct {
	InstrumentName string `yaml:"instrument_name"`
	InstrumentType string `yaml:"instrument_type"`
	Unit           string `yaml:"unit"`
	MeterName      string `yaml:"meter_name"`
	MeterVersion   string `yaml:"meter_version"`
	MeterSchemaURL string `yaml:"meter_schema_url"`
}

type ViewStreamCfg struct {
	Name                        string              `yaml:"name"`
	Description                 string              `yaml:"description"`
	Aggregation                 *ViewAggregationCfg `yaml:"aggregation"`
	AggregationCardinalityLimit *int                `yaml:"aggregation_cardinality_limit"`
	AttributeKeys               *IncludeExcludeCfg  `yaml:"attribute_keys"`
}

type IncludeExcludeCfg struct {
	Included []string `yaml:"included"`
	Excluded []string `yaml:"excluded"`
}

type ViewAggregationCfg struct {
	Default                         *struct{}             `yaml:"default"`
	Drop                            *struct{}             `yaml:"drop"`
	Sum                             *struct{}             `yaml:"sum"`
	LastValue                       *struct{}             `yaml:"last_value"`
	ExplicitBucketHistogram         *ExplicitHistogramCfg `yaml:"explicit_bucket_histogram"`
	Base2ExponentialBucketHistogram *ExponentialHistCfg   `yaml:"base2_exponential_bucket_histogram"`
}

type ExplicitHistogramCfg struct {
	Boundaries   *[]float64 `yaml:"boundaries"`
	RecordMinMax *bool      `yaml:"record_min_max"`
}

type ExponentialHistCfg struct {
	MaxSize      *int32 `yaml:"max_size"`
	MaxScale     *int32 `yaml:"max_scale"`
	RecordMinMax *bool  `yaml:"record_min_max"`
}

type LoggerProviderCfg struct {
	Limits                *LogLimitsCfg          `yaml:"limits"`
	Processors            []ProcessorUnion       `yaml:"processors"`
	LoggerConfiguratorDev *LoggerConfiguratorCfg `yaml:"logger_configurator/development"`
	LoggerConfigurator    *LoggerConfiguratorCfg `yaml:"logger_configurator"`
}

type LogLimitsCfg struct {
	AttributeValueLengthLimit *int `yaml:"attribute_value_length_limit"`
	AttributeCountLimit       *int `yaml:"attribute_count_limit"`
}

type LoggerConfiguratorCfg struct {
	DefaultConfig *LoggerRuleCfg    `yaml:"default_config"`
	Loggers       []NamedLoggerRule `yaml:"loggers"`
}

type NamedLoggerRule struct {
	Name   string        `yaml:"name"`
	Config LoggerRuleCfg `yaml:"config"`
}

type LoggerRuleCfg struct {
	Enabled         *bool      `yaml:"enabled"`
	MinimumSeverity *yaml.Node `yaml:"minimum_severity"`
	TraceBased      *bool      `yaml:"trace_based"`
}

type DistributionConfig struct {
	OTLPMmap *OTLPMmapDistConfig `yaml:"otlp_mmap"`
}

type OTLPMmapDistConfig struct {
	SharedSDKConfig          *bool  `yaml:"shared_sdk_config"`
	ResourceMergeMode        string `yaml:"resource_merge_mode"`
	AllowCollectorPostSample *bool  `yaml:"allow_collector_post_sampling"`
	ShutdownDrainGraceMs     *int   `yaml:"shutdown_drain_grace_ms"`
}

// LoadFile reads and parses a declarative YAML configuration file, performing OTel 1.0
// AST-level scalar environment variable substitution before decoding into Document.
func LoadFile(path string) (*Document, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	return Parse(raw, os.LookupEnv)
}

// Parse parses YAML bytes with scalar env substitution using the provided lookup function.
func Parse(raw []byte, lookup func(string) (string, bool)) (*Document, error) {
	var root yaml.Node
	if err := yaml.Unmarshal(raw, &root); err != nil {
		return nil, fmt.Errorf("unmarshal yaml AST: %w", err)
	}
	substituteNode(&root, lookup)

	var doc Document
	if err := root.Decode(&doc); err != nil {
		return nil, fmt.Errorf("decode config document: %w", err)
	}
	return &doc, nil
}

// substituteNode performs single-pass ${VAR:-default} and $$ substitution on YAML scalar leaves
// without allowing substituted values to introduce new YAML structure or double-substitution.
func substituteNode(n *yaml.Node, lookup func(string) (string, bool)) {
	if n == nil {
		return
	}
	switch n.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, child := range n.Content {
			substituteNode(child, lookup)
		}
	case yaml.MappingNode:
		// Only substitute values (odd indices); mapping keys remain literal.
		for i := 1; i < len(n.Content); i += 2 {
			substituteNode(n.Content[i], lookup)
		}
	case yaml.ScalarNode:
		if !strings.Contains(n.Value, "$") {
			return
		}
		wasQuoted := n.Style == yaml.DoubleQuotedStyle || n.Style == yaml.SingleQuotedStyle
		out, resolvedNull := substituteString(n.Value, lookup)
		if resolvedNull && !wasQuoted {
			n.Tag = "!!null"
			n.Value = ""
			n.Style = 0
			return
		}
		n.Value = out
		if !wasQuoted {
			n.Tag = inferScalarTag(out)
		}
	}
}

func inferScalarTag(s string) string {
	switch s {
	case "true", "false":
		return "!!bool"
	case "null", "~", "":
		return "!!null"
	}
	if _, err := strconv.ParseInt(s, 10, 64); err == nil {
		return "!!int"
	}
	if _, err := strconv.ParseFloat(s, 64); err == nil {
		return "!!float"
	}
	return "!!str"
}

// substituteString implements OTel 1.0 env substitution:
// - $$ -> literal $
// - ${VAR} -> env[VAR] (or null if unset and entire scalar is ${VAR})
// - ${VAR:-default} -> env[VAR] if set & non-empty, else default
// - Single-pass: substituted values are never re-scanned.
func substituteString(in string, lookup func(string) (string, bool)) (string, bool) {
	var b strings.Builder
	b.Grow(len(in))
	i := 0
	allNull := true
	sawExpr := false

	for i < len(in) {
		if in[i] != '$' {
			allNull = false
			b.WriteByte(in[i])
			i++
			continue
		}
		if i+1 < len(in) && in[i+1] == '$' {
			allNull = false
			b.WriteByte('$')
			i += 2
			continue
		}
		if i+1 < len(in) && in[i+1] == '{' {
			end := strings.IndexByte(in[i+2:], '}')
			if end >= 0 {
				expr := in[i+2 : i+2+end]
				name := expr
				defVal := ""
				hasDef := false
				if idx := strings.Index(expr, ":-"); idx >= 0 {
					name = expr[:idx]
					defVal = expr[idx+2:]
					hasDef = true
				}
				if isValidEnvName(name) {
					sawExpr = true
					val, ok := lookup(name)
					if ok && val != "" {
						allNull = false
						b.WriteString(val)
					} else if hasDef {
						allNull = false
						b.WriteString(defVal)
					} else if ok {
						// Explicitly set to empty string: keep empty, not null if part of larger string
						if len(in) > end+3 {
							allNull = false
						}
					}
					i = i + 2 + end + 1
					continue
				}
			}
		}
		allNull = false
		b.WriteByte(in[i])
		i++
	}

	return b.String(), sawExpr && allNull && b.Len() == 0
}

func isValidEnvName(name string) bool {
	if name == "" {
		return false
	}
	for idx, r := range name {
		if idx == 0 {
			if !(r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z')) {
				return false
			}
		} else {
			if !(r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')) {
				return false
			}
		}
	}
	return true
}

// ParseResourceAttributes parses resource.attributes_list and resource.attributes
// with attributes taking precedence over attributes_list (per OTel 1.0 spec).
func (rc *ResourceConfig) ParseResourceAttributes() []attribute.KeyValue {
	if rc == nil {
		return nil
	}
	byKey := make(map[string]attribute.KeyValue)
	var order []string
	setKV := func(kv attribute.KeyValue) {
		k := string(kv.Key)
		if _, exists := byKey[k]; !exists {
			order = append(order, k)
		}
		byKey[k] = kv
	}

	// 1. attributes_list (comma-separated key=value with percent-decoding)
	if strings.TrimSpace(rc.AttributesList) != "" {
		for _, pair := range strings.Split(rc.AttributesList, ",") {
			pair = strings.TrimSpace(pair)
			if pair == "" {
				continue
			}
			k, v, ok := strings.Cut(pair, "=")
			if !ok {
				continue
			}
			k = strings.TrimSpace(k)
			v = strings.TrimSpace(v)
			if unesc, err := url.PathUnescape(v); err == nil {
				v = unesc
			}
			if k != "" {
				setKV(attribute.String(k, v))
			}
		}
	}

	// 2. structured attributes (higher precedence than attributes_list)
	for _, entry := range rc.Attributes {
		if entry.Name == "" || entry.Value.Kind == 0 || entry.Value.Tag == "!!null" {
			continue
		}
		if kv, ok := entryToKeyValue(entry); ok {
			setKV(kv)
		}
	}

	out := make([]attribute.KeyValue, 0, len(order))
	for _, k := range order {
		out = append(out, byKey[k])
	}
	return out
}

func entryToKeyValue(e AttributeEntry) (attribute.KeyValue, bool) {
	t := strings.ToLower(strings.TrimSpace(e.Type))
	n := e.Value

	switch t {
	case "string":
		return attribute.String(e.Name, n.Value), true
	case "bool":
		b, err := strconv.ParseBool(strings.TrimSpace(n.Value))
		if err != nil {
			return attribute.KeyValue{}, false
		}
		return attribute.Bool(e.Name, b), true
	case "int":
		iv, err := strconv.ParseInt(strings.TrimSpace(n.Value), 10, 64)
		if err != nil {
			return attribute.KeyValue{}, false
		}
		return attribute.Int64(e.Name, iv), true
	case "double":
		fv, err := strconv.ParseFloat(strings.TrimSpace(n.Value), 64)
		if err != nil {
			return attribute.KeyValue{}, false
		}
		return attribute.Float64(e.Name, fv), true
	case "string_array":
		var vals []string
		for _, c := range n.Content {
			vals = append(vals, c.Value)
		}
		return attribute.StringSlice(e.Name, vals), true
	case "bool_array":
		var vals []bool
		for _, c := range n.Content {
			b, err := strconv.ParseBool(strings.TrimSpace(c.Value))
			if err == nil {
				vals = append(vals, b)
			}
		}
		return attribute.BoolSlice(e.Name, vals), true
	case "int_array":
		var vals []int64
		for _, c := range n.Content {
			iv, err := strconv.ParseInt(strings.TrimSpace(c.Value), 10, 64)
			if err == nil {
				vals = append(vals, iv)
			}
		}
		return attribute.Int64Slice(e.Name, vals), true
	case "double_array":
		var vals []float64
		for _, c := range n.Content {
			fv, err := strconv.ParseFloat(strings.TrimSpace(c.Value), 64)
			if err == nil {
				vals = append(vals, fv)
			}
		}
		return attribute.Float64Slice(e.Name, vals), true
	}

	// Untyped: infer from YAML node kind & tag
	if n.Kind == yaml.SequenceNode {
		if len(n.Content) == 0 {
			return attribute.StringSlice(e.Name, nil), true
		}
		switch n.Content[0].Tag {
		case "!!bool":
			var vals []bool
			for _, c := range n.Content {
				b, _ := strconv.ParseBool(c.Value)
				vals = append(vals, b)
			}
			return attribute.BoolSlice(e.Name, vals), true
		case "!!int":
			var vals []int64
			for _, c := range n.Content {
				iv, _ := strconv.ParseInt(c.Value, 10, 64)
				vals = append(vals, iv)
			}
			return attribute.Int64Slice(e.Name, vals), true
		case "!!float":
			var vals []float64
			for _, c := range n.Content {
				fv, _ := strconv.ParseFloat(c.Value, 64)
				vals = append(vals, fv)
			}
			return attribute.Float64Slice(e.Name, vals), true
		default:
			var vals []string
			for _, c := range n.Content {
				vals = append(vals, c.Value)
			}
			return attribute.StringSlice(e.Name, vals), true
		}
	}

	switch n.Tag {
	case "!!bool":
		b, err := strconv.ParseBool(n.Value)
		if err == nil {
			return attribute.Bool(e.Name, b), true
		}
	case "!!int":
		iv, err := strconv.ParseInt(n.Value, 10, 64)
		if err == nil {
			return attribute.Int64(e.Name, iv), true
		}
	case "!!float":
		fv, err := strconv.ParseFloat(n.Value, 64)
		if err == nil {
			return attribute.Float64(e.Name, fv), true
		}
	}
	return attribute.String(e.Name, n.Value), true
}

// ParseSeverity converts an OTel YAML severity node (string name or integer 0..24) to log.Severity.
func ParseSeverity(n *yaml.Node) (log.Severity, bool) {
	if n == nil || n.Kind == 0 || n.Tag == "!!null" {
		return log.SeverityUndefined, false
	}
	raw := strings.TrimSpace(n.Value)
	if raw == "" {
		return log.SeverityUndefined, false
	}
	if num, err := strconv.Atoi(raw); err == nil && num >= 0 && num <= 24 {
		return log.Severity(num), true
	}
	switch strings.ToLower(raw) {
	case "trace", "trace1":
		return log.SeverityTrace1, true
	case "trace2":
		return log.SeverityTrace2, true
	case "trace3":
		return log.SeverityTrace3, true
	case "trace4":
		return log.SeverityTrace4, true
	case "debug", "debug1":
		return log.SeverityDebug1, true
	case "debug2":
		return log.SeverityDebug2, true
	case "debug3":
		return log.SeverityDebug3, true
	case "debug4":
		return log.SeverityDebug4, true
	case "info", "info1":
		return log.SeverityInfo1, true
	case "info2":
		return log.SeverityInfo2, true
	case "info3":
		return log.SeverityInfo3, true
	case "info4":
		return log.SeverityInfo4, true
	case "warn", "warn1":
		return log.SeverityWarn1, true
	case "warn2":
		return log.SeverityWarn2, true
	case "warn3":
		return log.SeverityWarn3, true
	case "warn4":
		return log.SeverityWarn4, true
	case "error", "error1":
		return log.SeverityError1, true
	case "error2":
		return log.SeverityError2, true
	case "error3":
		return log.SeverityError3, true
	case "error4":
		return log.SeverityError4, true
	case "fatal", "fatal1":
		return log.SeverityFatal1, true
	case "fatal2":
		return log.SeverityFatal2, true
	case "fatal3":
		return log.SeverityFatal3, true
	case "fatal4":
		return log.SeverityFatal4, true
	}
	return log.SeverityUndefined, false
}

// MatchGlob evaluates OpenTelemetry glob wildcards (* and ?).
func MatchGlob(pattern, text string, caseInsensitiveASCII bool) bool {
	pRunes := []rune(pattern)
	tRunes := []rune(text)
	if caseInsensitiveASCII {
		for i, r := range pRunes {
			if r <= unicode.MaxASCII {
				pRunes[i] = unicode.ToLower(r)
			}
		}
		for i, r := range tRunes {
			if r <= unicode.MaxASCII {
				tRunes[i] = unicode.ToLower(r)
			}
		}
	}
	pi, ti := 0, 0
	starIdx, matchIdx := -1, 0
	for ti < len(tRunes) {
		if pi < len(pRunes) && (pRunes[pi] == '?' || pRunes[pi] == tRunes[ti]) {
			pi++
			ti++
		} else if pi < len(pRunes) && pRunes[pi] == '*' {
			starIdx = pi
			matchIdx = ti
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			ti = matchIdx
		} else {
			return false
		}
	}
	for pi < len(pRunes) && pRunes[pi] == '*' {
		pi++
	}
	return pi == len(pRunes)
}
