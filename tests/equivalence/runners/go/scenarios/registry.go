// Package scenarios implements all 38 OpenTelemetry SDK Equivalence Test Specification
// workloads (A1–H2) strictly against the standard go.opentelemetry.io/otel/* APIs.
//
// ARCHITECTURAL INVARIANT: This package MUST NEVER import any github.com/jsuereth/otlp-mmap/*
// package so identical application code runs verbatim against both the Reference Go OTel SDK
// and the OTLP-MMAP Go SDK.
package scenarios

import (
	"context"
	"fmt"
	"sort"

	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// FlushFunc triggers one deterministic collection / export cycle (used by multi-cycle
// scenarios such as C6, C7, D1, D2, D3, F4).
type FlushFunc func(ctx context.Context) error

// ScenarioFunc executes an OpenTelemetry workload using ONLY standard OTel API interfaces.
type ScenarioFunc func(
	ctx context.Context,
	tp trace.TracerProvider,
	mp metric.MeterProvider,
	lp log.LoggerProvider,
	flush FlushFunc,
) error

// Descriptor describes a registered scenario workload.
type Descriptor struct {
	ID            string
	Suite         string
	Title         string
	MultiCycle    bool
	PendingReason string // non-empty for known unfixed P1 spec gaps
	Run           ScenarioFunc
}

var (
	registry = map[string]Descriptor{}
	aliases  = map[string]string{
		"A3": "A3_fill_missing",
		"B6": "B6_shared_sdk",
		"F1": "F1_trace_based",
		"H1": "H1_otap",
	}
)

func register(d Descriptor) {
	if _, exists := registry[d.ID]; exists {
		panic("duplicate scenario ID: " + d.ID)
	}
	registry[d.ID] = d
}

// Resolve normalizes short aliases (A3, B6, F1, H1) and looks up the scenario descriptor.
func Resolve(id string) (Descriptor, error) {
	if canonical, ok := aliases[id]; ok {
		id = canonical
	}
	d, ok := registry[id]
	if !ok {
		return Descriptor{}, fmt.Errorf("unknown scenario %q (available: %v)", id, IDs())
	}
	return d, nil
}

// All returns all registered scenario descriptors sorted by ID.
func All() []Descriptor {
	ids := IDs()
	out := make([]Descriptor, 0, len(ids))
	for _, id := range ids {
		out = append(out, registry[id])
	}
	return out
}

// IDs returns all canonical scenario IDs sorted lexicographically.
func IDs() []string {
	ids := make([]string, 0, len(registry))
	for id := range registry {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}
