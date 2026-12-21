//! OpenTelemetry SDK equivalence test scenarios (Suites A–H, 45 runnable IDs).
//!
//! Programmed **strictly against `opentelemetry::*` API traits** with zero
//! `otlp_mmap_sdk` imports.

pub mod suite_a;
pub mod suite_b;
pub mod suite_c;
pub mod suite_d;
pub mod suite_e;
pub mod suite_f;
pub mod suite_g;
pub mod suite_h;

use anyhow::{Result, bail};
use opentelemetry::logs::LoggerProvider;
use opentelemetry::metrics::MeterProvider;
use opentelemetry::trace::{Tracer, TracerProvider};

pub const DEFAULT_SCHEMA_URL: &str = "https://opentelemetry.io/schemas/1.28.0";

/// Flush callback passed to multi-cycle scenarios.
pub type FlushFn<'a> = &'a dyn Fn() -> Result<()>;

/// Metadata for one runnable scenario.
#[derive(Debug, Clone, Copy)]
pub struct Descriptor {
    pub id: &'static str,
    pub suite: &'static str,
    pub title: &'static str,
    #[allow(dead_code)]
    pub multi_cycle: bool,
}

const ALL_SCENARIOS: &[Descriptor] = &[
    // Suite A
    Descriptor {
        id: "A1",
        suite: "A",
        title: "All Attribute Value Types",
        multi_cycle: false,
    },
    Descriptor {
        id: "A2",
        suite: "A",
        title: "Multi-Scope Identity",
        multi_cycle: false,
    },
    Descriptor {
        id: "A3_fill_missing",
        suite: "A",
        title: "Declarative Config Resource Enrichment (fill_missing)",
        multi_cycle: false,
    },
    Descriptor {
        id: "A3_override",
        suite: "A",
        title: "Declarative Config Resource Enrichment (override)",
        multi_cycle: false,
    },
    Descriptor {
        id: "A3_sdk_only",
        suite: "A",
        title: "Declarative Config Resource Enrichment (sdk_only)",
        multi_cycle: false,
    },
    Descriptor {
        id: "A4",
        suite: "A",
        title: "Resource Entities (entity_refs)",
        multi_cycle: false,
    },
    Descriptor {
        id: "A5",
        suite: "A",
        title: "Config ${ENV:-default} & Type Coercion",
        multi_cycle: false,
    },
    // Suite B
    Descriptor {
        id: "B1",
        suite: "B",
        title: "Hierarchy, Kinds, TraceState & Remote Parent",
        multi_cycle: false,
    },
    Descriptor {
        id: "B2",
        suite: "B",
        title: "Span Lifecycle Mutations",
        multi_cycle: false,
    },
    Descriptor {
        id: "B3",
        suite: "B",
        title: "SetStatus Precedence & Description Rules",
        multi_cycle: false,
    },
    Descriptor {
        id: "B4",
        suite: "B",
        title: "Post-End() Immutability",
        multi_cycle: false,
    },
    Descriptor {
        id: "B5",
        suite: "B",
        title: "Span Limits & dropped_*_count",
        multi_cycle: false,
    },
    Descriptor {
        id: "B6_shared_sdk",
        suite: "B",
        title: "Sampling Boundary (shared_sdk_config)",
        multi_cycle: false,
    },
    Descriptor {
        id: "B6_post_sample_off",
        suite: "B",
        title: "Sampling Boundary (post_sample always_off)",
        multi_cycle: false,
    },
    Descriptor {
        id: "B6_post_sample_on",
        suite: "B",
        title: "Sampling Boundary (post_sample always_on)",
        multi_cycle: false,
    },
    Descriptor {
        id: "B7",
        suite: "B",
        title: "Batch Processor & Shutdown Drain",
        multi_cycle: false,
    },
    // Suite C
    Descriptor {
        id: "C1",
        suite: "C",
        title: "Sync Counter (Int64 & Float64)",
        multi_cycle: false,
    },
    Descriptor {
        id: "C2",
        suite: "C",
        title: "Sync UpDownCounter (Int64 & Float64)",
        multi_cycle: false,
    },
    Descriptor {
        id: "C3",
        suite: "C",
        title: "Sync Gauge (Int64 & Float64)",
        multi_cycle: false,
    },
    Descriptor {
        id: "C4",
        suite: "C",
        title: "Sync Histogram (ExplicitBucketHistogram)",
        multi_cycle: false,
    },
    Descriptor {
        id: "C5",
        suite: "C",
        title: "Base2ExponentialBucketHistogram",
        multi_cycle: false,
    },
    Descriptor {
        id: "C6",
        suite: "C",
        title: "Async ObservableCounter & ObservableUpDownCounter",
        multi_cycle: true,
    },
    Descriptor {
        id: "C7",
        suite: "C",
        title: "Async ObservableGauge",
        multi_cycle: true,
    },
    Descriptor {
        id: "C8",
        suite: "C",
        title: "Metric Attributes Edge Cases",
        multi_cycle: false,
    },
    // Suite D
    Descriptor {
        id: "D1",
        suite: "D",
        title: "Cumulative Multi-Cycle",
        multi_cycle: true,
    },
    Descriptor {
        id: "D2",
        suite: "D",
        title: "Delta Multi-Cycle + Idle Gap + UpDownCounter",
        multi_cycle: true,
    },
    Descriptor {
        id: "D3",
        suite: "D",
        title: "LowMemory Temporality",
        multi_cycle: true,
    },
    // Suite E
    Descriptor {
        id: "E1",
        suite: "E",
        title: "Selectors, Globs, Rename & Description",
        multi_cycle: false,
    },
    Descriptor {
        id: "E2",
        suite: "E",
        title: "Drop View & Multi-View Fan-Out",
        multi_cycle: false,
    },
    Descriptor {
        id: "E3",
        suite: "E",
        title: "attribute_keys Filtering & Series Merging",
        multi_cycle: false,
    },
    Descriptor {
        id: "E4",
        suite: "E",
        title: "View Aggregation Overrides",
        multi_cycle: false,
    },
    Descriptor {
        id: "E5",
        suite: "E",
        title: "Cardinality Limits & Overflow Bucket",
        multi_cycle: false,
    },
    // Suite F
    Descriptor {
        id: "F1_trace_based",
        suite: "F",
        title: "ExemplarFilter Mode (trace_based)",
        multi_cycle: false,
    },
    Descriptor {
        id: "F1_always_off",
        suite: "F",
        title: "ExemplarFilter Mode (always_off)",
        multi_cycle: false,
    },
    Descriptor {
        id: "F1_always_on",
        suite: "F",
        title: "ExemplarFilter Mode (always_on)",
        multi_cycle: false,
    },
    Descriptor {
        id: "F2",
        suite: "F",
        title: "Exemplar filtered_attributes Population",
        multi_cycle: false,
    },
    Descriptor {
        id: "F3",
        suite: "F",
        title: "Reservoir Sizing per Aggregation",
        multi_cycle: false,
    },
    Descriptor {
        id: "F4",
        suite: "F",
        title: "Unconditional Exemplar Reset on Export",
        multi_cycle: true,
    },
    // Suite G
    Descriptor {
        id: "G1",
        suite: "G",
        title: "Full LogRecord Data Model & AnyValue Bodies",
        multi_cycle: false,
    },
    Descriptor {
        id: "G2",
        suite: "G",
        title: "Trace-Correlated Logs",
        multi_cycle: false,
    },
    Descriptor {
        id: "G3",
        suite: "G",
        title: "LoggerConfigurator Filtering",
        multi_cycle: false,
    },
    Descriptor {
        id: "G4",
        suite: "G",
        title: "Log Attribute Limits (Body Exempt)",
        multi_cycle: false,
    },
    // Suite H
    Descriptor {
        id: "H1_disabled",
        suite: "H",
        title: "Config disabled: true exports zero telemetry",
        multi_cycle: false,
    },
    Descriptor {
        id: "H1_otap",
        suite: "H",
        title: "OTAP/gRPC Transport Parity",
        multi_cycle: false,
    },
    Descriptor {
        id: "H2",
        suite: "H",
        title: "Named Policies & Multi-File Rules",
        multi_cycle: false,
    },
];

pub fn all() -> &'static [Descriptor] {
    ALL_SCENARIOS
}

pub fn resolve(id: &str) -> Result<Descriptor> {
    let needle = id.trim();
    ALL_SCENARIOS
        .iter()
        .copied()
        .find(|d| d.id.eq_ignore_ascii_case(needle))
        .ok_or_else(|| anyhow::anyhow!("unknown scenario ID '{needle}'"))
}

pub fn run_scenario<TP, MP, LP>(
    desc: Descriptor,
    tp: &TP,
    mp: &MP,
    lp: &LP,
    flush: FlushFn<'_>,
) -> Result<()>
where
    TP: TracerProvider,
    <TP::Tracer as Tracer>::Span: Send + Sync + 'static,
    MP: MeterProvider,
    LP: LoggerProvider,
{
    match desc.id {
        "A1" => suite_a::scenario_a1(tp, mp, lp),
        "A2" => suite_a::scenario_a2(tp, mp, lp),
        "A3_fill_missing" | "A3_override" | "A3_sdk_only" => suite_a::scenario_a3(tp, mp, lp),
        "A4" => suite_a::scenario_a4(tp, mp, lp),
        "A5" => suite_a::scenario_a5(tp, mp, lp),

        "B1" => suite_b::scenario_b1(tp),
        "B2" => suite_b::scenario_b2(tp),
        "B3" => suite_b::scenario_b3(tp),
        "B4" => suite_b::scenario_b4(tp),
        "B5" => suite_b::scenario_b5(tp),
        "B6_shared_sdk" | "B6_post_sample_off" | "B6_post_sample_on" => suite_b::scenario_b6(tp),
        "B7" => suite_b::scenario_b7(tp),

        "C1" => suite_c::scenario_c1(mp),
        "C2" => suite_c::scenario_c2(mp),
        "C3" => suite_c::scenario_c3(mp),
        "C4" => suite_c::scenario_c4(mp),
        "C5" => suite_c::scenario_c5(mp),
        "C6" => suite_c::scenario_c6(mp, flush),
        "C7" => suite_c::scenario_c7(mp, flush),
        "C8" => suite_c::scenario_c8(mp),

        "D1" => suite_d::scenario_d1(mp, flush),
        "D2" => suite_d::scenario_d2(mp, flush),
        "D3" => suite_d::scenario_d3(mp, flush),

        "E1" => suite_e::scenario_e1(mp),
        "E2" => suite_e::scenario_e2(mp),
        "E3" => suite_e::scenario_e3(mp),
        "E4" => suite_e::scenario_e4(mp),
        "E5" => suite_e::scenario_e5(mp),

        "F1_trace_based" | "F1_always_off" | "F1_always_on" => suite_f::scenario_f1(tp, mp),
        "F2" => suite_f::scenario_f2(tp, mp),
        "F3" => suite_f::scenario_f3(tp, mp),
        "F4" => suite_f::scenario_f4(tp, mp, flush),

        "G1" => suite_g::scenario_g1(lp),
        "G2" => suite_g::scenario_g2(tp, lp),
        "G3" => suite_g::scenario_g3(tp, lp),
        "G4" => suite_g::scenario_g4(lp),

        "H1_disabled" | "H1_otap" => suite_h::scenario_h1(tp, mp, lp),
        "H2" => suite_h::scenario_h2(tp, mp, lp),

        other => bail!("unimplemented scenario ID '{other}'"),
    }
}
