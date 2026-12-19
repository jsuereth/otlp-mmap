#![deny(unsafe_code)]

//! Complete registry of all 38 logical SDK equivalence cases (45 runnable scenario IDs)
//! across Suites A–H.

use serde::{Deserialize, Serialize};
use std::fmt;

/// Test suite identifier (`A` through `H`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Suite {
    A,
    B,
    C,
    D,
    E,
    F,
    G,
    H,
}

impl Suite {
    /// Human-readable suite name.
    pub const fn name(self) -> &'static str {
        match self {
            Self::A => "Resource, Entities & Scope",
            Self::B => "Traces API & SDK Semantics",
            Self::C => "Metrics Instruments & Aggregations",
            Self::D => "Metric Temporalities & Multi-Cycle",
            Self::E => "Metric Views & Cardinality",
            Self::F => "Exemplars",
            Self::G => "Logs & LoggerConfigurator",
            Self::H => "Collector Extensions & Transport Parity",
        }
    }

    /// Parses a single-letter suite filter (`A`..`H`, case-insensitive).
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "A" => Some(Self::A),
            "B" => Some(Self::B),
            "C" => Some(Self::C),
            "D" => Some(Self::D),
            "E" => Some(Self::E),
            "F" => Some(Self::F),
            "G" => Some(Self::G),
            "H" => Some(Self::H),
            _ => None,
        }
    }
}

impl fmt::Display for Suite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ch = match self {
            Self::A => "A",
            Self::B => "B",
            Self::C => "C",
            Self::D => "D",
            Self::E => "E",
            Self::F => "F",
            Self::G => "G",
            Self::H => "H",
        };
        f.write_str(ch)
    }
}

/// Static definition for one runnable equivalence test scenario.
#[derive(Debug, Clone, Copy)]
pub struct ScenarioDef {
    /// Unique runnable scenario ID (e.g., `A1`, `A3_fill_missing`, `B5`, `H1_otap`, `H2`).
    pub id: &'static str,
    /// Suite (`A`–`H`).
    pub suite: Suite,
    /// Concise human-readable title.
    pub title: &'static str,
    /// Shared OTel 1.0 YAML config filename under `tests/equivalence/configs/`.
    pub config_file: &'static str,
    /// Additional environment variables injected for both runner and collector.
    pub extra_env: &'static [(&'static str, &'static str)],
    /// Whether metric export batches represent distinct ordered cycles (`C6`, `C7`, `D1`–`D3`, `F4`).
    pub multi_cycle: bool,
    /// Whether the collector runs in directory discovery mode (`OTLP_MMAP_DIR`) rather than single file (`H2`).
    pub use_dir_mode: bool,
    /// Whether Candidate B exports via OTAP/gRPC decoded back to OTLP (`H1_otap`).
    pub use_otap: bool,
    /// Whether to skip Baseline A (for collector-only extension scenarios verified via normative assertions).
    pub skip_reference_baseline: bool,
    /// Optional reason string when this scenario tracks an unfixed P1 spec discrepancy.
    pub pending_reason: Option<&'static str>,
}

const A5_EXTRA_ENV: &[(&str, &str)] = &[
    ("OTLP_EQ_ENV_SVC", "env-service"),
    ("OTLP_EQ_ENV_INT", "42"),
    ("OTLP_EQ_ENV_BOOL", "true"),
    ("OTLP_EQ_ENV_DOUBLE", "3.25"),
    ("OTLP_EQ_NO_DOUBLE_SUB", "${OTLP_EQ_ENV_SVC}"),
    ("_OTLP_EQ_LEADING_UNDERSCORE", "underscore-ok"),
];

const SCENARIOS: &[ScenarioDef] = &[
    // --- Suite A: Resource, Entities & Instrumentation Scope ---
    ScenarioDef {
        id: "A1",
        suite: Suite::A,
        title: "All Attribute Value Types",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "A2",
        suite: Suite::A,
        title: "Multi-Scope Identity",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "A3_fill_missing",
        suite: Suite::A,
        title: "Declarative Config Resource Enrichment (fill_missing)",
        config_file: "A3_fill_missing.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: true,
        pending_reason: Some(
            "PENDING(P1-R-01): resource.attributes_list percent-decoding not yet implemented in collector",
        ),
    },
    ScenarioDef {
        id: "A3_override",
        suite: Suite::A,
        title: "Declarative Config Resource Enrichment (override)",
        config_file: "A3_override.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: true,
        pending_reason: Some(
            "PENDING(P1-R-01): resource.attributes_list percent-decoding not yet implemented in collector",
        ),
    },
    ScenarioDef {
        id: "A3_sdk_only",
        suite: Suite::A,
        title: "Declarative Config Resource Enrichment (sdk_only)",
        config_file: "A3_sdk_only.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: true,
        pending_reason: None,
    },
    ScenarioDef {
        id: "A4",
        suite: Suite::A,
        title: "Resource Entities (entity_refs)",
        config_file: "A4_entities.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: true,
        pending_reason: None,
    },
    ScenarioDef {
        id: "A5",
        suite: Suite::A,
        title: "Config ${ENV:-default} & Type Coercion",
        config_file: "A5_env_sub.yaml",
        extra_env: A5_EXTRA_ENV,
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    // --- Suite B: Traces API & SDK Semantics ---
    ScenarioDef {
        id: "B1",
        suite: Suite::B,
        title: "Hierarchy, Kinds, TraceState & Remote Parent",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "B2",
        suite: Suite::B,
        title: "Span Lifecycle Mutations",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "B3",
        suite: Suite::B,
        title: "SetStatus Precedence & Description Rules",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "B4",
        suite: Suite::B,
        title: "Post-End() Immutability",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "B5",
        suite: Suite::B,
        title: "Span Limits & dropped_*_count",
        config_file: "B5_span_limits.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "B6_shared_sdk",
        suite: Suite::B,
        title: "Sampling Boundary (shared_sdk_config)",
        config_file: "B6_shared_sdk.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: true,
        pending_reason: None,
    },
    ScenarioDef {
        id: "B6_post_sample_off",
        suite: Suite::B,
        title: "Sampling Boundary (post_sampling: always_off)",
        config_file: "B6_post_sample_off.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: true,
        pending_reason: None,
    },
    ScenarioDef {
        id: "B6_post_sample_on",
        suite: Suite::B,
        title: "Sampling Boundary (post_sampling: always_on)",
        config_file: "B6_post_sample_on.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: true,
        pending_reason: None,
    },
    ScenarioDef {
        id: "B7",
        suite: Suite::B,
        title: "Batch Processor & Shutdown Drain",
        config_file: "B7_batch_drain.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    // --- Suite C: Metrics Instruments & Aggregations ---
    ScenarioDef {
        id: "C1",
        suite: Suite::C,
        title: "Sync Counter (Int64 & Float64)",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "C2",
        suite: Suite::C,
        title: "Sync UpDownCounter (Int64 & Float64)",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "C3",
        suite: Suite::C,
        title: "Sync Gauge (Int64 & Float64)",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "C4",
        suite: Suite::C,
        title: "Sync Histogram (ExplicitBucketHistogram)",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "C5",
        suite: Suite::C,
        title: "Base2ExponentialBucketHistogram",
        config_file: "C5_exp_histogram.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "C6",
        suite: Suite::C,
        title: "Async ObservableCounter & ObservableUpDownCounter",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: true,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "C7",
        suite: Suite::C,
        title: "Async ObservableGauge",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: true,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "C8",
        suite: Suite::C,
        title: "Metric Attributes Edge Cases",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    // --- Suite D: Metric Temporalities & Multi-Cycle Lifecycle ---
    ScenarioDef {
        id: "D1",
        suite: Suite::D,
        title: "Cumulative Multi-Cycle",
        config_file: "D1_cumulative.yaml",
        extra_env: &[],
        multi_cycle: true,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "D2",
        suite: Suite::D,
        title: "Delta Multi-Cycle + Idle Gap + UpDownCounter",
        config_file: "D2_delta.yaml",
        extra_env: &[],
        multi_cycle: true,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "D3",
        suite: Suite::D,
        title: "LowMemory Temporality",
        config_file: "D3_low_memory.yaml",
        extra_env: &[],
        multi_cycle: true,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    // --- Suite E: Metric Views & Cardinality Protection ---
    ScenarioDef {
        id: "E1",
        suite: Suite::E,
        title: "Selectors, Globs, Rename & Description",
        config_file: "E1_views_selectors.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "E2",
        suite: Suite::E,
        title: "drop View & Multi-View Fan-Out",
        config_file: "E2_views_drop_fanout.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "E3",
        suite: Suite::E,
        title: "attribute_keys Filtering & Series Merging",
        config_file: "E3_views_attr_keys.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "E4",
        suite: Suite::E,
        title: "View Aggregation Overrides",
        config_file: "E4_views_agg_override.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "E5",
        suite: Suite::E,
        title: "Cardinality Limits & Overflow Bucket",
        config_file: "E5_cardinality_limits.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    // --- Suite F: Exemplars ---
    ScenarioDef {
        id: "F1_trace_based",
        suite: Suite::F,
        title: "ExemplarFilter Mode (trace_based)",
        config_file: "F1_exemplar_trace_based.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "F1_always_off",
        suite: Suite::F,
        title: "ExemplarFilter Mode (always_off)",
        config_file: "F1_exemplar_always_off.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "F1_always_on",
        suite: Suite::F,
        title: "ExemplarFilter Mode (always_on)",
        config_file: "F1_exemplar_always_on.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: Some(
            "PENDING(P1-M-12): ExemplarFilter::AlwaysOn drops measurements without a SpanContext",
        ),
    },
    ScenarioDef {
        id: "F2",
        suite: Suite::F,
        title: "filtered_attributes Population",
        config_file: "F2_exemplar_filtered_attrs.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: Some("PENDING(PR-156): exemplar filtered_attributes lands in PR #156"),
    },
    ScenarioDef {
        id: "F3",
        suite: Suite::F,
        title: "Reservoir Sizing per Aggregation",
        config_file: "F3_exemplar_reservoirs.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: Some(
            "PENDING(PR-156): SimpleFixedSizeReservoir (2 Sum/Gauge, 8 ExpHist) lands in PR #156",
        ),
    },
    ScenarioDef {
        id: "F4",
        suite: Suite::F,
        title: "Unconditional Reset on Export",
        config_file: "F4_exemplar_reset.yaml",
        extra_env: &[],
        multi_cycle: true,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: Some(
            "PENDING(PR-156): unconditional cumulative exemplar reset lands in PR #156",
        ),
    },
    // --- Suite G: Logs API, SDK & LoggerConfigurator ---
    ScenarioDef {
        id: "G1",
        suite: Suite::G,
        title: "Full LogRecord Data Model & AnyValue Bodies",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "G2",
        suite: Suite::G,
        title: "Trace-Correlated Logs",
        config_file: "default_otlp.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "G3",
        suite: Suite::G,
        title: "LoggerConfigurator Filtering",
        config_file: "G3_logger_configurator.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "G4",
        suite: Suite::G,
        title: "Log Attribute Limits (Body Exempt)",
        config_file: "G4_log_limits.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    // --- Suite H: Collector Config Extensions & Transport Parity ---
    ScenarioDef {
        id: "H1_disabled",
        suite: Suite::H,
        title: "Disabled Pipeline (disabled: true)",
        config_file: "H1_disabled.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: false,
        skip_reference_baseline: true,
        pending_reason: None,
    },
    ScenarioDef {
        id: "H1_otap",
        suite: Suite::H,
        title: "OTAP/gRPC Transport Parity",
        config_file: "H1_otap.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: false,
        use_otap: true,
        skip_reference_baseline: false,
        pending_reason: None,
    },
    ScenarioDef {
        id: "H2",
        suite: Suite::H,
        title: "Named Policies & Multi-File Rules",
        config_file: "H2_policies_multifile.yaml",
        extra_env: &[],
        multi_cycle: false,
        use_dir_mode: true,
        use_otap: false,
        skip_reference_baseline: true,
        pending_reason: None,
    },
];

/// Returns all 45 runnable scenarios covering the 38 logical test cases (`A1`–`H2`).
pub fn all_scenarios() -> &'static [ScenarioDef] {
    SCENARIOS
}

/// Finds a scenario by ID (case-insensitive).
pub fn find_scenario(id: &str) -> Option<&'static ScenarioDef> {
    let needle = id.trim();
    SCENARIOS.iter().find(|s| s.id.eq_ignore_ascii_case(needle))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn scenario_registry_ids_are_unique_and_complete() {
        let all = all_scenarios();
        assert_eq!(all.len(), 45);
        let mut seen = HashSet::new();
        for sc in all {
            assert!(seen.insert(sc.id), "duplicate scenario id: {}", sc.id);
            assert!(
                sc.config_file.ends_with(".yaml"),
                "invalid config_file for {}: {}",
                sc.id,
                sc.config_file
            );
        }
        assert!(find_scenario("a3_fill_missing").is_some());
        assert!(find_scenario("H1_otap").is_some());
        assert!(find_scenario("H2").unwrap().use_dir_mode);
        assert!(find_scenario("H1_otap").unwrap().use_otap);
    }

    #[test]
    fn all_scenario_yaml_configs_exist_and_validate() {
        let configs_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../tests/equivalence/configs");
        let mut validated = HashSet::new();
        for sc in all_scenarios() {
            let path = configs_dir.join(sc.config_file);
            assert!(
                path.is_file(),
                "scenario {} references missing config {}",
                sc.id,
                path.display()
            );
            if validated.insert(sc.config_file) {
                otlp_mmap_collector::load_config_from_path(&path).unwrap_or_else(|e| {
                    panic!("config {} failed validation: {e:#}", path.display())
                });
            }
        }
    }
}
