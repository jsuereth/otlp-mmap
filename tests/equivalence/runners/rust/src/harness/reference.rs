use super::Options;
use super::resource::sdk_resource;
use crate::config::{
    self, CardinalityLimitCfg, Document, LoggerConfiguratorCfg, LoggerRuleCfg, SamplerUnionCfg,
    ViewAggregationCfg, ViewCfg,
};
use crate::scenarios::{Descriptor, run_scenario};
use anyhow::{Context, Result};
use opentelemetry::logs::Severity;
use opentelemetry::metrics::noop::NoopMeterProvider;
use opentelemetry::trace::noop::NoopTracerProvider;
use opentelemetry::{InstrumentationScope, Key, KeyValue};
use opentelemetry_otlp::{LogExporter, MetricExporter, SpanExporter, WithExportConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::logs::{
    BatchConfigBuilder as LogBatchConfigBuilder, BatchLogProcessor, LogProcessor, SdkLogRecord,
    SdkLoggerProvider,
};
use opentelemetry_sdk::metrics::{
    Aggregation, Instrument, InstrumentKind, PeriodicReader, SdkMeterProvider, Stream, Temporality,
};
use opentelemetry_sdk::trace::{
    BatchConfigBuilder as TraceBatchConfigBuilder, BatchSpanProcessor, Sampler, SdkTracerProvider,
    SpanLimits,
};
use std::collections::HashSet;
use std::time::Duration;

/// Executes a scenario against the official OpenTelemetry Rust SDK (`opentelemetry_sdk` +
/// `opentelemetry-otlp` gRPC) exporting to `opts.endpoint`.
pub fn run_reference(desc: Descriptor, opts: &Options) -> Result<()> {
    let endpoint = opts
        .endpoint
        .as_deref()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow::anyhow!("--endpoint is required in reference mode"))?;

    let doc: Option<Document> = match &opts.config_path {
        Some(path) => Some(config::load_file(path)?),
        None => None,
    };

    // H1_disabled: disabled: true exports zero telemetry.
    if doc.as_ref().and_then(|d| d.disabled) == Some(true) {
        let flush = || Ok(());
        let noop_lp = SdkLoggerProvider::builder().build();
        return run_scenario(
            desc,
            &NoopTracerProvider::new(),
            &NoopMeterProvider::new(),
            &noop_lp,
            &flush,
        );
    }

    let resource = build_reference_resource(desc.id, doc.as_ref());

    // --- TracerProvider ---
    let span_exporter = SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
        .context("failed to build OTLP gRPC SpanExporter")?;
    let tp = build_reference_tracer_provider(resource.clone(), doc.as_ref(), span_exporter);

    // --- MeterProvider ---
    let temporality = select_temporality(doc.as_ref());
    let metric_exporter = MetricExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .with_temporality(temporality)
        .build()
        .context("failed to build OTLP gRPC MetricExporter")?;
    let mp = build_reference_meter_provider(resource.clone(), doc.as_ref(), metric_exporter);

    // --- LoggerProvider ---
    let log_exporter = LogExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
        .context("failed to build OTLP gRPC LogExporter")?;
    let lp = build_reference_logger_provider(resource, doc.as_ref(), log_exporter);

    let flush_sleep = Duration::from_millis(50);
    let flush = || -> Result<()> {
        mp.force_flush()
            .map_err(|e| anyhow::anyhow!("meter force_flush failed: {e}"))?;
        std::thread::sleep(flush_sleep);
        Ok(())
    };

    let run_res = run_scenario(desc, &tp, &mp, &lp, &flush);

    let tp_shut = tp.shutdown();
    let mp_shut = mp.shutdown();
    let lp_shut = lp.shutdown();

    run_res?;
    tp_shut.map_err(|e| anyhow::anyhow!("tracer shutdown failed: {e}"))?;
    mp_shut.map_err(|e| anyhow::anyhow!("meter shutdown failed: {e}"))?;
    lp_shut.map_err(|e| anyhow::anyhow!("logger shutdown failed: {e}"))?;
    Ok(())
}

fn build_reference_resource(scenario_id: &str, doc: Option<&Document>) -> Resource {
    let (sdk_schema, sdk_attrs) = sdk_resource(scenario_id);
    let Some(res_cfg) = doc.and_then(|d| d.resource.as_ref()) else {
        return make_resource(sdk_schema, sdk_attrs);
    };

    let mode = doc
        .and_then(|d| d.distribution.as_ref())
        .and_then(|d| d.otlp_mmap.as_ref())
        .and_then(|m| m.resource_merge_mode.as_deref())
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_else(|| "fill_missing".to_owned());

    if mode == "sdk_only" {
        return make_resource(sdk_schema, sdk_attrs);
    }

    let cfg_attrs = res_cfg.parse_attributes();
    let mut merged: Vec<KeyValue> = Vec::with_capacity(sdk_attrs.len() + cfg_attrs.len());
    for kv in sdk_attrs {
        merged.push(kv);
    }
    for kv in cfg_attrs {
        let pos = merged.iter().position(|e| e.key == kv.key);
        match (pos, mode.as_str()) {
            (Some(idx), "override") => merged[idx] = kv,
            (Some(_), _) => {}
            (None, _) => merged.push(kv),
        }
    }

    let cfg_schema = res_cfg
        .schema_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let merged_schema = match (sdk_schema, cfg_schema) {
        (Some(a), Some(b)) if a == b => Some(a.to_owned()),
        (Some(_), Some(_)) => None,
        (Some(a), None) => Some(a.to_owned()),
        (None, Some(b)) => Some(b.to_owned()),
        (None, None) => None,
    };

    make_resource_owned(merged_schema, merged)
}

fn make_resource(schema_url: Option<&str>, attrs: Vec<KeyValue>) -> Resource {
    make_resource_owned(schema_url.map(str::to_owned), attrs)
}

fn make_resource_owned(schema_url: Option<String>, attrs: Vec<KeyValue>) -> Resource {
    let builder = Resource::builder_empty();
    match schema_url {
        Some(url) if !url.is_empty() => builder.with_schema_url(attrs, url).build(),
        _ => builder.with_attributes(attrs).build(),
    }
}

fn build_reference_tracer_provider(
    resource: Resource,
    doc: Option<&Document>,
    exporter: SpanExporter,
) -> SdkTracerProvider {
    let mut builder = SdkTracerProvider::builder().with_resource(resource);

    let mut limits = SpanLimits::default();
    let mut has_limits = false;
    if let Some(al) = doc.and_then(|d| d.attribute_limits.as_ref())
        && let Some(c) = al.attribute_count_limit
    {
        limits.max_attributes_per_span = c as u32;
        has_limits = true;
    }
    if let Some(tl) = doc
        .and_then(|d| d.tracer_provider.as_ref())
        .and_then(|t| t.limits.as_ref())
    {
        if let Some(c) = tl.attribute_count_limit {
            limits.max_attributes_per_span = c as u32;
            has_limits = true;
        }
        if let Some(c) = tl.event_count_limit {
            limits.max_events_per_span = c as u32;
            has_limits = true;
        }
        if let Some(c) = tl.link_count_limit {
            limits.max_links_per_span = c as u32;
            has_limits = true;
        }
        if let Some(c) = tl.event_attribute_count_limit {
            limits.max_attributes_per_event = c as u32;
            has_limits = true;
        }
        if let Some(c) = tl.link_attribute_count_limit {
            limits.max_attributes_per_link = c as u32;
            has_limits = true;
        }
    }
    if has_limits {
        builder = builder.with_span_limits(limits);
    }

    if let Some(sampler_cfg) = doc
        .and_then(|d| d.tracer_provider.as_ref())
        .and_then(|t| t.sampler.as_ref())
    {
        if let Some(sampler) = build_sampler(sampler_cfg) {
            builder = builder.with_sampler(sampler);
        }
    } else {
        builder = builder.with_sampler(Sampler::AlwaysOn);
    }

    let mut use_simple = false;
    let mut batch_cfg =
        TraceBatchConfigBuilder::default().with_scheduled_delay(Duration::from_millis(100));

    if let Some(proc_cfg) = doc
        .and_then(|d| d.tracer_provider.as_ref())
        .and_then(|t| t.processors.first())
    {
        if proc_cfg.simple.is_some() {
            use_simple = true;
        } else if let Some(b) = &proc_cfg.batch {
            if let Some(d) = b.schedule_delay
                && d > 0
            {
                batch_cfg = batch_cfg.with_scheduled_delay(Duration::from_millis(d));
            }
            if let Some(q) = b.max_queue_size
                && q > 0
            {
                batch_cfg = batch_cfg.with_max_queue_size(q);
            }
            if let Some(bs) = b.max_export_batch_size
                && bs > 0
            {
                batch_cfg = batch_cfg.with_max_export_batch_size(bs);
            }
        }
    }

    if use_simple {
        builder = builder.with_simple_exporter(exporter);
    } else {
        let processor = BatchSpanProcessor::builder(exporter)
            .with_batch_config(batch_cfg.build())
            .build();
        builder = builder.with_span_processor(processor);
    }

    builder.build()
}

fn build_sampler(cfg: &SamplerUnionCfg) -> Option<Sampler> {
    if cfg.always_on.is_some() {
        return Some(Sampler::AlwaysOn);
    }
    if cfg.always_off.is_some() {
        return Some(Sampler::AlwaysOff);
    }
    if let Some(r) = &cfg.trace_id_ratio_based {
        return Some(Sampler::TraceIdRatioBased(r.ratio.unwrap_or(1.0)));
    }
    if let Some(pb) = &cfg.parent_based {
        let root = pb
            .root
            .as_ref()
            .and_then(build_sampler)
            .unwrap_or(Sampler::AlwaysOn);
        return Some(Sampler::ParentBased(Box::new(root)));
    }
    None
}

fn select_temporality(doc: Option<&Document>) -> Temporality {
    let pref = doc
        .and_then(|d| d.meter_provider.as_ref())
        .and_then(|m| m.readers.first())
        .and_then(|r| r.periodic.as_ref())
        .and_then(|p| p.exporter.as_ref())
        .and_then(|e| {
            e.otlp_grpc
                .as_ref()
                .or(e.otap_grpc.as_ref())
                .and_then(|g| g.temporality_preference.as_deref())
        });
    match pref.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("delta") => Temporality::Delta,
        Some("low_memory") | Some("lowmemory") => Temporality::LowMemory,
        _ => Temporality::Cumulative,
    }
}

fn build_reference_meter_provider(
    resource: Resource,
    doc: Option<&Document>,
    exporter: MetricExporter,
) -> SdkMeterProvider {
    // Always use a long interval so single-cycle scenarios export deterministically once
    // on shutdown() and multi-cycle scenarios export strictly on flush().
    let reader = PeriodicReader::builder(exporter)
        .with_interval(Duration::from_secs(600))
        .build();

    let mut builder = SdkMeterProvider::builder()
        .with_resource(resource)
        .with_reader(reader);

    let card_limits = doc
        .and_then(|d| d.meter_provider.as_ref())
        .and_then(|m| m.readers.first())
        .and_then(|r| r.periodic.as_ref())
        .and_then(|p| p.cardinality_limits.clone());

    let configured_views: Vec<ViewCfg> = doc
        .and_then(|d| d.meter_provider.as_ref())
        .map(|m| m.views.clone())
        .unwrap_or_default();

    for vc in &configured_views {
        let vc_clone = vc.clone();
        let cl_clone = card_limits.clone();
        builder = builder.with_view(move |inst: &Instrument| {
            if !view_matches(&vc_clone, inst) {
                return None;
            }
            build_stream(&vc_clone, inst, cl_clone.as_ref())
        });
    }

    // Apply reader-level cardinality_limits to instruments not matched by any explicit view.
    if let Some(cl) = card_limits {
        let views_for_fallback = configured_views;
        builder = builder.with_view(move |inst: &Instrument| {
            if views_for_fallback.iter().any(|v| view_matches(v, inst)) {
                return None;
            }
            let limit = reader_cardinality_limit(&cl, inst.kind())?;
            Stream::builder().with_cardinality_limit(limit).build().ok()
        });
    }

    builder.build()
}

fn reader_cardinality_limit(cl: &CardinalityLimitCfg, kind: InstrumentKind) -> Option<usize> {
    let specific = match kind {
        InstrumentKind::Counter => cl.counter,
        InstrumentKind::UpDownCounter => cl.up_down_counter,
        InstrumentKind::Histogram => cl.histogram,
        InstrumentKind::Gauge => cl.gauge,
        InstrumentKind::ObservableCounter => cl.observable_counter,
        InstrumentKind::ObservableUpDownCounter => cl.observable_up_down_counter,
        InstrumentKind::ObservableGauge => cl.observable_gauge,
    };
    specific.or(cl.default)
}

fn view_matches(vc: &ViewCfg, inst: &Instrument) -> bool {
    let sel = &vc.selector;
    if let Some(pat) = sel.instrument_name.as_deref().filter(|s| !s.is_empty())
        && !config::match_glob(pat, inst.name(), true)
    {
        return false;
    }
    if let Some(t) = sel.instrument_type.as_deref().filter(|s| !s.is_empty())
        && !matches_instrument_type(t, inst.kind())
    {
        return false;
    }
    if let Some(u) = sel.unit.as_deref().filter(|s| !s.is_empty())
        && inst.unit() != u
    {
        return false;
    }
    if let Some(mn) = sel.meter_name.as_deref().filter(|s| !s.is_empty())
        && inst.scope().name() != mn
    {
        return false;
    }
    if let Some(mv) = sel.meter_version.as_deref().filter(|s| !s.is_empty())
        && inst.scope().version().unwrap_or("") != mv
    {
        return false;
    }
    if let Some(msu) = sel.meter_schema_url.as_deref().filter(|s| !s.is_empty())
        && inst.scope().schema_url().unwrap_or("") != msu
    {
        return false;
    }
    true
}

fn matches_instrument_type(want: &str, kind: InstrumentKind) -> bool {
    match want.trim().to_ascii_lowercase().as_str() {
        "counter" => kind == InstrumentKind::Counter,
        "up_down_counter" => kind == InstrumentKind::UpDownCounter,
        "histogram" => kind == InstrumentKind::Histogram,
        "gauge" => kind == InstrumentKind::Gauge,
        "observable_counter" => kind == InstrumentKind::ObservableCounter,
        "observable_up_down_counter" => kind == InstrumentKind::ObservableUpDownCounter,
        "observable_gauge" => kind == InstrumentKind::ObservableGauge,
        _ => false,
    }
}

fn build_stream(
    vc: &ViewCfg,
    inst: &Instrument,
    reader_cl: Option<&CardinalityLimitCfg>,
) -> Option<Stream> {
    let st = &vc.stream;
    let mut sb = Stream::builder();
    if let Some(name) = st.name.as_deref().filter(|s| !s.is_empty()) {
        sb = sb.with_name(name.to_owned());
    }
    if let Some(desc) = st.description.as_deref().filter(|s| !s.is_empty()) {
        sb = sb.with_description(desc.to_owned());
    }
    if let Some(keys) = &st.attribute_keys {
        // OTel SDK in Rust takes an allow-list of Key. Compute included \ excluded.
        let allowed: HashSet<Key> = keys
            .included
            .iter()
            .filter(|inc| {
                !keys
                    .excluded
                    .iter()
                    .any(|exc| config::match_glob(exc, inc, false))
            })
            .cloned()
            .map(Key::new)
            .collect();
        sb = sb.with_allowed_attribute_keys(allowed);
    }
    if let Some(agg) = &st.aggregation {
        sb = sb.with_aggregation(compile_aggregation(agg));
    }
    let card_limit = st
        .aggregation_cardinality_limit
        .or_else(|| reader_cl.and_then(|cl| reader_cardinality_limit(cl, inst.kind())));
    if let Some(limit) = card_limit {
        sb = sb.with_cardinality_limit(limit);
    }
    sb.build().ok()
}

fn compile_aggregation(a: &ViewAggregationCfg) -> Aggregation {
    if a.drop.is_some() {
        return Aggregation::Drop;
    }
    if a.sum.is_some() {
        return Aggregation::Sum;
    }
    if a.last_value.is_some() {
        return Aggregation::LastValue;
    }
    if let Some(eh) = &a.explicit_bucket_histogram {
        return Aggregation::ExplicitBucketHistogram {
            boundaries: eh.boundaries.clone().unwrap_or_else(|| {
                vec![
                    0.0, 5.0, 10.0, 25.0, 50.0, 75.0, 100.0, 250.0, 500.0, 750.0, 1000.0, 2500.0,
                    5000.0, 7500.0, 10000.0,
                ]
            }),
            record_min_max: eh.record_min_max.unwrap_or(true),
        };
    }
    if let Some(exp) = &a.base2_exponential_bucket_histogram {
        return Aggregation::Base2ExponentialHistogram {
            max_size: exp.max_size.unwrap_or(160),
            max_scale: exp.max_scale.unwrap_or(20),
            record_min_max: exp.record_min_max.unwrap_or(true),
        };
    }
    Aggregation::Default
}

fn build_reference_logger_provider(
    resource: Resource,
    doc: Option<&Document>,
    exporter: LogExporter,
) -> SdkLoggerProvider {
    let batch_cfg = LogBatchConfigBuilder::default()
        .with_scheduled_delay(Duration::from_millis(100))
        .build();
    let batch_proc = BatchLogProcessor::builder(exporter)
        .with_batch_config(batch_cfg)
        .build();

    let mut builder = SdkLoggerProvider::builder().with_resource(resource);

    let configurator = doc.and_then(|d| d.logger_provider.as_ref()).and_then(|lp| {
        lp.logger_configurator_dev
            .as_ref()
            .or(lp.logger_configurator.as_ref())
    });

    if let Some(cfg) = configurator {
        builder = builder.with_log_processor(LoggerConfiguratorProcessor::new(batch_proc, cfg));
    } else {
        builder = builder.with_log_processor(batch_proc);
    }

    builder.build()
}

#[derive(Debug, Clone)]
struct ResolvedLoggerRule {
    enabled: bool,
    min_severity: Option<Severity>,
    trace_based: bool,
}

impl ResolvedLoggerRule {
    fn from_cfg(cfg: Option<&LoggerRuleCfg>) -> Self {
        let Some(r) = cfg else {
            return Self {
                enabled: true,
                min_severity: None,
                trace_based: false,
            };
        };
        Self {
            enabled: r.enabled.unwrap_or(true),
            min_severity: r
                .minimum_severity
                .as_deref()
                .and_then(config::parse_severity),
            trace_based: r.trace_based.unwrap_or(false),
        }
    }
}

#[derive(Debug)]
struct LoggerConfiguratorProcessor<P: LogProcessor> {
    next: P,
    default_rule: ResolvedLoggerRule,
    rules: Vec<(String, ResolvedLoggerRule)>,
}

impl<P: LogProcessor> LoggerConfiguratorProcessor<P> {
    fn new(next: P, cfg: &LoggerConfiguratorCfg) -> Self {
        let default_rule = ResolvedLoggerRule::from_cfg(cfg.default_config.as_ref());
        let rules = cfg
            .loggers
            .iter()
            .map(|lr| {
                (
                    lr.name.clone(),
                    ResolvedLoggerRule::from_cfg(Some(&lr.config)),
                )
            })
            .collect();
        Self {
            next,
            default_rule,
            rules,
        }
    }

    fn rule_for(&self, scope_name: &str) -> &ResolvedLoggerRule {
        for (pat, rule) in &self.rules {
            if config::match_glob(pat, scope_name, false) {
                return rule;
            }
        }
        &self.default_rule
    }
}

impl<P: LogProcessor> LogProcessor for LoggerConfiguratorProcessor<P> {
    fn emit(&self, data: &mut SdkLogRecord, instrumentation: &InstrumentationScope) {
        let rule = self.rule_for(instrumentation.name());
        if !rule.enabled {
            return;
        }
        // Per OTel Logs spec: UNSPECIFIED (None / 0) bypasses minimum_severity filtering.
        if let (Some(min_sev), Some(sev)) = (rule.min_severity, data.severity_number())
            && sev < min_sev
        {
            return;
        }
        if rule.trace_based
            && let Some(tc) = data.trace_context()
        {
            let sampled = tc.trace_flags.is_some_and(|f| f.is_sampled());
            if !sampled {
                return;
            }
        }
        self.next.emit(data, instrumentation);
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.next.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.next.shutdown_with_timeout(timeout)
    }

    fn event_enabled(&self, level: Severity, target: &str, name: Option<&str>) -> bool {
        self.next.event_enabled(level, target, name)
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.next.set_resource(resource);
    }
}
