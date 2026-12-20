import { setTimeout as delay } from 'node:timers/promises';
import { createNoopMeter, trace as otelTrace } from '@opentelemetry/api';
import { createNoopLogger, SeverityNumber } from '@opentelemetry/api-logs';
import { resourceFromAttributes } from '@opentelemetry/resources';
import {
  AlwaysOffSampler,
  AlwaysOnSampler,
  BatchSpanProcessor,
  NodeTracerProvider,
  ParentBasedSampler,
  SimpleSpanProcessor,
  TraceIdRatioBasedSampler,
} from '@opentelemetry/sdk-trace-node';
import {
  AggregationType,
  InstrumentType,
  MeterProvider,
  PeriodicExportingMetricReader,
} from '@opentelemetry/sdk-metrics';
import {
  BatchLogRecordProcessor,
  LoggerProvider,
  SimpleLogRecordProcessor,
} from '@opentelemetry/sdk-logs';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-grpc';
import { OTLPMetricExporter } from '@opentelemetry/exporter-metrics-otlp-grpc';
import { OTLPLogExporter } from '@opentelemetry/exporter-logs-otlp-grpc';
import {
  loadConfigFile,
  matchGlob,
  parseResourceAttributes,
  parseSeverity,
} from '../config/config.mjs';
import { DEFAULT_SCHEMA_URL, getSdkResource } from './resource.mjs';

// Matches @opentelemetry/exporter-metrics-otlp-http AggregationTemporalityPreference
const TEMPORALITY_PREFERENCE = {
  DELTA: 0,
  CUMULATIVE: 1,
  LOWMEMORY: 2,
};

function createNoopProviders() {
  const noopTracer = otelTrace.getTracer('noop');
  const noopMeter = createNoopMeter();
  const noopLogger = createNoopLogger();
  return {
    tracerProvider: { getTracer: () => noopTracer },
    meterProvider: { getMeter: () => noopMeter },
    loggerProvider: { getLogger: () => noopLogger },
  };
}

/**
 * Normalize an OTLP/gRPC endpoint URL (ensure http:// prefix if missing, trim trailing slash).
 */
export function normalizeEndpoint(endpoint) {
  const ep = String(endpoint ?? '').trim().replace(/\/+$/, '');
  if (!ep) return '';
  if (ep.startsWith('http://') || ep.startsWith('https://')) {
    return ep;
  }
  return `http://${ep}`;
}

/**
 * Build an OTel Resource by merging SDK base resource and YAML declarative config resource
 * according to resource_merge_mode (fill_missing, override, sdk_only) and schema_url rules.
 */
export function buildReferenceResource(scenarioId, doc) {
  const { schemaUrl: sdkSchema, attributes: sdkAttrs } = getSdkResource(scenarioId);
  if (!doc || !doc.resource) {
    return resourceFromAttributes(sdkAttrs, sdkSchema ? { schemaUrl: sdkSchema } : undefined);
  }

  let mode = 'fill_missing';
  const cfgMode = doc?.distribution?.otlp_mmap?.resource_merge_mode;
  if (typeof cfgMode === 'string' && cfgMode.trim() !== '') {
    mode = cfgMode.trim().toLowerCase();
  }

  if (mode === 'sdk_only') {
    return resourceFromAttributes(sdkAttrs, sdkSchema ? { schemaUrl: sdkSchema } : undefined);
  }

  const cfgAttrs = parseResourceAttributes(doc.resource);
  const merged = { ...sdkAttrs };
  for (const [k, v] of Object.entries(cfgAttrs)) {
    if (mode === 'override' || !(k in merged)) {
      merged[k] = v;
    }
  }

  // OTel Resource Merge schema_url rules:
  // - one empty -> non-empty
  // - equal -> shared
  // - both non-empty and unequal -> empty
  const cfgSchema = typeof doc.resource.schema_url === 'string' ? doc.resource.schema_url.trim() : '';
  let mergedSchema = sdkSchema;
  if (cfgSchema) {
    if (!mergedSchema) {
      mergedSchema = cfgSchema;
    } else if (mergedSchema !== cfgSchema) {
      mergedSchema = '';
    }
  }

  return resourceFromAttributes(merged, mergedSchema ? { schemaUrl: mergedSchema } : undefined);
}

function buildSampler(samplerCfg) {
  if (!samplerCfg || typeof samplerCfg !== 'object') {
    return undefined;
  }
  if ('always_on' in samplerCfg && samplerCfg.always_on !== null && samplerCfg.always_on !== undefined) {
    return new AlwaysOnSampler();
  }
  if ('always_off' in samplerCfg && samplerCfg.always_off !== null && samplerCfg.always_off !== undefined) {
    return new AlwaysOffSampler();
  }
  if (samplerCfg.trace_id_ratio_based) {
    const ratio =
      typeof samplerCfg.trace_id_ratio_based.ratio === 'number'
        ? samplerCfg.trace_id_ratio_based.ratio
        : 1.0;
    return new TraceIdRatioBasedSampler(ratio);
  }
  if (samplerCfg.parent_based) {
    const pb = samplerCfg.parent_based;
    return new ParentBasedSampler({
      root: buildSampler(pb.root) ?? new AlwaysOnSampler(),
      remoteParentSampled: buildSampler(pb.remote_parent_sampled),
      remoteParentNotSampled: buildSampler(pb.remote_parent_not_sampled),
      localParentSampled: buildSampler(pb.local_parent_sampled),
      localParentNotSampled: buildSampler(pb.local_parent_not_sampled),
    });
  }
  return undefined;
}

export function buildReferenceTracerProvider(resource, doc, spanExporter) {
  const generalLimits = {};
  const spanLimits = {};

  if (doc?.attribute_limits) {
    const al = doc.attribute_limits;
    if (typeof al.attribute_value_length_limit === 'number') {
      generalLimits.attributeValueLengthLimit = al.attribute_value_length_limit;
      spanLimits.attributeValueLengthLimit = al.attribute_value_length_limit;
    }
    if (typeof al.attribute_count_limit === 'number') {
      generalLimits.attributeCountLimit = al.attribute_count_limit;
      spanLimits.attributeCountLimit = al.attribute_count_limit;
    }
  }

  const tl = doc?.tracer_provider?.limits;
  if (tl) {
    if (typeof tl.attribute_value_length_limit === 'number') {
      spanLimits.attributeValueLengthLimit = tl.attribute_value_length_limit;
    }
    if (typeof tl.attribute_count_limit === 'number') {
      spanLimits.attributeCountLimit = tl.attribute_count_limit;
    }
    if (typeof tl.event_count_limit === 'number') {
      spanLimits.eventCountLimit = tl.event_count_limit;
    }
    if (typeof tl.link_count_limit === 'number') {
      spanLimits.linkCountLimit = tl.link_count_limit;
    }
    if (typeof tl.event_attribute_count_limit === 'number') {
      spanLimits.attributePerEventCountLimit = tl.event_attribute_count_limit;
    }
    if (typeof tl.link_attribute_count_limit === 'number') {
      spanLimits.attributePerLinkCountLimit = tl.link_attribute_count_limit;
    }
  }

  const sampler = buildSampler(doc?.tracer_provider?.sampler) ?? new AlwaysOnSampler();

  let useSimple = false;
  const bspConfig = {
    scheduledDelayMillis: 100,
  };
  const procs = doc?.tracer_provider?.processors;
  if (Array.isArray(procs) && procs.length > 0) {
    const p = procs[0];
    if (p && 'simple' in p && p.simple !== null && p.simple !== undefined) {
      useSimple = true;
    } else if (p && p.batch) {
      if (typeof p.batch.schedule_delay === 'number' && p.batch.schedule_delay > 0) {
        bspConfig.scheduledDelayMillis = p.batch.schedule_delay;
      }
      if (typeof p.batch.export_timeout === 'number' && p.batch.export_timeout > 0) {
        bspConfig.exportTimeoutMillis = p.batch.export_timeout;
      }
      if (typeof p.batch.max_queue_size === 'number' && p.batch.max_queue_size > 0) {
        bspConfig.maxQueueSize = p.batch.max_queue_size;
      }
      if (typeof p.batch.max_export_batch_size === 'number' && p.batch.max_export_batch_size > 0) {
        bspConfig.maxExportBatchSize = p.batch.max_export_batch_size;
      }
    }
  }

  const processor = useSimple
    ? new SimpleSpanProcessor(spanExporter)
    : new BatchSpanProcessor(spanExporter, bspConfig);

  return new NodeTracerProvider({
    resource,
    sampler,
    generalLimits: Object.keys(generalLimits).length > 0 ? generalLimits : undefined,
    spanLimits: Object.keys(spanLimits).length > 0 ? spanLimits : undefined,
    spanProcessors: [processor],
  });
}

export function selectTemporalityPreference(doc) {
  const readers = doc?.meter_provider?.readers;
  if (!Array.isArray(readers)) {
    return TEMPORALITY_PREFERENCE.CUMULATIVE;
  }
  for (const r of readers) {
    const exp = r?.periodic?.exporter;
    const pref = exp?.otlp_grpc?.temporality_preference ?? exp?.otap_grpc?.temporality_preference;
    if (typeof pref === 'string') {
      switch (pref.trim().toLowerCase()) {
        case 'delta':
          return TEMPORALITY_PREFERENCE.DELTA;
        case 'low_memory':
        case 'lowmemory':
          return TEMPORALITY_PREFERENCE.LOWMEMORY;
        case 'cumulative':
          return TEMPORALITY_PREFERENCE.CUMULATIVE;
      }
    }
  }
  return TEMPORALITY_PREFERENCE.CUMULATIVE;
}

function mapInstrumentType(raw) {
  if (typeof raw !== 'string') return undefined;
  switch (raw.trim().toLowerCase()) {
    case 'counter':
      return InstrumentType.COUNTER;
    case 'up_down_counter':
      return InstrumentType.UP_DOWN_COUNTER;
    case 'histogram':
      return InstrumentType.HISTOGRAM;
    case 'gauge':
      return InstrumentType.GAUGE;
    case 'observable_counter':
      return InstrumentType.OBSERVABLE_COUNTER;
    case 'observable_up_down_counter':
      return InstrumentType.OBSERVABLE_UP_DOWN_COUNTER;
    case 'observable_gauge':
      return InstrumentType.OBSERVABLE_GAUGE;
    default:
      return undefined;
  }
}

function compileAggregation(aggCfg) {
  if (!aggCfg || typeof aggCfg !== 'object') {
    return undefined;
  }
  if ('drop' in aggCfg && aggCfg.drop !== null && aggCfg.drop !== undefined) {
    return { type: AggregationType.DROP };
  }
  if ('sum' in aggCfg && aggCfg.sum !== null && aggCfg.sum !== undefined) {
    return { type: AggregationType.SUM };
  }
  if ('last_value' in aggCfg && aggCfg.last_value !== null && aggCfg.last_value !== undefined) {
    return { type: AggregationType.LAST_VALUE };
  }
  if (aggCfg.explicit_bucket_histogram) {
    const eh = aggCfg.explicit_bucket_histogram;
    const opts = {};
    if (Array.isArray(eh.boundaries)) {
      opts.boundaries = eh.boundaries.map(Number);
    }
    if (typeof eh.record_min_max === 'boolean') {
      opts.recordMinMax = eh.record_min_max;
    }
    return {
      type: AggregationType.EXPLICIT_BUCKET_HISTOGRAM,
      options: opts,
    };
  }
  if (aggCfg.base2_exponential_bucket_histogram) {
    const exp = aggCfg.base2_exponential_bucket_histogram;
    const opts = {
      maxSize: typeof exp.max_size === 'number' ? exp.max_size : 160,
      recordMinMax: typeof exp.record_min_max === 'boolean' ? exp.record_min_max : true,
    };
    return {
      type: AggregationType.EXPONENTIAL_HISTOGRAM,
      options: opts,
    };
  }
  return { type: AggregationType.DEFAULT };
}

function createAttributeKeysProcessor(attrKeysCfg) {
  const included = Array.isArray(attrKeysCfg.included) ? attrKeysCfg.included : [];
  const excluded = Array.isArray(attrKeysCfg.excluded) ? attrKeysCfg.excluded : [];

  return {
    process(incoming) {
      const filtered = {};
      for (const [k, v] of Object.entries(incoming)) {
        if (included.length > 0 && !included.some((pat) => matchGlob(pat, k, false))) {
          continue;
        }
        if (excluded.some((pat) => matchGlob(pat, k, false))) {
          continue;
        }
        filtered[k] = v;
      }
      return filtered;
    },
  };
}

export function compileViews(viewsCfg) {
  if (!Array.isArray(viewsCfg) || viewsCfg.length === 0) {
    return { viewOptions: [], overrides: [] };
  }
  const viewOptions = [];
  const overrides = [];

  for (const vc of viewsCfg) {
    const sel = vc.selector ?? {};
    const st = vc.stream ?? {};
    const viewOpts = {};
    const override = {};

    if (typeof sel.instrument_name === 'string' && sel.instrument_name !== '') {
      viewOpts.instrumentName = sel.instrument_name;
      // OTel 1.0 declarative config requires ASCII case-insensitive * and ? glob matching.
      override.instrumentNameGlob = sel.instrument_name;
    }
    const instType = mapInstrumentType(sel.instrument_type);
    if (instType !== undefined) {
      viewOpts.instrumentType = instType;
    }
    if (typeof sel.unit === 'string' && sel.unit !== '') {
      viewOpts.instrumentUnit = sel.unit;
    }
    if (typeof sel.meter_name === 'string' && sel.meter_name !== '') {
      viewOpts.meterName = sel.meter_name;
    }
    if (typeof sel.meter_version === 'string' && sel.meter_version !== '') {
      viewOpts.meterVersion = sel.meter_version;
    }
    if (typeof sel.meter_schema_url === 'string' && sel.meter_schema_url !== '') {
      viewOpts.meterSchemaUrl = sel.meter_schema_url;
    }

    if (typeof st.name === 'string' && st.name !== '') {
      // @opentelemetry/sdk-metrics View constructor rejects `name` when instrumentName is omitted
      // or contains '*'. Defer `name` assignment for those OTel 1.0 declarative-config selectors.
      const hasWildcardOrMissingName =
        !viewOpts.instrumentName || viewOpts.instrumentName.includes('*');
      if (hasWildcardOrMissingName) {
        override.deferredName = st.name;
      } else {
        viewOpts.name = st.name;
      }
    }
    if (typeof st.description === 'string' && st.description !== '') {
      viewOpts.description = st.description;
    }
    if (typeof st.aggregation_cardinality_limit === 'number') {
      viewOpts.aggregationCardinalityLimit = st.aggregation_cardinality_limit;
    }
    if (st.attribute_keys) {
      viewOpts.attributesProcessors = [createAttributeKeysProcessor(st.attribute_keys)];
    }
    if (st.aggregation) {
      viewOpts.aggregation = compileAggregation(st.aggregation);
    }

    viewOptions.push(viewOpts);
    overrides.push(override);
  }

  return { viewOptions, overrides };
}

function mapCardinalityLimits(cl) {
  if (!cl || typeof cl !== 'object') return undefined;
  const out = {};
  if (typeof cl.default === 'number') out.default = cl.default;
  if (typeof cl.counter === 'number') out.counter = cl.counter;
  if (typeof cl.up_down_counter === 'number') out.upDownCounter = cl.up_down_counter;
  if (typeof cl.histogram === 'number') out.histogram = cl.histogram;
  if (typeof cl.gauge === 'number') out.gauge = cl.gauge;
  if (typeof cl.observable_counter === 'number') out.observableCounter = cl.observable_counter;
  if (typeof cl.observable_up_down_counter === 'number') {
    out.observableUpDownCounter = cl.observable_up_down_counter;
  }
  if (typeof cl.observable_gauge === 'number') out.observableGauge = cl.observable_gauge;
  return Object.keys(out).length > 0 ? out : undefined;
}

export function buildReferenceMeterProvider(resource, doc, metricExporter, multiCycle) {
  // In multi-cycle tests disable background timer drift by using a long interval so
  // exports happen strictly on deterministic flushFn / shutdown calls.
  let exportIntervalMillis = 600_000;
  let exportTimeoutMillis;
  let cardinalityLimits;

  const readers = doc?.meter_provider?.readers;
  if (Array.isArray(readers) && readers.length > 0 && readers[0]?.periodic) {
    const r = readers[0].periodic;
    if (!multiCycle && typeof r.interval === 'number' && r.interval > 0) {
      exportIntervalMillis = r.interval;
    }
    if (typeof r.timeout === 'number' && r.timeout > 0) {
      exportTimeoutMillis = r.timeout;
    }
    // @opentelemetry/sdk-metrics throws if exportIntervalMillis < exportTimeoutMillis.
    if (exportTimeoutMillis !== undefined && exportIntervalMillis < exportTimeoutMillis) {
      exportIntervalMillis = exportTimeoutMillis;
    }
    cardinalityLimits = mapCardinalityLimits(r.cardinality_limits);
  }

  const reader = new PeriodicExportingMetricReader({
    exporter: metricExporter,
    exportIntervalMillis,
    exportTimeoutMillis,
    cardinalityLimits,
  });

  const { viewOptions, overrides } = compileViews(doc?.meter_provider?.views);

  const mp = new MeterProvider({
    resource,
    readers: [reader],
    views: viewOptions.length > 0 ? viewOptions : undefined,
  });

  // Apply OTel 1.0 declarative-config glob (case-insensitive * and ?) and deferred renames
  // onto the registered View instances so Baseline A matches OTel 1.0 view semantics.
  const registered = mp?._sharedState?.viewRegistry?._registeredViews;
  if (Array.isArray(registered)) {
    for (let i = 0; i < overrides.length && i < registered.length; i += 1) {
      const ov = overrides[i];
      const view = registered[i];
      if (ov.deferredName) {
        view.name = ov.deferredName;
      }
      if (ov.instrumentNameGlob && view?.instrumentSelector) {
        const pattern = ov.instrumentNameGlob;
        view.instrumentSelector._nameFilter = {
          match: (str) => matchGlob(pattern, str, true),
        };
      }
    }
  }

  return mp;
}

function resolveLoggerRule(cfg) {
  const enabled = typeof cfg?.enabled === 'boolean' ? cfg.enabled : true;
  const minSeverity = parseSeverity(cfg?.minimum_severity) ?? SeverityNumber.UNSPECIFIED;
  const traceBased = typeof cfg?.trace_based === 'boolean' ? cfg.trace_based : false;
  return {
    disabled: !enabled,
    minimumSeverity: minSeverity,
    traceBased,
  };
}

export function buildLoggerConfigurator(cfg) {
  if (!cfg || typeof cfg !== 'object') {
    return undefined;
  }
  const defaultRule = resolveLoggerRule(cfg.default_config);
  const rules = Array.isArray(cfg.loggers)
    ? cfg.loggers.map((lr) => ({
        pattern: String(lr?.name ?? ''),
        rule: resolveLoggerRule(lr?.config),
      }))
    : [];

  return (loggerScope) => {
    const scopeName = loggerScope?.name ?? '';
    for (const r of rules) {
      if (matchGlob(r.pattern, scopeName, false)) {
        return { ...r.rule };
      }
    }
    return { ...defaultRule };
  };
}

export function buildReferenceLoggerProvider(resource, doc, logExporter) {
  const logRecordLimits = {};
  if (doc?.attribute_limits) {
    if (typeof doc.attribute_limits.attribute_count_limit === 'number') {
      logRecordLimits.attributeCountLimit = doc.attribute_limits.attribute_count_limit;
    }
    if (typeof doc.attribute_limits.attribute_value_length_limit === 'number') {
      logRecordLimits.attributeValueLengthLimit = doc.attribute_limits.attribute_value_length_limit;
    }
  }
  if (doc?.logger_provider?.limits) {
    const ll = doc.logger_provider.limits;
    if (typeof ll.attribute_count_limit === 'number') {
      logRecordLimits.attributeCountLimit = ll.attribute_count_limit;
    }
    if (typeof ll.attribute_value_length_limit === 'number') {
      logRecordLimits.attributeValueLengthLimit = ll.attribute_value_length_limit;
    }
  }

  let useSimple = false;
  const blrpOpts = {
    exporter: logExporter,
    scheduledDelayMillis: 100,
  };
  const procs = doc?.logger_provider?.processors;
  if (Array.isArray(procs) && procs.length > 0) {
    const p = procs[0];
    if (p && 'simple' in p && p.simple !== null && p.simple !== undefined) {
      useSimple = true;
    } else if (p && p.batch) {
      if (typeof p.batch.schedule_delay === 'number' && p.batch.schedule_delay > 0) {
        blrpOpts.scheduledDelayMillis = p.batch.schedule_delay;
      }
      if (typeof p.batch.export_timeout === 'number' && p.batch.export_timeout > 0) {
        blrpOpts.exportTimeoutMillis = p.batch.export_timeout;
      }
      if (typeof p.batch.max_queue_size === 'number' && p.batch.max_queue_size > 0) {
        blrpOpts.maxQueueSize = p.batch.max_queue_size;
      }
      if (typeof p.batch.max_export_batch_size === 'number' && p.batch.max_export_batch_size > 0) {
        blrpOpts.maxExportBatchSize = p.batch.max_export_batch_size;
      }
    }
  }

  const processor = useSimple
    ? new SimpleLogRecordProcessor({ exporter: logExporter })
    : new BatchLogRecordProcessor(blrpOpts);

  const configuratorCfg =
    doc?.logger_provider?.['logger_configurator/development'] ??
    doc?.logger_provider?.logger_configurator;
  const loggerConfigurator = buildLoggerConfigurator(configuratorCfg);

  return new LoggerProvider({
    resource,
    logRecordLimits: Object.keys(logRecordLimits).length > 0 ? logRecordLimits : undefined,
    processors: [processor],
    loggerConfigurator,
  });
}

function defaultConfigForScenario(id) {
  switch (id) {
    case 'B5':
      return {
        attribute_limits: { attribute_value_length_limit: 8 },
        tracer_provider: {
          limits: {
            attribute_count_limit: 3,
            event_count_limit: 2,
            link_count_limit: 2,
            event_attribute_count_limit: 2,
            link_attribute_count_limit: 2,
          },
        },
      };
    case 'B6_post_sample_off':
      return { tracer_provider: { sampler: { always_off: {} } } };
    case 'B7':
      return {
        tracer_provider: {
          processors: [{ batch: { schedule_delay: 5000, max_export_batch_size: 16 } }],
        },
      };
    case 'C5':
      return {
        meter_provider: {
          views: [
            {
              selector: { instrument_name: 'exp.latency*' },
              stream: {
                aggregation: {
                  base2_exponential_bucket_histogram: {
                    max_size: 20,
                    max_scale: 20,
                    record_min_max: true,
                  },
                },
              },
            },
          ],
        },
      };
    case 'D2':
      return {
        meter_provider: {
          readers: [{ periodic: { exporter: { otlp_grpc: { temporality_preference: 'delta' } } } }],
          views: [
            {
              selector: { instrument_name: 'd2.exp_hist' },
              stream: {
                aggregation: {
                  base2_exponential_bucket_histogram: {
                    max_size: 20,
                    max_scale: 20,
                    record_min_max: true,
                  },
                },
              },
            },
          ],
        },
      };
    case 'D3':
      return {
        meter_provider: {
          readers: [
            { periodic: { exporter: { otlp_grpc: { temporality_preference: 'low_memory' } } } },
          ],
        },
      };
    case 'E1':
      return {
        meter_provider: {
          views: [
            {
              selector: { instrument_name: 'http.server.*' },
              stream: { name: 'http.server.renamed', description: 'Renamed via wildcard view' },
            },
            {
              selector: { instrument_name: 'db.?.time', unit: 'ms' },
              stream: { name: 'db.query.time_ms', description: 'Matched single-char glob and unit' },
            },
            {
              selector: {
                instrument_type: 'counter',
                meter_name: 'e1.special.meter',
                meter_version: '2.0.0',
                meter_schema_url: DEFAULT_SCHEMA_URL,
              },
              stream: { name: 'e1.meter.matched', description: 'Matched by full meter identity' },
            },
          ],
        },
      };
    case 'E2':
      return {
        meter_provider: {
          views: [
            {
              selector: { instrument_name: 'internal.debug.*' },
              stream: { aggregation: { drop: {} } },
            },
            {
              selector: { instrument_name: 'rpc.duration' },
              stream: {
                name: 'rpc.duration.explicit',
                aggregation: {
                  explicit_bucket_histogram: { boundaries: [10, 50, 100], record_min_max: true },
                },
              },
            },
            {
              selector: { instrument_name: 'rpc.duration' },
              stream: {
                name: 'rpc.duration.exp',
                aggregation: {
                  base2_exponential_bucket_histogram: {
                    max_size: 20,
                    max_scale: 20,
                    record_min_max: true,
                  },
                },
              },
            },
          ],
        },
      };
    case 'E3':
      return {
        meter_provider: {
          views: [
            {
              selector: { instrument_name: 'http.requests' },
              stream: {
                attribute_keys: {
                  included: ['http.method', 'http.status_code', 'tenant'],
                  excluded: ['tenant'],
                },
              },
            },
          ],
        },
      };
    case 'E4':
      return {
        meter_provider: {
          views: [
            {
              selector: { instrument_name: 'e4.hist.custom' },
              stream: {
                aggregation: {
                  explicit_bucket_histogram: {
                    boundaries: [1.0, 10.0, 100.0],
                    record_min_max: false,
                  },
                },
              },
            },
            {
              selector: { instrument_name: 'e4.hist.as_sum' },
              stream: { aggregation: { sum: {} } },
            },
            {
              selector: { instrument_name: 'e4.hist.empty_bounds' },
              stream: {
                aggregation: {
                  explicit_bucket_histogram: { boundaries: [], record_min_max: true },
                },
              },
            },
          ],
        },
      };
    case 'E5':
      return {
        meter_provider: {
          readers: [{ periodic: { cardinality_limits: { default: 5 } } }],
          views: [
            {
              selector: { instrument_name: 'e5.view_limited' },
              stream: { aggregation_cardinality_limit: 3 },
            },
          ],
        },
      };
    case 'G3':
      return {
        logger_provider: {
          logger_configurator: {
            default_config: { minimum_severity: 'info' },
            loggers: [
              { name: 'noisy.*', config: { enabled: false } },
              { name: 'audit.*', config: { minimum_severity: 'debug' } },
              { name: 'sampled.*', config: { trace_based: true } },
            ],
          },
        },
      };
    case 'G4':
      return {
        logger_provider: {
          limits: { attribute_count_limit: 2, attribute_value_length_limit: 8 },
        },
      };
    case 'H1_disabled':
      return { disabled: true };
    default:
      return null;
  }
}

/**
 * Execute a scenario against the official OpenTelemetry JS SDK exporting over OTLP/gRPC
 * to opts.endpoint.
 *
 * @param {import('../scenarios/registry.mjs').ScenarioDescriptor} desc
 * @param {{
 *   endpoint?: string,
 *   configPath?: string,
 *   flushSleepMs?: number,
 * }} opts
 */
export async function runReference(desc, opts) {
  if (!opts.endpoint) {
    throw new Error('--endpoint is required in reference mode');
  }

  const doc = opts.configPath ? loadConfigFile(opts.configPath) : defaultConfigForScenario(desc.id);

  // H1_disabled: disabled: true exports zero telemetry.
  if (doc?.disabled === true) {
    const noop = createNoopProviders();
    await desc.run(noop.tracerProvider, noop.meterProvider, noop.loggerProvider, async () => {});
    return;
  }

  const resource = buildReferenceResource(desc.id, doc);
  const url = normalizeEndpoint(opts.endpoint);

  const spanExporter = new OTLPTraceExporter({ url });
  const tracerProvider = buildReferenceTracerProvider(resource, doc, spanExporter);

  const temporalityPreference = selectTemporalityPreference(doc);
  const metricExporter = new OTLPMetricExporter({ url, temporalityPreference });
  const meterProvider = buildReferenceMeterProvider(resource, doc, metricExporter, desc.multiCycle);

  const logExporter = new OTLPLogExporter({ url });
  const loggerProvider = buildReferenceLoggerProvider(resource, doc, logExporter);

  const flushSleepMs = opts.flushSleepMs ?? 50;
  const flushFn = async () => {
    await meterProvider.forceFlush();
    if (flushSleepMs > 0) {
      await delay(flushSleepMs);
    }
  };

  let runErr = null;
  try {
    await desc.run(tracerProvider, meterProvider, loggerProvider, flushFn);
  } catch (err) {
    runErr = err;
  }

  const shutdownResults = await Promise.allSettled([
    tracerProvider.shutdown(),
    meterProvider.shutdown(),
    loggerProvider.shutdown(),
  ]);
  const shutErrors = shutdownResults
    .filter((r) => r.status === 'rejected')
    .map((r) => r.reason);

  if (runErr) throw runErr;
  if (shutErrors.length > 0) {
    throw shutErrors[0];
  }
}
