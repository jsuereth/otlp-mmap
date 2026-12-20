import { ROOT_CONTEXT, ValueType } from '@opentelemetry/api';
import { SeverityNumber } from '@opentelemetry/api-logs';
import { DEFAULT_SCHEMA_URL } from './constants.mjs';

function allTypeAttrs(prefix) {
  return {
    [`${prefix}.str`]: 'hello-world',
    [`${prefix}.bool`]: true,
    [`${prefix}.int64`]: -9876543210,
    [`${prefix}.float64`]: 123.456,
    [`${prefix}.str_arr`]: ['one', 'two', ''],
    [`${prefix}.bool_arr`]: [true, false, true],
    [`${prefix}.int64_arr`]: [-1, 0, 42],
    [`${prefix}.float64_arr`]: [-1.5, 0.0, 2.25],
    [`${prefix}.empty_str`]: '',
    [`${prefix}.utf8`]: '日本語🚀',
  };
}

// A1: All Attribute Value Types across Resource (via harness), Scope, Span, Metric, and Log.
async function scenarioA1(tp, mp, lp) {
  const scopeAttrs = allTypeAttrs('scope');

  const tracer = tp.getTracer('conformance.a1', '1.0.0');
  const span = tracer.startSpan(
    'a1.all_types.span',
    { attributes: allTypeAttrs('span') },
    ROOT_CONTEXT,
  );
  span.end();

  const meter = mp.getMeter('conformance.a1', '1.0.0');
  const ctr = meter.createCounter('a1.all_types.counter', { valueType: ValueType.INT });
  ctr.add(1, allTypeAttrs('metric'), ROOT_CONTEXT);

  const logger = lp.getLogger('conformance.a1', '1.0.0', { attributes: scopeAttrs });
  logger.emit({
    timestamp: [1_700_000_000, 0],
    severityNumber: SeverityNumber.INFO,
    severityText: 'INFO',
    body: 'a1 all types log',
    attributes: allTypeAttrs('log'),
    context: ROOT_CONTEXT,
  });
}

// A2: Multi-Scope Identity (different version, different schema_url, plus scope attributes).
async function scenarioA2(tp, mp, lp) {
  const scopes = [
    { name: 'conformance.multi', version: '1.0.0', schemaUrl: '', tag: 'v1' },
    { name: 'conformance.multi', version: '2.0.0', schemaUrl: '', tag: 'v2' },
    {
      name: 'conformance.multi',
      version: '2.0.0',
      schemaUrl: DEFAULT_SCHEMA_URL,
      tag: 'v2-schema',
    },
  ];

  for (const sc of scopes) {
    const scopeOpts = sc.schemaUrl ? { schemaUrl: sc.schemaUrl } : undefined;
    const tracer = tp.getTracer(sc.name, sc.version, scopeOpts);
    const span = tracer.startSpan(`a2.span.${sc.tag}`, {}, ROOT_CONTEXT);
    span.end();

    const meter = mp.getMeter(sc.name, sc.version, scopeOpts);
    const ctr = meter.createCounter('a2.counter', { valueType: ValueType.INT });
    ctr.add(1, { 'scope.tag': sc.tag }, ROOT_CONTEXT);

    const loggerOpts = {
      ...(sc.schemaUrl ? { schemaUrl: sc.schemaUrl } : {}),
      attributes: { 'scope.tag': sc.tag },
    };
    const logger = lp.getLogger(sc.name, sc.version, loggerOpts);
    logger.emit({
      timestamp: [1_700_000_000, 0],
      severityNumber: SeverityNumber.INFO,
      body: `a2 log ${sc.tag}`,
      context: ROOT_CONTEXT,
    });
  }
}

// A3: Declarative Config Resource Enrichment (fill_missing, override, sdk_only).
async function scenarioA3(tp, mp, lp) {
  const span = tp.getTracer('conformance.a3').startSpan('a3.resource.span', {}, ROOT_CONTEXT);
  span.end();

  const ctr = mp
    .getMeter('conformance.a3')
    .createCounter('a3.resource.counter', { valueType: ValueType.INT });
  ctr.add(1, undefined, ROOT_CONTEXT);

  lp.getLogger('conformance.a3').emit({
    timestamp: [1_700_000_000, 0],
    severityNumber: SeverityNumber.INFO,
    body: 'a3 resource log',
    context: ROOT_CONTEXT,
  });
}

// A4: Resource Entities (entity_refs).
async function scenarioA4(tp, mp, lp) {
  const span = tp.getTracer('conformance.a4').startSpan('a4.entity.span', {}, ROOT_CONTEXT);
  span.end();

  const ctr = mp
    .getMeter('conformance.a4')
    .createCounter('a4.entity.counter', { valueType: ValueType.INT });
  ctr.add(1, undefined, ROOT_CONTEXT);

  lp.getLogger('conformance.a4').emit({
    timestamp: [1_700_000_000, 0],
    severityNumber: SeverityNumber.INFO,
    body: 'a4 entity log',
    context: ROOT_CONTEXT,
  });
}

// A5: Config ${ENV:-default} & Type Coercion.
async function scenarioA5(tp, mp, lp) {
  const span = tp.getTracer('conformance.a5').startSpan('a5.env.span', {}, ROOT_CONTEXT);
  span.end();

  const ctr = mp
    .getMeter('conformance.a5')
    .createCounter('a5.env.counter', { valueType: ValueType.INT });
  ctr.add(1, undefined, ROOT_CONTEXT);

  lp.getLogger('conformance.a5').emit({
    timestamp: [1_700_000_000, 0],
    severityNumber: SeverityNumber.INFO,
    body: 'a5 env log',
    context: ROOT_CONTEXT,
  });
}

export const suiteAScenarios = [
  { id: 'A1', suite: 'A', title: 'All Attribute Value Types', run: scenarioA1 },
  { id: 'A2', suite: 'A', title: 'Multi-Scope Identity', run: scenarioA2 },
  {
    id: 'A3_fill_missing',
    suite: 'A',
    title: 'Declarative Config Resource Enrichment (fill_missing)',
    pendingReason:
      'PENDING(P1-R-01): resource.attributes_list percent-decoding not yet implemented in collector',
    run: scenarioA3,
  },
  {
    id: 'A3_override',
    suite: 'A',
    title: 'Declarative Config Resource Enrichment (override)',
    pendingReason:
      'PENDING(P1-R-01): resource.attributes_list percent-decoding not yet implemented in collector',
    run: scenarioA3,
  },
  {
    id: 'A3_sdk_only',
    suite: 'A',
    title: 'Declarative Config Resource Enrichment (sdk_only)',
    run: scenarioA3,
  },
  {
    id: 'A4',
    suite: 'A',
    title: 'Resource Entities (entity_refs)',
    run: scenarioA4,
  },
  {
    id: 'A5',
    suite: 'A',
    title: 'Config ${ENV:-default} & Type Coercion',
    run: scenarioA5,
  },
];
