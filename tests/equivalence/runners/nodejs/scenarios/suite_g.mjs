import { ROOT_CONTEXT, trace as otelTrace, TraceFlags } from '@opentelemetry/api';
import { SeverityNumber } from '@opentelemetry/api-logs';
import { DEFAULT_SCHEMA_URL } from './constants.mjs';

// G1: Full LogRecord Data Model & every AnyValue body kind.
async function scenarioG1(_tp, _mp, lp) {
  const logger = lp.getLogger('conformance.g1', '1.0.0', {
    schemaUrl: DEFAULT_SCHEMA_URL,
  });

  const entries = [
    {
      sev: SeverityNumber.UNSPECIFIED,
      sevText: undefined,
      eventName: 'g1.unspec',
      body: 'unspecified severity',
      hasBody: true,
    },
    {
      sev: SeverityNumber.TRACE,
      sevText: 'TRACE',
      eventName: 'g1.str',
      body: 'hello log body',
      hasBody: true,
    },
    {
      sev: SeverityNumber.DEBUG,
      sevText: 'DEBUG',
      eventName: 'g1.int',
      body: 123456789,
      hasBody: true,
    },
    {
      sev: SeverityNumber.INFO,
      sevText: 'INFO',
      eventName: 'g1.float',
      body: 3.14159,
      hasBody: true,
    },
    {
      sev: SeverityNumber.WARN,
      sevText: 'WARN',
      eventName: 'g1.bool',
      body: true,
      hasBody: true,
    },
    {
      sev: SeverityNumber.ERROR,
      sevText: 'ERROR',
      eventName: 'g1.bytes',
      body: new Uint8Array([0xde, 0xad, 0xbe, 0xef]),
      hasBody: true,
    },
    {
      sev: SeverityNumber.FATAL,
      sevText: 'FATAL',
      eventName: 'g1.slice',
      body: ['elem1', 42, [false]],
      hasBody: true,
    },
    {
      sev: SeverityNumber.INFO,
      sevText: 'INFO',
      eventName: 'g1.map',
      body: {
        msg: 'nested map',
        tags: ['vip', 7],
        inner: { ok: true },
      },
      hasBody: true,
    },
    {
      sev: SeverityNumber.INFO,
      sevText: 'INFO',
      eventName: 'g1.empty',
      body: undefined,
      hasBody: false,
    },
  ];

  for (let i = 0; i < entries.length; i += 1) {
    const e = entries[i];
    const rec = {
      timestamp: [1_700_000_000, i * 1_000_000],
      observedTimestamp: [1_700_000_000, i * 1_000_000 + 500_000],
      severityNumber: e.sev,
      eventName: e.eventName,
      attributes: { 'entry.idx': i },
      context: ROOT_CONTEXT,
    };
    if (e.sevText !== undefined) {
      rec.severityText = e.sevText;
    }
    if (e.hasBody) {
      rec.body = e.body;
    }
    logger.emit(rec);
  }
}

// G2: Trace-Correlated Logs (active sampled span, active unsampled span, background context).
async function scenarioG2(tp, _mp, lp) {
  const tracer = tp.getTracer('conformance.g2');
  const logger = lp.getLogger('conformance.g2');

  // 1. Inside active sampled span
  const span = tracer.startSpan('g2.sampled.span', {}, ROOT_CONTEXT);
  const sampledCtx = otelTrace.setSpan(ROOT_CONTEXT, span);
  logger.emit({
    timestamp: [1_700_000_000, 1_000_000],
    severityNumber: SeverityNumber.INFO,
    eventName: 'g2.sampled',
    body: 'inside sampled span',
    context: sampledCtx,
  });
  span.end();

  // 2. Inside active unsampled valid SpanContext
  const unsampledSC = {
    traceId: '620102030405060708090a0b0c0d0e0f',
    spanId: '6201020304050607',
    traceFlags: TraceFlags.NONE,
  };
  logger.emit({
    timestamp: [1_700_000_000, 2_000_000],
    severityNumber: SeverityNumber.WARN,
    eventName: 'g2.unsampled',
    body: 'inside unsampled span',
    context: otelTrace.setSpanContext(ROOT_CONTEXT, unsampledSC),
  });

  // 3. Outside any span (ROOT_CONTEXT)
  logger.emit({
    timestamp: [1_700_000_000, 3_000_000],
    severityNumber: SeverityNumber.ERROR,
    eventName: 'g2.no_span',
    body: 'outside span',
    context: ROOT_CONTEXT,
  });
}

// G3: LoggerConfigurator Filtering:
// default_config: { minimum_severity: info }
// noisy.* -> enabled: false
// audit.* -> minimum_severity: debug
// sampled.* -> trace_based: true
async function scenarioG3(tp, _mp, lp) {
  const tracer = tp.getTracer('conformance.g3');

  const defLog = lp.getLogger('app.default');
  const noisyLog = lp.getLogger('noisy.worker');
  const auditLog = lp.getLogger('audit.trail');
  const sampledLog = lp.getLogger('sampled.api');

  const emit = (logger, emitCtx, sev, eventName, body) => {
    logger.emit({
      timestamp: [1_700_000_000, 0],
      severityNumber: sev,
      eventName,
      body,
      context: emitCtx,
    });
  };

  // app.default (minimum_severity: info): DEBUG dropped; INFO, WARN, UNSPECIFIED(0) kept.
  emit(defLog, ROOT_CONTEXT, SeverityNumber.DEBUG, 'g3.default.debug', 'default debug dropped');
  emit(defLog, ROOT_CONTEXT, SeverityNumber.INFO, 'g3.default.info', 'default info kept');
  emit(defLog, ROOT_CONTEXT, SeverityNumber.WARN, 'g3.default.warn', 'default warn kept');
  emit(
    defLog,
    ROOT_CONTEXT,
    SeverityNumber.UNSPECIFIED,
    'g3.default.unspec',
    'default unspec kept',
  );

  // noisy.worker (enabled: false): all dropped.
  emit(noisyLog, ROOT_CONTEXT, SeverityNumber.INFO, 'g3.noisy.info', 'noisy info dropped');
  emit(noisyLog, ROOT_CONTEXT, SeverityNumber.ERROR, 'g3.noisy.error', 'noisy error dropped');
  emit(
    noisyLog,
    ROOT_CONTEXT,
    SeverityNumber.UNSPECIFIED,
    'g3.noisy.unspec',
    'noisy unspec dropped',
  );

  // audit.trail (minimum_severity: debug): DEBUG, INFO, UNSPECIFIED kept.
  emit(auditLog, ROOT_CONTEXT, SeverityNumber.DEBUG, 'g3.audit.debug', 'audit debug kept');
  emit(auditLog, ROOT_CONTEXT, SeverityNumber.INFO, 'g3.audit.info', 'audit info kept');
  emit(auditLog, ROOT_CONTEXT, SeverityNumber.UNSPECIFIED, 'g3.audit.unspec', 'audit unspec kept');

  // sampled.api (trace_based: true): sampled-span & trace-less kept; unsampled-span dropped.
  const span = tracer.startSpan('g3.sampled.span', {}, ROOT_CONTEXT);
  const sampledCtx = otelTrace.setSpan(ROOT_CONTEXT, span);
  emit(sampledLog, sampledCtx, SeverityNumber.INFO, 'g3.sampled.with_sampled_span', 'sampled kept');
  span.end();

  const unsampledSC = {
    traceId: '630102030405060708090a0b0c0d0e0f',
    spanId: '6301020304050607',
    traceFlags: TraceFlags.NONE,
  };
  emit(
    sampledLog,
    otelTrace.setSpanContext(ROOT_CONTEXT, unsampledSC),
    SeverityNumber.ERROR,
    'g3.sampled.with_unsampled_span',
    'unsampled dropped',
  );
  emit(sampledLog, ROOT_CONTEXT, SeverityNumber.INFO, 'g3.sampled.no_span', 'no span kept');
}

// G4: Log Attribute Limits (attribute_count_limit=2, attribute_value_length_limit=8; 200-char body exempt).
async function scenarioG4(_tp, _mp, lp) {
  const logger = lp.getLogger('conformance.g4');

  const longBody = 'B'.repeat(200);
  const longVal = 'v'.repeat(30);

  logger.emit({
    timestamp: [1_700_000_000, 0],
    severityNumber: SeverityNumber.WARN,
    severityText: 'WARN',
    eventName: 'g4.limits',
    body: longBody,
    attributes: {
      k1: `11111111${longVal}`,
      k2: `22222222${longVal}`,
      'k3.drop': `33333333${longVal}`,
      'k4.drop': `44444444${longVal}`,
      'k5.drop': `55555555${longVal}`,
    },
    context: ROOT_CONTEXT,
  });
}

export const suiteGScenarios = [
  {
    id: 'G1',
    suite: 'G',
    title: 'Full LogRecord Data Model & AnyValue Bodies',
    run: scenarioG1,
  },
  { id: 'G2', suite: 'G', title: 'Trace-Correlated Logs', run: scenarioG2 },
  {
    id: 'G3',
    suite: 'G',
    title: 'LoggerConfigurator Filtering',
    run: scenarioG3,
  },
  {
    id: 'G4',
    suite: 'G',
    title: 'Log Attribute Limits (Body Exempt)',
    run: scenarioG4,
  },
];
