import {
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
  trace as otelTrace,
  ValueType,
} from '@opentelemetry/api';
import { SeverityNumber } from '@opentelemetry/api-logs';

// H1: Core multi-signal workload (Traces + Metrics + Logs) used for disabled:true and OTAP/gRPC parity.
async function scenarioH1(tp, mp, lp) {
  const tracer = tp.getTracer('conformance.h1');
  const meter = mp.getMeter('conformance.h1');
  const logger = lp.getLogger('conformance.h1');

  const root = tracer.startSpan(
    'h1.root',
    {
      kind: SpanKind.SERVER,
      attributes: { transport: 'parity' },
    },
    ROOT_CONTEXT,
  );
  const rootCtx = otelTrace.setSpan(ROOT_CONTEXT, root);

  const child = tracer.startSpan(
    'h1.child',
    {
      kind: SpanKind.CLIENT,
      attributes: { attempt: 1 },
    },
    rootCtx,
  );
  const childCtx = otelTrace.setSpan(rootCtx, child);
  child.setStatus({ code: SpanStatusCode.OK });
  child.end();

  const ctr = meter.createCounter('h1.requests', { valueType: ValueType.INT });
  ctr.add(4, { route: '/parity' }, rootCtx);

  const gauge = meter.createGauge('h1.temperature', { valueType: ValueType.DOUBLE });
  gauge.record(21.5, { zone: 'a' }, rootCtx);

  const hist = meter.createHistogram('h1.latency', {
    valueType: ValueType.DOUBLE,
    advice: { explicitBucketBoundaries: [10, 50, 100] },
  });
  hist.record(15.0, undefined, rootCtx);
  hist.record(75.0, undefined, rootCtx);

  logger.emit({
    timestamp: [1_700_000_000, 0],
    severityNumber: SeverityNumber.INFO,
    severityText: 'INFO',
    eventName: 'h1.parity.log',
    body: 'otap parity log',
    attributes: { component: 'h1' },
    context: childCtx,
  });

  root.end();
}

// H2: Named Policies & Multi-File workload (run per file in --mmap-dir: audit-app.otlp and app.otlp).
async function scenarioH2(tp, mp, lp) {
  const tracer = tp.getTracer('conformance.h2');
  const meter = mp.getMeter('conformance.h2');
  const logger = lp.getLogger('conformance.h2');

  const span = tracer.startSpan(
    'h2.policy.span',
    { attributes: { 'policy.test': 'multifile' } },
    ROOT_CONTEXT,
  );
  const spanCtx = otelTrace.setSpan(ROOT_CONTEXT, span);

  const ctr = meter.createCounter('h2.policy.counter', { valueType: ValueType.INT });
  ctr.add(3, { kind: 'multifile' }, spanCtx);

  logger.emit({
    timestamp: [1_700_000_000, 0],
    severityNumber: SeverityNumber.INFO,
    eventName: 'h2.policy.log',
    body: 'multifile policy log',
    context: spanCtx,
  });

  span.end();
}

export const suiteHScenarios = [
  {
    id: 'H1_disabled',
    suite: 'H',
    title: 'Disabled Pipeline (disabled: true)',
    run: scenarioH1,
  },
  {
    id: 'H1_otap',
    suite: 'H',
    title: 'OTAP/gRPC Transport Parity',
    run: scenarioH1,
  },
  {
    id: 'H2',
    suite: 'H',
    title: 'Named Policies & Multi-File Rules',
    run: scenarioH2,
  },
];
