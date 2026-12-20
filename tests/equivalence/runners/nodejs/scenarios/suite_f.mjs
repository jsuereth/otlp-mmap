import { ROOT_CONTEXT, trace as otelTrace, TraceFlags, ValueType } from '@opentelemetry/api';

// F1: ExemplarFilter modes (trace_based, always_off, always_on) across sampled, unsampled, and no-span contexts.
async function scenarioF1(tp, mp) {
  const tracer = tp.getTracer('conformance.f1');
  const meter = mp.getMeter('conformance.f1');
  const ctr = meter.createCounter('f1.exemplar.counter', { valueType: ValueType.INT });

  // 1. Active sampled span context
  const span = tracer.startSpan('f1.sampled.span', {}, ROOT_CONTEXT);
  const sampledCtx = otelTrace.setSpan(ROOT_CONTEXT, span);
  ctr.add(10, { ctx: 'sampled' }, sampledCtx);
  span.end();

  // 2. Active unsampled valid SpanContext
  const unsampledSC = {
    traceId: 'f10102030405060708090a0b0c0d0e0f',
    spanId: 'f101020304050607',
    traceFlags: TraceFlags.NONE,
  };
  const unsampledCtx = otelTrace.setSpanContext(ROOT_CONTEXT, unsampledSC);
  ctr.add(20, { ctx: 'unsampled' }, unsampledCtx);

  // 3. No span context
  ctr.add(30, { ctx: 'none' }, ROOT_CONTEXT);
}

// F2: filtered_attributes Population (view retains http.method; drops request.id & user.tier into filtered_attributes).
async function scenarioF2(tp, mp) {
  const tracer = tp.getTracer('conformance.f2');
  const meter = mp.getMeter('conformance.f2');
  const reqs = meter.createCounter('f2.http.requests', { valueType: ValueType.INT });

  const span = tracer.startSpan('f2.req.span', {}, ROOT_CONTEXT);
  const spanCtx = otelTrace.setSpan(ROOT_CONTEXT, span);
  reqs.add(
    1,
    {
      'http.method': 'POST',
      'request.id': 'req-042',
      'user.tier': 'enterprise',
    },
    spanCtx,
  );
  span.end();
}

// F3: Reservoir Sizing per Aggregation (30 sampled observations for Counter, Gauge, ExplicitHistogram [4 buckets], ExpHistogram).
async function scenarioF3(tp, mp) {
  const tracer = tp.getTracer('conformance.f3');
  const meter = mp.getMeter('conformance.f3');

  const ctr = meter.createCounter('f3.counter', { valueType: ValueType.INT });
  const gauge = meter.createGauge('f3.gauge', { valueType: ValueType.DOUBLE });
  const explicitHist = meter.createHistogram('f3.explicit_hist', {
    valueType: ValueType.DOUBLE,
    advice: { explicitBucketBoundaries: [10, 50, 100] },
  });
  const expHist = meter.createHistogram('f3.exp_hist', { valueType: ValueType.DOUBLE });

  const bucketSamples = [5.0, 25.0, 75.0, 150.0];

  const span = tracer.startSpan('f3.reservoir.span', {}, ROOT_CONTEXT);
  const spanCtx = otelTrace.setSpan(ROOT_CONTEXT, span);
  for (let i = 0; i < 30; i += 1) {
    ctr.add(i + 1, undefined, spanCtx);
    gauge.record(i + 1, undefined, spanCtx);
    explicitHist.record(bucketSamples[i % bucketSamples.length], undefined, spanCtx);
    expHist.record((i + 1) * 1.5, undefined, spanCtx);
  }
  span.end();
}

// F4: Unconditional Exemplar Reset on Export in Cumulative mode.
async function scenarioF4(tp, mp, _lp, flush) {
  const tracer = tp.getTracer('conformance.f4');
  const meter = mp.getMeter('conformance.f4');
  const ctr = meter.createCounter('f4.counter', { valueType: ValueType.INT });

  // Cycle 1: 5 sampled observations
  const span = tracer.startSpan('f4.cycle1.span', {}, ROOT_CONTEXT);
  const spanCtx = otelTrace.setSpan(ROOT_CONTEXT, span);
  for (let i = 0; i < 5; i += 1) {
    ctr.add(1, { op: 'read' }, spanCtx);
  }
  span.end();
  await flush();

  // Cycle 2: 0 observations -> unchanged cumulative sum (5) with 0 exemplars
  await flush();
}

export const suiteFScenarios = [
  {
    id: 'F1_trace_based',
    suite: 'F',
    title: 'ExemplarFilter Mode (trace_based)',
    run: scenarioF1,
  },
  {
    id: 'F1_always_off',
    suite: 'F',
    title: 'ExemplarFilter Mode (always_off)',
    run: scenarioF1,
  },
  {
    id: 'F1_always_on',
    suite: 'F',
    title: 'ExemplarFilter Mode (always_on)',
    pendingReason:
      'PENDING(P1-M-12): ExemplarFilter::AlwaysOn drops measurements without a SpanContext',
    run: scenarioF1,
  },
  {
    id: 'F2',
    suite: 'F',
    title: 'filtered_attributes Population',
    pendingReason: 'PENDING(PR-156): exemplar filtered_attributes lands in PR #156',
    run: scenarioF2,
  },
  {
    id: 'F3',
    suite: 'F',
    title: 'Reservoir Sizing per Aggregation',
    pendingReason:
      'PENDING(PR-156): SimpleFixedSizeReservoir (2 Sum/Gauge, 8 ExpHist) lands in PR #156',
    run: scenarioF3,
  },
  {
    id: 'F4',
    suite: 'F',
    title: 'Unconditional Reset on Export',
    multiCycle: true,
    pendingReason: 'PENDING(PR-156): unconditional cumulative exemplar reset lands in PR #156',
    run: scenarioF4,
  },
];
