import {
  createTraceState,
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
  trace as otelTrace,
  TraceFlags,
} from '@opentelemetry/api';

// B1: Hierarchy, all 5 SpanKinds, TraceState, and remote parent SpanContext.
async function scenarioB1(tp) {
  const tracer = tp.getTracer('conformance.b1');

  const remoteParent = {
    traceId: '0102030405060708090a0b0c0d0e0f10',
    spanId: '0102030405060708',
    traceFlags: TraceFlags.SAMPLED,
    traceState: createTraceState('vendor1=a,vendor2=b'),
    isRemote: true,
  };
  const parentCtx = otelTrace.setSpanContext(ROOT_CONTEXT, remoteParent);

  const rootSpan = tracer.startSpan('b1.server', { kind: SpanKind.SERVER }, parentCtx);
  const rootCtx = otelTrace.setSpan(parentCtx, rootSpan);

  const children = [
    { name: 'b1.internal', kind: SpanKind.INTERNAL },
    { name: 'b1.client', kind: SpanKind.CLIENT },
    { name: 'b1.producer', kind: SpanKind.PRODUCER },
    { name: 'b1.consumer', kind: SpanKind.CONSUMER },
  ];
  for (const ch of children) {
    const childSpan = tracer.startSpan(ch.name, { kind: ch.kind }, rootCtx);
    childSpan.end();
  }

  rootSpan.end();
}

// B2: Span Lifecycle Mutations (updateName, setAttributes overwrite, addEvent, recordException, addLink).
async function scenarioB2(tp) {
  const tracer = tp.getTracer('conformance.b2');

  const linkSC = {
    traceId: '101112131415161718191a1b1c1d1e1f',
    spanId: '2122232425262728',
    traceFlags: TraceFlags.SAMPLED,
    traceState: createTraceState('linkvendor=lv1'),
    isRemote: true,
  };

  const span = tracer.startSpan(
    'b2.initial.name',
    {
      startTime: [1_700_000_000, 0],
      attributes: {
        'attr.overwrite': 'initial',
        'attr.keep': 'kept',
      },
    },
    ROOT_CONTEXT,
  );

  span.updateName('b2.final.name');
  span.setAttributes({
    'attr.overwrite': 'updated',
    'attr.added': 7,
  });
  span.addEvent(
    'b2.custom.event',
    {
      'ev.key': 'ev.val',
      'ev.seq': 1,
    },
    [1_700_000_000, 100_000_000],
  );
  span.recordException(new Error('disk full'), [1_700_000_000, 200_000_000]);
  span.addLink({
    context: linkSC,
    attributes: {
      'link.kind': 'follow-up',
    },
  });
  span.end([1_700_000_000, 500_000_000]);
}

// B3: SetStatus Precedence (Ok > Error > Unset) & Description Rules.
async function scenarioB3(tp) {
  const tracer = tp.getTracer('conformance.b3');

  // (a) Unset("ignored") -> stays Unset, ""
  const s1 = tracer.startSpan('b3.unset_only', {}, ROOT_CONTEXT);
  s1.setStatus({ code: SpanStatusCode.UNSET, message: 'ignored' });
  s1.end();

  // (b)-(d) Error("db timeout") -> Error("retry failed") -> Unset("nope") -> stays Error, "retry failed"
  const s2 = tracer.startSpan('b3.error_stays', {}, ROOT_CONTEXT);
  s2.setStatus({ code: SpanStatusCode.ERROR, message: 'db timeout' });
  s2.setStatus({ code: SpanStatusCode.ERROR, message: 'retry failed' });
  s2.setStatus({ code: SpanStatusCode.UNSET, message: 'nope' });
  s2.end();

  // Full (a)-(f) sequence: Unset -> Error -> Error -> Unset -> Ok("ignored msg") -> Error("too late")
  const s3 = tracer.startSpan('b3.ok_precedence', {}, ROOT_CONTEXT);
  s3.setStatus({ code: SpanStatusCode.UNSET, message: 'ignored' });
  s3.setStatus({ code: SpanStatusCode.ERROR, message: 'db timeout' });
  s3.setStatus({ code: SpanStatusCode.ERROR, message: 'retry failed' });
  s3.setStatus({ code: SpanStatusCode.UNSET, message: 'nope' });
  s3.setStatus({ code: SpanStatusCode.OK, message: 'ignored msg' });
  s3.setStatus({ code: SpanStatusCode.ERROR, message: 'too late' });
  s3.end();
}

// B4: Post-End() Immutability.
async function scenarioB4(tp) {
  const tracer = tp.getTracer('conformance.b4');

  const linkSC = {
    traceId: '440102030405060708090a0b0c0d0e0f',
    spanId: '4401020304050607',
    traceFlags: TraceFlags.SAMPLED,
  };

  const span = tracer.startSpan(
    'b4.immutable',
    { attributes: { state: 'before-end' } },
    ROOT_CONTEXT,
  );
  span.end();

  // All post-End() calls MUST be strict no-ops.
  span.updateName('b4.mutated.after.end');
  span.setAttributes({
    state: 'after-end',
    'late.attr': 'forbidden',
  });
  span.addEvent('b4.late.event');
  span.addLink({ context: linkSC });
  span.setStatus({ code: SpanStatusCode.ERROR, message: 'late error' });
  span.end();
}

// B5: Span Limits & dropped_*_count.
// Configured limits: attribute_value_length_limit=8, attribute_count_limit=3,
// event_count_limit=2, link_count_limit=2, event_attribute_count_limit=2, link_attribute_count_limit=2.
async function scenarioB5(tp) {
  const tracer = tp.getTracer('conformance.b5');

  const makeLink = (idx) => {
    const idxHex = idx.toString(16).padStart(2, '0');
    return {
      context: {
        traceId: `b5${idxHex}0102030405060708090a0b0c0d0e`,
        spanId: `b5${idxHex}010203040506`,
        traceFlags: TraceFlags.SAMPLED,
      },
      attributes: {
        la1: '0123456789ABCDEF',
        la2: idx,
        'la3.drop': 'drop-me-3',
        'la4.drop': 'drop-me-4',
      },
    };
  };

  const span = tracer.startSpan(
    'b5.limits.span',
    {
      attributes: {
        'a1.long': '0123456789ABCDEF',
        'a2.arr': ['abcdefghijkl', 'short'],
        'a3.keep': 3,
        'a4.drop': 'dropped-4',
        'a5.drop': 'dropped-5',
        'a6.drop': 'dropped-6',
      },
      links: [makeLink(1), makeLink(2), makeLink(3), makeLink(4)],
    },
    ROOT_CONTEXT,
  );

  for (let i = 1; i <= 4; i += 1) {
    span.addEvent(
      `b5.ev.${i}`,
      {
        ea1: '1234567890123456',
        ea2: i,
        'ea3.drop': 'dropped-3',
        'ea4.drop': 'dropped-4',
      },
      [1_700_000_000, i * 1_000_000],
    );
  }

  span.end();
}

// B6: Sampling Boundary (shared_sdk_config, post_sample_off, post_sample_on).
async function scenarioB6(tp) {
  const tracer = tp.getTracer('conformance.b6');
  for (let i = 0; i < 5; i += 1) {
    const span = tracer.startSpan(`b6.span.${i}`, { attributes: { seq: i } }, ROOT_CONTEXT);
    span.end();
  }
}

// B7: Batch Processor & Shutdown Drain (50 spans with max_export_batch_size=16, schedule_delay=5000ms).
async function scenarioB7(tp) {
  const tracer = tp.getTracer('conformance.b7');
  for (let i = 0; i < 50; i += 1) {
    const span = tracer.startSpan(
      `b7.batch.span.${String(i).padStart(2, '0')}`,
      { attributes: { index: i } },
      ROOT_CONTEXT,
    );
    span.end();
  }
}

export const suiteBScenarios = [
  {
    id: 'B1',
    suite: 'B',
    title: 'Hierarchy, Kinds, TraceState & Remote Parent',
    run: scenarioB1,
  },
  { id: 'B2', suite: 'B', title: 'Span Lifecycle Mutations', run: scenarioB2 },
  {
    id: 'B3',
    suite: 'B',
    title: 'SetStatus Precedence & Description Rules',
    run: scenarioB3,
  },
  { id: 'B4', suite: 'B', title: 'Post-End() Immutability', run: scenarioB4 },
  {
    id: 'B5',
    suite: 'B',
    title: 'Span Limits & dropped_*_count',
    run: scenarioB5,
  },
  {
    id: 'B6_shared_sdk',
    suite: 'B',
    title: 'Sampling Boundary (shared_sdk_config)',
    run: scenarioB6,
  },
  {
    id: 'B6_post_sample_off',
    suite: 'B',
    title: 'Sampling Boundary (post_sampling: always_off)',
    run: scenarioB6,
  },
  {
    id: 'B6_post_sample_on',
    suite: 'B',
    title: 'Sampling Boundary (post_sampling: always_on)',
    run: scenarioB6,
  },
  {
    id: 'B7',
    suite: 'B',
    title: 'Batch Processor & Shutdown Drain',
    run: scenarioB7,
  },
];
