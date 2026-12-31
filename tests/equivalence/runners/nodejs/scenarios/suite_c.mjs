import { ROOT_CONTEXT, ValueType } from '@opentelemetry/api';

// C1: Sync Counter (Int64 & Float64) across multiple attribute sets + NaN ignored.
async function scenarioC1(_tp, mp) {
  const meter = mp.getMeter('conformance.c1');

  const ic = meter.createCounter('c1.int.counter', {
    description: 'int counter',
    unit: '1',
    valueType: ValueType.INT,
  });
  ic.add(5, { method: 'GET' }, ROOT_CONTEXT);
  ic.add(7, { method: 'GET' }, ROOT_CONTEXT);
  ic.add(3, { method: 'POST' }, ROOT_CONTEXT);

  const fc = meter.createCounter('c1.float.counter', {
    description: 'float counter',
    unit: 's',
    valueType: ValueType.DOUBLE,
  });
  fc.add(1.5, { method: 'GET' }, ROOT_CONTEXT);
  fc.add(Number.NaN, { method: 'GET' }, ROOT_CONTEXT);
  fc.add(2.25, { method: 'GET' }, ROOT_CONTEXT);
  fc.add(0.5, { method: 'POST' }, ROOT_CONTEXT);
}

// C2: Sync UpDownCounter (Int64 & Float64) with positive & negative deltas + NaN ignored.
async function scenarioC2(_tp, mp) {
  const meter = mp.getMeter('conformance.c2');

  const iud = meter.createUpDownCounter('c2.int.updown', { valueType: ValueType.INT });
  iud.add(10, { pool: 'db' }, ROOT_CONTEXT);
  iud.add(-4, { pool: 'db' }, ROOT_CONTEXT);
  iud.add(-9, { pool: 'db' }, ROOT_CONTEXT); // net -3

  const fud = meter.createUpDownCounter('c2.float.updown', { valueType: ValueType.DOUBLE });
  fud.add(10.5, { pool: 'cache' }, ROOT_CONTEXT);
  fud.add(Number.NaN, { pool: 'cache' }, ROOT_CONTEXT);
  fud.add(-4.0, { pool: 'cache' }, ROOT_CONTEXT);
  fud.add(-9.25, { pool: 'cache' }, ROOT_CONTEXT); // net -2.75
}

// C3: Sync Gauge (Int64 & Float64) updated repeatedly within one collection window + NaN ignored.
async function scenarioC3(_tp, mp) {
  const meter = mp.getMeter('conformance.c3');

  const ig = meter.createGauge('c3.int.gauge', { valueType: ValueType.INT });
  ig.record(42, { sensor: 'temp' }, ROOT_CONTEXT);
  ig.record(99, { sensor: 'temp' }, ROOT_CONTEXT);
  ig.record(17, { sensor: 'temp' }, ROOT_CONTEXT);

  const fg = meter.createGauge('c3.float.gauge', { valueType: ValueType.DOUBLE });
  fg.record(42.5, { sensor: 'load' }, ROOT_CONTEXT);
  fg.record(99.0, { sensor: 'load' }, ROOT_CONTEXT);
  fg.record(Number.NaN, { sensor: 'load' }, ROOT_CONTEXT);
  fg.record(17.25, { sensor: 'load' }, ROOT_CONTEXT);
}

// C4: Sync Histogram (ExplicitBucketHistogram): default boundaries, advisory boundaries,
// exact upper-inclusive boundary values, NaN/+Inf/-Inf ignored, and negative values omitting sum.
async function scenarioC4(_tp, mp) {
  const meter = mp.getMeter('conformance.c4');

  const ih = meter.createHistogram('c4.int.hist.default', { valueType: ValueType.INT });
  for (const v of [0, 5, 10, 50, 100, 10000, 10001]) {
    ih.record(v, { kind: 'default' }, ROOT_CONTEXT);
  }

  const fh = meter.createHistogram('c4.float.hist.advisory', {
    valueType: ValueType.DOUBLE,
    advice: { explicitBucketBoundaries: [10, 50, 100] },
  });
  for (const v of [
    0,
    5,
    10,
    50,
    100,
    10000,
    10001,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.NEGATIVE_INFINITY,
  ]) {
    fh.record(v, { kind: 'positive' }, ROOT_CONTEXT);
  }

  const fhNeg = meter.createHistogram('c4.float.hist.negative', {
    valueType: ValueType.DOUBLE,
    advice: { explicitBucketBoundaries: [10, 50, 100] },
  });
  fhNeg.record(-5.0, { kind: 'negative' }, ROOT_CONTEXT);
  fhNeg.record(10.0, { kind: 'negative' }, ROOT_CONTEXT);
}

// C5: Base2ExponentialBucketHistogram via view matching "exp.latency*".
async function scenarioC5(_tp, mp) {
  const meter = mp.getMeter('conformance.c5');

  const expPos = meter.createHistogram('exp.latency', { valueType: ValueType.DOUBLE });
  for (const v of [
    0.0,
    0.005,
    1.0,
    2.0,
    4.0,
    100.0,
    100000.0,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.NEGATIVE_INFINITY,
  ]) {
    expPos.record(v, { series: 'pos' }, ROOT_CONTEXT);
  }

  const expNeg = meter.createHistogram('exp.latency.negative', { valueType: ValueType.DOUBLE });
  for (const v of [-2.0, -8.0, 4.0]) {
    expNeg.record(v, { series: 'neg' }, ROOT_CONTEXT);
  }
}

// C6: Async ObservableCounter & ObservableUpDownCounter with static {src: "proc"} and
// disappearing/reappearing {src: "ephemeral"} series across 3 cycles.
async function scenarioC6(_tp, mp, _lp, flush) {
  const meter = mp.getMeter('conformance.c6');

  const obsCounter = meter.createObservableCounter('c6.async.counter', {
    valueType: ValueType.INT,
  });
  const obsUpDown = meter.createObservableUpDownCounter('c6.async.updown', {
    valueType: ValueType.INT,
  });

  let cycle = 0;

  const cb = (batchResult) => {
    if (cycle === 1) {
      batchResult.observe(obsCounter, 100, { src: 'proc' });
      batchResult.observe(obsUpDown, 50, { src: 'proc' });
      batchResult.observe(obsCounter, 10, { src: 'ephemeral' });
      batchResult.observe(obsUpDown, 5, { src: 'ephemeral' });
    } else if (cycle === 2) {
      batchResult.observe(obsCounter, 130, { src: 'proc' });
      batchResult.observe(obsUpDown, 35, { src: 'proc' });
      // ephemeral intentionally omitted in Cycle 2
    } else if (cycle === 3) {
      batchResult.observe(obsCounter, 130, { src: 'proc' });
      batchResult.observe(obsUpDown, 45, { src: 'proc' });
      batchResult.observe(obsCounter, 25, { src: 'ephemeral' });
      batchResult.observe(obsUpDown, 2, { src: 'ephemeral' });
    }
  };
  meter.addBatchObservableCallback(cb, [obsCounter, obsUpDown]);

  try {
    // Cycle 1: proc=(100, 50), ephemeral=(10, 5)
    cycle = 1;
    await flush();

    // Cycle 2: proc=(130, 35), ephemeral omitted
    cycle = 2;
    await flush();

    // Cycle 3: proc=(130, 45), ephemeral=(25, 2) reappears
    cycle = 3;
    await flush();
  } finally {
    meter.removeBatchObservableCallback(cb, [obsCounter, obsUpDown]);
  }
}

// C7: Async ObservableGauge with dynamic series across 2 cycles.
async function scenarioC7(_tp, mp, _lp, flush) {
  const meter = mp.getMeter('conformance.c7');
  const obsGauge = meter.createObservableGauge('c7.async.gauge', { valueType: ValueType.INT });

  let cycle = 0;
  const cb = (result) => {
    if (cycle === 1) {
      result.observe(10, { host: 'a' });
      result.observe(20, { host: 'b' });
    } else if (cycle === 2) {
      result.observe(15, { host: 'a' });
      result.observe(30, { host: 'c' });
    }
  };
  obsGauge.addCallback(cb);

  try {
    cycle = 1;
    await flush();

    cycle = 2;
    await flush();
  } finally {
    obsGauge.removeCallback(cb);
  }
}

// C8: Metric Attributes Edge Cases (empty set {}, duplicate keys k=1,k=2 -> k=2, slice attributes).
async function scenarioC8(_tp, mp) {
  const meter = mp.getMeter('conformance.c8');
  const ctr = meter.createCounter('c8.attrs.counter', { valueType: ValueType.INT });

  // Empty attribute set {}
  ctr.add(1, undefined, ROOT_CONTEXT);
  // Duplicate keys in one recording: last wins (k="second")
  ctr.add(2, Object.assign({ k: 'first' }, { k: 'second' }), ROOT_CONTEXT);
  // Confirm deduplication merges with canonical k="second"
  ctr.add(3, { k: 'second' }, ROOT_CONTEXT);
  // Slice attributes
  ctr.add(4, { tags: ['a', 'b'], nums: [1, 2, 3] }, ROOT_CONTEXT);
}

export const suiteCScenarios = [
  {
    id: 'C1',
    suite: 'C',
    title: 'Sync Counter (Int64 & Float64)',
    run: scenarioC1,
  },
  {
    id: 'C2',
    suite: 'C',
    title: 'Sync UpDownCounter (Int64 & Float64)',
    run: scenarioC2,
  },
  {
    id: 'C3',
    suite: 'C',
    title: 'Sync Gauge (Int64 & Float64)',
    run: scenarioC3,
  },
  {
    id: 'C4',
    suite: 'C',
    title: 'Sync Histogram (ExplicitBucketHistogram)',
    run: scenarioC4,
  },
  {
    id: 'C5',
    suite: 'C',
    title: 'Base2ExponentialBucketHistogram',
    run: scenarioC5,
  },
  {
    id: 'C6',
    suite: 'C',
    title: 'Async ObservableCounter & ObservableUpDownCounter',
    multiCycle: true,
    run: scenarioC6,
  },
  {
    id: 'C7',
    suite: 'C',
    title: 'Async ObservableGauge',
    multiCycle: true,
    run: scenarioC7,
  },
  {
    id: 'C8',
    suite: 'C',
    title: 'Metric Attributes Edge Cases',
    run: scenarioC8,
  },
];
