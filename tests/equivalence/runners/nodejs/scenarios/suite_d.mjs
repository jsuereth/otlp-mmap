import { ROOT_CONTEXT, ValueType } from '@opentelemetry/api';

// D1: Cumulative Multi-Cycle (Cycle 1: +5, Cycle 2: idle, Cycle 3: +7 => 5 -> 5 -> 12).
async function scenarioD1(_tp, mp, _lp, flush) {
  const meter = mp.getMeter('conformance.d1');
  const ctr = meter.createCounter('d1.cumulative.counter', { valueType: ValueType.INT });
  const attrs = { env: 'test' };

  // Cycle 1: +5
  ctr.add(5, attrs, ROOT_CONTEXT);
  await flush();

  // Cycle 2: idle (0 new recordings)
  await flush();

  // Cycle 3: +7
  ctr.add(7, attrs, ROOT_CONTEXT);
  await flush();
}

// D2: Delta Multi-Cycle + Idle Gap + UpDownCounter + ExpHistogram (d2.exp_hist).
async function scenarioD2(_tp, mp, _lp, flush) {
  const meter = mp.getMeter('conformance.d2');

  const ctr = meter.createCounter('d2.delta.counter', { valueType: ValueType.INT });
  const ud = meter.createUpDownCounter('d2.delta.updown', { valueType: ValueType.INT });
  const expHist = meter.createHistogram('d2.exp_hist', { valueType: ValueType.DOUBLE });
  const attrs = { op: 'work' };

  // Cycle 1: Counter +5, UpDownCounter +10, ExpHistogram [1.0, 1000.0]
  ctr.add(5, attrs, ROOT_CONTEXT);
  ud.add(10, attrs, ROOT_CONTEXT);
  expHist.record(1.0, attrs, ROOT_CONTEXT);
  expHist.record(1000.0, attrs, ROOT_CONTEXT);
  await flush();

  // Cycle 2: idle (no recordings)
  await flush();

  // Cycle 3: Counter +3, UpDownCounter -4, ExpHistogram [2.0]
  ctr.add(3, attrs, ROOT_CONTEXT);
  ud.add(-4, attrs, ROOT_CONTEXT);
  expHist.record(2.0, attrs, ROOT_CONTEXT);
  await flush();
}

// D3: LowMemory Temporality across all 6 instruments:
// sync Counter & Histogram -> DELTA; sync UpDownCounter, async ObservableCounter &
// async ObservableUpDownCounter -> CUMULATIVE; async ObservableGauge -> Gauge.
async function scenarioD3(_tp, mp, _lp, flush) {
  const meter = mp.getMeter('conformance.d3');

  const ctr = meter.createCounter('d3.lowmem.counter', { valueType: ValueType.INT });
  const hist = meter.createHistogram('d3.lowmem.hist', { valueType: ValueType.DOUBLE });
  const ud = meter.createUpDownCounter('d3.lowmem.updown', { valueType: ValueType.INT });
  const obsCtr = meter.createObservableCounter('d3.lowmem.obs_counter', {
    valueType: ValueType.INT,
  });
  const obsUd = meter.createObservableUpDownCounter('d3.lowmem.obs_updown', {
    valueType: ValueType.INT,
  });
  const obsGauge = meter.createObservableGauge('d3.lowmem.obs_gauge', {
    valueType: ValueType.INT,
  });
  const attrs = { tier: 'lowmem' };

  let cycle = 0;
  const cb = (batchResult) => {
    if (cycle === 1) {
      batchResult.observe(obsCtr, 100, attrs);
      batchResult.observe(obsUd, 50, attrs);
      batchResult.observe(obsGauge, 10, attrs);
    } else if (cycle === 2) {
      batchResult.observe(obsCtr, 130, attrs);
      batchResult.observe(obsUd, 35, attrs);
      batchResult.observe(obsGauge, 20, attrs);
    }
  };
  meter.addBatchObservableCallback(cb, [obsCtr, obsUd, obsGauge]);

  try {
    // Cycle 1
    cycle = 1;
    ctr.add(4, attrs, ROOT_CONTEXT);
    hist.record(25.0, attrs, ROOT_CONTEXT);
    ud.add(10, attrs, ROOT_CONTEXT);
    await flush();

    // Cycle 2
    cycle = 2;
    ctr.add(6, attrs, ROOT_CONTEXT);
    hist.record(75.0, attrs, ROOT_CONTEXT);
    ud.add(-3, attrs, ROOT_CONTEXT);
    await flush();
  } finally {
    meter.removeBatchObservableCallback(cb, [obsCtr, obsUd, obsGauge]);
  }
}

export const suiteDScenarios = [
  {
    id: 'D1',
    suite: 'D',
    title: 'Cumulative Multi-Cycle',
    multiCycle: true,
    run: scenarioD1,
  },
  {
    id: 'D2',
    suite: 'D',
    title: 'Delta Multi-Cycle + Idle Gap + UpDownCounter',
    multiCycle: true,
    run: scenarioD2,
  },
  {
    id: 'D3',
    suite: 'D',
    title: 'LowMemory Temporality',
    multiCycle: true,
    run: scenarioD3,
  },
];
