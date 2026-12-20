import { ROOT_CONTEXT, ValueType } from '@opentelemetry/api';
import { DEFAULT_SCHEMA_URL } from './constants.mjs';

// E1: Selectors, case-insensitive globs, single-char ?, unit, meter identity, rename & description.
async function scenarioE1(_tp, mp) {
  const meter = mp.getMeter('conformance.e1');

  // (1) Case-insensitive glob "http.server.*" -> "http.server.renamed" / "Renamed via wildcard view"
  const httpDur = meter.createHistogram('HTTP.Server.Duration', {
    description: 'original http desc',
    valueType: ValueType.DOUBLE,
  });
  httpDur.record(12.5, { route: '/home' }, ROOT_CONTEXT);

  // (2) Single-char glob "db.?.time" + unit "ms" -> "db.query.time_ms" / "Matched single-char glob and unit"
  const dbTime = meter.createHistogram('db.q.time', {
    unit: 'ms',
    description: 'original db desc',
    valueType: ValueType.DOUBLE,
  });
  dbTime.record(4.5, { 'db.system': 'postgres' }, ROOT_CONTEXT);

  // (3) Full meter identity + instrument_type: counter -> "e1.meter.matched" / "Matched by full meter identity"
  const specialMeter = mp.getMeter('e1.special.meter', '2.0.0', {
    schemaUrl: DEFAULT_SCHEMA_URL,
  });
  const specialCtr = specialMeter.createCounter('e1.special.counter', {
    description: 'original special desc',
    valueType: ValueType.INT,
  });
  specialCtr.add(7, { kind: 'special' }, ROOT_CONTEXT);

  // (4) Unmatched instrument keeps original name & description.
  const unmatched = meter.createCounter('e1.unmatched.counter', {
    description: 'unmatched original',
    valueType: ValueType.INT,
  });
  unmatched.add(3, undefined, ROOT_CONTEXT);
}

// E2: Drop View (internal.debug.*) & Multi-View Fan-Out (rpc.duration -> explicit + exp).
async function scenarioE2(_tp, mp) {
  const meter = mp.getMeter('conformance.e2');

  const debugNoise = meter.createCounter('internal.debug.noise', { valueType: ValueType.INT });
  debugNoise.add(999, { drop: 'yes' }, ROOT_CONTEXT);

  const rpcDur = meter.createHistogram('rpc.duration', { valueType: ValueType.DOUBLE });
  for (const v of [5.0, 25.0, 75.0, 150.0]) {
    rpcDur.record(v, { 'rpc.service': 'orders' }, ROOT_CONTEXT);
  }
}

// E3: attribute_keys Filtering (excluded wins over included) & Series Merging.
async function scenarioE3(_tp, mp) {
  const meter = mp.getMeter('conformance.e3');
  const reqs = meter.createCounter('http.requests', { valueType: ValueType.INT });

  // 3 recordings differing only in tenant (excluded) and request.id (not included) -> merged into 1 series (sum=6).
  reqs.add(
    1,
    {
      'http.method': 'GET',
      'http.status_code': 200,
      tenant: 'acme',
      'request.id': 'req-1',
    },
    ROOT_CONTEXT,
  );
  reqs.add(
    2,
    {
      'http.method': 'GET',
      'http.status_code': 200,
      tenant: 'beta',
      'request.id': 'req-2',
    },
    ROOT_CONTEXT,
  );
  reqs.add(
    3,
    {
      'http.method': 'GET',
      'http.status_code': 200,
      tenant: 'gamma',
      'request.id': 'req-3',
    },
    ROOT_CONTEXT,
  );
}

// E4: View Aggregation Overrides (custom boundaries + no min/max, histogram -> sum, empty boundaries).
async function scenarioE4(_tp, mp) {
  const meter = mp.getMeter('conformance.e4');

  const customHist = meter.createHistogram('e4.hist.custom', { valueType: ValueType.DOUBLE });
  for (const v of [0.5, 5.0, 50.0, 200.0]) {
    customHist.record(v, undefined, ROOT_CONTEXT);
  }

  const histAsSum = meter.createHistogram('e4.hist.as_sum', { valueType: ValueType.DOUBLE });
  histAsSum.record(5.0, { slot: 'a' }, ROOT_CONTEXT);
  histAsSum.record(12.0, { slot: 'a' }, ROOT_CONTEXT);

  const emptyBoundsHist = meter.createHistogram('e4.hist.empty_bounds', {
    valueType: ValueType.DOUBLE,
  });
  emptyBoundsHist.record(3.0, undefined, ROOT_CONTEXT);
  emptyBoundsHist.record(7.0, undefined, ROOT_CONTEXT);
}

// E5: Cardinality Limits & Overflow Bucket (reader default=5, view limit=3, 8 distinct series each).
async function scenarioE5(_tp, mp) {
  const meter = mp.getMeter('conformance.e5');

  const defLimited = meter.createCounter('e5.default_limited', { valueType: ValueType.INT });
  const viewLimited = meter.createCounter('e5.view_limited', { valueType: ValueType.INT });

  for (let i = 0; i < 8; i += 1) {
    const uid = `u${i}`;
    defLimited.add(1, { user_id: uid }, ROOT_CONTEXT);
    viewLimited.add(1, { user_id: uid }, ROOT_CONTEXT);
  }
}

export const suiteEScenarios = [
  {
    id: 'E1',
    suite: 'E',
    title: 'Selectors, Globs, Rename & Description',
    run: scenarioE1,
  },
  {
    id: 'E2',
    suite: 'E',
    title: 'drop View & Multi-View Fan-Out',
    run: scenarioE2,
  },
  {
    id: 'E3',
    suite: 'E',
    title: 'attribute_keys Filtering & Series Merging',
    run: scenarioE3,
  },
  {
    id: 'E4',
    suite: 'E',
    title: 'View Aggregation Overrides',
    run: scenarioE4,
  },
  {
    id: 'E5',
    suite: 'E',
    title: 'Cardinality Limits & Overflow Bucket',
    pendingReason:
      'PENDING(P1-cardinality-limit): collector allows limit non-overflow series plus 1 overflow point vs OTel limit total',
    run: scenarioE5,
  },
];
