import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, it } from 'node:test';
import { ValueType } from '@opentelemetry/api';
import { AggFlags, AggKind, CodecId, DictKind, initOtlpMmap, native, Temporality } from '../dist/index.js';

function drainRowsByMetricName(file) {
  const snap = native.drainMmapFile(file, true);
  const strings = new Map(
    snap.dictEntries.filter((e) => e.kind === DictKind.STRING).map((e) => [e.ref, e.value]),
  );
  const metricNames = new Map(
    snap.dictEntries
      .filter((e) => e.kind === DictKind.METRIC_REF)
      .map((e) => [e.ref, strings.get(e.nameRef) ?? '']),
  );
  const attrSets = new Map(
    snap.dictEntries
      .filter((e) => e.kind === DictKind.ATTRIBUTE_SET)
      .map((e) => [
        e.ref,
        Object.fromEntries(e.attributes.map((a) => [strings.get(a.keyRef) ?? '', a.value])),
      ]),
  );

  const byName = new Map();
  for (const frame of snap.metricsFrames) {
    const rows =
      frame.codecId === CodecId.COLUMNAR_SOA
        ? native.decodeSoaMetricsFrame(frame.rawFrame)
        : [native.decodeMeasurementFrame(frame.rawFrame)];
    for (const row of rows) {
      const name = metricNames.get(row.metricRef) ?? '';
      let attrs = {};
      if (row.attrSetRef && attrSets.has(row.attrSetRef)) {
        attrs = attrSets.get(row.attrSetRef);
      } else if (row.attributes && row.attributes.length > 0) {
        attrs = Object.fromEntries(
          row.attributes.map((a) => [strings.get(a.keyRef) ?? '', a.value]),
        );
      }
      const list = byName.get(name) ?? [];
      list.push({ value: Number(row.value), attrs });
      byName.set(name, list);
    }
  }
  return { snap, byName };
}

describe('Async Observable Sum cumulative-to-delta tracking', () => {
  it('ObservableCounter emits exact deltas and rejects monotonic regressions', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-async-cnt-'));
    const file = join(dir, 'async-cnt.otlp');
    try {
      const sdk = initOtlpMmap({
        path: file,
        preset: 'light',
        observableIntervalMs: 0,
        metricsFlushIntervalMs: 2,
      });
      const meter = sdk.meterProvider.getMeter('async.test');

      const intSeq = [10, 10, 15, 12, -5, 20];
      let intIdx = 0;
      const intCounter = meter.createObservableCounter('test.obs.int_counter', {
        valueType: ValueType.INT,
      });
      intCounter.addCallback((res) => {
        if (intIdx < intSeq.length) res.observe(intSeq[intIdx++]);
      });

      const floatSeq = [1.5, 1.5, 4.0, 3.0, Number.NaN, Number.POSITIVE_INFINITY, -1.0, 6.25];
      let floatIdx = 0;
      const floatCounter = meter.createObservableCounter('test.obs.float_counter', {
        valueType: ValueType.DOUBLE,
      });
      floatCounter.addCallback((res) => {
        if (floatIdx < floatSeq.length) res.observe(floatSeq[floatIdx++]);
      });

      for (let i = 0; i < floatSeq.length; i++) {
        await sdk.meterProvider.forceFlush();
      }
      await sdk.shutdown();

      const { byName } = drainRowsByMetricName(file);
      const intDeltas = (byName.get('test.obs.int_counter') ?? []).map((r) => r.value);
      assert.deepEqual(intDeltas, [10, 0, 5, 5]);
      assert.equal(
        intDeltas.reduce((a, b) => a + b, 0),
        20,
      );

      const floatDeltas = (byName.get('test.obs.float_counter') ?? []).map((r) => r.value);
      assert.deepEqual(floatDeltas, [1.5, 0, 2.5, 2.25]);
      assert.equal(
        floatDeltas.reduce((a, b) => a + b, 0),
        6.25,
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('ObservableUpDownCounter emits signed deltas for increases and decreases', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-async-ud-'));
    const file = join(dir, 'async-ud.otlp');
    try {
      const sdk = initOtlpMmap({
        path: file,
        preset: 'light',
        observableIntervalMs: 0,
        metricsFlushIntervalMs: 2,
      });
      const meter = sdk.meterProvider.getMeter('async.test');

      const intSeq = [10, 14, 9, 9, -3];
      let intIdx = 0;
      const intUpDown = meter.createObservableUpDownCounter('test.obs.int_updown', {
        valueType: ValueType.INT,
      });
      intUpDown.addCallback((res) => {
        if (intIdx < intSeq.length) res.observe(intSeq[intIdx++]);
      });

      const floatSeq = [10.0, 14.5, 9.25, 9.25, Number.NaN, Number.NEGATIVE_INFINITY, -2.0];
      let floatIdx = 0;
      const floatUpDown = meter.createObservableUpDownCounter('test.obs.float_updown', {
        valueType: ValueType.DOUBLE,
      });
      floatUpDown.addCallback((res) => {
        if (floatIdx < floatSeq.length) res.observe(floatSeq[floatIdx++]);
      });

      for (let i = 0; i < floatSeq.length; i++) {
        await sdk.meterProvider.forceFlush();
      }
      await sdk.shutdown();

      const { byName } = drainRowsByMetricName(file);
      const intDeltas = (byName.get('test.obs.int_updown') ?? []).map((r) => r.value);
      assert.deepEqual(intDeltas, [10, 4, -5, 0, -12]);
      assert.equal(
        intDeltas.reduce((a, b) => a + b, 0),
        -3,
      );

      const floatDeltas = (byName.get('test.obs.float_updown') ?? []).map((r) => r.value);
      assert.deepEqual(floatDeltas, [10.0, 4.5, -5.25, 0.0, -11.25]);
      assert.equal(
        floatDeltas.reduce((a, b) => a + b, 0),
        -2.0,
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('tracks multi-attribute series independently across batch callbacks and preserves raw Gauges', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-async-batch-'));
    const file = join(dir, 'async-batch.otlp');
    try {
      const sdk = initOtlpMmap({
        path: file,
        preset: 'light',
        observableIntervalMs: 0,
        metricsFlushIntervalMs: 2,
      });
      const meter = sdk.meterProvider.getMeter('async.batch');

      const obsCnt = meter.createObservableCounter('batch.counter', { valueType: ValueType.INT });
      const obsUD = meter.createObservableUpDownCounter('batch.updown', {
        valueType: ValueType.INT,
      });
      const obsGauge = meter.createObservableGauge('batch.gauge', { valueType: ValueType.DOUBLE });

      let step = 0;
      const batchCb = (res) => {
        if (step === 0) {
          res.observe(obsCnt, 100, { pool: 'a' });
          res.observe(obsCnt, 50, { pool: 'b' });
          res.observe(obsUD, 10, { pool: 'a' });
          res.observe(obsUD, 20, { pool: 'b' });
          res.observe(obsGauge, 10.5, { pool: 'a' });
        } else if (step === 1) {
          res.observe(obsCnt, 100, { pool: 'a' });
          res.observe(obsCnt, 75, { pool: 'b' });
          res.observe(obsUD, 14, { pool: 'a' });
          res.observe(obsUD, 15, { pool: 'b' });
          res.observe(obsGauge, 14.5, { pool: 'a' });
        } else if (step === 2) {
          res.observe(obsCnt, 120, { pool: 'a' });
          res.observe(obsCnt, 70, { pool: 'b' }); // monotonic regression -> rejected
          res.observe(obsUD, 9, { pool: 'a' });
          res.observe(obsUD, 15, { pool: 'b' });
          res.observe(obsGauge, 9.25, { pool: 'a' });
        }
        step++;
      };
      meter.addBatchObservableCallback(batchCb, [obsCnt, obsUD, obsGauge]);

      await sdk.meterProvider.forceFlush();
      await sdk.meterProvider.forceFlush();
      await sdk.meterProvider.forceFlush();
      meter.removeBatchObservableCallback(batchCb, [obsCnt, obsUD, obsGauge]);
      await sdk.shutdown();

      const { byName } = drainRowsByMetricName(file);
      const sumByPool = (name) => {
        const totals = {};
        for (const r of byName.get(name) ?? []) {
          const p = r.attrs.pool;
          totals[p] = (totals[p] ?? 0) + r.value;
        }
        return totals;
      };

      assert.deepEqual(sumByPool('batch.counter'), { a: 120, b: 75 });
      assert.deepEqual(sumByPool('batch.updown'), { a: 9, b: 15 });

      // ObservableGauge MUST report raw last values unchanged!
      assert.deepEqual(
        (byName.get('batch.gauge') ?? []).map((r) => r.value),
        [10.5, 14.5, 9.25],
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('enforces bounded tracked series cap (N-07) and no-throw on hostile attributes', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-async-cap-'));
    const file = join(dir, 'async-cap.otlp');
    try {
      const sdk = initOtlpMmap({
        path: file,
        preset: 'standard',
        observableIntervalMs: 0,
        metricsFlushIntervalMs: 2,
        maxAttrSetCache: 64,
      });
      const meter = sdk.meterProvider.getMeter('async.cap');
      const obsCnt = meter.createObservableCounter('test.obs.bounded', {
        valueType: ValueType.INT,
      });

      const overflow = 50;
      const total = 4096 + overflow;
      let ran = false;
      obsCnt.addCallback((res) => {
        if (ran) return;
        ran = true;
        // Hostile cyclic array attribute must drop cleanly without throwing (N-07)
        const cyclic = [];
        cyclic.push(cyclic);
        res.observe(1, { bad: cyclic });

        for (let i = 0; i < total; i++) {
          res.observe(1, { series: `s-${i}` });
          if ((i & 255) === 255) {
            sdk.client.writer.flushMetrics();
            native.drainMmapFile(file, true);
          }
        }
      });

      await sdk.meterProvider.forceFlush();
      const stats = sdk.client.writer.getStats();
      assert.ok(
        stats.laneDroppedFrames[0] >= BigInt(overflow + 1),
        `expected >= ${overflow + 1} dropped metric frames, got ${stats.laneDroppedFrames[0]}`,
      );
      await sdk.shutdown();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('sets IS_ASYNCHRONOUS (0x04) on all async instruments and rejects unknown aggFlags', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-async-flags-'));
    const file = join(dir, 'async-flags.otlp');
    try {
      const sdk = initOtlpMmap({
        path: file,
        preset: 'standard',
        observableIntervalMs: 0,
      });
      const meter = sdk.meterProvider.getMeter('async.flags');

      meter.createCounter('sync.counter', { valueType: ValueType.INT });
      meter.createUpDownCounter('sync.updown', { valueType: ValueType.INT });
      meter.createGauge('sync.gauge', { valueType: ValueType.INT });
      meter.createHistogram('sync.hist', { valueType: ValueType.DOUBLE });

      meter.createObservableCounter('async.counter', { valueType: ValueType.INT });
      meter.createObservableUpDownCounter('async.updown', { valueType: ValueType.INT });
      meter.createObservableGauge('async.gauge', { valueType: ValueType.INT });

      await sdk.shutdown();

      const snap = native.drainMmapFile(file, true);
      const strings = new Map(
        snap.dictEntries.filter((e) => e.kind === DictKind.STRING).map((e) => [e.ref, e.value]),
      );
      const byName = new Map(
        snap.dictEntries
          .filter((e) => e.kind === DictKind.METRIC_REF)
          .map((e) => [strings.get(e.nameRef), e]),
      );

      assert.equal(byName.get('sync.counter')?.aggFlags, AggFlags.IS_MONOTONIC);
      assert.equal(byName.get('sync.counter')?.isAsync, false);
      assert.equal(byName.get('sync.updown')?.aggFlags, 0);
      assert.equal(byName.get('sync.updown')?.isAsync, false);
      assert.equal(byName.get('sync.gauge')?.aggFlags, 0);
      assert.equal(byName.get('sync.gauge')?.isAsync, false);
      assert.equal(byName.get('sync.hist')?.aggFlags, 0);
      assert.equal(byName.get('sync.hist')?.isAsync, false);

      assert.equal(
        byName.get('async.counter')?.aggFlags,
        AggFlags.IS_MONOTONIC | AggFlags.IS_ASYNCHRONOUS,
      );
      assert.equal(byName.get('async.counter')?.isAsync, true);
      assert.equal(byName.get('async.updown')?.aggFlags, AggFlags.IS_ASYNCHRONOUS);
      assert.equal(byName.get('async.updown')?.isAsync, true);
      assert.equal(byName.get('async.gauge')?.aggFlags, AggFlags.IS_ASYNCHRONOUS);
      assert.equal(byName.get('async.gauge')?.isAsync, true);

      // Unknown aggFlags bit 0x08 must still be rejected cleanly.
      assert.throws(() =>
        native.encodeDictEntry({
          kind: DictKind.METRIC_REF,
          scopeRef: 64,
          nameRef: 64,
          aggKind: AggKind.SUM,
          temporality: Temporality.CUMULATIVE,
          aggFlags: 0x08,
        }),
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
