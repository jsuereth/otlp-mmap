import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, it } from 'node:test';
import { TraceFlags, ValueType } from '@opentelemetry/api';
import { SeverityNumber } from '@opentelemetry/api-logs';
import { CodecId, DictKind, initOtlpMmap, native, SpanEventKind } from '../dist/index.js';

async function withTempDir(fn) {
  const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-empty-keys-'));
  try {
    return await fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

function buildStringTable(entries) {
  const strings = new Map();
  for (const e of entries) {
    if (e.kind === DictKind.STRING) {
      strings.set(e.ref, e.value);
    }
  }
  return strings;
}

function resolveAttrs(attrs, strings) {
  const out = {};
  for (const a of attrs ?? []) {
    const k = a.keyRef === 0 ? '' : (strings.get(a.keyRef) ?? '');
    out[k] = a.value;
  }
  return out;
}

describe('Issue #207: Drop empty attribute keys ("") and preserve empty values across all signals', () => {
  it('drops "" keys without dropping valid ("k", "") values or nested KvList body keys', async () =>
    withTempDir(async (dir) => {
      const file = join(dir, 'empty-keys.otlp');
      const sdk = initOtlpMmap({
        path: file,
        preset: 'edge',
        observableIntervalMs: 0,
        resource: {
          serviceName: 'node-empty-keys',
          attributes: {
            '': 'drop-res',
            'res.empty_val': '',
          },
        },
      });

      // 1. Traces: StartSpan (primitive fast path & array C++ fallback), setAttribute,
      //    setAttributes (primitive & array), addEvent, addLink
      const tracer = sdk.tracerProvider.getTracer('scope.trace', '1.0.0');
      const linkCtx = {
        traceId: '0102030405060708090a0b0c0d0e0f10',
        spanId: '1112131415161718',
        traceFlags: TraceFlags.SAMPLED,
        isRemote: false,
      };
      const span = tracer.startSpan('op.empty_keys', {
        attributes: {
          '': 'drop-start',
          'start.empty_val': '',
        },
        links: [
          {
            context: linkCtx,
            attributes: {
              '': 'drop-link',
              'link.empty_val': '',
            },
          },
        ],
      });
      span.setAttribute('', 'drop-single');
      span.setAttribute('single.empty_val', '');
      span.setAttributes({ '': 'drop-only' });
      span.setAttributes({ '': 'drop-batch', 'batch.empty_val': '' });
      // Array value forces C++ encode_js_attrs_direct fallback path:
      span.setAttributes({ '': 'drop-cpp-fallback', 'arr.key': ['a', ''] });
      span.addEvent('ev', { '': 'drop-event', 'ev.empty_val': '' });
      span.end();

      // 2. Metrics: sync counter (empty-key-only, mixed primitive, array/inline) + async observable
      const meter = sdk.meterProvider.getMeter('scope.meter', '1.0.0');
      const counter = meter.createCounter('node.empty.counter', { valueType: ValueType.INT });
      counter.add(3, { '': 'drop-only' });
      counter.add(5, { '': 'drop-metric', 'metric.empty_val': '' });

      const obsCounter = meter.createObservableCounter('node.empty.async', {
        valueType: ValueType.INT,
      });
      obsCounter.addCallback((res) => {
        res.observe(7, { '': 'drop-async', 'async.empty_val': '' });
      });

      // 3. Logs: Scope attributes, top-level attrs (fast & C++ fallback), nested object body
      const logger = sdk.loggerProvider.getLogger('scope.log', '1.0.0', {
        attributes: { '': 'drop-scope', 'scope.empty_val': '' },
      });
      logger.emit({
        severityNumber: SeverityNumber.INFO,
        severityText: 'INFO',
        body: { '': 'nested-empty-key-ok', inner: '' },
        attributes: { '': 'drop-log', 'log.empty_val': '' },
      });

      await sdk.shutdown();

      const snap = native.drainMmapFile(file, true);
      const dictEntries = snap.dictEntries;
      const strings = buildStringTable(dictEntries);
      const byOffset = new Map(dictEntries.map((e) => [e.ref, e]));

      // Verify Resource
      const resEntry = byOffset.get(sdk.client.resourceRef);
      assert.ok(resEntry && resEntry.kind === DictKind.RESOURCE);
      const resAttrs = resolveAttrs(resEntry.attributes, strings);
      assert.equal('' in resAttrs, false);
      assert.equal(resAttrs['res.empty_val'], '');
      assert.equal(resEntry.droppedAttributesCount, 0);

      // Verify Traces
      const traceEvents = snap.tracesFrames.map((f) => native.decodeSpanEventFrame(f.rawFrame));
      const startEv = traceEvents.find((e) => e.eventKind === SpanEventKind.START_SPAN);
      assert.ok(startEv);
      assert.deepEqual(resolveAttrs(startEv.attributes, strings), { 'start.empty_val': '' });
      assert.equal(startEv.droppedAttributesCount ?? 0, 0);

      const updateEvs = traceEvents.filter((e) => e.eventKind === SpanEventKind.UPDATE_ATTRIBUTES);
      const mergedUpdates = {};
      for (const ue of updateEvs) {
        const resolved = resolveAttrs(ue.attributes, strings);
        assert.equal('' in resolved, false);
        assert.equal(ue.droppedAttributesCount ?? 0, 0);
        Object.assign(mergedUpdates, resolved);
      }
      assert.deepEqual(mergedUpdates, {
        'single.empty_val': '',
        'batch.empty_val': '',
        'arr.key': ['a', ''],
      });

      const addEv = traceEvents.find((e) => e.eventKind === SpanEventKind.ADD_EVENT);
      assert.ok(addEv);
      assert.deepEqual(resolveAttrs(addEv.attributes, strings), { 'ev.empty_val': '' });
      assert.equal(addEv.droppedAttributesCount ?? 0, 0);

      const linkEv = traceEvents.find((e) => e.eventKind === SpanEventKind.ADD_LINK);
      assert.ok(linkEv && linkEv.links.length === 1);
      assert.deepEqual(resolveAttrs(linkEv.links[0].attributes, strings), { 'link.empty_val': '' });
      assert.equal(linkEv.links[0].droppedAttributesCount ?? 0, 0);

      // Verify Metrics
      const metricRows = [];
      for (const f of snap.metricsFrames) {
        if (f.codecId === CodecId.COLUMNAR_SOA) {
          metricRows.push(...native.decodeSoaMetricsFrame(f.rawFrame));
        } else {
          metricRows.push(native.decodeMeasurementFrame(f.rawFrame));
        }
      }
      assert.equal(metricRows.length, 3);
      assert.equal(metricRows[0].attrSetRef ?? 0, 0);
      assert.deepEqual(resolveAttrs(metricRows[0].attributes, strings), {});

      const aset1 = byOffset.get(metricRows[1].attrSetRef);
      assert.ok(aset1 && aset1.kind === DictKind.ATTRIBUTE_SET);
      assert.deepEqual(resolveAttrs(aset1.attributes, strings), { 'metric.empty_val': '' });

      const aset2 = byOffset.get(metricRows[2].attrSetRef);
      assert.ok(aset2 && aset2.kind === DictKind.ATTRIBUTE_SET);
      assert.deepEqual(resolveAttrs(aset2.attributes, strings), { 'async.empty_val': '' });

      // Verify Logs + Scope + nested object body
      assert.equal(snap.logsFrames.length, 1);
      const logEv = native.decodeLogEventFrame(snap.logsFrames[0].rawFrame);
      assert.deepEqual(resolveAttrs(logEv.attributes, strings), { 'log.empty_val': '' });
      assert.equal(logEv.droppedAttributesCount ?? 0, 0);

      const logScope = byOffset.get(logEv.scopeRef);
      assert.ok(logScope && logScope.kind === DictKind.SCOPE);
      assert.deepEqual(resolveAttrs(logScope.attributes, strings), { 'scope.empty_val': '' });

      // Nested KvList body MUST preserve "" key
      assert.ok(logEv.body && Array.isArray(logEv.body));
      const bodyMap = resolveAttrs(logEv.body, strings);
      assert.deepEqual(bodyMap, { '': 'nested-empty-key-ok', inner: '' });
    }));
});
