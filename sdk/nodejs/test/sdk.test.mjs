import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, it } from 'node:test';
import { Worker } from 'node:worker_threads';
import {
  context as otelContext,
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
  trace as otelTrace,
  TraceFlags,
  ValueType,
} from '@opentelemetry/api';
import { SeverityNumber } from '@opentelemetry/api-logs';
import {
  AggFlags,
  AggKind,
  CodecId,
  DictKind,
  FeatureFlags,
  initOtlpMmap,
  native,
  OverflowConfig,
  ProducerState,
  SignalKind,
  SpanEventKind,
  Temporality,
  WriteStatus,
} from '../dist/index.js';

function withTempDir(fn) {
  const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-sdk-'));
  try {
    return fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

describe('OTLP-MMAP v2 Protocol Coverage, Security Bounds & Concurrency', () => {
  it('supports all 5 MetricRef aggregation kinds + memoized start_time_unix_nano', () => {
    const startTs = 1_700_000_123_000_000_000n;
    const entries = [
      {
        kind: DictKind.METRIC_REF,
        scopeRef: 256,
        nameRef: 128,
        aggKind: AggKind.GAUGE,
        temporality: Temporality.UNSPECIFIED,
        startTimeUnixNano: startTs,
      },
      {
        kind: DictKind.METRIC_REF,
        scopeRef: 256,
        nameRef: 128,
        aggKind: AggKind.SUM,
        temporality: Temporality.DELTA,
        aggFlags: AggFlags.IS_MONOTONIC,
      },
      {
        kind: DictKind.METRIC_REF,
        scopeRef: 256,
        nameRef: 128,
        aggKind: AggKind.EXPLICIT_HISTOGRAM,
        temporality: Temporality.CUMULATIVE,
        aggFlags: AggFlags.NO_MIN_MAX,
        boundaries: [0, 10, 50, 100, 500],
      },
      {
        kind: DictKind.METRIC_REF,
        scopeRef: 256,
        nameRef: 128,
        aggKind: AggKind.EXPONENTIAL_HISTOGRAM,
        temporality: Temporality.CUMULATIVE,
        maxBuckets: 160,
        maxScale: 20,
        zeroThreshold: 1e-6,
      },
      {
        kind: DictKind.METRIC_REF,
        scopeRef: 256,
        nameRef: 128,
        aggKind: AggKind.SUMMARY,
        temporality: Temporality.CUMULATIVE,
        quantiles: [0.5, 0.9, 0.99],
      },
    ];

    for (const entry of entries) {
      const buf = native.encodeDictEntry(entry);
      const dec = native.decodeDictEntry(buf);
      assert.equal(dec.kind, DictKind.METRIC_REF);
      assert.equal(dec.aggKind, entry.aggKind);
      assert.equal(dec.temporality, entry.temporality);
      if (entry.startTimeUnixNano !== undefined) {
        assert.equal(dec.startTimeUnixNano, entry.startTimeUnixNano);
      }
      if (entry.boundaries) assert.deepEqual(dec.boundaries, entry.boundaries);
      if (entry.maxBuckets) {
        assert.equal(dec.maxBuckets, entry.maxBuckets);
        assert.equal(dec.maxScale, entry.maxScale);
        assert.equal(dec.zeroThreshold, entry.zeroThreshold);
      }
      if (entry.quantiles) assert.deepEqual(dec.quantiles, entry.quantiles);
    }
  });

  it('supports all 7 SpanEvent kinds round-trip', () => {
    const tid = native.generateTraceId();
    const sid = native.generateSpanId();
    const pid = native.generateSpanId();
    const events = [
      {
        eventKind: SpanEventKind.START_SPAN,
        scopeRef: 64,
        traceId: tid,
        spanId: sid,
        timestampNs: 1000n,
        spanKind: 2,
        flags: 1,
        parentSpanId: pid,
        traceState: 'rojo=00f067aa0ba902b7',
        droppedAttributesCount: 2,
        name: 'op.start',
        attributes: [{ keyRef: 64, value: 'v1' }],
      },
      {
        eventKind: SpanEventKind.CHANGE_SPAN_NAME,
        scopeRef: 64,
        traceId: tid,
        spanId: sid,
        timestampNs: 0n,
        name: 'op.renamed',
      },
      {
        eventKind: SpanEventKind.UPDATE_ATTRIBUTES,
        scopeRef: 64,
        traceId: tid,
        spanId: sid,
        timestampNs: 0n,
        droppedAttributesCount: 1,
        attributes: [{ keyRef: 64, value: 999999999999n }],
      },
      {
        eventKind: SpanEventKind.ADD_LINK,
        scopeRef: 64,
        traceId: tid,
        spanId: sid,
        timestampNs: 0n,
        links: [
          {
            traceId: tid,
            spanId: pid,
            flags: 1,
            droppedAttributesCount: 0,
            traceState: 'congo=t61rcWkgMzE',
            attributes: [{ keyRef: 64, value: true }],
          },
        ],
      },
      {
        eventKind: SpanEventKind.SET_STATUS,
        scopeRef: 64,
        traceId: tid,
        spanId: sid,
        timestampNs: 0n,
        statusCode: 2,
        statusMessage: 'timeout',
      },
      {
        eventKind: SpanEventKind.ADD_EVENT,
        scopeRef: 64,
        traceId: tid,
        spanId: sid,
        timestampNs: 2000n,
        droppedAttributesCount: 3,
        name: 'cache.miss',
        attributes: [{ keyRef: 64, value: 3.14 }],
      },
      {
        eventKind: SpanEventKind.END_SPAN,
        scopeRef: 64,
        traceId: tid,
        spanId: sid,
        timestampNs: 3000n,
        statusCode: 2,
        statusMessage: 'failed',
        endDroppedCounts: { attributes: 1, events: 2, links: 3 },
      },
    ];

    for (const ev of events) {
      const buf = native.encodeSpanEventFrame(ev);
      const dec = native.decodeSpanEventFrame(buf);
      assert.equal(dec.eventKind, ev.eventKind);
      assert.deepEqual(dec.traceId, tid);
      assert.deepEqual(dec.spanId, sid);
      if (ev.name !== undefined) assert.equal(dec.name, ev.name);
      if (ev.statusMessage !== undefined) assert.equal(dec.statusMessage, ev.statusMessage);
      if (ev.links) {
        assert.equal(dec.links.length, 1);
        assert.equal(dec.links[0].traceState, 'congo=t61rcWkgMzE');
      }
      if (ev.endDroppedCounts) {
        assert.deepEqual(dec.endDroppedCounts, ev.endDroppedCounts);
      }
    }
  });

  it('enforces TLV recursion depth cap of 64 (depth 64 passes, depth 65 fails)', () => {
    // Nesting 64 levels of array: root (depth 0) -> ... -> inner array at depth 63 -> primitive at depth 64
    let ok = 'leaf';
    for (let i = 0; i < 64; i++) ok = [ok];
    const encoded = native.encodeLogEventFrame({
      severityNumber: 9,
      scopeRef: 64,
      timeUnixNano: 100n,
      body: ok,
    });
    const decoded = native.decodeLogEventFrame(encoded);
    let cursor = decoded.body;
    for (let i = 0; i < 64; i++) {
      assert.ok(Array.isArray(cursor));
      cursor = cursor[0];
    }
    assert.equal(cursor, 'leaf');

    // Nesting 65 levels MUST throw ProtocolError
    let tooDeep = [ok];
    assert.throws(() => {
      native.encodeLogEventFrame({
        severityNumber: 9,
        scopeRef: 64,
        timeUnixNano: 100n,
        body: tooDeep,
      });
    }, /depth exceeds 64/);
  });

  it('enforces hard security boundary: oversize frames drop cleanly with zero dictionary spill', () =>
    withTempDir((dir) => {
      const file = join(dir, 'security.otlp');
      const writer = new native.MmapWriter({
        path: file,
        preset: 'minimal', // maxFrameSize = 512
      });
      const dictBefore = writer.getStats().dictEnd;

      // 600 B payload > 512 B maxFrameSize -> MessageTooLarge, zero dict growth!
      const bigPayload = Buffer.alloc(600, 0x41);
      const st = writer.writeRawPayload(2, CodecId.COMPACT_BINARY, SignalKind.LOGS, bigPayload);
      assert.equal(st, WriteStatus.MessageTooLarge);

      const stats = writer.getStats();
      assert.equal(stats.droppedFrames, 1n);
      assert.equal(stats.droppedBytes, 600n);
      assert.equal(stats.laneDroppedFrames[2], 1n);
      assert.equal(stats.dictEnd, dictBefore, 'oversize frame MUST NOT spill into dictionary');

      writer.shutdown();
    }));

  it('handles exhaustive prefix truncation on all decoders with zero crashes', () => {
    const samples = [
      {
        fn: native.decodeFileHeader,
        buf: native.encodeFileHeader({ dictOffset: 13312, fileGeneration: 1n }),
      },
      {
        fn: native.decodeLaneDescriptor,
        buf: native.encodeLaneDescriptor({
          signalKind: 1,
          mpscOffset: 448,
          mpscCapacity: 4096,
          maxFrameSize: 512,
          defaultCodec: 1,
        }),
      },
      {
        fn: native.decodeDictEntry,
        buf: native.encodeDictEntry({
          kind: DictKind.RESOURCE,
          attributes: [{ keyRef: 64, value: 'svc' }],
        }),
      },
      {
        fn: native.decodeMeasurementFrame,
        buf: native.encodeMeasurementFrame({
          metricRef: 64,
          timeUnixNano: 100n,
          value: 5n,
          attributes: [{ keyRef: 64, value: 'a' }],
        }),
      },
      {
        fn: native.decodeSpanEventFrame,
        buf: native.encodeSpanEventFrame({
          eventKind: SpanEventKind.START_SPAN,
          scopeRef: 64,
          traceId: native.generateTraceId(),
          spanId: native.generateSpanId(),
          name: 'span',
        }),
      },
      {
        fn: native.decodeLogEventFrame,
        buf: native.encodeLogEventFrame({
          severityNumber: 9,
          scopeRef: 64,
          timeUnixNano: 100n,
          severityText: 'INFO',
          body: { nested: [1, 'x', true] },
        }),
      },
      {
        fn: native.decodeSoaMetricsFrame,
        buf: native.encodeSoaMetricsFrame([
          {
            metricRef: 64,
            timeUnixNano: 100n,
            value: 1n,
            attributes: [{ keyRef: 64, value: 'v' }],
          },
        ]),
      },
    ];

    for (const { fn, buf } of samples) {
      for (let cut = 0; cut < buf.length - 7; cut++) {
        // Every prefix shorter than frame_len / header must either throw cleanly or succeed if cut is in trailing pad
        try {
          fn(buf.subarray(0, cut));
        } catch (err) {
          assert.ok(err instanceof Error);
        }
      }
    }
  });

  it('spills from full SPSC shard to MPSC overflow shard without drops', () =>
    withTempDir((dir) => {
      const file = join(dir, 'spill.otlp');
      // 1 SPSC shard of 4 KiB + 1 MPSC overflow of 8 KiB
      const writer = new native.MmapWriter({
        path: file,
        featureFlags: FeatureFlags.HAS_FUTEX_WAKEUP,
        lanes: [
          { numSpscShards: 1, spscShardCapacity: 4096, mpscCapacity: 8192, maxFrameSize: 512, defaultCodec: 1 },
          { numSpscShards: 1, spscShardCapacity: 4096, mpscCapacity: 8192, maxFrameSize: 512, defaultCodec: 1 },
          { numSpscShards: 1, spscShardCapacity: 4096, mpscCapacity: 8192, maxFrameSize: 512, defaultCodec: 1 },
        ],
      });
      const scopeRef = writer.internScope({ name: 'spill.test' });
      // Each log frame is ~56 B; 100 frames (~5600 B) > 4096 B SPSC -> MUST spill into MPSC!
      let okCount = 0;
      for (let i = 0; i < 100; i++) {
        const st = writer.writeLogEvent({
          severityNumber: 9,
          scopeRef,
          timeUnixNano: BigInt(1000 + i),
          body: `msg-${i}`,
        });
        if (st === WriteStatus.Ok) okCount++;
      }
      assert.equal(okCount, 100);
      assert.equal(writer.getStats().droppedFrames, 0n);
      writer.shutdown();

      const snap = native.drainMmapFile(file, true);
      assert.equal(snap.logsFrames.length, 100);
    }));

  it('supports concurrent worker_threads attaching and writing via SPSC + MPSC overflow', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-mt-'));
    const file = join(dir, 'workers.otlp');
    try {
      // 1 SPSC shard so main takes shard 0 and all 3 worker_threads contend on MPSC overflow!
      const writer = new native.MmapWriter({
        path: file,
        lanes: [
          { numSpscShards: 1, spscShardCapacity: 65536, mpscCapacity: 262144, maxFrameSize: 4096, defaultCodec: 2 },
          { numSpscShards: 1, spscShardCapacity: 65536, mpscCapacity: 262144, maxFrameSize: 4096, defaultCodec: 1 },
          { numSpscShards: 1, spscShardCapacity: 65536, mpscCapacity: 262144, maxFrameSize: 4096, defaultCodec: 1 },
        ],
      });
      const scopeRef = writer.internScope({ name: 'mt.test' });
      const workerCode = `
        import { workerData, parentPort } from 'node:worker_threads';
        import { native } from '${new URL('../dist/index.js', import.meta.url).href}';
        const w = new native.MmapWriter({ path: workerData.file, attach: true });
        for (let i = 0; i < workerData.count; i++) {
          const st = w.writeLogEvent({
            severityNumber: 9,
            scopeRef: workerData.scopeRef,
            timeUnixNano: BigInt(workerData.id * 10000 + i),
            body: 'worker-' + workerData.id + '-' + i,
          });
          if (st !== 0) throw new Error('Unexpected status: ' + st);
        }
        w.shutdown();
        parentPort.postMessage('ok');
      `;
      const workers = [1, 2, 3].map(
        (id) =>
          new Promise((resolve, reject) => {
            const w = new Worker(workerCode, {
              eval: true,
              workerData: { file, scopeRef, id, count: 100 },
            });
            w.on('message', resolve);
            w.on('error', reject);
          }),
      );
      await Promise.all(workers);

      // Main thread writes 100 logs on its SPSC shard too
      for (let i = 0; i < 100; i++) {
        assert.equal(
          writer.writeLogEvent({
            severityNumber: 9,
            scopeRef,
            timeUnixNano: BigInt(i),
            body: `main-${i}`,
          }),
          WriteStatus.Ok,
        );
      }
      writer.shutdown();

      const snap = native.drainMmapFile(file, true);
      assert.equal(snap.logsFrames.length, 400);
      assert.equal(snap.header.droppedFrames, 0n);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('fires wakeup protocol (wait_state 1->0, wake_epoch++) when collector sleeps', () =>
    withTempDir((dir) => {
      const file = join(dir, 'wakeup.otlp');
      const writer = new native.MmapWriter({
        path: file,
        preset: 'minimal',
        featureFlags: FeatureFlags.HAS_FUTEX_WAKEUP,
      });
      const scopeRef = writer.internScope({ name: 'wake.test' });
      // Simulate collector entering SLEEPING (1)
      native.setWaitState(file, 1);
      assert.equal(
        writer.writeLogEvent({
          severityNumber: 9,
          scopeRef,
          timeUnixNano: 100n,
          body: 'wake!',
        }),
        WriteStatus.Ok,
      );
      const st = writer.getStats();
      assert.ok(st.wakeEpoch >= 1, `expected wakeEpoch >= 1, got ${st.wakeEpoch}`);
      const snap = native.drainMmapFile(file, false);
      assert.equal(snap.header.waitState, 0);
      writer.shutdown();
    }));

  it('implements full OpenTelemetry API (TracerProvider, MeterProvider, LoggerProvider) end-to-end', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-otel-'));
    const file = join(dir, 'otel.otlp');
    try {
      const sdk = initOtlpMmap({
        path: file,
        preset: 'light',
        resource: {
          serviceName: 'test-nodejs-svc',
          attributes: { 'deployment.environment': 'test' },
        },
        metricsFlushIntervalMs: 2,
      });

      // 1. Tracing with parent-child context propagation, events, links, status
      const tracer = sdk.tracerProvider.getTracer('test.tracer', '1.0.0');
      const rootSpan = tracer.startSpan('root-op', {
        kind: SpanKind.SERVER,
        attributes: { 'http.method': 'GET' },
      });
      const rootCtx = otelTrace.setSpan(otelContext.active(), rootSpan);
      const childSpan = tracer.startSpan(
        'child-op',
        {
          kind: SpanKind.CLIENT,
          links: [{ context: rootSpan.spanContext(), attributes: { 'link.role': 'cause' } }],
        },
        rootCtx,
      );
      childSpan.setAttribute('db.system', 'postgres');
      childSpan.updateName('child-op-v2');
      childSpan.addEvent('query.done', { rows: 42 });
      childSpan.setStatus({ code: SpanStatusCode.OK });
      childSpan.end();

      // 2. Logging correlated with rootSpan context
      const logger = sdk.loggerProvider.getLogger('test.logger', '1.0.0');
      logger.emit({
        eventName: 'demo.log',
        severityNumber: SeverityNumber.INFO,
        severityText: 'INFO',
        body: 'hello otel',
        attributes: { 'demo.lang': 'nodejs', 'nested.obj': { a: 1, b: [2, 3] } },
        context: rootCtx,
      });

      // 3. Metrics (Counter, UpDownCounter, Gauge, Histogram, ObservableGauge)
      const meter = sdk.meterProvider.getMeter('test.meter', '1.0.0');
      const counter = meter.createCounter('demo.requests', {
        unit: '{req}',
        valueType: ValueType.INT,
      });
      const upDown = meter.createUpDownCounter('demo.inflight', { valueType: ValueType.INT });
      const gauge = meter.createGauge('demo.cpu', { valueType: ValueType.DOUBLE });
      const hist = meter.createHistogram('demo.latency_ms', {
        unit: 'ms',
        valueType: ValueType.DOUBLE,
      });
      const obsGauge = meter.createObservableGauge('demo.mem_bytes', { valueType: ValueType.INT });
      obsGauge.addCallback((res) => {
        res.observe(1048576, { pool: 'heap' });
      });

      for (let i = 0; i < 10; i++) {
        counter.add(1, { 'http.method': 'GET' }, rootCtx);
        hist.record(1.5 + i, { 'http.method': 'GET' });
      }
      upDown.add(-2, { queue: 'main' });
      gauge.record(0.75, { core: 0 });

      rootSpan.setStatus({ code: SpanStatusCode.OK });
      rootSpan.end();

      await sdk.shutdown();

      // Verify drained mmap file contents!
      const snap = native.drainMmapFile(file, true);
      assert.equal(snap.header.producerState, ProducerState.CLOSED);
      assert.equal(snap.header.droppedFrames, 0n);

      // Traces: root StartSpan + EndSpan(OK) (2), child StartSpan + AddLink + UpdateAttrs + ChangeName + AddEvent + EndSpan(OK) (6) = 8
      // (StatusCode.OK is coalesced into EndSpan on the happy path; StatusCode.ERROR emits SetStatus immediately)
      assert.equal(snap.tracesFrames.length, 8);
      const startChild = native.decodeSpanEventFrame(snap.tracesFrames[1].rawFrame);
      assert.equal(startChild.eventKind, SpanEventKind.START_SPAN);
      assert.equal(startChild.spanKind, 3); // CLIENT = 3 on OTLP wire!
      assert.equal(startChild.traceId.toString('hex'), rootSpan.spanContext().traceId);
      assert.equal(startChild.parentSpanId.toString('hex'), rootSpan.spanContext().spanId);
      const endChild = native.decodeSpanEventFrame(snap.tracesFrames[6].rawFrame);
      assert.equal(endChild.eventKind, SpanEventKind.END_SPAN);
      assert.equal(endChild.statusCode, SpanStatusCode.OK);
      const endRoot = native.decodeSpanEventFrame(snap.tracesFrames[7].rawFrame);
      assert.equal(endRoot.eventKind, SpanEventKind.END_SPAN);
      assert.equal(endRoot.statusCode, SpanStatusCode.OK);

      // Logs: 1 correlated log event
      assert.equal(snap.logsFrames.length, 1);
      const logDec = native.decodeLogEventFrame(snap.logsFrames[0].rawFrame);
      assert.equal(logDec.severityNumber, 9);
      assert.equal(logDec.body, 'hello otel');
      assert.equal(logDec.spanContext.traceId.toString('hex'), rootSpan.spanContext().traceId);

      // Metrics: 10 counter + 10 hist + 1 upDown + 1 gauge + 1 observable = 23 metric rows (Codec 0x02 SoA!)
      assert.ok(snap.metricsFrames.length >= 1);
      let totalMetricRows = 0;
      for (const f of snap.metricsFrames) {
        assert.equal(f.codecId, CodecId.COLUMNAR_SOA);
        const rows = native.decodeSoaMetricsFrame(f.rawFrame);
        totalMetricRows += rows.length;
      }
      assert.equal(totalMetricRows, 23);

      // Resource has service.name = "test-nodejs-svc"
      const strings = new Map(
        snap.dictEntries.filter((e) => e.kind === DictKind.STRING).map((e) => [e.ref, e.value]),
      );
      const resEntry = snap.dictEntries.find((e) => e.kind === DictKind.RESOURCE);
      assert.ok(resEntry);
      const svcAttr = resEntry.attributes.find((a) => strings.get(a.keyRef) === 'service.name');
      assert.equal(svcAttr?.value, 'test-nodejs-svc');
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('grows Dictionary v2 dynamically past initialDictCapacity via ftruncate + remap', () =>
    withTempDir((dir) => {
      const file = join(dir, 'dictgrow.otlp');
      const writer = new native.MmapWriter({
        path: file,
        preset: 'minimal',
        initialDictCapacity: 4096,
        maxDictBytes: 1024 * 1024,
      });
      const refs = [];
      for (let i = 0; i < 300; i++) {
        refs.push(writer.internString(`dynamic.dictionary.key.number.${i.toString().padStart(4, '0')}`));
      }
      const st = writer.getStats();
      assert.ok(st.dictEnd > 4096n, `expected dictEnd > 4096, got ${st.dictEnd}`);
      assert.ok(st.dictCapacity >= st.dictEnd);
      assert.equal(st.dictEntries, 300n);
      writer.shutdown();

      const snap = native.drainMmapFile(file, false);
      assert.equal(snap.dictEntries.length, 300);
      assert.equal(snap.dictEntries[299].ref, refs[299]);
      assert.equal(snap.dictEntries[299].value, 'dynamic.dictionary.key.number.0299');
    }));

  it('handles multi-lap ring wraparound + MPSC L1-hot batch zeroing cleanly', () =>
    withTempDir((dir) => {
      const file = join(dir, 'wrap.otlp');
      const writer = new native.MmapWriter({
        path: file,
        preset: 'minimal', // S=0, 4 KiB MPSC per lane
      });
      const scopeRef = writer.internScope({ name: 'wrap.test' });

      // 5 laps of 40 log frames (~2.5 KiB each -> >12 KiB total > 3x ring capacity!)
      let totalDrained = 0;
      for (let lap = 0; lap < 5; lap++) {
        for (let i = 0; i < 40; i++) {
          assert.equal(
            writer.writeLogEvent({
              severityNumber: 9,
              scopeRef,
              timeUnixNano: BigInt(lap * 100 + i),
              body: `lap-${lap}-msg-${i}-padding-bytes`,
            }),
            WriteStatus.Ok,
          );
        }
        const snap = native.drainMmapFile(file, true);
        assert.equal(snap.logsFrames.length, 40);
        totalDrained += snap.logsFrames.length;
      }
      assert.equal(totalDrained, 200);
      assert.equal(writer.getStats().droppedFrames, 0n);
      writer.shutdown();
    }));

  it('emits SetStatus immediately for ERROR (crash durability) and attaches exemplars on fast metric path', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-err-'));
    const file = join(dir, 'err.otlp');
    try {
      const sdk = initOtlpMmap({
        path: file,
        preset: 'light',
        resource: { serviceName: 'err-svc' },
        metricsFlushIntervalMs: 2,
      });
      const tracer = sdk.tracerProvider.getTracer('err.tracer');
      const meter = sdk.meterProvider.getMeter('err.meter');
      const counter = meter.createCounter('err.count', { valueType: ValueType.INT });

      const span = tracer.startSpan('failing-op', { kind: SpanKind.SERVER });
      const ctx = otelTrace.setSpan(otelContext.active(), span);
      span.setStatus({ code: SpanStatusCode.ERROR, message: 'db timeout' });

      // Before span.end(), SetStatus(ERROR) MUST already be durable in mmap!
      const midSnap = native.drainMmapFile(file, false);
      assert.equal(midSnap.tracesFrames.length, 2);
      const stEv = native.decodeSpanEventFrame(midSnap.tracesFrames[1].rawFrame);
      assert.equal(stEv.eventKind, SpanEventKind.SET_STATUS);
      assert.equal(stEv.statusCode, SpanStatusCode.ERROR);
      assert.equal(stEv.statusMessage, 'db timeout');

      // Reused attribute object hits WeakMap identity cache AND carries active MmapSpan exemplar
      const sharedAttrs = { route: '/err', code: 500 };
      counter.add(1, sharedAttrs, ctx);
      counter.add(2, sharedAttrs, ctx);

      span.end();
      await sdk.shutdown();

      const snap = native.drainMmapFile(file, true);
      assert.equal(snap.tracesFrames.length, 3); // StartSpan + SetStatus(ERROR) + EndSpan(ERROR)
      assert.equal(snap.metricsFrames.length, 1);
      const rows = native.decodeSoaMetricsFrame(snap.metricsFrames[0].rawFrame);
      assert.equal(rows.length, 2);
      assert.ok(rows[0].attrSetRef > 0);
      assert.equal(rows[0].attrSetRef, rows[1].attrSetRef);
      assert.equal(rows[0].exemplar.traceId.toString('hex'), span.spanContext().traceId);
      assert.equal(rows[0].exemplar.spanId.toString('hex'), span.spanContext().spanId);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('unrefs flush and heartbeat timers so Node exits cleanly without hanging', () =>
    withTempDir((dir) => {
      const file = join(dir, 'unref.otlp');
      const moduleUrl = new URL('../dist/index.js', import.meta.url).href;
      // Intentionally do NOT call shutdown() — process MUST still exit cleanly because timers are .unref()'d
      execFileSync(
        process.execPath,
        [
          '--input-type=module',
          '-e',
          `import { initOtlpMmap } from '${moduleUrl}';
           const sdk = initOtlpMmap({ path: '${file}', preset: 'minimal', metricsFlushIntervalMs: 2, heartbeatIntervalMs: 50 });
           sdk.meterProvider.getMeter('m').createCounter('c').add(1);`,
        ],
        { timeout: 3000 },
      );
    }));

  it('preserves InstrumentationScope attributes in LoggerProvider.getLogger without scope cache collisions', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-scope-attrs-'));
    const file = join(dir, 'scope-attrs.otlp');
    try {
      const sdk = initOtlpMmap({
        path: file,
        preset: 'light',
        resource: { serviceName: 'scope-svc' },
        observableIntervalMs: 0,
      });

      // Same name+version on Tracer (no attrs) vs Logger (with attributes & scopeAttributes)
      const tracer = sdk.tracerProvider.getTracer('conformance.a1', '1.0.0');
      tracer.startSpan('plain-span').end();

      const loggerAttrs = sdk.loggerProvider.getLogger('conformance.a1', '1.0.0', {
        attributes: {
          'scope.str': 'hello',
          'scope.int': 42,
          'scope.arr': ['a', 'b'],
        },
      });
      // Re-fetching with reordered keys must return the same cached Logger instance
      const loggerAttrsReordered = sdk.loggerProvider.getLogger('conformance.a1', '1.0.0', {
        attributes: {
          'scope.arr': ['a', 'b'],
          'scope.int': 42,
          'scope.str': 'hello',
        },
      });
      assert.strictEqual(loggerAttrs, loggerAttrsReordered);

      // Different attribute values must produce a distinct Logger & Scope entry
      const loggerOther = sdk.loggerProvider.getLogger('conformance.a1', '1.0.0', {
        attributes: { 'scope.tag': 'v2' },
      });
      assert.notStrictEqual(loggerAttrs, loggerOther);

      // Legacy @opentelemetry/api-logs scopeAttributes option must also be preserved
      const loggerLegacy = sdk.loggerProvider.getLogger('conformance.legacy', '1.0.0', {
        scopeAttributes: { 'scope.legacy': true },
      });

      loggerAttrs.emit({ severityNumber: SeverityNumber.INFO, body: 'with-attrs' });
      loggerOther.emit({ severityNumber: SeverityNumber.INFO, body: 'with-other' });
      loggerLegacy.emit({ severityNumber: SeverityNumber.INFO, body: 'with-legacy' });

      await sdk.shutdown();

      const snap = native.drainMmapFile(file, true);
      const strings = new Map(
        snap.dictEntries.filter((e) => e.kind === DictKind.STRING).map((e) => [e.ref, e.value]),
      );
      const scopes = new Map(
        snap.dictEntries.filter((e) => e.kind === DictKind.SCOPE).map((e) => [e.ref, e]),
      );

      assert.equal(snap.logsFrames.length, 3);
      const log0 = native.decodeLogEventFrame(snap.logsFrames[0].rawFrame);
      const log1 = native.decodeLogEventFrame(snap.logsFrames[1].rawFrame);
      const log2 = native.decodeLogEventFrame(snap.logsFrames[2].rawFrame);
      const span0 = native.decodeSpanEventFrame(snap.tracesFrames[0].rawFrame);

      assert.notEqual(log0.scopeRef, span0.scopeRef, 'logger with attrs must not reuse plain tracer scopeRef');
      assert.notEqual(log0.scopeRef, log1.scopeRef, 'distinct logger scope attributes must get distinct scopeRefs');

      const attrsOf = (scopeRef) => {
        const entry = scopes.get(scopeRef);
        assert.ok(entry, `missing scope entry for ref ${scopeRef}`);
        return Object.fromEntries(entry.attributes.map((a) => [strings.get(a.keyRef), a.value]));
      };

      assert.deepEqual(attrsOf(span0.scopeRef), {});
      assert.deepEqual(attrsOf(log0.scopeRef), {
        'scope.str': 'hello',
        'scope.int': 42,
        'scope.arr': ['a', 'b'],
      });
      assert.deepEqual(attrsOf(log1.scopeRef), { 'scope.tag': 'v2' });
      assert.deepEqual(attrsOf(log2.scopeRef), { 'scope.legacy': true });
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('sets IS_REMOTE SpanFlags bit (0x200) for remote parent contexts and clears it for local/root spans', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-remote-flags-'));
    const file = join(dir, 'remote-flags.otlp');
    try {
      const sdk = initOtlpMmap({
        path: file,
        preset: 'light',
        resource: { serviceName: 'remote-flags-svc' },
        observableIntervalMs: 0,
      });

      const tracer = sdk.tracerProvider.getTracer('remote.flags.tracer');
      const remoteParentCtx = otelTrace.setSpanContext(ROOT_CONTEXT, {
        traceId: '0102030405060708090a0b0c0d0e0f10',
        spanId: '0102030405060708',
        traceFlags: TraceFlags.SAMPLED,
        isRemote: true,
      });
      const unsampledRemoteParentCtx = otelTrace.setSpanContext(ROOT_CONTEXT, {
        traceId: '1112131415161718191a1b1c1d1e1f20',
        spanId: '1112131415161718',
        traceFlags: TraceFlags.NONE,
        isRemote: true,
      });

      const unsampledRandomRemoteParentCtx = otelTrace.setSpanContext(ROOT_CONTEXT, {
        traceId: '2122232425262728292a2b2c2d2e2f30',
        spanId: '2122232425262728',
        traceFlags: 0x02,
        isRemote: true,
      });
      const sampledRandomRemoteParentCtx = otelTrace.setSpanContext(ROOT_CONTEXT, {
        traceId: '3132333435363738393a3b3c3d3e3f40',
        spanId: '3132333435363738',
        traceFlags: 0x03,
        isRemote: true,
      });

      const fromRemote = tracer.startSpan('from-remote-parent', { kind: SpanKind.SERVER }, remoteParentCtx);
      const fromLocal = tracer.startSpan(
        'from-local-parent',
        { kind: SpanKind.CLIENT },
        otelTrace.setSpan(remoteParentCtx, fromRemote),
      );
      const fromUnsampledRemote = tracer.startSpan(
        'from-unsampled-remote',
        { kind: SpanKind.SERVER },
        unsampledRemoteParentCtx,
      );
      const fromUnsampledRandomRemote = tracer.startSpan(
        'from-unsampled-random-remote',
        { kind: SpanKind.SERVER },
        unsampledRandomRemoteParentCtx,
      );
      const fromSampledRandomRemote = tracer.startSpan(
        'from-sampled-random-remote',
        { kind: SpanKind.SERVER },
        sampledRandomRemoteParentCtx,
      );
      const newRoot = tracer.startSpan(
        'new-root-ignores-remote',
        { kind: SpanKind.INTERNAL, root: true },
        remoteParentCtx,
      );
      const childOfNewRoot = tracer.startSpan(
        'child-of-new-root',
        { kind: SpanKind.INTERNAL },
        otelTrace.setSpan(ROOT_CONTEXT, newRoot),
      );

      assert.equal(fromRemote.spanContext().traceFlags, 0x01);
      assert.equal(fromLocal.spanContext().traceFlags, 0x01);
      assert.equal(fromUnsampledRemote.spanContext().traceFlags, 0x00);
      assert.equal(fromUnsampledRandomRemote.spanContext().traceFlags, 0x02);
      assert.equal(fromSampledRandomRemote.spanContext().traceFlags, 0x03);
      assert.equal(newRoot.spanContext().traceFlags, 0x03);
      assert.equal(childOfNewRoot.spanContext().traceFlags, 0x03);

      childOfNewRoot.end();
      newRoot.end();
      fromSampledRandomRemote.end();
      fromUnsampledRandomRemote.end();
      fromUnsampledRemote.end();
      fromLocal.end();
      fromRemote.end();
      await sdk.shutdown();

      const snap = native.drainMmapFile(file, true);
      const flagsByName = new Map();
      for (const f of snap.tracesFrames) {
        const ev = native.decodeSpanEventFrame(f.rawFrame);
        if (ev.eventKind === SpanEventKind.START_SPAN) {
          flagsByName.set(ev.name, ev.flags);
        }
      }

      assert.equal(flagsByName.get('from-remote-parent'), 0x301); // HAS_IS_REMOTE | IS_REMOTE | SAMPLED (769)
      assert.equal(flagsByName.get('from-local-parent'), 0x101); // HAS_IS_REMOTE | SAMPLED (257)
      assert.equal(flagsByName.get('from-unsampled-remote'), 0x300); // HAS_IS_REMOTE | IS_REMOTE (768)
      assert.equal(flagsByName.get('from-unsampled-random-remote'), 0x302); // HAS_IS_REMOTE | IS_REMOTE | RANDOM (770)
      assert.equal(flagsByName.get('from-sampled-random-remote'), 0x303); // HAS_IS_REMOTE | IS_REMOTE | SAMPLED | RANDOM (771)
      assert.equal(flagsByName.get('new-root-ignores-remote'), 0x103); // HAS_IS_REMOTE | SAMPLED | RANDOM (259)
      assert.equal(flagsByName.get('child-of-new-root'), 0x103); // HAS_IS_REMOTE | SAMPLED | RANDOM (259)
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('populates log Timestamp and ObservedTimestamp consistently across all 4 combinations', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-log-ts-'));
    const file = join(dir, 'log-ts.otlp');
    try {
      const sdk = initOtlpMmap({
        path: file,
        preset: 'light',
        resource: { serviceName: 'log-ts-svc' },
        observableIntervalMs: 0,
      });

      const logger = sdk.loggerProvider.getLogger('log.ts.test');
      const explicitTs = [1_700_000_000, 111_000_000];
      const explicitObs = [1_700_000_000, 222_000_000];
      const explicitTsNs = 1_700_000_000_111_000_000n;
      const explicitObsNs = 1_700_000_000_222_000_000n;

      const before = native.nowUnixNano();

      // Without attributes
      logger.emit({ body: 'neither', context: ROOT_CONTEXT });
      logger.emit({ body: 'ts-only', timestamp: explicitTs, context: ROOT_CONTEXT });
      logger.emit({ body: 'obs-only', observedTimestamp: explicitObs, context: ROOT_CONTEXT });
      logger.emit({
        body: 'both',
        timestamp: explicitTs,
        observedTimestamp: explicitObs,
        context: ROOT_CONTEXT,
      });

      // With attributes
      logger.emit({ body: 'attr-neither', attributes: { k: 'v' }, context: ROOT_CONTEXT });
      logger.emit({
        body: 'attr-ts-only',
        timestamp: explicitTs,
        attributes: { k: 'v' },
        context: ROOT_CONTEXT,
      });
      logger.emit({
        body: 'attr-obs-only',
        observedTimestamp: explicitObs,
        attributes: { k: 'v' },
        context: ROOT_CONTEXT,
      });
      logger.emit({
        body: 'attr-both',
        timestamp: explicitTs,
        observedTimestamp: explicitObs,
        attributes: { k: 'v' },
        context: ROOT_CONTEXT,
      });

      const after = native.nowUnixNano();
      await sdk.shutdown();

      const snap = native.drainMmapFile(file, true);
      assert.equal(snap.logsFrames.length, 8);

      for (const base of [0, 4]) {
        const neither = native.decodeLogEventFrame(snap.logsFrames[base].rawFrame);
        assert.ok(neither.timeUnixNano >= before && neither.timeUnixNano <= after);
        assert.equal(neither.observedTimeUnixNano, neither.timeUnixNano);

        const tsOnly = native.decodeLogEventFrame(snap.logsFrames[base + 1].rawFrame);
        assert.equal(tsOnly.timeUnixNano, explicitTsNs);
        assert.ok(tsOnly.observedTimeUnixNano >= before && tsOnly.observedTimeUnixNano <= after);

        const obsOnly = native.decodeLogEventFrame(snap.logsFrames[base + 2].rawFrame);
        assert.ok(obsOnly.timeUnixNano >= before && obsOnly.timeUnixNano <= after);
        assert.equal(obsOnly.observedTimeUnixNano, explicitObsNs);

        const both = native.decodeLogEventFrame(snap.logsFrames[base + 3].rawFrame);
        assert.equal(both.timeUnixNano, explicitTsNs);
        assert.equal(both.observedTimeUnixNano, explicitObsNs);
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('defaults to Production overflow profile, supports Critical/dropAll, env precedence, and collector_pid == 0 fast-fail', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-overflow-'));
    const envKeys = [
      'OTLP_MMAP_OVERFLOW_PROFILE',
      'OTLP_MMAP_OVERFLOW_POLICY',
      'OTLP_MMAP_METRICS_OVERFLOW_POLICY',
      'OTLP_MMAP_TRACES_OVERFLOW_POLICY',
      'OTLP_MMAP_LOGS_OVERFLOW_POLICY',
      'OTLP_MMAP_OVERFLOW_TIMEOUT_MS',
      'OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS',
    ];
    const saved = Object.fromEntries(envKeys.map((k) => [k, process.env[k]]));
    for (const k of envKeys) delete process.env[k];

    try {
      // 1. Default -> Production profile (metrics=block_timeout, traces=block_timeout, logs=drop)
      const defSdk = initOtlpMmap({ path: join(dir, 'default.otlp'), preset: 'minimal' });
      assert.deepEqual(defSdk.client.getOverflowConfig(), OverflowConfig.production());
      await defSdk.shutdown();

      // 2. Programmatic Critical and dropAll profiles
      const critSdk = initOtlpMmap({
        path: join(dir, 'crit.otlp'),
        preset: 'minimal',
        overflow: OverflowConfig.critical(),
      });
      assert.deepEqual(critSdk.client.getOverflowConfig(), {
        metrics: 'block',
        traces: 'block',
        logs: 'block',
        timeoutMs: 2,
        deadCollectorMs: 5000,
      });
      await critSdk.shutdown();

      const dropSdk = initOtlpMmap({
        path: join(dir, 'drop.otlp'),
        preset: 'minimal',
        overflow: OverflowConfig.dropAll(),
      });
      assert.deepEqual(dropSdk.client.getOverflowConfig(), {
        metrics: 'drop',
        traces: 'drop',
        logs: 'drop',
        timeoutMs: 2,
        deadCollectorMs: 5000,
      });
      await dropSdk.shutdown();

      // 3. Env precedence: PROFILE=critical overridden by LOGS=drop + timings
      process.env.OTLP_MMAP_OVERFLOW_PROFILE = 'critical';
      process.env.OTLP_MMAP_LOGS_OVERFLOW_POLICY = 'drop';
      process.env.OTLP_MMAP_OVERFLOW_TIMEOUT_MS = '15';
      process.env.OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS = '0';
      const envSdk1 = initOtlpMmap({ path: join(dir, 'env1.otlp'), preset: 'minimal' });
      assert.deepEqual(envSdk1.client.getOverflowConfig(), {
        metrics: 'block',
        traces: 'block',
        logs: 'drop',
        timeoutMs: 15,
        deadCollectorMs: 0,
      });
      await envSdk1.shutdown();

      // Global POLICY overrides PROFILE; per-lane overrides global POLICY
      process.env.OTLP_MMAP_OVERFLOW_POLICY = 'drop';
      process.env.OTLP_MMAP_METRICS_OVERFLOW_POLICY = 'block_timeout';
      delete process.env.OTLP_MMAP_LOGS_OVERFLOW_POLICY;
      const envSdk2 = initOtlpMmap({ path: join(dir, 'env2.otlp'), preset: 'minimal' });
      assert.deepEqual(envSdk2.client.getOverflowConfig(), {
        metrics: 'block_timeout',
        traces: 'drop',
        logs: 'drop',
        timeoutMs: 15,
        deadCollectorMs: 0,
      });
      await envSdk2.shutdown();

      // 4. Unattached collector (collector_pid == 0) MUST fail open immediately even in Critical/Block
      for (const k of envKeys) delete process.env[k];
      const ffFile = join(dir, 'fastfail.otlp');
      const ffWriter = new native.MmapWriter({
        path: ffFile,
        preset: 'minimal',
        overflow: { profile: 'critical', timeoutMs: 500, deadCollectorMs: 5000 },
      });
      const payload = Buffer.alloc(200, 0x42);
      const t0 = performance.now();
      let sawFull = false;
      for (let i = 0; i < 40; i++) {
        if (ffWriter.writeRawPayload(1, 0x01, 2, payload) === WriteStatus.Full) {
          sawFull = true;
          break;
        }
      }
      const elapsedMs = performance.now() - t0;
      assert.equal(sawFull, true, 'expected WriteStatus.Full');
      assert.ok(elapsedMs < 100, `collector_pid == 0 must fail open immediately, got ${elapsedMs}ms`);
      assert.equal(ffWriter.getStats().backpressureWaits, 0n);
      ffWriter.shutdown();
    } finally {
      for (const k of envKeys) {
        if (saved[k] === undefined) delete process.env[k];
        else process.env[k] = saved[k];
      }
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
