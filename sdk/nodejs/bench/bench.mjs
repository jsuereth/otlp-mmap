#!/usr/bin/env node
/**
 * OTLP-MMAP v2 Node.js Micro-Benchmarks
 *
 * Measures sustained ops/sec across:
 *   1. Native Codec 0x02 SoA Metrics (fast positional path w/ interned attr_set_ref)
 *   2. Native Codec 0x01 Measurement (attr_set_ref)
 *   3. Native Codec 0x01 Span Lifecycle (StartSpan + EndSpan)
 *   4. Native Codec 0x01 LogEvent
 *   5. Full @opentelemetry/api Meter Counter.add() w/ AttributeSet cache
 */
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  context as otelContext,
  SpanKind,
  SpanStatusCode,
  trace as otelTrace,
  ValueType,
} from '@opentelemetry/api';
import { SeverityNumber } from '@opentelemetry/api-logs';
import {
  AggFlags,
  AggKind,
  initOtlpMmap,
  native,
  SpanEventKind,
  Temporality,
} from '../dist/index.js';

function bench(name, iterations, fn) {
  // Warmup
  for (let i = 0; i < Math.min(5000, iterations); i++) fn(i);
  const start = process.hrtime.bigint();
  for (let i = 0; i < iterations; i++) fn(i);
  const elapsedNs = Number(process.hrtime.bigint() - start);
  const opsSec = (iterations / elapsedNs) * 1e9;
  const nsPerOp = elapsedNs / iterations;
  console.log(
    `${name.padEnd(52)} | ${Math.round(opsSec).toLocaleString().padStart(12)} ops/s | ${nsPerOp.toFixed(1).padStart(7)} ns/op`,
  );
  return { name, opsSec, nsPerOp };
}

const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-bench-'));
const file = join(dir, 'bench.otlp');

try {
  console.log('OTLP-MMAP v2 Node.js SDK Benchmarks (C++20 N-API + TypeScript)');
  console.log('-'.repeat(82));

  // Large ring so producer doesn't stall without active consumer during tight bench loop
  const writer = new native.MmapWriter({
    path: file,
    preset: 'extreme',
    useColumnarMetrics: true,
  });

  const resRef = writer.internResource({ attributes: { 'service.name': 'bench-nodejs' } });
  const scopeRef = writer.internScope({ resourceRef: resRef, name: 'bench', version: '2.0.0' });
  const metricRef = writer.internMetricRef({
    scopeRef,
    name: 'http.server.requests',
    unit: '{req}',
    aggKind: AggKind.SUM,
    temporality: Temporality.CUMULATIVE,
    aggFlags: AggFlags.IS_MONOTONIC,
  });
  const attrSetRef = writer.internAttributeSet({ 'http.method': 'GET', 'http.status': 200 });
  const eventNameRef = writer.internString('bench.log');
  const statusKeyRef = writer.internString('http.status');
  const traceId = native.generateTraceId();
  const spanId = native.generateSpanId();
  const ts = native.nowUnixNano();

  // 1. Codec 0x02 SoA Metrics (fast positional path)
  bench('Native Codec 0x02 SoA Metrics (attr_set_ref)', 500_000, (i) => {
    writer.recordMetricFast(metricRef, i, false, ts, attrSetRef);
  });
  writer.flushMetrics();

  // Drain once to keep rings fresh
  native.drainMmapFile(file, true);

  // 2. Codec 0x01 Measurement (attr_set_ref)
  const measObj = { metricRef, timeUnixNano: ts, isDouble: false, value: 1n, attrSetRef };
  bench('Native Codec 0x01 Measurement (attr_set_ref)', 250_000, () => {
    writer.writeMeasurement(measObj);
  });
  native.drainMmapFile(file, true);

  // 3. Codec 0x01 Span Lifecycle (StartSpan + EndSpan)
  const startEv = {
    eventKind: SpanEventKind.START_SPAN,
    scopeRef,
    traceId,
    spanId,
    timestampNs: ts,
    spanKind: 2,
    flags: 1,
    name: 'GET /api/items',
  };
  const endEv = {
    eventKind: SpanEventKind.END_SPAN,
    scopeRef,
    traceId,
    spanId,
    timestampNs: ts + 500n,
    statusCode: 1,
  };
  bench('Native Codec 0x01 Span Lifecycle (Start+End)', 150_000, () => {
    writer.writeSpanEvent(startEv);
    writer.writeSpanEvent(endEv);
  });
  native.drainMmapFile(file, true);

  // 4. Codec 0x01 LogEvent
  const logEv = {
    severityNumber: 9,
    scopeRef,
    timeUnixNano: ts,
    eventNameRef,
    severityText: 'INFO',
    body: 'request handled',
    attributes: [{ keyRef: statusKeyRef, value: 200 }],
  };
  bench('Native Codec 0x01 LogEvent (1 attr)', 200_000, () => {
    writer.writeLogEvent(logEv);
  });
  writer.shutdown();

  // 5. Full @opentelemetry/api Meter Counter.add()
  const otelFile = join(dir, 'bench-otel.otlp');
  const sdk = initOtlpMmap({
    path: otelFile,
    preset: 'extreme',
    resource: { serviceName: 'bench-otel' },
    metricsFlushIntervalMs: 2,
    heartbeatIntervalMs: 0,
  });
  const counter = sdk.meterProvider
    .getMeter('bench')
    .createCounter('http.requests', { valueType: ValueType.INT });
  const attrs = { 'http.method': 'GET', 'http.status': 200 };
  bench('OTel API Counter.add() (SoA + attr_set cache)', 300_000, () => {
    counter.add(1, attrs);
  });
  await sdk.shutdown();

  // 6. Full @opentelemetry/api Tracer Span Lifecycle (Start + AddEvent + OK + End)
  const otelSpanFile = join(dir, 'bench-otel-span.otlp');
  const spanSdk = initOtlpMmap({
    path: otelSpanFile,
    preset: 'extreme',
    resource: { serviceName: 'bench-otel' },
    metricsFlushIntervalMs: 2,
    heartbeatIntervalMs: 0,
    observableIntervalMs: 0,
  });
  const tracer = spanSdk.tracerProvider.getTracer('bench', '2.0.0');
  const spanAttrs = { 'http.request.method': 'GET', 'http.route': '/hello', 'http.response.status_code': 200 };
  bench('OTel API Span Start(3 attrs)+Event+OK+End', 100_000, () => {
    const s = tracer.startSpan('GET /hello', { kind: SpanKind.SERVER, attributes: spanAttrs });
    s.addEvent('request.handled');
    s.setStatus({ code: SpanStatusCode.OK });
    s.end();
  });
  await spanSdk.shutdown();

  // 7. Full @opentelemetry/api Logger.emit() (2 attrs)
  const otelLogFile = join(dir, 'bench-otel-log.otlp');
  const logSdk = initOtlpMmap({
    path: otelLogFile,
    preset: 'extreme',
    resource: { serviceName: 'bench-otel' },
    metricsFlushIntervalMs: 2,
    heartbeatIntervalMs: 0,
    observableIntervalMs: 0,
  });
  const logger = logSdk.loggerProvider.getLogger('bench', '2.0.0');
  const logAttrs = { 'http.route': '/hello', 'http.response.status_code': 200 };
  bench('OTel API Logger.emit() (2 attrs)', 150_000, () => {
    logger.emit({
      eventName: 'http.request.completed',
      severityNumber: SeverityNumber.INFO,
      severityText: 'INFO',
      body: 'handled GET /hello',
      attributes: logAttrs,
    });
  });
  await logSdk.shutdown();

  // 8. Full /hello Request Telemetry (Span + Event + OK + Correlated Log + End + Counter + Histogram)
  const otelFullFile = join(dir, 'bench-otel-full.otlp');
  const fullSdk = initOtlpMmap({
    path: otelFullFile,
    preset: 'extreme',
    resource: { serviceName: 'bench-otel' },
    metricsFlushIntervalMs: 2,
    heartbeatIntervalMs: 0,
    observableIntervalMs: 0,
  });
  const fullTracer = fullSdk.tracerProvider.getTracer('bench', '2.0.0');
  const fullMeter = fullSdk.meterProvider.getMeter('bench', '2.0.0');
  const fullLogger = fullSdk.loggerProvider.getLogger('bench', '2.0.0');
  const fullCounter = fullMeter.createCounter('http.server.requests', { valueType: ValueType.INT });
  const fullHist = fullMeter.createHistogram('http.server.duration_ms', { valueType: ValueType.DOUBLE });
  bench('OTel API Full /hello (Span+Event+Log+2Metrics)', 80_000, () => {
    const span = fullTracer.startSpan('GET /hello', { kind: SpanKind.SERVER, attributes: spanAttrs });
    const spanCtx = otelTrace.setSpan(otelContext.active(), span);
    span.addEvent('request.handled');
    span.setStatus({ code: SpanStatusCode.OK });
    fullLogger.emit({
      eventName: 'http.request.completed',
      severityNumber: SeverityNumber.INFO,
      severityText: 'INFO',
      body: 'handled GET /hello',
      attributes: logAttrs,
      context: spanCtx,
    });
    span.end();
    fullCounter.add(1, spanAttrs);
    fullHist.record(0.42, spanAttrs);
  });
  await fullSdk.shutdown();
} finally {
  rmSync(dir, { recursive: true, force: true });
}
