#!/usr/bin/env node
/**
 * OTLP-MMAP v2 Polyglot Demo Producer (Node.js)
 *
 * Implements the normative Polyglot Demo Container Contract:
 *   OTLP_MMAP_FILE               (default: /otlp/export/telemetry.otlp)
 *   OTLP_MMAP_DEMO_SERVICE       (default: demo-nodejs)
 *   OTLP_MMAP_DEMO_SPANS         (default: 50)
 *   OTLP_MMAP_DEMO_METRICS       (default: 100)
 *   OTLP_MMAP_DEMO_LOGS          (default: 50)
 *   OTLP_MMAP_DEMO_MODE          (normal | crash | sustained; default: normal)
 *   OTLP_MMAP_DEMO_READY_FILE    (optional marker file path for crash mode)
 *   OTLP_MMAP_DEMO_DURATION_SECS (default: 10, for sustained mode)
 */
import { existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { SpanKind, SpanStatusCode, ValueType } from '@opentelemetry/api';
import { SeverityNumber } from '@opentelemetry/api-logs';
import { initOtlpMmap } from '../dist/index.js';

const LANG = 'nodejs';
const mmapFile = process.env.OTLP_MMAP_FILE || '/otlp/export/telemetry.otlp';
const serviceName = process.env.OTLP_MMAP_DEMO_SERVICE || `demo-${LANG}`;
const numSpans = Number.parseInt(process.env.OTLP_MMAP_DEMO_SPANS || '50', 10);
const numMetrics = Number.parseInt(process.env.OTLP_MMAP_DEMO_METRICS || '100', 10);
const numLogs = Number.parseInt(process.env.OTLP_MMAP_DEMO_LOGS || '50', 10);
const mode = (process.env.OTLP_MMAP_DEMO_MODE || 'normal').toLowerCase();
const readyFile = process.env.OTLP_MMAP_DEMO_READY_FILE || '';
const durationSecs = Number.parseFloat(process.env.OTLP_MMAP_DEMO_DURATION_SECS || '10');

const parentDir = dirname(mmapFile);
if (!existsSync(parentDir)) {
  try {
    mkdirSync(parentDir, { recursive: true });
  } catch {
    // Directory may already exist on a read-only rootfs mount
  }
}

const sdk = initOtlpMmap({
  path: mmapFile,
  preset: 'standard',
  resource: {
    serviceName,
    attributes: {
      'telemetry.sdk.language': LANG,
      'telemetry.sdk.name': 'otlp-mmap-nodejs',
    },
  },
  metricsFlushIntervalMs: 2,
  heartbeatIntervalMs: 1000,
});

const tracer = sdk.tracerProvider.getTracer('otlp-mmap-demo', '2.0.0');
const meter = sdk.meterProvider.getMeter('otlp-mmap-demo', '2.0.0');
const logger = sdk.loggerProvider.getLogger('otlp-mmap-demo', '2.0.0');

const reqCounter = meter.createCounter('demo.requests', {
  description: 'Demo request counter',
  unit: '{req}',
  valueType: ValueType.INT,
});
const latencyHist = meter.createHistogram('demo.latency_ms', {
  description: 'Demo request latency',
  unit: 'ms',
  valueType: ValueType.DOUBLE,
});

function emitSpan(i) {
  const span = tracer.startSpan(`span-${i}`, {
    kind: SpanKind.SERVER,
    attributes: {
      'demo.lang': LANG,
      'demo.seq': i,
    },
  });
  span.addEvent('work.done');
  span.setStatus({ code: SpanStatusCode.OK });
  span.end();
}

function emitMetric(i) {
  const attrs = { 'demo.lang': LANG, 'http.method': 'GET' };
  reqCounter.add(1, attrs);
  latencyHist.record(1.0 + (i % 50), attrs);
}

function emitLog(i) {
  logger.emit({
    eventName: 'demo.log',
    severityNumber: SeverityNumber.INFO,
    severityText: 'INFO',
    body: `hello from ${LANG} ${i}`,
    attributes: { 'demo.lang': LANG },
  });
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function main() {
  if (mode === 'normal') {
    for (let i = 0; i < numSpans; i++) emitSpan(i);
    for (let i = 0; i < numMetrics; i++) emitMetric(i);
    for (let i = 0; i < numLogs; i++) emitLog(i);
    await sdk.shutdown();
    const st = sdk.client.getStats();
    console.log(
      `DEMO_DONE service=${serviceName} spans=${numSpans} metrics=${numMetrics} logs=${numLogs} dropped=${st.droppedFrames}`,
    );
    return;
  }

  if (mode === 'crash') {
    for (let i = 0; i < numSpans; i++) emitSpan(i);
    for (let i = 0; i < numLogs; i++) emitLog(i);
    for (let i = 0; i < numMetrics; i++) emitMetric(i);
    // Traces & Logs are already committed immediately via Codec 0x01; flush metrics batch too
    await sdk.flush();
    if (readyFile) {
      writeFileSync(readyFile, 'READY_FOR_SIGKILL\n');
    }
    process.stdout.write('READY_FOR_SIGKILL\n');
    // Sleep 30s without shutting down so E2E harness can send SIGKILL
    await sleep(30_000);
    await sdk.shutdown();
    return;
  }

  if (mode === 'sustained') {
    const deadline = Date.now() + Math.max(durationSecs, 0.1) * 1000;
    let count = 0;
    while (Date.now() < deadline) {
      emitSpan(count);
      emitLog(count);
      emitMetric(count);
      count++;
      await sleep(10);
    }
    await sdk.shutdown();
    console.log(`SUSTAINED_DONE spans=${count} metrics=${count} logs=${count}`);
    return;
  }

  throw new Error(`Unsupported OTLP_MMAP_DEMO_MODE: ${mode}`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
