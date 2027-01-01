import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { diag, DiagLogLevel } from '@opentelemetry/api';
import {
  OtlpMmapClient,
  MmapMeterProvider,
  MmapTracerProvider,
  parseOtelResourceAttributes,
} from '../dist/index.js';
import {
  DEFAULT_ERROR_LOG_BURST,
  DiagRateLimiter,
} from '../dist/ratelimit.js';

function createCapturingDiagLogger() {
  const entries = [];
  const logger = {
    verbose: (msg, ...args) => entries.push({ level: 'verbose', msg, args }),
    debug: (msg, ...args) => entries.push({ level: 'debug', msg, args }),
    info: (msg, ...args) => entries.push({ level: 'info', msg, args }),
    warn: (msg, ...args) => entries.push({ level: 'warn', msg, args }),
    error: (msg, ...args) => entries.push({ level: 'error', msg, args }),
  };
  return { entries, logger };
}

test('Node.js SDK routes async callback errors, batch errors, and malformed env attrs to @opentelemetry/api diag', async () => {
  const tmpDir = mkdtempSync(join(tmpdir(), 'otlp-mmap-diag-'));
  const mmapPath = join(tmpDir, 'diag.otlp');
  const { entries, logger } = createCapturingDiagLogger();

  diag.setLogger(logger, { logLevel: DiagLogLevel.DEBUG, suppressOverrideMessage: true });
  entries.length = 0;
  let client;
  try {
    client = new OtlpMmapClient({
      path: mmapPath,
      preset: 'edge',
      observableIntervalMs: 0,
      heartbeatIntervalMs: 0,
    });
    const meterProvider = new MmapMeterProvider(client);
    const meter = meterProvider.getMeter('diag-test');

    // 1. Throwing async metric callback + healthy sibling callback
    const failingGauge = meter.createObservableGauge('failing.gauge');
    failingGauge.addCallback(() => {
      throw new Error('boom-node-async-callback');
    });

    let healthyRan = false;
    const healthyGauge = meter.createObservableGauge('healthy.gauge');
    healthyGauge.addCallback((res) => {
      healthyRan = true;
      res.observe(42);
    });

    // 2. Throwing batch observable callback
    const batchGauge = meter.createObservableGauge('batch.gauge');
    meter.addBatchObservableCallback(() => {
      throw new Error('boom-node-batch-callback');
    }, [batchGauge]);

    await meterProvider.forceFlush();

    assert.equal(healthyRan, true, 'sibling observable callback must still execute');
    assert.ok(
      entries.some(
        (e) =>
          e.level === 'error' &&
          e.args.some((a) => a instanceof Error && a.message === 'boom-node-async-callback'),
      ),
      `expected diag.error with boom-node-async-callback, got ${JSON.stringify(entries)}`,
    );
    assert.ok(
      entries.some(
        (e) =>
          e.level === 'error' &&
          e.args.some((a) => a instanceof Error && a.message === 'boom-node-batch-callback'),
      ),
      `expected diag.error with boom-node-batch-callback, got ${JSON.stringify(entries)}`,
    );

    // 3. Malformed OTEL_RESOURCE_ATTRIBUTES emits diag.warn
    entries.length = 0;
    const parsed = parseOtelResourceAttributes('good=1,bad_no_eq,bad.pct=%ZZ');
    assert.deepEqual(parsed, { good: '1' });
    const warns = entries.filter((e) => e.level === 'warn');
    assert.equal(warns.length, 2, `expected 2 diag.warn entries, got ${JSON.stringify(warns)}`);

    // 4. Throwing attribute getter during span recording is caught and logged via diag.error
    entries.length = 0;
    const tracerProvider = new MmapTracerProvider(client);
    const tracer = tracerProvider.getTracer('diag-trace-test');
    const throwingAttrs = {};
    Object.defineProperty(throwingAttrs, 'bad', {
      enumerable: true,
      get() {
        throw new Error('boom-span-attr-getter');
      },
    });
    const span = tracer.startSpan('bad-attr-span', { attributes: throwingAttrs });
    span.end();
    assert.ok(
      entries.some(
        (e) =>
          e.level === 'error' &&
          e.args.some((a) => a instanceof Error && a.message === 'boom-span-attr-getter'),
      ),
      `expected diag.error for span attr getter failure, got ${JSON.stringify(entries)}`,
    );
  } finally {
    diag.disable();
    if (client) {
      await client.shutdown();
    }
    rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('Node.js SDK does not spam diag on normal ring saturation', async () => {
  const tmpDir = mkdtempSync(join(tmpdir(), 'otlp-mmap-diag-sat-'));
  const mmapPath = join(tmpDir, 'sat.otlp');
  const { entries, logger } = createCapturingDiagLogger();

  diag.setLogger(logger, { logLevel: DiagLogLevel.DEBUG, suppressOverrideMessage: true });
  entries.length = 0;
  let client;
  try {
    client = new OtlpMmapClient({
      path: mmapPath,
      preset: 'edge',
      observableIntervalMs: 0,
      heartbeatIntervalMs: 0,
      overflow: 'drop_all',
      lanes: [
        { numSpscShards: 0, mpscCapacity: 4096, maxFrameSize: 256 },
        { numSpscShards: 0, mpscCapacity: 4096, maxFrameSize: 256 },
        { numSpscShards: 0, mpscCapacity: 4096, maxFrameSize: 256 },
      ],
    });
    const tracerProvider = new MmapTracerProvider(client);
    const tracer = tracerProvider.getTracer('sat-test');
    for (let i = 0; i < 300; i++) {
      const sp = tracer.startSpan('small-span');
      sp.end();
    }
    assert.ok(client.getStats().droppedFrames > 0n, 'expected ring saturation drops');
    assert.equal(
      entries.length,
      0,
      `expected zero diag logs during normal ring saturation, got ${JSON.stringify(entries)}`,
    );
  } finally {
    diag.disable();
    if (client) {
      await client.shutdown();
    }
    rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('Node.js SDK rate-limits repeated hot-path callback and write errors', async () => {
  const tmpDir = mkdtempSync(join(tmpdir(), 'otlp-mmap-diag-rl-'));
  const mmapPath = join(tmpDir, 'rl.otlp');
  const { entries, logger } = createCapturingDiagLogger();

  diag.setLogger(logger, { logLevel: DiagLogLevel.DEBUG, suppressOverrideMessage: true });
  entries.length = 0;
  let client;
  try {
    client = new OtlpMmapClient({
      path: mmapPath,
      preset: 'edge',
      observableIntervalMs: 0,
      heartbeatIntervalMs: 0,
    });
    const meterProvider = new MmapMeterProvider(client);
    const meter = meterProvider.getMeter('rl-test');
    const failingGauge = meter.createObservableGauge('failing.repeat.gauge');
    failingGauge.addCallback(() => {
      throw new Error('repeat-node-boom');
    });

    for (let i = 0; i < 30; i++) {
      await meterProvider.forceFlush();
    }

    const cbErrors = entries.filter((e) => e.level === 'error');
    assert.equal(
      cbErrors.length,
      DEFAULT_ERROR_LOG_BURST,
      `expected repeated callback errors capped at burst=${DEFAULT_ERROR_LOG_BURST}, got ${cbErrors.length}`,
    );

    // Verify DiagRateLimiter reports suppressed count after window elapses
    entries.length = 0;
    const rl = new DiagRateLimiter(25, 2);
    for (let i = 0; i < 10; i++) {
      rl.error('hot error');
    }
    assert.equal(entries.length, 2, 'only initial burst should pass within window');
    await new Promise((r) => setTimeout(r, 40));
    rl.error('hot error');
    assert.equal(entries.length, 3, 'one message should pass after window elapses');
    assert.match(entries[2].msg, /suppressed 8 similar errors/);
  } finally {
    diag.disable();
    if (client) {
      await client.shutdown();
    }
    rmSync(tmpDir, { recursive: true, force: true });
  }
});
