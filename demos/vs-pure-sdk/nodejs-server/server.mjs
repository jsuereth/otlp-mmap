#!/usr/bin/env node
/**
 * Node.js 24 HTTP server for head-to-head comparison of:
 *   - OTEL_MODE=pure : Official OpenTelemetry JS SDK (OTLP/gRPC batching)
 *   - OTEL_MODE=mmap : OTLP-MMAP v2 C++20 N-API SDK + out-of-band collector sidecar
 *
 * Unused SDK packages are lazy-imported via dynamic import() so neither mode pays
 * the memory or startup footprint of the other.
 *
 * Endpoints (identical telemetry emitted in both modes):
 *   - GET /health         : uninstrumented readiness probe
 *   - GET /hello          : lightweight greeting (Span + Counter + Histogram + Log)
 *   - GET /fib?n=15       : recursive Fibonacci (Span + Counter + Histogram + Log)
 *   - GET /fib/<n>        : path-param alias for /fib?n=<n>
 *   - GET/POST /flush     : triggers SDK forceFlush for clean benchmark verification
 */
import http from 'node:http';
import { performance } from 'node:perf_hooks';
import {
  context as otelContext,
  trace as otelTrace,
  SpanKind,
  SpanStatusCode,
  ValueType,
} from '@opentelemetry/api';
import { SeverityNumber } from '@opentelemetry/api-logs';

function envStr(key, def) {
  const v = process.env[key];
  return v && v.trim() ? v.trim() : def;
}

function envInt(key, def) {
  const v = process.env[key];
  if (!v || !v.trim()) return def;
  const n = Number.parseInt(v.trim(), 10);
  return Number.isNaN(n) ? def : n;
}

function fib(n) {
  if (n <= 1) return n;
  return fib(n - 1) + fib(n - 2);
}

function parseFibN(urlStr) {
  let n = 15;
  const qIdx = urlStr.indexOf('?');
  if (qIdx !== -1) {
    const params = new URLSearchParams(urlStr.slice(qIdx + 1));
    const raw = params.get('n');
    if (raw !== null) {
      const parsed = Number.parseInt(raw, 10);
      if (!Number.isNaN(parsed)) n = parsed;
    }
  } else if (urlStr.startsWith('/fib/') && urlStr.length > 5) {
    const parsed = Number.parseInt(urlStr.slice(5), 10);
    if (!Number.isNaN(parsed)) n = parsed;
  }
  return Math.max(0, Math.min(30, n));
}

function normalizePreset(raw) {
  switch ((raw || 'standard').trim().toLowerCase()) {
    case 'edge':
    case '2m':
      return 'edge';
    case 'high':
    case 'high_throughput':
    case '32m':
      return 'high';
    case 'extreme':
    case '128m':
      return 'extreme';
    default:
      return 'standard';
  }
}

async function initPureOtel({
  serviceName,
  instanceId,
  endpoint,
  bspDelayMs,
  metricIntervalMs,
  blrpDelayMs,
}) {
  const [
    { resourceFromAttributes },
    { NodeTracerProvider, BatchSpanProcessor },
    { MeterProvider, PeriodicExportingMetricReader },
    { LoggerProvider, BatchLogRecordProcessor },
    { OTLPTraceExporter },
    { OTLPMetricExporter },
    { OTLPLogExporter },
  ] = await Promise.all([
    import('@opentelemetry/resources'),
    import('@opentelemetry/sdk-trace-node'),
    import('@opentelemetry/sdk-metrics'),
    import('@opentelemetry/sdk-logs'),
    import('@opentelemetry/exporter-trace-otlp-grpc'),
    import('@opentelemetry/exporter-metrics-otlp-grpc'),
    import('@opentelemetry/exporter-logs-otlp-grpc'),
  ]);

  const resource = resourceFromAttributes({
    'service.name': serviceName,
    'service.instance.id': instanceId,
  });

  const spanExporter = new OTLPTraceExporter({ url: endpoint });
  const tracerProvider = new NodeTracerProvider({
    resource,
    spanProcessors: [
      new BatchSpanProcessor(spanExporter, {
        maxQueueSize: 8192,
        scheduledDelayMillis: bspDelayMs,
        maxExportBatchSize: 512,
      }),
    ],
  });

  const metricExporter = new OTLPMetricExporter({ url: endpoint });
  const meterProvider = new MeterProvider({
    resource,
    readers: [
      new PeriodicExportingMetricReader({
        exporter: metricExporter,
        exportIntervalMillis: metricIntervalMs,
      }),
    ],
  });

  const logExporter = new OTLPLogExporter({ url: endpoint });
  const logProcessor = new BatchLogRecordProcessor({
    exporter: logExporter,
    maxQueueSize: 8192,
    scheduledDelayMillis: blrpDelayMs,
    maxExportBatchSize: 512,
  });
  const loggerProvider = new LoggerProvider({
    resource,
    processors: [logProcessor],
  });

  const flush = async () => {
    await Promise.all([
      tracerProvider.forceFlush(),
      meterProvider.forceFlush(),
      loggerProvider.forceFlush(),
    ]);
  };

  const shutdown = async () => {
    await flush();
    await Promise.all([
      tracerProvider.shutdown(),
      meterProvider.shutdown(),
      loggerProvider.shutdown(),
    ]);
  };

  return { tracerProvider, meterProvider, loggerProvider, flush, shutdown };
}

async function initMmapOtel({ serviceName, instanceId, mmapFile, preset }) {
  const { initOtlpMmap } = await import('@jsuereth/otlp-mmap');
  const sdk = initOtlpMmap({
    path: mmapFile,
    preset: normalizePreset(preset),
    resource: {
      serviceName,
      attributes: {
        'service.instance.id': instanceId,
      },
    },
    metricsFlushIntervalMs: 2,
    heartbeatIntervalMs: 1000,
    observableIntervalMs: 0,
  });

  return {
    tracerProvider: sdk.tracerProvider,
    meterProvider: sdk.meterProvider,
    loggerProvider: sdk.loggerProvider,
    flush: () => sdk.flush(),
    shutdown: async () => {
      await sdk.flush();
      await sdk.shutdown();
    },
  };
}

async function main() {
  const mode = envStr('OTEL_MODE', 'mmap').toLowerCase();
  const port = envInt('HTTP_PORT', 8080);
  const serviceName = envStr('OTEL_SERVICE_NAME', `bench-nodejs-${mode}`);
  const instanceId = envStr('HOSTNAME', `nodejs-${mode}`);

  let handle;
  if (mode === 'pure') {
    const endpoint = envStr('OTEL_EXPORTER_OTLP_ENDPOINT', 'http://otel-collector:4317');
    const bspDelayMs = envInt('OTEL_BSP_SCHEDULE_DELAY_MS', 1000);
    const metricIntervalMs = envInt('OTEL_METRIC_EXPORT_INTERVAL_MS', 1000);
    const blrpDelayMs = envInt('OTEL_BLRP_SCHEDULE_DELAY_MS', 1000);
    console.log(
      `Starting Node.js Benchmark Server: mode=pure endpoint=${endpoint} port=${port} service=${serviceName}`,
    );
    handle = await initPureOtel({
      serviceName,
      instanceId,
      endpoint,
      bspDelayMs,
      metricIntervalMs,
      blrpDelayMs,
    });
  } else if (mode === 'mmap') {
    const mmapFile = envStr('OTLP_MMAP_FILE', '/otlp/export/nodejs.otlp');
    const preset = envStr('OTLP_MMAP_PRESET', 'standard');
    console.log(
      `Starting Node.js Benchmark Server: mode=mmap file=${mmapFile} preset=${preset} port=${port} service=${serviceName}`,
    );
    handle = await initMmapOtel({
      serviceName,
      instanceId,
      mmapFile,
      preset,
    });
  } else {
    throw new Error(`Unsupported OTEL_MODE=${mode} (expected 'pure' or 'mmap')`);
  }

  const tracer = handle.tracerProvider.getTracer('bench.http.server', '0.2.0');
  const meter = handle.meterProvider.getMeter('bench.http.server', '0.2.0');
  const otelLogger = handle.loggerProvider.getLogger('bench.http.server', '0.2.0');

  const requestsCounter = meter.createCounter('http.server.requests', {
    unit: '{request}',
    description: 'Total HTTP requests handled',
    valueType: ValueType.INT,
  });
  const durationHistogram = meter.createHistogram('http.server.duration_ms', {
    unit: 'ms',
    description: 'HTTP request handling duration in milliseconds',
    valueType: ValueType.DOUBLE,
  });

  const helloMetricAttrs = {
    'http.request.method': 'GET',
    'http.route': '/hello',
    'http.response.status_code': 200,
  };
  const fibMetricAttrs = {
    'http.request.method': 'GET',
    'http.route': '/fib',
    'http.response.status_code': 200,
  };
  const helloLogAttrs = {
    'http.route': '/hello',
    'http.response.status_code': 200,
  };

  const okBuf = Buffer.from('ok\n');
  const helloBuf = Buffer.from('Hello, World!\n');
  const flushedBuf = Buffer.from('flushed\n');
  const textHeaders = { 'Content-Type': 'text/plain; charset=utf-8' };

  const server = http.createServer((req, res) => {
    const url = req.url || '/';

    if (url === '/health') {
      res.writeHead(200, { ...textHeaders, 'Content-Length': okBuf.length });
      res.end(okBuf);
      return;
    }

    if (url === '/flush') {
      handle
        .flush()
        .then(() => {
          res.writeHead(200, { ...textHeaders, 'Content-Length': flushedBuf.length });
          res.end(flushedBuf);
        })
        .catch((err) => {
          res.writeHead(500, textHeaders);
          res.end(`flush error: ${err.message}\n`);
        });
      return;
    }

    if (url === '/hello') {
      const t0 = performance.now();
      const span = tracer.startSpan('GET /hello', {
        kind: SpanKind.SERVER,
        attributes: helloMetricAttrs,
      });
      const spanCtx = otelTrace.setSpan(otelContext.active(), span);
      span.addEvent('request.handled');
      span.setStatus({ code: SpanStatusCode.OK });
      otelLogger.emit({
        eventName: 'http.request.completed',
        severityNumber: SeverityNumber.INFO,
        severityText: 'INFO',
        body: 'handled GET /hello',
        attributes: helloLogAttrs,
        context: spanCtx,
      });
      res.writeHead(200, { ...textHeaders, 'Content-Length': helloBuf.length });
      res.end(helloBuf);
      span.end();
      const elapsedMs = performance.now() - t0;
      requestsCounter.add(1, helloMetricAttrs);
      durationHistogram.record(elapsedMs, helloMetricAttrs);
      return;
    }

    if (url === '/fib' || url.startsWith('/fib?') || url.startsWith('/fib/')) {
      const t0 = performance.now();
      const n = parseFibN(url);
      const span = tracer.startSpan('GET /fib', {
        kind: SpanKind.SERVER,
        attributes: {
          'http.request.method': 'GET',
          'http.route': '/fib',
          'http.response.status_code': 200,
          'fib.n': n,
        },
      });
      const spanCtx = otelTrace.setSpan(otelContext.active(), span);
      const result = fib(n);
      span.setAttribute('fib.result', result);
      span.addEvent('fib.computed');
      span.setStatus({ code: SpanStatusCode.OK });
      otelLogger.emit({
        eventName: 'http.request.completed',
        severityNumber: SeverityNumber.INFO,
        severityText: 'INFO',
        body: `computed fib(${n})=${result}`,
        attributes: {
          'http.route': '/fib',
          'http.response.status_code': 200,
          'fib.n': n,
        },
        context: spanCtx,
      });
      const body = `Fibonacci(${n}) = ${result}\n`;
      res.writeHead(200, { ...textHeaders, 'Content-Length': Buffer.byteLength(body) });
      res.end(body);
      span.end();
      const elapsedMs = performance.now() - t0;
      requestsCounter.add(1, fibMetricAttrs);
      durationHistogram.record(elapsedMs, fibMetricAttrs);
      return;
    }

    res.writeHead(404, textHeaders);
    res.end('not found\n');
  });

  // Keep-alive tuning so loadgen persistent connections stay open cleanly
  server.keepAliveTimeout = 65_000;
  server.headersTimeout = 66_000;

  let shuttingDown = false;
  const onSignal = () => {
    if (shuttingDown) return;
    shuttingDown = true;
    server.close(async () => {
      try {
        await handle.shutdown();
      } catch (err) {
        console.error('Shutdown error:', err);
      }
      process.exit(0);
    });
    // Safety net in case keep-alive sockets linger
    setTimeout(async () => {
      try {
        await handle.shutdown();
      } catch {
        // ignore
      }
      process.exit(0);
    }, 3000).unref();
  };

  process.on('SIGTERM', onSignal);
  process.on('SIGINT', onSignal);

  server.listen(port, '0.0.0.0', () => {
    console.log(`Node.js Benchmark Server READY on :${port} (mode=${mode})`);
  });
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
