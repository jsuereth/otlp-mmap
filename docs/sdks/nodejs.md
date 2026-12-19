# Using OTLP-MMAP with Node.js / TypeScript

The Node.js SDK implements the `@opentelemetry/api` and `@opentelemetry/api-logs` interfaces and writes telemetry to a local shared-memory file. Metric aggregation, batching, protobuf encoding, and gRPC networking stay off the Node.js event loop, while telemetry survives process crashes and buffers through collector restarts.

## Requirements

- Node.js 24 on Linux `x86_64` (for the prebuilt `0.2.0` release tarball); ARM64, macOS, or Node.js 22+ users should build from source with a C++20 compiler (see *Building from source instead* below)
- Linux (or Unix with `mmap` support)

## Install

Install the released package from GitHub Releases (no authentication required):

```bash
npm install https://github.com/jsuereth/otlp-mmap/releases/download/v0.2.0/jsuereth-otlp-mmap-0.2.0.tgz
```

<details>
<summary>Building from source instead</summary>

```bash
git clone https://github.com/jsuereth/otlp-mmap.git
cd otlp-mmap/sdk/nodejs
npm ci --ignore-scripts
npm run build
```

Then reference it in your service's `package.json`:

```json
{
  "dependencies": {
    "@jsuereth/otlp-mmap": "file:../otlp-mmap/sdk/nodejs"
  }
}
```

</details>

## Initialize and Instrument Your Service

Call `initOtlpMmap` once at startup and `await sdk.shutdown()` when your process exits:

```ts
import { SpanKind, SpanStatusCode, ValueType } from '@opentelemetry/api';
import { SeverityNumber } from '@opentelemetry/api-logs';
import { initOtlpMmap } from '@jsuereth/otlp-mmap';

const sdk = initOtlpMmap({
  path: process.env.OTLP_MMAP_FILE || '/otlp/export/my-node-service.otlp',
  preset: 'standard', // 'edge' | 'standard' | 'high' | 'extreme'
  resource: {
    serviceName: 'my-node-service',
  },
});

const tracer = sdk.tracerProvider.getTracer('my-node-service', '1.0.0');
const meter = sdk.meterProvider.getMeter('my-node-service', '1.0.0');
const logger = sdk.loggerProvider.getLogger('my-node-service', '1.0.0');

const requests = meter.createCounter('http.server.requests', {
  unit: '{req}',
  valueType: ValueType.INT,
});
const duration = meter.createHistogram('http.server.duration_ms', {
  unit: 'ms',
  valueType: ValueType.DOUBLE,
});

// Freeze reused attribute objects so the SDK can cache their encoding
const helloAttrs = Object.freeze({
  'http.method': 'GET',
  'http.route': '/hello',
});

function handleHello() {
  const span = tracer.startSpan('GET /hello', {
    kind: SpanKind.SERVER,
    attributes: helloAttrs,
  });
  requests.add(1, helloAttrs);
  duration.record(0.7, helloAttrs);

  logger.emit({
    eventName: 'request.handled',
    severityNumber: SeverityNumber.INFO,
    severityText: 'INFO',
    body: 'Handled /hello',
    attributes: helloAttrs,
  });

  span.setStatus({ code: SpanStatusCode.OK });
  span.end();
}

process.on('SIGTERM', async () => {
  await sdk.shutdown();
  process.exit(0);
});
```

## Notes

- **Reused attribute objects**: Freezing constant attribute objects with `Object.freeze(...)` lets the SDK skip per-call key checks and reuse cached encodings.
- **Event loop timers**: Internal flush and heartbeat timers are `.unref()`'d so they do not keep short-lived scripts or CLIs from exiting.
- See [Configuration & Tuning](../configuration-and-tuning.md) and [Tuning & Load-Shedding](../tuning-and-load-shedding.md) for buffer preset sizing, overflow policies, and shutdown details.
- Full examples: [`sdk/nodejs/demo/index.mjs`](../../sdk/nodejs/demo/index.mjs) and [`demos/vs-pure-sdk/nodejs-server/server.mjs`](../../demos/vs-pure-sdk/nodejs-server/server.mjs).
