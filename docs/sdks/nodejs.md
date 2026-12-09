# Using OTLP-MMAP with Node.js / TypeScript

The Node.js SDK implements the `@opentelemetry/api` and `@opentelemetry/api-logs` interfaces on top of a lightweight native C++ addon, keeping metric aggregation, batching, protobuf encoding, and gRPC networking off the Node.js event loop.

## Requirements

- **Node.js 24** (or Node.js 22+ with a C++20 compiler to build the native addon)

## Install

Install the released package directly from GitHub Releases (no authentication required):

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

Call `initOtlpMmap` once at startup and `shutdown()` when your process exits:

```ts
import { SpanKind, SpanStatusCode, ValueType } from '@opentelemetry/api';
import { SeverityNumber } from '@opentelemetry/api-logs';
import { initOtlpMmap } from '@jsuereth/otlp-mmap';

const sdk = initOtlpMmap({
  path: process.env.OTLP_MMAP_FILE || '/otlp/export/my-node-service.otlp',
  preset: 'standard', // 'edge' | 'standard' | 'high-throughput' | 'extreme'
  resource: {
    serviceName: 'my-node-service',
  },
  metricsFlushIntervalMs: 10,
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

// Tip: freeze reused attribute objects for the fastest path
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

process.on('SIGTERM', () => {
  sdk.shutdown();
  process.exit(0);
});
```

## Notes for Node.js Services

- **Reused attribute objects**: Freezing constant attribute objects with `Object.freeze(...)` lets the SDK skip per-call key checks and reuse cached encodings safely.
- **Event loop cleanliness**: Internal flush and heartbeat timers are `.unref()`'d so they will never keep a short-lived script or CLI from exiting.
- **Full example**: See [`sdk/nodejs/demo/index.mjs`](../../sdk/nodejs/demo/index.mjs) and [`demos/vs-pure-sdk/nodejs-server/server.mjs`](../../demos/vs-pure-sdk/nodejs-server/server.mjs).
