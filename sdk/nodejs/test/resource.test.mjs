import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import {
  DictKind,
  TELEMETRY_SDK_LANGUAGE,
  TELEMETRY_SDK_NAME,
  TELEMETRY_SDK_VERSION,
  defaultServiceName,
  initOtlpMmap,
  native,
  parseOtelResourceAttributes,
  resolveResourceAttributes,
} from '../dist/index.js';

async function withTempDir(fn) {
  const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-res-'));
  try {
    return await fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

function readResourceMap(file) {
  const snap = native.drainMmapFile(file, false);
  const strings = new Map(
    snap.dictEntries.filter((e) => e.kind === DictKind.STRING).map((e) => [e.ref, e.value]),
  );
  const resEntry = snap.dictEntries.find((e) => e.kind === DictKind.RESOURCE);
  assert.ok(resEntry, 'ResourceEntry must exist in Dictionary v2');
  const out = new Map();
  for (const attr of resEntry.attributes) {
    const k = strings.get(attr.keyRef);
    assert.ok(typeof k === 'string', `missing string for keyRef ${attr.keyRef}`);
    assert.equal(out.has(k), false, `duplicate resource attribute key: ${k}`);
    out.set(k, attr.value);
  }
  return out;
}

describe('OpenTelemetry Resource SDK defaults & env resolution', () => {
  it('computes default service.name from executable path with fallback', () => {
    assert.equal(defaultServiceName('/usr/bin/node'), 'unknown_service:node');
    assert.equal(defaultServiceName(''), 'unknown_service');
    assert.equal(defaultServiceName('   '), 'unknown_service');
    assert.equal(defaultServiceName('/'), 'unknown_service');
  });

  it('parses OTEL_RESOURCE_ATTRIBUTES with percent-decoding, trimming, and malformed pair skipping', () => {
    const raw =
      ' cloud.region = us%20east%2C1 , eq.val = a%3Db , ' +
      'utf8.val = %E6%97%A5%E6%9C%AC%E8%AA%9E%F0%9F%9A%80 , ' +
      'plus.val = a+b , padded = %20hi%20 , empty.val = , ' +
      'no_equals , =empty_key , bad.hex = %ZZ , bad.trunc = %2 , ' +
      'bad.utf8 = %FF%FE , , dup = first , dup = second ';
    const parsed = parseOtelResourceAttributes(raw);
    assert.deepEqual(parsed, {
      'cloud.region': 'us east,1',
      'eq.val': 'a=b',
      'utf8.val': '日本語🚀',
      'plus.val': 'a+b',
      padded: ' hi ',
      'empty.val': '',
      dup: 'second',
    });
  });

  it('enforces precedence: defaults < OTEL_RESOURCE_ATTRIBUTES < OTEL_SERVICE_NAME < programmatic', () => {
    // 1. Defaults only
    const r0 = resolveResourceAttributes(undefined, {}, '/usr/bin/node');
    assert.deepEqual(r0, {
      'service.name': 'unknown_service:node',
      'telemetry.sdk.name': TELEMETRY_SDK_NAME,
      'telemetry.sdk.language': TELEMETRY_SDK_LANGUAGE,
      'telemetry.sdk.version': TELEMETRY_SDK_VERSION,
    });
    const pkgVersion = JSON.parse(
      readFileSync(new URL('../package.json', import.meta.url), 'utf8'),
    ).version;
    assert.equal(TELEMETRY_SDK_NAME, 'otlp-mmap');
    assert.equal(TELEMETRY_SDK_LANGUAGE, 'nodejs');
    assert.equal(TELEMETRY_SDK_VERSION, pkgVersion);
    assert.notEqual(TELEMETRY_SDK_VERSION, 'unknown');

    // 2. OTEL_RESOURCE_ATTRIBUTES overrides default service.name
    const r1 = resolveResourceAttributes(
      undefined,
      { OTEL_RESOURCE_ATTRIBUTES: 'service.name=attr-svc,env=prod' },
      '/usr/bin/node',
    );
    assert.equal(r1['service.name'], 'attr-svc');
    assert.equal(r1['env'], 'prod');

    // 3. OTEL_SERVICE_NAME overrides OTEL_RESOURCE_ATTRIBUTES service.name
    const r2 = resolveResourceAttributes(
      undefined,
      {
        OTEL_RESOURCE_ATTRIBUTES: 'service.name=attr-svc,env=prod',
        OTEL_SERVICE_NAME: 'env-svc',
      },
      '/usr/bin/node',
    );
    assert.equal(r2['service.name'], 'env-svc');
    assert.equal(r2['env'], 'prod');

    // 4. Blank OTEL_SERVICE_NAME treated as unset
    const rBlank = resolveResourceAttributes(
      undefined,
      {
        OTEL_RESOURCE_ATTRIBUTES: 'service.name=attr-svc',
        OTEL_SERVICE_NAME: '   ',
      },
      '/usr/bin/node',
    );
    assert.equal(rBlank['service.name'], 'attr-svc');

    // 5. Explicit serviceName overrides OTEL_SERVICE_NAME
    const r3 = resolveResourceAttributes(
      { serviceName: 'code-svc' },
      {
        OTEL_RESOURCE_ATTRIBUTES: 'service.name=attr-svc,env=prod',
        OTEL_SERVICE_NAME: 'env-svc',
      },
      '/usr/bin/node',
    );
    assert.equal(r3['service.name'], 'code-svc');

    // 6. Explicit resource.attributes wins over everything (including cross-type override)
    const r4 = resolveResourceAttributes(
      {
        serviceName: 'code-svc',
        attributes: {
          'service.name': 'attr-override-svc',
          env: 'staging',
          count: 42,
        },
      },
      {
        OTEL_RESOURCE_ATTRIBUTES: 'service.name=attr-svc,env=prod,count=99',
        OTEL_SERVICE_NAME: 'env-svc',
      },
      '/usr/bin/node',
    );
    assert.equal(r4['service.name'], 'attr-override-svc');
    assert.equal(r4['env'], 'staging');
    assert.equal(r4['count'], 42);
  });

  it('writes default and env-resolved resource attributes to mmap Dictionary v2', async () => {
    const prevResAttrs = process.env.OTEL_RESOURCE_ATTRIBUTES;
    const prevSvcName = process.env.OTEL_SERVICE_NAME;
    try {
      await withTempDir(async (dir) => {
        // Defaults only
        delete process.env.OTEL_RESOURCE_ATTRIBUTES;
        delete process.env.OTEL_SERVICE_NAME;
        const f1 = join(dir, 'defaults.otlp');
        const sdk1 = initOtlpMmap({
          path: f1,
          preset: 'edge',
          observableIntervalMs: 0,
          heartbeatIntervalMs: 0,
        });
        await sdk1.shutdown();
        const m1 = readResourceMap(f1);
        assert.ok(String(m1.get('service.name')).startsWith('unknown_service'));
        assert.equal(m1.get('telemetry.sdk.name'), 'otlp-mmap');
        assert.equal(m1.get('telemetry.sdk.language'), 'nodejs');
        assert.equal(m1.get('telemetry.sdk.version'), TELEMETRY_SDK_VERSION);

        // Env vars without programmatic override
        process.env.OTEL_RESOURCE_ATTRIBUTES =
          'service.name=attr-svc,cloud.region=us%20east%2C1,team=obs';
        process.env.OTEL_SERVICE_NAME = 'env-svc';
        const f2 = join(dir, 'env.otlp');
        const sdk2 = initOtlpMmap({
          path: f2,
          preset: 'edge',
          observableIntervalMs: 0,
          heartbeatIntervalMs: 0,
        });
        await sdk2.shutdown();
        const m2 = readResourceMap(f2);
        assert.equal(m2.get('service.name'), 'env-svc');
        assert.equal(m2.get('cloud.region'), 'us east,1');
        assert.equal(m2.get('team'), 'obs');
        assert.equal(m2.get('telemetry.sdk.name'), 'otlp-mmap');
        assert.equal(m2.get('telemetry.sdk.language'), 'nodejs');

        // Programmatic override
        const f3 = join(dir, 'override.otlp');
        const sdk3 = initOtlpMmap({
          path: f3,
          preset: 'edge',
          observableIntervalMs: 0,
          heartbeatIntervalMs: 0,
          resource: {
            serviceName: 'explicit-svc',
            attributes: { team: 'platform' },
          },
        });
        await sdk3.shutdown();
        const m3 = readResourceMap(f3);
        assert.equal(m3.get('service.name'), 'explicit-svc');
        assert.equal(m3.get('team'), 'platform');
        assert.equal(m3.get('cloud.region'), 'us east,1');
      });
    } finally {
      if (prevResAttrs === undefined) {
        delete process.env.OTEL_RESOURCE_ATTRIBUTES;
      } else {
        process.env.OTEL_RESOURCE_ATTRIBUTES = prevResAttrs;
      }
      if (prevSvcName === undefined) {
        delete process.env.OTEL_SERVICE_NAME;
      } else {
        process.env.OTEL_SERVICE_NAME = prevSvcName;
      }
    }
  });
});
