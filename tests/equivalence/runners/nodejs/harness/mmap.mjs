import { mkdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { initOtlpMmap } from '@jsuereth/otlp-mmap';
import { DEFAULT_SERVICE_NAME, getSdkResource } from './resource.mjs';

/**
 * Execute a scenario against the OTLP-MMAP Node.js SDK writing to opts.mmapFile
 * (or opts.mmapDir for multi-file scenario H2).
 *
 * @param {import('../scenarios/registry.mjs').ScenarioDescriptor} desc
 * @param {{
 *   mmapFile?: string,
 *   mmapDir?: string,
 *   flushSleepMs?: number,
 * }} opts
 */
export async function runMmap(desc, opts) {
  if (desc.id === 'H2') {
    await runMmapMultiFileH2(desc, opts);
    return;
  }

  if (!opts.mmapFile) {
    throw new Error('--mmap-file is required in mmap mode');
  }

  mkdirSync(dirname(opts.mmapFile), { recursive: true });

  const { schemaUrl, attributes } = getSdkResource(desc.id);
  const sdk = initOtlpMmap({
    path: opts.mmapFile,
    preset: 'standard',
    observableIntervalMs: 0, // deterministic async collection strictly on flush()
    heartbeatIntervalMs: 0,
    resource: {
      serviceName: attributes['service.name'],
      schemaUrl: schemaUrl || undefined,
      attributes,
    },
  });

  // Allow collector's 150ms periodic reader to harvest each cycle cleanly before the next cycle.
  const flushSleepMs = opts.flushSleepMs ?? 350;
  const flushFn = async () => {
    await sdk.flush();
    if (flushSleepMs > 0) {
      await delay(flushSleepMs);
    }
  };

  let runErr = null;
  try {
    await desc.run(sdk.tracerProvider, sdk.meterProvider, sdk.loggerProvider, flushFn);
  } catch (err) {
    runErr = err;
  }

  let shutErr = null;
  try {
    await sdk.flush();
    await sdk.shutdown();
  } catch (err) {
    shutErr = err;
  }

  if (runErr) throw runErr;
  if (shutErr) throw shutErr;
}

/**
 * Multi-file H2 orchestration writing both audit-app.otlp (critical policy via
 * file_starts_with: "audit-") and app.otlp (best_effort policy via file_glob: "*.otlp")
 * inside opts.mmapDir.
 */
async function runMmapMultiFileH2(desc, opts) {
  const dir = opts.mmapDir || (opts.mmapFile ? dirname(opts.mmapFile) : '');
  if (!dir) {
    throw new Error('--mmap-dir (or --mmap-file) is required for scenario H2');
  }
  mkdirSync(dir, { recursive: true });

  const targets = [
    { filename: 'audit-app.otlp', serviceName: 'audit-svc' },
    { filename: 'app.otlp', serviceName: DEFAULT_SERVICE_NAME },
  ];

  const errors = [];
  for (const target of targets) {
    const filePath = join(dir, target.filename);
    const sdk = initOtlpMmap({
      path: filePath,
      preset: 'standard',
      observableIntervalMs: 0,
      heartbeatIntervalMs: 0,
      resource: {
        serviceName: target.serviceName,
        attributes: {
          'service.name': target.serviceName,
        },
      },
    });

    const flushFn = async () => {
      await sdk.flush();
    };

    try {
      await desc.run(sdk.tracerProvider, sdk.meterProvider, sdk.loggerProvider, flushFn);
    } catch (err) {
      errors.push(new Error(`run H2 workload on ${target.filename}: ${err.message}`));
    }

    try {
      await sdk.flush();
      await sdk.shutdown();
    } catch (err) {
      errors.push(new Error(`shutdown H2 provider ${target.filename}: ${err.message}`));
    }
  }

  if (errors.length > 0) {
    throw new AggregateError(errors, errors.map((e) => e.message).join('; '));
  }
}
