import { basename } from 'node:path';
import { diag } from '@opentelemetry/api';
import type { ResourceConfig } from './types.js';
import { TELEMETRY_SDK_VERSION } from './version.js';

export const TELEMETRY_SDK_NAME = 'otlp-mmap';
export const TELEMETRY_SDK_LANGUAGE = 'nodejs';
export { TELEMETRY_SDK_VERSION };

/**
 * Computes the OpenTelemetry semantic convention default `service.name`:
 * `unknown_service:<process.executable.name>`, or `unknown_service` if unavailable.
 */
export function defaultServiceName(execPath?: string): string {
  const exe = execPath ?? process.execPath;
  if (typeof exe === 'string') {
    const trimmed = exe.trim();
    if (trimmed.length > 0) {
      const base = basename(trimmed);
      if (base.length > 0 && base !== '.' && base !== '/') {
        return `unknown_service:${base}`;
      }
    }
  }
  return 'unknown_service';
}

/**
 * Strictly decodes RFC 3986 percent-encoded UTF-8 strings (`%XX`).
 * Preserves `+` literally and returns `null` on malformed escapes or invalid UTF-8.
 */
export function percentDecode(input: string): string | null {
  if (!input.includes('%')) {
    return input;
  }
  try {
    return decodeURIComponent(input);
  } catch {
    return null;
  }
}

/**
 * Parses `OTEL_RESOURCE_ATTRIBUTES` per the OpenTelemetry Resource SDK specification.
 * Trims unencoded whitespace before percent-decoding so `%20` boundary spaces are preserved.
 * Malformed pairs are ignored without throwing.
 */
export function parseOtelResourceAttributes(raw: string): Record<string, string> {
  const out: Record<string, string> = {};
  if (!raw || raw.trim().length === 0) {
    return out;
  }
  for (const entry of raw.split(',')) {
    const trimmed = entry.trim();
    if (trimmed.length === 0) {
      continue;
    }
    const eq = trimmed.indexOf('=');
    if (eq <= 0) {
      diag.warn('otlp-mmap: ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry', trimmed);
      continue;
    }
    const rawKey = trimmed.slice(0, eq).trim();
    if (rawKey.length === 0) {
      diag.warn('otlp-mmap: ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry (empty key)', trimmed);
      continue;
    }
    const rawVal = trimmed.slice(eq + 1).trim();
    const key = percentDecode(rawKey);
    if (key === null || key.length === 0) {
      diag.warn(
        'otlp-mmap: ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry (invalid key encoding)',
        trimmed,
      );
      continue;
    }
    const val = percentDecode(rawVal);
    if (val === null) {
      diag.warn(
        'otlp-mmap: ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry (invalid value encoding)',
        trimmed,
      );
      continue;
    }
    out[key] = val;
  }
  return out;
}

/**
 * Resolves final resource attributes in strict OpenTelemetry precedence order:
 * SDK defaults < `OTEL_RESOURCE_ATTRIBUTES` < `OTEL_SERVICE_NAME`
 * < explicit `resource.serviceName` < explicit `resource.attributes`.
 */
export function resolveResourceAttributes(
  resource?: ResourceConfig,
  env: Record<string, string | undefined> = process.env,
  execPath?: string,
): Record<string, unknown> {
  // 1. SDK defaults
  const merged: Record<string, unknown> = {
    'service.name': defaultServiceName(execPath),
    'telemetry.sdk.name': TELEMETRY_SDK_NAME,
    'telemetry.sdk.language': TELEMETRY_SDK_LANGUAGE,
    'telemetry.sdk.version': TELEMETRY_SDK_VERSION,
  };

  // 2. OTEL_RESOURCE_ATTRIBUTES
  const rawResAttrs = env['OTEL_RESOURCE_ATTRIBUTES'];
  if (typeof rawResAttrs === 'string' && rawResAttrs.trim().length > 0) {
    const parsed = parseOtelResourceAttributes(rawResAttrs);
    for (const [k, v] of Object.entries(parsed)) {
      merged[k] = v;
    }
  }

  // 3. OTEL_SERVICE_NAME (overrides OTEL_RESOURCE_ATTRIBUTES service.name)
  const envSvc = env['OTEL_SERVICE_NAME'];
  if (typeof envSvc === 'string' && envSvc.trim().length > 0) {
    merged['service.name'] = envSvc.trim();
  }

  // 4. Explicit programmatic serviceName
  if (typeof resource?.serviceName === 'string' && resource.serviceName.length > 0) {
    merged['service.name'] = resource.serviceName;
  }

  // 5. Explicit programmatic resource.attributes (highest precedence)
  if (resource?.attributes) {
    for (const [k, v] of Object.entries(resource.attributes)) {
      if (k.length > 0 && v !== undefined && v !== null) {
        merged[k] = v;
      }
    }
  }

  return merged;
}
