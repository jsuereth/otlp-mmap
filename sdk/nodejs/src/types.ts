import type { TimeInput } from '@opentelemetry/api';
import type {
  NativeLaneConfig,
  NativeOverflowConfig,
  NativeOverflowConfigInput,
  OverflowProfile,
} from './native.js';
import { native } from './native.js';

export type SizingPreset = 'light' | 'edge' | 'standard' | 'high' | 'extreme' | 'minimal';

export type OverflowConfigOptions = NativeOverflowConfigInput;

export const OverflowConfig = {
  /** Default Production profile: block_timeout (2ms) on metrics & traces, drop on logs. */
  production(opts?: { timeoutMs?: number; deadCollectorMs?: number }): NativeOverflowConfig {
    return {
      metrics: 'block_timeout',
      traces: 'block_timeout',
      logs: 'drop',
      timeoutMs: opts?.timeoutMs ?? 2,
      deadCollectorMs: opts?.deadCollectorMs ?? 5000,
    };
  },
  /** Critical lossless profile: block on all 3 lanes, guarded by deadCollectorMs unless 0. */
  critical(opts?: { deadCollectorMs?: number }): NativeOverflowConfig {
    return {
      metrics: 'block',
      traces: 'block',
      logs: 'block',
      timeoutMs: 2,
      deadCollectorMs: opts?.deadCollectorMs ?? 5000,
    };
  },
  /** Explicit ultra-low-latency opt-in: non-blocking drop on all 3 lanes. */
  dropAll(): NativeOverflowConfig {
    return {
      metrics: 'drop',
      traces: 'drop',
      logs: 'drop',
      timeoutMs: 2,
      deadCollectorMs: 5000,
    };
  },
  fromProfile(profile: OverflowProfile | 'drop_all'): NativeOverflowConfig {
    if (profile === 'critical') return OverflowConfig.critical();
    if (profile === 'drop_all') return OverflowConfig.dropAll();
    return OverflowConfig.production();
  },
} as const;

export interface ResourceConfig {
  serviceName?: string;
  schemaUrl?: string;
  attributes?: Record<string, unknown>;
}

export interface OtlpMmapConfig {
  /** Path to the shared memory-mapped telemetry file (e.g. /otlp/export/nodejs.otlp). */
  path: string;
  /** Ring/dictionary sizing preset. Defaults to 'standard'. */
  preset?: SizingPreset;
  /** Attach to an existing mmap file (e.g. from worker_threads). */
  attach?: boolean;
  /** Enable Codec 0x02 Columnar SoA micro-batching for metrics (default true). */
  useColumnarMetrics?: boolean;
  /** Flush interval for Codec 0x02 metrics micro-batcher in ms (<= 2 ms per spec, default 2). */
  metricsFlushIntervalMs?: number;
  /** Producer heartbeat update interval in ms (default 1000, 0 disables timer). */
  heartbeatIntervalMs?: number;
  /** Observable metrics collection interval in ms (default 1000, 0 disables timer). */
  observableIntervalMs?: number;
  /** Resource metadata for all scopes created by this client. */
  resource?: ResourceConfig;
  /** Explicit feature flags override. */
  featureFlags?: number;
  /** Explicit initial dictionary capacity in bytes. */
  initialDictCapacity?: number;
  /** Hard dictionary size budget in bytes (default 64 MiB). */
  maxDictBytes?: number;
  /** Max entries in the AttributeSet interning cache (default 16384). */
  maxAttrSetCache?: number;
  /** Max entries in the string/key interning caches (default 16384). */
  maxStringCache?: number;
  /** Timeout in ms when acquiring cross-process dictionary write lock (default 2000). */
  dictLockTimeoutMs?: number;
  /** Explicit per-lane ring configuration [metrics, traces, logs]. */
  lanes?: [NativeLaneConfig, NativeLaneConfig, NativeLaneConfig];
  /** Named overflow profile ('production' default, 'critical', 'drop_all') or explicit per-lane config. */
  overflow?: OverflowProfile | 'drop_all' | OverflowConfigOptions;
}

export function timeInputToUnixNanoOpt(input?: TimeInput): bigint | undefined {
  if (input === undefined) {
    return undefined;
  }
  if (typeof input === 'number') {
    if (!Number.isFinite(input)) {
      return undefined;
    }
    if (input <= 0) {
      return 0n;
    }
    // Milliseconds since epoch
    return BigInt(Math.trunc(input)) * 1_000_000n;
  }
  if (input instanceof Date) {
    const ms = input.getTime();
    if (!Number.isFinite(ms)) {
      return undefined;
    }
    if (ms <= 0) {
      return 0n;
    }
    return BigInt(Math.trunc(ms)) * 1_000_000n;
  }
  if (Array.isArray(input) && input.length === 2) {
    const sec = input[0];
    const ns = input[1];
    if (
      typeof sec !== 'number' ||
      typeof ns !== 'number' ||
      !Number.isFinite(sec) ||
      !Number.isFinite(ns)
    ) {
      return undefined;
    }
    // HrTime: [seconds, nanoseconds]
    const total = BigInt(Math.trunc(sec)) * 1_000_000_000n + BigInt(Math.trunc(ns));
    return total < 0n ? 0n : total;
  }
  return undefined;
}

export function timeInputToUnixNano(input?: TimeInput): bigint {
  return timeInputToUnixNanoOpt(input) ?? native.nowUnixNano();
}

export function hexToFixedBytes(hex: string, byteLen: number): Buffer {
  const buf = Buffer.from(hex, 'hex');
  if (buf.length !== byteLen) {
    throw new Error(`Expected ${byteLen * 2} hex chars, got ${hex.length}`);
  }
  return buf;
}

export function spanContextHexToIdBuf24(traceIdHex: string, spanIdHex: string): Buffer {
  if (traceIdHex.length !== 32 || spanIdHex.length !== 16) {
    throw new Error(`Invalid SpanContext hex lengths: ${traceIdHex.length}, ${spanIdHex.length}`);
  }
  const buf = Buffer.allocUnsafe(24);
  if (buf.write(traceIdHex, 0, 16, 'hex') !== 16 || buf.write(spanIdHex, 16, 8, 'hex') !== 8) {
    throw new Error('Invalid hex characters in SpanContext');
  }
  return buf;
}

export function bytesToHex(bytes: Uint8Array): string {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('hex');
}
