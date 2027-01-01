import {
  native,
  type NativeMmapWriter,
  type NativeOverflowConfig,
  type NativeWriterStats,
} from './native.js';
import { DiagRateLimiter } from './ratelimit.js';
import { resolveResourceAttributes } from './resource.js';
import type { OtlpMmapConfig } from './types.js';

export type ObservableCollectorFn = () => void | Promise<void>;

interface CachedTlvEntry {
  buf: Buffer;
  frozen: boolean;
  keys: string[];
  vals: unknown[];
}

function matchesAttrSnapshot(
  attrs: Record<string, unknown>,
  keys: string[],
  vals: unknown[],
): boolean {
  let count = 0;
  for (const k in attrs) {
    if (!Object.prototype.hasOwnProperty.call(attrs, k)) continue;
    if (k.length === 0) continue;
    const v = attrs[k];
    if (v === undefined || v === null) continue;
    if (count >= keys.length || keys[count] !== k || !Object.is(v, vals[count])) {
      return false;
    }
    count++;
  }
  return count === keys.length;
}

export function canonicalScopeAttrsKey(attrs?: Record<string, unknown>): string {
  if (!attrs) return '';
  const keys: string[] = [];
  for (const k in attrs) {
    if (!Object.prototype.hasOwnProperty.call(attrs, k)) continue;
    if (k.length === 0) continue;
    const v = attrs[k];
    if (v === undefined || v === null) continue;
    keys.push(k);
  }
  if (keys.length === 0) return '';
  keys.sort();
  let out = '';
  for (let i = 0; i < keys.length; i++) {
    const k = keys[i]!;
    const v = attrs[k];
    let vs: string;
    try {
      if (typeof v === 'bigint') {
        vs = `bigint:${v.toString()}`;
      } else {
        vs = `${typeof v}:${JSON.stringify(v)}`;
      }
    } catch {
      vs = `${typeof v}:${String(v)}`;
    }
    out += `${k}=${vs}\0`;
  }
  return out;
}

export class OtlpMmapClient {
  readonly writer: NativeMmapWriter;
  readonly resourceRef: number;
  readonly path: string;
  /** @internal Rate-limited diagnostic logger for repeated hot-path write/timer errors. */
  readonly writeErrDiag = new DiagRateLimiter();
  /** @internal Rate-limited diagnostic logger for repeated async metric callback errors. */
  readonly callbackErrDiag = new DiagRateLimiter();

  private readonly scopeCache = new Map<string, number>();
  private readonly keyRefCache = new Map<string, number>();
  private readonly maxStringCache: number;
  private readonly tlvAttrCache = new WeakMap<object, CachedTlvEntry | null>();
  private readonly attrScratch = Buffer.allocUnsafe(16384);
  private attrScratchInUse = false;
  /** @internal Buffer holding the bytes from the most recent encodeAttrsFast() call. */
  _lastAttrsBuf: Buffer = this.attrScratch;
  private readonly observableCollectors = new Set<ObservableCollectorFn>();
  private metricsFlushTimer: ReturnType<typeof setInterval> | null = null;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private observableTimer: ReturnType<typeof setInterval> | null = null;
  private readonly observableIntervalMs: number;
  private closed = false;

  constructor(config: OtlpMmapConfig) {
    this.path = config.path;
    this.maxStringCache = config.maxStringCache ?? 16384;
    this.writer = new native.MmapWriter({
      path: config.path,
      preset: config.preset ?? 'standard',
      attach: config.attach ?? false,
      useColumnarMetrics: config.useColumnarMetrics ?? true,
      featureFlags: config.featureFlags,
      initialDictCapacity: config.initialDictCapacity,
      maxDictBytes: config.maxDictBytes,
      maxAttrSetCache: config.maxAttrSetCache,
      maxStringCache: this.maxStringCache,
      dictLockTimeoutMs: config.dictLockTimeoutMs,
      lanes: config.lanes,
      overflow: config.overflow,
    });

    // Intern Resource entry with OTel SDK defaults + OTEL_RESOURCE_ATTRIBUTES + OTEL_SERVICE_NAME + user overrides
    const resAttrs = resolveResourceAttributes(config.resource);
    this.resourceRef = this.writer.internResource({
      schemaUrl: config.resource?.schemaUrl,
      attributes: resAttrs,
    });

    // Codec 0x02 Metrics micro-batcher timer (spec requires <= 2 ms flush bound)
    const useColumnar = config.useColumnarMetrics ?? true;
    const flushMs = Math.min(Math.max(config.metricsFlushIntervalMs ?? 2, 1), 2);
    if (useColumnar) {
      this.metricsFlushTimer = setInterval(() => {
        if (!this.closed) {
          try {
            this.writer.flushMetrics();
          } catch (err) {
            this.writeErrDiag.error('otlp-mmap: background metrics flush failed', err);
          }
        }
      }, flushMs);
      this.metricsFlushTimer.unref();
    }

    // Periodic producer heartbeat (RECOMMENDED every 1 s)
    const heartbeatMs = config.heartbeatIntervalMs ?? 1000;
    if (heartbeatMs > 0) {
      this.heartbeatTimer = setInterval(() => {
        if (!this.closed) {
          try {
            this.writer.updateHeartbeat();
          } catch (err) {
            this.writeErrDiag.error('otlp-mmap: heartbeat update failed', err);
          }
        }
      }, heartbeatMs);
      this.heartbeatTimer.unref();
    }

    this.observableIntervalMs = config.observableIntervalMs ?? 1000;
  }

  /** @internal Safely increment drop counters when SDK drops telemetry on error (N-07). */
  recordDrop(laneIdx: number, payloadBytes = 0): void {
    try {
      this.writer.recordDrop(laneIdx, payloadBytes);
    } catch (err) {
      if (!this.closed) {
        this.writeErrDiag.debug('otlp-mmap: failed to record drop counter', err);
      }
    }
  }

  getScopeRef(
    name: string,
    version = '',
    schemaUrl = '',
    attributes?: Record<string, unknown>,
  ): number {
    const attrKey = canonicalScopeAttrsKey(attributes);
    const key = `${name}\0${version}\0${schemaUrl}\0${attrKey}`;
    const cached = this.scopeCache.get(key);
    if (cached !== undefined) {
      return cached;
    }
    const ref = this.writer.internScope({
      resourceRef: this.resourceRef,
      name,
      version: version || undefined,
      schemaUrl: schemaUrl || undefined,
      attributes: attrKey.length > 0 ? attributes : undefined,
    });
    this.scopeCache.set(key, ref);
    return ref;
  }

  /** @internal O(1) bounded JS-cached Dictionary v2 string interning (N-07). */
  internStringCached(s: string): number {
    if (s.length === 0) return 0;
    let ref = this.keyRefCache.get(s);
    if (ref === undefined) {
      ref = this.writer.internString(s);
      if (this.keyRefCache.size < this.maxStringCache) {
        this.keyRefCache.set(s, ref);
      }
    }
    return ref;
  }

  /**
   * @internal Encodes plain JS attributes into `[u16 LE count | TlvAttr bytes]`.
   * Reused object references hit a 2-hit WeakMap cache with mutation validation
   * (zero-iteration fast path for Object.freeze'd objects; cheap key/value check for
   * mutable objects so mutations never return stale bytes). Re-entrant calls (e.g. from
   * JS property getters) fall back to a local Buffer instead of corrupting attrScratch.
   */
  encodeAttrsFast(attrs: Record<string, unknown>): number {
    const cached = this.tlvAttrCache.get(attrs);
    if (cached !== undefined && cached !== null) {
      if (cached.frozen || matchesAttrSnapshot(attrs, cached.keys, cached.vals)) {
        this._lastAttrsBuf = cached.buf;
        return cached.buf.length;
      }
      // Object was mutated since caching — invalidate stale cache entry and re-encode
      this.tlvAttrCache.delete(attrs);
    }

    const useLocal = this.attrScratchInUse;
    const targetBuf = useLocal ? Buffer.allocUnsafe(16384) : this.attrScratch;
    const promoting = cached === null && !useLocal;
    const frozen = promoting ? Object.isFrozen(attrs) : false;
    const snapKeys = promoting && !frozen ? ([] as string[]) : null;
    const snapVals = promoting && !frozen ? ([] as unknown[]) : null;
    if (!useLocal) {
      this.attrScratchInUse = true;
    }
    let len: number;
    try {
      len = this.encodeAttrsIntoBuffer(attrs, targetBuf, snapKeys, snapVals);
    } finally {
      if (!useLocal) {
        this.attrScratchInUse = false;
      }
    }
    if (len < 0) return -1;

    if (promoting) {
      // 2nd hit on the same object reference: promote to WeakMap cache!
      const copy = Buffer.allocUnsafe(len);
      targetBuf.copy(copy, 0, 0, len);
      this.tlvAttrCache.set(attrs, {
        buf: copy,
        frozen,
        keys: snapKeys ?? [],
        vals: snapVals ?? [],
      });
      this._lastAttrsBuf = copy;
      return len;
    }
    // 1st hit (or post-mutation / re-entrant encode): record sentinel without allocating a Buffer
    if (!useLocal) {
      this.tlvAttrCache.set(attrs, null);
    }
    this._lastAttrsBuf = targetBuf;
    return len;
  }

  private encodeAttrsIntoBuffer(
    attrs: Record<string, unknown>,
    buf: Buffer,
    snapKeys: string[] | null,
    snapVals: unknown[] | null,
  ): number {
    const limit = buf.length - 16;
    let pos = 2;
    let count = 0;

    for (const key in attrs) {
      if (!Object.prototype.hasOwnProperty.call(attrs, key)) continue;
      if (key.length === 0) continue;
      const val = attrs[key];
      if (val === undefined || val === null) continue;

      let keyRef = this.keyRefCache.get(key);
      if (keyRef === undefined) {
        keyRef = this.writer.internString(key);
        if (this.keyRefCache.size < this.maxStringCache) {
          this.keyRefCache.set(key, keyRef);
        }
      }
      if (keyRef > 0xffff_ffff) return -1;

      const t = typeof val;
      if (t === 'string') {
        const s = val as string;
        const slen = s.length;
        if (slen <= 85) {
          if (pos + 6 + slen * 3 > limit) return -1;
          buf[pos] = 0x81; // ValKind.STRING | TAG_SHORT_LEN
          buf.writeUInt32LE(keyRef, pos + 1);
          const written = buf.write(s, pos + 6, 255, 'utf8');
          buf[pos + 5] = written;
          pos += 6 + written;
        } else {
          const blen = Buffer.byteLength(s, 'utf8');
          if (blen > 65535 || pos + 7 + blen > limit) return -1;
          if (blen <= 255) {
            buf[pos] = 0x81;
            buf.writeUInt32LE(keyRef, pos + 1);
            buf[pos + 5] = blen;
            buf.write(s, pos + 6, blen, 'utf8');
            pos += 6 + blen;
          } else {
            buf[pos] = 0x01; // ValKind.STRING
            buf.writeUInt32LE(keyRef, pos + 1);
            buf.writeUInt16LE(blen, pos + 5);
            buf.write(s, pos + 7, blen, 'utf8');
            pos += 7 + blen;
          }
        }
      } else if (t === 'number') {
        const n = val as number;
        if (pos + 13 > limit) return -1;
        if ((n | 0) === n && (n !== 0 || 1 / n > 0)) {
          buf[pos] = 4; // ValKind.INT32
          buf.writeUInt32LE(keyRef, pos + 1);
          buf.writeInt32LE(n, pos + 5);
          pos += 9;
        } else if (Number.isSafeInteger(n) && (n !== 0 || 1 / n > 0)) {
          buf[pos] = 5; // ValKind.INT64
          buf.writeUInt32LE(keyRef, pos + 1);
          buf.writeBigInt64LE(BigInt(n), pos + 5);
          pos += 13;
        } else {
          buf[pos] = 6; // ValKind.DOUBLE
          buf.writeUInt32LE(keyRef, pos + 1);
          buf.writeDoubleLE(n, pos + 5);
          pos += 13;
        }
      } else if (t === 'boolean') {
        if (pos + 5 > limit) return -1;
        buf[pos] = val ? 3 : 2; // BOOL_TRUE : BOOL_FALSE
        buf.writeUInt32LE(keyRef, pos + 1);
        pos += 5;
      } else {
        // Arrays, nested KVLIST objects, Buffers, BigInts -> delegate to C++ recursive encoder
        return -1;
      }

      if (snapKeys !== null && snapVals !== null) {
        snapKeys.push(key);
        snapVals.push(val);
      }
      if (++count > 65535) return -1;
    }

    buf.writeUInt16LE(count, 0);
    return pos;
  }

  registerObservableCollector(fn: ObservableCollectorFn): void {
    this.observableCollectors.add(fn);
    if (this.observableTimer === null && this.observableIntervalMs > 0 && !this.closed) {
      this.observableTimer = setInterval(() => {
        if (!this.closed) {
          void this.collectObservables().catch((err) => {
            this.callbackErrDiag.error('otlp-mmap: observable collection timer failed', err);
          });
        }
      }, this.observableIntervalMs);
      this.observableTimer.unref();
    }
  }

  async collectObservables(): Promise<void> {
    if (this.closed) return;
    for (const fn of this.observableCollectors) {
      try {
        await fn();
      } catch (err) {
        this.callbackErrDiag.error('otlp-mmap: observable collector failed', err);
      }
    }
  }

  async flush(): Promise<void> {
    if (this.closed) return;
    await this.collectObservables();
    this.writer.flushMetrics();
  }

  drain(): void {
    if (this.closed) return;
    this.writer.drain();
  }

  async shutdown(): Promise<void> {
    if (this.closed) return;
    if (this.metricsFlushTimer !== null) {
      clearInterval(this.metricsFlushTimer);
      this.metricsFlushTimer = null;
    }
    if (this.heartbeatTimer !== null) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.observableTimer !== null) {
      clearInterval(this.observableTimer);
      this.observableTimer = null;
    }
    await this.collectObservables();
    this.closed = true;
    this.writer.shutdown();
  }

  getStats(): NativeWriterStats {
    return this.writer.getStats();
  }

  getOverflowConfig(): NativeOverflowConfig {
    return this.writer.getOverflowConfig();
  }

  isClosed(): boolean {
    return this.closed;
  }
}
