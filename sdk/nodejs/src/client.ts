import { native, type NativeMmapWriter, type NativeWriterStats } from './native.js';
import type { OtlpMmapConfig } from './types.js';

export type ObservableCollectorFn = () => void | Promise<void>;

export class OtlpMmapClient {
  readonly writer: NativeMmapWriter;
  readonly resourceRef: number;
  readonly path: string;

  private readonly scopeCache = new Map<string, number>();
  private readonly keyRefCache = new Map<string, number>();
  private readonly tlvAttrCache = new WeakMap<object, Buffer | null>();
  private readonly attrScratch = Buffer.allocUnsafe(16384);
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
    this.writer = new native.MmapWriter({
      path: config.path,
      preset: config.preset ?? 'standard',
      attach: config.attach ?? false,
      useColumnarMetrics: config.useColumnarMetrics ?? true,
      featureFlags: config.featureFlags,
      initialDictCapacity: config.initialDictCapacity,
      maxDictBytes: config.maxDictBytes,
      maxAttrSetCache: config.maxAttrSetCache,
      lanes: config.lanes,
    });

    // Intern default Resource entry
    const resAttrs: Record<string, unknown> = { ...(config.resource?.attributes ?? {}) };
    if (config.resource?.serviceName && resAttrs['service.name'] === undefined) {
      resAttrs['service.name'] = config.resource.serviceName;
    }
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
          this.writer.flushMetrics();
        }
      }, flushMs);
      this.metricsFlushTimer.unref();
    }

    // Periodic producer heartbeat (RECOMMENDED every 1 s)
    const heartbeatMs = config.heartbeatIntervalMs ?? 1000;
    if (heartbeatMs > 0) {
      this.heartbeatTimer = setInterval(() => {
        if (!this.closed) {
          this.writer.updateHeartbeat();
        }
      }, heartbeatMs);
      this.heartbeatTimer.unref();
    }

    this.observableIntervalMs = config.observableIntervalMs ?? 1000;
  }

  getScopeRef(name: string, version = '', schemaUrl = ''): number {
    const key = `${name}\0${version}\0${schemaUrl}`;
    const cached = this.scopeCache.get(key);
    if (cached !== undefined) {
      return cached;
    }
    const ref = this.writer.internScope({
      resourceRef: this.resourceRef,
      name,
      version: version || undefined,
      schemaUrl: schemaUrl || undefined,
    });
    this.scopeCache.set(key, ref);
    return ref;
  }

  /** @internal O(1) JS-cached Dictionary v2 string interning. */
  internStringCached(s: string): number {
    if (s.length === 0) return 0;
    let ref = this.keyRefCache.get(s);
    if (ref === undefined) {
      ref = this.writer.internString(s);
      this.keyRefCache.set(s, ref);
    }
    return ref;
  }

  /**
   * @internal Encodes plain JS attributes into `[u16 LE count | TlvAttr bytes]`.
   * Reused object references hit a 2-hit WeakMap cache; fresh primitive objects encode into
   * the reusable scratch Buffer with zero allocations. Returns byte length (>= 2) and sets
   * `this._lastAttrsBuf`, or returns -1 to fall back to the C++ recursive encoder.
   */
  encodeAttrsFast(attrs: Record<string, unknown>): number {
    const cached = this.tlvAttrCache.get(attrs);
    if (cached !== undefined && cached !== null) {
      this._lastAttrsBuf = cached;
      return cached.length;
    }
    const len = this.encodeAttrsIntoScratch(attrs);
    if (len < 0) return -1;
    if (cached === null) {
      // 2nd hit on the same object reference: promote to WeakMap cache!
      const copy = Buffer.allocUnsafe(len);
      this.attrScratch.copy(copy, 0, 0, len);
      this.tlvAttrCache.set(attrs, copy);
      this._lastAttrsBuf = copy;
      return len;
    }
    // 1st hit: record sentinel without allocating a Buffer so ephemeral objects stay zero-alloc
    this.tlvAttrCache.set(attrs, null);
    this._lastAttrsBuf = this.attrScratch;
    return len;
  }

  private encodeAttrsIntoScratch(attrs: Record<string, unknown>): number {
    const buf = this.attrScratch;
    const limit = buf.length - 16;
    let pos = 2;
    let count = 0;

    for (const key in attrs) {
      if (!Object.prototype.hasOwnProperty.call(attrs, key)) continue;
      const val = attrs[key];
      if (val === undefined || val === null) continue;

      let keyRef = this.keyRefCache.get(key);
      if (keyRef === undefined) {
        keyRef = this.writer.internString(key);
        this.keyRefCache.set(key, keyRef);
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
          void this.collectObservables();
        }
      }, this.observableIntervalMs);
      this.observableTimer.unref();
    }
  }

  async collectObservables(): Promise<void> {
    if (this.closed) return;
    for (const fn of this.observableCollectors) {
      await fn();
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

  isClosed(): boolean {
    return this.closed;
  }
}
