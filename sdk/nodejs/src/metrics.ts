import {
  context as otelContext,
  ROOT_CONTEXT,
  trace as otelTrace,
  ValueType,
  type Attributes,
  type BatchObservableCallback,
  type BatchObservableResult,
  type Context,
  type Counter,
  type Gauge,
  type Histogram,
  type Meter,
  type MeterOptions,
  type MeterProvider,
  type MetricOptions,
  type Observable,
  type ObservableCallback,
  type ObservableCounter,
  type ObservableGauge,
  type ObservableResult,
  type ObservableUpDownCounter,
  type UpDownCounter,
} from '@opentelemetry/api';
import type { OtlpMmapClient } from './client.js';
import {
  AggFlags,
  AggKind,
  native,
  Temporality,
  type NativeSpanContext,
} from './native.js';
import { MmapSpan } from './trace.js';
import { spanContextHexToIdBuf24 } from './types.js';

const DEFAULT_HISTOGRAM_BOUNDARIES = [
  0, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500, 5000, 7500, 10000,
];

const MAX_TRACKED_ASYNC_SERIES = 4096;

function safeValueKey(v: unknown): string | null {
  if (Array.isArray(v)) {
    try {
      return JSON.stringify(v);
    } catch {
      return null;
    }
  }
  try {
    return String(v);
  } catch {
    return null;
  }
}

function canonicalAttrKey(attrs: Attributes): string | null {
  const keys = Object.keys(attrs);
  const len = keys.length;
  if (len === 0) return '';
  if (len === 1) {
    const k = keys[0]!;
    if (k.length === 0) return '';
    const v = attrs[k];
    if (v === undefined) return '';
    const vk = safeValueKey(v);
    if (vk === null) return null;
    return `${k}=${typeof v}:${vk}\0`;
  }
  keys.sort();
  let out = '';
  for (let i = 0; i < len; i++) {
    const k = keys[i]!;
    if (k.length === 0) continue;
    const v = attrs[k];
    if (v === undefined) continue;
    const vk = safeValueKey(v);
    if (vk === null) return null;
    out += `${k}=${typeof v}:${vk}\0`;
  }
  return out;
}

interface CachedAttrObjEntry {
  ref: number;
  frozen: boolean;
  keys: string[];
  vals: unknown[];
}

function matchesMetricAttrSnapshot(
  attrs: Attributes,
  keys: string[],
  vals: unknown[],
): boolean {
  let count = 0;
  for (const k in attrs) {
    if (!Object.prototype.hasOwnProperty.call(attrs, k)) continue;
    if (k.length === 0) continue;
    const v = attrs[k];
    if (v === undefined) continue;
    if (count >= keys.length || keys[count] !== k || !Object.is(v, vals[count])) {
      return false;
    }
    count++;
  }
  return count === keys.length;
}

function capturePrimitiveAttrSnapshot(
  attrs: Attributes,
): { keys: string[]; vals: unknown[] } | null {
  const keys: string[] = [];
  const vals: unknown[] = [];
  for (const k in attrs) {
    if (!Object.prototype.hasOwnProperty.call(attrs, k)) continue;
    if (k.length === 0) continue;
    const v = attrs[k];
    if (v === undefined) continue;
    const t = typeof v;
    if (t !== 'string' && t !== 'number' && t !== 'boolean') {
      // Non-primitive (e.g. mutable array): do not WeakMap-cache by object identity
      return null;
    }
    keys.push(k);
    vals.push(v);
  }
  return { keys, vals };
}

class MetricRecorder {
  private readonly client: OtlpMmapClient;
  readonly metricRef: number;
  readonly isDouble: boolean;
  // O(1) reference-identity cache for reused primitive attribute objects (frozen fast-path,
  // cheap mutation check for mutable objects; N-11).
  private readonly attrObjCache = new WeakMap<object, CachedAttrObjEntry>();
  private readonly attrSetCache = new Map<string, number>();
  private readonly maxAttrSetCache = 4096;

  constructor(client: OtlpMmapClient, metricRef: number, isDouble: boolean) {
    this.client = client;
    this.metricRef = metricRef;
    this.isDouble = isDouble;
  }

  recordDrop(): void {
    this.client.recordDrop(0);
  }

  reportWriteError(message: string, err: unknown): void {
    this.client.writeErrDiag.error(message, err);
  }

  reportCallbackError(message: string, err: unknown): void {
    this.client.callbackErrDiag.error(message, err);
  }

  record(value: number, attributes?: Attributes, ctx?: Context): void {
    // Reject non-finite values on integer instruments (N-10)
    if (!this.isDouble && !Number.isFinite(value)) return;

    try {
      // Resolve attribute set via O(1) WeakMap identity cache (mutation-safe) before canonical hashing
      let attrSetRef = 0;
      let needsInlineAttrs = false;

      if (attributes !== undefined) {
        const objCached = this.attrObjCache.get(attributes);
        if (
          objCached !== undefined &&
          (objCached.frozen ||
            matchesMetricAttrSnapshot(attributes, objCached.keys, objCached.vals))
        ) {
          attrSetRef = objCached.ref;
        } else {
          if (objCached !== undefined) {
            this.attrObjCache.delete(attributes);
          }
          const key = canonicalAttrKey(attributes);
          if (key === null) {
            needsInlineAttrs = true;
          } else if (key.length === 0) {
            const frozen = Object.isFrozen(attributes);
            this.attrObjCache.set(attributes, { ref: 0, frozen, keys: [], vals: [] });
          } else {
            const cached = this.attrSetCache.get(key);
            if (cached !== undefined) {
              attrSetRef = cached;
              const snap = capturePrimitiveAttrSnapshot(attributes);
              if (snap !== null) {
                const frozen = Object.isFrozen(attributes);
                this.attrObjCache.set(attributes, {
                  ref: attrSetRef,
                  frozen,
                  keys: frozen ? [] : snap.keys,
                  vals: frozen ? [] : snap.vals,
                });
              }
            } else if (this.attrSetCache.size < this.maxAttrSetCache) {
              try {
                attrSetRef = this.client.writer.internAttributeSet(
                  attributes as Record<string, unknown>,
                );
              } catch (err) {
                this.client.writeErrDiag.debug(
                  'otlp-mmap: failed to intern metric attribute set; falling back to inline attributes',
                  err,
                );
                attrSetRef = 0;
              }
              if (attrSetRef !== 0) {
                this.attrSetCache.set(key, attrSetRef);
                const snap = capturePrimitiveAttrSnapshot(attributes);
                if (snap !== null) {
                  const frozen = Object.isFrozen(attributes);
                  this.attrObjCache.set(attributes, {
                    ref: attrSetRef,
                    frozen,
                    keys: frozen ? [] : snap.keys,
                    vals: frozen ? [] : snap.vals,
                  });
                }
              } else {
                needsInlineAttrs = true;
              }
            } else {
              needsInlineAttrs = true;
            }
          }
        }
      }

      // Zero-alloc exemplar extraction when active span is an MmapSpan
      let exemplarBuf: Buffer | undefined;
      let exemplarFlags = 0;
      const active = ctx ?? otelContext.active();
      if (active !== ROOT_CONTEXT) {
        const span = otelTrace.getSpan(active);
        if (span !== undefined) {
          if (span instanceof MmapSpan) {
            exemplarBuf = span._idBuf;
            exemplarFlags = span._traceFlags & 0xff;
          } else {
            const sc = span.spanContext();
            if (otelTrace.isSpanContextValid(sc)) {
              exemplarBuf = spanContextHexToIdBuf24(sc.traceId, sc.spanId);
              exemplarFlags = sc.traceFlags & 0xff;
            }
          }
        }
      }

      // Fast positional native path (supports both no-exemplar and exemplar directly!)
      if (!needsInlineAttrs) {
        const numVal = this.isDouble ? value : Math.trunc(value);
        if (exemplarBuf === undefined) {
          this.client.writer.recordMetricFast(
            this.metricRef,
            numVal,
            this.isDouble,
            undefined,
            attrSetRef,
          );
        } else {
          this.client.writer.recordMetricFast(
            this.metricRef,
            numVal,
            this.isDouble,
            undefined,
            attrSetRef,
            exemplarBuf,
            exemplarFlags,
          );
        }
        return;
      }

      let exemplar: NativeSpanContext | undefined;
      if (exemplarBuf !== undefined) {
        exemplar = {
          traceId: exemplarBuf.subarray(0, 16),
          spanId: exemplarBuf.subarray(16, 24),
          flags: exemplarFlags,
        };
      }

      this.client.writer.recordMetricBatched({
        metricRef: this.metricRef,
        timeUnixNano: native.nowUnixNano(),
        isDouble: this.isDouble,
        value: this.isDouble ? value : Math.trunc(value),
        attrSetRef: 0,
        exemplar,
        attributes: attributes as Record<string, unknown>,
      });
    } catch (err) {
      // OTel no-throw guarantee: drop cleanly and increment drop counter (N-07)
      this.client.writeErrDiag.error('otlp-mmap: failed to record metric measurement', err);
      this.client.recordDrop(0);
    }
  }
}

class MmapCounter<T extends Attributes = Attributes> implements Counter<T> {
  private readonly recorder: MetricRecorder;
  constructor(recorder: MetricRecorder) {
    this.recorder = recorder;
  }
  add(value: number, attributes?: T, context?: Context): void {
    if (!Number.isFinite(value) || value < 0) return; // OTel Counter is finite & non-negative (N-10)
    this.recorder.record(value, attributes, context);
  }
}

class MmapUpDownCounter<T extends Attributes = Attributes> implements UpDownCounter<T> {
  private readonly recorder: MetricRecorder;
  constructor(recorder: MetricRecorder) {
    this.recorder = recorder;
  }
  add(value: number, attributes?: T, context?: Context): void {
    this.recorder.record(value, attributes, context);
  }
}

class MmapGauge<T extends Attributes = Attributes> implements Gauge<T> {
  private readonly recorder: MetricRecorder;
  constructor(recorder: MetricRecorder) {
    this.recorder = recorder;
  }
  record(value: number, attributes?: T, context?: Context): void {
    this.recorder.record(value, attributes, context);
  }
}

class MmapHistogram<T extends Attributes = Attributes> implements Histogram<T> {
  private readonly recorder: MetricRecorder;
  constructor(recorder: MetricRecorder) {
    this.recorder = recorder;
  }
  record(value: number, attributes?: T, context?: Context): void {
    if (!Number.isFinite(value) || value < 0) return; // OTel Histogram is finite & non-negative (N-10)
    this.recorder.record(value, attributes, context);
  }
}

class MmapObservable<T extends Attributes = Attributes>
  implements ObservableCounter<T>, ObservableUpDownCounter<T>, ObservableGauge<T>
{
  readonly recorder: MetricRecorder;
  readonly isSum: boolean;
  readonly monotonic: boolean;
  private readonly callbacks = new Set<ObservableCallback<T>>();
  // Bounded cumulative-to-delta tracking for async Sum instruments (N-07)
  private readonly lastValues = new Map<string, number>();

  constructor(recorder: MetricRecorder, isSum = false, monotonic = false) {
    this.recorder = recorder;
    this.isSum = isSum;
    this.monotonic = monotonic;
  }

  addCallback(callback: ObservableCallback<T>): void {
    this.callbacks.add(callback);
  }

  removeCallback(callback: ObservableCallback<T>): void {
    this.callbacks.delete(callback);
  }

  observe(value: number, attributes?: T): void {
    try {
      if (!this.isSum) {
        this.recorder.record(value, attributes);
        return;
      }
      if (!Number.isFinite(value)) return;
      const normalized = this.recorder.isDouble ? value : Math.trunc(value);
      if (this.monotonic && normalized < 0) return;

      let key = '';
      if (attributes !== undefined) {
        const canonical = canonicalAttrKey(attributes);
        if (canonical === null) {
          this.recorder.recordDrop();
          return;
        }
        key = canonical;
      }

      const prev = this.lastValues.get(key);
      let delta: number;
      if (prev === undefined) {
        if (this.lastValues.size >= MAX_TRACKED_ASYNC_SERIES) {
          this.recorder.recordDrop();
          return;
        }
        this.lastValues.set(key, normalized);
        delta = normalized;
      } else {
        if (this.monotonic && normalized < prev) return;
        delta = normalized - prev;
        if (!Number.isFinite(delta)) return;
        this.lastValues.set(key, normalized);
      }
      this.recorder.record(delta, attributes);
    } catch (err) {
      // OTel no-throw guarantee: drop cleanly on malformed attributes/getters (N-07)
      this.recorder.reportWriteError('otlp-mmap: failed to observe async metric value', err);
      this.recorder.recordDrop();
    }
  }

  async collect(): Promise<void> {
    if (this.callbacks.size === 0) return;
    const result: ObservableResult<T> = {
      observe: (value: number, attributes?: T) => {
        this.observe(value, attributes);
      },
    };
    for (const cb of this.callbacks) {
      try {
        await cb(result);
      } catch (err) {
        // OTel no-throw guarantee: isolate failing observable callback (N-11)
        this.recorder.reportCallbackError('otlp-mmap: observable metric callback failed', err);
      }
    }
  }
}

export class MmapMeter implements Meter {
  private readonly client: OtlpMmapClient;
  private readonly scopeRef: number;
  private readonly observables: MmapObservable[] = [];
  private readonly batchCallbacks = new Map<BatchObservableCallback, Set<MmapObservable>>();
  private collectorRegistered = false;

  constructor(client: OtlpMmapClient, scopeRef: number) {
    this.client = client;
    this.scopeRef = scopeRef;
  }

  private registerInstrument(
    name: string,
    aggKind: number,
    temporality: number,
    aggFlags: number,
    options?: MetricOptions,
    boundaries?: number[],
    isAsync = false,
  ): MetricRecorder {
    const isDouble = (options?.valueType ?? ValueType.DOUBLE) !== ValueType.INT;
    const effectiveAggFlags = isAsync ? aggFlags | AggFlags.IS_ASYNCHRONOUS : aggFlags;
    const metricRef = this.client.writer.internMetricRef({
      scopeRef: this.scopeRef,
      name,
      description: options?.description,
      unit: options?.unit,
      aggKind,
      temporality,
      aggFlags: effectiveAggFlags,
      isAsync,
      boundaries,
    });
    return new MetricRecorder(this.client, metricRef, isDouble);
  }

  createCounter<T extends Attributes = Attributes>(
    name: string,
    options?: MetricOptions,
  ): Counter<T> {
    const rec = this.registerInstrument(
      name,
      AggKind.SUM,
      Temporality.CUMULATIVE,
      AggFlags.IS_MONOTONIC,
      options,
    );
    return new MmapCounter<T>(rec);
  }

  createUpDownCounter<T extends Attributes = Attributes>(
    name: string,
    options?: MetricOptions,
  ): UpDownCounter<T> {
    const rec = this.registerInstrument(name, AggKind.SUM, Temporality.CUMULATIVE, 0, options);
    return new MmapUpDownCounter<T>(rec);
  }

  createGauge<T extends Attributes = Attributes>(name: string, options?: MetricOptions): Gauge<T> {
    const rec = this.registerInstrument(name, AggKind.GAUGE, Temporality.UNSPECIFIED, 0, options);
    return new MmapGauge<T>(rec);
  }

  createHistogram<T extends Attributes = Attributes>(
    name: string,
    options?: MetricOptions,
  ): Histogram<T> {
    const boundaries = options?.advice?.explicitBucketBoundaries ?? DEFAULT_HISTOGRAM_BOUNDARIES;
    const rec = this.registerInstrument(
      name,
      AggKind.EXPLICIT_HISTOGRAM,
      Temporality.CUMULATIVE,
      0,
      options,
      boundaries,
    );
    return new MmapHistogram<T>(rec);
  }

  private ensureCollectorRegistered(): void {
    if (!this.collectorRegistered) {
      this.collectorRegistered = true;
      this.client.registerObservableCollector(() => this.collectAllObservables());
    }
  }

  createObservableCounter<T extends Attributes = Attributes>(
    name: string,
    options?: MetricOptions,
  ): ObservableCounter<T> {
    const rec = this.registerInstrument(
      name,
      AggKind.SUM,
      Temporality.CUMULATIVE,
      AggFlags.IS_MONOTONIC | AggFlags.IS_ASYNCHRONOUS,
      options,
      undefined,
      true,
    );
    const obs = new MmapObservable<T>(rec, true, true);
    this.observables.push(obs as unknown as MmapObservable);
    this.ensureCollectorRegistered();
    return obs;
  }

  createObservableUpDownCounter<T extends Attributes = Attributes>(
    name: string,
    options?: MetricOptions,
  ): ObservableUpDownCounter<T> {
    const rec = this.registerInstrument(
      name,
      AggKind.SUM,
      Temporality.CUMULATIVE,
      AggFlags.IS_ASYNCHRONOUS,
      options,
      undefined,
      true,
    );
    const obs = new MmapObservable<T>(rec, true, false);
    this.observables.push(obs as unknown as MmapObservable);
    this.ensureCollectorRegistered();
    return obs;
  }

  createObservableGauge<T extends Attributes = Attributes>(
    name: string,
    options?: MetricOptions,
  ): ObservableGauge<T> {
    const rec = this.registerInstrument(
      name,
      AggKind.GAUGE,
      Temporality.UNSPECIFIED,
      AggFlags.IS_ASYNCHRONOUS,
      options,
      undefined,
      true,
    );
    const obs = new MmapObservable<T>(rec, false, false);
    this.observables.push(obs as unknown as MmapObservable);
    this.ensureCollectorRegistered();
    return obs;
  }

  addBatchObservableCallback<T extends Attributes = Attributes>(
    callback: BatchObservableCallback<T>,
    observables: Observable<T>[],
  ): void {
    const set = new Set<MmapObservable>();
    for (const o of observables) {
      if (o instanceof MmapObservable) {
        set.add(o as unknown as MmapObservable);
      }
    }
    this.batchCallbacks.set(callback as BatchObservableCallback, set);
    this.ensureCollectorRegistered();
  }

  removeBatchObservableCallback<T extends Attributes = Attributes>(
    callback: BatchObservableCallback<T>,
    _observables: Observable<T>[],
  ): void {
    this.batchCallbacks.delete(callback as BatchObservableCallback);
  }

  async collectAllObservables(): Promise<void> {
    for (const obs of this.observables) {
      await obs.collect();
    }
    for (const [cb, allowed] of this.batchCallbacks) {
      const batchResult: BatchObservableResult = {
        observe: (metric, value, attributes) => {
          if (metric instanceof MmapObservable && allowed.has(metric)) {
            metric.observe(value, attributes);
          }
        },
      };
      try {
        await cb(batchResult);
      } catch (err) {
        // OTel no-throw guarantee: isolate failing batch callback (N-11)
        this.client.callbackErrDiag.error('otlp-mmap: batch observable metric callback failed', err);
      }
    }
  }
}

export class MmapMeterProvider implements MeterProvider {
  private readonly client: OtlpMmapClient;
  private readonly meters = new Map<string, MmapMeter>();

  constructor(client: OtlpMmapClient) {
    this.client = client;
  }

  getMeter(name: string, version?: string, options?: MeterOptions): Meter {
    const schemaUrl = options?.schemaUrl ?? '';
    const key = `${name}\0${version ?? ''}\0${schemaUrl}`;
    let meter = this.meters.get(key);
    if (!meter) {
      const scopeRef = this.client.getScopeRef(name, version ?? '', schemaUrl);
      meter = new MmapMeter(this.client, scopeRef);
      this.meters.set(key, meter);
    }
    return meter;
  }

  async forceFlush(): Promise<void> {
    await this.client.flush();
  }

  async shutdown(): Promise<void> {
    await this.client.shutdown();
  }
}
