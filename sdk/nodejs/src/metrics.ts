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

function canonicalAttrKey(attrs: Attributes): string {
  const keys = Object.keys(attrs);
  const len = keys.length;
  if (len === 0) return '';
  if (len === 1) {
    const k = keys[0]!;
    const v = attrs[k];
    if (v === undefined) return '';
    return `${k}=${typeof v}:${Array.isArray(v) ? JSON.stringify(v) : String(v)}\0`;
  }
  keys.sort();
  let out = '';
  for (let i = 0; i < len; i++) {
    const k = keys[i]!;
    const v = attrs[k];
    if (v === undefined) continue;
    out += `${k}=${typeof v}:${Array.isArray(v) ? JSON.stringify(v) : String(v)}\0`;
  }
  return out;
}

class MetricRecorder {
  private readonly client: OtlpMmapClient;
  readonly metricRef: number;
  readonly isDouble: boolean;
  // O(1) reference-identity cache for reused attribute objects (e.g. static metric attrs).
  // Value: >0 = interned attrSetRef, 0 = empty attrs.
  private readonly attrObjCache = new WeakMap<object, number>();
  private readonly attrSetCache = new Map<string, number>();
  private readonly maxAttrSetCache = 4096;

  constructor(client: OtlpMmapClient, metricRef: number, isDouble: boolean) {
    this.client = client;
    this.metricRef = metricRef;
    this.isDouble = isDouble;
  }

  record(value: number, attributes?: Attributes, ctx?: Context): void {
    // Resolve attribute set via O(1) WeakMap identity cache before canonical string hashing
    let attrSetRef = 0;
    let needsInlineAttrs = false;

    if (attributes !== undefined) {
      const objCached = this.attrObjCache.get(attributes);
      if (objCached !== undefined) {
        attrSetRef = objCached;
      } else {
        const key = canonicalAttrKey(attributes);
        if (key.length === 0) {
          this.attrObjCache.set(attributes, 0);
        } else {
          const cached = this.attrSetCache.get(key);
          if (cached !== undefined) {
            attrSetRef = cached;
            this.attrObjCache.set(attributes, attrSetRef);
          } else if (this.attrSetCache.size < this.maxAttrSetCache) {
            attrSetRef = this.client.writer.internAttributeSet(
              attributes as Record<string, unknown>,
            );
            if (attrSetRef !== 0) {
              this.attrSetCache.set(key, attrSetRef);
              this.attrObjCache.set(attributes, attrSetRef);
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
          if ((span._traceFlags & 0x01) !== 0) {
            exemplarBuf = span._idBuf;
            exemplarFlags = span._traceFlags & 0xff;
          }
        } else {
          const sc = span.spanContext();
          if (otelTrace.isSpanContextValid(sc) && (sc.traceFlags & 0x01) !== 0) {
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
  }
}

class MmapCounter<T extends Attributes = Attributes> implements Counter<T> {
  private readonly recorder: MetricRecorder;
  constructor(recorder: MetricRecorder) {
    this.recorder = recorder;
  }
  add(value: number, attributes?: T, context?: Context): void {
    if (value < 0) return; // OTel Counter is monotonic non-negative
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
    if (value < 0) return;
    this.recorder.record(value, attributes, context);
  }
}

class MmapObservable<T extends Attributes = Attributes>
  implements ObservableCounter<T>, ObservableUpDownCounter<T>, ObservableGauge<T>
{
  readonly recorder: MetricRecorder;
  private readonly callbacks = new Set<ObservableCallback<T>>();

  constructor(recorder: MetricRecorder) {
    this.recorder = recorder;
  }

  addCallback(callback: ObservableCallback<T>): void {
    this.callbacks.add(callback);
  }

  removeCallback(callback: ObservableCallback<T>): void {
    this.callbacks.delete(callback);
  }

  async collect(): Promise<void> {
    if (this.callbacks.size === 0) return;
    const result: ObservableResult<T> = {
      observe: (value: number, attributes?: T) => {
        this.recorder.record(value, attributes);
      },
    };
    for (const cb of this.callbacks) {
      await cb(result);
    }
  }
}

export class MmapMeter implements Meter {
  private readonly client: OtlpMmapClient;
  private readonly scopeRef: number;
  private readonly observables: MmapObservable[] = [];
  private readonly batchCallbacks = new Map<BatchObservableCallback, Set<MmapObservable>>();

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
  ): MetricRecorder {
    const isDouble = (options?.valueType ?? ValueType.DOUBLE) !== ValueType.INT;
    const metricRef = this.client.writer.internMetricRef({
      scopeRef: this.scopeRef,
      name,
      description: options?.description,
      unit: options?.unit,
      aggKind,
      temporality,
      aggFlags,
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
    this.client.registerObservableCollector(() => this.collectAllObservables());
  }

  createObservableCounter<T extends Attributes = Attributes>(
    name: string,
    options?: MetricOptions,
  ): ObservableCounter<T> {
    const rec = this.registerInstrument(
      name,
      AggKind.SUM,
      Temporality.CUMULATIVE,
      AggFlags.IS_MONOTONIC,
      options,
    );
    const obs = new MmapObservable<T>(rec);
    this.observables.push(obs as unknown as MmapObservable);
    this.ensureCollectorRegistered();
    return obs;
  }

  createObservableUpDownCounter<T extends Attributes = Attributes>(
    name: string,
    options?: MetricOptions,
  ): ObservableUpDownCounter<T> {
    const rec = this.registerInstrument(name, AggKind.SUM, Temporality.CUMULATIVE, 0, options);
    const obs = new MmapObservable<T>(rec);
    this.observables.push(obs as unknown as MmapObservable);
    this.ensureCollectorRegistered();
    return obs;
  }

  createObservableGauge<T extends Attributes = Attributes>(
    name: string,
    options?: MetricOptions,
  ): ObservableGauge<T> {
    const rec = this.registerInstrument(name, AggKind.GAUGE, Temporality.UNSPECIFIED, 0, options);
    const obs = new MmapObservable<T>(rec);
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
            metric.recorder.record(value, attributes);
          }
        },
      };
      await cb(batchResult);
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
