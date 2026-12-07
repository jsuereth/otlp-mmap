import { native, type NativeMmapWriter, type NativeWriterStats } from './native.js';
import type { OtlpMmapConfig } from './types.js';

export type ObservableCollectorFn = () => void | Promise<void>;

export class OtlpMmapClient {
  readonly writer: NativeMmapWriter;
  readonly resourceRef: number;
  readonly path: string;

  private readonly scopeCache = new Map<string, number>();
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
