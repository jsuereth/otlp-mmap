import { context as otelContext, trace as otelTrace } from '@opentelemetry/api';
import type {
  Logger,
  LoggerOptions,
  LoggerProvider,
  LogRecord,
} from '@opentelemetry/api-logs';
import type { OtlpMmapClient } from './client.js';
import { native, type NativeSpanContext } from './native.js';
import { hexToFixedBytes, timeInputToUnixNano } from './types.js';

export interface ExtendedLogRecord extends LogRecord {
  /** Optional OTel LogRecord eventName (also supported in @opentelemetry/api >= 1.10). */
  eventName?: string;
}

export class MmapLogger implements Logger {
  private readonly client: OtlpMmapClient;
  private readonly scopeRef: number;

  constructor(client: OtlpMmapClient, scopeRef: number) {
    this.client = client;
    this.scopeRef = scopeRef;
  }

  emit(logRecord: ExtendedLogRecord): void {
    const nowNs = native.nowUnixNano();
    const timeUnixNano =
      logRecord.timestamp !== undefined ? timeInputToUnixNano(logRecord.timestamp) : nowNs;
    const observedTimeUnixNano =
      logRecord.observedTimestamp !== undefined
        ? timeInputToUnixNano(logRecord.observedTimestamp)
        : nowNs;

    let spanContext: NativeSpanContext | undefined;
    const ctx = logRecord.context ?? otelContext.active();
    const sc = otelTrace.getSpanContext(ctx);
    if (sc && otelTrace.isSpanContextValid(sc)) {
      spanContext = {
        traceId: hexToFixedBytes(sc.traceId, 16),
        spanId: hexToFixedBytes(sc.spanId, 8),
        flags: sc.traceFlags & 0xff,
      };
    }

    const eventName =
      logRecord.eventName ??
      (typeof logRecord.attributes?.['event.name'] === 'string'
        ? logRecord.attributes['event.name']
        : undefined);

    this.client.writer.writeLogEvent({
      severityNumber: logRecord.severityNumber ?? 0,
      scopeRef: this.scopeRef,
      timeUnixNano,
      observedTimeUnixNano,
      eventName,
      spanContext,
      severityText: logRecord.severityText,
      body: logRecord.body,
      attributes: logRecord.attributes as Record<string, unknown> | undefined,
    });
  }
}

export class MmapLoggerProvider implements LoggerProvider {
  private readonly client: OtlpMmapClient;
  private readonly loggers = new Map<string, MmapLogger>();

  constructor(client: OtlpMmapClient) {
    this.client = client;
  }

  getLogger(name: string, version?: string, options?: LoggerOptions): Logger {
    const schemaUrl = options?.schemaUrl ?? '';
    const key = `${name}\0${version ?? ''}\0${schemaUrl}`;
    let logger = this.loggers.get(key);
    if (!logger) {
      const scopeRef = this.client.getScopeRef(name, version ?? '', schemaUrl);
      logger = new MmapLogger(this.client, scopeRef);
      this.loggers.set(key, logger);
    }
    return logger;
  }

  async forceFlush(): Promise<void> {
    await this.client.flush();
  }

  async shutdown(): Promise<void> {
    await this.client.shutdown();
  }
}
