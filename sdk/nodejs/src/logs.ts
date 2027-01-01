import {
  context as otelContext,
  ROOT_CONTEXT,
  trace as otelTrace,
} from '@opentelemetry/api';
import type {
  Logger,
  LoggerOptions,
  LoggerProvider,
  LogRecord,
} from '@opentelemetry/api-logs';
import { canonicalScopeAttrsKey, type OtlpMmapClient } from './client.js';
import { MmapSpan } from './trace.js';
import { spanContextHexToIdBuf24, timeInputToUnixNanoOpt } from './types.js';

export interface ExtendedLogRecord extends LogRecord {
  /** Optional OTel LogRecord eventName (also supported in @opentelemetry/api >= 1.10). */
  eventName?: string;
}

export interface ExtendedLoggerOptions extends LoggerOptions {
  /** Instrumentation scope attributes (@opentelemetry/api-logs >= 0.205 uses `attributes`). */
  attributes?: Record<string, unknown>;
}

export class MmapLogger implements Logger {
  private readonly client: OtlpMmapClient;
  private readonly scopeRef: number;

  constructor(client: OtlpMmapClient, scopeRef: number) {
    this.client = client;
    this.scopeRef = scopeRef;
  }

  emit(logRecord: ExtendedLogRecord): void {
    try {
      let idBuf24: Buffer | undefined;
      let traceFlags = 0;

      const ctx = logRecord.context ?? otelContext.active();
      if (ctx !== ROOT_CONTEXT) {
        const span = otelTrace.getSpan(ctx);
        if (span !== undefined) {
          if (span instanceof MmapSpan) {
            idBuf24 = span._idBuf;
            traceFlags = span._traceFlags & 0xff;
          } else {
            const sc = span.spanContext();
            if (otelTrace.isSpanContextValid(sc)) {
              idBuf24 = spanContextHexToIdBuf24(sc.traceId, sc.spanId);
              traceFlags = sc.traceFlags & 0xff;
            }
          }
        }
      }

      const attrs = logRecord.attributes as Record<string, unknown> | undefined;
      const eventName =
        logRecord.eventName ??
        (attrs !== undefined && typeof attrs['event.name'] === 'string'
          ? (attrs['event.name'] as string)
          : undefined);
      const eventNameRef = eventName !== undefined ? this.client.internStringCached(eventName) : 0;

      const timeUnixNano =
        logRecord.timestamp !== undefined ? timeInputToUnixNanoOpt(logRecord.timestamp) : undefined;
      const observedTimeUnixNano =
        logRecord.observedTimestamp !== undefined
          ? timeInputToUnixNanoOpt(logRecord.observedTimestamp)
          : undefined;

      if (attrs !== undefined) {
        const preLen = this.client.encodeAttrsFast(attrs);
        if (preLen >= 0) {
          if (timeUnixNano === undefined && observedTimeUnixNano === undefined) {
            this.client.writer.writeLogFast(
              this.scopeRef,
              logRecord.severityNumber ?? 0,
              logRecord.severityText,
              eventNameRef,
              logRecord.body,
              idBuf24,
              traceFlags,
              this.client._lastAttrsBuf,
              preLen,
            );
          } else {
            this.client.writer.writeLogFast(
              this.scopeRef,
              logRecord.severityNumber ?? 0,
              logRecord.severityText,
              eventNameRef,
              logRecord.body,
              idBuf24,
              traceFlags,
              this.client._lastAttrsBuf,
              preLen,
              undefined,
              timeUnixNano,
              observedTimeUnixNano,
            );
          }
          return;
        }
        this.client.writer.writeLogFast(
          this.scopeRef,
          logRecord.severityNumber ?? 0,
          logRecord.severityText,
          eventNameRef,
          logRecord.body,
          idBuf24,
          traceFlags,
          undefined,
          undefined,
          attrs,
          timeUnixNano,
          observedTimeUnixNano,
        );
        return;
      }

      if (timeUnixNano === undefined && observedTimeUnixNano === undefined) {
        this.client.writer.writeLogFast(
          this.scopeRef,
          logRecord.severityNumber ?? 0,
          logRecord.severityText,
          eventNameRef,
          logRecord.body,
          idBuf24,
          traceFlags,
        );
      } else {
        this.client.writer.writeLogFast(
          this.scopeRef,
          logRecord.severityNumber ?? 0,
          logRecord.severityText,
          eventNameRef,
          logRecord.body,
          idBuf24,
          traceFlags,
          undefined,
          undefined,
          undefined,
          timeUnixNano,
          observedTimeUnixNano,
        );
      }
    } catch (err) {
      // OTel no-throw guarantee: drop cleanly and increment drop counter (N-07)
      this.client.writeErrDiag.error('otlp-mmap: failed to emit log record', err);
      this.client.recordDrop(2);
    }
  }
}

export class MmapLoggerProvider implements LoggerProvider {
  private readonly client: OtlpMmapClient;
  private readonly loggers = new Map<string, MmapLogger>();

  constructor(client: OtlpMmapClient) {
    this.client = client;
  }

  getLogger(name: string, version?: string, options?: ExtendedLoggerOptions): Logger {
    const schemaUrl = options?.schemaUrl ?? '';
    const scopeAttrs = (options?.attributes ?? options?.scopeAttributes) as
      | Record<string, unknown>
      | undefined;
    const attrKey = canonicalScopeAttrsKey(scopeAttrs);
    const key = `${name}\0${version ?? ''}\0${schemaUrl}\0${attrKey}`;
    let logger = this.loggers.get(key);
    if (!logger) {
      const scopeRef = this.client.getScopeRef(
        name,
        version ?? '',
        schemaUrl,
        attrKey.length > 0 ? scopeAttrs : undefined,
      );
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
