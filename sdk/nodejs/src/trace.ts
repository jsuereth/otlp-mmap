import {
  context as otelContext,
  ROOT_CONTEXT,
  trace as otelTrace,
  SpanKind,
  SpanStatusCode,
  TraceFlags,
  type Attributes,
  type AttributeValue,
  type Context,
  type Exception,
  type Link,
  type Span,
  type SpanContext,
  type SpanOptions,
  type SpanStatus,
  type TimeInput,
  type Tracer,
  type TracerOptions,
  type TracerProvider,
  type TraceState,
} from '@opentelemetry/api';
import type { OtlpMmapClient } from './client.js';
import { native, SpanEventKind, type NativeLinkInput } from './native.js';
import { hexToFixedBytes, spanContextHexToIdBuf24, timeInputToUnixNanoOpt } from './types.js';

const TRACE_FLAG_RANDOM = 0x02;
const TRACE_FLAGS_W3C_MASK = TraceFlags.SAMPLED | TRACE_FLAG_RANDOM;
const SPAN_FLAG_HAS_IS_REMOTE = 0x100;
const SPAN_FLAG_IS_REMOTE = 0x200;

// Slab allocator for 24-byte [traceId(16) | spanId(8)] Buffers — avoids ~2.4us napi_create_buffer!
const ID_POOL_SIZE = 16384;
let idPool = Buffer.allocUnsafe(ID_POOL_SIZE);
let idPoolOffset = 0;

function allocIdBuf24(): Buffer {
  if (idPoolOffset + 24 > ID_POOL_SIZE) {
    idPool = Buffer.allocUnsafe(ID_POOL_SIZE);
    idPoolOffset = 0;
  }
  const buf = idPool.subarray(idPoolOffset, idPoolOffset + 24);
  idPoolOffset += 24;
  return buf;
}

function apiSpanKindToWire(kind?: SpanKind): number {
  if (kind === undefined) return 1; // INTERNAL
  // @opentelemetry/api: INTERNAL=0..CONSUMER=4; OTLP wire: INTERNAL=1..CONSUMER=5
  return kind + 1;
}

function spanContextToWireFlags(ctx: SpanContext): number {
  let flags = (ctx.traceFlags ?? 0) & 0xff;
  if (ctx.isRemote !== undefined) {
    flags |= SPAN_FLAG_HAS_IS_REMOTE;
    if (ctx.isRemote) {
      flags |= SPAN_FLAG_IS_REMOTE;
    }
  }
  return flags;
}

function linkToNative(link: Link): NativeLinkInput {
  return {
    traceId: hexToFixedBytes(link.context.traceId, 16),
    spanId: hexToFixedBytes(link.context.spanId, 8),
    flags: spanContextToWireFlags(link.context),
    droppedAttributesCount: link.droppedAttributesCount ?? 0,
    traceState: link.context.traceState?.serialize(),
    attributes: link.attributes as Record<string, unknown> | undefined,
  };
}

function isTimeInput(v: unknown): v is TimeInput {
  return (
    typeof v === 'number' ||
    v instanceof Date ||
    (Array.isArray(v) && v.length === 2 && typeof v[0] === 'number' && typeof v[1] === 'number')
  );
}

export class MmapSpan implements Span {
  private readonly client: OtlpMmapClient;
  private readonly scopeRef: number;
  /** @internal Raw 24-byte [traceId(16) | spanId(8)] buffer for zero-copy native fast paths. */
  readonly _idBuf: Buffer;
  /** @internal Trace flags (low 8 bits) for fast child/log/exemplar correlation. */
  readonly _traceFlags: number;
  /** @internal TraceState inherited from parent (if any). */
  readonly _traceState: TraceState | undefined;
  private _ctx: SpanContext | undefined;
  private statusCode: SpanStatusCode = SpanStatusCode.UNSET;
  private statusMessage: string | undefined;
  private ended = false;

  constructor(
    client: OtlpMmapClient,
    scopeRef: number,
    name: string,
    options: SpanOptions | undefined,
    parentSpan: Span | undefined,
  ) {
    this.client = client;
    this.scopeRef = scopeRef;

    let parentIdBuf: Buffer | undefined;
    let traceFlags: number = TRACE_FLAGS_W3C_MASK;
    let traceState: TraceState | undefined;
    let parentIsRemote = false;

    if (!options?.root && parentSpan !== undefined) {
      if (parentSpan instanceof MmapSpan) {
        parentIdBuf = parentSpan._idBuf;
        traceFlags = parentSpan._traceFlags & TRACE_FLAGS_W3C_MASK;
        traceState = parentSpan._traceState;
      } else {
        const parentSpanCtx = parentSpan.spanContext();
        if (otelTrace.isSpanContextValid(parentSpanCtx)) {
          parentIdBuf = spanContextHexToIdBuf24(parentSpanCtx.traceId, parentSpanCtx.spanId);
          traceFlags = (parentSpanCtx.traceFlags ?? 0) & TRACE_FLAGS_W3C_MASK;
          traceState = parentSpanCtx.traceState;
          parentIsRemote = parentSpanCtx.isRemote === true;
        }
      }
    }

    this._traceFlags = traceFlags;
    this._traceState = traceState;

    // OTLP Span.flags bit 8 (0x100) = HAS_IS_REMOTE, bit 9 (0x200) = parent IS_REMOTE
    const wireFlags =
      traceFlags | SPAN_FLAG_HAS_IS_REMOTE | (parentIsRemote ? SPAN_FLAG_IS_REMOTE : 0);
    const startTimeNs =
      options?.startTime !== undefined ? timeInputToUnixNanoOpt(options.startTime) : undefined;
    const traceStateStr = traceState?.serialize();
    const rawAttrs = options?.attributes as Record<string, unknown> | undefined;

    this._idBuf = allocIdBuf24();
    try {
      if (rawAttrs !== undefined) {
        const preLen = this.client.encodeAttrsFast(rawAttrs);
        if (preLen >= 0) {
          this.client.writer.startSpanFast(
            this._idBuf,
            this.scopeRef,
            name,
            apiSpanKindToWire(options?.kind),
            parentIdBuf,
            wireFlags,
            traceStateStr,
            startTimeNs,
            this.client._lastAttrsBuf,
            preLen,
          );
        } else {
          this.client.writer.startSpanFast(
            this._idBuf,
            this.scopeRef,
            name,
            apiSpanKindToWire(options?.kind),
            parentIdBuf,
            wireFlags,
            traceStateStr,
            startTimeNs,
            undefined,
            undefined,
            rawAttrs,
          );
        }
      } else if (traceStateStr === undefined && startTimeNs === undefined) {
        this.client.writer.startSpanFast(
          this._idBuf,
          this.scopeRef,
          name,
          apiSpanKindToWire(options?.kind),
          parentIdBuf,
          wireFlags,
        );
      } else {
        this.client.writer.startSpanFast(
          this._idBuf,
          this.scopeRef,
          name,
          apiSpanKindToWire(options?.kind),
          parentIdBuf,
          wireFlags,
          traceStateStr,
          startTimeNs,
        );
      }
    } catch (err) {
      // OTel no-throw guarantee: populate valid IDs and record drop cleanly (N-07)
      this.client.writeErrDiag.error('otlp-mmap: failed to start span', err);
      try {
        if (parentIdBuf !== undefined) {
          parentIdBuf.copy(this._idBuf, 0, 0, 16);
        } else {
          native.generateTraceId().copy(this._idBuf, 0, 0, 16);
        }
        native.generateSpanId().copy(this._idBuf, 16, 0, 8);
      } catch {
        this._idBuf.fill(0);
      }
      this.client.recordDrop(1);
    }

    if (options?.links && options.links.length > 0) {
      this.addLinks(options.links);
    }
  }

  spanContext(): SpanContext {
    if (this._ctx === undefined) {
      this._ctx = {
        traceId: this._idBuf.toString('hex', 0, 16),
        spanId: this._idBuf.toString('hex', 16, 24),
        traceFlags: this._traceFlags,
        traceState: this._traceState,
        isRemote: false,
      };
    }
    return this._ctx;
  }

  setAttribute(key: string, value: AttributeValue): this {
    if (this.ended || !key || value === undefined || value === null) return this;
    try {
      const keyRef = this.client.internStringCached(key);
      this.client.writer.setAttributeFast(this.scopeRef, this._idBuf, keyRef, value);
    } catch (err) {
      this.client.writeErrDiag.error('otlp-mmap: failed to set span attribute', err);
      this.client.recordDrop(1);
    }
    return this;
  }

  setAttributes(attributes: Attributes): this {
    if (this.ended) return this;
    try {
      const raw = attributes as Record<string, unknown>;
      const preLen = this.client.encodeAttrsFast(raw);
      if (preLen >= 0) {
        if (preLen > 2) {
          this.client.writer.updateAttributesFast(
            this.scopeRef,
            this._idBuf,
            this.client._lastAttrsBuf,
            preLen,
          );
        }
      } else {
        this.client.writer.updateAttributesFast(
          this.scopeRef,
          this._idBuf,
          undefined,
          undefined,
          raw,
        );
      }
    } catch (err) {
      this.client.writeErrDiag.error('otlp-mmap: failed to set span attributes', err);
      this.client.recordDrop(1);
    }
    return this;
  }

  addEvent(
    name: string,
    attributesOrStartTime?: Attributes | TimeInput,
    startTime?: TimeInput,
  ): this {
    if (this.ended) return this;
    try {
      if (attributesOrStartTime === undefined && startTime === undefined) {
        this.client.writer.addEventFast(this.scopeRef, this._idBuf, name);
        return this;
      }
      let attrs: Record<string, unknown> | undefined;
      let timeInput: TimeInput | undefined = startTime;
      if (attributesOrStartTime !== undefined) {
        if (isTimeInput(attributesOrStartTime) && startTime === undefined) {
          timeInput = attributesOrStartTime;
        } else if (typeof attributesOrStartTime === 'object') {
          attrs = attributesOrStartTime as Record<string, unknown>;
        }
      }
      const tsNs = timeInput !== undefined ? timeInputToUnixNanoOpt(timeInput) : undefined;
      if (attrs !== undefined) {
        const preLen = this.client.encodeAttrsFast(attrs);
        if (preLen >= 0) {
          this.client.writer.addEventFast(
            this.scopeRef,
            this._idBuf,
            name,
            tsNs,
            this.client._lastAttrsBuf,
            preLen,
          );
        } else {
          this.client.writer.addEventFast(
            this.scopeRef,
            this._idBuf,
            name,
            tsNs,
            undefined,
            undefined,
            attrs,
          );
        }
      } else {
        this.client.writer.addEventFast(this.scopeRef, this._idBuf, name, tsNs);
      }
    } catch (err) {
      this.client.writeErrDiag.error('otlp-mmap: failed to add span event', err);
      this.client.recordDrop(1);
    }
    return this;
  }

  addLink(link: Link): this {
    if (this.ended) return this;
    return this.addLinks([link]);
  }

  addLinks(links: Link[]): this {
    if (this.ended || links.length === 0) return this;
    try {
      this.client.writer.writeSpanEvent({
        eventKind: SpanEventKind.ADD_LINK,
        scopeRef: this.scopeRef,
        traceId: this._idBuf.subarray(0, 16),
        spanId: this._idBuf.subarray(16, 24),
        timestampNs: 0n,
        links: links.map(linkToNative),
      });
    } catch (err) {
      this.client.writeErrDiag.error('otlp-mmap: failed to add span links', err);
      this.client.recordDrop(1);
    }
    return this;
  }

  setStatus(status: SpanStatus): this {
    if (this.ended) return this;
    // OTel spec: OK > ERROR > UNSET; once OK is set, ignore further changes; ignore UNSET
    if (this.statusCode === SpanStatusCode.OK || status.code === SpanStatusCode.UNSET) {
      return this;
    }
    const prevCode = this.statusCode;
    this.statusCode = status.code;
    this.statusMessage = status.code === SpanStatusCode.ERROR ? status.message : undefined;
    // Coalesce UNSET -> OK into EndSpan to halve trace frames on the happy path;
    // emit SetStatus immediately for ERROR (or ERROR -> OK override) for crash durability.
    if (status.code === SpanStatusCode.ERROR || prevCode === SpanStatusCode.ERROR) {
      try {
        this.client.writer.setStatusFast(
          this.scopeRef,
          this._idBuf,
          this.statusCode,
          this.statusMessage,
        );
      } catch (err) {
        this.client.writeErrDiag.error('otlp-mmap: failed to set span status', err);
        this.client.recordDrop(1);
      }
    }
    return this;
  }

  updateName(name: string): this {
    if (this.ended) return this;
    try {
      this.client.writer.updateNameFast(this.scopeRef, this._idBuf, name);
    } catch (err) {
      this.client.writeErrDiag.error('otlp-mmap: failed to update span name', err);
      this.client.recordDrop(1);
    }
    return this;
  }

  end(endTime?: TimeInput): void {
    if (this.ended) return;
    this.ended = true;
    try {
      if (this.statusMessage === undefined && endTime === undefined) {
        this.client.writer.endSpanFast(this.scopeRef, this._idBuf, this.statusCode);
        return;
      }
      const endNs = endTime !== undefined ? timeInputToUnixNanoOpt(endTime) : undefined;
      this.client.writer.endSpanFast(
        this.scopeRef,
        this._idBuf,
        this.statusCode,
        this.statusMessage,
        endNs,
      );
    } catch (err) {
      this.client.writeErrDiag.error('otlp-mmap: failed to end span', err);
      this.client.recordDrop(1);
    }
  }

  isRecording(): boolean {
    return !this.ended;
  }

  recordException(exception: Exception, time?: TimeInput): void {
    if (this.ended) return;
    const attrs: Record<string, unknown> = {};
    if (typeof exception === 'string') {
      attrs['exception.message'] = exception;
    } else if (exception) {
      if (exception.name) attrs['exception.type'] = exception.name;
      else if (exception.code !== undefined) attrs['exception.type'] = String(exception.code);
      if (exception.message) attrs['exception.message'] = exception.message;
      if (exception.stack) attrs['exception.stacktrace'] = exception.stack;
    }
    this.addEvent('exception', attrs as Attributes, time);
  }
}

export class MmapTracer implements Tracer {
  private readonly client: OtlpMmapClient;
  private readonly scopeRef: number;

  constructor(client: OtlpMmapClient, scopeRef: number) {
    this.client = client;
    this.scopeRef = scopeRef;
  }

  startSpan(name: string, options?: SpanOptions, context?: Context): Span {
    let parentSpan: Span | undefined;
    if (!options?.root) {
      const activeCtx = context ?? otelContext.active();
      if (activeCtx !== ROOT_CONTEXT) {
        parentSpan = otelTrace.getSpan(activeCtx);
      }
    }
    return new MmapSpan(this.client, this.scopeRef, name, options, parentSpan);
  }

  startActiveSpan<F extends (span: Span) => unknown>(name: string, fn: F): ReturnType<F>;
  startActiveSpan<F extends (span: Span) => unknown>(
    name: string,
    options: SpanOptions,
    fn: F,
  ): ReturnType<F>;
  startActiveSpan<F extends (span: Span) => unknown>(
    name: string,
    options: SpanOptions,
    context: Context,
    fn: F,
  ): ReturnType<F>;
  startActiveSpan<F extends (span: Span) => unknown>(
    name: string,
    arg2: SpanOptions | F,
    arg3?: Context | F,
    arg4?: F,
  ): ReturnType<F> {
    let options: SpanOptions | undefined;
    let ctx: Context | undefined;
    let fn: F;

    if (typeof arg2 === 'function') {
      fn = arg2;
    } else if (typeof arg3 === 'function') {
      options = arg2;
      fn = arg3;
    } else if (typeof arg4 === 'function') {
      options = arg2;
      ctx = arg3;
      fn = arg4;
    } else {
      throw new TypeError('startActiveSpan requires a callback function');
    }

    const parentCtx = ctx ?? otelContext.active();
    const span = this.startSpan(name, options, parentCtx);
    const spanCtx = otelTrace.setSpan(parentCtx, span);
    return otelContext.with(spanCtx, () => fn(span)) as ReturnType<F>;
  }
}

export class MmapTracerProvider implements TracerProvider {
  private readonly client: OtlpMmapClient;
  private readonly tracers = new Map<string, MmapTracer>();

  constructor(client: OtlpMmapClient) {
    this.client = client;
  }

  getTracer(name: string, version?: string, options?: TracerOptions): Tracer {
    const schemaUrl = options?.schemaUrl ?? '';
    const key = `${name}\0${version ?? ''}\0${schemaUrl}`;
    let tracer = this.tracers.get(key);
    if (!tracer) {
      const scopeRef = this.client.getScopeRef(name, version ?? '', schemaUrl);
      tracer = new MmapTracer(this.client, scopeRef);
      this.tracers.set(key, tracer);
    }
    return tracer;
  }

  async forceFlush(): Promise<void> {
    await this.client.flush();
  }

  async shutdown(): Promise<void> {
    await this.client.shutdown();
  }
}
