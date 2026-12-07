import {
  context as otelContext,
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
} from '@opentelemetry/api';
import type { OtlpMmapClient } from './client.js';
import { native, SpanEventKind, type NativeLinkInput } from './native.js';
import { bytesToHex, hexToFixedBytes, timeInputToUnixNano } from './types.js';

const SPAN_FLAG_HAS_IS_REMOTE = 0x100;
const SPAN_FLAG_IS_REMOTE = 0x200;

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
  private readonly traceIdBytes: Buffer;
  private readonly spanIdBytes: Buffer;
  private readonly ctx: SpanContext;
  private statusCode: SpanStatusCode = SpanStatusCode.UNSET;
  private statusMessage?: string;
  private ended = false;

  constructor(
    client: OtlpMmapClient,
    scopeRef: number,
    name: string,
    options: SpanOptions | undefined,
    parentSpanCtx: SpanContext | undefined,
  ) {
    this.client = client;
    this.scopeRef = scopeRef;

    const hasParent =
      !options?.root &&
      parentSpanCtx !== undefined &&
      otelTrace.isSpanContextValid(parentSpanCtx);

    this.traceIdBytes = hasParent
      ? hexToFixedBytes(parentSpanCtx.traceId, 16)
      : native.generateTraceId();
    this.spanIdBytes = native.generateSpanId();

    const traceFlags = hasParent ? parentSpanCtx.traceFlags : TraceFlags.SAMPLED;
    const traceState = hasParent ? parentSpanCtx.traceState : undefined;

    this.ctx = {
      traceId: bytesToHex(this.traceIdBytes),
      spanId: bytesToHex(this.spanIdBytes),
      traceFlags,
      traceState,
      isRemote: false,
    };

    const startTimeNs = timeInputToUnixNano(options?.startTime);
    const wireFlags = spanContextToWireFlags(this.ctx);

    this.client.writer.writeSpanEvent({
      eventKind: SpanEventKind.START_SPAN,
      scopeRef: this.scopeRef,
      traceId: this.traceIdBytes,
      spanId: this.spanIdBytes,
      timestampNs: startTimeNs,
      spanKind: apiSpanKindToWire(options?.kind),
      flags: wireFlags,
      parentSpanId: hasParent ? hexToFixedBytes(parentSpanCtx.spanId, 8) : undefined,
      traceState: traceState?.serialize(),
      name,
      attributes: options?.attributes as Record<string, unknown> | undefined,
    });

    if (options?.links && options.links.length > 0) {
      this.addLinks(options.links);
    }
  }

  spanContext(): SpanContext {
    return this.ctx;
  }

  setAttribute(key: string, value: AttributeValue): this {
    if (this.ended) return this;
    this.client.writer.writeSpanEvent({
      eventKind: SpanEventKind.UPDATE_ATTRIBUTES,
      scopeRef: this.scopeRef,
      traceId: this.traceIdBytes,
      spanId: this.spanIdBytes,
      timestampNs: 0n,
      attributes: { [key]: value },
    });
    return this;
  }

  setAttributes(attributes: Attributes): this {
    if (this.ended) return this;
    const entries = Object.keys(attributes);
    if (entries.length === 0) return this;
    this.client.writer.writeSpanEvent({
      eventKind: SpanEventKind.UPDATE_ATTRIBUTES,
      scopeRef: this.scopeRef,
      traceId: this.traceIdBytes,
      spanId: this.spanIdBytes,
      timestampNs: 0n,
      attributes: attributes as Record<string, unknown>,
    });
    return this;
  }

  addEvent(
    name: string,
    attributesOrStartTime?: Attributes | TimeInput,
    startTime?: TimeInput,
  ): this {
    if (this.ended) return this;
    let attrs: Record<string, unknown> | undefined;
    let timeInput: TimeInput | undefined = startTime;
    if (attributesOrStartTime !== undefined) {
      if (isTimeInput(attributesOrStartTime) && startTime === undefined) {
        timeInput = attributesOrStartTime;
      } else if (typeof attributesOrStartTime === 'object') {
        attrs = attributesOrStartTime as Record<string, unknown>;
      }
    }
    this.client.writer.writeSpanEvent({
      eventKind: SpanEventKind.ADD_EVENT,
      scopeRef: this.scopeRef,
      traceId: this.traceIdBytes,
      spanId: this.spanIdBytes,
      timestampNs: timeInputToUnixNano(timeInput),
      name,
      attributes: attrs,
    });
    return this;
  }

  addLink(link: Link): this {
    if (this.ended) return this;
    return this.addLinks([link]);
  }

  addLinks(links: Link[]): this {
    if (this.ended || links.length === 0) return this;
    this.client.writer.writeSpanEvent({
      eventKind: SpanEventKind.ADD_LINK,
      scopeRef: this.scopeRef,
      traceId: this.traceIdBytes,
      spanId: this.spanIdBytes,
      timestampNs: 0n,
      links: links.map(linkToNative),
    });
    return this;
  }

  setStatus(status: SpanStatus): this {
    if (this.ended) return this;
    // OTel spec: OK > ERROR > UNSET; once OK is set, ignore further changes; ignore UNSET
    if (this.statusCode === SpanStatusCode.OK || status.code === SpanStatusCode.UNSET) {
      return this;
    }
    this.statusCode = status.code;
    this.statusMessage = status.code === SpanStatusCode.ERROR ? status.message : undefined;
    this.client.writer.writeSpanEvent({
      eventKind: SpanEventKind.SET_STATUS,
      scopeRef: this.scopeRef,
      traceId: this.traceIdBytes,
      spanId: this.spanIdBytes,
      timestampNs: 0n,
      statusCode: this.statusCode,
      statusMessage: this.statusMessage,
    });
    return this;
  }

  updateName(name: string): this {
    if (this.ended) return this;
    this.client.writer.writeSpanEvent({
      eventKind: SpanEventKind.CHANGE_SPAN_NAME,
      scopeRef: this.scopeRef,
      traceId: this.traceIdBytes,
      spanId: this.spanIdBytes,
      timestampNs: 0n,
      name,
    });
    return this;
  }

  end(endTime?: TimeInput): void {
    if (this.ended) return;
    this.ended = true;
    this.client.writer.writeSpanEvent({
      eventKind: SpanEventKind.END_SPAN,
      scopeRef: this.scopeRef,
      traceId: this.traceIdBytes,
      spanId: this.spanIdBytes,
      timestampNs: timeInputToUnixNano(endTime),
      statusCode: this.statusCode,
      statusMessage: this.statusMessage,
    });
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
    const activeCtx = context ?? otelContext.active();
    const parentSpanCtx = otelTrace.getSpanContext(activeCtx);
    return new MmapSpan(this.client, this.scopeRef, name, options, parentSpanCtx);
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
