import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = dirname(fileURLToPath(import.meta.url));
const require = createRequire(import.meta.url);

export const FeatureFlags = {
  HAS_FUTEX_WAKEUP: 0x0000_0001,
  HAS_COLUMNAR_SOA: 0x0000_0002,
  HAS_MMAP_STAGED_SOA: 0x0000_0004,
  HAS_ATTR_SET_DICT: 0x0000_0008,
  HAS_UDS_DOORBELL: 0x0000_0010,
  HAS_BACKPRESSURE_WAKEUP: 0x0000_0020,
  HAS_FILE_PRIORITY: 0x0000_0040,
} as const;

export const ProducerState = {
  INIT: 0,
  ACTIVE: 1,
  DRAINING: 2,
  CLOSED: 3,
} as const;

export const SignalKind = {
  PADDING: 0,
  METRICS: 1,
  TRACES: 2,
  LOGS: 3,
} as const;

export const CodecId = {
  COMPACT_BINARY: 0x01,
  COLUMNAR_SOA: 0x02,
  WRAP_PADDING: 0xff,
} as const;

export const DictKind = {
  STRING: 1,
  RESOURCE: 2,
  SCOPE: 3,
  METRIC_REF: 4,
  ATTRIBUTE_SET: 5,
} as const;

export const AggKind = {
  GAUGE: 1,
  SUM: 2,
  EXPLICIT_HISTOGRAM: 3,
  EXPONENTIAL_HISTOGRAM: 4,
  SUMMARY: 5,
} as const;

export const Temporality = {
  UNSPECIFIED: 0,
  DELTA: 1,
  CUMULATIVE: 2,
} as const;

export const AggFlags = {
  IS_MONOTONIC: 0x01,
  NO_MIN_MAX: 0x02,
  IS_ASYNCHRONOUS: 0x04,
} as const;

export const SpanEventKind = {
  START_SPAN: 1,
  END_SPAN: 2,
  CHANGE_SPAN_NAME: 3,
  UPDATE_ATTRIBUTES: 4,
  ADD_LINK: 5,
  SET_STATUS: 6,
  ADD_EVENT: 7,
} as const;

export const ValKind = {
  EMPTY: 0,
  STRING: 1,
  BOOL_FALSE: 2,
  BOOL_TRUE: 3,
  INT32: 4,
  INT64: 5,
  DOUBLE: 6,
  BYTES: 7,
  VALUE_REF32: 8,
  VALUE_REF64: 9,
  ARRAY: 10,
  KVLIST: 11,
} as const;

export const WriteStatus = {
  Ok: 0,
  Full: 1,
  MessageTooLarge: 2,
  Closed: 3,
} as const;

export type WriteStatusCode = (typeof WriteStatus)[keyof typeof WriteStatus];

export interface NativeLaneConfig {
  numSpscShards?: number;
  spscShardCapacity?: number;
  mpscCapacity?: number;
  maxFrameSize?: number;
  defaultCodec?: number;
}

export type OverflowMode = 'drop' | 'block_timeout' | 'block';
export type OverflowProfile = 'production' | 'critical';

export interface NativeOverflowConfigInput {
  profile?: OverflowProfile | 'drop_all';
  policy?: OverflowMode;
  metrics?: OverflowMode;
  traces?: OverflowMode;
  logs?: OverflowMode;
  timeoutMs?: number;
  deadCollectorMs?: number;
}

export interface NativeOverflowConfig {
  metrics: OverflowMode;
  traces: OverflowMode;
  logs: OverflowMode;
  timeoutMs: number;
  deadCollectorMs: number;
}

export interface NativeWriterOptions {
  path: string;
  preset?: 'light' | 'edge' | 'standard' | 'high' | 'extreme' | 'minimal';
  attach?: boolean;
  useColumnarMetrics?: boolean;
  featureFlags?: number;
  startTimeUnixNano?: bigint | number;
  fileGeneration?: bigint | number;
  producerPid?: number;
  initialDictCapacity?: number;
  maxDictBytes?: number;
  maxAttrSetCache?: number;
  maxStringCache?: number;
  dictLockTimeoutMs?: number;
  lanes?: [NativeLaneConfig, NativeLaneConfig, NativeLaneConfig];
  overflow?: OverflowProfile | 'drop_all' | NativeOverflowConfigInput;
}

export interface NativeTlvAttrInput {
  key?: string;
  keyRef?: number | bigint;
  keyRef64?: boolean;
  value: unknown;
}

export type NativeAttributesInput = Record<string, unknown> | NativeTlvAttrInput[];

export interface NativeSpanContext {
  traceId: Uint8Array;
  spanId: Uint8Array;
  flags?: number;
}

export interface NativeMetricRefInput {
  scopeRef: number;
  name?: string;
  nameRef?: number;
  description?: string;
  descriptionRef?: number;
  unit?: string;
  unitRef?: number;
  startTimeUnixNano?: bigint | number;
  aggKind: number;
  temporality: number;
  aggFlags?: number;
  isAsync?: boolean;
  boundaries?: number[];
  maxBuckets?: number;
  maxScale?: number;
  zeroThreshold?: number;
  quantiles?: number[];
  allowedAttrKeyRefs?: number[];
  metadataAttrs?: NativeAttributesInput;
}

export interface NativeMeasurementInput {
  metricRef: number;
  timeUnixNano: bigint | number;
  isDouble?: boolean;
  value: number | bigint;
  noRecordedValue?: boolean;
  attrSetRef?: number;
  spanContext?: NativeSpanContext;
  attributes?: NativeAttributesInput;
}

export interface NativeSoaRowInput {
  metricRef: number;
  timeUnixNano: bigint | number;
  isDouble?: boolean;
  value: number | bigint;
  noRecordedValue?: boolean;
  attrSetRef?: number;
  exemplar?: NativeSpanContext;
  attributes?: NativeAttributesInput;
}

export interface NativeLinkInput {
  traceId: Uint8Array;
  spanId: Uint8Array;
  flags?: number;
  droppedAttributesCount?: number;
  traceState?: string;
  attributes?: NativeAttributesInput;
}

export interface NativeSpanEventInput {
  eventKind: number;
  scopeRef: number;
  traceId: Uint8Array;
  spanId: Uint8Array;
  timestampNs?: bigint | number;
  spanKind?: number;
  flags?: number;
  parentSpanId?: Uint8Array;
  traceState?: string;
  name?: string;
  statusCode?: number;
  statusMessage?: string;
  droppedAttributesCount?: number;
  endDroppedCounts?: { attributes?: number; events?: number; links?: number };
  attributes?: NativeAttributesInput;
  links?: NativeLinkInput[];
}

export interface NativeLogEventInput {
  severityNumber?: number;
  scopeRef: number;
  timeUnixNano?: bigint | number;
  observedTimeUnixNano?: bigint | number;
  eventName?: string;
  eventNameRef?: number;
  droppedAttributesCount?: number;
  spanContext?: NativeSpanContext;
  severityText?: string;
  body?: unknown;
  attributes?: NativeAttributesInput;
}

export interface NativeWriterStats {
  droppedFrames: bigint;
  droppedBytes: bigint;
  backpressureWaits: bigint;
  shedFrames: bigint;
  laneDroppedFrames: [bigint, bigint, bigint];
  dictEnd: bigint;
  dictEntries: bigint;
  dictCapacity: bigint;
  producerState: number;
  wakeEpoch: number;
  fileGeneration: bigint;
  dictOffset: bigint;
}

export interface NativeMmapWriter {
  internString(str: string): number;
  internResource(opts?: {
    schemaUrl?: string;
    schemaUrlRef?: number;
    droppedAttributesCount?: number;
    attributes?: NativeAttributesInput;
  }): number;
  internScope(opts?: {
    resourceRef?: number;
    name?: string;
    nameRef?: number;
    version?: string;
    versionRef?: number;
    schemaUrl?: string;
    schemaUrlRef?: number;
    droppedAttributesCount?: number;
    attributes?: NativeAttributesInput;
  }): number;
  internMetricRef(opts: NativeMetricRefInput): number;
  internAttributeSet(attrs: NativeAttributesInput): number;
  writeMeasurement(m: NativeMeasurementInput): WriteStatusCode;
  recordMetricBatched(row: NativeSoaRowInput): WriteStatusCode;
  recordMetricFast(
    metricRef: number,
    value: number | bigint,
    isDouble: boolean,
    timeNs?: bigint | number,
    attrSetRef?: number,
    exemplarIdBuf24?: Uint8Array,
    exemplarFlags?: number,
  ): WriteStatusCode;
  flushMetrics(): WriteStatusCode;
  writeSpanEvent(ev: NativeSpanEventInput): WriteStatusCode;
  writeLogEvent(log: NativeLogEventInput): WriteStatusCode;
  startSpanFast(
    outIdBuf24: Buffer,
    scopeRef: number,
    name: string,
    spanKind: number,
    parentIdBuf24?: Uint8Array,
    flags?: number,
    traceState?: string,
    startTimeNs?: bigint | number,
    preAttrsBuf?: Uint8Array,
    preAttrsLen?: number,
    rawAttrsObj?: Record<string, unknown>,
  ): WriteStatusCode;
  setAttributeFast(
    scopeRef: number,
    idBuf24: Uint8Array,
    keyRefOrKey: number | string,
    value: unknown,
  ): WriteStatusCode;
  updateAttributesFast(
    scopeRef: number,
    idBuf24: Uint8Array,
    preAttrsBuf?: Uint8Array,
    preAttrsLen?: number,
    rawAttrsObj?: Record<string, unknown>,
  ): WriteStatusCode;
  addEventFast(
    scopeRef: number,
    idBuf24: Uint8Array,
    name: string,
    timestampNs?: bigint | number,
    preAttrsBuf?: Uint8Array,
    preAttrsLen?: number,
    rawAttrsObj?: Record<string, unknown>,
  ): WriteStatusCode;
  updateNameFast(scopeRef: number, idBuf24: Uint8Array, name: string): WriteStatusCode;
  setStatusFast(
    scopeRef: number,
    idBuf24: Uint8Array,
    statusCode: number,
    statusMessage?: string,
  ): WriteStatusCode;
  endSpanFast(
    scopeRef: number,
    idBuf24: Uint8Array,
    statusCode: number,
    statusMessage?: string,
    endTimeNs?: bigint | number,
  ): WriteStatusCode;
  writeLogFast(
    scopeRef: number,
    severityNumber: number,
    severityText?: string,
    eventNameRefOrStr?: number | string,
    body?: unknown,
    idBuf24?: Uint8Array,
    traceFlags?: number,
    preAttrsBuf?: Uint8Array,
    preAttrsLen?: number,
    rawAttrsObj?: Record<string, unknown>,
    timeUnixNano?: bigint | number,
    observedTimeUnixNano?: bigint | number,
  ): WriteStatusCode;
  writeRawPayload(
    laneIdx: number,
    codecId: number,
    signalKind: number,
    payload: Uint8Array,
  ): WriteStatusCode;
  recordDrop(laneIdx: number, payloadBytes?: number): void;
  updateHeartbeat(timeNs?: bigint | number): void;
  drain(): void;
  shutdown(): void;
  getStats(): NativeWriterStats;
  getOverflowConfig(): NativeOverflowConfig;
}

export interface NativeAddon {
  MmapWriter: new (opts: NativeWriterOptions) => NativeMmapWriter;
  nowUnixNano(): bigint;
  generateTraceId(): Buffer;
  generateSpanId(): Buffer;
  encodeFileHeader(opts: Record<string, unknown>): Buffer;
  decodeFileHeader(buf: Uint8Array): Record<string, unknown>;
  encodeLaneDescriptor(opts: Record<string, unknown>): Buffer;
  decodeLaneDescriptor(buf: Uint8Array): Record<string, unknown>;
  encodeDictEntry(entry: Record<string, unknown>): Buffer;
  decodeDictEntry(buf: Uint8Array): Record<string, unknown>;
  encodeMeasurementFrame(opts: NativeMeasurementInput): Buffer;
  decodeMeasurementFrame(buf: Uint8Array): Record<string, unknown>;
  encodeSpanEventFrame(opts: NativeSpanEventInput): Buffer;
  decodeSpanEventFrame(buf: Uint8Array): Record<string, unknown>;
  encodeLogEventFrame(opts: NativeLogEventInput): Buffer;
  decodeLogEventFrame(buf: Uint8Array): Record<string, unknown>;
  encodeSoaMetricsFrame(rows: NativeSoaRowInput[], maxFrameSize?: number): Buffer;
  decodeSoaMetricsFrame(buf: Uint8Array): Array<Record<string, unknown>>;
  drainMmapFile(path: string, advanceHeads?: boolean): {
    header: Record<string, unknown>;
    lanes: Array<Record<string, unknown>>;
    dictEntries: Array<Record<string, unknown>>;
    metricsFrames: Array<{ codecId: number; signalKind: number; rawFrame: Buffer; payload: Buffer }>;
    tracesFrames: Array<{ codecId: number; signalKind: number; rawFrame: Buffer; payload: Buffer }>;
    logsFrames: Array<{ codecId: number; signalKind: number; rawFrame: Buffer; payload: Buffer }>;
  };
  setWaitState(path: string, waitState: number): void;
}

const addonPath = resolve(__dirname, '..', 'build', 'Release', 'otlp_mmap_native.node');
export const native: NativeAddon = require(addonPath) as NativeAddon;
