export { OtlpMmapClient, type ObservableCollectorFn } from './client.js';
export {
  TELEMETRY_SDK_NAME,
  TELEMETRY_SDK_LANGUAGE,
  TELEMETRY_SDK_VERSION,
  defaultServiceName,
  parseOtelResourceAttributes,
  resolveResourceAttributes,
} from './resource.js';
export { MmapTracerProvider, MmapTracer, MmapSpan } from './trace.js';
export { MmapMeterProvider, MmapMeter } from './metrics.js';
export {
  MmapLoggerProvider,
  MmapLogger,
  type ExtendedLogRecord,
  type ExtendedLoggerOptions,
} from './logs.js';
export {
  native,
  FeatureFlags,
  ProducerState,
  SignalKind,
  CodecId,
  DictKind,
  AggKind,
  Temporality,
  AggFlags,
  SpanEventKind,
  ValKind,
  WriteStatus,
  type WriteStatusCode,
  type NativeAddon,
  type NativeMmapWriter,
  type NativeWriterOptions,
  type NativeWriterStats,
  type NativeOverflowConfig,
  type NativeOverflowConfigInput,
  type OverflowMode,
  type OverflowProfile,
  type NativeLaneConfig,
  type NativeSpanContext,
  type NativeMetricRefInput,
  type NativeMeasurementInput,
  type NativeSoaRowInput,
  type NativeSpanEventInput,
  type NativeLogEventInput,
  type NativeTlvAttrInput,
  type NativeAttributesInput,
} from './native.js';
export {
  OverflowConfig,
  type OverflowConfigOptions,
  type OtlpMmapConfig,
  type ResourceConfig,
  type SizingPreset,
  timeInputToUnixNano,
  hexToFixedBytes,
  bytesToHex,
} from './types.js';

import { OtlpMmapClient } from './client.js';
import { MmapLoggerProvider } from './logs.js';
import { MmapMeterProvider } from './metrics.js';
import { MmapTracerProvider } from './trace.js';
import type { OtlpMmapConfig } from './types.js';

export interface OtlpMmapSdk {
  client: OtlpMmapClient;
  tracerProvider: MmapTracerProvider;
  meterProvider: MmapMeterProvider;
  loggerProvider: MmapLoggerProvider;
  flush(): Promise<void>;
  shutdown(): Promise<void>;
}

/**
 * Convenience initializer creating a shared OtlpMmapClient and wired OpenTelemetry
 * TracerProvider, MeterProvider, and LoggerProvider.
 */
export function initOtlpMmap(config: OtlpMmapConfig): OtlpMmapSdk {
  const client = new OtlpMmapClient(config);
  const tracerProvider = new MmapTracerProvider(client);
  const meterProvider = new MmapMeterProvider(client);
  const loggerProvider = new MmapLoggerProvider(client);
  return {
    client,
    tracerProvider,
    meterProvider,
    loggerProvider,
    flush: () => client.flush(),
    shutdown: () => client.shutdown(),
  };
}
