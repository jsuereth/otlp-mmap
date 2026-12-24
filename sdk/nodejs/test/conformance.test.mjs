import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, it } from 'node:test';
import {
  AggFlags,
  AggKind,
  CodecId,
  DictKind,
  FeatureFlags,
  native,
  ProducerState,
  SignalKind,
  SpanEventKind,
  Temporality,
} from '../dist/index.js';

/** Parse formatted hex dump from spec/CONFORMANCE_VECTORS.md into a Buffer. */
function parseHex(dump) {
  const bytes = [];
  for (const line of dump.trim().split('\n')) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith('#')) continue;
    const colon = trimmed.indexOf(':');
    const hexPart = colon >= 0 ? trimmed.slice(colon + 1) : trimmed;
    for (const tok of hexPart.trim().split(/\s+/)) {
      if (tok) bytes.push(parseInt(tok, 16));
    }
  }
  return Buffer.from(bytes);
}

// Shared constants from spec/CONFORMANCE_VECTORS.md
const START_TS = 1_700_000_000_000_000_000n;
const T1 = 1_700_000_001_000_000_000n;
const T2 = 1_700_000_001_000_500_000n;
const T3 = 1_700_000_001_001_000_000n;
const TRACE_ID = Buffer.from('0102030405060708090a0b0c0d0e0f10', 'hex');
const SPAN_ID = Buffer.from('a1a2a3a4a5a6a7a8', 'hex');
const PARENT_SPAN_ID = Buffer.from('b1b2b3b4b5b6b7b8', 'hex');

// ============================================================================
// All 20 Normative Hex Conformance Vectors from spec/CONFORMANCE_VECTORS.md
// ============================================================================

const VEC_1_FILE_HEADER = parseHex(`
0000: 4F 54 4C 50 4D 4D 50 32 02 00 00 00 0B 00 00 00
0010: 00 00 2A 36 FE 9C 97 17 00 01 00 00 00 00 00 00
0020: 00 34 00 00 00 00 00 00 00 00 00 04 00 00 00 00
0030: 08 07 06 05 04 03 02 01 92 10 00 00 00 00 00 00
0040: 00 00 2A 36 FE 9C 97 17 01 00 00 00 00 00 00 00
0050: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
0060: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
0070: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
0080: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
0090: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
00A0: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
00B0: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
00C0: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
00D0: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
00E0: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
00F0: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
`);

const VEC_2_LANE_DESC = parseHex(`
0000: 01 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
0010: 00 00 00 00 00 00 00 00 C0 01 00 00 00 00 00 00
0020: 00 10 00 00 00 00 00 00 00 02 00 00 02 00 00 00
0030: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
`);

const VEC_3A_STRINGS = [
  {
    ref: 64,
    str: 'service.name',
    hex: parseHex(`
0000: 14 00 00 00 01 00 00 00 73 65 72 76 69 63 65 2E
0010: 6E 61 6D 65 00 00 00 00
`),
  },
  {
    ref: 88,
    str: 'otlp.demo',
    hex: parseHex(`
0000: 11 00 00 00 01 00 00 00 6F 74 6C 70 2E 64 65 6D
0010: 6F 00 00 00 00 00 00 00
`),
  },
  {
    ref: 112,
    str: '1.0.0',
    hex: parseHex(`
0000: 0D 00 00 00 01 00 00 00 31 2E 30 2E 30 00 00 00
`),
  },
  {
    ref: 128,
    str: 'http.req.count',
    hex: parseHex(`
0000: 16 00 00 00 01 00 00 00 68 74 74 70 2E 72 65 71
0010: 2E 63 6F 75 6E 74 00 00
`),
  },
  {
    ref: 152,
    str: '{req}',
    hex: parseHex(`
0000: 0D 00 00 00 01 00 00 00 7B 72 65 71 7D 00 00 00
`),
  },
  {
    ref: 168,
    str: 'http.method',
    hex: parseHex(`
0000: 13 00 00 00 01 00 00 00 68 74 74 70 2E 6D 65 74
0010: 68 6F 64 00 00 00 00 00
`),
  },
  {
    ref: 192,
    str: 'http.status',
    hex: parseHex(`
0000: 13 00 00 00 01 00 00 00 68 74 74 70 2E 73 74 61
0010: 74 75 73 00 00 00 00 00
`),
  },
];

const VEC_3B_RESOURCE = parseHex(`
0000: 22 00 00 00 02 00 00 00 00 00 00 00 00 00 00 00
0010: 01 00 00 00 81 40 00 00 00 08 63 68 65 63 6B 6F
0020: 75 74 00 00 00 00 00 00
`);

const VEC_3C_SCOPE = parseHex(`
0000: 20 00 00 00 03 00 00 00 D8 00 00 00 58 00 00 00
0010: 70 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
`);

const VEC_3D_METRIC_REF = parseHex(`
0000: 28 00 00 00 04 00 00 00 00 01 00 00 80 00 00 00
0010: 00 00 00 00 98 00 00 00 00 00 00 00 00 00 00 00
0020: 02 02 01 00 00 00 00 00
`);

const VEC_3E_ATTR_SET = parseHex(`
0000: 1E 00 00 00 05 00 00 00 02 00 00 00 81 A8 00 00
0010: 00 03 47 45 54 04 C0 00 00 00 C8 00 00 00 00 00
`);

const VEC_4A_MEAS_ATTR_SET = parseHex(`
0000: 24 00 00 00 01 01 00 00 04 00 00 00 20 01 00 00
0010: 00 CA C4 71 FE 9C 97 17 2A 00 00 00 00 00 00 00
0020: 48 01 00 00 00 00 00 00
`);

const VEC_4B_MEAS_DOUBLE_INLINE = parseHex(`
0000: 32 00 00 00 01 01 00 00 01 02 00 00 20 01 00 00
0010: 00 CA C4 71 FE 9C 97 17 00 00 00 00 00 80 2C 40
0020: 81 A8 00 00 00 03 47 45 54 04 C0 00 00 00 C8 00
0030: 00 00 00 00 00 00 00 00
`);

const VEC_5A_START_SPAN = parseHex(`
0000: 50 00 00 00 01 02 00 00 01 01 01 00 00 01 00 00
0010: 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
0020: A1 A2 A3 A4 A5 A6 A7 A8 00 CA C4 71 FE 9C 97 17
0030: 02 00 00 00 01 00 00 00 B1 B2 B3 B4 B5 B6 B7 B8
0040: 05 00 47 45 54 20 2F 81 A8 00 00 00 03 47 45 54
`);

const VEC_5B_ADD_EVENT = parseHex(`
0000: 40 00 00 00 01 02 00 00 07 00 01 00 00 01 00 00
0010: 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
0020: A1 A2 A3 A4 A5 A6 A7 A8 20 6B CC 71 FE 9C 97 17
0030: 05 00 64 62 2E 6F 6B 04 C0 00 00 00 C8 00 00 00
`);

const VEC_5C_END_SPAN = parseHex(`
0000: 34 00 00 00 01 02 00 00 02 00 00 00 00 01 00 00
0010: 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
0020: A1 A2 A3 A4 A5 A6 A7 A8 40 0C D4 71 FE 9C 97 17
0030: 01 00 00 00 00 00 00 00
`);

const VEC_6_LOG_EVENT = parseHex(`
0000: 52 00 00 00 01 03 00 00 1D 09 01 00 00 01 00 00
0010: 00 CA C4 71 FE 9C 97 17 64 CA C4 71 FE 9C 97 17
0020: 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
0030: A1 A2 A3 A4 A5 A6 A7 A8 01 00 00 00 04 00 49 4E
0040: 46 4F 81 05 68 65 6C 6C 6F 04 C0 00 00 00 C8 00
0050: 00 00 00 00 00 00 00 00
`);

const VEC_7_SOA_METRICS = parseHex(`
0000: 71 00 00 00 02 01 00 00 02 00 03 00 20 01 00 00
0010: 00 CA C4 71 FE 9C 97 17 04 00 00 00 03 00 00 00
0020: 00 00 00 00 00 00 00 00 0A 00 00 00 00 00 00 00
0030: 00 00 00 00 00 00 04 40 00 00 00 00 E8 03 00 00
0040: 00 01 00 00 A8 00 00 00 C0 00 00 00 A8 00 00 00
0050: C0 00 00 00 00 00 03 00 C8 00 00 00 00 00 03 00
0060: C9 00 00 00 00 00 02 00 04 00 01 04 01 04 47 45
0070: 54 00 00 00 00 00 00 00
`);

describe('OTLP-MMAP v2 Conformance Vectors (All 20 Hex Vectors Byte-for-Byte)', () => {
  it('Vector 1: File Header (256 B) encode & decode', () => {
    const encoded = native.encodeFileHeader({
      version: 2,
      featureFlags:
        FeatureFlags.HAS_FUTEX_WAKEUP |
        FeatureFlags.HAS_COLUMNAR_SOA |
        FeatureFlags.HAS_ATTR_SET_DICT,
      startTimeUnixNano: START_TS,
      laneDirOffset: 256,
      dictOffset: 13312,
      maxDictBytes: 67_108_864,
      fileGeneration: 0x0102_0304_0506_0708n,
      producerPid: 4242,
      producerHeartbeatNs: START_TS,
      producerState: ProducerState.ACTIVE,
    });
    assert.equal(encoded.length, 256);
    assert.deepEqual(encoded, VEC_1_FILE_HEADER);

    const decoded = native.decodeFileHeader(VEC_1_FILE_HEADER);
    assert.equal(decoded.version, 2);
    assert.equal(decoded.featureFlags, 0x0b);
    assert.equal(decoded.startTimeUnixNano, START_TS);
    assert.equal(decoded.laneDirOffset, 256n);
    assert.equal(decoded.dictOffset, 13312n);
    assert.equal(decoded.maxDictBytes, 67_108_864n);
    assert.equal(decoded.fileGeneration, 0x0102_0304_0506_0708n);
    assert.equal(decoded.producerPid, 4242);
    assert.equal(decoded.producerHeartbeatNs, START_TS);
    assert.equal(decoded.producerState, ProducerState.ACTIVE);
  });

  it('Vector 2: Lane Descriptor (64 B, Metrics Lane) encode & decode', () => {
    const encoded = native.encodeLaneDescriptor({
      signalKind: SignalKind.METRICS,
      numSpscShards: 0,
      spscBaseOffset: 0,
      spscShardCapacity: 0,
      mpscOffset: 448,
      mpscCapacity: 4096,
      maxFrameSize: 512,
      defaultCodec: CodecId.COLUMNAR_SOA,
      claimedSpscMask: 0,
      laneDroppedFrames: 0,
    });
    assert.equal(encoded.length, 64);
    assert.deepEqual(encoded, VEC_2_LANE_DESC);

    const decoded = native.decodeLaneDescriptor(VEC_2_LANE_DESC);
    assert.equal(decoded.signalKind, SignalKind.METRICS);
    assert.equal(decoded.numSpscShards, 0);
    assert.equal(decoded.mpscOffset, 448n);
    assert.equal(decoded.mpscCapacity, 4096n);
    assert.equal(decoded.maxFrameSize, 512);
    assert.equal(decoded.defaultCodec, CodecId.COLUMNAR_SOA);
  });

  for (const [idx, item] of VEC_3A_STRINGS.entries()) {
    it(`Vector 3a[${idx + 1}/7]: Dictionary String "${item.str}" (ref=${item.ref}) encode & decode`, () => {
      const encoded = native.encodeDictEntry({ kind: DictKind.STRING, value: item.str });
      assert.deepEqual(encoded, item.hex);
      const decoded = native.decodeDictEntry(item.hex);
      assert.equal(decoded.kind, DictKind.STRING);
      assert.equal(decoded.value, item.str);
    });
  }

  it('Vector 3b: Dictionary Resource (ref=216) encode & decode', () => {
    const encoded = native.encodeDictEntry({
      kind: DictKind.RESOURCE,
      schemaUrlRef: 0,
      droppedAttributesCount: 0,
      attributes: [{ keyRef: 64, value: 'checkout' }],
    });
    assert.deepEqual(encoded, VEC_3B_RESOURCE);

    const decoded = native.decodeDictEntry(VEC_3B_RESOURCE);
    assert.equal(decoded.kind, DictKind.RESOURCE);
    assert.equal(decoded.entryLen, 34);
    assert.equal(decoded.attributes.length, 1);
    assert.equal(decoded.attributes[0].keyRef, 64);
    assert.equal(decoded.attributes[0].value, 'checkout');
  });

  it('Vector 3c: Dictionary InstrumentationScope (ref=256) encode & decode', () => {
    const encoded = native.encodeDictEntry({
      kind: DictKind.SCOPE,
      resourceRef: 216,
      nameRef: 88,
      versionRef: 112,
      schemaUrlRef: 0,
      droppedAttributesCount: 0,
      attributes: [],
    });
    assert.deepEqual(encoded, VEC_3C_SCOPE);

    const decoded = native.decodeDictEntry(VEC_3C_SCOPE);
    assert.equal(decoded.kind, DictKind.SCOPE);
    assert.equal(decoded.resourceRef, 216);
    assert.equal(decoded.nameRef, 88);
    assert.equal(decoded.versionRef, 112);
  });

  it('Vector 3d: Dictionary MetricRef (ref=288) encode & decode', () => {
    const encoded = native.encodeDictEntry({
      kind: DictKind.METRIC_REF,
      scopeRef: 256,
      nameRef: 128,
      descriptionRef: 0,
      unitRef: 152,
      startTimeUnixNano: 0n,
      aggKind: AggKind.SUM,
      temporality: Temporality.CUMULATIVE,
      aggFlags: AggFlags.IS_MONOTONIC,
    });
    assert.deepEqual(encoded, VEC_3D_METRIC_REF);

    const decoded = native.decodeDictEntry(VEC_3D_METRIC_REF);
    assert.equal(decoded.kind, DictKind.METRIC_REF);
    assert.equal(decoded.scopeRef, 256);
    assert.equal(decoded.nameRef, 128);
    assert.equal(decoded.unitRef, 152);
    assert.equal(decoded.aggKind, AggKind.SUM);
    assert.equal(decoded.temporality, Temporality.CUMULATIVE);
    assert.equal(decoded.aggFlags, AggFlags.IS_MONOTONIC);
  });

  it('Vector 3e: Dictionary AttributeSet (ref=328) encode & decode', () => {
    const encoded = native.encodeDictEntry({
      kind: DictKind.ATTRIBUTE_SET,
      attributes: [
        { keyRef: 168, value: 'GET' },
        { keyRef: 192, value: 200 },
      ],
    });
    assert.deepEqual(encoded, VEC_3E_ATTR_SET);

    const decoded = native.decodeDictEntry(VEC_3E_ATTR_SET);
    assert.equal(decoded.kind, DictKind.ATTRIBUTE_SET);
    assert.equal(decoded.attributes.length, 2);
    assert.equal(decoded.attributes[0].keyRef, 168);
    assert.equal(decoded.attributes[0].value, 'GET');
    assert.equal(decoded.attributes[1].keyRef, 192);
    assert.equal(decoded.attributes[1].value, 200);
  });

  it('Vector 4a: Codec 0x01 Measurement with attr_set_ref (40 B) encode & decode', () => {
    const encoded = native.encodeMeasurementFrame({
      metricRef: 288,
      timeUnixNano: T1,
      isDouble: false,
      value: 42n,
      attrSetRef: 328,
    });
    assert.deepEqual(encoded, VEC_4A_MEAS_ATTR_SET);

    const decoded = native.decodeMeasurementFrame(VEC_4A_MEAS_ATTR_SET);
    assert.equal(decoded.metricRef, 288);
    assert.equal(decoded.timeUnixNano, T1);
    assert.equal(decoded.isDouble, false);
    assert.equal(decoded.value, 42n);
    assert.equal(decoded.attrSetRef, 328);
  });

  it('Vector 4b: Codec 0x01 Measurement double + 2 inline TLV attrs (56 B) encode & decode', () => {
    const encoded = native.encodeMeasurementFrame({
      metricRef: 288,
      timeUnixNano: T1,
      isDouble: true,
      value: 14.25,
      attributes: [
        { keyRef: 168, value: 'GET' },
        { keyRef: 192, value: 200 },
      ],
    });
    assert.deepEqual(encoded, VEC_4B_MEAS_DOUBLE_INLINE);

    const decoded = native.decodeMeasurementFrame(VEC_4B_MEAS_DOUBLE_INLINE);
    assert.equal(decoded.metricRef, 288);
    assert.equal(decoded.isDouble, true);
    assert.equal(decoded.value, 14.25);
    assert.equal(decoded.attributes.length, 2);
    assert.equal(decoded.attributes[0].value, 'GET');
    assert.equal(decoded.attributes[1].value, 200);
  });

  it('Vector 5a: Codec 0x01 StartSpan (80 B) encode & decode', () => {
    const encoded = native.encodeSpanEventFrame({
      eventKind: SpanEventKind.START_SPAN,
      scopeRef: 256,
      traceId: TRACE_ID,
      spanId: SPAN_ID,
      timestampNs: T1,
      spanKind: 2, // SERVER
      flags: 1,
      parentSpanId: PARENT_SPAN_ID,
      name: 'GET /',
      attributes: [{ keyRef: 168, value: 'GET' }],
    });
    assert.deepEqual(encoded, VEC_5A_START_SPAN);

    const decoded = native.decodeSpanEventFrame(VEC_5A_START_SPAN);
    assert.equal(decoded.eventKind, SpanEventKind.START_SPAN);
    assert.equal(decoded.scopeRef, 256);
    assert.deepEqual(decoded.traceId, TRACE_ID);
    assert.deepEqual(decoded.spanId, SPAN_ID);
    assert.deepEqual(decoded.parentSpanId, PARENT_SPAN_ID);
    assert.equal(decoded.timestampNs, T1);
    assert.equal(decoded.spanKind, 2);
    assert.equal(decoded.flags, 1);
    assert.equal(decoded.name, 'GET /');
    assert.equal(decoded.attributes[0].value, 'GET');
  });

  it('Vector 5b: Codec 0x01 AddEvent (64 B) encode & decode', () => {
    const encoded = native.encodeSpanEventFrame({
      eventKind: SpanEventKind.ADD_EVENT,
      scopeRef: 256,
      traceId: TRACE_ID,
      spanId: SPAN_ID,
      timestampNs: T2,
      name: 'db.ok',
      attributes: [{ keyRef: 192, value: 200 }],
    });
    assert.deepEqual(encoded, VEC_5B_ADD_EVENT);

    const decoded = native.decodeSpanEventFrame(VEC_5B_ADD_EVENT);
    assert.equal(decoded.eventKind, SpanEventKind.ADD_EVENT);
    assert.equal(decoded.timestampNs, T2);
    assert.equal(decoded.name, 'db.ok');
    assert.equal(decoded.attributes[0].keyRef, 192);
    assert.equal(decoded.attributes[0].value, 200);
  });

  it('Vector 5c: Codec 0x01 EndSpan (56 B) encode & decode', () => {
    const encoded = native.encodeSpanEventFrame({
      eventKind: SpanEventKind.END_SPAN,
      scopeRef: 256,
      traceId: TRACE_ID,
      spanId: SPAN_ID,
      timestampNs: T3,
      statusCode: 1, // OK
    });
    assert.deepEqual(encoded, VEC_5C_END_SPAN);

    const decoded = native.decodeSpanEventFrame(VEC_5C_END_SPAN);
    assert.equal(decoded.eventKind, SpanEventKind.END_SPAN);
    assert.equal(decoded.timestampNs, T3);
    assert.equal(decoded.statusCode, 1);
  });

  it('Vector 6: Codec 0x01 LogEvent (88 B) encode & decode', () => {
    const encoded = native.encodeLogEventFrame({
      severityNumber: 9,
      scopeRef: 256,
      timeUnixNano: T1,
      observedTimeUnixNano: T1 + 100n,
      spanContext: { traceId: TRACE_ID, spanId: SPAN_ID, flags: 1 },
      severityText: 'INFO',
      body: 'hello',
      attributes: [{ keyRef: 192, value: 200 }],
    });
    assert.deepEqual(encoded, VEC_6_LOG_EVENT);

    const decoded = native.decodeLogEventFrame(VEC_6_LOG_EVENT);
    assert.equal(decoded.severityNumber, 9);
    assert.equal(decoded.scopeRef, 256);
    assert.equal(decoded.timeUnixNano, T1);
    assert.equal(decoded.observedTimeUnixNano, T1 + 100n);
    assert.deepEqual(decoded.spanContext.traceId, TRACE_ID);
    assert.deepEqual(decoded.spanContext.spanId, SPAN_ID);
    assert.equal(decoded.spanContext.flags, 1);
    assert.equal(decoded.severityText, 'INFO');
    assert.equal(decoded.body, 'hello');
    assert.equal(decoded.attributes[0].keyRef, 192);
    assert.equal(decoded.attributes[0].value, 200);
  });

  it('Vector 7: Codec 0x02 Columnar SoA Metrics Batch N=2 (120 B) encode & decode', () => {
    const encoded = native.encodeSoaMetricsFrame([
      {
        metricRef: 288,
        timeUnixNano: T1,
        isDouble: false,
        value: 10n,
        attributes: [
          { keyRef: 168, value: 'GET' },
          { keyRef: 192, value: 200 },
        ],
      },
      {
        metricRef: 288,
        timeUnixNano: T1 + 1000n,
        isDouble: true,
        value: 2.5,
        attributes: [
          { keyRef: 168, value: 'GET' },
          { keyRef: 192, value: 201 },
        ],
      },
    ]);
    assert.deepEqual(encoded, VEC_7_SOA_METRICS);

    const decoded = native.decodeSoaMetricsFrame(VEC_7_SOA_METRICS);
    assert.equal(decoded.length, 2);
    assert.equal(decoded[0].metricRef, 288);
    assert.equal(decoded[0].timeUnixNano, T1);
    assert.equal(decoded[0].isDouble, false);
    assert.equal(decoded[0].value, 10n);
    assert.equal(decoded[0].attributes[0].value, 'GET');
    assert.equal(decoded[0].attributes[1].value, 200);

    assert.equal(decoded[1].metricRef, 288);
    assert.equal(decoded[1].timeUnixNano, T1 + 1000n);
    assert.equal(decoded[1].isDouble, true);
    assert.equal(decoded[1].value, 2.5);
    assert.equal(decoded[1].attributes[0].value, 'GET');
    assert.equal(decoded[1].attributes[1].value, 201);
  });

  it('Live MmapWriter produces exact byte-for-byte file layout matching Vectors 1..7', () => {
    const dir = mkdtempSync(join(tmpdir(), 'otlp-mmap-vec-'));
    const file = join(dir, 'conformance.otlp');
    try {
      const writer = new native.MmapWriter({
        path: file,
        preset: 'minimal',
        useColumnarMetrics: true,
        featureFlags:
          FeatureFlags.HAS_FUTEX_WAKEUP |
          FeatureFlags.HAS_COLUMNAR_SOA |
          FeatureFlags.HAS_ATTR_SET_DICT,
        startTimeUnixNano: START_TS,
        fileGeneration: 0x0102_0304_0506_0708n,
        producerPid: 4242,
        overflow: 'drop_all',
      });

      // Verify File Header (offset 0..256) and Metrics Lane Descriptor (offset 256..320) live on disk!
      const rawBefore = readFileSync(file);
      assert.deepEqual(rawBefore.subarray(0, 256), VEC_1_FILE_HEADER);
      assert.deepEqual(rawBefore.subarray(256, 320), VEC_2_LANE_DESC);

      // Intern the exact 11 Dictionary v2 entries in Vector 3 order
      for (const s of VEC_3A_STRINGS) {
        assert.equal(writer.internString(s.str), s.ref);
      }
      assert.equal(
        writer.internResource({ attributes: [{ keyRef: 64, value: 'checkout' }] }),
        216,
      );
      assert.equal(
        writer.internScope({ resourceRef: 216, nameRef: 88, versionRef: 112 }),
        256,
      );
      assert.equal(
        writer.internMetricRef({
          scopeRef: 256,
          nameRef: 128,
          unitRef: 152,
          aggKind: AggKind.SUM,
          temporality: Temporality.CUMULATIVE,
          aggFlags: AggFlags.IS_MONOTONIC,
        }),
        288,
      );
      assert.equal(
        writer.internAttributeSet([
          { keyRef: 168, value: 'GET' },
          { keyRef: 192, value: 200 },
        ]),
        328,
      );

      const st = writer.getStats();
      assert.equal(st.dictOffset, 13312n);
      assert.equal(st.dictEnd, 360n);
      assert.equal(st.dictEntries, 11n);

      // Verify raw dictionary bytes on disk match Vector 3a..3e byte-for-byte
      const expectedDictBytes = Buffer.concat([
        ...VEC_3A_STRINGS.map((x) => x.hex),
        VEC_3B_RESOURCE,
        VEC_3C_SCOPE,
        VEC_3D_METRIC_REF,
        VEC_3E_ATTR_SET,
      ]);
      const rawAfterDict = readFileSync(file);
      assert.deepEqual(rawAfterDict.subarray(13312 + 64, 13312 + 360), expectedDictBytes);

      // Write Vectors 4a, 4b, 7 (Metrics), 5a..5c (Traces), 6 (Logs) into live rings
      assert.equal(
        writer.writeMeasurement({
          metricRef: 288,
          timeUnixNano: T1,
          isDouble: false,
          value: 42n,
          attrSetRef: 328,
        }),
        0,
      );
      assert.equal(
        writer.writeMeasurement({
          metricRef: 288,
          timeUnixNano: T1,
          isDouble: true,
          value: 14.25,
          attributes: [
            { keyRef: 168, value: 'GET' },
            { keyRef: 192, value: 200 },
          ],
        }),
        0,
      );
      assert.equal(
        writer.recordMetricBatched({
          metricRef: 288,
          timeUnixNano: T1,
          isDouble: false,
          value: 10n,
          attributes: [
            { keyRef: 168, value: 'GET' },
            { keyRef: 192, value: 200 },
          ],
        }),
        0,
      );
      assert.equal(
        writer.recordMetricBatched({
          metricRef: 288,
          timeUnixNano: T1 + 1000n,
          isDouble: true,
          value: 2.5,
          attributes: [
            { keyRef: 168, value: 'GET' },
            { keyRef: 192, value: 201 },
          ],
        }),
        0,
      );
      assert.equal(writer.flushMetrics(), 0);

      assert.equal(
        writer.writeSpanEvent({
          eventKind: SpanEventKind.START_SPAN,
          scopeRef: 256,
          traceId: TRACE_ID,
          spanId: SPAN_ID,
          timestampNs: T1,
          spanKind: 2,
          flags: 1,
          parentSpanId: PARENT_SPAN_ID,
          name: 'GET /',
          attributes: [{ keyRef: 168, value: 'GET' }],
        }),
        0,
      );
      assert.equal(
        writer.writeSpanEvent({
          eventKind: SpanEventKind.ADD_EVENT,
          scopeRef: 256,
          traceId: TRACE_ID,
          spanId: SPAN_ID,
          timestampNs: T2,
          name: 'db.ok',
          attributes: [{ keyRef: 192, value: 200 }],
        }),
        0,
      );
      assert.equal(
        writer.writeSpanEvent({
          eventKind: SpanEventKind.END_SPAN,
          scopeRef: 256,
          traceId: TRACE_ID,
          spanId: SPAN_ID,
          timestampNs: T3,
          statusCode: 1,
        }),
        0,
      );
      assert.equal(
        writer.writeLogEvent({
          severityNumber: 9,
          scopeRef: 256,
          timeUnixNano: T1,
          observedTimeUnixNano: T1 + 100n,
          spanContext: { traceId: TRACE_ID, spanId: SPAN_ID, flags: 1 },
          severityText: 'INFO',
          body: 'hello',
          attributes: [{ keyRef: 192, value: 200 }],
        }),
        0,
      );

      writer.shutdown();
      assert.equal(writer.getStats().producerState, ProducerState.CLOSED);

      // Drain ring frames and verify every single committed frame matches the hex vectors byte-for-byte!
      const snap = native.drainMmapFile(file, true);
      assert.equal(snap.metricsFrames.length, 3);
      assert.deepEqual(snap.metricsFrames[0].rawFrame, VEC_4A_MEAS_ATTR_SET);
      assert.deepEqual(snap.metricsFrames[1].rawFrame, VEC_4B_MEAS_DOUBLE_INLINE);
      assert.deepEqual(snap.metricsFrames[2].rawFrame, VEC_7_SOA_METRICS);

      assert.equal(snap.tracesFrames.length, 3);
      assert.deepEqual(snap.tracesFrames[0].rawFrame, VEC_5A_START_SPAN);
      assert.deepEqual(snap.tracesFrames[1].rawFrame, VEC_5B_ADD_EVENT);
      assert.deepEqual(snap.tracesFrames[2].rawFrame, VEC_5C_END_SPAN);

      assert.equal(snap.logsFrames.length, 1);
      assert.deepEqual(snap.logsFrames[0].rawFrame, VEC_6_LOG_EVENT);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
