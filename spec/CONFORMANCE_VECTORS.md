# OTLP-MMAP v2 Binary Conformance Vectors

This document provides normative, byte-exact test vectors conforming to [`OTLP_MMAP_SPEC.md`](./OTLP_MMAP_SPEC.md) (`version = 2`, `magic = b"OTLPMMP2"`). All multi-byte values are **little-endian**.

Every SDK and collector implementation (Rust, Java, Go, Python, Node.js) **MUST** include unit tests verifying exact byte-for-byte encoding and decoding against every vector below.

---

## Shared Constants Used Across All Vectors

| Symbol | Value (Decimal) | Value (Hex) | Meaning |
| :--- | ---: | :--- | :--- |
| `START_TS` | `1,700,000,000,000,000,000` | `0x1797_9CFE_362A_0000` | Producer start time (UNIX ns) |
| `T1` | `1,700,000,001,000,000,000` | `0x1797_9CFE_71C4_CA00` | Event timestamp 1 (`START_TS + 1s`) |
| `T2` | `1,700,000,001,000,500,000` | `0x1797_9CFE_71CC_6B20` | Event timestamp 2 (`T1 + 500 µs`) |
| `T3` | `1,700,000,001,001,000,000` | `0x1797_9CFE_71D4_0C40` | Event timestamp 3 (`T1 + 1 ms`) |
| `TRACE_ID` | — | `01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10` | 16-byte W3C Trace ID |
| `SPAN_ID` | — | `A1 A2 A3 A4 A5 A6 A7 A8` | 8-byte W3C Span ID |
| `PARENT_SPAN_ID` | — | `B1 B2 B3 B4 B5 B6 B7 B8` | 8-byte Parent Span ID |

### Minimal Pure-MPSC File Layout (`S = 0`, `4 KiB` per Lane)

| Region | Start Offset | Size (Bytes) | End Offset |
| :--- | ---: | ---: | ---: |
| File Header | `0` (`0x0000`) | `256` | `256` (`0x0100`) |
| Lane Directory (`3 × 64 B`) | `256` (`0x0100`) | `192` | `448` (`0x01C0`) |
| Metrics MPSC (`192 B` hdr + `4096 B` buf) | `448` (`0x01C0`) | `4,288` | `4,736` (`0x1280`) |
| Traces MPSC (`192 B` hdr + `4096 B` buf) | `4,736` (`0x1280`) | `4,288` | `9,024` (`0x2340`) |
| Logs MPSC (`192 B` hdr + `4096 B` buf) | `9,024` (`0x2340`) | `4,288` | `13,312` (`0x3400`) |
| Dictionary v2 (`dict_offset`) | `13,312` (`0x3400`) | `64 + entries` | growable |

---

## Vector 1 — File Header (`256 B`, File Offset `0x0000`)

### Field Breakdown

| Offset | Size | Field | Value |
| ---: | ---: | :--- | :--- |
| `0x00` | 8 | `magic` | `b"OTLPMMP2"` (`4F 54 4C 50 4D 4D 50 32`) |
| `0x08` | 4 | `version` | `2` |
| `0x0C` | 4 | `feature_flags` | `0x0000_000B` (`HAS_FUTEX_WAKEUP \| HAS_COLUMNAR_SOA \| HAS_ATTR_SET_DICT`) |
| `0x10` | 8 | `start_time_unix_nano` | `1,700,000,000,000,000,000` (`0x1797_9CFE_362A_0000`) |
| `0x18` | 8 | `lane_dir_offset` | `256` (`0x0100`) |
| `0x20` | 8 | `dict_offset` | `13,312` (`0x3400`) |
| `0x28` | 8 | `max_dict_bytes` | `67,108,864` (`0x0400_0000`, 64 MiB) |
| `0x30` | 8 | `file_generation` | `0x0102_0304_0506_0708` |
| `0x38` | 4 | `producer_pid` | `4242` (`0x1092`) |
| `0x3C` | 4 | `reserved_0` | `0` |
| `0x40` | 8 | `producer_heartbeat_ns` | `1,700,000,000,000,000,000` |
| `0x48` | 4 | `producer_state` | `1` (`ACTIVE`) |
| `0x4C..0xFF` | 180 | remaining CL1/CL2/CL3 fields | all `0x00` |

### Exact Bytes (`256 B`)

```text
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
```

---

## Vector 2 — Lane Descriptor (`64 B`, Metrics Lane at File Offset `0x0100`)

### Field Breakdown

| Offset | Size | Field | Value |
| ---: | ---: | :--- | :--- |
| `0x00` | 4 | `signal_kind` | `1` (Metrics) |
| `0x04` | 4 | `num_spsc_shards` | `0` (pure Aeron MPSC mode) |
| `0x08` | 8 | `spsc_base_offset` | `0` |
| `0x10` | 8 | `spsc_shard_capacity` | `0` |
| `0x18` | 8 | `mpsc_offset` | `448` (`0x01C0`) |
| `0x20` | 8 | `mpsc_capacity` | `4,096` (`0x1000`) |
| `0x28` | 4 | `max_frame_size` | `512` (`0x0200`, `<= 4096 / 8`) |
| `0x2C` | 4 | `default_codec` | `2` (`0x02` Columnar SoA) |
| `0x30` | 8 | `claimed_spsc_mask` | `0` |
| `0x38` | 8 | `lane_dropped_frames` | `0` |

### Exact Bytes (`64 B`)

```text
0000: 01 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
0010: 00 00 00 00 00 00 00 00 C0 01 00 00 00 00 00 00
0020: 00 10 00 00 00 00 00 00 00 02 00 00 02 00 00 00
0030: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
```

---

## Vector 3 — Dictionary v2 Entries (Appended Starting at Dict Offset `64 = 0x0040`)

All entries below form one coherent dictionary (`dict.end = 360`, `dict.num_entries = 11`). Subsequent frame vectors reference these exact offsets.

### Reference Table

| Dict Ref (Dec) | Dict Ref (Hex) | Kind | `entry_len` | Aligned Size | Logical Content |
| ---: | :--- | :--- | ---: | ---: | :--- |
| `64` | `0x0040` | `1` (String) | `20` | `24` | `"service.name"` |
| `88` | `0x0058` | `1` (String) | `17` | `24` | `"otlp.demo"` |
| `112` | `0x0070` | `1` (String) | `13` | `16` | `"1.0.0"` |
| `128` | `0x0080` | `1` (String) | `22` | `24` | `"http.req.count"` |
| `152` | `0x0098` | `1` (String) | `13` | `16` | `"{req}"` |
| `168` | `0x00A8` | `1` (String) | `19` | `24` | `"http.method"` |
| `192` | `0x00C0` | `1` (String) | `19` | `24` | `"http.status"` |
| `216` | `0x00D8` | `2` (Resource) | `34` | `40` | `schema=0, dropped=0, attrs=[service.name="checkout"]` |
| `256` | `0x0100` | `3` (Scope) | `32` | `32` | `res=216, name="otlp.demo", ver="1.0.0", schema=0` |
| `288` | `0x0120` | `4` (MetricRef) | `40` | `40` | `scope=256, name="http.req.count", unit="{req}", Sum(CUMULATIVE, MONOTONIC)` |
| `328` | `0x0148` | `5` (AttributeSet) | `30` | `32` | `attrs=[http.method="GET", http.status=200]` |

### 3a. Kind `1` — `String` (`"service.name"`, `ref = 64`, `entry_len = 20`, aligned `24 B`)

- `0x00..0x04`: `entry_len = 20 (0x14)`
- `0x04`: `entry_kind = 1`, `0x05..0x08`: `flags = 0`, `reserved = 0`
- `0x08..0x14`: `"service.name"` (`12 B`), `0x14..0x18`: `4 B` zero pad

```text
0000: 14 00 00 00 01 00 00 00 73 65 72 76 69 63 65 2E
0010: 6E 61 6D 65 00 00 00 00
```

*(Remaining strings at `ref = 88, 112, 128, 152, 168, 192`:)*

```text
# ref=88  (0x0058) "otlp.demo"      (entry_len=17, aligned=24)
0000: 11 00 00 00 01 00 00 00 6F 74 6C 70 2E 64 65 6D
0010: 6F 00 00 00 00 00 00 00

# ref=112 (0x0070) "1.0.0"          (entry_len=13, aligned=16)
0000: 0D 00 00 00 01 00 00 00 31 2E 30 2E 30 00 00 00

# ref=128 (0x0080) "http.req.count" (entry_len=22, aligned=24)
0000: 16 00 00 00 01 00 00 00 68 74 74 70 2E 72 65 71
0010: 2E 63 6F 75 6E 74 00 00

# ref=152 (0x0098) "{req}"          (entry_len=13, aligned=16)
0000: 0D 00 00 00 01 00 00 00 7B 72 65 71 7D 00 00 00

# ref=168 (0x00A8) "http.method"    (entry_len=19, aligned=24)
0000: 13 00 00 00 01 00 00 00 68 74 74 70 2E 6D 65 74
0010: 68 6F 64 00 00 00 00 00

# ref=192 (0x00C0) "http.status"    (entry_len=19, aligned=24)
0000: 13 00 00 00 01 00 00 00 68 74 74 70 2E 73 74 61
0010: 74 75 73 00 00 00 00 00
```

### 3b. Kind `2` — `Resource` (`ref = 216 / 0x00D8`, `entry_len = 34`, aligned `40 B`)

- `0x00..0x08`: Envelope (`entry_len = 34 (0x22)`, `kind = 2`, `flags = 0`, `reserved = 0`)
- `0x08..0x14`: `schema_url_ref = 0`, `dropped_attributes_count = 0`, `attr_count = 1`, `entity_ref_count = 0`
- `0x14..0x22`: `TlvAttr`: `tag = 0x81` (`STRING | SHORT_LEN`), `key_ref = 64 (0x40)`, `len = 8`, `"checkout"`
- `0x22..0x28`: `6 B` zero pad

```text
0000: 22 00 00 00 02 00 00 00 00 00 00 00 00 00 00 00
0010: 01 00 00 00 81 40 00 00 00 08 63 68 65 63 6B 6F
0020: 75 74 00 00 00 00 00 00
```

### 3c. Kind `3` — `InstrumentationScope` (`ref = 256 / 0x0100`, `entry_len = 32`, aligned `32 B`)

- `0x00..0x08`: Envelope (`entry_len = 32 (0x20)`, `kind = 3`)
- `0x08..0x20`: `resource_ref = 216 (0xD8)`, `name_ref = 88 (0x58)`, `version_ref = 112 (0x70)`, `schema_url_ref = 0`, `dropped_attributes_count = 0`, `attr_count = 0`, `reserved = 0`

```text
0000: 20 00 00 00 03 00 00 00 D8 00 00 00 58 00 00 00
0010: 70 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
```

### 3d. Kind `4` — `MetricRef` (`ref = 288 / 0x0120`, `entry_len = 40`, aligned `40 B`)

- `0x00..0x08`: Envelope (`entry_len = 40 (0x28)`, `kind = 4`)
- `0x08..0x18`: `scope_ref = 256 (0x0100)`, `name_ref = 128 (0x80)`, `description_ref = 0`, `unit_ref = 152 (0x98)`
- `0x18..0x20`: `start_time_unix_nano = 0` (inherit File Header)
- `0x20..0x28`: `agg_kind = 2 (Sum)`, `temporality = 2 (CUMULATIVE)`, `agg_flags = 1 (IS_MONOTONIC)`, `reserved_0 = 0`, `allowed_attr_key_count = 0`, `metadata_attr_count = 0`

```text
0000: 28 00 00 00 04 00 00 00 00 01 00 00 80 00 00 00
0010: 00 00 00 00 98 00 00 00 00 00 00 00 00 00 00 00
0020: 02 02 01 00 00 00 00 00
```

### 3e. Kind `5` — `AttributeSet` (`ref = 328 / 0x0148`, `entry_len = 30`, aligned `32 B`)

- `0x00..0x08`: Envelope (`entry_len = 30 (0x1E)`, `kind = 5`)
- `0x08..0x0C`: `attr_count = 2`, `reserved = 0`
- `0x0C..0x15`: Attr 0: `tag = 0x81`, `key_ref = 168 (0xA8)`, `len = 3`, `"GET"`
- `0x15..0x1E`: Attr 1: `tag = 0x04`, `key_ref = 192 (0xC0)`, `val = 200 (0x000000C8)`
- `0x1E..0x20`: `2 B` zero pad

```text
0000: 1E 00 00 00 05 00 00 00 02 00 00 00 81 A8 00 00
0010: 00 03 47 45 54 04 C0 00 00 00 C8 00 00 00 00 00
```

---

## Vector 4 — Codec `0x01` `Measurement` (`signal_kind = 1`)

### 4a. Steady-State Measurement Using `attr_set_ref` (`frame_len = 36`, aligned `40 B`)

- `0x00..0x08`: Frame Envelope (`frame_len = 36 (0x24)`, `codec_id = 0x01`, `signal_kind = 1`, `frame_flags = 0`)
- `0x08..0x20`: Base Header (`meas_flags = 0x04 (HAS_ATTR_SET_REF)`, `attr_count = 0`, `reserved = 0`, `metric_ref = 288 (0x0120)`, `time_unix_nano = T1`, `value = 42i64 (0x2A)`)
- `0x20..0x24`: `attr_set_ref = 328 (0x0148)`
- `0x24..0x28`: `4 B` zero pad

```text
0000: 24 00 00 00 01 01 00 00 04 00 00 00 20 01 00 00
0010: 00 CA C4 71 FE 9C 97 17 2A 00 00 00 00 00 00 00
0020: 48 01 00 00 00 00 00 00
```

### 4b. Measurement with Double Value (`14.25`) + 2 Inline TLV Attributes (`frame_len = 50`, aligned `56 B`)

- `0x00..0x08`: Frame Envelope (`frame_len = 50 (0x32)`, `codec_id = 0x01`, `signal_kind = 1`, `frame_flags = 0`)
- `0x08..0x20`: Base Header (`meas_flags = 0x01 (VAL_IS_DOUBLE)`, `attr_count = 2`, `reserved = 0`, `metric_ref = 288`, `time_unix_nano = T1`, `value = 14.25f64 (0x402C800000000000)`)
- `0x20..0x29`: Attr 0 (`http.method = "GET"`)
- `0x29..0x32`: Attr 1 (`http.status = 200`)
- `0x32..0x38`: `6 B` zero pad

```text
0000: 32 00 00 00 01 01 00 00 01 02 00 00 20 01 00 00
0010: 00 CA C4 71 FE 9C 97 17 00 00 00 00 00 80 2C 40
0020: 81 A8 00 00 00 03 47 45 54 04 C0 00 00 00 C8 00
0030: 00 00 00 00 00 00 00 00
```

---

## Vector 5 — Codec `0x01` `SpanEvent` Lifecycle (`signal_kind = 2`)

### 5a. `StartSpan` (`event_kind = 1`, `frame_len = 80`, aligned `80 B`)

- `0x00..0x08`: Frame Envelope (`frame_len = 80 (0x50)`, `codec_id = 0x01`, `signal_kind = 2`, `frame_flags = 0`)
- `0x08..0x30`: Common 40 B Header (`event_kind = 1`, `presence_mask = 0x01 (HAS_PARENT_SPAN_ID)`, `item_count = 1`, `scope_ref = 256 (0x0100)`, `trace_id`, `span_id`, `timestamp_ns = T1`)
- `0x30..0x38`: `span_kind = 2 (SERVER)`, `reserved = [0,0,0]`, `flags = 1`
- `0x38..0x40`: `parent_span_id` (`B1..B8`)
- `0x40..0x47`: `name = LpStr("GET /")` (`05 00` + `"GET /"`)
- `0x47..0x50`: Attr 0 (`http.method = "GET"`)

```text
0000: 50 00 00 00 01 02 00 00 01 01 01 00 00 01 00 00
0010: 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
0020: A1 A2 A3 A4 A5 A6 A7 A8 00 CA C4 71 FE 9C 97 17
0030: 02 00 00 00 01 00 00 00 B1 B2 B3 B4 B5 B6 B7 B8
0040: 05 00 47 45 54 20 2F 81 A8 00 00 00 03 47 45 54
```

### 5b. `AddEvent` (`event_kind = 7`, `frame_len = 64`, aligned `64 B`)

- `0x00..0x08`: Frame Envelope (`frame_len = 64 (0x40)`, `codec_id = 0x01`, `signal_kind = 2`, `frame_flags = 0`)
- `0x08..0x30`: Common 40 B Header (`event_kind = 7`, `presence_mask = 0x00`, `item_count = 1`, `scope_ref = 256`, `trace_id`, `span_id`, `timestamp_ns = T2`)
- `0x30..0x37`: `name = LpStr("db.ok")` (`05 00` + `"db.ok"`)
- `0x37..0x40`: Attr 0 (`http.status = 200`)

```text
0000: 40 00 00 00 01 02 00 00 07 00 01 00 00 01 00 00
0010: 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
0020: A1 A2 A3 A4 A5 A6 A7 A8 20 6B CC 71 FE 9C 97 17
0030: 05 00 64 62 2E 6F 6B 04 C0 00 00 00 C8 00 00 00
```

### 5c. `EndSpan` (`event_kind = 2`, `frame_len = 52`, aligned `56 B`)

- `0x00..0x08`: Frame Envelope (`frame_len = 52 (0x34)`, `codec_id = 0x01`, `signal_kind = 2`, `frame_flags = 0`)
- `0x08..0x30`: Common 40 B Header (`event_kind = 2`, `presence_mask = 0x00`, `item_count = 0`, `scope_ref = 256`, `trace_id`, `span_id`, `timestamp_ns = T3`)
- `0x30..0x34`: `status_code = 1 (OK)`, `reserved = [0,0,0]`
- `0x34..0x38`: `4 B` zero pad

```text
0000: 34 00 00 00 01 02 00 00 02 00 00 00 00 01 00 00
0010: 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
0020: A1 A2 A3 A4 A5 A6 A7 A8 40 0C D4 71 FE 9C 97 17
0030: 01 00 00 00 00 00 00 00
```

---

## Vector 6 — Codec `0x01` `LogEvent` (`signal_kind = 3`, `frame_len = 82`, aligned `88 B`)

- `0x00..0x08`: Frame Envelope (`frame_len = 82 (0x52)`, `codec_id = 0x01`, `signal_kind = 3`, `frame_flags = 0`)
- `0x08..0x18`: Base 16 B Header (`presence_mask = 0x1D` [`HAS_OBSERVED_TS | HAS_SEVERITY_TEXT | HAS_SPAN_CTX | HAS_BODY`], `severity_number = 9 (INFO)`, `attr_count = 1`, `scope_ref = 256`, `time_unix_nano = T1`)
- `0x18..0x20`: `observed_time_unix_nano = T1 + 100`
- `0x20..0x3C`: `span_context` (`28 B`: `trace_id`, `span_id`, `flags = 1`)
- `0x3C..0x42`: `severity_text = LpStr("INFO")` (`04 00` + `"INFO"`)
- `0x42..0x49`: `body = AnyValue(STRING | SHORT_LEN, "hello")` (`81 05` + `"hello"`)
- `0x49..0x52`: Attr 0 (`http.status = 200`)
- `0x52..0x58`: `6 B` zero pad

```text
0000: 52 00 00 00 01 03 00 00 1D 09 01 00 00 01 00 00
0010: 00 CA C4 71 FE 9C 97 17 64 CA C4 71 FE 9C 97 17
0020: 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
0030: A1 A2 A3 A4 A5 A6 A7 A8 01 00 00 00 04 00 49 4E
0040: 46 4F 81 05 68 65 6C 6C 6F 04 C0 00 00 00 C8 00
0050: 00 00 00 00 00 00 00 00
```

---

## Vector 7 — Codec `0x02` Columnar SoA Metrics Batch (`N = 2`, `frame_len = 113`, aligned `120 B`)

### Logical Contents

- **Batch Header**: `row_count = 2`, `batch_flags = 0x0003` (`DELTA_TS_U32 | UNIFORM_REF`), `uniform_ref = 288 (0x0120)`, `base_timestamp_ns = T1`, `total_attrs = 4`, `wide_val_count = 0`, `string_arena_bytes = 3`, `bytes_arena_bytes = 0`, `aux_section_offset = 0`.
- **Row 0**: `dt = 0`, `val = 10i64`, `row_flags = 0x00`, attrs `[http.method="GET", http.status=200]`.
- **Row 1**: `dt = 1000`, `val = 2.5f64`, `row_flags = 0x01 (VAL_IS_DOUBLE)`, attrs `[http.method="GET", http.status=201]`.
- **Intra-Batch String Deduplication**: `"GET"` appears once in `string_arena` (`offset = 0, len = 3` → packed `u32 = 0x0003_0000`).

### Exact Section Offset Map

| Frame Offset | Payload Offset | Size | Alignment | Section |
| ---: | ---: | ---: | ---: | :--- |
| `0x00` | — | 8 | 8 | Frame Envelope (`frame_len = 113 (0x71)`, `codec_id = 0x02`, `signal_kind = 1`, `frame_flags = 0`) |
| `0x08` | `0` | 32 | 8 | Columnar Batch Header |
| `0x28` | `32` | 16 | 8 | `values[2]: u64[]` (`10i64`, `2.5f64 = 0x4004_0000_0000_0000`) |
| `0x38` | `48` | 8 | 4 | `timestamps[2]: u32[]` (`0`, `1000 = 0x03E8`) |
| `0x40` | `56` | 2 | 1 | `row_flags[2]: u8[]` (`0x00`, `0x01`) |
| `0x42` | `58` | 2 | — | Zero pad (`align_up(58, 4) = 60`) |
| `0x44` | `60` | 16 | 4 | `attr_key_refs[4]: u32[]` (`168, 192, 168, 192`) |
| `0x54` | `76` | 16 | 4 | `attr_val_u32[4]: u32[]` (`0x00030000, 200, 0x00030000, 201`) |
| `0x64` | `92` | 6 | 2 | `attr_offsets[3]: u16[]` (`0, 2, 4`) |
| `0x6A` | `98` | 4 | 1 | `attr_val_tags[4]: u8[]` (`1 [Str], 4 [I32], 1 [Str], 4 [I32]`) |
| `0x6E` | `102` | 3 | 1 | `string_arena[3]` (`"GET"` = `47 45 54`) |
| `0x71` | — | 7 | — | Frame trailing zero pad (`align_up(113, 8) = 120`) |

### Exact Bytes (`120 B`)

```text
0000: 71 00 00 00 02 01 00 00 02 00 03 00 20 01 00 00
0010: 00 CA C4 71 FE 9C 97 17 04 00 00 00 03 00 00 00
0020: 00 00 00 00 00 00 00 00 0A 00 00 00 00 00 00 00
0030: 00 00 00 00 00 00 04 40 00 00 00 00 E8 03 00 00
0040: 00 01 00 00 A8 00 00 00 C0 00 00 00 A8 00 00 00
0050: C0 00 00 00 00 00 03 00 C8 00 00 00 00 00 03 00
0060: C9 00 00 00 00 00 02 00 04 00 01 04 01 04 47 45
0070: 54 00 00 00 00 00 00 00
```
