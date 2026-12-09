# ADR-007: File Sizing, CPU Cache Utilization, and Collector-Outage Survival Model

- **Status**: Accepted
- **Date**: 2026-12-07
- **Evidence Source**: `perf/ipc-prototypes` Section 3.4 & L2 Cache Residency Cliff; `perf/wire-prototypes` Section 4.1
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Section 11)

---

## Context

In `perf/ipc-prototypes`, benchmarks revealed an apparent tension between **CPU cache locality** and **outage survival duration**:
- Shrinking an active fixed-slot ring from `544 KiB` (`512 × 1088 B`, spilling into L3) to `64 KiB` (`512 × 128 B`, fitting inside 256 KiB L2) boosted 1T throughput **2.1×** (`21.4 → 46.0 M/s`, `84 → 36 ns` p50).
- Conversely, surviving a full collector pod restart (`5–15 seconds` at `10k–100k events/s`) requires multi-megabyte ring capacity.

Meanwhile, v1's fixed `512 B` slots wasted `87.5%–90.4%` of memory on small measurements, limiting a `1 MiB` lane to just `2,048` events (~20–200 ms of survival!).

## Decision

Decouple **steady-state L2 cache working set** from **total outage-survival capacity** through byte-stream packing, signal-isolated lanes, and full-shard MPSC spill:

### 1. Why Byte-Stream Rings Resolve the L2-vs-Survival Tension

In a variable-size byte-stream ring, when the collector is healthy and draining via ~55 µs futex wakeups, the **active working set** (`tail - head`) is only **`4–32 KiB`** per active shard — staying **100% resident in L1d/L2 cache** regardless of whether the underlying ring capacity is `64 KiB` or `4 MiB`. The remaining ring pages are only touched during a collector outage, where OS page cache / L3 / RAM acts as the shock absorber.

### 2. Per-MiB Event Density & Outage Survival Multiplier vs v1

| Signal (Realistic Workload) | v1 Fixed 512 B Slots (Events / 1 MiB) | v2 Byte-Stream + `0x01` Binary | v2 Byte-Stream + `0x02` Columnar SoA | v2 Columnar + `attr_set_ref` | Survival Multiplier vs v1 |
| :--- | ---: | ---: | ---: | ---: | :---: |
| **Measurement (4 attrs)** | 2,048 | 10,485 *(100 B framed)* | **18,724** *(53.3 B/row)* | **~43,690–54,000** *(~18–22 B/row)* | **9.1× – 26×** |
| **Measurement (0 attrs)** | 2,048 | 26,214 *(40 B framed)* | **63,500–74,000** *(13.6–15.7 B/row)* | 63,500–74,000 | **12.8× – 36×** |
| **Span Lifecycle (3 ev/span)** | 682 spans *(2,048 ev)* | 3,640 spans *(10,922 ev)* | **5,120 spans** *(15,360 ev)* | — | **5.3× – 7.5×** |
| **Log Event (body + 4 attrs)** | 2,048 *(512 @ 2 KiB)* | 5,700 *(184 B framed)* | **10,780** *(92.7 B/row)* | — | **2.8× – 21.0×** |

### 3. Outage-Survival Formula & Skew Mitigation

$$T_{\text{survive}} = \frac{C_{\text{lane}} \times U_{\text{ring}}}{R_{\text{events/s}} \times S_{\text{effective\_wire\_bytes}}}$$

To prevent a single hot thread from dropping events while `S - 1` sibling SPSC shards sit idle, any write that finds its leased SPSC shard full **automatically spills into the lane's shared Aeron MPSC overflow shard** before ever dropping (Section 5.2 of the spec).

### 4. Standard Deployment Presets

All SDKs and the collector MUST expose these 4 named sizing presets (with `Standard 8 MiB` as the default):

| Preset | Total Ring Budget (+ Dict Cap) | Lane Configuration (`SPSC + MPSC`) | Healthy Working Set | Survival @ 10k ev/s | Survival @ 100k ev/s | v1 @ 100k ev/s |
| :--- | :--- | :--- | :--- | ---: | ---: | ---: |
| **Edge (`2 MiB`)** | `2 MiB` (+ `8 MiB` dict) | `S = 0` pure MPSC: Metrics `512 KiB`, Traces `1 MiB`, Logs `512 KiB` | < 64 KiB (L2) | **~2.5 s** | **~250 ms** | ~30 ms |
| **Standard (`8 MiB`, Default)** | `8 MiB` (+ `32 MiB` dict) | `S = 4`: Metrics `4×256 KiB + 1 MiB` (`2 MiB`), Traces `4×512 KiB + 2 MiB` (`4 MiB`), Logs `4×256 KiB + 1 MiB` (`2 MiB`) | ~128 KiB (L2) | **~10–14 s** | **~1.0–1.4 s** | ~130 ms |
| **High-Throughput (`32 MiB`)** | `32 MiB` (+ `64 MiB` dict) | `S = 8`: Metrics `8×512 KiB + 4 MiB` (`8 MiB`), Traces `8×1 MiB + 8 MiB` (`16 MiB`), Logs `8×512 KiB + 4 MiB` (`8 MiB`) | ~256 KiB (L2/L3) | **~42–56 s** | **~4.2–5.6 s** | ~520 ms |
| **Extreme (`128 MiB`)** | `128 MiB` (+ `128 MiB` dict) | `S = 16`: Metrics `16×1 MiB + 16 MiB` (`32 MiB`), Traces `16×2 MiB + 32 MiB` (`64 MiB`), Logs `16×1 MiB + 16 MiB` (`32 MiB`) | ~512 KiB (L3) | **~3+ min** | **~17–22 s** | ~2.1 s |

## Consequences

- **Positive**: The default `8 MiB` preset absorbs an entire `10–14 s` collector pod restart at `10k ev/s` with zero drops while keeping healthy CPU cache working sets inside L2 (`~128 KiB`).
- **Negative**: Kubernetes `emptyDir: { medium: Memory }` `sizeLimit` must account for `Total Ring Budget + max_dict_bytes` per active application container (plus rotation headroom, e.g., `2×` peak file budget).
