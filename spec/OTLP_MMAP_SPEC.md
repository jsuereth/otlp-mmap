# OTLP-MMAP v2 Protocol Specification

- **Status**: Normative Specification (`FILE_PROTOCOL_V2`)
- **Version**: `2` (`magic = b"OTLPMMP2"`)
- **Byte Order**: Little-Endian (all multi-byte integers and IEEE-754 floats)
- **Target Languages**: Rust, Java (JDK 22+ FFM), Go, Python (PyO3), Node.js (C++20 N-API), C++

---

## 1. Conventions and Terminology

The key words **MUST**, **MUST NOT**, **REQUIRED**, **SHALL**, **SHALL NOT**, **SHOULD**, **SHOULD NOT**, **RECOMMENDED**, **MAY**, and **OPTIONAL** in this document are to be interpreted as described in [RFC 2119](https://datatracker.ietf.org/doc/html/rfc2119).

### 1.1 Notation & Primitives

- All multi-byte integers (`u16`, `u32`, `u64`, `i32`, `i64`) and floating-point values (`f64`, IEEE-754 binary64) **MUST** be encoded in **little-endian** byte order.
- `AtomicU32`, `AtomicI32`, `AtomicU64` denote naturally aligned lock-free shared-memory atomic words operating on the underlying memory-mapped pages across threads and OS processes.
- `align_up(x, a)` denotes `((x + a - 1) / a) * a` for power-of-two alignment `a`.
- Every cross-thread or cross-process mutable atomic field **MUST** be isolated onto its own **64-byte cache line** as specified in the struct tables below to prevent false sharing.
- All reserved fields and padding bytes **MUST** be written as `0`. Unless explicitly stated otherwise, readers **MUST** validate that unknown non-zero version/flag bits are rejected cleanly with a structured protocol error and **MUST NOT** panic or read out of bounds on malformed or truncated shared memory.
- All strings **MUST** be valid UTF-8. Readers **MUST** validate UTF-8 before exposing strings to safe language layers.

---

## 2. Failure-Domain & Crash-Loss Model

OTLP-MMAP v2 separates telemetry production from collection across two independent OS failure domains connected by an OS-backed memory-mapped file (typically on `tmpfs` / Kubernetes `emptyDir: { medium: Memory }` for process-crash durability, or disk-backed storage for node-reboot durability).

```text
+----------------------------------+     +----------------------------------+
| Application Process (Producer)   |     | Collector Process (Consumer)     |
|  - Threads 1..S -> SPSC Shards   |     |  - Shared Futex / UDS Doorbell   |
|  - Overflow -> Aeron MPSC Shard  |     |  - Zero-Copy Frame/SoA Reader    |
|  - Optional Bounded SoA Batcher  |     |  - Cached Dict + Aggregator      |
+----------------+-----------------+     +----------------^-----------------+
                 |                                        |
                 v     OS-Backed Shared MMap File         |
+---------------------------------------------------------+-----------------+
| Header (256B) | Lane Dir (192B) | Metrics | Traces | Logs | Dictionary v2 |
+---------------------------------------------------------------------------+
```

### 2.1 Normative Failure-Domain Guarantees

| Failure Mode | Survives in MMap | Worst-Case Data Loss | Mandatory Protocol Mechanism |
| :--- | :--- | :--- | :--- |
| **1. Producer Process Crash (`SIGKILL`/`SIGSEGV`/OOM)** | 100% of frames committed prior to signal delivery. | **Codec `0x01`** (default for Traces & Logs): **0 committed events**.<br>**Codec `0x02`** (process-local staging): at most `N - 1` rows per active writer (`N <= 256`, flush interval `<= 2 ms`).<br>**Codec `0x02` + MMap-Staged SPSC**: **0 committed rows** (salvaged from shard staging slab). | Crash-immediate commits on `0x01`; strict row/time bounds or mmap-backed staging slab on `0x02`. |
| **2. Single Producer Thread Dies Mid-Write** | All other shards and all previously and subsequently committed frames. | At most **1 in-flight event** from the dead thread. **0 torn reads; 0 permanent Head-of-Line (HoL) stalls.** | SPSC shards publish `tail` strictly *after* writing the complete frame. MPSC shards use 2-phase negative-length reservation (`frame_len = -aligned_len`), allowing tombstone skip after `tombstone_timeout_ms` or dead PID detection. |
| **3. Collector Crash, Restart, or Downstream Outage** | Entire mmap ring acts as an isolated shock absorber while the producer applies its configured overflow policy (non-blocking tail-drop by default; optional bounded/lossless backpressure or watermark shedding, Section 10.3). | **0 events** while `outage_duration <= T_survive`. Once a lane is full (or watermark shedding triggers), dropped/shed frames increment `dropped_frames`, `dropped_bytes`, `lane_dropped_frames` (and `shed_frames` when enabled). Blocking modes fail open once `collector_heartbeat_ns` goes stale. | 3 signal-isolated lanes (Metrics, Traces, Logs) so metric bursts cannot evict crash-critical traces/logs; byte-stream packing + SoA + `AttributeSet` interning; optional `HAS_BACKPRESSURE_WAKEUP` and per-file collector backpressure (Section 10.3–10.4). |
| **4. Collector Crash Holding Unexported State** | Unconsumed frames and optionally un-acknowledged frames `[acked_head..tail)`. | At most 1 export flush window, or **0 events (at-least-once)** when checkpointed `acked_head` is used. | Optional deferred `head` / `acked_head` advancement after OTLP/OTAP export ACK. |

### 2.2 Strict Security & Memory-Safety Boundaries

Implementations **MUST** enforce all of the following hard limits on both write and read paths:

1. **Maximum Frame Size**: Every lane **MUST** enforce:
   $$64 \le \texttt{max\_frame\_size} \le \min\left(65536,\ \left\lfloor \frac{\min(\texttt{active\_shard\_capacities})}{8} \right\rfloor\right)$$
   where `max_frame_size` is a multiple of 8 bytes. Recommended defaults: `4096 B` (`4 KiB`) for single-record lanes and `8192 B` (`8 KiB`) for columnar micro-batch lanes.
2. **Zero Unbounded Dictionary Spilling**: Oversized telemetry frames **MUST NOT** be spilled into the append-only dictionary. Producers encountering an event exceeding `max_frame_size` **MUST** either split multi-item updates (e.g., `UpdateAttributes`, `AddLink`), truncate attribute values per SDK limits, or drop the frame and atomically increment `lane_dropped_frames`, `dropped_frames`, and `dropped_bytes`.
3. **Columnar Batch Caps**: Every Codec `0x02` frame **MUST** enforce `1 <= row_count <= 256`, `total_attrs <= 4096`, and `8 + payload_len <= max_frame_size <= 8192`.
4. **TLV Nesting Depth Cap**: Recursive `AnyValue` decoding (`ARRAY` / `KVLIST`) **MUST** enforce a maximum recursion depth of **`64`**.
5. **Bounded File, Ring & Dictionary Growth**: Readers **MUST** enforce collector-side hard ceilings before mapping rings or dictionary regions: `file_len <= 256 MiB`, total ring data bytes across all 3 lanes `<= 128 MiB`, `max_dict_bytes <= 128 MiB` (default `64 MiB` when `0`), and single dictionary entry size `<= 64 KiB`. When an append would exceed `max_dict_bytes`, the producer **SHOULD** initiate file rotation (transitioning `producer_state` to `DRAINING (2)` on the old file and opening a new file with a fresh `file_generation`).
6. **Histogram & Summary Bounds**: `MetricRef` (`entry_kind = 4`) **MUST** enforce `boundary_count <= 1024` for `ExplicitHistogram` and `quantile_count <= 64` for `Summary`.
7. **Snapshot-Copy Decoding & File Hygiene**: Collectors treating shared memory as an untrusted boundary **MUST** copy frame payloads and dictionary entries from `MAP_SHARED` pages into consumer-private memory via relaxed atomic loads before validation/decoding (preventing TOCTOU mutation and aliasing UB), open files with `O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC`, and verify `S_ISREG` on the opened file descriptor.
8. **POSIX `SIGBUS` Boundary (`ftruncate` Truncation)**: On POSIX `tmpfs` / regular-file mappings, if a compromised process with write permission shrinks an actively mapped `.otlp` file via `ftruncate()`, the kernel delivers `SIGBUS` to any mapped reader on the next page fault. To eliminate **accidental** truncation, producers **MUST** create new `.otlp` files atomically via a unique temporary file (`O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC`, mode `0600` or `0660`) initialized to `ACTIVE` and published via `rename()`, **NEVER** calling `O_TRUNC` on an existing path. Shared multi-pod collectors **SHOULD** install an async-signal-safe `SA_SIGINFO` `SIGBUS` → `mmap(MAP_PRIVATE | MAP_ANONYMOUS | MAP_FIXED)` quarantine guard so a malicious truncation quarantines only the offending `(path, generation)` without crashing the daemon. For **adversarial multi-tenancy** requiring kernel-level enforcement, deployments **SHOULD** isolate each untrusted workload with a dedicated sidecar collector (or use Linux `memfd_create` + `F_SEAL_SHRINK | F_SEAL_SEAL` passed over `SCM_RIGHTS`).

---

## 3. Physical File Layout

An OTLP-MMAP v2 file consists of five contiguous regions:

```text
Offset (bytes)      Region
------------------  ----------------------------------------------------------
0 .. 256            File Header (256 B, 4 x 64 B cache lines)
256 .. 448          Lane Directory (192 B, 3 x 64 B LaneDescriptor)
448 .. L_t_start    Metrics Lane: [SPSC Shard 0..S_m-1] [MPSC Overflow Shard]
L_t_start .. L_l    Traces  Lane: [SPSC Shard 0..S_t-1] [MPSC Overflow Shard]
L_l .. dict_offset  Logs    Lane: [SPSC Shard 0..S_l-1] [MPSC Overflow Shard]
dict_offset .. EOF  Dictionary v2 (64 B Header + Growable Immutable Entries)
```

- All shard base offsets (`spsc_base_offset`, `mpsc_offset`) and `dict_offset` **MUST** be 64-byte aligned (`offset % 64 == 0`).
- Readers **MUST** navigate regions exclusively via `lane_dir_offset`, `spsc_base_offset`, `mpsc_offset`, and `dict_offset` after validating that every region lies within the mapped file length and that no two regions overlap.
- Producers **SHOULD** place the Metrics Lane immediately at offset `448` (`0x1C0`, 64-byte aligned), followed tightly by Traces Lane, Logs Lane, and Dictionary v2 (all 64-byte aligned).

### 3.1 Initialization & Lifecycle Protocol (Eliminating v1 Init Race)

To prevent readers from observing half-initialized headers or shards:

1. The producer creates a unique temporary backing file in the target directory using `O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC` with non-world-accessible permissions (`0600` or `0660`), extends it with `ftruncate` (zero-filled by OS) to `dict_offset + initial_dict_capacity`, and maps it into memory.
2. With `producer_state` initially `0 (INIT)`, the producer writes all immutable File Header CL0 fields (`magic`, `version`, `feature_flags`, `start_time_unix_nano`, `lane_dir_offset`, `dict_offset`, `max_dict_bytes`, `file_generation`, `producer_pid`), all 3 `LaneDescriptor` entries, all shard headers (MPSC CL0 config fields), and the Dictionary v2 header (`end = 64`, `num_entries = 0`, `capacity = initial_dict_capacity`, `write_lock = 0`).
3. The producer writes `producer_heartbeat_ns`, publishes `producer_state.store(1, Release)` (`ACTIVE`), and atomically publishes the file into its final path via `rename()` (eliminating in-place `O_TRUNC` races and collector `SIGBUS`).
4. A collector opening the file **MUST** open with `O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC`, verify `S_ISREG` via `fstat`, validate `448 <= file_len <= MAX_FILE_SIZE`, map only `[0..448)` first, and load `producer_state.load(Acquire)` **BEFORE** copying File Header CL0 and Lane Directory bytes (guaranteeing Acquire-Release visibility on weakly-ordered architectures such as ARM64). If `producer_state == 0 (INIT)`, the collector **MUST** wait/retry (with bounded backoff) until `producer_state >= 1`. Only after validating all lane descriptors, non-overlap, and hard ceilings may the collector map `[0..dict_offset)`.
5. On graceful shutdown or file rotation, the producer sets `producer_state.store(2, Release)` (`DRAINING`), flushes any staged micro-batches, wakes the collector, and sets `producer_state.store(3, Release)` (`CLOSED`) once no further writes will occur.

---

## 4. File Header (`256 B`, Offset `0`)

Total size: **`256` bytes** (`4` cache lines).

| Cache Line | Offset | Size | Type | Field | Normative Semantics |
| :--- | ---: | ---: | :--- | :--- | :--- |
| **CL0** *(Immutable)* | `0` | 8 | `[u8; 8]` | `magic` | Exact ASCII bytes `b"OTLPMMP2"` (`4F 54 4C 50 4D 4D 50 32`; LE `u64 = 0x3250_4D4D_504C_544F`). |
| | `8` | 4 | `u32` | `version` | Protocol major version: **MUST** be `2`. |
| | `12` | 4 | `u32` | `feature_flags` | Bitfield of enabled features (see Section 4.1). Unknown bits **MUST** be `0`. |
| | `16` | 8 | `u64` | `start_time_unix_nano` | Producer start time in UNIX epoch nanoseconds. Default `start_time` for cumulative metrics whose `MetricRef.start_time_unix_nano == 0`. |
| | `24` | 8 | `u64` | `lane_dir_offset` | Byte offset of Lane Directory. **MUST** be `256` (`0x100`) in v2. |
| | `32` | 8 | `u64` | `dict_offset` | Byte offset of Dictionary v2 header. **MUST** be 64-byte aligned and after all lanes. |
| | `40` | 8 | `u64` | `max_dict_bytes` | Hard dictionary size budget in bytes (`0` = default `64 MiB` = `67,108,864`). |
| | `48` | 8 | `u64` | `file_generation` | Non-zero random 64-bit generation identifier; detects file replacement even if OS inode is reused. |
| | `56` | 4 | `u32` | `producer_pid` | OS PID of producer process (`0` if unavailable). |
| | `60` | 4 | `u32` | `priority_meta` *(v2.0: `reserved_0`)* | **MUST** be `0` when `HAS_FILE_PRIORITY` (bit `6`) is unset. When `HAS_FILE_PRIORITY` is set: byte `60` = `file_priority` (`0 = Normal`, `1 = Critical`, `2 = High`, `3 = BestEffort`; `>= 4` invalid); byte `61` = `file_policy_flags` (bit `0` `0x01` = `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK`; bits `1..7` MUST be `0`); bytes `62..64` MUST be `0`. |
| **CL1** *(Liveness & Stats)* | `64` | 8 | `AtomicU64` | `producer_heartbeat_ns` | UNIX epoch ns updated periodically (RECOMMENDED every 1 s) by producer (`Relaxed`). |
| | `72` | 4 | `AtomicU32` | `producer_state` | Lifecycle state: `0 = INIT`, `1 = ACTIVE`, `2 = DRAINING`, `3 = CLOSED` (`Acquire`/`Release`). |
| | `76` | 4 | `AtomicU32` | `collector_pid` | OS PID of active collector (`0` if detached; `Relaxed`). |
| | `80` | 8 | `AtomicU64` | `collector_heartbeat_ns` | UNIX epoch ns updated periodically by collector (`Relaxed`). |
| | `88` | 8 | `AtomicU64` | `dropped_frames` | Cumulative frames dropped (including watermark-shed frames) across all lanes due to full ring, shedding, or oversize (`Relaxed`). |
| | `96` | 8 | `AtomicU64` | `dropped_bytes` | Cumulative payload bytes dropped across all lanes (`Relaxed`). |
| | `104` | 8 | `AtomicU64` | `backpressure_waits` | Cumulative producer writes that entered backpressure wait (`Relaxed`; `0` when `HAS_BACKPRESSURE_WAKEUP` is unset). |
| | `112` | 8 | `AtomicU64` | `shed_frames` | Cumulative frames proactively shed by adaptive watermark policy (`Relaxed`; subset of `dropped_frames`; `0` when unused). |
| | `120` | 8 | `[u8; 8]` | `_pad_cl1` | **MUST** be `0`. |
| **CL2** *(Global Wakeup)* | `128` | 4 | `AtomicU32` | `wait_state` | `0 = RUNNING`, `1 = SLEEPING`. Linux shared `futex` word for Producer→Consumer wakeup (Section 10.1). |
| | `132` | 4 | `AtomicU32` | `wake_epoch` | Monotonic Producer→Consumer wakeup counter (`fetch_add(1, Release)` on doorbell notify). |
| | `136` | 4 | `AtomicU32` | `producer_waiters` | Active count of producer threads waiting for ring space (`SeqCst` Dekker paired with `space_epoch`; `0` when `HAS_BACKPRESSURE_WAKEUP` is unset, Section 10.3). |
| | `140` | 4 | `AtomicU32` | `space_epoch` | Monotonic Consumer→Producer space-available `futex` word (`fetch_add(1, Release)` + `FUTEX_WAKE` when `head` advances and `producer_waiters > 0`; `0` when unset, Section 10.3). |
| | `144` | 48 | `[u8; 48]` | `_pad_cl2` | **MUST** be `0`. |
| **CL3** *(Reserved)* | `192` | 64 | `[u8; 64]` | `_reserved_cl3` | **MUST** be `0`. |

### 4.1 `feature_flags` Bit Definitions

| Bit | Mask | Name | Meaning |
| ---: | :--- | :--- | :--- |
| `0` | `0x0000_0001` | `HAS_FUTEX_WAKEUP` | Producer and collector use `wait_state` with Linux shared `futex` (Section 10.1). |
| `1` | `0x0000_0002` | `HAS_COLUMNAR_SOA` | Producer MAY emit Codec `0x02` Columnar SoA frames. |
| `2` | `0x0000_0004` | `HAS_MMAP_STAGED_SOA` | Each SPSC shard includes a `4096 B` staging slab immediately after its data buffer (Section 6.1). |
| `3` | `0x0000_0008` | `HAS_ATTR_SET_DICT` | Producer MAY write Dictionary v2 `AttributeSet` (`kind = 5`) entries and reference them in Measurements. |
| `4` | `0x0000_0010` | `HAS_UDS_DOORBELL` | Companion `AF_UNIX` `SOCK_DGRAM` doorbell (`<mmap_path>.sock`) is enabled (Section 10.2). |
| `5` | `0x0000_0020` | `HAS_BACKPRESSURE_WAKEUP` | Producer and collector use `producer_waiters` and `space_epoch` (CL2 offsets `136..144`) for Consumer→Producer `futex` backpressure wakeup (Section 10.3). |
| `6` | `0x0000_0040` | `HAS_FILE_PRIORITY` | Header bytes `60..64` carry `file_priority` (`0 = Normal`, `1 = Critical`, `2 = High`, `3 = BestEffort`) and `file_policy_flags` for multi-file priority channels (Section 10.4). |
| `7..31` | `0xFFFF_FF80` | Reserved | **MUST** be `0`. |

---

## 5. Lane Directory (`3 × 64 B = 192 B`, Offset `256`)

The Lane Directory contains exactly **3** contiguous 64-byte `LaneDescriptor` entries:

- **Entry 0** (File offset `256`): **Metrics Lane** (`signal_kind = 1`)
- **Entry 1** (File offset `320`): **Traces Lane** (`signal_kind = 2`)
- **Entry 2** (File offset `384`): **Logs Lane** (`signal_kind = 3`)

### 5.1 `LaneDescriptor` Layout (`64 B`)

| Offset | Size | Type | Field | Normative Semantics |
| ---: | ---: | :--- | :--- | :--- |
| `0` | 4 | `u32` | `signal_kind` | `1 = Metrics`, `2 = Traces`, `3 = Logs`. **MUST** match directory slot index + 1. |
| `4` | 4 | `u32` | `num_spsc_shards` | Number of dedicated SPSC byte-stream shards: `0..=63`. `0` selects **pure Aeron MPSC mode**. |
| `8` | 8 | `u64` | `spsc_base_offset` | File byte offset of SPSC Shard 0 (64-byte aligned). **MUST** be `0` when `num_spsc_shards == 0`. |
| `16` | 8 | `u64` | `spsc_shard_capacity` | Power-of-two data buffer capacity in bytes per SPSC shard (`>= 4096`). **MUST** be `0` when `num_spsc_shards == 0`. |
| `24` | 8 | `u64` | `mpsc_offset` | File byte offset of the lane's Aeron MPSC overflow shard (64-byte aligned). |
| `32` | 8 | `u64` | `mpsc_capacity` | Power-of-two data buffer capacity in bytes of the MPSC overflow shard (`>= 4096`). |
| `40` | 4 | `u32` | `max_frame_size` | Maximum allowed framed byte length (`8 + payload_len`). Multiple of 8, `>= 64`, `<= min_cap / 8`. |
| `44` | 4 | `u32` | `default_codec` | Advisory default codec for this lane (`1 = 0x01` Single Binary, `2 = 0x02` Columnar SoA). |
| `48` | 8 | `AtomicU64` | `claimed_spsc_mask` | Bitmask of currently claimed SPSC shards (bit `i` corresponds to shard `i` for `0 <= i < num_spsc_shards`). |
| `56` | 8 | `AtomicU64` | `lane_dropped_frames` | Per-lane dropped frame count (`Relaxed` increment on drop). |

### 5.2 SPSC Shard Leasing & Overflow Spill Semantics

- A producer thread **MAY** lease an exclusive SPSC shard `i` (`0 <= i < num_spsc_shards`) by atomically finding a cleared bit in `claimed_spsc_mask` and setting bit `i` via `compare_exchange_weak(..., AcqRel, Relaxed)`, then recording its OS thread ID in `shard[i].owner_tid`.
- On graceful thread exit, the producer **SHOULD** clear `owner_tid = 0` and clear bit `i` via `fetch_and(!(1u64 << i), Release)`.
- If all `num_spsc_shards` bits are already claimed (e.g., threads `> S`, JVM Virtual Threads, or Go goroutines), OR if `num_spsc_shards == 0` (**minimal pure-Aeron-MPSC mode**), the producer writes directly to the lane's **Aeron MPSC Overflow Shard**.
- **Full-Shard Overflow Spill**: If a thread's leased SPSC shard does not have sufficient free capacity for a frame, the producer **SHOULD** attempt to write the frame to the lane's shared **Aeron MPSC Overflow Shard** before dropping. This preserves zero-CAS speed during normal operation while pooling lane capacity under skewed thread bursts or collector outages.

---

## 6. Hybrid Ring Buffer Architecture & Lock-Free Algorithms

### 6.1 SPSC Byte-Stream Shard (`128 B` Header + Data Buffer [+ Optional `4 KiB` Staging Slab])

Each SPSC shard `i` (`0 <= i < num_spsc_shards`) starts at:

$$\texttt{shard\_offset}(i) = \texttt{spsc\_base\_offset} + i \times \texttt{shard\_stride}$$

where:

$$\texttt{shard\_stride} = 128 + \texttt{spsc\_shard\_capacity} + \begin{cases} 4096 & \text{if } (\texttt{feature\_flags} \ \& \ \texttt{HAS\_MMAP\_STAGED\_SOA}) \ne 0 \\ 0 & \text{otherwise} \end{cases}$$

#### SPSC Shard Header Layout (`128 B`, 2 Cache Lines)

| Cache Line | Offset | Size | Type | Field | Normative Semantics |
| :--- | ---: | ---: | :--- | :--- | :--- |
| **CL0** *(Consumer)* | `0` | 8 | `AtomicU64` | `head` | Monotonic byte offset consumed by collector (`Release` store after batch drain). |
| | `8` | 8 | `AtomicU64` | `acked_head` | Optional checkpointed export ACK cursor (`<= head`; equals `head` when checkpointing unused). |
| | `16` | 48 | `[u8; 48]` | `_pad_cl0` | **MUST** be `0`. |
| **CL1** *(Producer)* | `64` | 8 | `AtomicU64` | `tail` | Monotonic byte offset committed by producer (`Release` store after complete frame write). |
| | `72` | 8 | `AtomicU64` | `owner_tid` | OS thread ID of current producer owner (`0` if unclaimed; `Relaxed`). |
| | `80` | 4 | `AtomicU32` | `staging_bytes` | Valid committed bytes in optional `4 KiB` staging slab (`0` if unused; `Release`/`Acquire`). |
| | `84` | 4 | `AtomicU32` | `staging_seq` | Monotonic generation counter for staging slab salvage (`Release`/`Acquire`). |
| | `88` | 40 | `[u8; 40]` | `_pad_cl1` | **MUST** be `0`. |

The contiguous data buffer occupies `[shard_offset + 128 .. shard_offset + 128 + spsc_shard_capacity)`.

#### SPSC Producer Algorithm (Zero CAS, Zero `memset`)

Let `cap = spsc_shard_capacity`, `mask = cap - 1`. The single producer thread maintains local `local_tail: u64` (initialized from `tail.load(Relaxed)`) and `cached_head: u64` (initialized from `head.load(Acquire)`).

1. Compute `frame_len = 8 + payload_len` and `aligned_len = align_up(frame_len, 8)`. If `aligned_len > max_frame_size`, increment drop counters and return `MessageTooLarge`.
2. Compute `off = (local_tail & mask) as usize` and `remaining = cap - off`.
3. Determine wraparound:
   - If `aligned_len <= remaining`: `pad_bytes = 0`, `write_off = off`, `needed = aligned_len`.
   - Else (`aligned_len > remaining`): `pad_bytes = remaining` (guaranteed multiple of 8, `8 <= pad_bytes < max_frame_size`), `write_off = 0`, `needed = pad_bytes + aligned_len`.
4. Capacity check (overflow-safe):
   - Optional watermark shedding check (Section 10.3.3): if `shed_watermark_pct > 0` and estimated fill `(local_tail - cached_head) / cap >= shed_watermark_pct / 100`, refresh `cached_head = head.load(Acquire)` and evaluate priority shedding before writing.
   - If `local_tail + needed > cached_head + cap`:
     - Refresh `cached_head = head.load(Acquire)`.
     - If still `local_tail + needed > cached_head + cap`, try MPSC overflow spill (Section 5.2); if overflow is also full, execute the lane's configured overflow policy (`drop`, `block_timeout`, or `block`, Section 10.3). In `drop` mode (default), increment drop counters and return `Full`.
5. If `pad_bytes > 0`, write a wraparound padding header at `data[off..off+8]`: `frame_len = pad_bytes as i32`, `codec_id = 0xFF`, `signal_kind = 0`, `frame_flags = 0`.
6. Write frame at `data[write_off .. write_off + aligned_len]`:
   - Bytes `0..4`: `frame_len as i32` (positive, `8 + payload_len`)
   - Byte `4`: `codec_id`
   - Byte `5`: `signal_kind`
   - Bytes `6..8`: `frame_flags` (`0`)
   - Bytes `8..frame_len`: `payload`
   - Bytes `frame_len..aligned_len`: `0`
7. Advance `new_tail = local_tail + needed` and publish **one** atomic store:
   ```text
   tail.store(new_tail, Release)
   local_tail = new_tail
   ```
8. **Empty-Transition Wakeup Guard**: Only if `local_tail - cached_head <= needed` (ring was empty or nearly empty), invoke the wakeup protocol (Section 10).

#### SPSC Consumer Algorithm (Zero Per-Frame Atomics, Zero `memset`)

1. On attach, load `local_head = head.load(Acquire)` and **MUST** validate `local_head % 8 == 0`.
2. Load `avail_tail = tail.load(Acquire)` once per sweep. If `avail_tail < local_head`, return a fatal protocol error (do not busy-spin). Let `cur = local_head`.
3. While `cur < avail_tail` (up to a configured `batch_bytes` budget):
   - `off = (cur & mask) as usize`. **MUST** verify `off + 8 <= cap` before reading the envelope.
   - Read the 8-byte envelope via relaxed atomic snapshot copy into private memory and verify `frame_flags == 0` and `frame_len >= 8`.
   - If `codec_id == 0xFF` (wraparound padding): **MUST** validate `frame_len % 8 == 0`, `off + frame_len == cap`, and checked `cur + frame_len <= avail_tail`; advance `cur += frame_len as u64` (wraps to offset `0`) and continue.
   - Otherwise validate `aligned_len = align_up(frame_len, 8) <= max_frame_size`, `off + aligned_len <= cap`, and checked `cur + aligned_len <= avail_tail` (rejecting `u64` overflow). Copy `payload` into consumer-private scratch memory via relaxed atomic loads, dispatch to the codec decoder, and advance `cur += aligned_len`.
4. After draining the batch, publish **one** atomic store: `head.store(cur, Release)`.
5. Zeroing the drained region is **NOT REQUIRED** on SPSC shards because `avail_tail` strictly bounds every committed byte.

---

### 6.2 Aeron-Style MPSC Overflow Byte-Stream Shard (`192 B` Header + Data Buffer)

Used for:
- All traffic when `num_spsc_shards == 0` (**minimal pure-Aeron-MPSC mode**).
- Threads exceeding `num_spsc_shards` (e.g., virtual threads, goroutines).
- Full-shard spill from leased SPSC shards.

#### MPSC Shard Header Layout (`192 B`, 3 Cache Lines)

| Cache Line | Offset | Size | Type | Field | Normative Semantics |
| :--- | ---: | ---: | :--- | :--- | :--- |
| **CL0** *(Immutable)* | `0` | 8 | `u64` | `capacity` | Power-of-two data buffer size in bytes (`>= 4096`). **MUST** match `LaneDescriptor.mpsc_capacity`. |
| | `8` | 4 | `u32` | `max_frame_size` | Maximum framed byte length. **MUST** match `LaneDescriptor.max_frame_size`. |
| | `12` | 4 | `u32` | `tombstone_timeout_ms` | Milliseconds before a stalled negative-length reservation MAY be skipped (RECOMMENDED default: `50`). |
| | `16` | 48 | `[u8; 48]` | `_pad_cl0` | **MUST** be `0`. |
| **CL1** *(Consumer)* | `64` | 8 | `AtomicU64` | `head` | Monotonic byte offset consumed and zeroed by collector (`Release` store). |
| | `72` | 8 | `AtomicU64` | `acked_head` | Optional checkpointed export ACK cursor (`<= head`). |
| | `80` | 48 | `[u8; 48]` | `_pad_cl1` | **MUST** be `0`. |
| **CL2** *(Producers)* | `128` | 8 | `AtomicU64` | `tail` | Monotonic reservation cursor contended via CAS by producers (`AcqRel`). |
| | `136` | 56 | `[u8; 56]` | `_pad_cl2` | **MUST** be `0`. |

The contiguous data buffer occupies `[mpsc_offset + 192 .. mpsc_offset + 192 + mpsc_capacity)`.

#### MPSC Producer Algorithm (2-Phase Negative-Length Reservation)

Let `cap = mpsc_capacity`, `mask = cap - 1`. Each producer handle maintains a local `cached_head: u64`.

1. Compute `frame_len = 8 + payload_len` and `aligned_len = align_up(frame_len, 8)`. If `aligned_len > max_frame_size`, increment drop counters and return `MessageTooLarge`.
2. **Reservation CAS Loop**:
   - Load `cur = tail.load(Relaxed)`.
   - Compute `off = (cur & mask) as usize`, `remaining = cap - off`.
   - If `aligned_len <= remaining`: `pad_bytes = 0`, `write_off = off`, `needed = aligned_len`.
   - Else: `pad_bytes = remaining`, `write_off = 0`, `needed = pad_bytes + aligned_len`.
   - Capacity check (overflow-safe — **MUST NOT** subtract `cur - cached_head` due to unsigned underflow when preempted!):
     - Optional watermark shedding check (Section 10.3.3): if `shed_watermark_pct > 0` and estimated fill reaches the watermark, evaluate priority shedding *before* advancing `tail`.
     - If `cur + needed > cached_head + cap`:
       - Refresh `cached_head = head.load(Acquire)`.
       - If still `cur + needed > cached_head + cap`, execute the lane's configured overflow policy (`drop`, `block_timeout`, or `block`, Section 10.3) **before** performing the reservation CAS (never hold an uncommitted negative-length slot while waiting). In `drop` mode (default), increment drop counters and return `Full`.
   - Attempt `tail.compare_exchange_weak(cur, cur + needed, AcqRel, Relaxed)`. On failure, loop with updated `cur`.
3. **Phase 1 — Negative-Length Reservation (Crash-Recovery Fence)**:
   - Immediately store the negative aligned length into the reserved data slot so a post-mortem or timeout consumer knows the exact byte span to skip if this thread dies mid-copy:
     ```text
     frame_len_word(write_off).store(-(aligned_len as i32), Release)
     ```
   - If `pad_bytes > 0`, write wraparound padding at `data[off..off+8]`: `codec_id = 0xFF`, `signal_kind = 0`, `frame_flags = 0`, then `frame_len_word(off).store(pad_bytes as i32, Release)`.
4. **Payload Write**:
   - Write `codec_id`, `signal_kind`, `frame_flags (0)`, `payload`, and `0..7` zero pad bytes into `data[write_off + 4 .. write_off + aligned_len]`.
5. **Phase 2 — Commit**:
   - Flip the length positive with `Release` ordering:
     ```text
     frame_len_word(write_off).store(frame_len as i32, Release)
     ```
6. **Wakeup Guard**: If `(cur + needed) - cached_head <= needed` (observed empty transition), invoke the wakeup protocol (Section 10).

#### MPSC Consumer Algorithm (HoL-Free Recovery & L1-Hot Batch Zeroing)

1. On attach, load `local_head = head.load(Acquire)` and **MUST** validate `local_head % 8 == 0`. Let `start_head = local_head`, `cur = start_head`.
2. Loop up to `batch_bytes`:
   - `off = (cur & mask) as usize`. **MUST** verify `off + 8 <= cap` before reading the envelope.
   - Load `raw_len = frame_len_word(off).load(Acquire)`.
   - **Case `raw_len > 0` (Committed Frame)**:
     - Validate `raw_len >= 8` and `frame_flags == 0`.
     - Read `codec_id`, `signal_kind`, `frame_flags` via relaxed atomic loads.
     - If `codec_id == 0xFF` (wraparound padding): **MUST** validate `frame_len % 8 == 0`, `off + frame_len == cap`, and checked `cur.checked_add(frame_len)`; advance `cur += raw_len as u64` and continue.
     - Otherwise validate `aligned_len = align_up(raw_len, 8) <= max_frame_size`, `off + aligned_len <= cap`, and checked `cur.checked_add(aligned_len)` (rejecting `u64` overflow).
     - Copy `payload` (`raw_len - 8` bytes) into consumer-private scratch memory via relaxed atomic loads and dispatch to the codec decoder.
     - Advance `cur += aligned_len`.
   - **Case `raw_len == 0` (Empty / Pre-Phase-1)**:
     - Stop sweep.
   - **Case `raw_len < 0` (In-Flight Reservation)**:
     - Let `skip_len = raw_len.unsigned_abs() as u64`. **MUST** validate `skip_len >= 8`, `skip_len % 8 == 0`, `skip_len <= max_frame_size as u64`, `off + skip_len <= cap`, and checked `cur.checked_add(skip_len)`.
     - If `cur` has remained stuck at a negative `raw_len` for longer than `tombstone_timeout_ms`, **OR** the collector verifies the producer process has exited (e.g., `kill(producer_pid, 0) == ESRCH` or `producer_state == CLOSED`):
       - **Tombstone skip**: advance `cur += skip_len` and continue draining all subsequent committed frames!
     - Otherwise stop sweep and retry on next poll/wakeup.
3. **L1-Hot Batch Zeroing (MANDATORY before advancing `head`)**:
   - If `cur > start_head`:
     - Zero every byte in the drained range `[start_head, cur)` (handling ring wraparound if `(start_head & mask) >= (cur & mask)` by zeroing `[start_off..cap)` and `[0..end_off)`).
     - Because the drained bytes were just read, they are resident in L1d cache. Zeroing **MUST** complete before `head.store(cur, Release)` so future ring laps never misinterpret stale payload bytes as a positive `frame_len`.
     - Publish `head.store(cur, Release)` and set `local_head = cur`.

---

## 7. Common 8-Byte Frame Envelope & Shared Primitives

### 7.1 8-Byte Frame Envelope

Every frame in both SPSC and MPSC data buffers starts on an **8-byte aligned offset**:

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                    frame_len: AtomicI32                       |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|   codec_id    |  signal_kind  |          frame_flags          |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                   payload (frame_len - 8 B)                   |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                zero pad (0..7 B to 8 B align)                 |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

| Offset | Size | Type | Field | Allowed Values |
| ---: | ---: | :--- | :--- | :--- |
| `0` | 4 | `AtomicI32` | `frame_len` | `> 0`: `8 + payload_len` (committed); `< 0`: `-aligned_len` (MPSC reserved); `0`: empty. |
| `4` | 1 | `u8` | `codec_id` | `0x01` = Compact Binary; `0x02` = Columnar SoA; `0x03` = Legacy v1 Protobuf (optional); `0xFF` = Wraparound Padding. |
| `5` | 1 | `u8` | `signal_kind` | `0` = Padding (`codec_id = 0xFF` only); `1` = Metrics; `2` = Traces; `3` = Logs. |
| `6` | 2 | `u16` | `frame_flags` | Reserved; **MUST** be `0` in v2.0. |

### 7.2 Shared Primitive Encodings

#### A. Length-Prefixed UTF-8 String (`LpStr`)

```text
Offset  Size    Type       Field
0       2       u16        byte_len (0..=65535)
2       N       [u8; N]    utf8_bytes (valid UTF-8)
```

#### B. `SpanContext` (`28 B`, Fixed)

Preserves all 32 bits of OTLP `SpanFlags` (bits `0..7` W3C trace flags, bit `8` `HAS_IS_REMOTE`, bit `9` `IS_REMOTE`):

| Offset | Size | Type | Field |
| ---: | ---: | :--- | :--- |
| `0` | 16 | `[u8; 16]` | `trace_id` |
| `16` | 8 | `[u8; 8]` | `span_id` |
| `24` | 4 | `u32` | `flags` |

#### C. Recursive TLV `AnyValue` (Max Nesting Depth `64`)

Used in `LogEvent.body`, `TlvAttr` values, Dictionary entries, and Codec `0x02` `NestedTLV` blobs.

- Byte `0`: `val_tag: u8`:
  - Low nibble `val_kind = val_tag & 0x0F`:

| `val_kind` | Name | Payload Layout |
| ---: | :--- | :--- |
| `0` | `EMPTY` | `0 B` |
| `1` | `STRING` | If `val_tag & 0x80 != 0` (`SHORT_LEN`): `len: u8` + `[u8; len]` UTF-8; else: `len: u16` + `[u8; len]` UTF-8. |
| `2` | `BOOL_FALSE` | `0 B` (boolean `false`) |
| `3` | `BOOL_TRUE` | `0 B` (boolean `true`) |
| `4` | `INT32` | `i32` (`4 B` LE; semantically sign-extended to `i64`) |
| `5` | `INT64` | `i64` (`8 B` LE) |
| `6` | `DOUBLE` | `f64` (`8 B` LE, IEEE-754) |
| `7` | `BYTES` | If `val_tag & 0x80 != 0` (`SHORT_LEN`): `len: u8` + `[u8; len]`; else: `len: u16` + `[u8; len]`. |
| `8` | `VALUE_REF32` | `u32` (`4 B` LE dictionary offset to `String` entry; `0` = empty string) |
| `9` | `VALUE_REF64` | `u64` (`8 B` LE dictionary offset for files `> 4 GiB`) |
| `10` | `ARRAY` | `count: u16` (LE) followed by `count` recursive `AnyValue` items (depth + 1 `<= 64`). |
| `11` | `KVLIST` | `count: u16` (LE) followed by `count` recursive `TlvAttr` items (depth + 1 `<= 64`). |
| `12..15` | Reserved | Readers **MUST** reject with `InvalidValueTag`. |

- Bit `7` (`0x80`): `SHORT_LEN`. **MAY** be set only when `val_kind` is `1 (STRING)` or `7 (BYTES)` and `byte_len <= 255`. **MUST** be `0` for all other `val_kind`s.
- Bits `4..6`: **MUST** be `0` in standalone `AnyValue`.

#### D. TLV Attribute (`TlvAttr`)

```text
Byte 0       : tag: u8
               - bits 0..3 (0x0F): val_kind (0..=11, identical to AnyValue)
               - bits 4..5 (0x30): reserved (MUST be 0)
               - bit  6    (0x40): KEY_REF64 (0 => key_ref is u32; 1 => key_ref is u64)
               - bit  7    (0x80): SHORT_LEN (for STRING / BYTES value payload)
Bytes 1..5/9 : key_ref (u32 if KEY_REF64==0, else u64; Dictionary String offset)
Bytes 5/9..  : val_payload (exact AnyValue payload for val_kind & SHORT_LEN)
```

---

## 8. Wire Codecs

### 8.1 Codec `0x01` — Single-Record Compact Binary (Crash-Immediate)

Default codec for **Traces** and **Logs**, and also valid for **Metrics**. All offsets below are relative to the start of the frame `payload` (byte `8` of the frame envelope).

#### A. Measurement (`signal_kind = 1`)

**Fixed Base Header (`24 B` payload; `32 B` total with 8 B frame envelope):**

| Offset | Size | Type | Field | Normative Semantics |
| ---: | ---: | :--- | :--- | :--- |
| `0` | 1 | `u8` | `meas_flags` | Bit 0 (`0x01`): `VAL_IS_DOUBLE` (`0`=i64, `1`=f64)<br>Bit 1 (`0x02`): `HAS_SPAN_CTX`<br>Bit 2 (`0x04`): `HAS_ATTR_SET_REF`<br>Bit 3 (`0x08`): `NO_RECORDED_VALUE`<br>Bits 4..7: Reserved (`0`). |
| `1` | 1 | `u8` | `attr_count` | Number of inline `TlvAttr` entries (`0..=255`). |
| `2` | 2 | `u16` | `reserved` | **MUST** be `0`. |
| `4` | 4 | `u32` | `metric_ref` | Dictionary offset of `MetricRef` (`kind = 4`). |
| `8` | 8 | `u64` | `time_unix_nano` | Measurement timestamp in UNIX epoch nanoseconds. |
| `16` | 8 | `i64`/`f64` | `value_bits` | `i64` LE if `VAL_IS_DOUBLE == 0`, else IEEE-754 `f64` LE. |

> **Design Invariant**: `Measurement` intentionally carries **NO `start_time_unix_nano`**. Cumulative start time is derived from `MetricRef.start_time_unix_nano` (if non-zero) or File Header `start_time_unix_nano`.

**Optional Trailer (strict order, starting at payload offset `24`):**
1. If `meas_flags & 0x04` (`HAS_ATTR_SET_REF`): `attr_set_ref: u32` (`4 B` LE, Dictionary `AttributeSet` offset).
2. If `meas_flags & 0x02` (`HAS_SPAN_CTX`): `span_context` (`28 B`, Section 7.2.B).
3. `attr_count` × `TlvAttr` (if both `attr_set_ref` and inline attrs exist, inline attributes merge over `AttributeSet` with last-write-wins).

#### B. SpanEvent (`signal_kind = 2`)

**Common Fixed Header (`40 B` payload):**

| Offset | Size | Type | Field | Normative Semantics |
| ---: | ---: | :--- | :--- | :--- |
| `0` | 1 | `u8` | `event_kind` | `1=StartSpan`, `2=EndSpan`, `3=ChangeSpanName`, `4=UpdateAttributes`, `5=AddLink`, `6=SetStatus`, `7=AddEvent`. |
| `1` | 1 | `u8` | `presence_mask` | Event-kind-specific optional field bitmask (defined per kind below). |
| `2` | 2 | `u16` | `item_count` | `attr_count` for kinds `1, 4, 7`; `link_count` for kind `5`; `0` for kinds `2, 3, 6`. |
| `4` | 4 | `u32` | `scope_ref` | Dictionary offset of `InstrumentationScope` (`kind = 3`). |
| `8` | 16 | `[u8; 16]` | `trace_id` | 16-byte W3C Trace ID. |
| `24` | 8 | `[u8; 8]` | `span_id` | 8-byte W3C Span ID. |
| `32` | 8 | `u64` | `timestamp_ns` | `start_time_unix_nano` (`1`), `end_time_unix_nano` (`2`), `time_unix_nano` (`7`), or `0` (`3, 4, 5, 6`). |

**Event-Specific Body (starting at payload offset `40`):**

1. **`event_kind = 1` (`StartSpan`)**:
   - `presence_mask`: Bit 0 (`0x01`) = `HAS_PARENT_SPAN_ID`, Bit 1 (`0x02`) = `HAS_TRACE_STATE`, Bit 2 (`0x04`) = `HAS_DROPPED_ATTRS`, Bits 3..7 = `0`.
   - Fixed fields (`8 B`):
     - `40`: `span_kind: u8` (`0=UNSPECIFIED, 1=INTERNAL, 2=SERVER, 3=CLIENT, 4=PRODUCER, 5=CONSUMER`)
     - `41..44`: `reserved: [u8; 3]` (`0`)
     - `44..48`: `flags: u32` (OTLP `SpanFlags`)
   - Variable/Optional fields (strict order from offset `48`):
     1. If `HAS_PARENT_SPAN_ID`: `parent_span_id: [u8; 8]` (`8 B`)
     2. If `HAS_DROPPED_ATTRS`: `dropped_attributes_count: u32` (`4 B`)
     3. `name`: `LpStr`
     4. If `HAS_TRACE_STATE`: `trace_state`: `LpStr`
     5. `item_count` × `TlvAttr`

2. **`event_kind = 2` (`EndSpan`)**:
   - `presence_mask`: Bit 0 (`0x01`) = `HAS_STATUS_MSG`, Bit 1 (`0x02`) = `HAS_DROPPED_COUNTS`, Bits 2..7 = `0`.
   - Fixed fields (`4 B`):
     - `40`: `status_code: u8` (`0=UNSET, 1=OK, 2=ERROR`)
     - `41..44`: `reserved: [u8; 3]` (`0`)
   - Optional fields (strict order from offset `44`):
     1. If `HAS_DROPPED_COUNTS`: `dropped_attributes_count: u32`, `dropped_events_count: u32`, `dropped_links_count: u32` (`12 B`)
     2. If `HAS_STATUS_MSG`: `status_message`: `LpStr`
   - *(Minimal `EndSpan` = `44 B` payload + `8 B` envelope = `52 B` unpadded / `56 B` aligned — fits in a single 64 B cache line.)*

3. **`event_kind = 3` (`ChangeSpanName`)**:
   - `presence_mask`: `0`; `item_count`: `0`.
   - Offset `40`: `name`: `LpStr`.

4. **`event_kind = 4` (`UpdateAttributes`)**:
   - `presence_mask`: Bit 0 (`0x01`) = `HAS_DROPPED_ATTRS`, Bits 1..7 = `0`.
   - Offset `40`:
     1. If `HAS_DROPPED_ATTRS`: `dropped_attributes_count: u32` (`4 B`)
     2. `item_count` × `TlvAttr`

5. **`event_kind = 5` (`AddLink`)**:
   - `presence_mask`: `0`; `item_count` = `link_count` (`>= 1`).
   - Offset `40`: `link_count` repeated `LinkRecord` entries, each laid out as:

| Rel. Offset | Size | Type | Field |
| ---: | ---: | :--- | :--- |
| `0` | 16 | `[u8; 16]` | `trace_id` |
| `16` | 8 | `[u8; 8]` | `span_id` |
| `24` | 4 | `u32` | `flags` (OTLP `SpanFlags`) |
| `28` | 4 | `u32` | `dropped_attributes_count` |
| `32` | 2 | `u16` | `link_attr_count` |
| `34` | 2 | `u16` | `trace_state_len` |
| `36` | `L` | `[u8; L]` | `trace_state` (UTF-8, `L = trace_state_len`) |
| `36 + L` | var | `TlvAttr[]` | `link_attr_count` × `TlvAttr` |

6. **`event_kind = 6` (`SetStatus`)**:
   - `presence_mask`: Bit 0 (`0x01`) = `HAS_STATUS_MSG`, Bits 1..7 = `0`; `item_count`: `0`.
   - Fixed fields (`4 B`): `40`: `status_code: u8` (`0=UNSET, 1=OK, 2=ERROR`), `41..44`: `reserved: [u8; 3]` (`0`).
   - Optional field (offset `44`): If `HAS_STATUS_MSG`: `status_message`: `LpStr`.

7. **`event_kind = 7` (`AddEvent`)**:
   - `presence_mask`: Bit 0 (`0x01`) = `HAS_DROPPED_ATTRS`, Bits 1..7 = `0`.
   - Offset `40`:
     1. If `HAS_DROPPED_ATTRS`: `dropped_attributes_count: u32` (`4 B`)
     2. `name`: `LpStr`
     3. `item_count` × `TlvAttr`

#### C. LogEvent (`signal_kind = 3`)

**Fixed Base Header (`16 B` payload; `24 B` total with 8 B envelope):**

| Offset | Size | Type | Field | Normative Semantics |
| ---: | ---: | :--- | :--- | :--- |
| `0` | 1 | `u8` | `presence_mask` | Bit 0 (`0x01`): `HAS_OBSERVED_TS`<br>Bit 1 (`0x02`): `HAS_EVENT_NAME`<br>Bit 2 (`0x04`): `HAS_SEVERITY_TEXT`<br>Bit 3 (`0x08`): `HAS_SPAN_CTX`<br>Bit 4 (`0x10`): `HAS_BODY`<br>Bit 5 (`0x20`): `HAS_DROPPED_ATTRS`<br>Bits 6..7: Reserved (`0`). |
| `1` | 1 | `u8` | `severity_number` | OTLP `SeverityNumber` (`0..=24`). |
| `2` | 2 | `u16` | `attr_count` | Number of inline `TlvAttr` entries. |
| `4` | 4 | `u32` | `scope_ref` | Dictionary offset of `InstrumentationScope` (`kind = 3`). |
| `8` | 8 | `u64` | `time_unix_nano` | Log occurrence timestamp in UNIX ns (`0` = unknown/missing). |

**Optional Trailer (strict order, starting at payload offset `16`):**
1. If `HAS_OBSERVED_TS` (`0x01`): `observed_time_unix_nano: u64` (`8 B`)
2. If `HAS_EVENT_NAME` (`0x02`): `event_name_ref: u32` (`4 B`, Dictionary `String` offset)
3. If `HAS_DROPPED_ATTRS` (`0x20`): `dropped_attributes_count: u32` (`4 B`)
4. If `HAS_SPAN_CTX` (`0x08`): `span_context` (`28 B`, Section 7.2.B)
5. If `HAS_SEVERITY_TEXT` (`0x04`): `severity_text`: `LpStr`
6. If `HAS_BODY` (`0x10`): `body`: `AnyValue` (recursive TLV, max depth `64`)
7. `attr_count` × `TlvAttr`

---

### 8.2 Codec `0x02` — Columnar SoA Micro-Batch (High Density & OTAP/Arrow-Ready)

A single ringbuffer frame carries `row_count` (`1..=256`) events in naturally aligned Structure-of-Arrays (SoA) columns. Total framed size **MUST** satisfy `8 + payload_len <= max_frame_size <= 8192`.

#### A. Columnar Batch Header (`32 B`, Payload Offset `0..32`)

| Offset | Size | Type | Field | Normative Semantics |
| ---: | ---: | :--- | :--- | :--- |
| `0` | 2 | `u16` | `row_count` | Number of rows in batch (`1 <= row_count <= 256`). |
| `2` | 2 | `u16` | `batch_flags` | Bit 0 (`0x0001`): `DELTA_TS_U32`<br>Bit 1 (`0x0002`): `UNIFORM_REF`<br>Bit 2 (`0x0004`): `HAS_AUX`<br>Bit 3 (`0x0008`): `HAS_ATTR_SETS` (Metrics only)<br>Bits 4..15: Reserved (`0`). |
| `4` | 4 | `u32` | `uniform_ref` | Shared `metric_ref` (Metrics) or `scope_ref` (Traces/Logs) when `UNIFORM_REF == 1`, else `0`. |
| `8` | 8 | `u64` | `base_timestamp_ns` | Base UNIX ns timestamp (`0` when `DELTA_TS_U32 == 0`). Row `i` timestamp = `base_timestamp_ns + timestamps[i] as u64`. |
| `16` | 2 | `u16` | `total_attrs` | Total entries in CSR attribute arrays (`0 <= total_attrs <= 4096`). |
| `18` | 2 | `u16` | `wide_val_count` | Count of `u64` elements in `wide_vals[]`. |
| `20` | 2 | `u16` | `string_arena_bytes` | Byte length of contiguous UTF-8 `string_arena`. |
| `22` | 2 | `u16` | `bytes_arena_bytes` | Byte length of contiguous `bytes_arena`. |
| `24` | 4 | `u32` | `aux_section_offset` | Payload-relative byte offset of sparse aux section (4-byte aligned); `0` when `HAS_AUX == 0`. |
| `28` | 4 | `u32` | `reserved` | **MUST** be `0`. |

#### B. Universal Column Alignment Rule

Starting at `cursor = 32` (payload-relative; naturally 8-byte aligned because the frame envelope is `8 B` on an 8-byte boundary), every present array or section advances `cursor` to its natural element alignment using zero pad bytes before emitting its elements:

- `u64` array: `cursor = align_up(cursor, 8)`
- `u32` array / sparse `aux_section`: `cursor = align_up(cursor, 4)`
- `u16` array: `cursor = align_up(cursor, 2)`
- `u8` array / fixed byte arrays / `string_arena` / `bytes_arena`: alignment `1` (no pad)
- Omitted / zero-length sections emit **0 bytes** and do **not** emit alignment padding.

#### C. Shared CSR Attribute & Arena Section (Identical Across All 3 Signals)

Appended immediately after each signal's core row columns:

1. `wide_vals[wide_val_count]: u64[]` *(align 8; omitted if `wide_val_count == 0`)*
2. `attr_key_refs[total_attrs]: u32[]` *(align 4; omitted if `total_attrs == 0`)*
3. `attr_val_u32[total_attrs]: u32[]` *(align 4; omitted if `total_attrs == 0`)*
4. `attr_offsets[row_count + 1]: u16[]` *(align 2; omitted if `total_attrs == 0`)*. Readers **MUST** validate `attr_offsets[0] == 0`, `attr_offsets[i] <= attr_offsets[i+1]`, and `attr_offsets[row_count] == total_attrs`. Row `i` owns CSR slice `[attr_offsets[i]..attr_offsets[i+1])`.
5. `attr_val_tags[total_attrs]: u8[]` *(align 1; omitted if `total_attrs == 0`)*.
6. `string_arena[string_arena_bytes]: u8[]` *(align 1; omitted if `string_arena_bytes == 0`)*. Producers **SHOULD** deduplicate identical strings within a batch. Readers **MUST** validate UTF-8 across the entire `string_arena` in a single pass.
7. `bytes_arena[bytes_arena_bytes]: u8[]` *(align 1; omitted if `bytes_arena_bytes == 0`)*.

**`attr_val_tags` & `attr_val_u32` Interpretation** (also used by Log `body_val_tags`/`body_val_u32`):

| Tag | Kind | `val_u32` Interpretation |
| ---: | :--- | :--- |
| `0` | `EMPTY` | `0` |
| `1` | `STRING` | Packed `(offset: u16) \| ((len: u16) << 16)` slice into `string_arena` (bounds-checked, UTF-8 boundary verified) |
| `2` | `BOOL_FALSE` | `0` |
| `3` | `BOOL_TRUE` | `0` |
| `4` | `INT32` | Signed `i32` bit-cast to `u32` |
| `5` | `INT64_WIDE` | Index `< wide_val_count` into `wide_vals[]` (`i64` LE) |
| `6` | `DOUBLE_WIDE` | Index `< wide_val_count` into `wide_vals[]` (`f64` LE) |
| `7` | `BYTES` | Packed `(offset: u16) \| ((len: u16) << 16)` slice into `bytes_arena` |
| `8` | `VALUE_REF32` | `u32` dictionary offset to `String` entry |
| `9` | `VALUE_REF64_WIDE` | Index `< wide_val_count` into `wide_vals[]` (`u64` dictionary offset) |
| `10` | `NESTED_TLV` | Packed `(offset: u16) \| ((len: u16) << 16)` slice into `bytes_arena` holding one standalone `AnyValue` TLV (`ARRAY` or `KVLIST`) |

#### D. Metrics Columnar Payload (`signal_kind = 1`)

Core row columns starting at payload offset `32`:
1. `values[row_count]: u64[]` *(align 8; LE `i64` or `f64` per `row_flags[i] & 0x01`)*
2. `timestamps[row_count]`: `u64[]` *(align 8)* if `DELTA_TS_U32 == 0`, else `u32[]` *(align 4)*
3. `metric_refs[row_count]: u32[]` *(align 4; omitted if `UNIFORM_REF == 1`)*
4. `attr_set_refs[row_count]: u32[]` *(align 4; omitted if `HAS_ATTR_SETS == 0`; `0` = use CSR attrs only)*
5. `row_flags[row_count]: u8[]` *(align 1)*:
   - Bit 0 (`0x01`): `VAL_IS_DOUBLE`
   - Bit 1 (`0x02`): `HAS_EXEMPLAR`
   - Bit 2 (`0x04`): `NO_RECORDED_VALUE`
   - Bit 3 (`0x08`): `USES_ATTR_SET`
   - Bits 4..7: Reserved (`0`)
6. **Shared CSR Attribute & Arena Section** (Section 8.2.C)
7. **Sparse Aux Section — Exemplars** *(align 4; present iff `HAS_AUX == 1`, offset MUST equal `aux_section_offset`)*:
   - `exemplar_count: u16`, `reserved: u16` (`4 B`)
   - `exemplar_count` × `ExemplarEntry` (`32 B` each):
     - `row_idx: u16` (`< row_count`), `reserved: u16` (`0`), `span_context` (`28 B`: `trace_id[16]`, `span_id[8]`, `flags: u32`).

#### E. Traces Columnar Payload (`signal_kind = 2`)

Core row columns starting at payload offset `32`:
1. `timestamps[row_count]`: `u64[]` *(align 8)* if `DELTA_TS_U32 == 0`, else `u32[]` *(align 4)*
2. `scope_refs[row_count]: u32[]` *(align 4; omitted if `UNIFORM_REF == 1`)*
3. `span_flags[row_count]: u32[]` *(align 4; OTLP `SpanFlags` for `StartSpan`, `0` otherwise)*
4. `name_spans[row_count]: u32[]` *(align 4; packed `(off: u16) | (len: u16 << 16)` into `string_arena`: span name for `StartSpan`/`ChangeSpanName`, event name for `AddEvent`, status message for `EndSpan`/`SetStatus`; `0` if empty)*
5. `trace_ids[row_count]: [u8; 16][]` *(align 1)*
6. `span_ids[row_count]: [u8; 8][]` *(align 1)*
7. `event_kinds[row_count]: u8[]` *(align 1; `1..=7`)*
8. `row_meta[row_count]: u8[]` *(align 1; low 4 bits = `span_kind` for `StartSpan` or `status_code` for `EndSpan`/`SetStatus`; bit 4 (`0x10`) = `HAS_AUX_ROW`)*
9. **Shared CSR Attribute & Arena Section** (Section 8.2.C)
10. **Sparse Aux Section** *(align 4; present iff `HAS_AUX == 1`, offset MUST equal `aux_section_offset`)*:
    - `aux_count: u16`, `reserved: u16` (`4 B`), followed by `aux_count` entries:
      - Common prefix (`4 B`): `row_idx: u16`, `aux_kind: u8`, `reserved: u8`
      - `aux_kind = 1` (`StartAux`, `16 B`): `parent_span_id: [u8; 8]`, `trace_state_span: u32` (packed into `string_arena`), `dropped_attributes_count: u32`
      - `aux_kind = 2` (`EndDroppedAux`, `12 B`): `dropped_attributes_count: u32`, `dropped_events_count: u32`, `dropped_links_count: u32`
      - `aux_kind = 3` (`LinksAux`): `link_count: u16`, `reserved: u16`, `link_count` × `LinkRecord` (Section 8.1.B)
      - `aux_kind = 4` (`DroppedAttrsAux`, `4 B`): `dropped_attributes_count: u32`

#### F. Logs Columnar Payload (`signal_kind = 3`)

Core row columns starting at payload offset `32`:
1. `timestamps[row_count]: u64[]` *(align 8)* if `DELTA_TS_U32 == 0`, else `u32[]` *(align 4)*
2. `scope_refs[row_count]: u32[]` *(align 4; omitted if `UNIFORM_REF == 1`)*
3. `event_name_refs[row_count]: u32[]` *(align 4; Dictionary `String` offset, `0` = none)*
4. `body_val_u32[row_count]: u32[]` *(align 4; interpreted per `body_val_tags[i]`)*
5. `severity_numbers[row_count]: u8[]` *(align 1; `0..=24`)*
6. `body_val_tags[row_count]: u8[]` *(align 1; `0..=10`)*
7. `row_flags[row_count]: u8[]` *(align 1; bit 0=`HAS_OBSERVED_TS`, bit 1=`HAS_SEVERITY_TEXT`, bit 2=`HAS_SPAN_CTX`, bit 3=`HAS_DROPPED_ATTRS`)*
8. **Shared CSR Attribute & Arena Section** (Section 8.2.C)
9. **Sparse Aux Section** *(align 4; present iff `HAS_AUX == 1`, offset MUST equal `aux_section_offset`)*:
   - `aux_count: u16`, `reserved: u16` (`4 B`), followed by `aux_count` entries:
     - Common prefix (`4 B`): `row_idx: u16`, `aux_flags: u8` (matches `row_flags[row_idx]`), `reserved: u8`
     - Optional fields (strict order):
       1. If `aux_flags & 0x01`: `observed_time_unix_nano: u64` (`8 B`)
       2. If `aux_flags & 0x02`: `severity_text_span: u32` (`4 B`, packed `(off: u16) | (len: u16 << 16)` into `string_arena`)
       3. If `aux_flags & 0x04`: `span_context` (`28 B`)
       4. If `aux_flags & 0x08`: `dropped_attributes_count: u32` (`4 B`)

#### G. Optional Zero-Loss MMap-Staged SPSC Columnar Blocks (`HAS_MMAP_STAGED_SOA`)

When `feature_flags & HAS_MMAP_STAGED_SOA != 0`:
- Each SPSC shard reserves a `4096 B` staging slab at `shard_offset + 128 + spsc_shard_capacity`.
- A producer building a Codec `0x02` batch MAY write complete self-contained Codec `0x02` snapshot bytes into the staging slab, updating `staging_bytes.store(len, Release)` and incrementing `staging_seq`. When flushing to the main SPSC ring, the producer resets `staging_bytes.store(0, Release)` immediately after `tail.store(new_tail, Release)`.
- On confirmed producer death (`producer_state == CLOSED` or dead `producer_pid`), the collector inspects `staging_bytes.load(Acquire)`; if `8 <= staging_bytes <= 4096`, it decodes the staged Codec `0x02` frame as a final salvage pass, reducing `SIGKILL` columnar loss to **0 committed rows**.

---

## 9. Dictionary v2 (Pure Compact Binary — Zero Protobuf Dependency)

Dictionary v2 is an append-only, offset-addressed, immutable slab starting at `dict_offset`.

- **Reference Convention**: Every dictionary reference is a byte offset **relative to `dict_offset`**.
  - Offset `0` is **ALWAYS** reserved for **EMPTY / UNSET / NONE**.
  - The first valid entry starts at offset **`64`** (immediately following the 64-byte Dictionary Header).
  - Every valid reference `r` **MUST** satisfy `r >= 64`, `r % 8 == 0`, and `r + 8 <= dict.end`.
- **Immutability Guarantee**: Once an entry's `entry_len` is published with `Release` and `dict.end` is advanced with `Release`, its bytes are **immutable for the entire lifetime of the file**. Collectors **SHOULD** cache decoded entries indefinitely (e.g., lock-free L1 `OnceLock` + sharded L2 map).

### 9.1 Dictionary Header (`64 B`, at `dict_offset`)

| Offset | Size | Type | Field | Normative Semantics |
| ---: | ---: | :--- | :--- | :--- |
| `0` | 8 | `AtomicU64` | `end` | Committed append cursor relative to `dict_offset` (initialized to `64`, always 8-byte aligned). |
| `8` | 8 | `AtomicU64` | `num_entries` | Total committed entries (initialized to `0`). |
| `16` | 8 | `AtomicU64` | `capacity` | Currently mapped/allocated dictionary bytes including this `64 B` header (`>= 64`). |
| `24` | 4 | `AtomicU32` | `write_lock` | Writer exclusion lock (`0 = UNLOCKED`, `1 = LOCKED`, `2 = CONTENDED`) for concurrent appends & `ftruncate` growth. |
| `28` | 4 | `u32` | `reserved_0` | **MUST** be `0`. |
| `32` | 32 | `[u8; 32]` | `_pad` | **MUST** be `0`. |

**Writer Protocol**: Acquire `write_lock`, verify `end + aligned_entry_len <= capacity` (growing file via `ftruncate` and updating `capacity.store(new_cap, Release)` if needed and `<= max_dict_bytes`), write `entry_kind`, `entry_flags (0)`, `reserved (0)`, `payload`, and `0..7` zero pad bytes, publish `entry_len.store(8 + payload_len, Release)`, increment `num_entries`, advance `end.store(old_end + aligned_entry_len, Release)`, and release `write_lock`.

**Reader Protocol**: Load `cur_end = end.load(Acquire)`. If `ref >= cur_end` or `ref < 64` or `ref % 8 != 0`, remap if `capacity > mapped_len` and re-check; otherwise return `InvalidDictionaryRef`. Read `entry_len = entry_len_word(ref).load(Acquire)`, validate `entry_len >= 8` and `ref + entry_len <= cur_end`, and decode by `entry_kind`.

### 9.2 Dictionary Entry Envelope (`8 B` Header + Payload + `0..7 B` Pad)

| Offset | Size | Type | Field | Normative Semantics |
| ---: | ---: | :--- | :--- | :--- |
| `0` | 4 | `AtomicU32` | `entry_len` | `8 + payload_len` (`>= 8`; `0` = uncommitted). |
| `4` | 1 | `u8` | `entry_kind` | `1=String`, `2=Resource`, `3=InstrumentationScope`, `4=MetricRef`, `5=AttributeSet`. |
| `5` | 1 | `u8` | `entry_flags` | Reserved (`0`). |
| `6` | 2 | `u16` | `reserved` | Reserved (`0`). |
| `8` | `L` | `[u8; L]` | `payload` | Entry-kind-specific payload (`L = entry_len - 8`). |
| `8 + L` | `0..7` | `[u8]` | `pad` | Zero pad to `align_up(entry_len, 8)`. |

### 9.3 Exact Binary Layouts for All 5 Entry Kinds

All offsets below are relative to the start of the entry `payload` (byte `8` of the entry envelope).

#### Kind `1` — `String` (UTF-8)
- `payload[0 .. entry_len - 8]`: Raw valid UTF-8 bytes (no inner length prefix).

#### Kind `2` — `Resource`

| Offset | Size | Type | Field |
| ---: | ---: | :--- | :--- |
| `0` | 4 | `u32` | `schema_url_ref` (`String` ref, `0` = empty) |
| `4` | 4 | `u32` | `dropped_attributes_count` |
| `8` | 2 | `u16` | `attr_count` |
| `10` | 2 | `u16` | `entity_ref_count` (`0` if none) |
| `12` | var | `TlvAttr[]` | `attr_count` × `TlvAttr` |
| *after attrs* | var | `EntityRef[]` | `entity_ref_count` × `EntityRef`, each: `schema_url_ref: u32`, `type_ref: u32`, `id_key_count: u16`, `desc_key_count: u16`, `id_key_refs: [u32; id_key_count]`, `desc_key_refs: [u32; desc_key_count]` |

#### Kind `3` — `InstrumentationScope`

| Offset | Size | Type | Field |
| ---: | ---: | :--- | :--- |
| `0` | 4 | `u32` | `resource_ref` (`Resource` ref, `0` = empty) |
| `4` | 4 | `u32` | `name_ref` (`String` ref, `0` = unknown) |
| `8` | 4 | `u32` | `version_ref` (`String` ref, `0` = empty) |
| `12` | 4 | `u32` | `schema_url_ref` (`String` ref, `0` = empty) |
| `16` | 4 | `u32` | `dropped_attributes_count` |
| `20` | 2 | `u16` | `attr_count` |
| `22` | 2 | `u16` | `reserved` (`0`) |
| `24` | var | `TlvAttr[]` | `attr_count` × `TlvAttr` |

#### Kind `4` — `MetricRef`

| Offset | Size | Type | Field | Normative Semantics |
| ---: | ---: | :--- | :--- | :--- |
| `0` | 4 | `u32` | `scope_ref` | `InstrumentationScope` ref (`kind = 3`). |
| `4` | 4 | `u32` | `name_ref` | `String` ref (metric name). |
| `8` | 4 | `u32` | `description_ref` | `String` ref (`0` = empty). |
| `12` | 4 | `u32` | `unit_ref` | `String` ref (`0` = empty; UCUM unit). |
| `16` | 8 | `u64` | `start_time_unix_nano` | Optional per-instrument start time (`0` = inherit File Header `start_time_unix_nano`). |
| `24` | 1 | `u8` | `agg_kind` | `1=Gauge`, `2=Sum`, `3=ExplicitHistogram`, `4=ExponentialHistogram`, `5=Summary`. |
| `25` | 1 | `u8` | `temporality` | `0=UNSPECIFIED`, `1=DELTA`, `2=CUMULATIVE`. |
| `26` | 1 | `u8` | `agg_flags` | Bit 0 (`0x01`): `IS_MONOTONIC` (`Sum`); Bit 1 (`0x02`): `NO_MIN_MAX` (Histograms); Bits 2..7 = `0`. |
| `27` | 1 | `u8` | `reserved_0` | **MUST** be `0`. |
| `28` | 2 | `u16` | `allowed_attr_key_count` | Count of `u32` `String` refs in `allowed_attr_key_refs[]`. |
| `30` | 2 | `u16` | `metadata_attr_count` | Count of `TlvAttr` metadata entries. |

Followed immediately at payload offset `32` by **Aggregation-Specific Config**:
- `agg_kind == 1 (Gauge)` or `2 (Sum)`: `0 B`
- `agg_kind == 3 (ExplicitHistogram)`: `boundary_count: u16` (**MUST** be `<= 1024`), `reserved: u16 (0)`, `boundaries: [f64; boundary_count]` (strictly increasing, non-NaN)
- `agg_kind == 4 (ExponentialHistogram)`: `max_buckets: u32`, `max_scale: i32`, `zero_threshold: f64` (`16 B`)
- `agg_kind == 5 (Summary)`: `quantile_count: u16` (**MUST** be `<= 64`), `reserved: u16 (0)`, `quantiles: [f64; quantile_count]` (strictly increasing in `[0.0, 1.0]`)

Followed immediately by:
- `allowed_attr_key_refs: [u32; allowed_attr_key_count]` (`4 × allowed_attr_key_count` bytes)
- `metadata_attr_count` × `TlvAttr`

#### Kind `5` — `AttributeSet`

| Offset | Size | Type | Field | Normative Semantics |
| ---: | ---: | :--- | :--- | :--- |
| `0` | 2 | `u16` | `attr_count` | Number of attributes in this canonical set. |
| `2` | 2 | `u16` | `reserved` | **MUST** be `0`. |
| `4` | var | `TlvAttr[]` | `attributes` | `attr_count` × `TlvAttr`, unique keys, **SHOULD** be sorted ascending by resolved UTF-8 key bytes. |

---

## 10. Cross-Process Wakeup Protocol

All three lanes share the File Header CL2 wakeup fields (`wait_state` at offset `128`, `wake_epoch` at offset `132`).

### 10.1 Adaptive Spin + Linux Shared `futex` (Primary, `HAS_FUTEX_WAKEUP`)

#### Consumer Wait Path
1. **Adaptive Spin**: After draining all 3 lanes empty, spin for up to `500` iterations (`spin_loop()` / `PAUSE` / `YIELD`), checking for new data.
2. **Dekker Sleep Transition**:
   - Store `wait_state.store(1 /* SLEEPING */, SeqCst)`.
   - Re-check all active lanes (`SPSC tail != head` or `MPSC frame_len != 0`). If any data appeared, store `wait_state.store(0 /* RUNNING */, Relaxed)` and resume draining immediately.
3. **Kernel Sleep**: Invoke `syscall(SYS_futex, &wait_state, FUTEX_WAIT, 1, &timeout, NULL, 0)` **WITHOUT** `FUTEX_PRIVATE_FLAG` (so independent processes mapping the same file coordinate via `(inode, page_offset)`).
   - `timeout` **MUST** be bounded (RECOMMENDED **`250 ms`**) as a liveness safety net for producer death detection, file rotation, and collector shutdown.
4. On return (woken, `EAGAIN`, `EINTR`, or `ETIMEDOUT`), store `wait_state.store(0 /* RUNNING */, Relaxed)` and drain all lanes.

#### Producer Notify Path (Empty-Transition Guarded)
To avoid paying a serializing `SeqCst` fence (`~86 ns`) on every write during saturated bursts:
1. Only invoke `notify()` when the producer observes the ring transitioned from empty/near-empty (`occupied <= needed`) or once per flushed micro-batch.
2. Execute `fence(SeqCst)`.
3. If `wait_state.load(Relaxed) == 1 /* SLEEPING */`:
   - Increment `wake_epoch.fetch_add(1, Relaxed)`.
   - Attempt `wait_state.compare_exchange(1, 0, AcqRel, Relaxed)`: if it succeeds, invoke `syscall(SYS_futex, &wait_state, FUTEX_WAKE, 1, NULL, NULL, 0)` (without `FUTEX_PRIVATE_FLAG`).

### 10.2 Portable `AF_UNIX` `SOCK_DGRAM` Doorbell Fallback (`HAS_UDS_DOORBELL`)

For non-Linux OSes (macOS, BSD) or runtimes without direct `SYS_futex` downcalls:
- The collector binds a non-blocking `AF_UNIX` `SOCK_DGRAM` socket at `<mmap_path>.sock` (unlinking stale sockets on startup) and polls it alongside its drain loop with a `250 ms` timeout.
- When the producer's empty-transition guard fires and `wait_state.load(Relaxed) == 1`, it sends a 1-byte non-blocking datagram (`MSG_DONTWAIT`, ignoring `EAGAIN`/`ENOENT`/`ECONNREFUSED`) to `<mmap_path>.sock` and increments `wake_epoch`.

### 10.3 Configurable Producer Overflow Policies & Backpressure

Producers **MAY** be configured globally or per signal lane (`Metrics`, `Traces`, `Logs`) with one of four overflow policies trading telemetry completeness against application tail latency (see [ADR-010](../design/decisions/ADR-010-configurable-overflow-backpressure-and-shedding.md)):

| Policy | Environment Value | Behavior When Ring Is Full (or Above Watermark) |
| :--- | :--- | :--- |
| **Non-Blocking Tail-Drop** *(Default)* | `drop` | Immediately increments `dropped_frames`, `dropped_bytes`, `lane_dropped_frames` and returns `Full` (`0` stall). |
| **Bounded-Timeout Backpressure** | `block_timeout` | Wakes the collector and waits up to `overflow_timeout_ms` (default `2 ms`, `1..=60000`) for space to free; if the deadline expires or the collector is stale/dead, fails open to tail-drop. |
| **Lossless Blocking Backpressure** | `block` | Wakes the collector and waits until space frees (throttling application RPS to match collector drain rate), subject to the `overflow_dead_collector_ms` liveness watchdog (default `5000 ms` fail-open; explicit `0` = block indefinitely for batch/audit workloads). |
| **Adaptive Watermark Shedding** | `shed` *(or orthogonal `shed_watermark_pct`)* | At `fill_pct >= shed_watermark_pct` (default `75%`, `50..=95%`), proactively sheds telemetry matched by **user-configured** shedding rules (never assuming a fixed signal or severity hierarchy). Composes orthogonally with `drop`, `block_timeout`, or `block`. |

#### 10.3.1 Mandatory Backpressure Safety Invariants

Any producer implementing `block_timeout` or `block` **MUST** uphold all four invariants:

1. **Pre-Reservation Wait Only (MPSC Deadlock Prevention)**: When waiting on an MPSC shard, a producer **MUST** wait *before* committing a negative-length reservation (`frame_len = -aligned_len`). Holding an uncommitted reservation while blocked would stall the consumer and trigger spurious tombstone skips.
2. **Immediate Consumer Wakeup**: Before entering a backpressure wait loop, the producer **MUST** wake the collector (`notify()`, bypassing the empty-transition guard) and increment `backpressure_waits` (CL1 offset `104`, when enabled).
3. **Dead-Collector Fast-Fail**: When `overflow_dead_collector_ms > 0`, the producer **MUST** inspect `collector_pid` (offset `76`) and `collector_heartbeat_ns` (offset `80`) prior to sleeping. If `collector_pid == 0`, the collector PID is confirmed dead, or `(now_ns - collector_heartbeat_ns) > overflow_dead_collector_ms * 1_000_000`, the producer **MUST** fail open immediately to tail-drop.
4. **Shutdown & Cancellation Unblock**: Observing `producer_state >= DRAINING (2)` or caller context cancellation/thread interruption **MUST** exit the wait loop promptly and fail open to tail-drop.

#### 10.3.2 Consumer→Producer Backpressure Wakeup (`HAS_BACKPRESSURE_WAKEUP`, Bit `5`)

When `feature_flags` bit `5` (`0x0000_0020`) is set on Linux:

- **Producer Wait Path**:
  1. Perform a short adaptive spin (RECOMMENDED up to `64` `spin_loop`/`yield_now` iterations) re-checking `head.load(Acquire)`.
  2. Increment `producer_waiters.fetch_add(1, SeqCst)` (CL2 offset `136`).
  3. Snapshot `epoch = space_epoch.load(SeqCst)` (CL2 offset `140`).
  4. Re-check ring capacity (`head.load(Acquire)`). If space is now available, decrement `producer_waiters.fetch_sub(1, Release)` and retry the write.
  5. Otherwise invoke `syscall(SYS_futex, &space_epoch, FUTEX_WAIT, epoch, &timeout, NULL, 0)` **WITHOUT** `FUTEX_PRIVATE_FLAG`, clamping `timeout` to the remaining `overflow_timeout_ms` deadline (and `<= 10 ms` per wait slice in `block` mode so liveness and cancellation checks run promptly).
  6. On return, decrement `producer_waiters.fetch_sub(1, Release)` and loop.
- **Collector Space-Available Notify Path** *(Zero steady-state cost when `producer_waiters == 0`)*:
  1. After advancing one or more shard `head.store(new_head, Release)` cursors in a drain batch, execute `fence(SeqCst)` only when `HAS_BACKPRESSURE_WAKEUP` is set on the file.
  2. If `producer_waiters.load(Relaxed) > 0`:
     - Increment `space_epoch.fetch_add(1, Release)`.
     - Invoke `syscall(SYS_futex, &space_epoch, FUTEX_WAKE, INT_MAX, NULL, NULL, 0)` (without `FUTEX_PRIVATE_FLAG`).
- **Backward-Compatible Fallback (Bit `5` Unset or Non-Linux)**: Producers running `block_timeout` or `block` without `HAS_BACKPRESSURE_WAKEUP` use short adaptive spin followed by bounded sleep backoff (`100 µs → 250 µs → 500 µs → 1 ms`, clamped to remaining deadline and `<= 10 ms`) polling `head.load(Acquire)`.

#### 10.3.3 Configurable Adaptive Watermark Shedding Semantics

SDKs **MUST NOT** assume a fixed global importance order across signals or severities (for example, `INFO`-level audit logs or head-sampled traces may be strictly higher priority than metrics in many workloads). When `shed_watermark_pct > 0`:
- Producers estimate fill ratio via `(local_tail - cached_head) / capacity` (refreshing `cached_head` only when the estimate meets or exceeds the watermark).
- Once `fill_pct >= shed_watermark_pct`, shedding is governed strictly by **user-configured rules**:
  - **Logs**: Shed only records matching the configured policy (e.g., `severity_number < shed_min_log_severity` when configured, excluding records matched by an exemption/classifier rule or routed to a dedicated `Critical` `.otlp` file).
  - **Traces**:
    - *Head-sampled workloads*: SDKs **SHOULD** allow preserving `TraceFlags::SAMPLED` spans (or routing them to a `Critical` `.otlp` file) so sampled traces are never partially dropped.
    - *Tail-sampled workloads*: To avoid emitting broken/partial traces that corrupt downstream tail sampling, trace shedding **MUST** hash `trace_id` deterministically (`hash(trace_id) mod 10000 < floor(shed_trace_sample_rate * 10000)`) so either **100%** of a trace's spans are emitted or **100%** are shed cleanly. When a span is shed at `SpanStart`, mark the SDK span handle as shed so subsequent `AddEvent`/`SetStatus`/`SpanEnd` frames for that span are suppressed cleanly.
  - **Metrics**: Retain counter/histogram observations unless explicitly configured otherwise; SDKs **MAY** omit optional exemplars above the watermark.
- Every shed event **MUST** increment `dropped_frames`, `lane_dropped_frames`, and (when enabled) `shed_frames` (CL1 offset `112`).

### 10.4 Multi-File Priority Channels & Collector-Side Fair Priority Queuing

Because per-thread SPSC shards are strictly single-producer (`owner_tid`), sharing a single SPSC shard across multiple worker threads by priority is unsafe without locks. Instead, OTLP-MMAP provides **Multi-File Priority Channels** (`HAS_FILE_PRIORITY`, bit `6`) so a single application pod can open multiple isolated `.otlp` files inside its `/otlp/export/` directory (e.g., `audit.otlp` alongside `app.otlp`) with **independent rings, independent dictionary budgets, independent overflow policies, and independent collector reader threads**:

1. **Per-File Priority & Policy Metadata (`HAS_FILE_PRIORITY`, Offset `60..64`)**:
   - Byte `60` (`file_priority`): `0 = Normal` (default / v2.0), `1 = Critical` (P0 — e.g., audit logs, head-sampled traces, SLO metrics), `2 = High` (P1), `3 = BestEffort` (P3 — e.g., verbose access/debug logs).
   - Byte `61` (`file_policy_flags`): Bit `0` (`0x01`, `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK`) requests that the collector apply per-file `ExportBackpressure::Block` on *this* file even when the collector's global `--export-backpressure` default is `drop` — allowing `audit.otlp` to hard-block end-to-end with `0%` loss while `app.otlp` continues to shed or tail-drop freely.
2. **Inter-Pod Fairness + Intra-Pod Strict Priority (`FairExportHub`, Threat `R-12`)**:
   - In multi-pod DaemonSet mode (`--watch-subdirs`), the collector **MUST** round-robin fairly across **pod subdirectories** first, and within each pod's turn drain its highest-priority non-empty file strictly ahead of lower-priority sibling files (`Critical → High → Normal → BestEffort`).
   - This guarantees that a pod's `Critical` file (e.g., `audit.otlp`) is never starved by its own `Normal` flood (`app.otlp`), while preventing a compromised pod from starving sibling pods on the same node by marking a flooding file `Critical`. Single-tenant deployments **MAY** opt into cross-pod global priority (`--file-priority-scope=global`).
3. **Configurable Intra-File Signal Priority (`--priority-signals`)**:
   - Collectors **MAY** expose `--priority-signals` (comma-separated subset of `metrics,traces,logs`; **default empty** so no signal hierarchy is assumed) to reserve a dedicated priority slot inside a single file's bounded export queue for the operator-chosen signal(s).
4. **Configurable Per-File Export Backpressure (`--export-backpressure = drop | block`)**:
   - In `drop` mode (default), full per-file export queues drop excess batches non-blocking (unless the file explicitly sets `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK`) and emit queue-drop metrics/logs.
   - In `block` mode, a full per-file export queue pauses **only that file's drain worker** (never affecting sibling files or sibling pods), keeping `collector_heartbeat_ns` fresh while propagating backpressure cleanly back into that file's mmap ring where the producer's configured Section 10.3 policy governs dropping, shedding, or throttling.

---

## 11. File Sizing, Cache Utilization & Outage-Survival Formulas

### 11.1 Outage-Survival Formula

During a collector crash, restart, or downstream stall, the duration $T_{\text{survive}}$ (seconds) a lane absorbs telemetry before dropping is:

$$T_{\text{survive}} = \frac{C_{\text{lane}} \times U_{\text{ring}}}{R_{\text{events/s}} \times S_{\text{effective\_wire\_bytes}}}$$

where:
- $C_{\text{lane}} = (\texttt{num\_spsc\_shards} \times \texttt{spsc\_shard\_capacity}) + \texttt{mpsc\_capacity}$
- $U_{\text{ring}} \approx 0.85\text{--}0.95$ (byte-stream utilization vs `0.10–0.50` for v1 fixed 512 B slots)
- $S_{\text{effective\_wire\_bytes}}$ = average framed bytes per event (`~18–22 B` for Columnar SoA + `attr_set_ref`, `~53 B` for Columnar SoA inline 4-attr Metrics, `~88 B` for SpanEvent, `~173 B` for crash-immediate LogEvent).

### 11.2 Active Working Set vs Total Ring Capacity

In a byte-stream ring, the **healthy steady-state working set** (bytes between `head` and `tail`) is typically `4–32 KiB` per active shard — staying 100% resident in L1d/L2 CPU cache regardless of whether the backing ring is `64 KiB` or `4 MiB`. The remaining ring capacity is only paged in during collector outages, decoupling L2 hot-path speed from multi-second crash survival.

### 11.3 Recommended Deployment Presets

*(Outage survival assumes a 60% Metrics [4-attr SoA inline] / 30% SpanEvents [`0x01`] / 10% Logs [`0x01`] workload; using `AttributeSet` extends Metric survival by ~2.4×.)*

| Preset | Total Ring Budget (+ Dict Cap) | `S` (SPSC/lane) | Metrics Lane | Traces Lane | Logs Lane | Survival @ 10k ev/s | Survival @ 100k ev/s |
| :--- | :--- | ---: | :--- | :--- | :--- | ---: | ---: |
| **Edge / Light (`2 MiB`)** | `2 MiB` (+ `8 MiB` dict) | `0` *(Pure MPSC)* | `512 KiB` MPSC | `1 MiB` MPSC | `512 KiB` MPSC | ~2.5 s | ~250 ms |
| **Standard (`8 MiB`, Default)** | `8 MiB` (+ `32 MiB` dict) | `4` | `4×256 KiB + 1 MiB` (`2 MiB`) | `4×512 KiB + 2 MiB` (`4 MiB`) | `4×256 KiB + 1 MiB` (`2 MiB`) | ~10–14 s | ~1.0–1.4 s |
| **High-Throughput (`32 MiB`)** | `32 MiB` (+ `64 MiB` dict) | `8` | `8×512 KiB + 4 MiB` (`8 MiB`) | `8×1 MiB + 8 MiB` (`16 MiB`) | `8×512 KiB + 4 MiB` (`8 MiB`) | ~42–56 s | ~4.2–5.6 s |
| **Extreme (`128 MiB`)** | `128 MiB` (+ `128 MiB` dict) | `16` | `16×1 MiB + 16 MiB` (`32 MiB`) | `16×2 MiB + 32 MiB` (`64 MiB`) | `16×1 MiB + 16 MiB` (`32 MiB`) | ~3+ min | ~17–22 s |

---

## 12. Implementation Compliance Checklist

An implementation is **OTLP-MMAP v2 Compliant** if and only if it satisfies every applicable item below:

- [ ] **Header & Init Handshake**: Validates/writes `magic = b"OTLPMMP2"`, `version = 2`, little-endian fields, `lane_dir_offset = 256`, 64-byte alignment of all shards/dict, and `producer_state` `INIT (0) -> ACTIVE (1)` Release/Acquire handshake.
- [ ] **Signal-Isolated Lanes**: Routes Metrics (`1`), Traces (`2`), and Logs (`3`) to their respective lanes; enforces `max_frame_size <= min_cap / 8` and never spills oversized frames to the dictionary.
- [ ] **Hybrid Ring & `S = 0` Mode**: Supports `num_spsc_shards == 0` (pure Aeron MPSC) and `num_spsc_shards in 1..=63` (SPSC shards + MPSC overflow spill). MPSC implements 2-phase negative-length reservation, overflow-safe capacity check (`cur + needed > cached_head + cap`), tombstone recovery, and consumer L1-hot batch zeroing prior to `head.store(Release)`.
- [ ] **Dictionary v2 Pure Binary**: Implements all 5 entry kinds (`1=String`, `2=Resource`, `3=InstrumentationScope`, `4=MetricRef` with all 5 aggregation kinds, `5=AttributeSet`), 8-byte alignment, offset `0 = empty`, first entry at offset `64`, and zero protobuf dependency on the mmap wire.
- [ ] **Codec `0x01`**: Implements `Measurement` (with optional `attr_set_ref` and `SpanContext`, without `start_time_unix_nano`), all 7 `SpanEvent` kinds, and `LogEvent` (with recursive `AnyValue` depth cap `64`).
- [ ] **Codec `0x02`** *(required for collectors; optional for minimal SDKs)*: Implements 32 B Batch Header, natural column alignment, CSR attribute validation (monotonic offsets, bounds checks, single-pass UTF-8 validation on `string_arena`), and `row_count <= 256`, `total_attrs <= 4096`, `frame_len <= 8192`.
- [ ] **Wakeup Protocol**: Implements empty-transition-guarded `wait_state` wakeup (`FUTEX_WAIT`/`FUTEX_WAKE` without `FUTEX_PRIVATE_FLAG` on Linux with `<= 250 ms` timeout, and/or `AF_UNIX` `SOCK_DGRAM` doorbell fallback).
- [ ] **Configurable Overflow & Backpressure** *(optional extension, `HAS_BACKPRESSURE_WAKEUP`)*: If implementing `block_timeout`, `block`, or `shed` (Section 10.3), upholds pre-reservation MPSC wait ordering, dead-collector `collector_heartbeat_ns` fast-fail, shutdown unblock, and accurate `dropped_frames` / `lane_dropped_frames` / `shed_frames` accounting.
- [ ] **Conformance Vectors**: Passes byte-for-byte encode and decode verification against every vector in [`CONFORMANCE_VECTORS.md`](./CONFORMANCE_VECTORS.md) and zero-panic truncation/fuzz sweeps.
