# Python Gunicorn & Prefork Multi-Worker Exploration

- **Status**: Prototype Implemented & Analyzed
- **Scope**: `otlp-mmap-core` (Rust), `otlp-mmap-pybindings` (PyO3), `sdk/python` (`otlp_mmap_sdk`), `otlp-mmap-collector` operational guidance
- **Related**: [`design/THREAT_MODEL.md`](THREAT_MODEL.md) (`P-04`, `R-03`, `R-08`, `R-09`, `R-15`), [`docs/sdks/python.md`](../docs/sdks/python.md), [`docs/configuration-and-tuning.md`](../docs/configuration-and-tuning.md)

---

## 1. Problem Statement

Python web services in production overwhelmingly deploy behind prefork multi-worker process managers (Gunicorn, uWSGI, Celery prefork), typically in one of two modes:

1. **Non-preload (`gunicorn -w 8 app:app`)**: Each worker imports the app independently after `os.fork()`. Without per-worker path derivation, all `N` workers pass the same `OTLP_MMAP_FILE` path (e.g., `/otlp/export/python.otlp`). Because `otlp-mmap-core` creates files via atomic `rename()` (`R-10`), each booting worker overwrites the directory entry of the previous worker; `otlp-mmap-collector` rotates to the newest `file_generation` and detaches from the prior `N - 1` workers, causing silent `(N - 1)/N` telemetry loss.
2. **Preload (`gunicorn --preload -w 8 app:app`)**: The Gunicorn master imports `app:app` *before* calling `os.fork()` to share memory via copy-on-write. Module-level `OtlpMmapSdk`, `MmapTracer`, `MmapMeter`, `MmapLogger`, instruments (`MmapCounter`, `MmapHistogram`, etc.), and pre-bound `AttributeSet` references are initialized in the master process and inherited by every forked worker.
   - Under baseline `P-04` protection (`_FORK_EPOCH` / `creator_pid`), forked children safely degrade to no-ops (`is_shutdown == True`) rather than corrupting the parent's rings—meaning **100% of worker telemetry is dropped** unless the user manually re-initializes the SDK and every cached tracer/meter/instrument/logger inside `post_fork`.

---

## 2. Why Sharing a Single `.otlp` File Across Forked Workers Is Unsafe

Sharing one `.otlp` file across `N` forked processes violates six foundational OTLP-MMAP v2 protocol and runtime invariants:

| Protocol / Runtime Mechanism | What Breaks Under Multi-Process Sharing |
| :--- | :--- |
| **`FileHeader.producer_pid` (offset 56)** | `MmapReader` tracks a single OS PID via `kill(pid, 0)` (`file.rs:1194-1196, 1294-1299`). Under `--preload`, `producer_pid` is the Gunicorn master: a `SIGKILL`ed worker never triggers immediate dead-producer salvage/tombstone recovery while the master is alive, whereas a master zero-downtime reload (`USR2`) makes the collector treat the file as dead while old workers are still draining. |
| **`producer_state` lifecycle (`INIT -> ACTIVE -> DRAINING -> CLOSED`, offset 72)** | File-global state. When *any* single worker recycles (`--max-requests`) or exits gracefully (`worker_exit`), `shutdown()` sets `CLOSED (3)`. The collector (`pipeline.rs:1315-1319`) drains, detaches, and records `(path, file_generation)` in `completed_generations`, permanently black-holing the remaining `N - 1` live workers. |
| **SPSC shard ownership (`SpscProducer`, `ring.rs:39-75`)** | `SpscProducer` keeps process-private `local_tail` and writes with zero CAS. Across `os.fork()`, every child inherits the exact same `(shard_idx, local_tail)` in `MetricsBatchState` and `TL_STATE`. Concurrent writes immediately overwrite envelopes and trigger `R-09` fatal `ProtocolError` file quarantine. |
| **Dictionary v2 `write_lock` & `ftruncate` remap (`dict.rs:269-354`)** | `DictionaryWriter` spins on shared `DICT_WRITE_LOCK_OFF` without a cross-process crash recovery mechanism: a worker killed by Gunicorn timeout (`SIGKILL`) or OOM while interning a string permanently deadlocks all sibling workers. Worse, process-local `string_cache` and `RwLock<ShmMapping>` remaps diverge across processes, duplicating entries and risking OOB/stale mappings. |
| **Inherited Rust & Python mutexes + dead threads** | `MmapWriter` spawns a 2 ms Rust `flush_thread` (and `MmapMeterProvider` may spawn `otlp-mmap-async-metrics`). POSIX `fork()` copies only the calling thread; any `parking_lot::Mutex` or `threading.Lock` held by another thread at fork time is permanently locked in the child (instant deadlock). |
| **`file_generation` & cumulative metric reset semantics** | `otlp-mmap-collector` anchors `MetricStorage` cumulative state and `start_time_unix_nano` per `(path, file_generation)`. A recycled worker resetting its counters inside a shared file produces non-monotonic drops/resets for other workers' series, and identical `Resource` attributes across workers cause duplicate-series collisions in downstream Prometheus/OTLP backends. |

**Conclusion**: **One `.otlp` file per worker process** is the only protocol-sound architecture. Each worker gets its own `producer_pid`, `file_generation`, `start_time_unix_nano`, `PRODUCER_STATE` lifecycle, Dictionary v2, and `process.pid` Resource attribute.

---

## 3. Additional Fork-Safety Bugs Discovered During Exploration

Auditing the native Rust path during this exploration uncovered **two subtle fork-safety bugs** even under the existing `P-04` protection:

1. **`SpscShardLease::drop` Parent Shared-Memory Corruption (`rust/crates/otlp-mmap-core/src/file.rs`)**:
   - `WriterInner::shutdown_internal()` already guarded against `std::process::id() != self.creator_pid`, returning early without calling `mark_draining()` or `close()`.
   - However, when a forked child subsequently dropped or garbage-collected the inherited `MmapWriter` (e.g., on normal `sys.exit(0)` or when replacing `self._writer` during reopen), Rust ran field destructors on `metrics_batch` and `tl_leases`, invoking `SpscShardLease::drop`.
   - `SpscShardLease::drop` did **not** check `creator_pid` and unconditionally wrote `owner_tid = 0` and `claimed_spsc_mask &= !(1 << shard_idx)` into the **parent's `MAP_SHARED` memory**, allowing another parent thread to steal an actively owned SPSC shard.
   - **Fix**: Added `creator_pid: u32` to `SpscShardLease` and guarded `SpscShardLease::drop` to return immediately when `std::process::id() != self.creator_pid`.
2. **Duplicated Trace/Span ID PRNG Across Forked Workers (`rust/crates/otlp-mmap-pybindings/src/writer.rs`)**:
   - `TL_STANDALONE_RNG` is a thread-local xorshift64* PRNG seeded lazily once per thread. If the master process generated even a single span/trace ID before `os.fork()`, every forked worker inherited the identical PRNG state and generated **100% colliding `trace_id` and `span_id` sequences**.
   - **Fix**: Updated `bump_fork_epoch()` (called automatically via `os.register_at_fork(after_in_child=...)`) to re-seed `TL_STANDALONE_RNG` with the child's new PID + fork epoch and clear inherited `TL_STATE` entries.

---

## 4. Architecture & Prototype Design

The prototype preserves `P-04` (`fork_strategy="noop"`) as the safe default while cleanly supporting **all three** real-world Gunicorn deployment patterns:

### 4.1 Per-Worker Path Naming & Resource Disambiguation

- `derive_worker_path(base_path, pid=None, *, worker_id=None)`:
  - Template form: `/otlp/export/api-{pid}.otlp` (or `{worker_id}`) substitutes placeholders directly.
  - Plain path form: `/otlp/export/api.otlp` → `/otlp/export/api.pid-<pid>.otlp` (replacing any existing `.pid-<old>` suffix so double-forking never chains suffixes).
- Setting `per_pid_path=True` (or `OTLP_MMAP_PER_PID_PATH=1`) or embedding `{pid}` in `path` gives non-preload workers automatic PID-scoped filenames with zero code changes.
- Reopened worker files automatically inject `"process.pid": os.getpid()` into the worker's `Resource` attributes (plus `"gunicorn.worker.age"` when invoked via Gunicorn `post_fork`), preventing cumulative metric series collisions across sibling workers in downstream backends.

### 4.2 Transparent Epoch-Based Re-Registration (`fork_strategy="reopen_per_pid"` & `reopen_after_fork()`)

- `OtlpMmapClient` tracks a monotonic `writer_epoch` and registers a POSIX-safe `os.register_at_fork(before=..., after_in_parent=..., after_in_child=...)` hook that resets inherited Python `threading.Lock` instances in the single-threaded child before user threads start.
- Pre-fork `MmapTracer`, `MmapLogger`, `MmapMeter`, all sync/async metric instruments (`_BoundMetricBase`), and `BoundAttributeSet(int)` compare `self._writer_epoch == client.writer_epoch` on the hot path (2 integer/bool checks, zero lock overhead in steady state).
- After `reopen_after_fork()` (either eager in Gunicorn `post_fork` or lazy on first write under `fork_strategy="reopen_per_pid"`):
  - Each pre-fork tracer, logger, meter, and instrument lazily re-registers its scope / `MetricRef` into the child's fresh Dictionary v2 **once** on first use.
  - Pre-fork `BoundAttributeSet` references (returned by `counter.bind()` / `client.intern_attribute_set()`) transparently re-intern into the child's Dictionary v2 on first bound write; stale raw parent integers are never passed into the child's file.
  - Pre-fork in-flight `MmapSpan` instances check `_writer_epoch` and safely no-op in children instead of emitting orphan `EndSpan` frames.
  - `MmapMeterProvider` restarts its periodic async metric collector thread (`async_collect_interval_secs`) inside the reopened child.
  - Unreopened fork children calling `shutdown()` never lazily create a file just to close it, and clients shut down *before* fork stay shut down in children.

### 4.3 Gunicorn Hook Module (`otlp_mmap_sdk.gunicorn`)

Zero external dependency on `gunicorn` (duck-typed `server`/`worker` objects). Supports drop-in `gunicorn.conf.py` usage:

```python
# Pattern 1 (Recommended — Non-preload, avoids multi-threaded fork warning in Python 3.12+):
# gunicorn.conf.py
from otlp_mmap_sdk.gunicorn import bind_gunicorn_hooks

bind_gunicorn_hooks(
    globals(),
    base_path="/otlp/export/my-api.otlp",
    preset="edge",
    orphan_min_age_secs=30.0,
)
```

```python
# Pattern 2 (--preload with explicit hooks while keeping P-04 noop default elsewhere):
# app.py (preloaded in master; fork_strategy stays default "noop")
sdk = OtlpMmapSdk("/otlp/export/my-api.otlp", service_name="my-api", preset="edge")

# gunicorn.conf.py
from otlp_mmap_sdk.gunicorn import child_exit, on_exit, post_fork, worker_exit
```

```python
# Pattern 3 (--preload zero-boilerplate lazy reopen via env or kwarg):
# OTLP_MMAP_FORK_STRATEGY=reopen_per_pid (or fork_strategy="reopen_per_pid")
sdk = OtlpMmapSdk(
    "/otlp/export/my-api.otlp",
    service_name="my-api",
    preset="edge",
    fork_strategy="reopen_per_pid",
)
```

> **Note on Python 3.12+ Multi-Threaded `os.fork()` Warning**: Because `MmapWriter` spawns a 2 ms Rust metrics flush thread (when `use_columnar_metrics=True`) and `MmapMeterProvider` may spawn a Python async collection thread, **non-preload Gunicorn** (Pattern 1) is the cleanest production recommendation—the master never spawns SDK threads before `fork()`. When `--preload` is required (e.g., CoW-sharing large ML weights or Django imports), Patterns 2 and 3 work safely without deadlocks or parent ring corruption.

---

## 5. Operational Tradeoffs & Capacity Planning

### 5.1 Memory Footprint (`N` Workers × Preset RAM)

A typical Gunicorn `sync`, `gevent`, or `uvicorn` worker runs **1 OS thread** (and `gthread` typically runs 2–4 threads). In `Standard` (`8 MiB`), 4 SPSC shards are allocated per lane across 3 lanes—leaving 3 of 4 SPSC shards idle per single-threaded worker (~4 MiB wasted tmpfs RAM per worker). With `Edge` (`2 MiB`, `S = 0` pure MPSC), single-threaded MPSC is uncontended and cuts tmpfs ring memory by **4×**:

| Gunicorn Workers (`N`) | `Edge` (`2 MiB` ring, `8 MiB` dict cap) Base Rings | Recommended `tmpfs` `sizeLimit` (`Edge`) | `Standard` (`8 MiB` ring, `32 MiB` dict cap) Base Rings | Recommended `tmpfs` `sizeLimit` (`Standard`) |
| :--- | :--- | :--- | :--- | :--- |
| **2** | 4 MiB | `16Mi` – `32Mi` | 16 MiB | `64Mi` |
| **4** | 8 MiB | `32Mi` | 32 MiB | `128Mi` |
| **8** | 16 MiB | `64Mi` | 64 MiB | `256Mi` |
| **16** | 32 MiB | `128Mi` | 128 MiB | `512Mi` |

*Sizing rule of thumb*: Allocate at least `2 × N × ring_size + dictionary headroom` to absorb `--max-requests` rolling recycle overlap before stale files pass their collector drain grace window. **Recommend `preset="edge"` as the default for Gunicorn sync/async workers**, and `preset="standard"` only for heavily multi-threaded `gthread` workers (`--threads >= 4`).

### 5.2 Collector `--max-files-per-subdir` (Default = `4`!) & `max_active_files` (`128`)

- **Sidecar mode** (`--dir /otlp/export`, `--watch-subdirs=false`): Files live directly in the root watched directory and are bounded only by `max_active_files` (`128` by default). Up to ~60 Gunicorn workers (with 2× recycle headroom) work with zero collector flag changes.
- **Per-Node DaemonSet + CSI Driver mode** (`--dir /otlp/pods --watch-subdirs=true`): **Critical operational gotcha!**
  - `discover_candidate_paths()` (`rust/crates/otlp-mmap-collector/src/pipeline.rs:571-580`) sorts each pod subdirectory lexicographically and **truncates at `--max-files-per-subdir` (default `4`)** *before* filtering out already-completed generations.
  - With **8 Gunicorn workers** under default `--max-files-per-subdir=4`, workers 5..8 are **silently ignored** (and worse, after 4 `--max-requests` recycles without cleanup, stale closed files can occupy all 4 lexicographical slots and **starve 100% of live workers**!).
  - **Operator mitigation today**: Set `OTLP_MMAP_MAX_FILES_PER_SUBDIR` (Helm `collector.maxFilesPerSubdir`) to at least `2 × gunicorn_workers + 2` (e.g., `20` for 8-worker pods) and enable `child_exit` stale-file cleanup. Also account for node-wide `max_active_files = 128` (16 pods × 8 workers = 128 active files on one node).

### 5.3 Worker Recycling (`--max-requests`) & Crash (`SIGKILL`) Orphan Cleanup

- Workers **must not** `unlink()` their own `.otlp` file immediately inside `worker_exit`: if a short-lived worker exits faster than `otlp-mmap-collector`'s 100 ms discovery poll, unlinking immediately causes 100% loss of that worker's telemetry.
- Instead, `otlp_mmap_sdk.gunicorn.cleanup_stale_worker_files()` (invoked automatically in the Gunicorn master's `child_exit` and `on_exit` hooks) enforces two safe reclamation gates after verifying `lstat`/`fstat` regular file (`O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC`, `R-03`/`P-03`), `OTLPMMP2` v2 header magic + matching `producer_pid`, and `os.kill(pid, 0) == ESRCH`:
  1. **Fast reclaim after graceful recycle (`closed_grace_secs = 5.0`)**: Unlink if `producer_state == CLOSED (3)` **and** `collector_heartbeat_ns > 0` (collector has already attached) **and** file `mtime` age >= 5 s.
  2. **Orphan / `SIGKILL` / dead-collector fallback (`min_age_secs = 30.0`)**: Unlink any dead-PID `.otlp` file older than 30 s so repeated `SIGKILL` worker timeouts or an absent collector can never exhaust `tmpfs` (`ENOSPC`).
  3. **Companion socket cleanup (`R-15`)**: Also unlinks `<file>.sock` *only* when `lstat` confirms `S_ISSOCK`.

---

## 6. Recommended Follow-Ups & Open Questions

1. **Collector Improvement (High Priority for DaemonSet + CSI + Gunicorn)**:
   - In `rust/crates/otlp-mmap-collector/src/pipeline.rs`, `discover_candidate_paths()` should ignore paths whose `(path, generation)` is already in `completed_generations` *before* applying `sub_files.truncate(max_files_per_subdir)` (and optionally support `--gc-closed-files-after-secs` so the collector itself can reclaim drained, closed, dead-PID `.otlp` files when apps don't run `child_exit`).
2. **Optional `defer_open=True` for `--preload` Master Zero-Overhead**:
   - Under `--preload`, the master currently opens a master `.otlp` file (consuming 1 file slot + 2 MiB tmpfs and spawning the Rust `flush_thread` before `fork()`). A future `defer_open=True` option on `OtlpMmapSdk` could keep the master completely file-less and thread-less until the first post-fork `reopen_after_fork()` / telemetry write, eliminating both the Python 3.12+ multi-threaded `fork()` `DeprecationWarning` and the idle master file.
3. **Gunicorn Benchmark / Demo Variant**:
   - `demos/vs-pure-sdk/python-server/` currently runs Waitress (`threads=8`). Adding a Gunicorn (`--workers 4 --preload` vs non-preload) benchmark profile would quantify pure-OTel vs OTLP-MMAP multi-worker memory and latency overhead (especially comparing `N` gRPC channels + `N` protobuf serializers vs `N` 2 MiB `edge` mmap files).
4. **Other Prefork Frameworks (`uWSGI`, `Celery`)**:
   - `fork_strategy="reopen_per_pid"` and `reopen_after_fork()` / `cleanup_stale_worker_files()` are framework-agnostic and immediately reusable for uWSGI (`@postfork`) and Celery (`worker_process_init` / `worker_process_shutdown`) thin wrappers if demand arises.
