#![deny(unsafe_code)]

use crate::dict::{DictionaryReader, DictionaryWriter, init_dict_header};
use crate::error::{CoreError, ProtocolError, RingWriteError};
use crate::layout::{
    CodecId, FILE_HEADER_SIZE, FIRST_LANE_OFFSET, FileConfig, FileHeader, LANE_DESCRIPTOR_SIZE,
    LANE_DIR_OFFSET, LaneDescriptor, MAGIC, MAX_FILE_SIZE, NUM_LANES, PROTOCOL_VERSION,
    ProducerState, SignalKind, feature_flags, validate_file_regions,
};
use crate::ring::{MpscConsumer, MpscProducer, SpscConsumer, SpscProducer, init_mpsc_header};
use crate::shm::{ShmMapping, current_tid, is_pid_alive, now_unix_nanos, random_file_generation};
use crate::wakeup::{ConsumerWakeup, ProducerWakeup};
use parking_lot::Mutex;
use std::fs::{DirBuilder, OpenOptions};
use std::io;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static TMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// RAII cleanup guard that removes an unrenamed temporary `.otlp` file on error.
struct TempFileGuard {
    path: Option<PathBuf>,
}

impl TempFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(ref p) = self.path {
            let _ = std::fs::remove_file(p);
        }
    }
}

// FileHeader CL1 offsets
const HDR_PRODUCER_HEARTBEAT_OFF: usize = 64;
const HDR_PRODUCER_STATE_OFF: usize = 72;
const HDR_COLLECTOR_PID_OFF: usize = 76;
const HDR_COLLECTOR_HEARTBEAT_OFF: usize = 80;
const HDR_DROPPED_FRAMES_OFF: usize = 88;
const HDR_DROPPED_BYTES_OFF: usize = 96;
const HDR_BACKPRESSURE_WAITS_OFF: usize = 104;
const HDR_SHED_FRAMES_OFF: usize = 112;

// LaneDescriptor atomic offsets relative to lane descriptor start
const LANE_CLAIMED_MASK_OFF: usize = 48;
const LANE_DROPPED_FRAMES_OFF: usize = 56;

/// Producer behavior when both SPSC and MPSC overflow shards are full (ADR-010, ADR-015, Spec Section 10.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OverflowMode {
    /// Immediate non-blocking drop-newest / tail-drop (`0 ns` stall).
    #[default]
    Drop,
    /// Wake collector and wait up to `timeout_ms` before failing open to drop.
    BlockTimeout,
    /// Wait until collector frees ring space (subject to dead-collector watchdog).
    Block,
}

impl OverflowMode {
    /// Parses `drop`, `block_timeout` (or `block-timeout`), or `block`.
    pub fn parse_policy(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "drop" => Some(Self::Drop),
            "block_timeout" | "block-timeout" | "timeout" => Some(Self::BlockTimeout),
            "block" => Some(Self::Block),
            _ => None,
        }
    }

    /// Canonical lowercase string representation.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Drop => "drop",
            Self::BlockTimeout => "block_timeout",
            Self::Block => "block",
        }
    }
}

/// Named producer overflow profiles (ADR-015).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OverflowProfile {
    /// Default production profile: `block_timeout` (`2 ms`) on Metrics and Traces,
    /// `drop` on Logs (`overwrite` planned for `v0.4.0` seqlocked SPSC chunks).
    #[default]
    Production,
    /// Lossless profile: `block` on all 3 lanes, still guarded by `dead_collector_ms`
    /// watchdog unless explicitly configured to `0`.
    Critical,
}

impl OverflowProfile {
    /// Parses `production` (or `prod`) or `critical`.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "production" | "prod" => Some(Self::Production),
            "critical" => Some(Self::Critical),
            _ => None,
        }
    }

    /// Canonical lowercase string representation.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Production => "production",
            Self::Critical => "critical",
        }
    }
}

/// Configurable producer overflow and backpressure settings (ADR-010, ADR-015).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OverflowConfig {
    /// Overflow mode per lane: `[Metrics, Traces, Logs]`.
    pub lane_modes: [OverflowMode; NUM_LANES],
    /// Maximum per-write wait duration in `BlockTimeout` mode (`1..=60000`, default `2 ms`).
    pub timeout_ms: u64,
    /// Stale `collector_heartbeat_ns` threshold after which blocking fails open (`0` = block forever, default `5000 ms`).
    pub dead_collector_ms: u64,
}

impl Default for OverflowConfig {
    fn default() -> Self {
        Self::production()
    }
}

impl OverflowConfig {
    /// Default `Production` profile (ADR-015):
    /// - Metrics: `BlockTimeout` (`2 ms`, `dead_collector_ms = 5000`)
    /// - Traces: `BlockTimeout` (`2 ms`, `dead_collector_ms = 5000`)
    /// - Logs: `Drop` (in `v0.3.0`; seqlocked SPSC chunk `overwrite` in `v0.4.0`)
    pub fn production() -> Self {
        Self {
            lane_modes: [
                OverflowMode::BlockTimeout,
                OverflowMode::BlockTimeout,
                OverflowMode::Drop,
            ],
            timeout_ms: 2,
            dead_collector_ms: 5000,
        }
    }

    /// `Critical` profile (ADR-015): `Block` on all 3 lanes (`metrics`, `traces`, `logs`),
    /// guarded by `dead_collector_ms = 5000` unless explicitly set to `0`.
    pub fn critical() -> Self {
        Self {
            lane_modes: [OverflowMode::Block; NUM_LANES],
            timeout_ms: 2,
            dead_collector_ms: 5000,
        }
    }

    /// Explicit ultra-low-latency opt-in: `Drop` on all 3 lanes (`0 ns` stall).
    pub fn drop_all() -> Self {
        Self {
            lane_modes: [OverflowMode::Drop; NUM_LANES],
            timeout_ms: 2,
            dead_collector_ms: 5000,
        }
    }

    /// Builds an `OverflowConfig` from a named [`OverflowProfile`].
    pub fn from_profile(profile: OverflowProfile) -> Self {
        match profile {
            OverflowProfile::Production => Self::production(),
            OverflowProfile::Critical => Self::critical(),
        }
    }

    /// Builds an `OverflowConfig` applying the same `mode` to all 3 lanes.
    pub fn uniform(mode: OverflowMode) -> Self {
        Self {
            lane_modes: [mode; NUM_LANES],
            ..Self::production()
        }
    }

    /// Loads configuration from ADR-015 / ADR-010 environment variables using `get_var`:
    /// 1. Starts from [`OverflowConfig::production()`]
    /// 2. `OTLP_MMAP_OVERFLOW_PROFILE` (`production` | `critical`)
    /// 3. `OTLP_MMAP_OVERFLOW_POLICY` (`drop` | `block_timeout` | `block`)
    /// 4. `OTLP_MMAP_{METRICS,TRACES,LOGS}_OVERFLOW_POLICY`
    /// 5. `OTLP_MMAP_OVERFLOW_TIMEOUT_MS` (`1..=60000`)
    /// 6. `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS` (`0` or `100..=300000`)
    pub fn from_env_with<F>(mut get_var: F) -> Self
    where
        F: FnMut(&str) -> Option<String>,
    {
        let mut cfg = Self::production();
        if let Some(raw) = get_var("OTLP_MMAP_OVERFLOW_PROFILE")
            && let Some(profile) = OverflowProfile::parse(&raw)
        {
            cfg = Self::from_profile(profile);
        }
        if let Some(raw) = get_var("OTLP_MMAP_OVERFLOW_POLICY")
            && let Some(mode) = OverflowMode::parse_policy(&raw)
        {
            cfg.lane_modes = [mode; NUM_LANES];
        }
        for (idx, var) in [
            (0, "OTLP_MMAP_METRICS_OVERFLOW_POLICY"),
            (1, "OTLP_MMAP_TRACES_OVERFLOW_POLICY"),
            (2, "OTLP_MMAP_LOGS_OVERFLOW_POLICY"),
        ] {
            if let Some(raw) = get_var(var)
                && let Some(mode) = OverflowMode::parse_policy(&raw)
            {
                cfg.lane_modes[idx] = mode;
            }
        }
        if let Some(raw) = get_var("OTLP_MMAP_OVERFLOW_TIMEOUT_MS")
            && let Ok(v) = raw.trim().parse::<u64>()
        {
            cfg.timeout_ms = v.clamp(1, 60_000);
        }
        if let Some(raw) = get_var("OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS")
            && let Ok(v) = raw.trim().parse::<u64>()
        {
            cfg.dead_collector_ms = if v == 0 { 0 } else { v.clamp(100, 300_000) };
        }
        cfg
    }

    /// Loads configuration from process environment variables.
    pub fn from_env() -> Self {
        Self::from_env_with(|k| std::env::var(k).ok())
    }

    #[inline]
    pub fn mode_for(&self, signal: SignalKind) -> OverflowMode {
        signal
            .lane_index()
            .map(|idx| self.lane_modes[idx])
            .unwrap_or(OverflowMode::Drop)
    }

    #[inline]
    pub fn uses_blocking(&self) -> bool {
        self.lane_modes
            .iter()
            .any(|m| matches!(m, OverflowMode::BlockTimeout | OverflowMode::Block))
    }
}

/// Snapshot of file-level drop & liveness statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileStats {
    pub producer_state: u32,
    pub producer_pid: u32,
    pub collector_pid: u32,
    pub dropped_frames: u64,
    pub dropped_bytes: u64,
    pub backpressure_waits: u64,
    pub shed_frames: u64,
    pub lane_dropped_frames: [u64; NUM_LANES],
}

/// Producer handle to an OTLP-MMAP v2 shared-memory file.
///
/// Manages the 256 B File Header lifecycle (`INIT -> ACTIVE -> DRAINING -> CLOSED`),
/// 3 signal-isolated lanes (Metrics, Traces, Logs), SPSC shard leasing + MPSC overflow spill,
/// pure binary Dictionary v2, and Linux shared `futex` / `AF_UNIX` wakeup.
pub struct MmapWriter {
    path: PathBuf,
    /// Fixed mapping covering `[0 .. dict_offset)` (File Header, Lane Directory, all 3 Lanes).
    shm: Arc<ShmMapping>,
    header: FileHeader,
    lanes: [LaneDescriptor; NUM_LANES],
    dict: Arc<DictionaryWriter>,
    wakeup: Arc<ProducerWakeup>,
    /// Shared per-lane MPSC overflow writers (for direct writes & SPSC spill).
    mpsc_writers: [Mutex<MpscProducer>; NUM_LANES],
    /// Configurable per-lane overflow and backpressure policy (ADR-010).
    overflow: OverflowConfig,
}

impl MmapWriter {
    /// Creates and initializes a new OTLP-MMAP v2 file using the Spec Section 3.1 handshake.
    pub fn create(path: impl AsRef<Path>, config: FileConfig) -> Result<Self, CoreError> {
        Self::create_with_overflow(path, config, OverflowConfig::default())
    }

    /// Creates a new OTLP-MMAP v2 file with explicit [`OverflowConfig`] (ADR-010).
    /// Automatically enables `HAS_BACKPRESSURE_WAKEUP` when any lane uses `BlockTimeout` or `Block`.
    pub fn create_with_overflow(
        path: impl AsRef<Path>,
        mut config: FileConfig,
        overflow: OverflowConfig,
    ) -> Result<Self, CoreError> {
        if overflow.uses_blocking() && (config.feature_flags & feature_flags::HAS_FUTEX_WAKEUP) != 0
        {
            config.feature_flags |= feature_flags::HAS_BACKPRESSURE_WAKEUP;
        }
        let mut writer = Self::create_with_params(
            path,
            config,
            now_unix_nanos(),
            random_file_generation(),
            std::process::id(),
        )?;
        writer.overflow = overflow;
        Ok(writer)
    }

    /// Creates a new OTLP-MMAP v2 file with explicit `start_time_unix_nano`, `file_generation`,
    /// and `producer_pid` (useful for deterministic conformance testing).
    pub fn create_with_params(
        path: impl AsRef<Path>,
        config: FileConfig,
        start_time_unix_nano: u64,
        file_generation: u64,
        producer_pid: u32,
    ) -> Result<Self, CoreError> {
        let path = path.as_ref().to_path_buf();
        let layout = config.compute_layout()?;

        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            let mut db = DirBuilder::new();
            db.recursive(true);
            #[cfg(unix)]
            db.mode(0o750);
            db.create(parent)?;
        }

        // Create a unique temporary file in the target's parent directory using
        // `O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC` and mode `0o660`, initialize it to
        // `ACTIVE`, and atomically `rename()` into place (`R-10`, eliminates accidental
        // `O_TRUNC` -> `SIGBUS` `R-04` and symlink clobbering).
        let parent_dir = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("telemetry.otlp");
        let seq = TMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_path = parent_dir.join(format!(
            ".{file_name}.tmp.{}.{file_generation:x}.{seq}",
            std::process::id()
        ));

        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create_new(true);
        #[cfg(unix)]
        opts.mode(0o660)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC);
        let file = opts.open(&tmp_path)?;
        let mut tmp_guard = TempFileGuard::new(tmp_path.clone());

        #[cfg(unix)]
        file.set_permissions(std::fs::Permissions::from_mode(0o660))?;
        file.set_len(layout.initial_file_len)?;

        // Map `[0 .. initial_file_len)` temporarily to initialize header, lanes, and dict header
        let init_shm = ShmMapping::map_mut_range(&file, 0, layout.initial_file_len as usize)?;

        let mut header_flags = config.feature_flags;
        let priority_meta = if config.file_priority != crate::layout::FilePriority::Normal
            || config.request_collector_backpressure_block
            || (header_flags & feature_flags::HAS_FILE_PRIORITY) != 0
        {
            header_flags |= feature_flags::HAS_FILE_PRIORITY;
            FileHeader::encode_priority_meta(
                config.file_priority,
                config.request_collector_backpressure_block,
            )
        } else {
            0
        };

        let mut header = FileHeader {
            magic: MAGIC,
            version: PROTOCOL_VERSION,
            feature_flags: header_flags,
            start_time_unix_nano,
            lane_dir_offset: LANE_DIR_OFFSET,
            dict_offset: layout.dict_offset,
            max_dict_bytes: config.max_dict_bytes,
            file_generation,
            producer_pid,
            reserved_0: priority_meta,
            producer_heartbeat_ns: start_time_unix_nano,
            producer_state: ProducerState::Init as u32,
            collector_pid: 0,
            collector_heartbeat_ns: 0,
            dropped_frames: 0,
            dropped_bytes: 0,
            backpressure_waits: 0,
            shed_frames: 0,
            wait_state: 0,
            wake_epoch: 0,
            producer_waiters: 0,
            space_epoch: 0,
        };

        // Step 2: Write immutable File Header (with producer_state = 0 INIT)
        init_shm.write_bytes(0, &header.encode());

        // Write all 3 LaneDescriptors and initialize MPSC shard headers
        for (i, lane) in layout.lanes.iter().enumerate() {
            let desc_off = (LANE_DIR_OFFSET as usize) + i * LANE_DESCRIPTOR_SIZE;
            init_shm.write_bytes(desc_off, &lane.encode());
            init_mpsc_header(
                &init_shm,
                lane.mpsc_offset as usize,
                lane.mpsc_capacity,
                lane.max_frame_size,
                config.tombstone_timeout_ms,
            );
        }

        // Initialize Dictionary v2 Header
        init_dict_header(
            &init_shm,
            layout.dict_offset as usize,
            config.initial_dict_capacity,
        );

        // Step 3: Publish producer_heartbeat_ns & producer_state = ACTIVE (1) with Release
        init_shm
            .atomic_u64(HDR_PRODUCER_HEARTBEAT_OFF)
            .store(start_time_unix_nano, Ordering::Relaxed);
        init_shm
            .atomic_u32(HDR_PRODUCER_STATE_OFF)
            .store(ProducerState::Active as u32, Ordering::Release);
        header.producer_state = ProducerState::Active as u32;

        // Keep fixed mapping `[0 .. dict_offset)` for rings + header
        let ring_shm = Arc::new(ShmMapping::map_mut_range(
            &file,
            0,
            layout.dict_offset as usize,
        )?);
        drop(init_shm);

        let dict_file = file.try_clone()?;
        let dict = Arc::new(DictionaryWriter::new(
            dict_file,
            layout.dict_offset,
            config.initial_dict_capacity,
            header.effective_max_dict_bytes(),
        )?);

        // Atomically publish the fully initialized ACTIVE file at `path`.
        std::fs::rename(&tmp_path, &path)?;
        tmp_guard.disarm();

        let mpsc_writers = std::array::from_fn(|i| {
            let lane = &layout.lanes[i];
            Mutex::new(MpscProducer::attach(
                &ring_shm,
                lane.mpsc_offset as usize,
                lane.mpsc_capacity,
                lane.max_frame_size,
            ))
        });

        let wakeup = Arc::new(ProducerWakeup::new(&path, config.feature_flags));

        Ok(Self {
            path,
            shm: ring_shm,
            header,
            lanes: layout.lanes,
            dict,
            wakeup,
            mpsc_writers,
            overflow: OverflowConfig::default(),
        })
    }

    #[inline]
    pub fn overflow_config(&self) -> &OverflowConfig {
        &self.overflow
    }

    /// Updates the runtime overflow policy (note: `HAS_BACKPRESSURE_WAKEUP` is negotiated at file creation;
    /// blocking modes still work cleanly via bounded polling even if bit 5 was not set at creation).
    pub fn set_overflow_config(&mut self, overflow: OverflowConfig) {
        self.overflow = overflow;
    }

    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[inline]
    pub fn header(&self) -> &FileHeader {
        &self.header
    }

    #[inline]
    pub fn lanes(&self) -> &[LaneDescriptor; NUM_LANES] {
        &self.lanes
    }

    #[inline]
    pub fn dict(&self) -> &Arc<DictionaryWriter> {
        &self.dict
    }

    #[inline]
    pub fn max_frame_size(&self, signal: SignalKind) -> u32 {
        signal
            .lane_index()
            .map(|idx| self.lanes[idx].max_frame_size)
            .unwrap_or(0)
    }

    /// Updates `producer_heartbeat_ns` in the File Header.
    pub fn update_heartbeat(&self) {
        self.shm
            .atomic_u64(HDR_PRODUCER_HEARTBEAT_OFF)
            .store(now_unix_nanos(), Ordering::Relaxed);
    }

    /// Reads current drop & lifecycle statistics.
    pub fn stats(&self) -> FileStats {
        let mut lane_dropped = [0u64; NUM_LANES];
        for (i, slot) in lane_dropped.iter_mut().enumerate() {
            let off =
                (LANE_DIR_OFFSET as usize) + i * LANE_DESCRIPTOR_SIZE + LANE_DROPPED_FRAMES_OFF;
            *slot = self.shm.atomic_u64(off).load(Ordering::Relaxed);
        }
        FileStats {
            producer_state: self
                .shm
                .atomic_u32(HDR_PRODUCER_STATE_OFF)
                .load(Ordering::Acquire),
            producer_pid: self.header.producer_pid,
            collector_pid: self
                .shm
                .atomic_u32(HDR_COLLECTOR_PID_OFF)
                .load(Ordering::Relaxed),
            dropped_frames: self
                .shm
                .atomic_u64(HDR_DROPPED_FRAMES_OFF)
                .load(Ordering::Relaxed),
            dropped_bytes: self
                .shm
                .atomic_u64(HDR_DROPPED_BYTES_OFF)
                .load(Ordering::Relaxed),
            backpressure_waits: self
                .shm
                .atomic_u64(HDR_BACKPRESSURE_WAITS_OFF)
                .load(Ordering::Relaxed),
            shed_frames: self
                .shm
                .atomic_u64(HDR_SHED_FRAMES_OFF)
                .load(Ordering::Relaxed),
            lane_dropped_frames: lane_dropped,
        }
    }

    /// Records a dropped frame atomically in both the file header and lane descriptor.
    pub fn record_drop(&self, signal: SignalKind, payload_len: usize) {
        self.shm
            .atomic_u64(HDR_DROPPED_FRAMES_OFF)
            .fetch_add(1, Ordering::Relaxed);
        self.shm
            .atomic_u64(HDR_DROPPED_BYTES_OFF)
            .fetch_add(payload_len as u64, Ordering::Relaxed);
        if let Some(idx) = signal.lane_index() {
            let off =
                (LANE_DIR_OFFSET as usize) + idx * LANE_DESCRIPTOR_SIZE + LANE_DROPPED_FRAMES_OFF;
            self.shm.atomic_u64(off).fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Increments the reserved `shed_frames` wire header counter (CL1 offset 112) alongside
    /// `dropped_frames` and `lane_dropped_frames` for future cooperative shedding and observability tests.
    pub fn record_shed(&self, signal: SignalKind, estimated_bytes: usize) {
        self.record_drop(signal, estimated_bytes);
        self.shm
            .atomic_u64(HDR_SHED_FRAMES_OFF)
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Checks whether a live collector is attached (via `collector_pid` and `collector_heartbeat_ns`),
    /// preventing blocking modes from stalling when no collector is attached (`collector_pid == 0`)
    /// or when the collector has crashed/stalled (ADR-010, ADR-015, Spec Section 10.3.1).
    fn is_collector_alive_for_backpressure(&self) -> bool {
        let dead_ms = self.overflow.dead_collector_ms;
        if dead_ms == 0 {
            return true;
        }
        let pid = self
            .shm
            .atomic_u32(HDR_COLLECTOR_PID_OFF)
            .load(Ordering::Acquire);
        if pid == 0 {
            return false;
        }
        let hb = self
            .shm
            .atomic_u64(HDR_COLLECTOR_HEARTBEAT_OFF)
            .load(Ordering::Acquire);
        if hb == 0 {
            return false;
        }
        let now = now_unix_nanos();
        let threshold_ns = dead_ms.saturating_mul(1_000_000);
        now.saturating_sub(hb) <= threshold_ns
    }

    #[inline]
    fn is_producer_draining_or_closed(&self) -> bool {
        self.shm
            .atomic_u32(HDR_PRODUCER_STATE_OFF)
            .load(Ordering::Acquire)
            >= ProducerState::Draining as u32
    }

    /// Attempts to lease an exclusive SPSC shard for `signal`.
    /// Returns `None` if `num_spsc_shards == 0` or all shards are already claimed.
    pub fn lease_spsc_shard(&self, signal: SignalKind) -> Option<SpscShardLease> {
        let lane_idx = signal.lane_index()?;
        let lane = &self.lanes[lane_idx];
        if lane.num_spsc_shards == 0 {
            return None;
        }
        let mask_off =
            (LANE_DIR_OFFSET as usize) + lane_idx * LANE_DESCRIPTOR_SIZE + LANE_CLAIMED_MASK_OFF;
        let mask_atom = self.shm.atomic_u64(mask_off);
        let allowed_mask = if lane.num_spsc_shards == 64 {
            u64::MAX
        } else {
            (1u64 << lane.num_spsc_shards) - 1
        };

        let mut cur = mask_atom.load(Ordering::Relaxed);
        loop {
            let free = (!cur) & allowed_mask;
            if free == 0 {
                return None;
            }
            let bit = free.trailing_zeros();
            let next = cur | (1u64 << bit);
            match mask_atom.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed) {
                Ok(_) => {
                    let shard_offset =
                        lane.spsc_shard_offset(bit, self.header.feature_flags) as usize;
                    let has_staging =
                        (self.header.feature_flags & feature_flags::HAS_MMAP_STAGED_SOA) != 0;
                    let producer = SpscProducer::attach(
                        &self.shm,
                        shard_offset,
                        lane.spsc_shard_capacity,
                        lane.max_frame_size,
                        has_staging,
                    );
                    producer.set_owner_tid(&self.shm, current_tid());
                    return Some(SpscShardLease {
                        shm: Arc::clone(&self.shm),
                        wakeup: Arc::clone(&self.wakeup),
                        signal,
                        lane_idx,
                        shard_idx: bit,
                        creator_pid: std::process::id(),
                        producer,
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }

    /// Attempts one non-blocking write into the lane's MPSC overflow shard without recording drops.
    fn try_write_mpsc_once(
        &self,
        lane_idx: usize,
        signal: SignalKind,
        codec_id: CodecId,
        payload: &[u8],
    ) -> Result<(), RingWriteError> {
        let res = {
            let mut mpsc = self.mpsc_writers[lane_idx].lock();
            mpsc.try_write(&self.shm, codec_id, signal, payload)
        };
        match res {
            Ok(outcome) => {
                if outcome.should_notify {
                    self.wakeup.notify(&self.shm);
                }
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    /// Executes the configured `OverflowMode` (`Drop`, `BlockTimeout`, or `Block`) after an initial
    /// `RingWriteError::Full`, strictly before any MPSC reservation is held (ADR-010, Spec Section 10.3).
    fn write_with_overflow_policy(
        &self,
        mut lease: Option<&mut SpscShardLease>,
        lane_idx: usize,
        signal: SignalKind,
        codec_id: CodecId,
        payload: &[u8],
    ) -> Result<(), RingWriteError> {
        let mode = self.overflow.mode_for(signal);
        if mode == OverflowMode::Drop {
            self.record_drop(signal, payload.len());
            return Err(RingWriteError::Full);
        }

        // Fast-fail if producer is shutting down or collector heartbeat is stale/dead.
        if self.is_producer_draining_or_closed() || !self.is_collector_alive_for_backpressure() {
            self.record_drop(signal, payload.len());
            return Err(RingWriteError::Full);
        }

        self.shm
            .atomic_u64(HDR_BACKPRESSURE_WAITS_OFF)
            .fetch_add(1, Ordering::Relaxed);
        // Bypass empty-transition guard: ring is FULL, wake sleeping collector immediately.
        self.wakeup.notify(&self.shm);

        let deadline = match mode {
            OverflowMode::BlockTimeout => {
                Some(std::time::Instant::now() + Duration::from_millis(self.overflow.timeout_ms))
            }
            OverflowMode::Block => None,
            OverflowMode::Drop => unreachable!(),
        };

        let aligned_len =
            crate::layout::align_up(crate::layout::FRAME_ENVELOPE_SIZE + payload.len(), 8);

        // Phase A: short adaptive spin/yield (catches sub-millisecond collector drain jitter)
        for iter in 0..64u32 {
            if let Some(ref mut l) = lease {
                match l.try_write_no_spill(codec_id, payload) {
                    Ok(()) => return Ok(()),
                    Err(RingWriteError::Full) => {}
                    Err(err) => {
                        self.record_drop(signal, payload.len());
                        return Err(err);
                    }
                }
            }
            match self.try_write_mpsc_once(lane_idx, signal, codec_id, payload) {
                Ok(()) => return Ok(()),
                Err(RingWriteError::Full) => {}
                Err(err) => {
                    self.record_drop(signal, payload.len());
                    return Err(err);
                }
            }
            if iter & 7 == 7 {
                std::thread::yield_now();
            } else {
                std::hint::spin_loop();
            }
        }

        // Phase B: kernel-assisted futex wait (HAS_BACKPRESSURE_WAKEUP) or bounded sleep backoff
        let mut backoff_us = 100u64;
        loop {
            if self.is_producer_draining_or_closed() || !self.is_collector_alive_for_backpressure()
            {
                self.record_drop(signal, payload.len());
                return Err(RingWriteError::Full);
            }

            let wait_ms = if let Some(dl) = deadline {
                let now = std::time::Instant::now();
                if now >= dl {
                    self.record_drop(signal, payload.len());
                    return Err(RingWriteError::Full);
                }
                let rem_ms = dl.duration_since(now).as_millis() as u64;
                rem_ms.clamp(1, 10) as u32
            } else {
                10
            };

            self.wakeup.notify(&self.shm);
            self.wakeup
                .wait_for_space(&self.shm, wait_ms, backoff_us, || {
                    if let Some(ref mut l) = lease
                        && l.has_space_for(aligned_len)
                    {
                        return true;
                    }
                    let mut mpsc = self.mpsc_writers[lane_idx].lock();
                    mpsc.has_space_for(&self.shm, aligned_len)
                });
            backoff_us = (backoff_us * 2).min(1000);

            if let Some(ref mut l) = lease {
                match l.try_write_no_spill(codec_id, payload) {
                    Ok(()) => return Ok(()),
                    Err(RingWriteError::Full) => {}
                    Err(err) => {
                        self.record_drop(signal, payload.len());
                        return Err(err);
                    }
                }
            }
            match self.try_write_mpsc_once(lane_idx, signal, codec_id, payload) {
                Ok(()) => return Ok(()),
                Err(RingWriteError::Full) => {}
                Err(err) => {
                    self.record_drop(signal, payload.len());
                    return Err(err);
                }
            }
        }
    }

    /// Writes a frame directly into the lane's Aeron MPSC overflow shard, applying the
    /// configured [`OverflowConfig`] when the shard is full.
    pub fn write_mpsc(
        &self,
        signal: SignalKind,
        codec_id: CodecId,
        payload: &[u8],
    ) -> Result<(), RingWriteError> {
        let Some(lane_idx) = signal.lane_index() else {
            return Err(RingWriteError::MessageTooLarge {
                frame_len: payload.len(),
                max_frame_size: 0,
            });
        };
        match self.try_write_mpsc_once(lane_idx, signal, codec_id, payload) {
            Ok(()) => Ok(()),
            Err(RingWriteError::Full) => {
                self.write_with_overflow_policy(None, lane_idx, signal, codec_id, payload)
            }
            Err(err) => {
                self.record_drop(signal, payload.len());
                Err(err)
            }
        }
    }

    /// Writes using a leased SPSC shard if provided, automatically spilling to the lane's
    /// MPSC overflow shard if the SPSC shard is full (Spec Section 5.2), then applying the
    /// lane's configured [`OverflowConfig`] (ADR-010, Spec Section 10.3).
    pub fn write_hybrid(
        &self,
        mut lease: Option<&mut SpscShardLease>,
        signal: SignalKind,
        codec_id: CodecId,
        payload: &[u8],
    ) -> Result<(), RingWriteError> {
        let Some(lane_idx) = signal.lane_index() else {
            return Err(RingWriteError::MessageTooLarge {
                frame_len: payload.len(),
                max_frame_size: 0,
            });
        };
        if let Some(ref mut l) = lease {
            debug_assert_eq!(l.signal, signal);
            match l.try_write_no_spill(codec_id, payload) {
                Ok(()) => return Ok(()),
                Err(RingWriteError::Full) => {}
                Err(err @ RingWriteError::MessageTooLarge { .. }) => {
                    self.record_drop(signal, payload.len());
                    return Err(err);
                }
            }
        }
        match self.try_write_mpsc_once(lane_idx, signal, codec_id, payload) {
            Ok(()) => Ok(()),
            Err(RingWriteError::Full) => {
                self.write_with_overflow_policy(lease, lane_idx, signal, codec_id, payload)
            }
            Err(err) => {
                self.record_drop(signal, payload.len());
                Err(err)
            }
        }
    }

    /// Explicitly notifies a sleeping collector (useful after flushing a micro-batch).
    #[inline]
    pub fn notify_collector(&self) {
        self.wakeup.notify(&self.shm);
    }

    /// Transitions `producer_state` to `DRAINING (2)` and wakes the collector.
    pub fn mark_draining(&self) {
        self.shm
            .atomic_u32(HDR_PRODUCER_STATE_OFF)
            .store(ProducerState::Draining as u32, Ordering::Release);
        self.wakeup.notify_force(&self.shm);
    }

    /// Transitions `producer_state` to `CLOSED (3)` and wakes the collector.
    pub fn close(&self) {
        self.shm
            .atomic_u32(HDR_PRODUCER_STATE_OFF)
            .store(ProducerState::Closed as u32, Ordering::Release);
        self.wakeup.notify_force(&self.shm);
    }

    /// Test helper: injects an uncommitted Phase-1 negative-length reservation in `signal`'s
    /// MPSC overflow shard to simulate a thread dying mid-write.
    pub fn inject_mpsc_tombstone_for_test(
        &self,
        signal: SignalKind,
        payload_len: usize,
    ) -> Result<usize, RingWriteError> {
        let lane_idx = signal.lane_index().expect("valid signal");
        let mut mpsc = self.mpsc_writers[lane_idx].lock();
        mpsc.reserve_uncommitted_for_test(&self.shm, payload_len)
    }

    /// Exposes a read-only copy of the raw file header bytes (for conformance vector verification).
    pub fn raw_header_bytes(&self) -> [u8; FILE_HEADER_SIZE] {
        let mut out = [0u8; FILE_HEADER_SIZE];
        self.shm.read_bytes(0, &mut out);
        out
    }

    /// Exposes a read-only copy of a raw `LaneDescriptor` (`0..3`).
    pub fn raw_lane_descriptor_bytes(&self, lane_idx: usize) -> [u8; LANE_DESCRIPTOR_SIZE] {
        let mut out = [0u8; LANE_DESCRIPTOR_SIZE];
        let off = (LANE_DIR_OFFSET as usize) + lane_idx * LANE_DESCRIPTOR_SIZE;
        self.shm.read_bytes(off, &mut out);
        out
    }
}

/// Exclusive lease on one SPSC byte-stream shard. Automatically releases its claim bit on `Drop`
/// (strictly guarded by `creator_pid` so forked children never corrupt the parent's claim mask).
pub struct SpscShardLease {
    shm: Arc<ShmMapping>,
    wakeup: Arc<ProducerWakeup>,
    signal: SignalKind,
    lane_idx: usize,
    shard_idx: u32,
    creator_pid: u32,
    producer: SpscProducer,
}

impl SpscShardLease {
    #[inline]
    pub fn shard_index(&self) -> u32 {
        self.shard_idx
    }

    #[inline]
    pub fn signal(&self) -> SignalKind {
        self.signal
    }

    /// Writes directly to the leased SPSC shard without spilling to MPSC.
    pub fn try_write_no_spill(
        &mut self,
        codec_id: CodecId,
        payload: &[u8],
    ) -> Result<(), RingWriteError> {
        let outcome = self
            .producer
            .try_write(&self.shm, codec_id, self.signal, payload)?;
        if outcome.should_notify {
            self.wakeup.notify(&self.shm);
        }
        Ok(())
    }

    /// Writes a self-contained Codec `0x02` snapshot into the shard's `4 KiB` staging slab.
    pub fn write_staging_snapshot(&self, framed_bytes: &[u8]) -> bool {
        self.producer
            .write_staging_snapshot(&self.shm, framed_bytes)
    }

    /// Returns `true` iff this SPSC shard currently has space for `aligned_len` bytes.
    #[inline]
    pub fn has_space_for(&mut self, aligned_len: usize) -> bool {
        self.producer.has_space_for(&self.shm, aligned_len)
    }
}

impl Drop for SpscShardLease {
    fn drop(&mut self) {
        // Fork safety (P-04): a forked child process dropping an inherited lease must
        // NEVER clear the parent's `owner_tid` or `claimed_spsc_mask` bit in shared memory.
        if std::process::id() != self.creator_pid {
            return;
        }
        self.producer.set_owner_tid(&self.shm, 0);
        let mask_off = (LANE_DIR_OFFSET as usize)
            + self.lane_idx * LANE_DESCRIPTOR_SIZE
            + LANE_CLAIMED_MASK_OFF;
        self.shm
            .atomic_u64(mask_off)
            .fetch_and(!(1u64 << self.shard_idx), Ordering::Release);
    }
}

/// Safely peeks a file's `file_generation` without following symlinks, blocking on FIFOs,
/// or taking ownership of its rings (`R-03`, `R-05`).
pub fn peek_file_generation(path: &Path) -> Option<u64> {
    use std::io::Read;

    // Never follow symlinks or open FIFOs/devices.
    let pre_meta = std::fs::symlink_metadata(path).ok()?;
    if !pre_meta.file_type().is_file() {
        return None;
    }

    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC);
    let mut f = opts.open(path).ok()?;

    let meta = f.metadata().ok()?;
    if !meta.file_type().is_file() {
        return None;
    }
    let len = meta.len();
    if len < FILE_HEADER_SIZE as u64 || len > MAX_FILE_SIZE {
        return None;
    }

    let mut buf = [0u8; 64];
    f.read_exact(&mut buf).ok()?;
    if buf[0..8] != MAGIC {
        return None;
    }
    let version = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]);
    if version != PROTOCOL_VERSION {
        return None;
    }
    Some(u64::from_le_bytes([
        buf[48], buf[49], buf[50], buf[51], buf[52], buf[53], buf[54], buf[55],
    ]))
}

// ============================================================================
// MmapReader (Collector side)
// ============================================================================

struct LaneConsumer {
    spsc: Vec<SpscConsumer>,
    mpsc: MpscConsumer,
    /// Round-robin cursor across `spsc[0..S]` + `mpsc` so a busy Shard 0 cannot starve
    /// sibling SPSC shards or the shared MPSC overflow shard under heavy concurrency.
    shard_cursor: usize,
}

impl LaneConsumer {
    fn has_data(&self, shm: &ShmMapping) -> bool {
        if self.mpsc.has_data(shm) {
            return true;
        }
        self.spsc.iter().any(|s| s.has_data(shm))
    }
}

/// Collector handle to an OTLP-MMAP v2 shared-memory file.
pub struct MmapReader {
    path: PathBuf,
    shm: ShmMapping,
    header: FileHeader,
    lanes: [LaneDescriptor; NUM_LANES],
    consumers: [LaneConsumer; NUM_LANES],
    dict: Arc<DictionaryReader>,
    wakeup: ConsumerWakeup,
    /// True if a prior collector instance had already attached to this file (restart/re-attach).
    is_reattached: bool,
    /// Previous `collector_heartbeat_ns` observed before this collector overwrote it.
    prev_collector_heartbeat_ns: u64,
    /// True only when `header.producer_pid` was verified alive in our own PID namespace at open
    /// time (and is not PID 1 or our own PID), preventing cross-container PID-NS false positives.
    producer_pid_trackable: bool,
}

impl MmapReader {
    /// Opens an existing OTLP-MMAP v2 file, waiting up to `init_wait_timeout` if the producer
    /// is still in `INIT (0)` state (Spec Section 3.1).
    pub fn open(path: impl AsRef<Path>) -> Result<Self, CoreError> {
        Self::open_with_options(path, Duration::from_secs(2), None)
    }

    pub fn open_with_options(
        path: impl AsRef<Path>,
        init_wait_timeout: Duration,
        wakeup_timeout_ms: Option<u32>,
    ) -> Result<Self, CoreError> {
        let path = path.as_ref().to_path_buf();
        // Reject symlinks and non-regular files (FIFOs, devices, sockets) before opening (`R-03`).
        let pre_meta = std::fs::symlink_metadata(&path)?;
        if !pre_meta.file_type().is_file() {
            return Err(CoreError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "refusing to open symlink or non-regular file",
            )));
        }

        let mut opts = OpenOptions::new();
        opts.read(true).write(true);
        #[cfg(unix)]
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC);
        let file = opts.open(&path)?;

        // Verify the opened file descriptor itself is a regular file via `fstat` (`R-03`).
        let fd_meta = file.metadata()?;
        if !fd_meta.file_type().is_file() {
            return Err(CoreError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "opened file descriptor is not a regular file",
            )));
        }

        let deadline = std::time::Instant::now() + init_wait_timeout;
        loop {
            let file_len = file.metadata()?.len();
            if file_len > MAX_FILE_SIZE {
                return Err(
                    ProtocolError::InvalidLayout("file exceeds MAX_FILE_SIZE (256 MiB)").into(),
                );
            }
            if file_len < FIRST_LANE_OFFSET {
                if std::time::Instant::now() >= deadline {
                    return Err(ProtocolError::BufferTooShort {
                        expected: FIRST_LANE_OFFSET as usize,
                        actual: file_len as usize,
                    }
                    .into());
                }
                std::thread::sleep(Duration::from_millis(2));
                continue;
            }

            // Map only `[0 .. 448)` (FileHeader + LaneDir) to validate BEFORE mapping rings (`R-05`).
            let probe = ShmMapping::map_mut_range(&file, 0, FIRST_LANE_OFFSET as usize)?;

            // Load `producer_state` with Acquire ordering BEFORE copying CL0 header bytes
            // so ARM64/weakly-ordered CPUs never observe stale uninitialized bytes (`R-17`).
            let state = probe
                .try_atomic_u32(HDR_PRODUCER_STATE_OFF)?
                .load(Ordering::Acquire);
            if state == ProducerState::Init as u32 {
                if std::time::Instant::now() >= deadline {
                    return Err(ProtocolError::ProducerInitializing.into());
                }
                std::thread::sleep(Duration::from_millis(2));
                continue;
            }

            let mut hdr_bytes = [0u8; FILE_HEADER_SIZE];
            probe.copy_from_shm_relaxed(0, &mut hdr_bytes)?;
            if probe.is_poisoned() {
                return Err(ProtocolError::MappingTruncated.into());
            }
            let header = FileHeader::decode(&hdr_bytes)?;

            let mut lane_vec = Vec::with_capacity(NUM_LANES);
            for i in 0..NUM_LANES {
                let mut lbuf = [0u8; LANE_DESCRIPTOR_SIZE];
                probe.copy_from_shm_relaxed(
                    (LANE_DIR_OFFSET as usize) + i * LANE_DESCRIPTOR_SIZE,
                    &mut lbuf,
                )?;
                if probe.is_poisoned() {
                    return Err(ProtocolError::MappingTruncated.into());
                }
                lane_vec.push(LaneDescriptor::decode(&lbuf, i)?);
            }
            let lanes: [LaneDescriptor; NUM_LANES] = lane_vec
                .try_into()
                .map_err(|_| ProtocolError::InvalidLayout("expected 3 lanes"))?;

            // Validate all bounds, non-overlap, and hard ceilings BEFORE mapping rings (`R-05`).
            validate_file_regions(&header, &lanes, file_len)?;
            drop(probe);

            let ring_len = header.dict_offset as usize;
            let shm = ShmMapping::map_mut_range(&file, 0, ring_len)?;

            // Attach SPSC and MPSC shard consumers for all 3 lanes
            let has_staging = (header.feature_flags & feature_flags::HAS_MMAP_STAGED_SOA) != 0;
            let mut consumer_vec = Vec::with_capacity(NUM_LANES);
            for lane in &lanes {
                let mut spsc = Vec::with_capacity(lane.num_spsc_shards as usize);
                for s in 0..lane.num_spsc_shards {
                    let offset = lane.spsc_shard_offset(s, header.feature_flags) as usize;
                    spsc.push(SpscConsumer::attach(
                        &shm,
                        offset,
                        lane.spsc_shard_capacity,
                        lane.max_frame_size,
                        has_staging,
                    )?);
                }
                let mpsc = MpscConsumer::attach(
                    &shm,
                    lane.mpsc_offset as usize,
                    lane.mpsc_capacity,
                    lane.max_frame_size,
                )?;
                consumer_vec.push(LaneConsumer {
                    spsc,
                    mpsc,
                    shard_cursor: 0,
                });
            }
            let consumers: [LaneConsumer; NUM_LANES] = consumer_vec
                .try_into()
                .map_err(|_| ProtocolError::InvalidLayout("expected 3 lane consumers"))?;

            // Detect re-attach (prior collector instance) BEFORE overwriting collector PID & heartbeat
            let prev_collector_pid = shm
                .try_atomic_u32(HDR_COLLECTOR_PID_OFF)?
                .load(Ordering::Acquire);
            let prev_collector_heartbeat_ns = shm
                .try_atomic_u64(HDR_COLLECTOR_HEARTBEAT_OFF)?
                .load(Ordering::Acquire);
            let is_reattached = prev_collector_pid != 0 || prev_collector_heartbeat_ns != 0;

            // Track producer PID via `kill(pid, 0)` only if it is observable in our PID namespace
            // at open time (avoids cross-container PID-namespace collisions/false-ESRCH).
            let producer_pid_trackable = header.producer_pid > 1
                && header.producer_pid != std::process::id()
                && is_pid_alive(header.producer_pid);

            // Record collector PID & heartbeat
            shm.try_atomic_u32(HDR_COLLECTOR_PID_OFF)?
                .store(std::process::id(), Ordering::Relaxed);
            shm.try_atomic_u64(HDR_COLLECTOR_HEARTBEAT_OFF)?
                .store(now_unix_nanos(), Ordering::Relaxed);
            if shm.is_poisoned() {
                return Err(ProtocolError::MappingTruncated.into());
            }

            let dict_file = file.try_clone()?;
            let dict = Arc::new(DictionaryReader::open_with_limit(
                dict_file,
                header.dict_offset,
                header.effective_max_dict_bytes(),
            )?);
            let wakeup = ConsumerWakeup::new(&path, header.feature_flags, wakeup_timeout_ms);

            return Ok(Self {
                path,
                shm,
                header,
                lanes,
                consumers,
                dict,
                wakeup,
                is_reattached,
                prev_collector_heartbeat_ns,
                producer_pid_trackable,
            });
        }
    }

    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[inline]
    pub fn header(&self) -> &FileHeader {
        &self.header
    }

    #[inline]
    pub fn file_generation(&self) -> u64 {
        self.header.file_generation
    }

    #[inline]
    pub fn lanes(&self) -> &[LaneDescriptor; NUM_LANES] {
        &self.lanes
    }

    #[inline]
    pub fn dict(&self) -> &Arc<DictionaryReader> {
        &self.dict
    }

    /// Returns `true` if either the ring mapping or dictionary mapping caught a `SIGBUS`
    /// concurrent-truncation fault (`R-04`).
    #[inline]
    pub fn is_poisoned(&self) -> bool {
        self.shm.is_poisoned() || self.dict.is_poisoned()
    }

    #[inline]
    pub fn producer_state(&self) -> Option<ProducerState> {
        let raw = self
            .shm
            .atomic_u32(HDR_PRODUCER_STATE_OFF)
            .load(Ordering::Acquire);
        ProducerState::from_u32(raw)
    }

    /// Returns `true` if a prior collector instance had already attached to this file
    /// (e.g., after a collector crash or restart).
    #[inline]
    pub fn is_reattached(&self) -> bool {
        self.is_reattached
    }

    /// Returns the `collector_heartbeat_ns` recorded by a prior collector before this open (`0` if first attach).
    #[inline]
    pub fn prev_collector_heartbeat_ns(&self) -> u64 {
        self.prev_collector_heartbeat_ns
    }

    /// Reads the latest `producer_heartbeat_ns` from the File Header.
    #[inline]
    pub fn producer_heartbeat_ns(&self) -> u64 {
        self.shm
            .atomic_u64(HDR_PRODUCER_HEARTBEAT_OFF)
            .load(Ordering::Relaxed)
    }

    /// Returns true if the producer has cleanly closed OR (when running in the same PID namespace)
    /// its tracked OS PID has exited.
    pub fn is_producer_dead_or_closed(&self) -> bool {
        if self.producer_state() == Some(ProducerState::Closed) {
            return true;
        }
        self.producer_pid_trackable && !is_pid_alive(self.header.producer_pid)
    }

    pub fn update_collector_heartbeat(&self) {
        self.shm
            .atomic_u64(HDR_COLLECTOR_HEARTBEAT_OFF)
            .store(now_unix_nanos(), Ordering::Relaxed);
    }

    /// Checks whether any of the 3 lanes currently has unread frames.
    pub fn has_any_data(&self) -> bool {
        self.consumers.iter().any(|c| c.has_data(&self.shm))
    }

    /// Blocks using the adaptive spin + shared Linux `futex` / `AF_UNIX` wakeup protocol
    /// until data arrives or timeout (`<= 250 ms`) expires.
    pub fn wait_for_data(&self) {
        let shm = &self.shm;
        let consumers = &self.consumers;
        self.wakeup
            .wait(shm, || consumers.iter().any(|c| c.has_data(shm)));
    }

    /// Drains up to `max_frames` frames from a single signal lane (all SPSC shards + MPSC overflow).
    pub fn drain_lane<F>(
        &mut self,
        signal: SignalKind,
        max_frames: usize,
        batch_bytes: usize,
        mut on_frame: F,
    ) -> Result<usize, ProtocolError>
    where
        F: FnMut(CodecId, SignalKind, &[u8]),
    {
        if self.is_poisoned() {
            return Err(ProtocolError::MappingTruncated);
        }
        let Some(lane_idx) = signal.lane_index() else {
            return Ok(0);
        };
        let producer_closed = self.producer_state() == Some(ProducerState::Closed);
        let dead_check_pid = self
            .producer_pid_trackable
            .then_some(self.header.producer_pid);
        let consumer = &mut self.consumers[lane_idx];
        let num_spsc = consumer.spsc.len();
        let total_shards = num_spsc + 1; // SPSC[0..num_spsc] + MPSC at index `num_spsc`
        let per_shard_frames = (max_frames / total_shards).max(32);
        let per_shard_bytes = (batch_bytes / total_shards).max(16 * 1024);
        let start_shard = consumer.shard_cursor % total_shards;
        let mut total = 0usize;

        for step in 0..total_shards {
            if total >= max_frames {
                break;
            }
            let idx = (start_shard + step) % total_shards;
            let limit = per_shard_frames.min(max_frames - total);
            let n = if idx < num_spsc {
                consumer.spsc[idx].drain(&self.shm, limit, per_shard_bytes, &mut on_frame)?
            } else {
                consumer.mpsc.drain(
                    &self.shm,
                    dead_check_pid,
                    producer_closed,
                    limit,
                    per_shard_bytes,
                    &mut on_frame,
                )?
            };
            if self.shm.is_poisoned() {
                return Err(ProtocolError::MappingTruncated);
            }
            total += n;
        }
        consumer.shard_cursor = (start_shard + 1) % total_shards;
        if self.is_poisoned() {
            return Err(ProtocolError::MappingTruncated);
        }
        if total > 0 {
            self.wakeup.notify_space_available(&self.shm);
        }
        Ok(total)
    }

    /// Drains all 3 signal lanes (Traces, Logs, Metrics) in priority order, up to `max_frames_per_lane`.
    pub fn drain_all_lanes<F>(
        &mut self,
        max_frames_per_lane: usize,
        batch_bytes: usize,
        mut on_frame: F,
    ) -> Result<usize, ProtocolError>
    where
        F: FnMut(CodecId, SignalKind, &[u8]),
    {
        let mut total = 0usize;
        // Drain crash-critical Traces & Logs alongside Metrics
        for signal in [SignalKind::Traces, SignalKind::Logs, SignalKind::Metrics] {
            total += self.drain_lane(signal, max_frames_per_lane, batch_bytes, &mut on_frame)?;
        }
        Ok(total)
    }

    /// Salvages any staged `HAS_MMAP_STAGED_SOA` SPSC blocks across all 3 lanes once the
    /// producer process is confirmed dead or closed.
    pub fn salvage_staged_blocks<F>(&mut self, mut on_frame: F) -> Result<usize, ProtocolError>
    where
        F: FnMut(CodecId, SignalKind, &[u8]),
    {
        if self.is_poisoned() {
            return Err(ProtocolError::MappingTruncated);
        }
        if !self.is_producer_dead_or_closed() {
            return Ok(0);
        }
        let mut count = 0usize;
        for lane in &mut self.consumers {
            for spsc in &mut lane.spsc {
                if spsc.salvage_staging(&self.shm, &mut on_frame)? {
                    count += 1;
                }
                if self.shm.is_poisoned() {
                    return Err(ProtocolError::MappingTruncated);
                }
            }
        }
        Ok(count)
    }

    /// Total MPSC tombstones skipped across all 3 lanes.
    pub fn tombstones_skipped(&self) -> u64 {
        self.consumers
            .iter()
            .map(|c| c.mpsc.tombstones_skipped())
            .sum()
    }

    /// Reads file stats snapshot.
    pub fn stats(&self) -> FileStats {
        let mut lane_dropped = [0u64; NUM_LANES];
        for (i, slot) in lane_dropped.iter_mut().enumerate() {
            let off =
                (LANE_DIR_OFFSET as usize) + i * LANE_DESCRIPTOR_SIZE + LANE_DROPPED_FRAMES_OFF;
            *slot = self.shm.atomic_u64(off).load(Ordering::Relaxed);
        }
        FileStats {
            producer_state: self
                .shm
                .atomic_u32(HDR_PRODUCER_STATE_OFF)
                .load(Ordering::Acquire),
            producer_pid: self.header.producer_pid,
            collector_pid: self
                .shm
                .atomic_u32(HDR_COLLECTOR_PID_OFF)
                .load(Ordering::Relaxed),
            dropped_frames: self
                .shm
                .atomic_u64(HDR_DROPPED_FRAMES_OFF)
                .load(Ordering::Relaxed),
            dropped_bytes: self
                .shm
                .atomic_u64(HDR_DROPPED_BYTES_OFF)
                .load(Ordering::Relaxed),
            backpressure_waits: self
                .shm
                .atomic_u64(HDR_BACKPRESSURE_WAITS_OFF)
                .load(Ordering::Relaxed),
            shed_frames: self
                .shm
                .atomic_u64(HDR_SHED_FRAMES_OFF)
                .load(Ordering::Relaxed),
            lane_dropped_frames: lane_dropped,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layout::SizingPreset;

    #[test]
    fn spsc_lease_drop_respects_creator_pid_fork_guard() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("spsc_fork_guard.otlp");
        let writer = MmapWriter::create(&path, FileConfig::from_preset(SizingPreset::Standard8MiB))
            .expect("create writer");

        // Normal creator-PID drop releases bit 0 so the next lease reclaims shard 0.
        let lease0 = writer
            .lease_spsc_shard(SignalKind::Traces)
            .expect("lease shard 0");
        assert_eq!(lease0.shard_index(), 0);
        drop(lease0);

        // Simulate a forked child dropping an inherited lease (mismatched creator_pid):
        // bit 0 MUST stay claimed in shared memory so the parent's shard is not stolen!
        let mut simulated_child_lease = writer
            .lease_spsc_shard(SignalKind::Traces)
            .expect("re-lease shard 0");
        assert_eq!(simulated_child_lease.shard_index(), 0);
        simulated_child_lease.creator_pid = simulated_child_lease.creator_pid.wrapping_add(1);
        drop(simulated_child_lease);

        let next_lease = writer
            .lease_spsc_shard(SignalKind::Traces)
            .expect("lease shard 1");
        assert_eq!(
            next_lease.shard_index(),
            1,
            "forked child drop must NOT release parent's claimed SPSC shard bit"
        );
    }
}
