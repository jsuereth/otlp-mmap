#![deny(unsafe_code)]

use crate::error::{CoreError, ProtocolError};

/// Normative magic bytes for OTLP-MMAP v2 (`4F 54 4C 50 4D 4D 50 32`).
pub const MAGIC: [u8; 8] = *b"OTLPMMP2";
/// Protocol major version (`2`).
pub const PROTOCOL_VERSION: u32 = 2;

/// Fixed file header size (`256 B`, 4 cache lines).
pub const FILE_HEADER_SIZE: usize = 256;
/// Fixed lane directory offset (`256`).
pub const LANE_DIR_OFFSET: u64 = 256;
/// Fixed lane descriptor size (`64 B`).
pub const LANE_DESCRIPTOR_SIZE: usize = 64;
/// Number of signal lanes (Metrics, Traces, Logs).
pub const NUM_LANES: usize = 3;
/// Total size of the lane directory (`3 * 64 = 192 B`).
pub const LANE_DIR_SIZE: usize = LANE_DESCRIPTOR_SIZE * NUM_LANES;
/// Recommended start offset of the first lane (`448 = 0x01C0`, 64-byte aligned).
pub const FIRST_LANE_OFFSET: u64 = 448;

/// SPSC shard header size (`128 B`, 2 cache lines).
pub const SPSC_HEADER_SIZE: usize = 128;
/// Optional SPSC staging slab size (`4096 B`) when `HAS_MMAP_STAGED_SOA` is set.
pub const SPSC_STAGING_SLAB_SIZE: usize = 4096;
/// MPSC overflow shard header size (`192 B`, 3 cache lines).
pub const MPSC_HEADER_SIZE: usize = 192;
/// Dictionary v2 header size (`64 B`).
pub const DICT_HEADER_SIZE: usize = 64;
/// First valid dictionary entry offset (`64`).
pub const DICT_FIRST_ENTRY_OFFSET: u64 = 64;

/// Default maximum dictionary size budget (`64 MiB`).
pub const DEFAULT_MAX_DICT_BYTES: u64 = 64 * 1024 * 1024;
/// Default MPSC tombstone timeout in milliseconds.
pub const DEFAULT_TOMBSTONE_TIMEOUT_MS: u32 = 50;
/// Default futex/doorbell wakeup timeout in milliseconds.
pub const DEFAULT_WAKEUP_TIMEOUT_MS: u32 = 250;
/// Adaptive consumer spin iterations before entering kernel wait.
pub const CONSUMER_SPIN_ITERS: u32 = 500;

/// Minimum allowed shard data buffer capacity (`4 KiB`).
pub const MIN_SHARD_CAPACITY: u64 = 4096;
/// Minimum allowed `max_frame_size` (`64 B`).
pub const MIN_FRAME_SIZE: u32 = 64;
/// Hard ceiling on mapped `.otlp` file size (`256 MiB`).
pub const MAX_FILE_SIZE: u64 = 256 * 1024 * 1024;
/// Hard ceiling on total ring data buffer bytes across all 3 lanes (`128 MiB`).
pub const MAX_RING_BYTES: u64 = 128 * 1024 * 1024;
/// Hard ceiling on per-lane `max_frame_size` (`64 KiB`).
pub const MAX_FRAME_SIZE: u32 = 64 * 1024;
/// Hard ceiling on Dictionary v2 byte budget (`128 MiB`).
pub const MAX_DICT_BYTES: u64 = 128 * 1024 * 1024;
/// Hard ceiling on a single Dictionary v2 entry size (`64 KiB`).
pub const MAX_DICT_ENTRY_BYTES: usize = 64 * 1024;
/// Hard ceiling on `ExplicitHistogram` boundaries (`1024`).
pub const MAX_HISTOGRAM_BOUNDARIES: usize = 1024;
/// Hard ceiling on `Summary` quantiles (`64`).
pub const MAX_SUMMARY_QUANTILES: usize = 64;
/// Hard ceiling for Codec `0x02` frames (`8 KiB`).
pub const MAX_COLUMNAR_FRAME_SIZE: u32 = 8192;
/// Maximum rows in a single Codec `0x02` batch.
pub const MAX_COLUMNAR_ROWS: usize = 256;
/// Maximum total CSR attributes in a single Codec `0x02` batch.
pub const MAX_COLUMNAR_ATTRS: usize = 4096;
/// Maximum recursive nesting depth for `AnyValue` (`ARRAY` / `KVLIST`).
pub const MAX_TLV_DEPTH: usize = 64;
/// Maximum number of SPSC shards per lane (`0..=63`).
pub const MAX_SPSC_SHARDS: u32 = 63;

/// Frame envelope header size (`8 B`).
pub const FRAME_ENVELOPE_SIZE: usize = 8;

/// Feature flag bit masks in `FileHeader.feature_flags`.
pub mod feature_flags {
    pub const HAS_FUTEX_WAKEUP: u32 = 0x0000_0001;
    pub const HAS_COLUMNAR_SOA: u32 = 0x0000_0002;
    pub const HAS_MMAP_STAGED_SOA: u32 = 0x0000_0004;
    pub const HAS_ATTR_SET_DICT: u32 = 0x0000_0008;
    pub const HAS_UDS_DOORBELL: u32 = 0x0000_0010;
    pub const HAS_BACKPRESSURE_WAKEUP: u32 = 0x0000_0020;
    pub const HAS_FILE_PRIORITY: u32 = 0x0000_0040;
    pub const ALL_KNOWN_MASK: u32 = HAS_FUTEX_WAKEUP
        | HAS_COLUMNAR_SOA
        | HAS_MMAP_STAGED_SOA
        | HAS_ATTR_SET_DICT
        | HAS_UDS_DOORBELL
        | HAS_BACKPRESSURE_WAKEUP
        | HAS_FILE_PRIORITY;
}

/// Per-file policy flags packed in byte `61` of `FileHeader` when `HAS_FILE_PRIORITY` is set (ADR-010).
pub mod file_policy_flags {
    /// Requests that the collector apply per-file `ExportBackpressure::Block` on this file even
    /// when the collector's global `--export-backpressure` default is `drop`.
    pub const REQUEST_COLLECTOR_BACKPRESSURE_BLOCK: u8 = 0x01;
    pub const KNOWN_MASK: u8 = REQUEST_COLLECTOR_BACKPRESSURE_BLOCK;
}

/// Priority class stored in byte `60` of `FileHeader` when `HAS_FILE_PRIORITY` is set (ADR-010).
///
/// Encoding intentionally assigns `0 = Normal` so legacy v2.0 files (`reserved_0 = 0`) default to `Normal`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum FilePriority {
    /// Default priority (also assumed for v2.0 files without `HAS_FILE_PRIORITY`).
    #[default]
    Normal = 0,
    /// Highest priority (P0 — e.g., audit logs, head-sampled traces, SLO metrics).
    Critical = 1,
    /// Elevated priority (P1).
    High = 2,
    /// Lowest priority (P3 — e.g., high-volume access/debug telemetry).
    BestEffort = 3,
}

impl FilePriority {
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Normal),
            1 => Some(Self::Critical),
            2 => Some(Self::High),
            3 => Some(Self::BestEffort),
            _ => None,
        }
    }

    /// Strict scheduling rank where smaller values have higher priority (`Critical=0 < High=1 < Normal=2 < BestEffort=3`).
    #[inline]
    pub const fn rank(self) -> u8 {
        match self {
            Self::Critical => 0,
            Self::High => 1,
            Self::Normal => 2,
            Self::BestEffort => 3,
        }
    }
}

/// Producer lifecycle state stored in `FileHeader.producer_state` (offset `72`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum ProducerState {
    Init = 0,
    Active = 1,
    Draining = 2,
    Closed = 3,
}

impl ProducerState {
    pub fn from_u32(v: u32) -> Option<Self> {
        match v {
            0 => Some(Self::Init),
            1 => Some(Self::Active),
            2 => Some(Self::Draining),
            3 => Some(Self::Closed),
            _ => None,
        }
    }
}

/// Signal kind identifier used in `LaneDescriptor` and `FrameEnvelope`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum SignalKind {
    Padding = 0,
    Metrics = 1,
    Traces = 2,
    Logs = 3,
}

impl SignalKind {
    pub fn from_u8(v: u8) -> Result<Self, ProtocolError> {
        match v {
            0 => Ok(Self::Padding),
            1 => Ok(Self::Metrics),
            2 => Ok(Self::Traces),
            3 => Ok(Self::Logs),
            other => Err(ProtocolError::InvalidSignalKind(other)),
        }
    }

    pub fn lane_index(self) -> Option<usize> {
        match self {
            Self::Metrics => Some(0),
            Self::Traces => Some(1),
            Self::Logs => Some(2),
            Self::Padding => None,
        }
    }
}

/// Codec identifier stored in `FrameEnvelope.codec_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum CodecId {
    CompactBinary = 0x01,
    ColumnarSoa = 0x02,
    LegacyProtobuf = 0x03,
    Padding = 0xFF,
}

impl CodecId {
    pub fn from_u8(v: u8) -> Result<Self, ProtocolError> {
        match v {
            0x01 => Ok(Self::CompactBinary),
            0x02 => Ok(Self::ColumnarSoa),
            0x03 => Ok(Self::LegacyProtobuf),
            0xFF => Ok(Self::Padding),
            other => Err(ProtocolError::InvalidCodecId(other)),
        }
    }
}

/// Checked upward alignment of `x` to a power-of-two `align`.
#[inline]
pub const fn checked_align_up(x: usize, align: usize) -> Option<usize> {
    if !align.is_power_of_two() {
        return None;
    }
    match x.checked_add(align - 1) {
        Some(v) => Some(v & !(align - 1)),
        None => None,
    }
}

/// Checked upward alignment of `u64` to a power-of-two `align`.
#[inline]
pub const fn checked_align_up_u64(x: u64, align: u64) -> Option<u64> {
    if !align.is_power_of_two() {
        return None;
    }
    match x.checked_add(align - 1) {
        Some(v) => Some(v & !(align - 1)),
        None => None,
    }
}

/// Aligns `x` upward to a power-of-two `align`.
#[inline]
pub const fn align_up(x: usize, align: usize) -> usize {
    debug_assert!(align.is_power_of_two());
    match checked_align_up(x, align) {
        Some(v) => v,
        None => panic!("align_up overflow"),
    }
}

/// Aligns `u64` upward to a power-of-two `align`.
#[inline]
pub const fn align_up_u64(x: u64, align: u64) -> u64 {
    debug_assert!(align.is_power_of_two());
    match checked_align_up_u64(x, align) {
        Some(v) => v,
        None => panic!("align_up_u64 overflow"),
    }
}

/// Plain-data snapshot of the `256 B` File Header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileHeader {
    pub magic: [u8; 8],
    pub version: u32,
    pub feature_flags: u32,
    pub start_time_unix_nano: u64,
    pub lane_dir_offset: u64,
    pub dict_offset: u64,
    pub max_dict_bytes: u64,
    pub file_generation: u64,
    pub producer_pid: u32,
    pub reserved_0: u32,
    pub producer_heartbeat_ns: u64,
    pub producer_state: u32,
    pub collector_pid: u32,
    pub collector_heartbeat_ns: u64,
    pub dropped_frames: u64,
    pub dropped_bytes: u64,
    pub backpressure_waits: u64,
    pub shed_frames: u64,
    pub wait_state: u32,
    pub wake_epoch: u32,
    pub producer_waiters: u32,
    pub space_epoch: u32,
}

impl FileHeader {
    /// Serializes this File Header into an exact `256`-byte little-endian array.
    pub fn encode(&self) -> [u8; FILE_HEADER_SIZE] {
        let mut buf = [0u8; FILE_HEADER_SIZE];
        // CL0 (0..64)
        buf[0..8].copy_from_slice(&self.magic);
        buf[8..12].copy_from_slice(&self.version.to_le_bytes());
        buf[12..16].copy_from_slice(&self.feature_flags.to_le_bytes());
        buf[16..24].copy_from_slice(&self.start_time_unix_nano.to_le_bytes());
        buf[24..32].copy_from_slice(&self.lane_dir_offset.to_le_bytes());
        buf[32..40].copy_from_slice(&self.dict_offset.to_le_bytes());
        buf[40..48].copy_from_slice(&self.max_dict_bytes.to_le_bytes());
        buf[48..56].copy_from_slice(&self.file_generation.to_le_bytes());
        buf[56..60].copy_from_slice(&self.producer_pid.to_le_bytes());
        buf[60..64].copy_from_slice(&self.reserved_0.to_le_bytes());
        // CL1 (64..128)
        buf[64..72].copy_from_slice(&self.producer_heartbeat_ns.to_le_bytes());
        buf[72..76].copy_from_slice(&self.producer_state.to_le_bytes());
        buf[76..80].copy_from_slice(&self.collector_pid.to_le_bytes());
        buf[80..88].copy_from_slice(&self.collector_heartbeat_ns.to_le_bytes());
        buf[88..96].copy_from_slice(&self.dropped_frames.to_le_bytes());
        buf[96..104].copy_from_slice(&self.dropped_bytes.to_le_bytes());
        buf[104..112].copy_from_slice(&self.backpressure_waits.to_le_bytes());
        buf[112..120].copy_from_slice(&self.shed_frames.to_le_bytes());
        // CL2 (128..192)
        buf[128..132].copy_from_slice(&self.wait_state.to_le_bytes());
        buf[132..136].copy_from_slice(&self.wake_epoch.to_le_bytes());
        buf[136..140].copy_from_slice(&self.producer_waiters.to_le_bytes());
        buf[140..144].copy_from_slice(&self.space_epoch.to_le_bytes());
        buf
    }

    /// Parses and validates a `256`-byte File Header.
    pub fn decode(buf: &[u8]) -> Result<Self, ProtocolError> {
        if buf.len() < FILE_HEADER_SIZE {
            return Err(ProtocolError::BufferTooShort {
                expected: FILE_HEADER_SIZE,
                actual: buf.len(),
            });
        }
        let mut magic = [0u8; 8];
        magic.copy_from_slice(&buf[0..8]);
        if magic != MAGIC {
            return Err(ProtocolError::InvalidMagic);
        }
        let version = read_u32_le(buf, 8);
        if version != PROTOCOL_VERSION {
            return Err(ProtocolError::UnsupportedVersion(version));
        }
        let feature_flags = read_u32_le(buf, 12);
        if feature_flags & !feature_flags::ALL_KNOWN_MASK != 0 {
            return Err(ProtocolError::UnknownFlags(feature_flags));
        }
        let start_time_unix_nano = read_u64_le(buf, 16);
        let lane_dir_offset = read_u64_le(buf, 24);
        if lane_dir_offset != LANE_DIR_OFFSET {
            return Err(ProtocolError::InvalidLayout(
                "lane_dir_offset must be 256 in v2",
            ));
        }
        let dict_offset = read_u64_le(buf, 32);
        if !dict_offset.is_multiple_of(64) || dict_offset < FIRST_LANE_OFFSET {
            return Err(ProtocolError::InvalidAlignment {
                offset: dict_offset,
                align: 64,
            });
        }
        let max_dict_bytes = read_u64_le(buf, 40);
        let file_generation = read_u64_le(buf, 48);
        let producer_pid = read_u32_le(buf, 56);
        let reserved_0 = read_u32_le(buf, 60);
        if feature_flags & feature_flags::HAS_FILE_PRIORITY == 0 {
            if reserved_0 != 0 {
                return Err(ProtocolError::NonZeroReserved);
            }
        } else {
            let prio_byte = (reserved_0 & 0xFF) as u8;
            let policy_byte = ((reserved_0 >> 8) & 0xFF) as u8;
            let upper_reserved = reserved_0 >> 16;
            if FilePriority::from_u8(prio_byte).is_none()
                || (policy_byte & !file_policy_flags::KNOWN_MASK) != 0
                || upper_reserved != 0
            {
                return Err(ProtocolError::NonZeroReserved);
            }
        }

        let producer_heartbeat_ns = read_u64_le(buf, 64);
        let producer_state = read_u32_le(buf, 72);
        let collector_pid = read_u32_le(buf, 76);
        let collector_heartbeat_ns = read_u64_le(buf, 80);
        let dropped_frames = read_u64_le(buf, 88);
        let dropped_bytes = read_u64_le(buf, 96);
        let backpressure_waits = read_u64_le(buf, 104);
        let shed_frames = read_u64_le(buf, 112);
        let wait_state = read_u32_le(buf, 128);
        let wake_epoch = read_u32_le(buf, 132);
        let producer_waiters = read_u32_le(buf, 136);
        let space_epoch = read_u32_le(buf, 140);

        Ok(Self {
            magic,
            version,
            feature_flags,
            start_time_unix_nano,
            lane_dir_offset,
            dict_offset,
            max_dict_bytes,
            file_generation,
            producer_pid,
            reserved_0,
            producer_heartbeat_ns,
            producer_state,
            collector_pid,
            collector_heartbeat_ns,
            dropped_frames,
            dropped_bytes,
            backpressure_waits,
            shed_frames,
            wait_state,
            wake_epoch,
            producer_waiters,
            space_epoch,
        })
    }

    /// Encodes `FilePriority` and per-file policy flags into header offset `60..64` (`HAS_FILE_PRIORITY`).
    #[inline]
    pub const fn encode_priority_meta(
        priority: FilePriority,
        request_collector_backpressure_block: bool,
    ) -> u32 {
        let policy = if request_collector_backpressure_block {
            file_policy_flags::REQUEST_COLLECTOR_BACKPRESSURE_BLOCK
        } else {
            0
        };
        (priority as u32) | ((policy as u32) << 8)
    }

    /// Returns this file's declared [`FilePriority`] (`Normal` when `HAS_FILE_PRIORITY` is unset).
    #[inline]
    pub const fn file_priority(&self) -> FilePriority {
        if self.feature_flags & feature_flags::HAS_FILE_PRIORITY == 0 {
            return FilePriority::Normal;
        }
        match FilePriority::from_u8((self.reserved_0 & 0xFF) as u8) {
            Some(p) => p,
            None => FilePriority::Normal,
        }
    }

    /// Returns `true` when this file requests per-file collector `ExportBackpressure::Block`
    /// (`HAS_FILE_PRIORITY` + `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK`).
    #[inline]
    pub const fn requests_collector_backpressure_block(&self) -> bool {
        if self.feature_flags & feature_flags::HAS_FILE_PRIORITY == 0 {
            return false;
        }
        let policy = ((self.reserved_0 >> 8) & 0xFF) as u8;
        (policy & file_policy_flags::REQUEST_COLLECTOR_BACKPRESSURE_BLOCK) != 0
    }

    /// Returns the effective dictionary budget (`64 MiB` when `max_dict_bytes == 0`).
    #[inline]
    pub const fn effective_max_dict_bytes(&self) -> u64 {
        if self.max_dict_bytes == 0 {
            DEFAULT_MAX_DICT_BYTES
        } else {
            self.max_dict_bytes
        }
    }
}

/// Plain-data snapshot of a `64 B` LaneDescriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaneDescriptor {
    pub signal_kind: u32,
    pub num_spsc_shards: u32,
    pub spsc_base_offset: u64,
    pub spsc_shard_capacity: u64,
    pub mpsc_offset: u64,
    pub mpsc_capacity: u64,
    pub max_frame_size: u32,
    pub default_codec: u32,
    pub claimed_spsc_mask: u64,
    pub lane_dropped_frames: u64,
}

impl LaneDescriptor {
    /// Serializes this descriptor into an exact `64`-byte little-endian array.
    pub fn encode(&self) -> [u8; LANE_DESCRIPTOR_SIZE] {
        let mut buf = [0u8; LANE_DESCRIPTOR_SIZE];
        buf[0..4].copy_from_slice(&self.signal_kind.to_le_bytes());
        buf[4..8].copy_from_slice(&self.num_spsc_shards.to_le_bytes());
        buf[8..16].copy_from_slice(&self.spsc_base_offset.to_le_bytes());
        buf[16..24].copy_from_slice(&self.spsc_shard_capacity.to_le_bytes());
        buf[24..32].copy_from_slice(&self.mpsc_offset.to_le_bytes());
        buf[32..40].copy_from_slice(&self.mpsc_capacity.to_le_bytes());
        buf[40..44].copy_from_slice(&self.max_frame_size.to_le_bytes());
        buf[44..48].copy_from_slice(&self.default_codec.to_le_bytes());
        buf[48..56].copy_from_slice(&self.claimed_spsc_mask.to_le_bytes());
        buf[56..64].copy_from_slice(&self.lane_dropped_frames.to_le_bytes());
        buf
    }

    /// Parses and validates a `64`-byte LaneDescriptor at directory slot `slot_index` (`0..3`).
    pub fn decode(buf: &[u8], slot_index: usize) -> Result<Self, ProtocolError> {
        if buf.len() < LANE_DESCRIPTOR_SIZE {
            return Err(ProtocolError::BufferTooShort {
                expected: LANE_DESCRIPTOR_SIZE,
                actual: buf.len(),
            });
        }
        let signal_kind = read_u32_le(buf, 0);
        let expected_kind = (slot_index + 1) as u32;
        if signal_kind != expected_kind {
            return Err(ProtocolError::InvalidSignalKind(signal_kind as u8));
        }
        let num_spsc_shards = read_u32_le(buf, 4);
        if num_spsc_shards > MAX_SPSC_SHARDS {
            return Err(ProtocolError::InvalidLayout("num_spsc_shards > 63"));
        }
        let spsc_base_offset = read_u64_le(buf, 8);
        let spsc_shard_capacity = read_u64_le(buf, 16);
        let mpsc_offset = read_u64_le(buf, 24);
        let mpsc_capacity = read_u64_le(buf, 32);
        let max_frame_size = read_u32_le(buf, 40);
        let default_codec = read_u32_le(buf, 44);
        let claimed_spsc_mask = read_u64_le(buf, 48);
        let lane_dropped_frames = read_u64_le(buf, 56);

        let desc = Self {
            signal_kind,
            num_spsc_shards,
            spsc_base_offset,
            spsc_shard_capacity,
            mpsc_offset,
            mpsc_capacity,
            max_frame_size,
            default_codec,
            claimed_spsc_mask,
            lane_dropped_frames,
        };
        desc.validate()?;
        Ok(desc)
    }

    /// Validates all normative invariants on this lane descriptor.
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if self.num_spsc_shards > MAX_SPSC_SHARDS {
            return Err(ProtocolError::InvalidLayout("num_spsc_shards > 63"));
        }
        if self.num_spsc_shards == 0 {
            if self.spsc_base_offset != 0 || self.spsc_shard_capacity != 0 {
                return Err(ProtocolError::InvalidLayout(
                    "spsc fields must be 0 when num_spsc_shards == 0",
                ));
            }
        } else {
            if !self.spsc_base_offset.is_multiple_of(64)
                || self.spsc_base_offset < FIRST_LANE_OFFSET
            {
                return Err(ProtocolError::InvalidAlignment {
                    offset: self.spsc_base_offset,
                    align: 64,
                });
            }
            if !self.spsc_shard_capacity.is_power_of_two()
                || self.spsc_shard_capacity < MIN_SHARD_CAPACITY
                || self.spsc_shard_capacity > MAX_RING_BYTES
            {
                return Err(ProtocolError::InvalidLayout(
                    "spsc_shard_capacity must be power-of-two in [4096, MAX_RING_BYTES]",
                ));
            }
        }
        if !self.mpsc_offset.is_multiple_of(64) || self.mpsc_offset < FIRST_LANE_OFFSET {
            return Err(ProtocolError::InvalidAlignment {
                offset: self.mpsc_offset,
                align: 64,
            });
        }
        if !self.mpsc_capacity.is_power_of_two()
            || self.mpsc_capacity < MIN_SHARD_CAPACITY
            || self.mpsc_capacity > MAX_RING_BYTES
        {
            return Err(ProtocolError::InvalidLayout(
                "mpsc_capacity must be power-of-two in [4096, MAX_RING_BYTES]",
            ));
        }

        let min_cap = if self.num_spsc_shards > 0 {
            self.spsc_shard_capacity.min(self.mpsc_capacity)
        } else {
            self.mpsc_capacity
        };
        let max_allowed = (min_cap / 8).min(MAX_FRAME_SIZE as u64);
        if self.max_frame_size < MIN_FRAME_SIZE
            || !self.max_frame_size.is_multiple_of(8)
            || (self.max_frame_size as u64) > max_allowed
        {
            return Err(ProtocolError::InvalidLayout(
                "max_frame_size violates 64 <= max_frame_size <= min(min_cap / 8, 64 KiB) (multiple of 8)",
            ));
        }

        if self.default_codec != CodecId::CompactBinary as u32
            && self.default_codec != CodecId::ColumnarSoa as u32
        {
            return Err(ProtocolError::InvalidCodecId(self.default_codec as u8));
        }
        Ok(())
    }

    /// Computes the byte stride of each SPSC shard for the given `feature_flags`.
    #[inline]
    pub const fn spsc_shard_stride(&self, flags: u32) -> u64 {
        let staging = if (flags & feature_flags::HAS_MMAP_STAGED_SOA) != 0 {
            SPSC_STAGING_SLAB_SIZE as u64
        } else {
            0
        };
        SPSC_HEADER_SIZE as u64 + self.spsc_shard_capacity + staging
    }

    /// Byte offset of SPSC shard `index`.
    #[inline]
    pub const fn spsc_shard_offset(&self, index: u32, flags: u32) -> u64 {
        self.spsc_base_offset + (index as u64) * self.spsc_shard_stride(flags)
    }

    /// Byte length of the MPSC overflow shard (header + data buffer).
    #[inline]
    pub const fn mpsc_total_bytes(&self) -> u64 {
        MPSC_HEADER_SIZE as u64 + self.mpsc_capacity
    }
}

/// Configuration for one signal lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LaneConfig {
    pub num_spsc_shards: u32,
    pub spsc_shard_capacity: u64,
    pub mpsc_capacity: u64,
    pub max_frame_size: u32,
    pub default_codec: CodecId,
}

/// Named file sizing presets defined in Spec Section 11.3 / ADR-007.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SizingPreset {
    /// Edge / Light (`2 MiB` ring budget + `8 MiB` dict cap, `S = 0` pure MPSC).
    Edge2MiB,
    /// Standard (`8 MiB` ring budget + `32 MiB` dict cap, `S = 4`). Default.
    Standard8MiB,
    /// High-Throughput (`32 MiB` ring budget + `64 MiB` dict cap, `S = 8`).
    HighThroughput32MiB,
    /// Extreme (`128 MiB` ring budget + `128 MiB` dict cap, `S = 16`).
    Extreme128MiB,
}

/// Full configuration used to create a new OTLP-MMAP v2 file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileConfig {
    pub metrics: LaneConfig,
    pub traces: LaneConfig,
    pub logs: LaneConfig,
    pub initial_dict_capacity: u64,
    pub max_dict_bytes: u64,
    pub feature_flags: u32,
    pub tombstone_timeout_ms: u32,
    /// Multi-file priority class (`ADR-010`, encoded via `HAS_FILE_PRIORITY` when non-default).
    pub file_priority: FilePriority,
    /// When `true`, sets `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK` so the collector applies
    /// per-file `ExportBackpressure::Block` on this file even when global default is `drop`.
    pub request_collector_backpressure_block: bool,
}

impl FileConfig {
    /// Builds a configuration from one of the 4 normative sizing presets.
    pub fn from_preset(preset: SizingPreset) -> Self {
        let default_flags = feature_flags::HAS_FUTEX_WAKEUP
            | feature_flags::HAS_COLUMNAR_SOA
            | feature_flags::HAS_ATTR_SET_DICT;
        match preset {
            SizingPreset::Edge2MiB => Self {
                metrics: LaneConfig {
                    num_spsc_shards: 0,
                    spsc_shard_capacity: 0,
                    mpsc_capacity: 512 * 1024,
                    max_frame_size: 8192,
                    default_codec: CodecId::ColumnarSoa,
                },
                traces: LaneConfig {
                    num_spsc_shards: 0,
                    spsc_shard_capacity: 0,
                    mpsc_capacity: 1024 * 1024,
                    max_frame_size: 4096,
                    default_codec: CodecId::CompactBinary,
                },
                logs: LaneConfig {
                    num_spsc_shards: 0,
                    spsc_shard_capacity: 0,
                    mpsc_capacity: 512 * 1024,
                    max_frame_size: 4096,
                    default_codec: CodecId::CompactBinary,
                },
                initial_dict_capacity: 64 * 1024,
                max_dict_bytes: 8 * 1024 * 1024,
                feature_flags: default_flags,
                tombstone_timeout_ms: DEFAULT_TOMBSTONE_TIMEOUT_MS,
                file_priority: FilePriority::Normal,
                request_collector_backpressure_block: false,
            },
            SizingPreset::Standard8MiB => Self {
                metrics: LaneConfig {
                    num_spsc_shards: 4,
                    spsc_shard_capacity: 256 * 1024,
                    mpsc_capacity: 1024 * 1024,
                    max_frame_size: 8192,
                    default_codec: CodecId::ColumnarSoa,
                },
                traces: LaneConfig {
                    num_spsc_shards: 4,
                    spsc_shard_capacity: 512 * 1024,
                    mpsc_capacity: 2 * 1024 * 1024,
                    max_frame_size: 4096,
                    default_codec: CodecId::CompactBinary,
                },
                logs: LaneConfig {
                    num_spsc_shards: 4,
                    spsc_shard_capacity: 256 * 1024,
                    mpsc_capacity: 1024 * 1024,
                    max_frame_size: 4096,
                    default_codec: CodecId::CompactBinary,
                },
                initial_dict_capacity: 64 * 1024,
                max_dict_bytes: 32 * 1024 * 1024,
                feature_flags: default_flags,
                tombstone_timeout_ms: DEFAULT_TOMBSTONE_TIMEOUT_MS,
                file_priority: FilePriority::Normal,
                request_collector_backpressure_block: false,
            },
            SizingPreset::HighThroughput32MiB => Self {
                metrics: LaneConfig {
                    num_spsc_shards: 8,
                    spsc_shard_capacity: 512 * 1024,
                    mpsc_capacity: 4 * 1024 * 1024,
                    max_frame_size: 8192,
                    default_codec: CodecId::ColumnarSoa,
                },
                traces: LaneConfig {
                    num_spsc_shards: 8,
                    spsc_shard_capacity: 1024 * 1024,
                    mpsc_capacity: 8 * 1024 * 1024,
                    max_frame_size: 4096,
                    default_codec: CodecId::CompactBinary,
                },
                logs: LaneConfig {
                    num_spsc_shards: 8,
                    spsc_shard_capacity: 512 * 1024,
                    mpsc_capacity: 4 * 1024 * 1024,
                    max_frame_size: 4096,
                    default_codec: CodecId::CompactBinary,
                },
                initial_dict_capacity: 256 * 1024,
                max_dict_bytes: 64 * 1024 * 1024,
                feature_flags: default_flags,
                tombstone_timeout_ms: DEFAULT_TOMBSTONE_TIMEOUT_MS,
                file_priority: FilePriority::Normal,
                request_collector_backpressure_block: false,
            },
            SizingPreset::Extreme128MiB => Self {
                metrics: LaneConfig {
                    num_spsc_shards: 16,
                    spsc_shard_capacity: 1024 * 1024,
                    mpsc_capacity: 16 * 1024 * 1024,
                    max_frame_size: 8192,
                    default_codec: CodecId::ColumnarSoa,
                },
                traces: LaneConfig {
                    num_spsc_shards: 16,
                    spsc_shard_capacity: 2 * 1024 * 1024,
                    mpsc_capacity: 32 * 1024 * 1024,
                    max_frame_size: 4096,
                    default_codec: CodecId::CompactBinary,
                },
                logs: LaneConfig {
                    num_spsc_shards: 16,
                    spsc_shard_capacity: 1024 * 1024,
                    mpsc_capacity: 16 * 1024 * 1024,
                    max_frame_size: 4096,
                    default_codec: CodecId::CompactBinary,
                },
                initial_dict_capacity: 512 * 1024,
                max_dict_bytes: 128 * 1024 * 1024,
                feature_flags: default_flags,
                tombstone_timeout_ms: DEFAULT_TOMBSTONE_TIMEOUT_MS,
                file_priority: FilePriority::Normal,
                request_collector_backpressure_block: false,
            },
        }
    }

    /// Minimal pure-MPSC layout matching `spec/CONFORMANCE_VECTORS.md` (`S = 0`, `4 KiB` per lane).
    pub fn minimal_conformance() -> Self {
        Self {
            metrics: LaneConfig {
                num_spsc_shards: 0,
                spsc_shard_capacity: 0,
                mpsc_capacity: 4096,
                max_frame_size: 512,
                default_codec: CodecId::ColumnarSoa,
            },
            traces: LaneConfig {
                num_spsc_shards: 0,
                spsc_shard_capacity: 0,
                mpsc_capacity: 4096,
                max_frame_size: 512,
                default_codec: CodecId::CompactBinary,
            },
            logs: LaneConfig {
                num_spsc_shards: 0,
                spsc_shard_capacity: 0,
                mpsc_capacity: 4096,
                max_frame_size: 512,
                default_codec: CodecId::CompactBinary,
            },
            initial_dict_capacity: 4096,
            max_dict_bytes: DEFAULT_MAX_DICT_BYTES,
            feature_flags: feature_flags::HAS_FUTEX_WAKEUP
                | feature_flags::HAS_COLUMNAR_SOA
                | feature_flags::HAS_ATTR_SET_DICT,
            tombstone_timeout_ms: DEFAULT_TOMBSTONE_TIMEOUT_MS,
            file_priority: FilePriority::Normal,
            request_collector_backpressure_block: false,
        }
    }

    /// Computes exact 64-byte aligned offsets for all 3 lanes and the dictionary.
    pub fn compute_layout(&self) -> Result<ComputedLayout, CoreError> {
        if self.feature_flags & !feature_flags::ALL_KNOWN_MASK != 0 {
            return Err(ProtocolError::UnknownFlags(self.feature_flags).into());
        }
        if self.initial_dict_capacity < DICT_HEADER_SIZE as u64 {
            return Err(CoreError::InvalidConfig(
                "initial_dict_capacity must be >= 64",
            ));
        }
        let effective_max_dict = if self.max_dict_bytes == 0 {
            DEFAULT_MAX_DICT_BYTES
        } else {
            self.max_dict_bytes
        };
        if self.initial_dict_capacity > effective_max_dict {
            return Err(CoreError::InvalidConfig(
                "initial_dict_capacity exceeds max_dict_bytes",
            ));
        }

        let mut cursor = FIRST_LANE_OFFSET;
        let lane_cfgs = [
            (SignalKind::Metrics, self.metrics),
            (SignalKind::Traces, self.traces),
            (SignalKind::Logs, self.logs),
        ];

        let mut descriptors = Vec::with_capacity(NUM_LANES);
        for (signal, cfg) in lane_cfgs {
            let (spsc_base, spsc_cap) = if cfg.num_spsc_shards > 0 {
                let base = align_up_u64(cursor, 64);
                let staging = if (self.feature_flags & feature_flags::HAS_MMAP_STAGED_SOA) != 0 {
                    SPSC_STAGING_SLAB_SIZE as u64
                } else {
                    0
                };
                let stride = SPSC_HEADER_SIZE as u64 + cfg.spsc_shard_capacity + staging;
                cursor = base
                    .checked_add(
                        stride
                            .checked_mul(cfg.num_spsc_shards as u64)
                            .ok_or(CoreError::InvalidConfig("SPSC lane byte size overflow"))?,
                    )
                    .ok_or(CoreError::InvalidConfig("file offset overflow"))?;
                (base, cfg.spsc_shard_capacity)
            } else {
                (0, 0)
            };

            let mpsc_offset = align_up_u64(cursor, 64);
            cursor = mpsc_offset
                .checked_add(MPSC_HEADER_SIZE as u64)
                .and_then(|v| v.checked_add(cfg.mpsc_capacity))
                .ok_or(CoreError::InvalidConfig("MPSC offset overflow"))?;

            let desc = LaneDescriptor {
                signal_kind: signal as u32,
                num_spsc_shards: cfg.num_spsc_shards,
                spsc_base_offset: spsc_base,
                spsc_shard_capacity: spsc_cap,
                mpsc_offset,
                mpsc_capacity: cfg.mpsc_capacity,
                max_frame_size: cfg.max_frame_size,
                default_codec: cfg.default_codec as u32,
                claimed_spsc_mask: 0,
                lane_dropped_frames: 0,
            };
            desc.validate()?;
            descriptors.push(desc);
        }

        let dict_offset = align_up_u64(cursor, 64);
        let initial_file_len = dict_offset
            .checked_add(self.initial_dict_capacity)
            .ok_or(CoreError::InvalidConfig("initial file length overflow"))?;

        let lanes: [LaneDescriptor; NUM_LANES] = descriptors
            .try_into()
            .map_err(|_| CoreError::InvalidConfig("expected 3 lanes"))?;

        Ok(ComputedLayout {
            lanes,
            dict_offset,
            initial_file_len,
        })
    }
}

impl Default for FileConfig {
    fn default() -> Self {
        Self::from_preset(SizingPreset::Standard8MiB)
    }
}

/// Resolved non-overlapping physical offsets for a v2 file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComputedLayout {
    pub lanes: [LaneDescriptor; NUM_LANES],
    pub dict_offset: u64,
    pub initial_file_len: u64,
}

/// Validates that all header, lane, shard, and dictionary regions fit within `file_len`
/// and hard security ceilings (`MAX_FILE_SIZE`, `MAX_RING_BYTES`, `MAX_DICT_BYTES`),
/// and that no two regions overlap.
pub fn validate_file_regions(
    header: &FileHeader,
    lanes: &[LaneDescriptor; NUM_LANES],
    file_len: u64,
) -> Result<(), ProtocolError> {
    if file_len > MAX_FILE_SIZE {
        return Err(ProtocolError::InvalidLayout(
            "file exceeds MAX_FILE_SIZE (256 MiB)",
        ));
    }
    if header.effective_max_dict_bytes() > MAX_DICT_BYTES {
        return Err(ProtocolError::InvalidLayout(
            "max_dict_bytes exceeds MAX_DICT_BYTES (128 MiB)",
        ));
    }
    if header.dict_offset > file_len {
        return Err(ProtocolError::InvalidLayout(
            "file shorter than dict_offset",
        ));
    }

    let mut intervals: Vec<(u64, u64)> = Vec::with_capacity(16);
    intervals.push((0, FILE_HEADER_SIZE as u64));
    intervals.push((
        header.lane_dir_offset,
        header.lane_dir_offset + LANE_DIR_SIZE as u64,
    ));

    let mut total_ring_bytes: u64 = 0;
    for lane in lanes {
        lane.validate()?;
        if lane.num_spsc_shards > 0 {
            let spsc_data = lane
                .spsc_shard_capacity
                .checked_mul(lane.num_spsc_shards as u64)
                .ok_or(ProtocolError::InvalidLayout("spsc data size overflow"))?;
            total_ring_bytes = total_ring_bytes
                .checked_add(spsc_data)
                .ok_or(ProtocolError::InvalidLayout("total ring bytes overflow"))?;
            let stride = lane.spsc_shard_stride(header.feature_flags);
            let total = stride
                .checked_mul(lane.num_spsc_shards as u64)
                .ok_or(ProtocolError::InvalidLayout("spsc size overflow"))?;
            let end = lane
                .spsc_base_offset
                .checked_add(total)
                .ok_or(ProtocolError::InvalidLayout("spsc end overflow"))?;
            if end > header.dict_offset {
                return Err(ProtocolError::InvalidLayout(
                    "SPSC lane extends past dict_offset",
                ));
            }
            intervals.push((lane.spsc_base_offset, end));
        }
        total_ring_bytes = total_ring_bytes
            .checked_add(lane.mpsc_capacity)
            .ok_or(ProtocolError::InvalidLayout("total ring bytes overflow"))?;
        let mpsc_end = lane
            .mpsc_offset
            .checked_add(lane.mpsc_total_bytes())
            .ok_or(ProtocolError::InvalidLayout("mpsc end overflow"))?;
        if mpsc_end > header.dict_offset {
            return Err(ProtocolError::InvalidLayout(
                "MPSC lane extends past dict_offset",
            ));
        }
        intervals.push((lane.mpsc_offset, mpsc_end));
    }

    if total_ring_bytes > MAX_RING_BYTES {
        return Err(ProtocolError::InvalidLayout(
            "total ring capacity exceeds MAX_RING_BYTES (128 MiB)",
        ));
    }
    // Cap dict_offset to MAX_RING_BYTES + 1 MiB (headers/staging slabs) to reject sparse gaps.
    if header.dict_offset > MAX_RING_BYTES.saturating_add(1024 * 1024) {
        return Err(ProtocolError::InvalidLayout(
            "dict_offset exceeds ring region ceiling",
        ));
    }

    let dict_min_end = header
        .dict_offset
        .checked_add(DICT_HEADER_SIZE as u64)
        .ok_or(ProtocolError::InvalidLayout("dict end overflow"))?;
    intervals.push((header.dict_offset, file_len));

    if dict_min_end > file_len {
        return Err(ProtocolError::InvalidLayout(
            "dictionary header exceeds file length",
        ));
    }

    for &(start, end) in &intervals {
        if start > end || end > file_len {
            return Err(ProtocolError::InvalidLayout(
                "region exceeds mapped file length",
            ));
        }
    }

    intervals.sort_unstable_by_key(|&(start, _)| start);
    for pair in intervals.windows(2) {
        if pair[0].1 > pair[1].0 {
            return Err(ProtocolError::InvalidLayout("overlapping file regions"));
        }
    }
    Ok(())
}

#[inline]
pub(crate) fn read_u16_le(buf: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([buf[off], buf[off + 1]])
}

#[inline]
pub(crate) fn read_u32_le(buf: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}

#[inline]
pub(crate) fn read_i32_le(buf: &[u8], off: usize) -> i32 {
    i32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}

#[inline]
pub(crate) fn read_u64_le(buf: &[u8], off: usize) -> u64 {
    u64::from_le_bytes([
        buf[off],
        buf[off + 1],
        buf[off + 2],
        buf[off + 3],
        buf[off + 4],
        buf[off + 5],
        buf[off + 6],
        buf[off + 7],
    ])
}

#[inline]
pub(crate) fn read_i64_le(buf: &[u8], off: usize) -> i64 {
    i64::from_le_bytes([
        buf[off],
        buf[off + 1],
        buf[off + 2],
        buf[off + 3],
        buf[off + 4],
        buf[off + 5],
        buf[off + 6],
        buf[off + 7],
    ])
}

#[inline]
pub(crate) fn read_f64_le(buf: &[u8], off: usize) -> f64 {
    f64::from_bits(read_u64_le(buf, off))
}
