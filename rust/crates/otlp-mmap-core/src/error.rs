#![deny(unsafe_code)]

use thiserror::Error;

/// Top-level error type for `otlp-mmap-core`.
#[derive(Debug, Error)]
pub enum CoreError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),

    #[error("dictionary error: {0}")]
    Dict(#[from] DictError),

    #[error("ring write error: {0}")]
    RingWrite(#[from] RingWriteError),

    #[error("invalid configuration: {0}")]
    InvalidConfig(&'static str),
}

/// Errors encountered while validating file headers, lanes, frames, or codecs.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    #[error("buffer too short: expected at least {expected} bytes, got {actual}")]
    BufferTooShort { expected: usize, actual: usize },

    #[error("invalid magic bytes")]
    InvalidMagic,

    #[error("unsupported protocol version: {0}")]
    UnsupportedVersion(u32),

    #[error("unknown reserved or feature flag bits: 0x{0:08x}")]
    UnknownFlags(u32),

    #[error("non-zero reserved bytes")]
    NonZeroReserved,

    #[error("invalid alignment: offset {offset} is not aligned to {align}")]
    InvalidAlignment { offset: u64, align: u64 },

    #[error("region out of bounds or overlapping: {0}")]
    InvalidLayout(&'static str),

    #[error("invalid signal kind: {0}")]
    InvalidSignalKind(u8),

    #[error("invalid codec id: 0x{0:02x}")]
    InvalidCodecId(u8),

    #[error("invalid frame length: {len} (max {max_frame_size})")]
    InvalidFrameLen { len: i32, max_frame_size: u32 },

    #[error("invalid value tag: 0x{0:02x}")]
    InvalidValueTag(u8),

    #[error("TLV recursion depth limit ({0}) exceeded")]
    MaxDepthExceeded(usize),

    #[error("invalid UTF-8 string")]
    InvalidUtf8,

    #[error("invalid span event kind: {0}")]
    InvalidSpanEventKind(u8),

    #[error("invalid aggregation kind: {0}")]
    InvalidAggregationKind(u8),

    #[error("invalid temporality: {0}")]
    InvalidTemporality(u8),

    #[error("invalid columnar batch: {0}")]
    InvalidColumnarBatch(&'static str),

    #[error("trailing unconsumed bytes: {0}")]
    TrailingBytes(usize),

    #[error("producer still in INIT state")]
    ProducerInitializing,

    #[error("shared-memory mapping truncated concurrently (SIGBUS quarantined)")]
    MappingTruncated,
}

/// Errors encountered during Dictionary v2 reads or writes.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DictError {
    #[error("invalid dictionary reference: {0}")]
    InvalidRef(u64),

    #[error("dictionary entry kind mismatch: expected {expected}, got {actual}")]
    KindMismatch { expected: u8, actual: u8 },

    #[error("dictionary budget exceeded (max {max_bytes} bytes)")]
    BudgetExceeded { max_bytes: u64 },

    #[error("dictionary entry decode failed: {0}")]
    Decode(#[from] ProtocolError),

    #[error("dictionary I/O error: {0}")]
    Io(String),
}

/// Non-fatal operational errors returned when writing a frame into a ring.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum RingWriteError {
    #[error("frame length {frame_len} exceeds lane max_frame_size {max_frame_size}")]
    MessageTooLarge {
        frame_len: usize,
        max_frame_size: u32,
    },

    #[error("ring buffer is full")]
    Full,
}
