//! `otlp-mmap-core`: Clean-room OTLP-MMAP v2 shared-memory transport, pure binary
//! Dictionary v2, and zero-copy dual-mode wire codecs (`0x01` and `0x02`).
//!
//! Zero protobuf dependency on the mmap wire. Every wire codec, dictionary parser,
//! and ring logic module compiles under `#![deny(unsafe_code)]`; `unsafe` is strictly
//! isolated inside [`shm`].

pub mod codec01;
pub mod codec02;
pub mod dict;
pub mod dict_codec;
pub mod error;
pub mod file;
pub mod layout;
pub mod ring;
pub mod shm;
pub mod tlv;
pub mod wakeup;

pub use codec01::{
    FrameEnvelope, LinkRecordIter, LinkRecordView, LinkRecordWrite, LogEventView, LogEventWrite,
    MeasurementView, MeasurementWrite, MetricValue, SpanEventBodyView, SpanEventBodyWrite,
    SpanEventKind, SpanEventView, SpanEventWrite, decode_log_event, decode_measurement,
    decode_span_event, encode_framed, encode_log_event, encode_measurement, encode_span_event,
};
pub use codec02::{
    ColumnarBatchHeader, ColumnarCsrView, ColumnarRowAttrIter, ExemplarEntry, LogAuxView,
    LogsBatchBuilder, LogsBatchView, MetricsBatchBuilder, MetricsBatchView, TraceAuxView,
    TraceAuxWrite, TracesBatchBuilder, TracesBatchView, decode_logs_batch, decode_metrics_batch,
    decode_traces_batch,
};
pub use dict::{DictionaryReader, DictionaryWriter};
pub use dict_codec::{
    AggregationConfig, AggregationKind, AttributeSetEntry, DictEntry, DictEntryKind,
    EntityRefEntry, MetricRefEntry, ResourceEntry, ScopeEntry, Temporality,
};
pub use error::{CoreError, DictError, ProtocolError, RingWriteError};
pub use file::{
    FileStats, MmapReader, MmapWriter, OverflowConfig, OverflowMode, OverflowProfile,
    SpscShardLease,
};
pub use layout::{
    CodecId, ComputedLayout, FileConfig, FileHeader, FilePriority, LaneConfig, LaneDescriptor,
    ProducerState, SignalKind, SizingPreset, align_up, feature_flags, file_policy_flags,
};
pub use tlv::{
    AnyValueRef, AnyValueView, OwnedAnyValue, OwnedTlvAttr, SliceReader, SliceWriter, SpanContext,
    TlvAttrIter, TlvAttrRef, TlvAttrView,
};
