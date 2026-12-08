//! `otlp-mmap-pybindings`: PyO3 bindings for OTLP-MMAP v2 shared-memory transport.
//!
//! Wraps `otlp-mmap-core` and `otlp-mmap-sdk` with:
//! - GIL release (`py.detach`) during mmap writes, dictionary ops, flushes, shutdown, and readback
//! - Fast thread-local Rust xorshift64* PRNG for trace/span ID generation
//! - Lossless `AttributeSet` interning cache
//! - Crash-immediate Codec `0x01` Traces & Logs and bounded Codec `0x02` Metrics micro-batcher
//! - Zero dictionary spilling on oversized telemetry frames
//! - `TestReader` wrapping `otlp_mmap_core::MmapReader` for full Python readback & conformance tests

mod convert;
mod reader;
mod writer;

use otlp_mmap_core::shm::now_unix_nanos;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use reader::TestReader;
use writer::{
    MmapWriter, bump_fork_epoch, fork_epoch, standalone_next_span_id, standalone_next_trace_id,
};

/// Internal hook registered via `os.register_at_fork(after_in_child=...)` so fork detection
/// on the hot path is a single atomic load with zero `getpid()` syscalls.
#[pyfunction]
fn _on_after_fork() {
    bump_fork_epoch();
}

/// Returns the current process fork generation counter.
#[pyfunction]
fn _fork_epoch() -> u64 {
    fork_epoch()
}

/// Generates a non-zero 128-bit W3C Trace ID as an unsigned Python `int`.
#[pyfunction]
fn next_trace_id() -> u128 {
    u128::from_be_bytes(standalone_next_trace_id())
}

/// Generates a non-zero 64-bit W3C Span ID as an unsigned Python `int`.
#[pyfunction]
fn next_span_id() -> u64 {
    u64::from_be_bytes(standalone_next_span_id())
}

/// Generates a non-zero 16-byte W3C Trace ID as `bytes`.
#[pyfunction]
fn next_trace_id_bytes<'py>(py: Python<'py>) -> Bound<'py, PyBytes> {
    PyBytes::new(py, &standalone_next_trace_id())
}

/// Generates a non-zero 8-byte W3C Span ID as `bytes`.
#[pyfunction]
fn next_span_id_bytes<'py>(py: Python<'py>) -> Bound<'py, PyBytes> {
    PyBytes::new(py, &standalone_next_span_id())
}

/// Returns current UNIX epoch timestamp in nanoseconds.
#[pyfunction]
fn now_unix_nano() -> u64 {
    now_unix_nanos()
}

#[pymodule]
fn otlp_mmap_pybindings(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<MmapWriter>()?;
    m.add_class::<TestReader>()?;
    m.add_function(wrap_pyfunction!(next_trace_id, m)?)?;
    m.add_function(wrap_pyfunction!(next_span_id, m)?)?;
    m.add_function(wrap_pyfunction!(next_trace_id_bytes, m)?)?;
    m.add_function(wrap_pyfunction!(next_span_id_bytes, m)?)?;
    m.add_function(wrap_pyfunction!(now_unix_nano, m)?)?;
    m.add_function(wrap_pyfunction!(_on_after_fork, m)?)?;
    m.add_function(wrap_pyfunction!(_fork_epoch, m)?)?;

    // Automatically register the post-fork epoch bump with Python's `os.register_at_fork`
    // on POSIX platforms so even direct users of `otlp_mmap_pybindings` get zero-syscall
    // fork safety without calling `getpid()` on every telemetry write.
    if let Ok(os_mod) = m.py().import("os")
        && let Ok(reg) = os_mod.getattr("register_at_fork")
        && let Ok(cb) = m.getattr("_on_after_fork")
    {
        let kwargs = pyo3::types::PyDict::new(m.py());
        let _ = kwargs.set_item("after_in_child", cb);
        let _ = reg.call((), Some(&kwargs));
    }

    // Protocol & Signal constants
    m.add("SIGNAL_METRICS", 1u8)?;
    m.add("SIGNAL_TRACES", 2u8)?;
    m.add("SIGNAL_LOGS", 3u8)?;
    m.add("CODEC_COMPACT_BINARY", 0x01u8)?;
    m.add("CODEC_COLUMNAR_SOA", 0x02u8)?;
    m.add("PRODUCER_STATE_INIT", 0u32)?;
    m.add("PRODUCER_STATE_ACTIVE", 1u32)?;
    m.add("PRODUCER_STATE_DRAINING", 2u32)?;
    m.add("PRODUCER_STATE_CLOSED", 3u32)?;
    Ok(())
}
