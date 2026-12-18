#![deny(unsafe_code)]

use crate::compact::{CompactLogsBatch, CompactTracesBatch};
use crate::config::{
    CardinalityLimits, CompiledLoggerConfigurator, CompiledPolicyEngine, CompiledViewSet,
    DefaultHistogramAggregation, EffectiveFilePolicy, EntityResourceMerger, ExemplarFilter,
    LogLimits, SignalExporterSpec, SpanLimits, TemporalityPreference, TraceSamplerPolicy,
};
use crate::exporter::{ExportProtocol, OtlpCompression, TelemetryExporter};
use crate::logs::{DEFAULT_MAX_SCOPE_BUCKETS, EventCollector};
use crate::metrics::MetricStorage;
use crate::observability::{
    AdminRoutes, CollectorMetrics, CollectorObservability, DEFAULT_LIVENESS_TIMEOUT,
    OtlpMmapExportProtocol, OtlpMmapExportStatus, OtlpMmapQuarantineReason, OtlpMmapSignal,
    spawn_admin_server,
};
use crate::otap::IpcCompression;
use crate::traces::{ActiveSpans, DEFAULT_MAX_COMPLETED_SPANS};
use ahash::{AHashMap, AHashSet};
use anyhow::Result;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use otlp_mmap_core::codec01::{decode_log_event, decode_measurement, decode_span_event};
use otlp_mmap_core::codec02::{decode_logs_batch, decode_metrics_batch, decode_traces_batch};
use otlp_mmap_core::dict::DictionaryReader;
use otlp_mmap_core::error::ProtocolError;
use otlp_mmap_core::file::{MmapReader, peek_file_generation};
use otlp_mmap_core::layout::{CodecId, FilePriority, SignalKind};
use otlp_mmap_core::shm::{install_sigbus_guard, now_unix_nanos};
use otlp_mmap_core::tlv::OwnedAnyValue;
use parking_lot::{Condvar, Mutex};
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, mpsc};

/// Normative synchronous burst drain limit per sweep (ADR-004).
/// Sized generously (`1024`) so multi-shard lanes (`S` SPSC + MPSC) drain evenly every sweep.
pub const SYNC_DRAIN_BURST: usize = 1024;
const DRAIN_BATCH_BYTES: usize = 512 * 1024;
/// Default maximum concurrent `.otlp` file workers watched by one collector (`R-08`).
pub const DEFAULT_MAX_ACTIVE_FILES: usize = 128;
/// Default maximum `.otlp` files accepted per immediate subdirectory in `--watch-subdirs` mode.
pub const DEFAULT_MAX_FILES_PER_SUBDIR: usize = 4;
/// Default bounded export queue depth per attached `.otlp` file (fair per-tenant isolation).
pub const DEFAULT_PER_FILE_EXPORT_QUEUE_CAP: usize = 64;
/// Dedicated per-file priority signal queue capacity when `--priority-signals` is configured (ADR-010).
const DEFAULT_PER_FILE_PRIORITY_SIGNAL_CAP: usize = 8;

/// Configurable intra-file signal priority mask (`--priority-signals`, ADR-010).
///
/// Defaults to empty (all `false`) so the collector makes zero hard-coded assumptions about
/// whether Metrics, Logs, or Traces are more important for a given workload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PrioritySignals {
    pub metrics: bool,
    pub traces: bool,
    pub logs: bool,
}

impl PrioritySignals {
    /// Parses a comma-separated list of signals (`metrics`, `traces`, `logs`, or `none`/empty).
    pub fn parse_csv(raw: &str) -> Self {
        let mut out = Self::default();
        for tok in raw.split(',') {
            match tok.trim().to_ascii_lowercase().as_str() {
                "metrics" | "metric" => out.metrics = true,
                "traces" | "trace" => out.traces = true,
                "logs" | "log" => out.logs = true,
                _ => {}
            }
        }
        out
    }

    #[inline]
    pub fn matches(&self, msg: &ExportMessage) -> bool {
        match msg {
            ExportMessage::Metrics(_) => self.metrics,
            ExportMessage::Traces(_) | ExportMessage::OtapTraces(_) => self.traces,
            ExportMessage::Logs(_) | ExportMessage::OtapLogs(_) => self.logs,
        }
    }
}

impl std::fmt::Display for PrioritySignals {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut parts = Vec::with_capacity(3);
        if self.metrics {
            parts.push("metrics");
        }
        if self.traces {
            parts.push("traces");
        }
        if self.logs {
            parts.push("logs");
        }
        if parts.is_empty() {
            f.write_str("none")
        } else {
            f.write_str(&parts.join(","))
        }
    }
}

/// Scope at which multi-file `FilePriority` (`HAS_FILE_PRIORITY`, ADR-010) is enforced in `FairExportHub`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum FilePriorityScope {
    /// Default multi-tenant safe mode (`R-12`): round-robin fairly across pod subdirectories first,
    /// then strictly prioritize `Critical -> High -> Normal -> BestEffort` *within* each pod.
    /// Prevents a compromised pod from starving sibling pods by marking a flooding file `Critical`.
    #[default]
    Pod,
    /// Single-tenant global priority mode: drain the globally highest-priority tier with pending
    /// data (`Critical -> High -> Normal -> BestEffort`), round-robining within each tier.
    Global,
}

impl std::fmt::Display for FilePriorityScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pod => f.write_str("pod"),
            Self::Global => f.write_str("global"),
        }
    }
}

/// Collector-side export queue overflow policy when downstream export lags (ADR-010, Spec Section 10.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum ExportBackpressure {
    /// Non-blocking per-file queue drop (default): keeps draining rings and drops excess batches.
    #[default]
    Drop,
    /// Per-file blocking backpressure: pauses only the saturated file's drain thread so backpressure
    /// propagates back into that pod's mmap ring without affecting sibling pods.
    Block,
}

impl std::fmt::Display for ExportBackpressure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Drop => f.write_str("drop"),
            Self::Block => f.write_str("block"),
        }
    }
}

/// RAII guard ensuring a worker's `done` flag is always published even if the thread panics (`R-02`).
struct WorkerDoneGuard(Arc<AtomicBool>);

impl Drop for WorkerDoneGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// RAII guard tracking an attached `.otlp` file worker in `otlp_mmap_collector_active_files`.
struct ActiveFileGuard(Arc<CollectorMetrics>);

impl ActiveFileGuard {
    fn new(metrics: Arc<CollectorMetrics>) -> Self {
        metrics.active_files.inc();
        Self(metrics)
    }
}

impl Drop for ActiveFileGuard {
    fn drop(&mut self) {
        self.0.active_files.dec();
    }
}

/// Returns `true` iff `path` is a regular file WITHOUT following symlinks (`R-03`).
#[inline]
fn is_regular_file_nofollow(path: &Path) -> bool {
    std::fs::symlink_metadata(path)
        .map(|m| m.file_type().is_file())
        .unwrap_or(false)
}

/// Returns `true` iff `path` is a real directory WITHOUT following symlinks (`R-03`).
#[inline]
fn is_dir_nofollow(path: &Path) -> bool {
    std::fs::symlink_metadata(path)
        .map(|m| m.file_type().is_dir())
        .unwrap_or(false)
}

/// Abstraction over a non-blocking bounded export sink (implemented for both `mpsc::Sender`
/// for backwards-compatible callers/tests and `FairExportSender` for multi-pod fairness).
pub trait ExportSink {
    fn try_send_export(
        &self,
        msg: ExportMessage,
    ) -> std::result::Result<(), mpsc::error::TrySendError<ExportMessage>>;
}

impl ExportSink for mpsc::Sender<ExportMessage> {
    #[inline]
    fn try_send_export(
        &self,
        msg: ExportMessage,
    ) -> std::result::Result<(), mpsc::error::TrySendError<ExportMessage>> {
        self.try_send(msg)
    }
}

struct FileExportQueue {
    id: u64,
    /// Logical pod group (parent subdirectory name in `--watch-subdirs` mode, else `"default"`).
    pod_group: String,
    /// Multi-file priority declared via named policy / `HAS_FILE_PRIORITY` (`Normal` default).
    priority: FilePriority,
    /// Per-file prioritized signals (overrides or inherits hub default).
    priority_signals: PrioritySignals,
    /// Dedicated intra-file priority buffer for signals configured via policy `priority_signals`.
    priority_buf: VecDeque<ExportMessage>,
    priority_cap: usize,
    /// Bounded queue for all other batches from this file.
    buf: VecDeque<ExportMessage>,
    cap: usize,
    /// Lock-free fill percentage (`0..=100`) observed by `FileProcessor` for per-lane shedding.
    fill_pct: Arc<AtomicU8>,
    sender_closed: bool,
}

impl FileExportQueue {
    #[inline]
    fn is_empty(&self) -> bool {
        self.priority_buf.is_empty() && self.buf.is_empty()
    }

    #[inline]
    fn update_fill_pct(&self) {
        let pct = ((self.buf.len().saturating_mul(100)) / self.cap.max(1)).min(100) as u8;
        self.fill_pct.store(pct, Ordering::Relaxed);
    }

    #[inline]
    fn pop_next(&mut self) -> Option<ExportMessage> {
        let out = self
            .priority_buf
            .pop_front()
            .or_else(|| self.buf.pop_front());
        self.update_fill_pct();
        out
    }
}

struct FairHubState {
    queues: Vec<FileExportQueue>,
    /// Ordered list of active distinct `pod_group`s for inter-pod round-robin scheduling.
    groups: Vec<String>,
    group_cursor: usize,
    /// Intra-group / global tie-breaking round-robin cursor across `queues`.
    queue_cursor: usize,
    hub_closed: bool,
}

impl FairHubState {
    fn ensure_group(&mut self, pod_group: &str) {
        if !self.groups.iter().any(|g| g == pod_group) {
            self.groups.push(pod_group.to_owned());
        }
    }

    fn prune_empty_groups(&mut self) {
        self.groups
            .retain(|g| self.queues.iter().any(|q| q.pod_group == *g));
        if self.groups.is_empty() {
            self.group_cursor = 0;
        } else {
            self.group_cursor %= self.groups.len();
        }
    }

    fn remove_queue_at(&mut self, idx: usize) {
        self.queues.remove(idx);
        if self.queues.is_empty() {
            self.queue_cursor = 0;
        } else {
            self.queue_cursor %= self.queues.len();
        }
        self.prune_empty_groups();
    }
}

/// Fair per-file & per-pod bounded export queue hub (ADR-009, ADR-010, `R-12`):
/// - In `FilePriorityScope::Pod` (default): round-robins fairly across pod subdirectories first,
///   and within each pod's turn drains its highest-priority non-empty `.otlp` file strictly ahead
///   of lower-priority sibling files (`Critical -> High -> Normal -> BestEffort`).
/// - In `FilePriorityScope::Global`: drains the highest-priority non-empty tier globally,
///   round-robining within that tier.
/// - Optionally prioritizes user-configured `--priority-signals` within each file's queue.
struct FairExportHub {
    next_id: AtomicU64,
    priority_scope: FilePriorityScope,
    #[cfg_attr(not(test), allow(dead_code))]
    priority_signals: PrioritySignals,
    state: Mutex<FairHubState>,
    notify: Notify,
    space_cvar: Condvar,
}

impl FairExportHub {
    fn new(priority_scope: FilePriorityScope, priority_signals: PrioritySignals) -> Self {
        Self {
            next_id: AtomicU64::new(1),
            priority_scope,
            priority_signals,
            state: Mutex::new(FairHubState {
                queues: Vec::new(),
                groups: Vec::new(),
                group_cursor: 0,
                queue_cursor: 0,
                hub_closed: false,
            }),
            notify: Notify::new(),
            space_cvar: Condvar::new(),
        }
    }

    #[cfg(test)]
    fn register_file(
        self: &Arc<Self>,
        pod_group: String,
        priority: FilePriority,
        cap: usize,
        backpressure: ExportBackpressure,
        stop: Arc<AtomicBool>,
        shutdown: Arc<AtomicBool>,
    ) -> FairExportSender {
        self.register_file_with_priority_signals(
            pod_group,
            priority,
            cap,
            backpressure,
            self.priority_signals,
            stop,
            shutdown,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn register_file_with_priority_signals(
        self: &Arc<Self>,
        pod_group: String,
        priority: FilePriority,
        cap: usize,
        backpressure: ExportBackpressure,
        priority_signals: PrioritySignals,
        stop: Arc<AtomicBool>,
        shutdown: Arc<AtomicBool>,
    ) -> FairExportSender {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let cap = cap.max(1);
        let fill_pct = Arc::new(AtomicU8::new(0));
        let mut st = self.state.lock();
        st.ensure_group(&pod_group);
        st.queues.push(FileExportQueue {
            id,
            pod_group,
            priority,
            priority_signals,
            priority_buf: VecDeque::with_capacity(DEFAULT_PER_FILE_PRIORITY_SIGNAL_CAP),
            priority_cap: DEFAULT_PER_FILE_PRIORITY_SIGNAL_CAP,
            buf: VecDeque::with_capacity(cap.min(64)),
            cap,
            fill_pct: Arc::clone(&fill_pct),
            sender_closed: false,
        });
        FairExportSender {
            hub: Arc::clone(self),
            id,
            backpressure,
            fill_pct,
            stop,
            shutdown,
        }
    }

    fn close(&self) {
        let mut st = self.state.lock();
        st.hub_closed = true;
        drop(st);
        self.notify.notify_waiters();
        self.space_cvar.notify_all();
    }

    fn pop_next_locked(&self, st: &mut FairHubState) -> Option<ExportMessage> {
        let n = st.queues.len();
        if n == 0 {
            return None;
        }
        let chosen_idx = match self.priority_scope {
            FilePriorityScope::Pod => {
                let g_len = st.groups.len();
                if g_len == 0 {
                    return None;
                }
                let g_start = st.group_cursor % g_len;
                let mut picked: Option<(usize, usize)> = None;
                for g_step in 0..g_len {
                    let g_idx = (g_start + g_step) % g_len;
                    let group_name = &st.groups[g_idx];
                    // Within this pod group, find the non-empty queue with the highest priority
                    // (lowest `rank()`), breaking ties via `queue_cursor` round-robin.
                    let q_start = st.queue_cursor % n;
                    let mut best: Option<(u8, usize)> = None;
                    for q_step in 0..n {
                        let q_idx = (q_start + q_step) % n;
                        let q = &st.queues[q_idx];
                        if q.pod_group == *group_name && !q.is_empty() {
                            let rank = q.priority.rank();
                            if best.is_none_or(|(best_rank, _)| rank < best_rank) {
                                best = Some((rank, q_idx));
                                if rank == 0 {
                                    break;
                                }
                            }
                        }
                    }
                    if let Some((_, q_idx)) = best {
                        picked = Some((g_idx, q_idx));
                        break;
                    }
                }
                if let Some((g_idx, q_idx)) = picked {
                    st.group_cursor = (g_idx + 1) % g_len;
                    Some(q_idx)
                } else {
                    None
                }
            }
            FilePriorityScope::Global => {
                let q_start = st.queue_cursor % n;
                let mut best: Option<(u8, usize)> = None;
                for q_step in 0..n {
                    let q_idx = (q_start + q_step) % n;
                    let q = &st.queues[q_idx];
                    if !q.is_empty() {
                        let rank = q.priority.rank();
                        if best.is_none_or(|(best_rank, _)| rank < best_rank) {
                            best = Some((rank, q_idx));
                            if rank == 0 {
                                break;
                            }
                        }
                    }
                }
                best.map(|(_, q_idx)| q_idx)
            }
        }?;

        let msg = st.queues[chosen_idx].pop_next()?;
        let remove = st.queues[chosen_idx].sender_closed && st.queues[chosen_idx].is_empty();
        if remove {
            st.remove_queue_at(chosen_idx);
        } else {
            st.queue_cursor = (chosen_idx + 1) % st.queues.len();
        }
        Some(msg)
    }

    async fn recv(&self) -> Option<ExportMessage> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            // Register waiter BEFORE inspecting state so no wakeup can be lost.
            notified.as_mut().enable();

            {
                let mut st = self.state.lock();
                if let Some(msg) = self.pop_next_locked(&mut st) {
                    drop(st);
                    self.space_cvar.notify_all();
                    return Some(msg);
                }
                if st.hub_closed {
                    return None;
                }
            }

            notified.await;
        }
    }
}

struct FairExportSender {
    hub: Arc<FairExportHub>,
    id: u64,
    backpressure: ExportBackpressure,
    fill_pct: Arc<AtomicU8>,
    stop: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
}

impl FairExportSender {
    /// Lock-free current export queue fill percentage (`0..=100`) for per-lane shedding.
    #[inline]
    fn queue_fill_pct(&self) -> u8 {
        self.fill_pct.load(Ordering::Relaxed)
    }

    /// Updates queue priority, cap, backpressure, and priority signals when a `service_name`
    /// policy rule resolves after file open.
    fn update_policy(
        &mut self,
        priority: FilePriority,
        cap: usize,
        backpressure: ExportBackpressure,
        priority_signals: PrioritySignals,
    ) {
        self.backpressure = backpressure;
        let mut st = self.hub.state.lock();
        if let Some(q) = st.queues.iter_mut().find(|q| q.id == self.id) {
            q.priority = priority;
            q.cap = cap.max(1);
            q.priority_signals = priority_signals;
            q.update_fill_pct();
        }
        drop(st);
        self.hub.space_cvar.notify_all();
    }

    /// In `ExportBackpressure::Block` mode, pauses only this file's drain worker while its queue
    /// is full, returning periodically (every `max_wait`) so the worker can refresh
    /// `collector_heartbeat_ns` and check `stop`/`shutdown`.
    fn wait_for_queue_headroom(&self, max_wait: Duration) -> bool {
        if self.backpressure != ExportBackpressure::Block {
            return true;
        }
        let mut st = self.hub.state.lock();
        if st.hub_closed
            || self.stop.load(Ordering::Acquire)
            || self.shutdown.load(Ordering::Acquire)
        {
            return false;
        }
        let Some(q) = st.queues.iter().find(|q| q.id == self.id) else {
            return false;
        };
        if q.buf.len() < q.cap {
            return true;
        }
        self.hub.space_cvar.wait_for(&mut st, max_wait);
        if st.hub_closed
            || self.stop.load(Ordering::Acquire)
            || self.shutdown.load(Ordering::Acquire)
        {
            return false;
        }
        st.queues
            .iter()
            .find(|q| q.id == self.id)
            .is_some_and(|q| q.buf.len() < q.cap)
    }
}

impl ExportSink for FairExportSender {
    fn try_send_export(
        &self,
        msg: ExportMessage,
    ) -> std::result::Result<(), mpsc::error::TrySendError<ExportMessage>> {
        let mut st = self.hub.state.lock();
        loop {
            if st.hub_closed {
                return Err(mpsc::error::TrySendError::Closed(msg));
            }
            let Some(q) = st.queues.iter_mut().find(|q| q.id == self.id) else {
                return Err(mpsc::error::TrySendError::Closed(msg));
            };
            let use_priority_slot = q.priority_signals.matches(&msg);
            if use_priority_slot {
                if q.priority_buf.len() < q.priority_cap {
                    q.priority_buf.push_back(msg);
                    drop(st);
                    self.hub.notify.notify_one();
                    return Ok(());
                }
            } else if q.buf.len() < q.cap {
                q.buf.push_back(msg);
                q.update_fill_pct();
                drop(st);
                self.hub.notify.notify_one();
                return Ok(());
            }

            if self.backpressure != ExportBackpressure::Block
                || self.stop.load(Ordering::Acquire)
                || self.shutdown.load(Ordering::Acquire)
            {
                return Err(mpsc::error::TrySendError::Full(msg));
            }
            // Wait strictly for *this* file's queue to drain a slot (never blocks sibling files).
            self.hub
                .space_cvar
                .wait_for(&mut st, Duration::from_millis(10));
        }
    }
}

impl Drop for FairExportSender {
    fn drop(&mut self) {
        let mut st = self.hub.state.lock();
        if let Some(pos) = st.queues.iter().position(|q| q.id == self.id) {
            st.queues[pos].sender_closed = true;
            if st.queues[pos].is_empty() {
                st.remove_queue_at(pos);
            }
        }
        drop(st);
        self.hub.notify.notify_waiters();
        self.hub.space_cvar.notify_all();
    }
}

/// Discovers candidate `.otlp` files under `cfg`, enforcing `O_NOFOLLOW` symlink checks,
/// strict depth-1 subdirectory bounds (when `watch_subdirs` is enabled), and per-subdir quotas.
pub fn discover_candidate_paths(cfg: &CollectorConfig) -> Vec<PathBuf> {
    let mut candidate_paths = Vec::new();
    if let Some(ref file) = cfg.mmap_file {
        if is_regular_file_nofollow(file) {
            candidate_paths.push(file.clone());
        }
        return candidate_paths;
    }

    let Some(ref dir) = cfg.mmap_dir else {
        return candidate_paths;
    };
    let Ok(entries) = std::fs::read_dir(dir) else {
        return candidate_paths;
    };

    let mut root_files = Vec::new();
    let mut subdirs = Vec::new();
    for entry in entries.flatten() {
        let p = entry.path();
        if p.extension().and_then(|e| e.to_str()) == Some("otlp") && is_regular_file_nofollow(&p) {
            root_files.push(p);
        } else if cfg.watch_subdirs && is_dir_nofollow(&p) {
            subdirs.push(p);
        }
    }
    root_files.sort();
    candidate_paths.extend(root_files);

    if cfg.watch_subdirs {
        subdirs.sort();
        let max_subdirs = cfg.max_active_files.max(1).saturating_mul(2);
        let max_per_subdir = cfg.max_files_per_subdir.max(1);
        for subdir in subdirs.into_iter().take(max_subdirs) {
            let Ok(sub_entries) = std::fs::read_dir(&subdir) else {
                continue;
            };
            let mut sub_files = Vec::new();
            for entry in sub_entries.flatten() {
                let p = entry.path();
                if p.extension().and_then(|e| e.to_str()) == Some("otlp")
                    && is_regular_file_nofollow(&p)
                {
                    sub_files.push(p);
                }
            }
            sub_files.sort();
            if sub_files.len() > max_per_subdir {
                tracing::warn!(
                    subdir = %subdir.display(),
                    found = sub_files.len(),
                    limit = max_per_subdir,
                    "per-subdirectory .otlp file cap reached; ignoring excess files"
                );
                sub_files.truncate(max_per_subdir);
            }
            candidate_paths.extend(sub_files);
        }
    }

    candidate_paths
}

/// Runtime configuration for the OTLP-MMAP collector daemon.
#[derive(Debug, Clone)]
pub struct CollectorConfig {
    pub mmap_file: Option<PathBuf>,
    pub mmap_dir: Option<PathBuf>,
    pub watch_subdirs: bool,
    pub max_files_per_subdir: usize,
    pub otlp_endpoint: String,
    pub export_protocol: ExportProtocol,
    pub otlp_compression: OtlpCompression,
    pub otap_ipc_compression: IpcCompression,
    pub otap_grpc_compression: OtlpCompression,
    /// Per-signal resolved exporter specs (when `endpoint` is empty, inherits top-level fields).
    pub metrics_exporter: SignalExporterSpec,
    pub traces_exporter: SignalExporterSpec,
    pub logs_exporter: SignalExporterSpec,
    pub flush_interval: Duration,
    /// Optional per-signal trace flush interval (`Duration::ZERO` inherits `flush_interval`).
    pub trace_flush_interval: Duration,
    /// Optional per-signal log flush interval (`Duration::ZERO` inherits `flush_interval`).
    pub log_flush_interval: Duration,
    pub metric_interval: Duration,
    pub max_log_batch_size: usize,
    pub max_completed_spans: usize,
    pub max_inflight_spans: usize,
    pub span_stale_timeout: Duration,
    pub max_retries: usize,
    pub max_active_files: usize,
    pub export_concurrency: usize,
    /// Number of independent downstream gRPC/OTAP connections (`0` = auto-match `export_concurrency`).
    pub export_connections: usize,
    pub per_file_export_queue_cap: usize,
    /// Per-file export queue overflow policy (`drop` or `block`, ADR-010).
    pub export_backpressure: ExportBackpressure,
    /// Optional intra-file priority signal mask (default empty = no hard-coded signal assumption).
    pub priority_signals: PrioritySignals,
    /// Scope for multi-file `HAS_FILE_PRIORITY` scheduling (`pod` default or `global`, ADR-010).
    pub file_priority_scope: FilePriorityScope,
    pub enable_sigbus_guard: bool,
    /// Grace window after `shutdown` (`SIGTERM`/`SIGINT`) during which active `.otlp` files keep
    /// draining and exporting before final shutdown (`Duration::ZERO` = immediate shutdown).
    /// Exits early as soon as all watched files transition to `CLOSED` and drain cleanly.
    pub shutdown_drain_grace: Duration,
    /// When `true` (`disabled: true` in OTel declarative config), disables ingest and export.
    pub disabled: bool,
    /// Optional validated root `log_level` from OTel declarative config (`trace`/`debug`/`info`/`warn`/`error`/`off`).
    pub log_level: Option<String>,
    /// Entity-aware collector Resource merger (`fill_missing` default, `override`, `sdk_only`).
    pub resource_merger: Arc<EntityResourceMerger>,
    /// Pre-compiled OpenTelemetry Metric Views (evaluated once per `MetricRef`).
    pub views: Arc<CompiledViewSet>,
    /// Exemplar filter (`trace_based`, `always_on`, `always_off`).
    pub exemplar_filter: ExemplarFilter,
    /// Metric reader temporality preference.
    pub temporality_preference: TemporalityPreference,
    /// Default histogram aggregation preference.
    pub default_histogram_aggregation: DefaultHistogramAggregation,
    /// Per-instrument-family metric series cardinality limits.
    pub cardinality_limits: CardinalityLimits,
    /// Trace span/event/link attribute & count limits.
    pub trace_limits: SpanLimits,
    /// Collector trace sampler gate (`AlwaysOn`, `AlwaysOff`, or opt-in post-sampling).
    pub trace_sampler: TraceSamplerPolicy,
    /// Log attribute limits.
    pub log_limits: LogLimits,
    /// Per-scope cached logger configurator (`enabled`, `minimum_severity`, `trace_based`).
    pub logger_configurator: Arc<CompiledLoggerConfigurator>,
    /// Named file & lane policy engine (`distribution.otlp_mmap.{policies, input.policy_rules}`).
    pub policy_engine: Arc<CompiledPolicyEngine>,
    /// Optional bind address for the lightweight HTTP health server (`/healthz`, `/readyz`).
    /// When set to the same non-zero address as `metrics_addr`, a single unified listener serves
    /// `/healthz`, `/readyz`, and `/metrics`.
    pub health_addr: Option<SocketAddr>,
    /// Optional bind address for the Prometheus `/metrics` exposition server (`text/plain; version=0.0.4`).
    pub metrics_addr: Option<SocketAddr>,
    /// Maximum time the collector discovery loop may go without ticking before `/healthz` reports `503`.
    pub liveness_timeout: Duration,
}

impl CollectorConfig {
    /// Resolves the effective downstream connection pool size (`1..=export_concurrency`).
    /// When `export_connections == 0`, each export worker gets its own dedicated HTTP/2 / OTAP connection.
    #[must_use]
    pub fn effective_export_connections(&self) -> usize {
        let conc = self.export_concurrency.clamp(1, 16);
        if self.export_connections == 0 {
            conc
        } else {
            self.export_connections.clamp(1, conc)
        }
    }

    #[must_use]
    pub fn effective_trace_flush_interval(&self) -> Duration {
        if self.trace_flush_interval.is_zero() {
            self.flush_interval
        } else {
            self.trace_flush_interval
        }
    }

    #[must_use]
    pub fn effective_log_flush_interval(&self) -> Duration {
        if self.log_flush_interval.is_zero() {
            self.flush_interval
        } else {
            self.log_flush_interval
        }
    }

    fn resolve_signal_spec(&self, spec: &SignalExporterSpec) -> SignalExporterSpec {
        if !spec.endpoint.is_empty() {
            return spec.clone();
        }
        SignalExporterSpec {
            protocol: self.export_protocol,
            endpoint: self.otlp_endpoint.clone(),
            timeout: Duration::from_secs(10),
            otlp_compression: self.otlp_compression,
            otap_ipc_compression: self.otap_ipc_compression,
            otap_grpc_compression: self.otap_grpc_compression,
            headers: spec.headers.clone(),
            tls: spec.tls.clone(),
            auth: spec.auth.clone(),
        }
    }

    #[must_use]
    pub fn effective_metrics_exporter(&self) -> SignalExporterSpec {
        self.resolve_signal_spec(&self.metrics_exporter)
    }

    #[must_use]
    pub fn effective_traces_exporter(&self) -> SignalExporterSpec {
        self.resolve_signal_spec(&self.traces_exporter)
    }

    #[must_use]
    pub fn effective_logs_exporter(&self) -> SignalExporterSpec {
        self.resolve_signal_spec(&self.logs_exporter)
    }
}

impl Default for CollectorConfig {
    fn default() -> Self {
        let empty_spec = SignalExporterSpec {
            endpoint: String::new(),
            ..SignalExporterSpec::default()
        };
        Self {
            mmap_file: None,
            mmap_dir: None,
            watch_subdirs: false,
            max_files_per_subdir: DEFAULT_MAX_FILES_PER_SUBDIR,
            otlp_endpoint: "http://127.0.0.1:4317".to_owned(),
            export_protocol: ExportProtocol::Otlp,
            otlp_compression: OtlpCompression::None,
            otap_ipc_compression: IpcCompression::Zstd,
            otap_grpc_compression: OtlpCompression::None,
            metrics_exporter: empty_spec.clone(),
            traces_exporter: empty_spec.clone(),
            logs_exporter: empty_spec,
            flush_interval: Duration::from_millis(1000),
            trace_flush_interval: Duration::ZERO,
            log_flush_interval: Duration::ZERO,
            metric_interval: Duration::from_millis(1000),
            max_log_batch_size: 2048,
            max_completed_spans: DEFAULT_MAX_COMPLETED_SPANS,
            max_inflight_spans: 16_384,
            span_stale_timeout: Duration::from_secs(60),
            max_retries: 3,
            max_active_files: DEFAULT_MAX_ACTIVE_FILES,
            export_concurrency: 1,
            export_connections: 0,
            per_file_export_queue_cap: DEFAULT_PER_FILE_EXPORT_QUEUE_CAP,
            export_backpressure: ExportBackpressure::Drop,
            priority_signals: PrioritySignals::default(),
            file_priority_scope: FilePriorityScope::Pod,
            enable_sigbus_guard: true,
            shutdown_drain_grace: Duration::ZERO,
            disabled: false,
            log_level: None,
            resource_merger: Arc::new(EntityResourceMerger::default()),
            views: Arc::new(CompiledViewSet::default()),
            exemplar_filter: ExemplarFilter::TraceBased,
            temporality_preference: TemporalityPreference::SdkDefault,
            default_histogram_aggregation: DefaultHistogramAggregation::ExplicitBucketHistogram,
            cardinality_limits: CardinalityLimits::default(),
            trace_limits: SpanLimits::default(),
            trace_sampler: TraceSamplerPolicy::AlwaysOn,
            log_limits: LogLimits::default(),
            logger_configurator: Arc::new(CompiledLoggerConfigurator::default()),
            policy_engine: Arc::new(CompiledPolicyEngine::default()),
            health_addr: None,
            metrics_addr: None,
            liveness_timeout: DEFAULT_LIVENESS_TIMEOUT,
        }
    }
}

/// Export payload queued from a blocking mmap reader thread to the async exporter tasks.
pub enum ExportMessage {
    Metrics(ExportMetricsServiceRequest),
    Traces(ExportTraceServiceRequest),
    Logs(ExportLogsServiceRequest),
    /// Native compact traces batch for direct `mmap -> Arrow` OTAP encoding (zero protobuf).
    OtapTraces(CompactTracesBatch),
    /// Native compact logs batch for direct `mmap -> Arrow` OTAP encoding (zero protobuf).
    OtapLogs(CompactLogsBatch),
}

impl ExportMessage {
    #[inline]
    const fn signal_metric(&self) -> OtlpMmapSignal {
        match self {
            Self::Metrics(_) => OtlpMmapSignal::Metrics,
            Self::Traces(_) | Self::OtapTraces(_) => OtlpMmapSignal::Traces,
            Self::Logs(_) | Self::OtapLogs(_) => OtlpMmapSignal::Logs,
        }
    }
}

/// Extracts the SDK `Resource` `service.name` string attribute from a file's Dictionary v2,
/// if a `Resource` entry has already been committed.
pub fn extract_service_name_from_dict(dict: &DictionaryReader) -> Option<String> {
    let res = dict.find_first_resource(256)?;
    for attr in &res.attributes {
        let Ok(key_ref) = u32::try_from(attr.key_ref) else {
            continue;
        };
        let Ok(key) = dict.get_string(key_ref) else {
            continue;
        };
        if key.as_str() == "service.name" {
            return match &attr.value {
                OwnedAnyValue::String(s) if !s.is_empty() => Some(s.clone()),
                OwnedAnyValue::ValueRef(r) => u32::try_from(*r)
                    .ok()
                    .and_then(|r32| dict.get_string(r32).ok())
                    .filter(|s| !s.is_empty())
                    .map(|s| s.as_str().to_owned()),
                _ => None,
            };
        }
    }
    None
}

/// Synchronous single-file processor combining `MetricStorage`, `ActiveSpans`, and `EventCollector`.
pub struct FileProcessor {
    reader: MmapReader,
    metrics: MetricStorage,
    traces: ActiveSpans,
    logs: EventCollector,
    policy_name: String,
    traces_protocol: ExportProtocol,
    logs_protocol: ExportProtocol,
    last_trace_flush: Instant,
    last_log_flush: Instant,
    last_metric_flush: Instant,
    last_gc: Instant,
    last_heartbeat: Instant,
    last_stats_sync: Instant,
    trace_flush_interval: Duration,
    log_flush_interval: Duration,
    metric_interval: Duration,
    dropped_exports: u64,
    obs_metrics: Option<Arc<CollectorMetrics>>,
    last_producer_lane_dropped: [u64; 3],
    last_producer_shed: u64,
    last_producer_backpressure_waits: u64,
}

impl FileProcessor {
    pub fn open(path: &Path, cfg: &CollectorConfig) -> Result<Self> {
        Self::open_with_metrics(path, cfg, None)
    }

    pub fn open_with_metrics(
        path: &Path,
        cfg: &CollectorConfig,
        obs_metrics: Option<Arc<CollectorMetrics>>,
    ) -> Result<Self> {
        let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        let subdir = if cfg.watch_subdirs {
            path.parent()
                .and_then(|p| p.file_name())
                .and_then(|n| n.to_str())
                .unwrap_or("default")
        } else {
            "default"
        };
        let reader = Self::open_reader(path, cfg)?;
        let service_name = if cfg.policy_engine.has_service_name_rules() {
            extract_service_name_from_dict(reader.dict())
        } else {
            None
        };
        let mut policy = cfg
            .policy_engine
            .resolve(file_name, subdir, service_name.as_deref());
        policy.apply_header_hints(
            reader.header().file_priority(),
            reader.header().requests_collector_backpressure_block(),
        );
        Ok(Self::from_reader(path, reader, cfg, &policy, obs_metrics))
    }

    pub fn open_with_policy(
        path: &Path,
        cfg: &CollectorConfig,
        policy: &EffectiveFilePolicy,
    ) -> Result<Self> {
        let reader = Self::open_reader(path, cfg)?;
        Ok(Self::from_reader(path, reader, cfg, policy, None))
    }

    fn open_reader(path: &Path, cfg: &CollectorConfig) -> Result<MmapReader> {
        let trace_flush_interval = cfg.effective_trace_flush_interval();
        let log_flush_interval = cfg.effective_log_flush_interval();
        let min_flush_ms = trace_flush_interval
            .min(log_flush_interval)
            .min(cfg.metric_interval)
            .as_millis()
            .clamp(20, 250) as u32;
        Ok(MmapReader::open_with_options(
            path,
            Duration::from_secs(2),
            Some(min_flush_ms),
        )?)
    }

    fn from_reader(
        path: &Path,
        reader: MmapReader,
        cfg: &CollectorConfig,
        policy: &EffectiveFilePolicy,
        obs_metrics: Option<Arc<CollectorMetrics>>,
    ) -> Self {
        let trace_flush_interval = cfg.effective_trace_flush_interval();
        let log_flush_interval = cfg.effective_log_flush_interval();
        let start_ns = reader.header().start_time_unix_nano;
        let reattached_epoch = if reader.is_reattached() {
            let floor = start_ns.max(reader.prev_collector_heartbeat_ns());
            let reset_epoch = now_unix_nanos().max(floor.saturating_add(1));
            tracing::info!(
                path = %path.display(),
                generation = reader.file_generation(),
                reset_epoch,
                "re-attached to existing OTLP-MMAP v2 file; starting fresh Cumulative reset epoch"
            );
            Some(reset_epoch)
        } else {
            None
        };
        let metrics = MetricStorage::with_policies(
            start_ns,
            reattached_epoch,
            Arc::clone(&cfg.views),
            cfg.exemplar_filter,
            cfg.temporality_preference,
            cfg.default_histogram_aggregation,
            cfg.cardinality_limits,
            Arc::clone(&cfg.resource_merger),
        );
        let traces = ActiveSpans::with_policies(
            cfg.max_inflight_spans,
            cfg.max_completed_spans,
            cfg.span_stale_timeout,
            cfg.trace_limits,
            cfg.trace_sampler,
            policy.traces_lane,
            Arc::clone(&cfg.resource_merger),
        );
        let logs = EventCollector::with_policies(
            cfg.max_log_batch_size,
            DEFAULT_MAX_SCOPE_BUCKETS,
            cfg.log_limits,
            Arc::clone(&cfg.logger_configurator),
            policy.logs_lane,
            Arc::clone(&cfg.resource_merger),
        );
        let now = Instant::now();
        let mut proc = Self {
            reader,
            metrics,
            traces,
            logs,
            policy_name: policy.policy_name.clone(),
            traces_protocol: cfg.effective_traces_exporter().protocol,
            logs_protocol: cfg.effective_logs_exporter().protocol,
            last_trace_flush: now,
            last_log_flush: now,
            last_metric_flush: now,
            last_gc: now,
            last_heartbeat: now,
            last_stats_sync: now,
            trace_flush_interval,
            log_flush_interval,
            metric_interval: cfg.metric_interval,
            dropped_exports: 0,
            obs_metrics,
            last_producer_lane_dropped: [0u64; 3],
            last_producer_shed: 0,
            last_producer_backpressure_waits: 0,
        };
        proc.sync_producer_stats();
        proc
    }

    /// Returns the name of the resolved file policy currently applied to this processor.
    #[inline]
    pub fn policy_name(&self) -> &str {
        &self.policy_name
    }

    /// Attempts to read `service.name` from the attached file's Dictionary v2 `Resource`.
    pub fn discover_service_name(&self) -> Option<String> {
        extract_service_name_from_dict(self.reader.dict())
    }

    /// Updates per-lane policies and active policy name when a `service_name` policy rule matches.
    pub fn apply_policy(&mut self, policy: &EffectiveFilePolicy) {
        self.policy_name = policy.policy_name.clone();
        self.traces.set_lane_policy(policy.traces_lane);
        self.logs.set_lane_policy(policy.logs_lane);
    }

    /// Updates per-lane collector shedding watermarks from the file's export queue fill percentage.
    #[inline]
    pub fn update_queue_fill_pct(&mut self, fill_pct: u8) {
        self.traces.set_queue_fill_pct(fill_pct);
        self.logs.set_queue_fill_pct(fill_pct);
    }

    /// Reads producer drop/shed/backpressure counters from the `.otlp` file & lane headers
    /// and folds monotonic positive deltas into the collector's Prometheus counters.
    pub fn sync_producer_stats(&mut self) {
        if self.obs_metrics.is_none() || self.is_poisoned() {
            return;
        }
        let stats = self.reader.stats();
        if self.is_poisoned() {
            return;
        }
        let Some(obs) = self.obs_metrics.as_deref() else {
            return;
        };
        const LANE_SIGNALS: [(usize, OtlpMmapSignal); 3] = [
            (0, OtlpMmapSignal::Metrics),
            (1, OtlpMmapSignal::Traces),
            (2, OtlpMmapSignal::Logs),
        ];
        for (idx, signal) in LANE_SIGNALS {
            let cur = stats.lane_dropped_frames[idx];
            if cur > self.last_producer_lane_dropped[idx] {
                let delta = cur - self.last_producer_lane_dropped[idx];
                self.last_producer_lane_dropped[idx] = cur;
                obs.producer_dropped_frames.add(signal, delta);
            }
        }
        if stats.shed_frames > self.last_producer_shed {
            let delta = stats.shed_frames - self.last_producer_shed;
            self.last_producer_shed = stats.shed_frames;
            obs.producer_shed_frames.add(delta);
        }
        if stats.backpressure_waits > self.last_producer_backpressure_waits {
            let delta = stats.backpressure_waits - self.last_producer_backpressure_waits;
            self.last_producer_backpressure_waits = stats.backpressure_waits;
            obs.producer_backpressure_waits.add(delta);
        }
    }

    pub fn file_generation(&self) -> u64 {
        self.reader.file_generation()
    }

    pub fn file_priority(&self) -> FilePriority {
        self.reader.header().file_priority()
    }

    pub fn requests_collector_backpressure_block(&self) -> bool {
        self.reader.header().requests_collector_backpressure_block()
    }

    #[inline]
    pub fn dropped_exports(&self) -> u64 {
        self.dropped_exports
    }

    /// Returns `true` if a `SIGBUS` concurrent-truncation fault was caught on this file's mapping.
    #[inline]
    pub fn is_poisoned(&self) -> bool {
        self.reader.is_poisoned()
    }

    /// Performs one synchronous burst drain across all 3 lanes (`SYNC_DRAIN_BURST = 256`),
    /// flushing log and completed-span batches mid-burst whenever their bounded batch caps
    /// are reached so high-rate traffic never loses records while preserving strict `R-07`/`R-11`
    /// memory ceilings.
    pub fn drain_burst_and_flush<S: ExportSink>(
        &mut self,
        tx: &S,
        force: bool,
    ) -> std::result::Result<usize, ProtocolError> {
        let now = Instant::now();
        let dict = Arc::clone(self.reader.dict());
        let path = self.reader.path().to_path_buf();
        let metrics = &mut self.metrics;
        let traces = &mut self.traces;
        let logs = &mut self.logs;
        let traces_protocol = self.traces_protocol;
        let logs_protocol = self.logs_protocol;
        let dropped_exports = &mut self.dropped_exports;
        let last_trace_flush = &mut self.last_trace_flush;
        let last_log_flush = &mut self.last_log_flush;
        let obs_metrics = self.obs_metrics.as_deref();
        let mut drained_by_signal = [0u64; 3];

        let res = self.reader.drain_all_lanes(
            SYNC_DRAIN_BURST,
            DRAIN_BATCH_BYTES,
            |codec, signal, payload| {
                if let Some(sig) = OtlpMmapSignal::from_signal_kind(signal) {
                    drained_by_signal[sig.index()] += 1;
                }
                // Before ingesting a columnar batch (up to 256 rows), flush any partial log batch
                // that wouldn't fit a full 256-row block so legitimate bursts drop zero records.
                if signal == SignalKind::Logs
                    && codec == CodecId::ColumnarSoa
                    && !logs.is_empty()
                    && logs.remaining_capacity() < 256
                    && let Some(msg) = take_logs_export_msg(logs, &dict, logs_protocol)
                {
                    send_export_bounded_raw(tx, &path, dropped_exports, obs_metrics, msg, force);
                    *last_log_flush = now;
                }

                dispatch_frame(codec, signal, payload, &dict, metrics, traces, logs, now);

                if logs.is_full()
                    && let Some(msg) = take_logs_export_msg(logs, &dict, logs_protocol)
                {
                    send_export_bounded_raw(tx, &path, dropped_exports, obs_metrics, msg, force);
                    *last_log_flush = now;
                }
                if traces.is_completed_full()
                    && let Some(msg) = take_traces_export_msg(traces, &dict, traces_protocol)
                {
                    send_export_bounded_raw(tx, &path, dropped_exports, obs_metrics, msg, force);
                    *last_trace_flush = now;
                }
            },
        );
        if let Some(obs) = obs_metrics {
            obs.frames_drained
                .add(OtlpMmapSignal::Metrics, drained_by_signal[0]);
            obs.frames_drained
                .add(OtlpMmapSignal::Traces, drained_by_signal[1]);
            obs.frames_drained
                .add(OtlpMmapSignal::Logs, drained_by_signal[2]);
        }
        res
    }

    /// Performs one synchronous burst drain across all 3 lanes (`SYNC_DRAIN_BURST = 256`),
    /// returning fatal `ProtocolError` so the caller can quarantine poisoned files (`R-09`).
    pub fn drain_burst_checked(&mut self) -> std::result::Result<usize, ProtocolError> {
        let now = Instant::now();
        let dict = Arc::clone(self.reader.dict());
        let metrics = &mut self.metrics;
        let traces = &mut self.traces;
        let logs = &mut self.logs;
        let obs_metrics = self.obs_metrics.as_deref();
        let mut drained_by_signal = [0u64; 3];

        let res = self.reader.drain_all_lanes(
            SYNC_DRAIN_BURST,
            DRAIN_BATCH_BYTES,
            |codec, signal, payload| {
                if let Some(sig) = OtlpMmapSignal::from_signal_kind(signal) {
                    drained_by_signal[sig.index()] += 1;
                }
                dispatch_frame(codec, signal, payload, &dict, metrics, traces, logs, now);
            },
        );
        if let Some(obs) = obs_metrics {
            obs.frames_drained
                .add(OtlpMmapSignal::Metrics, drained_by_signal[0]);
            obs.frames_drained
                .add(OtlpMmapSignal::Traces, drained_by_signal[1]);
            obs.frames_drained
                .add(OtlpMmapSignal::Logs, drained_by_signal[2]);
        }
        res
    }

    /// Performs one synchronous burst drain across all 3 lanes (`SYNC_DRAIN_BURST = 256`).
    pub fn drain_burst(&mut self) -> usize {
        match self.drain_burst_checked() {
            Ok(n) => n,
            Err(e) => {
                tracing::warn!(path = %self.reader.path().display(), error = %e, "frame drain error");
                0
            }
        }
    }

    /// Salvages any `HAS_MMAP_STAGED_SOA` blocks if the producer is confirmed dead/closed.
    pub fn salvage_if_dead(&mut self) -> usize {
        let now = Instant::now();
        let dict = Arc::clone(self.reader.dict());
        let metrics = &mut self.metrics;
        let traces = &mut self.traces;
        let logs = &mut self.logs;
        let obs_metrics = self.obs_metrics.as_deref();
        let mut drained_by_signal = [0u64; 3];
        let count = self
            .reader
            .salvage_staged_blocks(|codec, signal, payload| {
                if let Some(sig) = OtlpMmapSignal::from_signal_kind(signal) {
                    drained_by_signal[sig.index()] += 1;
                }
                dispatch_frame(codec, signal, payload, &dict, metrics, traces, logs, now);
            })
            .unwrap_or(0);
        if let Some(obs) = obs_metrics {
            obs.frames_drained
                .add(OtlpMmapSignal::Metrics, drained_by_signal[0]);
            obs.frames_drained
                .add(OtlpMmapSignal::Traces, drained_by_signal[1]);
            obs.frames_drained
                .add(OtlpMmapSignal::Logs, drained_by_signal[2]);
        }
        count
    }

    fn send_export_bounded<S: ExportSink>(&mut self, tx: &S, msg: ExportMessage, force: bool) {
        send_export_bounded_raw(
            tx,
            self.reader.path(),
            &mut self.dropped_exports,
            self.obs_metrics.as_deref(),
            msg,
            force,
        );
    }

    /// Flushes ready traces, logs, and metrics according to configured intervals (or immediately if `force`).
    pub fn flush_exports<S: ExportSink>(&mut self, tx: &S, force: bool) {
        let now = Instant::now();

        if force
            || self.traces.is_completed_full()
            || now.duration_since(self.last_trace_flush) >= self.trace_flush_interval
        {
            let dict = Arc::clone(self.reader.dict());
            let proto = self.traces_protocol;
            if let Some(msg) = take_traces_export_msg(&mut self.traces, &dict, proto) {
                self.send_export_bounded(tx, msg, force);
            }
            self.last_trace_flush = now;
        }

        if force
            || self.logs.is_full()
            || now.duration_since(self.last_log_flush) >= self.log_flush_interval
        {
            let dict = Arc::clone(self.reader.dict());
            let proto = self.logs_protocol;
            if let Some(msg) = take_logs_export_msg(&mut self.logs, &dict, proto) {
                self.send_export_bounded(tx, msg, force);
            }
            self.last_log_flush = now;
        }

        if force || now.duration_since(self.last_metric_flush) >= self.metric_interval {
            let dict = Arc::clone(self.reader.dict());
            if let Some(req) = self.metrics.export_otlp(&dict, now_unix_nanos()) {
                self.send_export_bounded(tx, ExportMessage::Metrics(req), force);
            }
            self.last_metric_flush = now;
        }

        if now.duration_since(self.last_gc) >= Duration::from_secs(10) {
            self.traces.gc_stale_spans(now);
            self.last_gc = now;
        }

        if now.duration_since(self.last_heartbeat) >= Duration::from_secs(1) {
            self.reader.update_collector_heartbeat();
            self.last_heartbeat = now;
        }

        if force || now.duration_since(self.last_stats_sync) >= Duration::from_millis(100) {
            self.sync_producer_stats();
            self.last_stats_sync = now;
        }
    }

    pub fn is_producer_closed(&self) -> bool {
        self.reader.producer_state() == Some(otlp_mmap_core::layout::ProducerState::Closed)
    }

    pub fn is_producer_dead_or_closed(&self) -> bool {
        self.reader.is_producer_dead_or_closed()
    }

    pub fn has_any_data(&self) -> bool {
        self.reader.has_any_data()
    }

    pub fn update_collector_heartbeat(&self) {
        self.reader.update_collector_heartbeat();
    }

    pub fn wait_for_data(&self) {
        self.reader.wait_for_data();
    }

    pub fn final_drain_and_flush<S: ExportSink>(&mut self, tx: &S) {
        // Drain until empty (stopping immediately on fatal ProtocolError) + salvage staged blocks,
        // flushing bounded batches mid-drain so large shutdown drains lose zero records.
        for _ in 0..256 {
            match self.drain_burst_and_flush(tx, true) {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
        if !self.is_poisoned() {
            self.salvage_if_dead();
        }
        self.traces.flush_inflight_on_shutdown();
        self.flush_exports(tx, true);
    }
}

#[inline]
fn take_logs_export_msg(
    logs: &mut EventCollector,
    dict: &otlp_mmap_core::dict::DictionaryReader,
    protocol: ExportProtocol,
) -> Option<ExportMessage> {
    match protocol {
        ExportProtocol::Otap => logs.take_batch_compact(dict).map(ExportMessage::OtapLogs),
        ExportProtocol::Otlp => logs.take_batch_otlp(dict).map(ExportMessage::Logs),
    }
}

#[inline]
fn take_traces_export_msg(
    traces: &mut ActiveSpans,
    dict: &otlp_mmap_core::dict::DictionaryReader,
    protocol: ExportProtocol,
) -> Option<ExportMessage> {
    match protocol {
        ExportProtocol::Otap => traces
            .take_completed_compact(dict)
            .map(ExportMessage::OtapTraces),
        ExportProtocol::Otlp => traces.take_completed_otlp(dict).map(ExportMessage::Traces),
    }
}

fn send_export_bounded_raw<S: ExportSink>(
    tx: &S,
    path: &Path,
    dropped_exports: &mut u64,
    obs_metrics: Option<&CollectorMetrics>,
    mut msg: ExportMessage,
    force: bool,
) {
    let signal = msg.signal_metric();
    match tx.try_send_export(msg) {
        Ok(()) => return,
        Err(mpsc::error::TrySendError::Closed(_)) => return,
        Err(mpsc::error::TrySendError::Full(returned)) => {
            msg = returned;
        }
    }
    // Under forced final flush, retry briefly (<= 50 ms) without indefinite blocking (`R-12`).
    if force {
        for _ in 0..10 {
            std::thread::sleep(Duration::from_millis(5));
            match tx.try_send_export(msg) {
                Ok(()) => return,
                Err(mpsc::error::TrySendError::Closed(_)) => return,
                Err(mpsc::error::TrySendError::Full(returned)) => {
                    msg = returned;
                }
            }
        }
    }
    *dropped_exports = dropped_exports.saturating_add(1);
    if let Some(obs) = obs_metrics {
        obs.export_queue_drops.inc(signal);
    }
    if *dropped_exports == 1 || dropped_exports.is_multiple_of(100) {
        tracing::warn!(
            path = %path.display(),
            dropped_exports = *dropped_exports,
            "export queue full; dropping batch to prevent cross-tenant starvation"
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn dispatch_frame(
    codec: CodecId,
    signal: SignalKind,
    payload: &[u8],
    dict: &otlp_mmap_core::dict::DictionaryReader,
    metrics: &mut MetricStorage,
    traces: &mut ActiveSpans,
    logs: &mut EventCollector,
    now: Instant,
) {
    match (codec, signal) {
        (CodecId::CompactBinary, SignalKind::Metrics) => {
            if let Ok(view) = decode_measurement(payload) {
                metrics.record_measurement_view(&view, dict);
            }
        }
        (CodecId::ColumnarSoa, SignalKind::Metrics) => {
            if let Ok(batch) = decode_metrics_batch(payload) {
                metrics.record_metrics_batch(&batch, dict);
            }
        }
        (CodecId::CompactBinary, SignalKind::Traces) => {
            if let Ok(view) = decode_span_event(payload) {
                traces.apply_event(&view, dict, now);
            }
        }
        (CodecId::ColumnarSoa, SignalKind::Traces) => {
            if let Ok(batch) = decode_traces_batch(payload) {
                traces.apply_batch(&batch, dict, now);
            }
        }
        (CodecId::CompactBinary, SignalKind::Logs) => {
            if let Ok(view) = decode_log_event(payload) {
                logs.record_log_view(&view, dict);
            }
        }
        (CodecId::ColumnarSoa, SignalKind::Logs) => {
            if let Ok(batch) = decode_logs_batch(payload) {
                logs.record_logs_batch(&batch, dict);
            }
        }
        _ => {}
    }
}

/// Joins a worker OS thread off the Tokio runtime executor (`R-12`).
async fn join_worker_async(handle: std::thread::JoinHandle<()>) {
    let _ = tokio::task::spawn_blocking(move || {
        let _ = handle.join();
    })
    .await;
}

fn specs_equal(a: &SignalExporterSpec, b: &SignalExporterSpec) -> bool {
    a.protocol == b.protocol
        && a.endpoint == b.endpoint
        && a.timeout == b.timeout
        && a.otlp_compression == b.otlp_compression
        && a.otap_ipc_compression == b.otap_ipc_compression
        && a.otap_grpc_compression == b.otap_grpc_compression
        && a.headers == b.headers
        && a.tls == b.tls
        && a.auth == b.auth
}

/// Runs the full collector daemon until `shutdown` is set to `true`.
///
/// Supports both single-file (`OTLP_MMAP_FILE`) and multi-file directory watching (`OTLP_MMAP_DIR`)
/// with automatic `file_generation` rotation and concurrent per-file futex-driven worker threads.
pub async fn run_collector(cfg: CollectorConfig, shutdown: Arc<AtomicBool>) -> Result<()> {
    let obs = Arc::new(CollectorObservability::new(
        Arc::clone(&shutdown),
        cfg.liveness_timeout,
    ));
    run_collector_with_observability(cfg, shutdown, obs).await
}

/// Runs the full collector daemon with a caller-supplied [`CollectorObservability`] handle
/// (exposing live atomic metrics, readiness/liveness state, and bound ephemeral admin ports).
pub async fn run_collector_with_observability(
    cfg: CollectorConfig,
    shutdown: Arc<AtomicBool>,
    observability: Arc<CollectorObservability>,
) -> Result<()> {
    if cfg.disabled {
        tracing::info!("collector disabled by configuration (`disabled: true`); awaiting shutdown");
        while !shutdown.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        return Ok(());
    }
    if cfg.enable_sigbus_guard
        && let Err(e) = install_sigbus_guard()
    {
        tracing::warn!(error = %e, "failed to install POSIX SIGBUS quarantine guard");
    }

    // Two-phase shutdown flag: `shutdown` triggers the optional drain grace window (and flips
    // `/readyz` to `503` immediately), while `worker_shutdown` flips only once the grace window
    // completes (or exits early when all watched files close cleanly), keeping file workers and
    // downstream retries active during grace.
    let worker_shutdown = Arc::new(AtomicBool::new(false));
    let obs_metrics = Arc::clone(observability.metrics());
    let obs_health = Arc::clone(observability.health());
    let export_shutdown_notify = Arc::new(Notify::new());
    let export_concurrency = cfg.export_concurrency.clamp(1, 16);
    let export_connections = cfg.effective_export_connections();

    let metrics_spec = cfg.effective_metrics_exporter();
    let traces_spec = cfg.effective_traces_exporter();
    let logs_spec = cfg.effective_logs_exporter();
    let same_specs =
        specs_equal(&metrics_spec, &traces_spec) && specs_equal(&metrics_spec, &logs_spec);

    let metrics_auth = match &metrics_spec.auth {
        Some(cfg) => Some(Arc::new(crate::auth::AuthProvider::from_config(
            cfg.clone(),
        )?)),
        None => None,
    };
    let traces_auth = if traces_spec.auth == metrics_spec.auth {
        metrics_auth.clone()
    } else {
        match &traces_spec.auth {
            Some(cfg) => Some(Arc::new(crate::auth::AuthProvider::from_config(
                cfg.clone(),
            )?)),
            None => None,
        }
    };
    let logs_auth = if logs_spec.auth == metrics_spec.auth {
        metrics_auth.clone()
    } else if logs_spec.auth == traces_spec.auth {
        traces_auth.clone()
    } else {
        match &logs_spec.auth {
            Some(cfg) => Some(Arc::new(crate::auth::AuthProvider::from_config(
                cfg.clone(),
            )?)),
            None => None,
        }
    };

    let mut metrics_exporters = Vec::with_capacity(export_connections);
    let mut traces_exporters = Vec::with_capacity(export_connections);
    let mut logs_exporters = Vec::with_capacity(export_connections);
    for _ in 0..export_connections {
        let m_exp = Arc::new(
            TelemetryExporter::from_spec_with_auth(
                &metrics_spec,
                cfg.max_retries,
                metrics_auth.clone(),
            )?
            .with_shutdown(
                Arc::clone(&worker_shutdown),
                Arc::clone(&export_shutdown_notify),
            )
            .with_metrics(Arc::clone(&obs_metrics)),
        );
        if same_specs {
            traces_exporters.push(Arc::clone(&m_exp));
            logs_exporters.push(Arc::clone(&m_exp));
            metrics_exporters.push(m_exp);
        } else {
            let t_exp = Arc::new(
                TelemetryExporter::from_spec_with_auth(
                    &traces_spec,
                    cfg.max_retries,
                    traces_auth.clone(),
                )?
                .with_shutdown(
                    Arc::clone(&worker_shutdown),
                    Arc::clone(&export_shutdown_notify),
                )
                .with_metrics(Arc::clone(&obs_metrics)),
            );
            let l_exp = Arc::new(
                TelemetryExporter::from_spec_with_auth(
                    &logs_spec,
                    cfg.max_retries,
                    logs_auth.clone(),
                )?
                .with_shutdown(
                    Arc::clone(&worker_shutdown),
                    Arc::clone(&export_shutdown_notify),
                )
                .with_metrics(Arc::clone(&obs_metrics)),
            );
            metrics_exporters.push(m_exp);
            traces_exporters.push(t_exp);
            logs_exporters.push(l_exp);
        }
    }

    // Bind optional admin HTTP server(s) for `/healthz`, `/readyz`, and `/metrics`.
    // When both addresses match (and use a non-zero port), share a single unified listener.
    let mut admin_servers = Vec::new();
    match (cfg.health_addr, cfg.metrics_addr) {
        (Some(h_addr), Some(m_addr)) if h_addr == m_addr && h_addr.port() != 0 => {
            let handle = spawn_admin_server(
                h_addr,
                AdminRoutes {
                    serve_health: true,
                    serve_metrics: true,
                },
                Arc::clone(&obs_health),
                Arc::clone(&obs_metrics),
            )
            .await?;
            let bound = handle.local_addr();
            observability.set_bound_health_addr(bound);
            observability.set_bound_metrics_addr(bound);
            tracing::info!(
                addr = %bound,
                routes = "/healthz,/readyz,/metrics",
                "started unified collector admin HTTP server"
            );
            admin_servers.push(handle);
        }
        (health_opt, metrics_opt) => {
            if let Some(h_addr) = health_opt {
                let handle = spawn_admin_server(
                    h_addr,
                    AdminRoutes {
                        serve_health: true,
                        serve_metrics: false,
                    },
                    Arc::clone(&obs_health),
                    Arc::clone(&obs_metrics),
                )
                .await?;
                let bound = handle.local_addr();
                observability.set_bound_health_addr(bound);
                tracing::info!(
                    addr = %bound,
                    routes = "/healthz,/readyz",
                    "started collector health probe HTTP server"
                );
                admin_servers.push(handle);
            }
            if let Some(m_addr) = metrics_opt {
                let handle = spawn_admin_server(
                    m_addr,
                    AdminRoutes {
                        serve_health: false,
                        serve_metrics: true,
                    },
                    Arc::clone(&obs_health),
                    Arc::clone(&obs_metrics),
                )
                .await?;
                let bound = handle.local_addr();
                observability.set_bound_metrics_addr(bound);
                tracing::info!(
                    addr = %bound,
                    routes = "/metrics",
                    "started collector Prometheus metrics HTTP server"
                );
                admin_servers.push(handle);
            }
        }
    }

    let export_hub = Arc::new(FairExportHub::new(
        cfg.file_priority_scope,
        cfg.priority_signals,
    ));
    let mut export_handles = Vec::with_capacity(export_concurrency);
    for worker_idx in 0..export_concurrency {
        let m_exp = Arc::clone(&metrics_exporters[worker_idx % export_connections]);
        let t_exp = Arc::clone(&traces_exporters[worker_idx % export_connections]);
        let l_exp = Arc::clone(&logs_exporters[worker_idx % export_connections]);
        let hub = Arc::clone(&export_hub);
        let export_metrics = Arc::clone(&obs_metrics);
        export_handles.push(tokio::spawn(async move {
            while let Some(msg) = hub.recv().await {
                let start = Instant::now();
                let (protocol, signal, res) = match msg {
                    ExportMessage::Metrics(req) => {
                        let r = m_exp.export_metrics(req).await;
                        if let Err(ref e) = r {
                            tracing::warn!(error = %e, "metrics export error");
                        }
                        (m_exp.protocol(), OtlpMmapSignal::Metrics, r)
                    }
                    ExportMessage::Traces(req) => {
                        let r = t_exp.export_traces(req).await;
                        if let Err(ref e) = r {
                            tracing::warn!(error = %e, "traces export error");
                        }
                        (t_exp.protocol(), OtlpMmapSignal::Traces, r)
                    }
                    ExportMessage::Logs(req) => {
                        let r = l_exp.export_logs(req).await;
                        if let Err(ref e) = r {
                            tracing::warn!(error = %e, "logs export error");
                        }
                        (l_exp.protocol(), OtlpMmapSignal::Logs, r)
                    }
                    ExportMessage::OtapTraces(batch) => {
                        let r = t_exp.export_traces_compact(batch).await;
                        if let Err(ref e) = r {
                            tracing::warn!(error = %e, "compact OTAP traces export error");
                        }
                        (t_exp.protocol(), OtlpMmapSignal::Traces, r)
                    }
                    ExportMessage::OtapLogs(batch) => {
                        let r = l_exp.export_logs_compact(batch).await;
                        if let Err(ref e) = r {
                            tracing::warn!(error = %e, "compact OTAP logs export error");
                        }
                        (l_exp.protocol(), OtlpMmapSignal::Logs, r)
                    }
                };
                let proto = OtlpMmapExportProtocol::from(protocol);
                let status = OtlpMmapExportStatus::from_ok(res.is_ok());
                export_metrics.export_batches.inc(proto, status, signal);
                export_metrics
                    .export_duration
                    .record(proto, signal, start.elapsed());
            }
        }));
    }

    // Track active per-file worker threads by `(PathBuf, file_generation)`
    struct ActiveWorker {
        generation: u64,
        stop: Arc<AtomicBool>,
        done: Arc<AtomicBool>,
        /// True when the worker completed cleanly OR hit a fatal protocol error and should be
        /// quarantined in `completed_generations` (false when waiting for `ProducerInitializing`).
        mark_completed: Arc<AtomicBool>,
        handle: std::thread::JoinHandle<()>,
    }

    let max_active_files = cfg.max_active_files.max(1);
    let per_file_queue_cap = cfg.per_file_export_queue_cap.max(1);
    let mut workers: AHashMap<PathBuf, ActiveWorker> = AHashMap::new();
    let mut completed_generations: AHashMap<PathBuf, u64> = AHashMap::new();
    let poll_interval = Duration::from_millis(100);
    let grace_poll_interval = Duration::from_millis(25);
    let mut grace_deadline: Option<tokio::time::Instant> = None;

    // Exporters, admin servers, and watcher loop are initialized; mark collector ready.
    obs_health.mark_loop_tick();
    obs_health.mark_ready();

    // Pinned single deadline timer (ADR-004: zero per-event timer churn)
    let mut next_scan = tokio::time::Instant::now();

    loop {
        obs_health.mark_loop_tick();
        if shutdown.load(Ordering::Acquire) && grace_deadline.is_none() {
            if cfg.shutdown_drain_grace.is_zero() {
                break;
            }
            let now = tokio::time::Instant::now();
            let deadline = now
                .checked_add(cfg.shutdown_drain_grace)
                .unwrap_or_else(|| now + Duration::from_secs(3600));
            grace_deadline = Some(deadline);
            tracing::info!(
                grace_ms = cfg.shutdown_drain_grace.as_millis(),
                active_files = workers.len(),
                "shutdown signal received; draining active files during grace window"
            );
        }
        let candidate_paths = discover_candidate_paths(&cfg);

        // Prune `completed_generations` for files that no longer exist on disk (`R-08`).
        let candidate_set: AHashSet<&PathBuf> = candidate_paths.iter().collect();
        completed_generations.retain(|k, _| candidate_set.contains(k));

        // Reap finished workers so per-file dictionary caches drop promptly
        let finished_keys: Vec<PathBuf> = workers
            .iter()
            .filter(|(_, w)| w.done.load(Ordering::Acquire))
            .map(|(k, _)| k.clone())
            .collect();
        for k in finished_keys {
            if let Some(w) = workers.remove(&k) {
                if w.mark_completed.load(Ordering::Acquire) {
                    completed_generations.insert(k, w.generation);
                }
                join_worker_async(w.handle).await;
            }
        }

        let mut any_initializing = false;

        // Spawn or rotate workers based on `file_generation`
        for path in candidate_paths {
            let Some(generation) = peek_file_generation(&path) else {
                continue;
            };
            if generation == 0 {
                any_initializing = true;
                continue;
            }
            if completed_generations.get(&path) == Some(&generation) {
                continue;
            }
            let needs_spawn = match workers.get(&path) {
                Some(w) if w.generation == generation => false,
                Some(_) => {
                    // File was rotated (new file_generation)! Stop old worker and join cleanly.
                    if let Some(old) = workers.remove(&path) {
                        old.stop.store(true, Ordering::Release);
                        join_worker_async(old.handle).await;
                    }
                    true
                }
                None => true,
            };

            if needs_spawn {
                if workers.len() >= max_active_files {
                    tracing::warn!(
                        path = %path.display(),
                        active = workers.len(),
                        limit = max_active_files,
                        "max_active_files limit reached; deferring file attachment"
                    );
                    continue;
                }

                let stop = Arc::new(AtomicBool::new(false));
                let done = Arc::new(AtomicBool::new(false));
                let mark_completed = Arc::new(AtomicBool::new(false));
                let w_stop = Arc::clone(&stop);
                let w_done = Arc::clone(&done);
                let w_mark_completed = Arc::clone(&mark_completed);
                let w_shutdown = Arc::clone(&worker_shutdown);
                let w_cfg = cfg.clone();
                let w_hub = Arc::clone(&export_hub);
                let w_metrics = Arc::clone(&obs_metrics);
                let w_path = path.clone();
                let w_pod_group = if cfg.watch_subdirs {
                    w_path
                        .parent()
                        .and_then(|p| p.file_name())
                        .and_then(|n| n.to_str())
                        .unwrap_or("default")
                        .to_owned()
                } else {
                    "default".to_owned()
                };

                let spawn_res = std::thread::Builder::new()
                    .name(format!("otlp-mmap-{generation:08x}"))
                    .spawn(move || {
                        // RAII guard ensures `w_done` is ALWAYS set even on panic (`R-02`).
                        let _done_guard = WorkerDoneGuard(w_done);

                        let file_name = w_path
                            .file_name()
                            .and_then(|n| n.to_str())
                            .unwrap_or("");
                        let has_svc_rules = w_cfg.policy_engine.has_service_name_rules();

                        match FileProcessor::open_reader(&w_path, &w_cfg) {
                            Ok(reader) => {
                                let _active_guard = ActiveFileGuard::new(Arc::clone(&w_metrics));
                                let mut resolved_service_name = if has_svc_rules {
                                    extract_service_name_from_dict(reader.dict())
                                } else {
                                    None
                                };
                                let mut eff_policy = w_cfg.policy_engine.resolve(
                                    file_name,
                                    &w_pod_group,
                                    resolved_service_name.as_deref(),
                                );
                                // Preserve direct Rust `CollectorConfig` field overrides when no YAML rules exist.
                                if w_cfg.policy_engine.rules.is_empty()
                                    && w_cfg.policy_engine.policies.len() <= 1
                                {
                                    eff_policy.queue_cap = per_file_queue_cap;
                                    eff_policy.export_backpressure = w_cfg.export_backpressure;
                                    eff_policy.priority_signals = w_cfg.priority_signals;
                                }
                                eff_policy.apply_header_hints(
                                    reader.header().file_priority(),
                                    reader.header().requests_collector_backpressure_block(),
                                );
                                let mut proc = FileProcessor::from_reader(
                                    &w_path,
                                    reader,
                                    &w_cfg,
                                    &eff_policy,
                                    Some(Arc::clone(&w_metrics)),
                                );
                                let file_prio = eff_policy.priority;
                                let effective_bp = eff_policy.export_backpressure;
                                let mut w_tx = w_hub.register_file_with_priority_signals(
                                    w_pod_group.clone(),
                                    file_prio,
                                    eff_policy.queue_cap,
                                    effective_bp,
                                    eff_policy.priority_signals,
                                    Arc::clone(&w_stop),
                                    Arc::clone(&w_shutdown),
                                );
                                tracing::info!(
                                    path = %w_path.display(),
                                    generation = proc.file_generation(),
                                    policy = %eff_policy.policy_name,
                                    service_name = ?resolved_service_name,
                                    priority = ?file_prio,
                                    export_backpressure = %effective_bp,
                                    queue_cap = eff_policy.queue_cap,
                                    "attached to OTLP-MMAP v2 file"
                                );
                                let mut idle_after_dead = 0u32;
                                let mut quarantine_reason: Option<OtlpMmapQuarantineReason> = None;
                                while !w_stop.load(Ordering::Acquire)
                                    && !w_shutdown.load(Ordering::Acquire)
                                {
                                    // If a `policy_rules.service_name` rule is configured and the SDK
                                    // hadn't committed its `Resource` at open time, re-resolve once it arrives.
                                    if has_svc_rules
                                        && resolved_service_name.is_none()
                                        && let Some(svc) = proc.discover_service_name()
                                    {
                                        let mut updated = w_cfg.policy_engine.resolve(
                                            file_name,
                                            &w_pod_group,
                                            Some(svc.as_str()),
                                        );
                                        updated.apply_header_hints(
                                            proc.file_priority(),
                                            proc.requests_collector_backpressure_block(),
                                        );
                                        proc.apply_policy(&updated);
                                        w_tx.update_policy(
                                            updated.priority,
                                            updated.queue_cap,
                                            updated.export_backpressure,
                                            updated.priority_signals,
                                        );
                                        tracing::info!(
                                            path = %w_path.display(),
                                            service_name = %svc,
                                            policy = %updated.policy_name,
                                            priority = ?updated.priority,
                                            queue_cap = updated.queue_cap,
                                            "updated file policy after discovering SDK service.name"
                                        );
                                        resolved_service_name = Some(svc);
                                    }
                                    // In `ExportBackpressure::Block` mode, pause draining *only this file*
                                    // while its export queue is full, refreshing collector_heartbeat_ns
                                    // so producers' dead-collector watchdog stays healthy (ADR-010).
                                    if !w_tx.wait_for_queue_headroom(Duration::from_millis(50)) {
                                        proc.update_collector_heartbeat();
                                        proc.sync_producer_stats();
                                        continue;
                                    }
                                    proc.update_queue_fill_pct(w_tx.queue_fill_pct());
                                    let drained = match proc.drain_burst_and_flush(&w_tx, false) {
                                        Ok(n) => n,
                                        Err(ProtocolError::MappingTruncated) => {
                                            tracing::error!(
                                                path = %w_path.display(),
                                                generation = proc.file_generation(),
                                                "SIGBUS shared-memory truncation detected; quarantining offending file generation"
                                            );
                                            quarantine_reason = Some(OtlpMmapQuarantineReason::Sigbus);
                                            break;
                                        }
                                        Err(e) => {
                                            tracing::warn!(
                                                path = %w_path.display(),
                                                generation = proc.file_generation(),
                                                error = %e,
                                                "fatal protocol error; quarantining poisoned file generation"
                                            );
                                            quarantine_reason = Some(OtlpMmapQuarantineReason::Corrupt);
                                            break;
                                        }
                                    };
                                    if proc.is_poisoned() {
                                        tracing::error!(
                                            path = %w_path.display(),
                                            generation = proc.file_generation(),
                                            "SIGBUS shared-memory truncation detected; quarantining offending file generation"
                                        );
                                        quarantine_reason = Some(OtlpMmapQuarantineReason::Sigbus);
                                        break;
                                    }
                                    proc.flush_exports(&w_tx, false);

                                    if drained == 0 {
                                        // Check for file deletion or rotation on disk (nofollow)
                                        if !is_regular_file_nofollow(&w_path) {
                                            break;
                                        }
                                        if let Some(disk_gen) = peek_file_generation(&w_path)
                                            && disk_gen != proc.file_generation()
                                        {
                                            break;
                                        }
                                        if proc.is_producer_dead_or_closed() {
                                            proc.salvage_if_dead();
                                        }
                                        if proc.is_poisoned() {
                                            tracing::error!(
                                                path = %w_path.display(),
                                                generation = proc.file_generation(),
                                                "SIGBUS shared-memory truncation detected; quarantining offending file generation"
                                            );
                                            quarantine_reason = Some(OtlpMmapQuarantineReason::Sigbus);
                                            break;
                                        }
                                        if proc.is_producer_closed() {
                                            idle_after_dead += 1;
                                            if idle_after_dead >= 2 && !proc.has_any_data() {
                                                break;
                                            }
                                            std::thread::sleep(Duration::from_millis(20));
                                        } else {
                                            idle_after_dead = 0;
                                            proc.wait_for_data();
                                        }
                                        if proc.is_poisoned() {
                                            tracing::error!(
                                                path = %w_path.display(),
                                                generation = proc.file_generation(),
                                                "SIGBUS shared-memory truncation detected during wait; quarantining offending file generation"
                                            );
                                            quarantine_reason = Some(OtlpMmapQuarantineReason::Sigbus);
                                            break;
                                        }
                                    } else {
                                        idle_after_dead = 0;
                                    }
                                }
                                let quarantined = quarantine_reason.is_some();
                                if let Some(reason) = quarantine_reason {
                                    w_metrics.quarantined_files.inc(reason);
                                    // Flush any valid telemetry decoded before corruption without
                                    // re-entering the poisoned ring.
                                    proc.flush_exports(&w_tx, true);
                                } else {
                                    proc.final_drain_and_flush(&w_tx);
                                }
                                w_mark_completed.store(true, Ordering::Release);
                                tracing::info!(
                                    path = %w_path.display(),
                                    generation = proc.file_generation(),
                                    quarantined,
                                    dropped_exports = proc.dropped_exports(),
                                    "finished draining OTLP-MMAP v2 file"
                                );
                            }
                            Err(e) => {
                                let core_err = e.downcast_ref::<otlp_mmap_core::error::CoreError>();
                                let is_init = core_err.is_some_and(|ce| {
                                    matches!(
                                        ce,
                                        otlp_mmap_core::error::CoreError::Protocol(
                                            ProtocolError::ProducerInitializing
                                        )
                                    )
                                });
                                if is_init {
                                    tracing::debug!(
                                        path = %w_path.display(),
                                        error = %e,
                                        "waiting for file init"
                                    );
                                } else {
                                    let reason = if core_err.is_some_and(|ce| {
                                        matches!(
                                            ce,
                                            otlp_mmap_core::error::CoreError::Protocol(
                                                ProtocolError::MappingTruncated
                                            )
                                        )
                                    }) {
                                        OtlpMmapQuarantineReason::Sigbus
                                    } else {
                                        OtlpMmapQuarantineReason::Corrupt
                                    };
                                    w_metrics.quarantined_files.inc(reason);
                                    tracing::warn!(
                                        path = %w_path.display(),
                                        generation,
                                        reason = reason.as_str(),
                                        error = %e,
                                        "quarantining unopenable or invalid OTLP-MMAP file generation"
                                    );
                                    w_mark_completed.store(true, Ordering::Release);
                                }
                            }
                        }
                    });

                match spawn_res {
                    Ok(handle) => {
                        workers.insert(
                            path,
                            ActiveWorker {
                                generation,
                                stop,
                                done,
                                mark_completed,
                                handle,
                            },
                        );
                    }
                    Err(e) => {
                        tracing::warn!(
                            path = %path.display(),
                            error = %e,
                            "failed to spawn file worker thread"
                        );
                    }
                }
            }
        }

        if let Some(deadline) = grace_deadline {
            if workers.is_empty() && !any_initializing {
                tracing::info!(
                    completed_files = completed_generations.len(),
                    "all watched files closed and drained; exiting shutdown grace window early"
                );
                break;
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                tracing::info!(
                    remaining_active_files = workers.len(),
                    "shutdown drain grace window elapsed; forcing final drain and flush"
                );
                break;
            }
            let next_tick = (now + grace_poll_interval).min(deadline);
            tokio::time::sleep_until(next_tick).await;
        } else {
            next_scan += poll_interval;
            let now = tokio::time::Instant::now();
            if next_scan < now {
                next_scan = now + poll_interval;
            }
            tokio::time::sleep_until(next_scan).await;
        }
    }

    // Cancel any in-flight exporter retry backoff sleeps and stop remaining workers (`R-12`).
    worker_shutdown.store(true, Ordering::Release);
    export_shutdown_notify.notify_waiters();

    // Graceful shutdown: stop and join all active file workers off the Tokio runtime (`R-12`).
    for (_, w) in workers {
        obs_health.mark_loop_tick();
        w.stop.store(true, Ordering::Release);
        join_worker_async(w.handle).await;
    }
    export_hub.close();
    for handle in export_handles {
        obs_health.mark_loop_tick();
        let _ = handle.await;
    }
    for exporter in &metrics_exporters {
        if let Err(e) = exporter.shutdown().await {
            tracing::warn!(error = %e, "metrics exporter shutdown error");
        }
    }
    if !same_specs {
        for exporter in &traces_exporters {
            if let Err(e) = exporter.shutdown().await {
                tracing::warn!(error = %e, "traces exporter shutdown error");
            }
        }
        for exporter in &logs_exporters {
            if let Err(e) = exporter.shutdown().await {
                tracing::warn!(error = %e, "logs exporter shutdown error");
            }
        }
    }
    for server in admin_servers {
        server.shutdown().await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::logs::v1::ResourceLogs;

    #[test]
    fn effective_export_connections_tracks_concurrency_by_default() {
        let mut cfg = CollectorConfig::default();
        assert_eq!(cfg.effective_export_connections(), 1);
        cfg.export_concurrency = 4;
        assert_eq!(cfg.effective_export_connections(), 4);
        cfg.export_connections = 1;
        assert_eq!(cfg.effective_export_connections(), 1);
        cfg.export_connections = 8;
        assert_eq!(cfg.effective_export_connections(), 4);
    }

    fn tagged_log_msg(tag: &str) -> ExportMessage {
        ExportMessage::Logs(ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                schema_url: tag.to_owned(),
                ..Default::default()
            }],
        })
    }

    fn extract_tag(msg: ExportMessage) -> String {
        match msg {
            ExportMessage::Logs(req) => req.resource_logs[0].schema_url.clone(),
            _ => unreachable!(),
        }
    }

    #[tokio::test]
    async fn fair_export_hub_isolates_flooding_pod_and_round_robins_quiet_pod() {
        let hub = Arc::new(FairExportHub::new(
            FilePriorityScope::Pod,
            PrioritySignals::default(),
        ));
        let stop = Arc::new(AtomicBool::new(false));
        let shutdown = Arc::new(AtomicBool::new(false));
        let noisy = hub.register_file(
            "pod-a".to_owned(),
            FilePriority::Normal,
            4,
            ExportBackpressure::Drop,
            Arc::clone(&stop),
            Arc::clone(&shutdown),
        );
        let quiet = hub.register_file(
            "pod-b".to_owned(),
            FilePriority::Normal,
            4,
            ExportBackpressure::Drop,
            Arc::clone(&stop),
            Arc::clone(&shutdown),
        );

        // Noisy pod fills its entire 4-slot queue and overflows 6 more batches.
        let mut noisy_drops = 0usize;
        for i in 0..10 {
            if noisy
                .try_send_export(tagged_log_msg(&format!("noisy-{i}")))
                .is_err()
            {
                noisy_drops += 1;
            }
        }
        assert_eq!(noisy_drops, 6, "noisy pod must drop only its own overflow");

        // Quiet pod MUST still be able to enqueue with 0 drops!
        assert!(quiet.try_send_export(tagged_log_msg("quiet-0")).is_ok());
        assert!(quiet.try_send_export(tagged_log_msg("quiet-1")).is_ok());

        drop(noisy);
        drop(quiet);
        hub.close();

        let mut order = Vec::new();
        while let Some(msg) = hub.recv().await {
            order.push(extract_tag(msg));
        }

        // Strict round-robin interleaves quiet pod immediately on turn 2 & turn 4.
        assert_eq!(
            order,
            vec![
                "noisy-0", "quiet-0", "noisy-1", "quiet-1", "noisy-2", "noisy-3"
            ]
        );
    }

    #[tokio::test]
    async fn fair_export_hub_prioritizes_critical_file_within_pod_without_starving_sibling_pod() {
        let hub = Arc::new(FairExportHub::new(
            FilePriorityScope::Pod,
            PrioritySignals::default(),
        ));
        let stop = Arc::new(AtomicBool::new(false));
        let shutdown = Arc::new(AtomicBool::new(false));

        // Pod A opens two isolated files: normal `app.otlp` (flooding) + critical `audit.otlp`.
        let pod_a_app = hub.register_file(
            "pod-a".to_owned(),
            FilePriority::Normal,
            4,
            ExportBackpressure::Drop,
            Arc::clone(&stop),
            Arc::clone(&shutdown),
        );
        let pod_a_audit = hub.register_file(
            "pod-a".to_owned(),
            FilePriority::Critical,
            4,
            ExportBackpressure::Block,
            Arc::clone(&stop),
            Arc::clone(&shutdown),
        );
        // Pod B has a single Normal file.
        let pod_b_app = hub.register_file(
            "pod-b".to_owned(),
            FilePriority::Normal,
            4,
            ExportBackpressure::Drop,
            Arc::clone(&stop),
            Arc::clone(&shutdown),
        );

        assert!(pod_a_app.try_send_export(tagged_log_msg("a-app-0")).is_ok());
        assert!(pod_a_app.try_send_export(tagged_log_msg("a-app-1")).is_ok());
        assert!(
            pod_a_audit
                .try_send_export(tagged_log_msg("a-audit-0"))
                .is_ok()
        );
        assert!(
            pod_a_audit
                .try_send_export(tagged_log_msg("a-audit-1"))
                .is_ok()
        );
        assert!(pod_b_app.try_send_export(tagged_log_msg("b-app-0")).is_ok());
        assert!(pod_b_app.try_send_export(tagged_log_msg("b-app-1")).is_ok());

        drop(pod_a_app);
        drop(pod_a_audit);
        drop(pod_b_app);
        hub.close();

        let mut order = Vec::new();
        while let Some(msg) = hub.recv().await {
            order.push(extract_tag(msg));
        }

        // Pod A drains BOTH audit batches strictly before a-app, while interleaving fairly with Pod B!
        assert_eq!(
            order,
            vec![
                "a-audit-0",
                "b-app-0",
                "a-audit-1",
                "b-app-1",
                "a-app-0",
                "a-app-1"
            ]
        );
    }

    #[tokio::test]
    async fn fair_export_hub_honors_configurable_priority_signals() {
        // Explicit `--priority-signals=metrics`: Metrics jump ahead of flooded Logs.
        let hub = Arc::new(FairExportHub::new(
            FilePriorityScope::Pod,
            PrioritySignals::parse_csv("metrics"),
        ));
        let stop = Arc::new(AtomicBool::new(false));
        let shutdown = Arc::new(AtomicBool::new(false));
        let sender = hub.register_file(
            "default".to_owned(),
            FilePriority::Normal,
            2,
            ExportBackpressure::Drop,
            Arc::clone(&stop),
            Arc::clone(&shutdown),
        );

        assert!(sender.try_send_export(tagged_log_msg("log-0")).is_ok());
        assert!(sender.try_send_export(tagged_log_msg("log-1")).is_ok());
        assert!(
            sender
                .try_send_export(tagged_log_msg("log-overflow"))
                .is_err()
        );
        assert!(
            sender
                .try_send_export(ExportMessage::Metrics(
                    ExportMetricsServiceRequest::default()
                ))
                .is_ok()
        );
        drop(sender);
        hub.close();

        let first = hub.recv().await.expect("expected metrics first");
        assert!(matches!(first, ExportMessage::Metrics(_)));
        assert_eq!(extract_tag(hub.recv().await.unwrap()), "log-0");
        assert_eq!(extract_tag(hub.recv().await.unwrap()), "log-1");

        // Explicit `--priority-signals=logs`: Logs jump ahead of flooded Metrics (no hard-coded hierarchy!).
        let hub_logs = Arc::new(FairExportHub::new(
            FilePriorityScope::Pod,
            PrioritySignals::parse_csv("logs"),
        ));
        let sender2 = hub_logs.register_file(
            "default".to_owned(),
            FilePriority::Normal,
            1,
            ExportBackpressure::Drop,
            stop,
            shutdown,
        );
        assert!(
            sender2
                .try_send_export(ExportMessage::Metrics(
                    ExportMetricsServiceRequest::default()
                ))
                .is_ok()
        );
        assert!(
            sender2
                .try_send_export(tagged_log_msg("audit-log-0"))
                .is_ok()
        );
        drop(sender2);
        hub_logs.close();

        let first_log = hub_logs
            .recv()
            .await
            .expect("expected prioritized log first");
        assert_eq!(extract_tag(first_log), "audit-log-0");
        assert!(matches!(
            hub_logs.recv().await.unwrap(),
            ExportMessage::Metrics(_)
        ));
    }

    #[tokio::test]
    async fn fair_export_hub_block_backpressure_pauses_only_flooded_file() {
        let hub = Arc::new(FairExportHub::new(
            FilePriorityScope::Pod,
            PrioritySignals::default(),
        ));
        let stop = Arc::new(AtomicBool::new(false));
        let shutdown = Arc::new(AtomicBool::new(false));
        let flooded = hub.register_file(
            "pod-flood".to_owned(),
            FilePriority::Normal,
            2,
            ExportBackpressure::Block,
            Arc::clone(&stop),
            Arc::clone(&shutdown),
        );
        let sibling = hub.register_file(
            "pod-sibling".to_owned(),
            FilePriority::Normal,
            2,
            ExportBackpressure::Block,
            Arc::clone(&stop),
            Arc::clone(&shutdown),
        );

        // Spawn blocking OS thread pushing 6 messages into 2-slot queue (must not drop any!).
        let producer = tokio::task::spawn_blocking(move || {
            for i in 0..6 {
                flooded
                    .try_send_export(tagged_log_msg(&format!("flood-{i}")))
                    .expect("Block mode must not drop");
            }
        });

        // Give flooded producer time to fill its 2 slots and block.
        tokio::time::sleep(Duration::from_millis(20)).await;
        // Sibling pod MUST still enqueue immediately without blocking!
        assert!(sibling.try_send_export(tagged_log_msg("sibling-0")).is_ok());
        drop(sibling);

        let mut tags = Vec::new();
        for _ in 0..7 {
            let msg = hub.recv().await.expect("expected message");
            tags.push(extract_tag(msg));
        }
        producer.await.unwrap();
        hub.close();

        assert!(tags.contains(&"sibling-0".to_owned()));
        assert_eq!(
            tags.len(),
            7,
            "0 messages lost under ExportBackpressure::Block"
        );
    }
}
