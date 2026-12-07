#![deny(unsafe_code)]

use crate::exporter::OtlpGrpcExporter;
use crate::logs::EventCollector;
use crate::metrics::MetricStorage;
use crate::traces::ActiveSpans;
use ahash::AHashMap;
use anyhow::Result;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use otlp_mmap_core::codec01::{decode_log_event, decode_measurement, decode_span_event};
use otlp_mmap_core::codec02::{decode_logs_batch, decode_metrics_batch, decode_traces_batch};
use otlp_mmap_core::file::MmapReader;
use otlp_mmap_core::layout::{CodecId, SignalKind};
use otlp_mmap_core::shm::now_unix_nanos;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// Normative synchronous burst drain limit per sweep (ADR-004).
pub const SYNC_DRAIN_BURST: usize = 256;
const DRAIN_BATCH_BYTES: usize = 256 * 1024;

/// Runtime configuration for the OTLP-MMAP collector daemon.
#[derive(Debug, Clone)]
pub struct CollectorConfig {
    pub mmap_file: Option<PathBuf>,
    pub mmap_dir: Option<PathBuf>,
    pub otlp_endpoint: String,
    pub flush_interval: Duration,
    pub metric_interval: Duration,
    pub max_log_batch_size: usize,
    pub max_inflight_spans: usize,
    pub span_stale_timeout: Duration,
    pub max_retries: usize,
}

impl Default for CollectorConfig {
    fn default() -> Self {
        Self {
            mmap_file: None,
            mmap_dir: None,
            otlp_endpoint: "http://127.0.0.1:4317".to_owned(),
            flush_interval: Duration::from_millis(1000),
            metric_interval: Duration::from_millis(1000),
            max_log_batch_size: 512,
            max_inflight_spans: 16_384,
            span_stale_timeout: Duration::from_secs(60),
            max_retries: 3,
        }
    }
}

/// Export payload queued from a blocking mmap reader thread to the async OTLP/gRPC exporter task.
pub enum ExportMessage {
    Metrics(ExportMetricsServiceRequest),
    Traces(ExportTraceServiceRequest),
    Logs(ExportLogsServiceRequest),
}

/// Synchronous single-file processor combining `MetricStorage`, `ActiveSpans`, and `EventCollector`.
pub struct FileProcessor {
    reader: MmapReader,
    metrics: MetricStorage,
    traces: ActiveSpans,
    logs: EventCollector,
    last_trace_log_flush: Instant,
    last_metric_flush: Instant,
    last_gc: Instant,
    last_heartbeat: Instant,
    flush_interval: Duration,
    metric_interval: Duration,
}

impl FileProcessor {
    pub fn open(path: &Path, cfg: &CollectorConfig) -> Result<Self> {
        let reader = MmapReader::open_with_options(
            path,
            Duration::from_secs(2),
            Some(cfg.flush_interval.as_millis().clamp(20, 250) as u32),
        )?;
        let start_ns = reader.header().start_time_unix_nano;
        let metrics = if reader.is_reattached() {
            let floor = start_ns.max(reader.prev_collector_heartbeat_ns());
            let reset_epoch = now_unix_nanos().max(floor.saturating_add(1));
            tracing::info!(
                path = %path.display(),
                generation = reader.file_generation(),
                reset_epoch,
                "re-attached to existing OTLP-MMAP v2 file; starting fresh Cumulative reset epoch"
            );
            MetricStorage::new_reattached(start_ns, reset_epoch)
        } else {
            MetricStorage::new(start_ns)
        };
        let now = Instant::now();
        Ok(Self {
            reader,
            metrics,
            traces: ActiveSpans::new(cfg.max_inflight_spans, cfg.span_stale_timeout),
            logs: EventCollector::new(cfg.max_log_batch_size),
            last_trace_log_flush: now,
            last_metric_flush: now,
            last_gc: now,
            last_heartbeat: now,
            flush_interval: cfg.flush_interval,
            metric_interval: cfg.metric_interval,
        })
    }

    pub fn file_generation(&self) -> u64 {
        self.reader.file_generation()
    }

    /// Performs one synchronous burst drain across all 3 lanes (`SYNC_DRAIN_BURST = 256`).
    pub fn drain_burst(&mut self) -> usize {
        let now = Instant::now();
        let dict = Arc::clone(self.reader.dict());
        let metrics = &mut self.metrics;
        let traces = &mut self.traces;
        let logs = &mut self.logs;

        let res = self.reader.drain_all_lanes(
            SYNC_DRAIN_BURST,
            DRAIN_BATCH_BYTES,
            |codec, signal, payload| {
                dispatch_frame(codec, signal, payload, &dict, metrics, traces, logs, now);
            },
        );
        match res {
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
        self.reader
            .salvage_staged_blocks(|codec, signal, payload| {
                dispatch_frame(codec, signal, payload, &dict, metrics, traces, logs, now);
            })
            .unwrap_or(0)
    }

    /// Flushes ready traces, logs, and metrics according to configured intervals (or immediately if `force`).
    pub fn flush_exports(&mut self, tx: &mpsc::Sender<ExportMessage>, force: bool) {
        let now = Instant::now();
        let dict = self.reader.dict();

        if force
            || self.logs.is_full()
            || now.duration_since(self.last_trace_log_flush) >= self.flush_interval
        {
            if let Some(req) = self.traces.take_completed_otlp(dict) {
                let _ = tx.blocking_send(ExportMessage::Traces(req));
            }
            if let Some(req) = self.logs.take_batch_otlp(dict) {
                let _ = tx.blocking_send(ExportMessage::Logs(req));
            }
            self.last_trace_log_flush = now;
        }

        if force || now.duration_since(self.last_metric_flush) >= self.metric_interval {
            if let Some(req) = self.metrics.export_otlp(dict, now_unix_nanos()) {
                let _ = tx.blocking_send(ExportMessage::Metrics(req));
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

    pub fn wait_for_data(&self) {
        self.reader.wait_for_data();
    }

    pub fn final_drain_and_flush(&mut self, tx: &mpsc::Sender<ExportMessage>) {
        // Drain until empty + salvage staged blocks
        for _ in 0..64 {
            let n = self.drain_burst();
            if n == 0 {
                break;
            }
        }
        self.salvage_if_dead();
        self.traces.flush_inflight_on_shutdown();
        self.flush_exports(tx, true);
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

/// Checks a file on disk to read its `file_generation` without taking ownership of its rings.
fn peek_file_generation(path: &Path) -> Option<u64> {
    use std::io::Read;
    let mut f = std::fs::File::open(path).ok()?;
    let mut buf = [0u8; 64];
    f.read_exact(&mut buf).ok()?;
    if &buf[0..8] != b"OTLPMMP2" {
        return None;
    }
    let version = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]);
    if version != 2 {
        return None;
    }
    Some(u64::from_le_bytes([
        buf[48], buf[49], buf[50], buf[51], buf[52], buf[53], buf[54], buf[55],
    ]))
}

/// Runs the full collector daemon until `shutdown` is set to `true`.
///
/// Supports both single-file (`OTLP_MMAP_FILE`) and multi-file directory watching (`OTLP_MMAP_DIR`)
/// with automatic `file_generation` rotation and concurrent per-file futex-driven worker threads.
pub async fn run_collector(cfg: CollectorConfig, shutdown: Arc<AtomicBool>) -> Result<()> {
    let exporter = OtlpGrpcExporter::new(&cfg.otlp_endpoint, cfg.max_retries)?;
    let (tx, mut rx) = mpsc::channel::<ExportMessage>(256);

    // Async OTLP/gRPC exporter consumer task
    let export_handle = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            match msg {
                ExportMessage::Metrics(req) => {
                    if let Err(e) = exporter.export_metrics(req).await {
                        tracing::warn!(error = %e, "metrics export error");
                    }
                }
                ExportMessage::Traces(req) => {
                    if let Err(e) = exporter.export_traces(req).await {
                        tracing::warn!(error = %e, "traces export error");
                    }
                }
                ExportMessage::Logs(req) => {
                    if let Err(e) = exporter.export_logs(req).await {
                        tracing::warn!(error = %e, "logs export error");
                    }
                }
            }
        }
    });

    // Track active per-file worker threads by `(PathBuf, file_generation)`
    struct ActiveWorker {
        generation: u64,
        stop: Arc<AtomicBool>,
        done: Arc<AtomicBool>,
        handle: std::thread::JoinHandle<()>,
    }

    let mut workers: AHashMap<PathBuf, ActiveWorker> = AHashMap::new();
    let mut completed_generations: AHashMap<PathBuf, u64> = AHashMap::new();
    let poll_interval = Duration::from_millis(100);

    // Pinned single deadline timer (ADR-004: zero per-event timer churn)
    let mut next_scan = tokio::time::Instant::now();

    while !shutdown.load(Ordering::Acquire) {
        let mut candidate_paths = Vec::new();
        if let Some(ref file) = cfg.mmap_file {
            if file.exists() {
                candidate_paths.push(file.clone());
            }
        } else if let Some(ref dir) = cfg.mmap_dir
            && let Ok(entries) = std::fs::read_dir(dir)
        {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.extension().and_then(|e| e.to_str()) == Some("otlp") && p.is_file() {
                    candidate_paths.push(p);
                }
            }
        }

        // Reap finished workers so per-file dictionary caches drop promptly
        let finished_keys: Vec<PathBuf> = workers
            .iter()
            .filter(|(_, w)| w.done.load(Ordering::Acquire))
            .map(|(k, _)| k.clone())
            .collect();
        for k in finished_keys {
            if let Some(w) = workers.remove(&k) {
                completed_generations.insert(k, w.generation);
                let _ = w.handle.join();
            }
        }

        // Spawn or rotate workers based on `file_generation`
        for path in candidate_paths {
            let Some(generation) = peek_file_generation(&path) else {
                continue;
            };
            if generation == 0 {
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
                        let _ = old.handle.join();
                    }
                    true
                }
                None => true,
            };

            if needs_spawn {
                let stop = Arc::new(AtomicBool::new(false));
                let done = Arc::new(AtomicBool::new(false));
                let w_stop = Arc::clone(&stop);
                let w_done = Arc::clone(&done);
                let w_shutdown = Arc::clone(&shutdown);
                let w_cfg = cfg.clone();
                let w_tx = tx.clone();
                let w_path = path.clone();

                let handle = std::thread::spawn(move || {
                    match FileProcessor::open(&w_path, &w_cfg) {
                        Ok(mut proc) => {
                            tracing::info!(
                                path = %w_path.display(),
                                generation = proc.file_generation(),
                                "attached to OTLP-MMAP v2 file"
                            );
                            let mut idle_after_dead = 0u32;
                            while !w_stop.load(Ordering::Acquire)
                                && !w_shutdown.load(Ordering::Acquire)
                            {
                                let drained = proc.drain_burst();
                                proc.flush_exports(&w_tx, false);

                                if drained == 0 {
                                    // Check for file deletion or rotation on disk
                                    if !w_path.exists() {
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
                                } else {
                                    idle_after_dead = 0;
                                }
                            }
                            proc.final_drain_and_flush(&w_tx);
                            tracing::info!(
                                path = %w_path.display(),
                                generation = proc.file_generation(),
                                "finished draining OTLP-MMAP v2 file"
                            );
                        }
                        Err(e) => {
                            tracing::debug!(path = %w_path.display(), error = %e, "waiting for file init");
                        }
                    }
                    w_done.store(true, Ordering::Release);
                });

                workers.insert(
                    path,
                    ActiveWorker {
                        generation,
                        stop,
                        done,
                        handle,
                    },
                );
            }
        }

        next_scan += poll_interval;
        let now = tokio::time::Instant::now();
        if next_scan < now {
            next_scan = now + poll_interval;
        }
        tokio::time::sleep_until(next_scan).await;
    }

    // Graceful shutdown: stop and join all active file workers so final flushes finish
    for (_, w) in workers {
        w.stop.store(true, Ordering::Release);
        let _ = w.handle.join();
    }
    drop(tx);
    let _ = export_handle.await;
    Ok(())
}
