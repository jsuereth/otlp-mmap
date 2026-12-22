#![deny(unsafe_code)]

//! Self-observability admin HTTP/1.1 server (`/healthz`, `/readyz`, `/metrics`),
//! liveness/readiness state tracking, and thin ergonomic adapters over the
//! OpenTelemetry Weaver-generated zero-allocation metrics in [`crate::observability_generated`].
//!
//! # Design & Security Invariants
//!
//! - **Single source of truth**: all metric names, HELP strings, TYPE strings,
//!   typed attribute enums, histogram buckets, and Prometheus `0.0.4` formatting are
//!   generated from `spec/telemetry/registry/` via `./scripts/sync_telemetry_schema.sh`.
//! - **Zero new dependencies**: uses only `tokio::net::TcpListener` and `std` atomics so
//!   `--locked` offline builds stay fast and reproducible.
//! - **Zero hot-path heap allocations**: all counters, gauges, and export-latency histogram
//!   buckets are fixed-size arrays of `AtomicU64` updated with `Ordering::Relaxed`.
//! - **Bounded HTTP surface**: enforces a strict concurrency semaphore (`32`), request header
//!   ceiling (`4 KiB`), and per-connection I/O timeout (`2 s`) with `Connection: close`.
//! - **Least-privilege default (`I-07`)**: listeners are opt-in in `CollectorConfig` and can
//!   bind `/healthz` + `/readyz` separately from `/metrics` (or share a single listener when
//!   both target the same socket address).

pub use crate::observability_generated::{
    ALL_METRICS, ActiveFilesGauge, AtomicCounterSeries, AtomicGaugeSeries, CollectorMetrics,
    DurationHistogram, DurationHistogramSeries, ExportBatchesCounter, ExportDurationHistogram,
    ExportQueueDropsCounter, ExportRetriesCounter, FramesDrainedCounter, MetricDescriptor,
    OtlpMmapExportProtocol, OtlpMmapExportStatus, OtlpMmapQuarantineReason, OtlpMmapSignal,
    ProducerBackpressureWaitsCounter, ProducerDroppedFramesCounter, ProducerShedFramesCounter,
    QuarantinedFilesCounter, TELEMETRY_SCHEMA_URL, attribute_keys, metric_names, prometheus_names,
};

use crate::exporter::ExportProtocol;
use anyhow::{Context, Result};
use otlp_mmap_core::layout::SignalKind;
use parking_lot::Mutex;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, Semaphore};

/// Default maximum time the collector discovery/supervisor loop may go without ticking
/// before `/healthz` reports `503 Service Unavailable`.
pub const DEFAULT_LIVENESS_TIMEOUT: Duration = Duration::from_secs(10);

const MAX_CONCURRENT_HTTP_CONNS: usize = 32;
const MAX_HTTP_HEADER_BYTES: usize = 4096;
const HTTP_CONN_TIMEOUT: Duration = Duration::from_secs(2);

impl OtlpMmapSignal {
    /// Converts a wire [`SignalKind`] into an [`OtlpMmapSignal`] (`None` for padding).
    #[inline]
    #[must_use]
    pub const fn from_signal_kind(signal: SignalKind) -> Option<Self> {
        match signal {
            SignalKind::Metrics => Some(Self::Metrics),
            SignalKind::Traces => Some(Self::Traces),
            SignalKind::Logs => Some(Self::Logs),
            SignalKind::Padding => None,
        }
    }
}

impl From<ExportProtocol> for OtlpMmapExportProtocol {
    #[inline]
    fn from(protocol: ExportProtocol) -> Self {
        match protocol {
            ExportProtocol::Otlp => Self::Otlp,
            ExportProtocol::Otap => Self::Otap,
        }
    }
}

impl OtlpMmapExportStatus {
    #[inline]
    #[must_use]
    pub const fn from_ok(ok: bool) -> Self {
        if ok { Self::Ok } else { Self::Error }
    }
}

/// Shared liveness and readiness state observed by `/healthz` and `/readyz`.
pub struct HealthState {
    started_at: Instant,
    loop_started: AtomicBool,
    last_loop_tick_ms: AtomicU64,
    ready: AtomicBool,
    shutdown: Arc<AtomicBool>,
    liveness_timeout: Duration,
    ready_notify: Notify,
}

impl HealthState {
    /// Creates a new [`HealthState`] initially not ready until initialization completes.
    #[must_use]
    pub fn new(shutdown: Arc<AtomicBool>, liveness_timeout: Duration) -> Self {
        Self {
            started_at: Instant::now(),
            loop_started: AtomicBool::new(false),
            last_loop_tick_ms: AtomicU64::new(0),
            ready: AtomicBool::new(false),
            shutdown,
            liveness_timeout: liveness_timeout.max(Duration::from_millis(50)),
            ready_notify: Notify::new(),
        }
    }

    #[inline]
    fn elapsed_ms(&self) -> u64 {
        self.started_at.elapsed().as_millis().min(u64::MAX as u128) as u64
    }

    /// Records a supervisor event-loop heartbeat tick for `/healthz` stall detection.
    #[inline]
    pub fn mark_loop_tick(&self) {
        self.last_loop_tick_ms
            .store(self.elapsed_ms(), Ordering::Release);
        self.loop_started.store(true, Ordering::Release);
    }

    /// Marks the collector ready once exporter initialization, admin listeners, and
    /// discovery loop startup have succeeded.
    pub fn mark_ready(&self) {
        self.ready.store(true, Ordering::Release);
        self.ready_notify.notify_waiters();
    }

    /// Returns `true` if shutdown has been requested.
    #[inline]
    #[must_use]
    pub fn is_shutting_down(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    /// Returns `true` while the collector event loop is alive and has ticked within
    /// `liveness_timeout` (returns `true` during initial startup before the loop begins).
    #[inline]
    #[must_use]
    pub fn is_live(&self) -> bool {
        if !self.loop_started.load(Ordering::Acquire) {
            return true;
        }
        let now_ms = self.elapsed_ms();
        let last_ms = self.last_loop_tick_ms.load(Ordering::Acquire);
        let timeout_ms = self.liveness_timeout.as_millis().min(u64::MAX as u128) as u64;
        now_ms.saturating_sub(last_ms) <= timeout_ms
    }

    /// Returns `true` once initialization succeeded and shutdown has not started.
    #[inline]
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire) && !self.shutdown.load(Ordering::Acquire)
    }

    /// Waits until [`Self::mark_ready`] has been called (useful in integration tests).
    pub async fn wait_ready(&self) {
        loop {
            let notified = self.ready_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.ready.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }
}

/// Combined observability handle shared between `run_collector_with_observability`,
/// admin HTTP listeners, and tests.
pub struct CollectorObservability {
    metrics: Arc<CollectorMetrics>,
    health: Arc<HealthState>,
    bound_health_addr: Mutex<Option<SocketAddr>>,
    bound_metrics_addr: Mutex<Option<SocketAddr>>,
}

impl CollectorObservability {
    /// Creates a new observability handle linked to `shutdown`.
    #[must_use]
    pub fn new(shutdown: Arc<AtomicBool>, liveness_timeout: Duration) -> Self {
        Self {
            metrics: Arc::new(CollectorMetrics::new()),
            health: Arc::new(HealthState::new(shutdown, liveness_timeout)),
            bound_health_addr: Mutex::new(None),
            bound_metrics_addr: Mutex::new(None),
        }
    }

    #[must_use]
    pub fn metrics(&self) -> &Arc<CollectorMetrics> {
        &self.metrics
    }

    #[must_use]
    pub fn health(&self) -> &Arc<HealthState> {
        &self.health
    }

    pub(crate) fn set_bound_health_addr(&self, addr: SocketAddr) {
        *self.bound_health_addr.lock() = Some(addr);
    }

    pub(crate) fn set_bound_metrics_addr(&self, addr: SocketAddr) {
        *self.bound_metrics_addr.lock() = Some(addr);
    }

    /// Returns the actual bound health listener address once started (useful with port `0`).
    #[must_use]
    pub fn bound_health_addr(&self) -> Option<SocketAddr> {
        *self.bound_health_addr.lock()
    }

    /// Returns the actual bound metrics listener address once started (useful with port `0`).
    #[must_use]
    pub fn bound_metrics_addr(&self) -> Option<SocketAddr> {
        *self.bound_metrics_addr.lock()
    }

    /// Waits until the collector has completed initialization and marked itself ready.
    pub async fn wait_ready(&self) {
        self.health.wait_ready().await;
    }
}

/// Parses an optional socket bind address from CLI/env input.
///
/// Empty strings and `"none"` / `"off"` / `"disabled"` (case-insensitive) return `Ok(None)`.
pub fn parse_optional_socket_addr(raw: Option<&str>) -> Result<Option<SocketAddr>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("none")
        || trimmed.eq_ignore_ascii_case("off")
        || trimmed.eq_ignore_ascii_case("disabled")
    {
        return Ok(None);
    }
    let addr = trimmed
        .parse::<SocketAddr>()
        .with_context(|| format!("invalid socket address '{trimmed}' (expected host:port)"))?;
    Ok(Some(addr))
}

/// Enabled HTTP routes for an [`AdminServerHandle`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdminRoutes {
    pub serve_health: bool,
    pub serve_metrics: bool,
}

/// Running lightweight HTTP/1.1 admin server handle.
pub struct AdminServerHandle {
    local_addr: SocketAddr,
    stop: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
    join_handle: Option<tokio::task::JoinHandle<()>>,
}

impl AdminServerHandle {
    /// Returns the bound local socket address (resolves ephemeral port `:0`).
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Stops accepting new connections and waits cleanly for the accept loop task to exit.
    pub async fn shutdown(mut self) {
        self.stop.store(true, Ordering::Release);
        self.stop_notify.notify_waiters();
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.await;
        }
    }
}

impl Drop for AdminServerHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.stop_notify.notify_waiters();
    }
}

/// Binds and spawns a lightweight HTTP/1.1 admin listener serving the enabled [`AdminRoutes`].
pub async fn spawn_admin_server(
    bind_addr: SocketAddr,
    routes: AdminRoutes,
    health: Arc<HealthState>,
    metrics: Arc<CollectorMetrics>,
) -> Result<AdminServerHandle> {
    let listener = TcpListener::bind(bind_addr)
        .await
        .with_context(|| format!("failed to bind collector admin HTTP server on {bind_addr}"))?;
    let local_addr = listener.local_addr()?;

    let stop = Arc::new(AtomicBool::new(false));
    let stop_notify = Arc::new(Notify::new());
    let conn_limit = Arc::new(Semaphore::new(MAX_CONCURRENT_HTTP_CONNS));

    let t_stop = Arc::clone(&stop);
    let t_notify = Arc::clone(&stop_notify);
    let join_handle = tokio::spawn(async move {
        loop {
            if t_stop.load(Ordering::Acquire) {
                break;
            }
            let notified = t_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if t_stop.load(Ordering::Acquire) {
                break;
            }

            let accept_res = tokio::select! {
                _ = notified => break,
                res = listener.accept() => res,
            };

            let (stream, _peer) = match accept_res {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::debug!(error = %err, "admin HTTP accept error");
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    continue;
                }
            };

            let Ok(permit) = Arc::clone(&conn_limit).try_acquire_owned() else {
                // Shed excess concurrent admin connections immediately to protect FD limits.
                drop(stream);
                continue;
            };

            let c_health = Arc::clone(&health);
            let c_metrics = Arc::clone(&metrics);
            tokio::spawn(async move {
                let _permit = permit;
                let _ = tokio::time::timeout(
                    HTTP_CONN_TIMEOUT,
                    handle_http_connection(stream, routes, &c_health, &c_metrics),
                )
                .await;
            });
        }
    });

    Ok(AdminServerHandle {
        local_addr,
        stop,
        stop_notify,
        join_handle: Some(join_handle),
    })
}

async fn handle_http_connection(
    mut stream: TcpStream,
    routes: AdminRoutes,
    health: &HealthState,
    metrics: &CollectorMetrics,
) -> std::io::Result<()> {
    let mut buf = [0u8; MAX_HTTP_HEADER_BYTES];
    let mut read_len = 0usize;
    let mut headers_complete = false;

    while read_len < buf.len() {
        let n = stream.read(&mut buf[read_len..]).await?;
        if n == 0 {
            break;
        }
        read_len += n;
        if find_header_end(&buf[..read_len]).is_some() {
            headers_complete = true;
            break;
        }
    }

    if read_len == 0 {
        return Ok(());
    }

    if !headers_complete {
        if read_len >= buf.len() {
            return write_response(
                &mut stream,
                "431 Request Header Fields Too Large",
                "text/plain; charset=utf-8",
                "request headers too large\n",
                false,
                None,
            )
            .await;
        }
        return write_response(
            &mut stream,
            "400 Bad Request",
            "text/plain; charset=utf-8",
            "bad request\n",
            false,
            None,
        )
        .await;
    }

    let first_line_end = buf[..read_len]
        .iter()
        .position(|&b| b == b'\n')
        .unwrap_or(read_len);
    let raw_line = &buf[..first_line_end];
    let raw_line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
    let Ok(request_line) = std::str::from_utf8(raw_line) else {
        return write_response(
            &mut stream,
            "400 Bad Request",
            "text/plain; charset=utf-8",
            "bad request\n",
            false,
            None,
        )
        .await;
    };

    let mut parts = request_line.split_whitespace();
    let Some(method) = parts.next() else {
        return write_response(
            &mut stream,
            "400 Bad Request",
            "text/plain; charset=utf-8",
            "bad request\n",
            false,
            None,
        )
        .await;
    };
    let Some(target) = parts.next() else {
        return write_response(
            &mut stream,
            "400 Bad Request",
            "text/plain; charset=utf-8",
            "bad request\n",
            false,
            None,
        )
        .await;
    };
    let Some(version) = parts.next() else {
        return write_response(
            &mut stream,
            "400 Bad Request",
            "text/plain; charset=utf-8",
            "bad request\n",
            false,
            None,
        )
        .await;
    };
    if parts.next().is_some() || !version.starts_with("HTTP/1.") {
        return write_response(
            &mut stream,
            "400 Bad Request",
            "text/plain; charset=utf-8",
            "bad request\n",
            false,
            None,
        )
        .await;
    }

    let head_only = match method {
        "GET" => false,
        "HEAD" => true,
        _ => {
            return write_response(
                &mut stream,
                "405 Method Not Allowed",
                "text/plain; charset=utf-8",
                "method not allowed\n",
                false,
                Some("Allow: GET, HEAD\r\n"),
            )
            .await;
        }
    };

    let path = target.split('?').next().unwrap_or(target);
    match path {
        "/healthz" if routes.serve_health => {
            if health.is_live() {
                write_response(
                    &mut stream,
                    "200 OK",
                    "text/plain; charset=utf-8",
                    "ok\n",
                    head_only,
                    None,
                )
                .await
            } else {
                write_response(
                    &mut stream,
                    "503 Service Unavailable",
                    "text/plain; charset=utf-8",
                    "unhealthy: event loop stalled\n",
                    head_only,
                    None,
                )
                .await
            }
        }
        "/readyz" if routes.serve_health => {
            if health.is_ready() {
                write_response(
                    &mut stream,
                    "200 OK",
                    "text/plain; charset=utf-8",
                    "ok\n",
                    head_only,
                    None,
                )
                .await
            } else if health.is_shutting_down() {
                write_response(
                    &mut stream,
                    "503 Service Unavailable",
                    "text/plain; charset=utf-8",
                    "shutting down\n",
                    head_only,
                    None,
                )
                .await
            } else {
                write_response(
                    &mut stream,
                    "503 Service Unavailable",
                    "text/plain; charset=utf-8",
                    "not ready\n",
                    head_only,
                    None,
                )
                .await
            }
        }
        "/metrics" if routes.serve_metrics => {
            let body = metrics.render_prometheus();
            write_response(
                &mut stream,
                "200 OK",
                "text/plain; version=0.0.4; charset=utf-8",
                &body,
                head_only,
                None,
            )
            .await
        }
        _ => {
            write_response(
                &mut stream,
                "404 Not Found",
                "text/plain; charset=utf-8",
                "not found\n",
                head_only,
                None,
            )
            .await
        }
    }
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
        return Some(pos + 4);
    }
    buf.windows(2).position(|w| w == b"\n\n").map(|pos| pos + 2)
}

async fn write_response(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &str,
    head_only: bool,
    extra_headers: Option<&str>,
) -> std::io::Result<()> {
    let extra = extra_headers.unwrap_or("");
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nConnection: close\r\n{extra}\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    if !head_only && !body.is_empty() {
        stream.write_all(body.as_bytes()).await?;
    }
    stream.flush().await?;
    let _ = stream.shutdown().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_optional_socket_addr_handles_disabled_and_valid_values() {
        assert_eq!(parse_optional_socket_addr(None).unwrap(), None);
        assert_eq!(parse_optional_socket_addr(Some("")).unwrap(), None);
        assert_eq!(parse_optional_socket_addr(Some("   ")).unwrap(), None);
        assert_eq!(parse_optional_socket_addr(Some("none")).unwrap(), None);
        assert_eq!(parse_optional_socket_addr(Some("DISABLED")).unwrap(), None);
        assert_eq!(parse_optional_socket_addr(Some("off")).unwrap(), None);
        assert_eq!(
            parse_optional_socket_addr(Some("127.0.0.1:13133")).unwrap(),
            Some("127.0.0.1:13133".parse().unwrap())
        );
        assert_eq!(
            parse_optional_socket_addr(Some("[::1]:8888")).unwrap(),
            Some("[::1]:8888".parse().unwrap())
        );
        assert!(parse_optional_socket_addr(Some("not-an-addr")).is_err());
    }

    #[test]
    fn prometheus_exposition_renders_all_weaver_metrics_and_cumulative_buckets() {
        assert_eq!(ALL_METRICS.len(), 10);
        assert!(TELEMETRY_SCHEMA_URL.contains("otlp-mmap/schemas/"));
        // Verify zero-overhead #[repr(transparent)] pre-sized storage derived from Weaver registry.
        assert_eq!(
            std::mem::size_of::<ActiveFilesGauge>(),
            std::mem::size_of::<AtomicU64>()
        );
        assert_eq!(ExportBatchesCounter::CARDINALITY, 12);
        assert_eq!(
            std::mem::size_of::<ExportBatchesCounter>(),
            12 * std::mem::size_of::<AtomicU64>()
        );

        let metrics = CollectorMetrics::new();
        metrics.active_files.inc();
        metrics.active_files.inc();
        metrics.active_files.dec();
        metrics
            .quarantined_files
            .inc(OtlpMmapQuarantineReason::Sigbus);
        metrics
            .quarantined_files
            .inc(OtlpMmapQuarantineReason::Corrupt);
        metrics.frames_drained.add(OtlpMmapSignal::Metrics, 10);
        metrics.frames_drained.add(OtlpMmapSignal::Traces, 20);
        metrics.frames_drained.add(OtlpMmapSignal::Logs, 30);
        metrics.producer_dropped_frames.add(OtlpMmapSignal::Logs, 4);
        metrics.producer_shed_frames.add(7);
        metrics.producer_backpressure_waits.add(2);
        metrics.export_queue_drops.inc(OtlpMmapSignal::Traces);
        metrics.export_batches.inc(
            OtlpMmapExportProtocol::Otlp,
            OtlpMmapExportStatus::Ok,
            OtlpMmapSignal::Metrics,
        );
        metrics.export_duration.record(
            OtlpMmapExportProtocol::Otlp,
            OtlpMmapSignal::Metrics,
            Duration::from_millis(3),
        );
        metrics.export_batches.inc(
            OtlpMmapExportProtocol::Otlp,
            OtlpMmapExportStatus::Error,
            OtlpMmapSignal::Metrics,
        );
        metrics.export_duration.record(
            OtlpMmapExportProtocol::Otlp,
            OtlpMmapSignal::Metrics,
            Duration::from_secs(12),
        );
        metrics
            .export_retries
            .inc(OtlpMmapExportProtocol::Otlp, OtlpMmapSignal::Metrics);

        let body = metrics.render_prometheus();
        for desc in ALL_METRICS {
            assert!(
                body.contains(&format!("# HELP {} {}", desc.prometheus_name, desc.brief)),
                "missing HELP for {}",
                desc.prometheus_name
            );
            assert!(
                body.contains(&format!(
                    "# TYPE {} {}",
                    desc.prometheus_name, desc.prometheus_type
                )),
                "missing TYPE for {}",
                desc.prometheus_name
            );
        }

        assert!(body.contains("otlp_mmap_collector_active_files 1\n"));
        assert!(body.contains(
            "otlp_mmap_collector_quarantined_files_total{otlp_mmap_quarantine_reason=\"sigbus\"} 1\n"
        ));
        assert!(body.contains(
            "otlp_mmap_collector_quarantined_files_total{otlp_mmap_quarantine_reason=\"corrupt\"} 1\n"
        ));
        assert!(body.contains(
            "otlp_mmap_collector_frames_drained_total{otlp_mmap_signal=\"metrics\"} 10\n"
        ));
        assert!(body.contains(
            "otlp_mmap_collector_frames_drained_total{otlp_mmap_signal=\"traces\"} 20\n"
        ));
        assert!(
            body.contains(
                "otlp_mmap_collector_frames_drained_total{otlp_mmap_signal=\"logs\"} 30\n"
            )
        );
        assert!(body.contains(
            "otlp_mmap_collector_producer_dropped_frames_total{otlp_mmap_signal=\"logs\"} 4\n"
        ));
        assert!(body.contains("otlp_mmap_collector_producer_shed_frames_total 7\n"));
        assert!(body.contains("otlp_mmap_collector_producer_backpressure_waits_total 2\n"));
        assert!(body.contains(
            "otlp_mmap_collector_export_queue_drops_total{otlp_mmap_signal=\"traces\"} 1\n"
        ));
        assert!(body.contains(
            "otlp_mmap_collector_export_batches_total{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_export_status=\"ok\",otlp_mmap_signal=\"metrics\"} 1\n"
        ));
        assert!(body.contains(
            "otlp_mmap_collector_export_batches_total{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_export_status=\"error\",otlp_mmap_signal=\"metrics\"} 1\n"
        ));
        assert!(body.contains(
            "otlp_mmap_collector_export_retries_total{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_signal=\"metrics\"} 1\n"
        ));
        // 3ms falls into le="0.005" (1) and 12s falls into le="+Inf" (cumulative 2).
        assert!(body.contains(
            "otlp_mmap_collector_export_duration_seconds_bucket{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_signal=\"metrics\",le=\"0.001\"} 0\n"
        ));
        assert!(body.contains(
            "otlp_mmap_collector_export_duration_seconds_bucket{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_signal=\"metrics\",le=\"0.005\"} 1\n"
        ));
        assert!(body.contains(
            "otlp_mmap_collector_export_duration_seconds_bucket{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_signal=\"metrics\",le=\"10\"} 1\n"
        ));
        assert!(body.contains(
            "otlp_mmap_collector_export_duration_seconds_bucket{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_signal=\"metrics\",le=\"+Inf\"} 2\n"
        ));
        assert!(body.contains(
            "otlp_mmap_collector_export_duration_seconds_sum{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_signal=\"metrics\"} 12.003000000\n"
        ));
        assert!(body.contains(
            "otlp_mmap_collector_export_duration_seconds_count{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_signal=\"metrics\"} 2\n"
        ));
    }

    #[test]
    fn health_state_tracks_readiness_shutdown_and_loop_stall() {
        let shutdown = Arc::new(AtomicBool::new(false));
        let health = HealthState::new(Arc::clone(&shutdown), Duration::from_millis(80));
        // Before startup finishes: live=true, ready=false
        assert!(health.is_live());
        assert!(!health.is_ready());

        health.mark_loop_tick();
        health.mark_ready();
        assert!(health.is_live());
        assert!(health.is_ready());

        // Shutdown flips readiness immediately to false
        shutdown.store(true, Ordering::Release);
        assert!(!health.is_ready());

        // Stalled event loop flips liveness to false after timeout
        std::thread::sleep(Duration::from_millis(100));
        assert!(!health.is_live());
    }
}
