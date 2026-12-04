//! API and tests for collecting MMAP SDK files into OTLP messages.
//!
//! This package defines necessary components and methods to read an OTLP-mmap file and
//! convert it into vanilla OTLP messages that can be fired at an OTLP endpoint.
//!
//! This mirrors the implementation behavior of an OpenTelemetry SDK and provides
//! compliance to its specification.

mod config;
mod error;
pub mod exporter;
pub mod log;
pub mod metric;
#[cfg(test)]
pub mod test_utils;
/// Tracing event handler.
pub mod trace;

// Re-expose errors
pub use error::Error;
// Re-expose config
pub use config::{CollectorSdkConfig, LogSdkConfig, MetricSdkConfig, RetryConfig, TraceSdkConfig};
// Re-expose exporter traits & default gRPC implementation
pub use exporter::{LogExporter, MetricExporter, OtlpGrpcExporter, TraceExporter};

use otlp_mmap_core::{
    OtlpDictionary, OtlpMmapReader, PartialResource, PartialScope, RingBufferReader,
};
use otlp_mmap_protocol::KeyValueRef;
use std::{
    collections::HashMap,
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crate::{
    log::EventCollector,
    metric::{CollectedMetric, MetricStorage},
    trace::{ActiveSpans, TrackedSpan},
};

/// Returns the current wall-clock time as UNIX epoch nanoseconds.
fn current_unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

/// Implementation of an OpenTelemetry SDK that pulls in events from an MMap file.
pub struct CollectorSdk {
    reader: OtlpMmapReader,
}

/// Creates a new collector sdk.
pub fn new_collector_sdk(path: &Path) -> Result<CollectorSdk, Error> {
    Ok(CollectorSdk {
        reader: OtlpMmapReader::new(path)?,
    })
}

impl CollectorSdk {
    /// Returns true if the underlying OTLP-MMAP file has been reinitialized since it was opened.
    pub fn has_file_changed(&self) -> bool {
        self.reader.has_file_changed()
    }

    /// Records metrics from the ringbuffer and reports them at an interval to an OTLP/gRPC endpoint.
    pub async fn record_metrics(&self, config: &MetricSdkConfig) -> Result<(), Error> {
        let exporter = OtlpGrpcExporter::connect_with_retry(
            config.metric_endpoint.clone(),
            config.retry.clone(),
        )
        .await?;
        self.record_metrics_with_exporter(config, &exporter).await
    }

    /// Records metrics from the ringbuffer and reports them at an interval using a custom [`MetricExporter`].
    pub async fn record_metrics_with_exporter<E: MetricExporter>(
        &self,
        config: &MetricSdkConfig,
        exporter: &E,
    ) -> Result<(), Error> {
        println!("Starting metrics pipeline");
        let mut metric_storage = MetricStorage::new();
        let report_interval = config.report_interval;
        let cumulative_start = self.reader.start_time();
        let mut last_collection_time = cumulative_start;

        loop {
            // If the file is out of date, bail on this reading.
            if self.reader.has_file_changed() {
                return Err(Error::OtlpMmapOutofData);
            }
            let send_by_time =
                tokio::time::sleep_until(tokio::time::Instant::now() + report_interval);
            tokio::pin!(send_by_time);
            loop {
                tokio::select! {
                    m = self.reader.metrics().try_read_next() => {
                        metric_storage.handle_measurement(self.reader.dictionary(), m?)?
                    },
                    _ = &mut send_by_time => {
                        if self.reader.has_file_changed() {
                            return Err(Error::OtlpMmapOutofData);
                        }
                        let now_nanos = current_unix_nanos();
                        let ctx = metric::CollectionContext::with_delta_start(
                            cumulative_start,
                            last_collection_time,
                            now_nanos,
                        );
                        last_collection_time = now_nanos;
                        let metrics = metric_storage.collect(&ctx);
                        if !metrics.is_empty() {
                            let batch = self.try_create_metric_batch(metrics).await?;
                            if !batch.resource_metrics.is_empty() {
                                exporter.export(batch).await?;
                            }
                        }
                        // Go back to outer loop and reset report time.
                        break;
                    }
                }
            }
        }
    }

    /// Converts a batch of collected metrics into an OTLP metrics export request using dictionary lookup.
    async fn try_create_metric_batch(
        &self,
        batch: Vec<CollectedMetric>,
    ) -> Result<
        opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest,
        Error,
    > {
        if batch.is_empty() {
            return Ok(
                opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest {
                    resource_metrics: Vec::new(),
                },
            );
        }

        let mut scope_map: HashMap<i64, Vec<opentelemetry_proto::tonic::metrics::v1::Metric>> =
            HashMap::new();
        for metric in batch {
            scope_map
                .entry(metric.scope_ref)
                .or_default()
                .push(metric.metric);
        }

        let mut resource_map: HashMap<i64, Vec<(i64, PartialScope)>> = HashMap::new();
        for scope_ref in scope_map.keys() {
            let scope = self.reader.dictionary().try_lookup_scope(*scope_ref)?;
            resource_map
                .entry(scope.resource_ref)
                .or_default()
                .push((*scope_ref, scope));
        }

        let mut result =
            opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest {
                resource_metrics: Vec::with_capacity(resource_map.len()),
            };
        for (resource_ref, scopes) in resource_map {
            let partial_resource = self
                .reader
                .dictionary()
                .try_lookup_resource_with_schema(resource_ref)?;
            let mut resource_metrics = opentelemetry_proto::tonic::metrics::v1::ResourceMetrics {
                resource: Some(partial_resource.resource),
                scope_metrics: Vec::with_capacity(scopes.len()),
                schema_url: partial_resource.schema_url,
            };
            for (sid, partial_scope) in scopes {
                if let Some(metrics) = scope_map.remove(&sid)
                    && !metrics.is_empty()
                {
                    resource_metrics.scope_metrics.push(
                        opentelemetry_proto::tonic::metrics::v1::ScopeMetrics {
                            scope: Some(partial_scope.scope),
                            metrics,
                            schema_url: partial_scope.schema_url,
                        },
                    );
                }
            }
            if !resource_metrics.scope_metrics.is_empty() {
                result.resource_metrics.push(resource_metrics);
            }
        }
        Ok(result)
    }

    /// Opens an OTLP/gRPC connection and forwards logs from the mmap file to it.
    pub async fn send_logs_to(&self, config: &LogSdkConfig) -> Result<(), Error> {
        let exporter =
            OtlpGrpcExporter::connect_with_retry(config.log_endpoint.clone(), config.retry.clone())
                .await?;
        self.send_logs_with_exporter(config, &exporter).await
    }

    /// Reads logs from the mmap file and forwards batches using a custom [`LogExporter`].
    pub async fn send_logs_with_exporter<E: LogExporter>(
        &self,
        config: &LogSdkConfig,
        exporter: &E,
    ) -> Result<(), Error> {
        println!("Starting logs pipeline");
        let mut collector = EventCollector::new();
        loop {
            if self.reader.has_file_changed() {
                return Err(Error::OtlpMmapOutofData);
            }
            if let Some(log_batch) = collector
                .try_create_next_batch(
                    self.reader.events(),
                    self.reader.dictionary(),
                    config.max_batch_length,
                    config.batch_timeout,
                )
                .await?
                && !log_batch.resource_logs.is_empty()
            {
                exporter.export(log_batch).await?;
            }
        }
    }

    /// Opens an OTLP/gRPC connection and forwards traces from the mmap file to it.
    pub async fn send_traces_to(&self, config: &TraceSdkConfig) -> Result<(), Error> {
        let exporter = OtlpGrpcExporter::connect_with_retry(
            config.trace_endpoint.clone(),
            config.retry.clone(),
        )
        .await?;
        self.send_traces_with_exporter(config, &exporter).await
    }

    /// Reads spans from the mmap file and forwards batches using a custom [`TraceExporter`].
    pub async fn send_traces_with_exporter<E: TraceExporter>(
        &self,
        config: &TraceSdkConfig,
        exporter: &E,
    ) -> Result<(), Error> {
        println!("Starting trace pipeline");
        let mut spans = ActiveSpans::with_limits(config.active_span_ttl, config.max_active_spans);
        loop {
            if self.reader.has_file_changed() {
                return Err(Error::OtlpMmapOutofData);
            }
            let span_batch = spans
                .try_buffer_spans(
                    self.reader.spans(),
                    self.reader.dictionary(),
                    config.max_batch_length,
                    config.batch_timeout,
                )
                .await?;
            if span_batch.is_empty() {
                continue;
            }
            let next_batch = self.try_create_span_batch(span_batch).await?;
            if !next_batch.resource_spans.is_empty() {
                exporter.export(next_batch).await?;
            }
        }
    }

    /// Converts a batch of tracked spans into an OTLP trace export request using dictionary lookup.
    async fn try_create_span_batch(
        &self,
        batch: Vec<TrackedSpan>,
    ) -> Result<opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest, Error>
    {
        if batch.is_empty() {
            return Ok(
                opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest {
                    resource_spans: Vec::new(),
                },
            );
        }

        let mut scope_map: HashMap<i64, Vec<opentelemetry_proto::tonic::trace::v1::Span>> =
            HashMap::new();
        for span in batch {
            scope_map
                .entry(span.scope_ref)
                .or_default()
                .push(span.current);
        }

        let mut resource_map: HashMap<i64, Vec<(i64, PartialScope)>> = HashMap::new();
        for scope_ref in scope_map.keys() {
            let scope = self.reader.dictionary().try_lookup_scope(*scope_ref)?;
            resource_map
                .entry(scope.resource_ref)
                .or_default()
                .push((*scope_ref, scope));
        }

        let mut result =
            opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest {
                resource_spans: Vec::with_capacity(resource_map.len()),
            };
        for (resource_ref, scopes) in resource_map {
            let partial_resource = self
                .reader
                .dictionary()
                .try_lookup_resource_with_schema(resource_ref)?;
            let mut resource_spans = opentelemetry_proto::tonic::trace::v1::ResourceSpans {
                resource: Some(partial_resource.resource),
                scope_spans: Vec::with_capacity(scopes.len()),
                schema_url: partial_resource.schema_url,
            };
            for (sid, partial_scope) in scopes {
                if let Some(spans) = scope_map.remove(&sid)
                    && !spans.is_empty()
                {
                    resource_spans.scope_spans.push(
                        opentelemetry_proto::tonic::trace::v1::ScopeSpans {
                            scope: Some(partial_scope.scope),
                            spans,
                            schema_url: partial_scope.schema_url,
                        },
                    );
                }
            }
            if !resource_spans.scope_spans.is_empty() {
                result.resource_spans.push(resource_spans);
            }
        }
        Ok(result)
    }
}

/// Runs a single collection session for an already-opened [`CollectorSdk`] using custom exporters,
/// monitoring for file resets every `file_poll_interval`.
pub async fn run_session_with_exporters<TE, ME, LE>(
    sdk: Arc<CollectorSdk>,
    config: &CollectorSdkConfig,
    trace_exporter: &TE,
    metric_exporter: &ME,
    log_exporter: &LE,
    file_poll_interval: Duration,
) -> Result<(), Error>
where
    TE: TraceExporter,
    ME: MetricExporter,
    LE: LogExporter,
{
    let watch_file = async {
        loop {
            tokio::time::sleep(file_poll_interval).await;
            if sdk.has_file_changed() {
                return Err::<(), Error>(Error::OtlpMmapOutofData);
            }
        }
    };

    tokio::select! {
        r = sdk.send_traces_with_exporter(&config.traces, trace_exporter) => {
            println!("Trace completed {r:?}");
            r
        }
        r = sdk.send_logs_with_exporter(&config.logs, log_exporter) => {
            println!("Logs completed {r:?}");
            r
        }
        r = sdk.record_metrics_with_exporter(&config.metrics, metric_exporter) => {
            println!("Metrics completed {r:?}");
            r
        }
        r = watch_file => r,
    }
}

/// Runs all collector pipelines against `export_file` with automatic file-reset detection
/// and reopen recovery whenever the producer reinitializes the mmap file.
pub async fn run_pipelines_with_exporters<TE, ME, LE>(
    export_file: &Path,
    config: &CollectorSdkConfig,
    trace_exporter: &TE,
    metric_exporter: &ME,
    log_exporter: &LE,
) -> Result<(), Error>
where
    TE: TraceExporter,
    ME: MetricExporter,
    LE: LogExporter,
{
    let file_poll_interval = Duration::from_millis(250);
    loop {
        while !export_file.exists() {
            println!("Waiting for {} to be available", export_file.display());
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let sdk = Arc::new(new_collector_sdk(export_file)?);
        match run_session_with_exporters(
            sdk,
            config,
            trace_exporter,
            metric_exporter,
            log_exporter,
            file_poll_interval,
        )
        .await
        {
            Ok(()) => return Ok(()),
            Err(Error::OtlpMmapOutofData) => {
                println!(
                    "Detected OTLP-MMAP file reset at {}, reopening reader...",
                    export_file.display()
                );
                // Small delay to allow producer to finish initializing the new header.
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Attribute lookup trait used so we can write tests without creating an mmap file.
pub trait AttributeLookup {
    /// Converts an OTLP-MMAP KeyValueRef, performing dictionary lookups as needed.
    fn try_convert_attribute(
        &self,
        kv: KeyValueRef,
    ) -> Result<opentelemetry_proto::tonic::common::v1::KeyValue, Error>;
}

/// Lookup trait for non-attribute SDK things.
pub trait SdkLookup: AttributeLookup {
    /// Looks up a scope from the dictionary by reference.
    fn try_lookup_scope(&self, instrumentation_scope_ref: i64) -> Result<PartialScope, Error>;
    /// Looks up a resource from the dictionary by reference.
    fn try_lookup_resource(
        &self,
        resource_ref: i64,
    ) -> Result<opentelemetry_proto::tonic::resource::v1::Resource, Error>;
    /// Looks up a resource along with its associated schema URL from the dictionary.
    fn try_lookup_resource_with_schema(&self, resource_ref: i64) -> Result<PartialResource, Error>;
    /// Looks up a string from the dictionary by reference.
    fn try_read_string(&self, string_ref: i64) -> Result<String, Error>;
    /// Looks up an OTLP-MMAP metric definition.
    fn try_lookup_metric(&self, metric_ref: i64) -> Result<otlp_mmap_protocol::MetricRef, Error>;
    /// Converts an OTLP-MMAP AnyValue, performing dictionary lookups as needed.
    fn try_convert_anyvalue(
        &self,
        value: otlp_mmap_protocol::AnyValue,
    ) -> Result<Option<opentelemetry_proto::tonic::common::v1::AnyValue>, Error>;
}

/// Abstract trait to interact with ring buffers.
#[allow(async_fn_in_trait)]
pub trait AsyncEventQueue<T>
where
    T: prost::Message + std::default::Default + 'static + Sync,
{
    /// Asynchronously read next value. This will not return until a value is available.
    async fn try_read_next(&self) -> Result<T, Error>;
}

impl AttributeLookup for OtlpDictionary {
    fn try_convert_attribute(
        &self,
        kv: KeyValueRef,
    ) -> Result<opentelemetry_proto::tonic::common::v1::KeyValue, Error> {
        Ok(self.try_convert_kv(kv)?)
    }
}

/// SdkLookup implementation for `OtlpDictionary`.
impl SdkLookup for OtlpDictionary {
    fn try_lookup_scope(&self, instrumentation_scope_ref: i64) -> Result<PartialScope, Error> {
        Ok(self.try_lookup_scope(instrumentation_scope_ref)?)
    }

    fn try_lookup_resource(
        &self,
        resource_ref: i64,
    ) -> Result<opentelemetry_proto::tonic::resource::v1::Resource, Error> {
        Ok(self.try_lookup_resource(resource_ref)?)
    }

    fn try_lookup_resource_with_schema(&self, resource_ref: i64) -> Result<PartialResource, Error> {
        Ok(self.try_lookup_resource_with_schema(resource_ref)?)
    }

    fn try_read_string(&self, string_ref: i64) -> Result<String, Error> {
        Ok(self.try_lookup_string(string_ref)?)
    }

    fn try_lookup_metric(&self, metric_ref: i64) -> Result<otlp_mmap_protocol::MetricRef, Error> {
        Ok(self.try_lookup_metric_stream(metric_ref)?)
    }

    fn try_convert_anyvalue(
        &self,
        value: otlp_mmap_protocol::AnyValue,
    ) -> Result<Option<opentelemetry_proto::tonic::common::v1::AnyValue>, Error> {
        Ok(self.try_convert_anyvalue(value)?)
    }
}

/// Implementation of AsyncEventQueue over the raw otlp-mmap-core readers.
impl<T: prost::Message + std::default::Default + 'static + Sync> AsyncEventQueue<T>
    for RingBufferReader<T>
{
    /// Exponential back-off spin-lock reading.
    async fn try_read_next(&self) -> Result<T, Error> {
        for _ in 0..10 {
            if let Some(result) = self.try_read()? {
                return Ok(result);
            } else {
                tokio::task::yield_now().await;
            }
        }
        // Sleep spin, exponentially slower.
        let mut d = Duration::from_millis(1);
        loop {
            if let Some(result) = self.try_read()? {
                return Ok(result);
            } else {
                tokio::time::sleep(d).await;
            }
            if d.as_secs() < 1 {
                d *= 2;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::MockOtlpService;
    use opentelemetry_proto::tonic::collector::{
        logs::v1::{ExportLogsServiceRequest, logs_service_server::LogsServiceServer},
        metrics::v1::ExportMetricsServiceRequest,
        trace::v1::ExportTraceServiceRequest,
    };
    use otlp_mmap_core::{OtlpMmapConfig, OtlpMmapWriter};
    use otlp_mmap_protocol::{Event as MmapEvent, InstrumentationScope, Resource};
    use std::sync::{Arc, Mutex};
    use tempfile::NamedTempFile;
    use tokio::sync::mpsc;
    use tonic::transport::Server;

    #[tokio::test]
    async fn test_span_grouping_logic_and_schema_urls() -> Result<(), Box<dyn std::error::Error>> {
        let file = NamedTempFile::new()?;
        let config = otlp_mmap_core::OtlpMmapConfig::default();
        let writer = OtlpMmapWriter::new(file.path(), &config)?;

        let res1_schema = writer
            .dictionary()
            .try_write_string("https://opentelemetry.io/schemas/1.26.0")?;
        let scope1_schema = writer
            .dictionary()
            .try_write_string("https://opentelemetry.io/schemas/1.25.0")?;

        let res1_ref = writer.dictionary().try_write(&Resource {
            schema_url_ref: res1_schema,
            ..Default::default()
        })?;
        let res2_ref = writer.dictionary().try_write(&Resource {
            ..Default::default()
        })?;

        let s1_name = writer.dictionary().try_write_string("s1")?;
        let s2_name = writer.dictionary().try_write_string("s2")?;
        let v = writer.dictionary().try_write_string("1.0")?;

        let scope1_ref = writer.dictionary().try_write(&InstrumentationScope {
            name_ref: s1_name,
            version_ref: v,
            resource_ref: res1_ref,
            schema_url_ref: scope1_schema,
            ..Default::default()
        })?;
        let scope2_ref = writer.dictionary().try_write(&InstrumentationScope {
            name_ref: s2_name,
            version_ref: v,
            resource_ref: res2_ref,
            ..Default::default()
        })?;

        let sdk = CollectorSdk {
            reader: OtlpMmapReader::new(file.path())?,
        };

        // Empty batch returns empty request cleanly
        let empty = sdk.try_create_span_batch(vec![]).await?;
        assert!(empty.resource_spans.is_empty());

        let batch = vec![
            TrackedSpan {
                scope_ref: scope1_ref,
                current: opentelemetry_proto::tonic::trace::v1::Span {
                    name: "span1".to_owned(),
                    ..Default::default()
                },
            },
            TrackedSpan {
                scope_ref: scope1_ref,
                current: opentelemetry_proto::tonic::trace::v1::Span {
                    name: "span2".to_owned(),
                    ..Default::default()
                },
            },
            TrackedSpan {
                scope_ref: scope2_ref,
                current: opentelemetry_proto::tonic::trace::v1::Span {
                    name: "span3".to_owned(),
                    ..Default::default()
                },
            },
        ];

        let result = sdk.try_create_span_batch(batch).await?;

        assert_eq!(result.resource_spans.len(), 2);
        let rs1 = result
            .resource_spans
            .iter()
            .find(|rs| {
                rs.scope_spans
                    .iter()
                    .any(|ss| ss.scope.as_ref().map(|s| s.name == "s1").unwrap_or(false))
            })
            .expect("Failed to find resource spans with scope s1");
        assert_eq!(rs1.schema_url, "https://opentelemetry.io/schemas/1.26.0");
        assert_eq!(rs1.scope_spans.len(), 1);
        assert_eq!(
            rs1.scope_spans[0].schema_url,
            "https://opentelemetry.io/schemas/1.25.0"
        );
        assert_eq!(rs1.scope_spans[0].spans.len(), 2);

        let rs2 = result
            .resource_spans
            .iter()
            .find(|rs| {
                rs.scope_spans
                    .iter()
                    .any(|ss| ss.scope.as_ref().expect("Resource with empty scope").name == "s2")
            })
            .expect("Failed to find resource spans with scope s2");
        assert_eq!(rs2.schema_url, "");
        assert_eq!(rs2.scope_spans.len(), 1);
        assert_eq!(rs2.scope_spans[0].spans.len(), 1);

        Ok(())
    }

    #[tokio::test]
    async fn test_metric_grouping_logic_and_schema_urls() -> Result<(), Box<dyn std::error::Error>>
    {
        let file = NamedTempFile::new()?;
        let config = otlp_mmap_core::OtlpMmapConfig::default();
        let writer = OtlpMmapWriter::new(file.path(), &config)?;

        let res_schema = writer
            .dictionary()
            .try_write_string("https://opentelemetry.io/schemas/res")?;
        let scope_schema = writer
            .dictionary()
            .try_write_string("https://opentelemetry.io/schemas/scope")?;

        let res1_ref = writer.dictionary().try_write(&Resource {
            schema_url_ref: res_schema,
            ..Default::default()
        })?;
        let s1_name = writer.dictionary().try_write_string("s1")?;
        let v = writer.dictionary().try_write_string("1.0")?;

        let scope1_ref = writer.dictionary().try_write(&InstrumentationScope {
            name_ref: s1_name,
            version_ref: v,
            resource_ref: res1_ref,
            schema_url_ref: scope_schema,
            ..Default::default()
        })?;

        let sdk = CollectorSdk {
            reader: OtlpMmapReader::new(file.path())?,
        };

        // Empty batch returns empty request cleanly
        let empty = sdk.try_create_metric_batch(vec![]).await?;
        assert!(empty.resource_metrics.is_empty());

        let metrics = vec![CollectedMetric {
            scope_ref: scope1_ref,
            metric: opentelemetry_proto::tonic::metrics::v1::Metric {
                name: "m1".to_owned(),
                ..Default::default()
            },
        }];

        let result = sdk.try_create_metric_batch(metrics).await?;
        assert_eq!(result.resource_metrics.len(), 1);
        assert_eq!(
            result.resource_metrics[0].schema_url,
            "https://opentelemetry.io/schemas/res"
        );
        assert_eq!(result.resource_metrics[0].scope_metrics.len(), 1);
        assert_eq!(
            result.resource_metrics[0].scope_metrics[0].schema_url,
            "https://opentelemetry.io/schemas/scope"
        );
        assert_eq!(result.resource_metrics[0].scope_metrics[0].metrics.len(), 1);

        Ok(())
    }

    struct MockDelayedReader {
        attempts: Mutex<usize>,
        max_attempts: usize,
    }

    impl MockDelayedReader {
        fn try_read(&self) -> Result<Option<MmapEvent>, Error> {
            let mut attempts = self
                .attempts
                .lock()
                .expect("Did not expect mutex poisoning in test");
            if *attempts >= self.max_attempts {
                Ok(Some(MmapEvent::default()))
            } else {
                *attempts += 1;
                Ok(None)
            }
        }
    }

    impl AsyncEventQueue<MmapEvent> for MockDelayedReader {
        async fn try_read_next(&self) -> Result<MmapEvent, Error> {
            for _ in 0..10 {
                if let Some(result) = self.try_read()? {
                    return Ok(result);
                } else {
                    tokio::task::yield_now().await;
                }
            }
            let mut d = Duration::from_millis(1);
            loop {
                if let Some(result) = self.try_read()? {
                    return Ok(result);
                } else {
                    tokio::time::sleep(d).await;
                }
                if d.as_secs() < 1 {
                    d *= 2;
                }
            }
        }
    }

    #[tokio::test]
    async fn test_async_read_backoff() -> Result<(), Error> {
        tokio::time::pause();
        let reader = MockDelayedReader {
            attempts: Mutex::new(0),
            max_attempts: 15,
        };

        let read_future = reader.try_read_next();
        tokio::pin!(read_future);

        tokio::select! {
            _ = &mut read_future => panic!("Should not be ready"),
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }

        tokio::time::advance(Duration::from_millis(100)).await;

        let result = read_future.await?;
        assert_eq!(result, MmapEvent::default());

        Ok(())
    }

    #[tokio::test]
    async fn test_file_change_detection() -> Result<(), Box<dyn std::error::Error>> {
        let file = NamedTempFile::new()?;
        let config = otlp_mmap_core::OtlpMmapConfig::default();

        {
            let _writer = OtlpMmapWriter::new(file.path(), &config)?;
        }

        let sdk = CollectorSdk {
            reader: OtlpMmapReader::new(file.path())?,
        };

        assert!(!sdk.reader.has_file_changed());

        tokio::time::sleep(Duration::from_millis(10)).await;
        {
            let _writer2 = OtlpMmapWriter::new(file.path(), &config)?;
        }

        assert!(sdk.reader.has_file_changed());

        Ok(())
    }

    #[tokio::test]
    async fn test_record_metrics_connect_failure() -> Result<(), Box<dyn std::error::Error>> {
        let file = NamedTempFile::new()?;
        let writer_config = OtlpMmapConfig::default();
        let _ = OtlpMmapWriter::new(file.path(), &writer_config)?;

        let sdk = CollectorSdk {
            reader: OtlpMmapReader::new(file.path())?,
        };

        let config = MetricSdkConfig {
            metric_endpoint: "http://domain.invalid:4317".to_owned(),
            ..Default::default()
        };
        let result = sdk.record_metrics(&config).await;
        assert!(result.is_err());

        Ok(())
    }

    #[tokio::test]
    async fn test_end_to_end_logs_batching() -> Result<(), Box<dyn std::error::Error>> {
        let file = NamedTempFile::new()?;
        let config = otlp_mmap_core::OtlpMmapConfig::default();
        let writer = OtlpMmapWriter::new(file.path(), &config)?;

        let res_ref = writer.dictionary().try_write(&Resource {
            ..Default::default()
        })?;
        let s_name = writer.dictionary().try_write_string("scope")?;
        let v = writer.dictionary().try_write_string("1.0")?;
        let scope_ref = writer.dictionary().try_write(&InstrumentationScope {
            name_ref: s_name,
            version_ref: v,
            resource_ref: res_ref,
            ..Default::default()
        })?;

        let (logs_tx, mut logs_rx) = mpsc::channel(10);
        let (metrics_tx, _) = mpsc::channel(1);
        let (trace_tx, _) = mpsc::channel(1);
        let should_fail = Arc::new(Mutex::new(false));

        let mock_service = MockOtlpService {
            logs_tx,
            metrics_tx,
            trace_tx,
            should_fail: should_fail.clone(),
        };

        let addr = "127.0.0.1:0";
        let listener = std::net::TcpListener::bind(addr)?;
        let local_addr = listener.local_addr()?;
        drop(listener);

        tokio::spawn(async move {
            Server::builder()
                .add_service(LogsServiceServer::new(mock_service))
                .serve(local_addr)
                .await
        });

        tokio::time::sleep(Duration::from_millis(100)).await;

        writer.events().try_write(&MmapEvent {
            scope_ref,
            time_unix_nano: 123,
            severity_text: "INFO".to_owned(),
            ..Default::default()
        })?;
        let sdk = CollectorSdk {
            reader: OtlpMmapReader::new(file.path())?,
        };
        let config = LogSdkConfig {
            log_endpoint: format!("http://{}", local_addr),
            batch_timeout: tokio::time::Duration::from_secs(1),
            ..Default::default()
        };
        let log_pipeline = sdk.send_logs_to(&config);
        tokio::select! {
            _ = log_pipeline => {
                panic!("Did not expect logs pipeline to finish!")
            }
            r = logs_rx.recv() => {
                let received = r.expect("Expected log batch, received nothing");
                assert_eq!(received.resource_logs.len(), 1);
                assert_eq!(
                    received.resource_logs[0].scope_logs[0].log_records[0].time_unix_nano,
                    123
                );
            }
        }

        // Test permanent failure
        *should_fail.lock().expect("lock was tainted in test") = true;
        let log_pipeline = sdk.send_logs_to(&config);
        writer.events().try_write(&MmapEvent {
            scope_ref,
            time_unix_nano: 456,
            ..Default::default()
        })?;
        let result = log_pipeline.await;
        assert!(result.is_err());

        Ok(())
    }

    struct ChannelExporter {
        logs_tx: mpsc::Sender<ExportLogsServiceRequest>,
        metrics_tx: mpsc::Sender<ExportMetricsServiceRequest>,
        traces_tx: mpsc::Sender<ExportTraceServiceRequest>,
    }

    impl LogExporter for ChannelExporter {
        async fn export(&self, request: ExportLogsServiceRequest) -> Result<(), Error> {
            let _ = self.logs_tx.send(request).await;
            Ok(())
        }
    }

    impl MetricExporter for ChannelExporter {
        async fn export(&self, request: ExportMetricsServiceRequest) -> Result<(), Error> {
            let _ = self.metrics_tx.send(request).await;
            Ok(())
        }
    }

    impl TraceExporter for ChannelExporter {
        async fn export(&self, request: ExportTraceServiceRequest) -> Result<(), Error> {
            let _ = self.traces_tx.send(request).await;
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_file_reset_automatic_reopen_recovery() -> Result<(), Box<dyn std::error::Error>> {
        let file = NamedTempFile::new()?;
        let path = file.path().to_path_buf();
        let mmap_cfg = OtlpMmapConfig::default();

        // Session 1 writer
        let writer1 = OtlpMmapWriter::new(&path, &mmap_cfg)?;
        let res1 = writer1.dictionary().try_write(&Resource::default())?;
        let s1 = writer1.dictionary().try_write_string("session1")?;
        let scope1 = writer1.dictionary().try_write(&InstrumentationScope {
            name_ref: s1,
            resource_ref: res1,
            ..Default::default()
        })?;

        writer1.events().try_write(&MmapEvent {
            scope_ref: scope1,
            time_unix_nano: 1111,
            severity_text: "INFO".to_owned(),
            ..Default::default()
        })?;

        let (logs_tx, mut logs_rx) = mpsc::channel(10);
        let (metrics_tx, _metrics_rx) = mpsc::channel(10);
        let (traces_tx, _traces_rx) = mpsc::channel(10);
        let exporter = Arc::new(ChannelExporter {
            logs_tx,
            metrics_tx,
            traces_tx,
        });

        let sdk_cfg = CollectorSdkConfig {
            logs: LogSdkConfig {
                max_batch_length: 1,
                batch_timeout: Duration::from_millis(50),
                ..Default::default()
            },
            traces: TraceSdkConfig {
                max_batch_length: 1,
                batch_timeout: Duration::from_millis(50),
                ..Default::default()
            },
            metrics: MetricSdkConfig {
                report_interval: Duration::from_millis(100),
                ..Default::default()
            },
        };

        let path_clone = path.clone();
        let exporter_clone = exporter.clone();
        let handle = tokio::spawn(async move {
            let _ = run_pipelines_with_exporters(
                &path_clone,
                &sdk_cfg,
                exporter_clone.as_ref(),
                exporter_clone.as_ref(),
                exporter_clone.as_ref(),
            )
            .await;
        });

        // Receive event from session 1
        let batch1 = tokio::time::timeout(Duration::from_secs(3), logs_rx.recv())
            .await?
            .expect("session 1 log batch");
        assert_eq!(
            batch1.resource_logs[0].scope_logs[0].log_records[0].time_unix_nano,
            1111
        );

        // Simulate producer restart: drop old writer and reinitialize mmap file!
        drop(writer1);
        tokio::time::sleep(Duration::from_millis(20)).await;
        let writer2 = OtlpMmapWriter::new(&path, &mmap_cfg)?;
        let res2 = writer2.dictionary().try_write(&Resource::default())?;
        let s2 = writer2.dictionary().try_write_string("session2")?;
        let scope2 = writer2.dictionary().try_write(&InstrumentationScope {
            name_ref: s2,
            resource_ref: res2,
            ..Default::default()
        })?;
        writer2.events().try_write(&MmapEvent {
            scope_ref: scope2,
            time_unix_nano: 2222,
            severity_text: "WARN".to_owned(),
            ..Default::default()
        })?;

        // Collector should automatically detect reset, reopen, and emit session 2 event!
        let batch2 = tokio::time::timeout(Duration::from_secs(3), logs_rx.recv())
            .await?
            .expect("session 2 log batch after reopen");
        assert_eq!(
            batch2.resource_logs[0].scope_logs[0].log_records[0].time_unix_nano,
            2222
        );
        assert_eq!(
            batch2.resource_logs[0].scope_logs[0]
                .scope
                .as_ref()
                .expect("scope")
                .name,
            "session2"
        );

        handle.abort();
        Ok(())
    }

    #[tokio::test]
    async fn test_metrics_pipeline_timestamps_nonzero_and_skip_empty()
    -> Result<(), Box<dyn std::error::Error>> {
        let file = NamedTempFile::new()?;
        let mmap_cfg = OtlpMmapConfig::default();
        let writer = OtlpMmapWriter::new(file.path(), &mmap_cfg)?;

        let res = writer.dictionary().try_write(&Resource::default())?;
        let s_name = writer.dictionary().try_write_string("metrics_scope")?;
        let scope_ref = writer.dictionary().try_write(&InstrumentationScope {
            name_ref: s_name,
            resource_ref: res,
            ..Default::default()
        })?;
        let metric_ref = writer
            .dictionary()
            .try_write(&otlp_mmap_protocol::MetricRef {
                name: "test.counter".to_owned(),
                instrumentation_scope_ref: scope_ref,
                aggregation: Some(otlp_mmap_protocol::metric_ref::Aggregation::Sum(
                    otlp_mmap_protocol::metric_ref::Sum {
                        aggregation_temporality:
                            opentelemetry_proto::tonic::metrics::v1::AggregationTemporality::Delta
                                as i32,
                        is_monotonic: true,
                    },
                )),
                ..Default::default()
            })?;

        writer
            .measurements()
            .try_write(&otlp_mmap_protocol::Measurement {
                metric_ref,
                time_unix_nano: 1000,
                value: Some(otlp_mmap_protocol::measurement::Value::AsLong(7)),
                ..Default::default()
            })?;

        let (logs_tx, _) = mpsc::channel(1);
        let (metrics_tx, mut metrics_rx) = mpsc::channel(10);
        let (traces_tx, _) = mpsc::channel(1);
        let exporter = ChannelExporter {
            logs_tx,
            metrics_tx,
            traces_tx,
        };

        let sdk = CollectorSdk {
            reader: OtlpMmapReader::new(file.path())?,
        };
        let cfg = MetricSdkConfig {
            report_interval: Duration::from_millis(50),
            ..Default::default()
        };

        let pipeline = sdk.record_metrics_with_exporter(&cfg, &exporter);
        tokio::select! {
            res = pipeline => panic!("Unexpected pipeline exit: {res:?}"),
            batch = metrics_rx.recv() => {
                let req = batch.expect("expected metric batch");
                assert_eq!(req.resource_metrics.len(), 1);
                let metric = &req.resource_metrics[0].scope_metrics[0].metrics[0];
                let Some(opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(sum)) = &metric.data else {
                    panic!("Expected Sum");
                };
                let dp = &sum.data_points[0];
                assert!(dp.start_time_unix_nano > 0);
                assert!(dp.time_unix_nano > 0, "current_unix_nano must not be 0");
                assert_eq!(
                    dp.value,
                    Some(opentelemetry_proto::tonic::metrics::v1::number_data_point::Value::AsInt(7))
                );
            }
        }

        Ok(())
    }
}
