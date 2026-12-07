//! Configuration for SDK-MMAP Collector

/// Retry configuration for transient export errors.
#[derive(Debug, Clone)]
pub struct RetryConfig {
    /// Maximum number of retry attempts after an initial failure.
    pub max_retries: usize,
    /// Initial backoff duration before the first retry.
    pub initial_backoff: tokio::time::Duration,
    /// Maximum backoff duration between retries.
    pub max_backoff: tokio::time::Duration,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: 5,
            initial_backoff: tokio::time::Duration::from_millis(100),
            max_backoff: tokio::time::Duration::from_secs(10),
        }
    }
}

/// Configuration for the mmap collector.
#[derive(Default, Debug, Clone)]
pub struct CollectorSdkConfig {
    pub metrics: MetricSdkConfig,
    pub logs: LogSdkConfig,
    pub traces: TraceSdkConfig,
}

/// Metric SDK Configuration
#[derive(Debug, Clone)]
pub struct MetricSdkConfig {
    /// The reporting interval for metrics.
    pub report_interval: tokio::time::Duration,
    /// OTLP endpoint to fire metrics at.
    pub metric_endpoint: String,
    /// Retry configuration for transient export failures.
    pub retry: RetryConfig,
}

/// Log SDK Configuration
#[derive(Debug, Clone)]
pub struct LogSdkConfig {
    /// Maximum length of log batches
    pub max_batch_length: usize,
    /// The maximum wait time before sending a log batch.
    pub batch_timeout: tokio::time::Duration,
    /// OTLP endpoint to fire logs at.
    pub log_endpoint: String,
    /// Retry configuration for transient export failures.
    pub retry: RetryConfig,
}

/// Trace SDK Configuration
#[derive(Debug, Clone)]
pub struct TraceSdkConfig {
    /// OTLP endpoint to fire traces at.
    pub trace_endpoint: String,
    /// Maximum length of span batches
    pub max_batch_length: usize,
    /// The maximum wait time before sending a span batch.
    pub batch_timeout: tokio::time::Duration,
    /// Time-to-live for active in-flight spans before garbage collection.
    pub active_span_ttl: tokio::time::Duration,
    /// Maximum number of active in-flight spans kept in memory.
    pub max_active_spans: usize,
    /// Retry configuration for transient export failures.
    pub retry: RetryConfig,
}

const DEFAULT_OTLP_ENDPOINT: &str = "http://localhost:4317";

impl Default for MetricSdkConfig {
    fn default() -> Self {
        Self {
            report_interval: tokio::time::Duration::from_secs(60),
            metric_endpoint: DEFAULT_OTLP_ENDPOINT.to_owned(),
            retry: RetryConfig::default(),
        }
    }
}

impl Default for LogSdkConfig {
    fn default() -> Self {
        Self {
            max_batch_length: 1000,
            batch_timeout: tokio::time::Duration::from_secs(60),
            log_endpoint: DEFAULT_OTLP_ENDPOINT.to_owned(),
            retry: RetryConfig::default(),
        }
    }
}

impl Default for TraceSdkConfig {
    fn default() -> Self {
        Self {
            max_batch_length: 1000,
            batch_timeout: tokio::time::Duration::from_secs(60),
            trace_endpoint: DEFAULT_OTLP_ENDPOINT.to_owned(),
            active_span_ttl: tokio::time::Duration::from_secs(300),
            max_active_spans: 100_000,
            retry: RetryConfig::default(),
        }
    }
}
