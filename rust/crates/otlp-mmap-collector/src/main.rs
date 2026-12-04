use std::path::{Path, PathBuf};

use clap::Parser;
use otlp_mmap_collector::{
    CollectorSdkConfig, Error, LogSdkConfig, MetricSdkConfig, OtlpGrpcExporter, TraceSdkConfig,
    run_pipelines_with_exporters,
};

/// An MMAP Collector.
#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    /// Name of the OTLP-MMAP file to read in.
    #[arg(short, long, env = "SDK_MMAP_EXPORTER_FILE")]
    input: String,

    /// The OTLP exporter endpoint to fire data into.
    #[arg(
        short,
        long,
        env = "OTEL_EXPORTER_OTLP_ENDPOINT",
        default_value = "http://localhost:4317"
    )]
    otlp_endpoint: String,
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let args = Args::try_parse()?;
    let path = Path::new(&args.input).to_path_buf();
    while !path.exists() {
        println!("Waiting for {} to be available", path.display());
        tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
    }
    println!("Starting SDK");
    let config = CollectorSdkConfig {
        metrics: MetricSdkConfig {
            metric_endpoint: args.otlp_endpoint.to_owned(),
            ..Default::default()
        },
        logs: LogSdkConfig {
            log_endpoint: args.otlp_endpoint.to_owned(),
            ..Default::default()
        },
        traces: TraceSdkConfig {
            trace_endpoint: args.otlp_endpoint.to_owned(),
            ..Default::default()
        },
    };
    run_sdk_mmap(&config, path).await
}

async fn run_sdk_mmap(config: &CollectorSdkConfig, export_file: PathBuf) -> Result<(), Error> {
    let trace_exporter = OtlpGrpcExporter::connect_with_retry(
        config.traces.trace_endpoint.clone(),
        config.traces.retry.clone(),
    )
    .await?;
    let metric_exporter = OtlpGrpcExporter::connect_with_retry(
        config.metrics.metric_endpoint.clone(),
        config.metrics.retry.clone(),
    )
    .await?;
    let log_exporter = OtlpGrpcExporter::connect_with_retry(
        config.logs.log_endpoint.clone(),
        config.logs.retry.clone(),
    )
    .await?;

    run_pipelines_with_exporters(
        &export_file,
        config,
        &trace_exporter,
        &metric_exporter,
        &log_exporter,
    )
    .await
}
