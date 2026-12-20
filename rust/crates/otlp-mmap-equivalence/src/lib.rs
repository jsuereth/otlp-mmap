#![deny(unsafe_code)]

//! Differential OpenTelemetry SDK vs. OTLP-MMAP equivalence harness, OTLP/OTAP capture server,
//! semantic normalizer/comparator, and Markdown/HTML report generator.

pub mod aggregate;
pub mod capture;
pub mod diff;
pub mod normalize;
pub mod quirks;
pub mod report;
pub mod runner;
pub mod scenarios;
