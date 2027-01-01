use super::convert::{
    otel_log_any_to_owned_any, otel_sc_to_wire_8bit, system_time_to_nanos, with_tlv_refs,
};
use super::{ProviderInner, log_ring_write_error};
use opentelemetry::logs::{
    AnyValue as OtelLogAnyValue, LogRecord as OtelLogRecord, Logger as OtelLogger,
    LoggerProvider as OtelLoggerProvider, Severity,
};
use opentelemetry::trace::TraceContextExt;
use opentelemetry::{Context, InstrumentationScope, Key, SpanId, TraceFlags, TraceId, otel_warn};
use otlp_mmap_core::codec01::{LogEventWrite, encode_log_event};
use otlp_mmap_core::layout::SignalKind;
use otlp_mmap_core::shm::now_unix_nanos;
use otlp_mmap_core::tlv::{OwnedTlvAttr, SpanContext};
use std::borrow::Cow;
use std::sync::Arc;
use std::time::SystemTime;

/// OpenTelemetry [`LoggerProvider`](OtelLoggerProvider) backed by OTLP-MMAP v2.
#[derive(Clone)]
pub struct OtlpMmapLoggerProvider {
    inner: Arc<ProviderInner>,
}

impl OtlpMmapLoggerProvider {
    pub(crate) fn new(inner: Arc<ProviderInner>) -> Self {
        Self { inner }
    }
}

impl OtelLoggerProvider for OtlpMmapLoggerProvider {
    type Logger = OtlpMmapLogger;

    fn logger_with_scope(&self, scope: InstrumentationScope) -> Self::Logger {
        let scope_ref = self.inner.intern_scope(&scope);
        OtlpMmapLogger {
            inner: Arc::clone(&self.inner),
            scope_ref,
        }
    }
}

/// OpenTelemetry [`LogRecord`](OtelLogRecord) produced by [`OtlpMmapLogger::create_log_record`].
#[derive(Debug, Clone, Default)]
pub struct OtlpMmapLogRecord {
    event_name: Option<&'static str>,
    target: Option<Cow<'static, str>>,
    timestamp: Option<SystemTime>,
    observed_timestamp: Option<SystemTime>,
    severity_text: Option<&'static str>,
    severity_number: Option<Severity>,
    body: Option<OtelLogAnyValue>,
    attributes: Vec<(Key, OtelLogAnyValue)>,
    trace_context: Option<(TraceId, SpanId, Option<TraceFlags>)>,
}

impl OtelLogRecord for OtlpMmapLogRecord {
    fn set_event_name(&mut self, name: &'static str) {
        self.event_name = Some(name);
    }

    fn set_target<T>(&mut self, target: T)
    where
        T: Into<Cow<'static, str>>,
    {
        self.target = Some(target.into());
    }

    fn set_timestamp(&mut self, timestamp: SystemTime) {
        self.timestamp = Some(timestamp);
    }

    fn set_observed_timestamp(&mut self, timestamp: SystemTime) {
        self.observed_timestamp = Some(timestamp);
    }

    fn set_severity_text(&mut self, text: &'static str) {
        self.severity_text = Some(text);
    }

    fn set_severity_number(&mut self, number: Severity) {
        self.severity_number = Some(number);
    }

    fn set_body(&mut self, body: OtelLogAnyValue) {
        self.body = Some(body);
    }

    fn add_attributes<I, K, V>(&mut self, attributes: I)
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<Key>,
        V: Into<OtelLogAnyValue>,
    {
        for (k, v) in attributes {
            self.add_attribute(k, v);
        }
    }

    fn add_attribute<K, V>(&mut self, key: K, value: V)
    where
        K: Into<Key>,
        V: Into<OtelLogAnyValue>,
    {
        let key = key.into();
        if key.as_str().is_empty() {
            return;
        }
        self.attributes.push((key, value.into()));
    }

    fn set_trace_context(
        &mut self,
        trace_id: TraceId,
        span_id: SpanId,
        trace_flags: Option<TraceFlags>,
    ) {
        self.trace_context = Some((trace_id, span_id, trace_flags));
    }
}

/// OpenTelemetry [`Logger`](OtelLogger) emitting crash-immediate Codec `0x01` logs to OTLP-MMAP v2.
#[derive(Clone)]
pub struct OtlpMmapLogger {
    inner: Arc<ProviderInner>,
    scope_ref: u32,
}

impl OtelLogger for OtlpMmapLogger {
    type LogRecord = OtlpMmapLogRecord;

    fn create_log_record(&self) -> Self::LogRecord {
        OtlpMmapLogRecord::default()
    }

    fn emit(&self, record: Self::LogRecord) {
        if self.inner.is_closed() || Context::is_current_telemetry_suppressed() {
            return;
        }

        let severity_number = record.severity_number.map(|s| s as u8).unwrap_or(0);

        let d = self.inner.writer.dict();
        let (time_unix_nano, observed_time_unix_nano) =
            match (record.timestamp, record.observed_timestamp) {
                (Some(ts), Some(obs)) => {
                    (system_time_to_nanos(ts), Some(system_time_to_nanos(obs)))
                }
                (Some(ts), None) => (system_time_to_nanos(ts), Some(now_unix_nanos())),
                (None, Some(obs)) => (now_unix_nanos(), Some(system_time_to_nanos(obs))),
                (None, None) => {
                    let now = now_unix_nanos();
                    (now, Some(now))
                }
            };

        let event_name_ref = match record.event_name {
            Some(s) if !s.is_empty() => match d.intern_string(s) {
                Ok(r) if r != 0 => Some(r),
                Ok(_) => None,
                Err(err) => {
                    if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                        otel_warn!(
                            name: "OtlpMmap.Logs.InternEventNameFailed",
                            error = err.to_string().as_str(),
                            suppressed_similar = suppressed
                        );
                    }
                    None
                }
            },
            _ => None,
        };

        let span_context = match record.trace_context {
            Some((tid, sid, flags)) if tid != TraceId::INVALID && sid != SpanId::INVALID => {
                Some(SpanContext {
                    trace_id: tid.to_bytes(),
                    span_id: sid.to_bytes(),
                    // Per OTLP Logs proto spec, LogRecord.flags carries only 8-bit W3C trace flags.
                    flags: flags.map(|f| u32::from(f.to_u8()) & 0xFF).unwrap_or(0),
                })
            }
            Some(_) => None,
            None => Context::map_current(|cx| {
                if cx.has_active_span() {
                    let span = cx.span();
                    let sc = span.span_context();
                    if sc.is_valid() {
                        return Some(otel_sc_to_wire_8bit(sc));
                    }
                }
                None
            }),
        };

        let owned_body = match record.body.as_ref() {
            Some(b) => match otel_log_any_to_owned_any(d, b, 0) {
                Ok(v) => Some(v),
                Err(err) => {
                    if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                        otel_warn!(
                            name: "OtlpMmap.Logs.ConvertBodyFailed",
                            error = err.to_string().as_str(),
                            suppressed_similar = suppressed
                        );
                    }
                    None
                }
            },
            None => None,
        };

        let mut owned_attrs = Vec::with_capacity(record.attributes.len());
        let mut dropped = 0u32;
        for (k, v) in &record.attributes {
            if k.as_str().is_empty() {
                continue;
            }
            match (
                d.intern_string(k.as_str()),
                otel_log_any_to_owned_any(d, v, 0),
            ) {
                (Ok(kr), Ok(val)) => owned_attrs.push(OwnedTlvAttr {
                    key_ref: kr as u64,
                    value: val,
                }),
                _ => {
                    dropped = dropped.saturating_add(1);
                }
            }
        }

        let max_len = self.inner.writer.max_frame_size(SignalKind::Logs) as usize;
        let mut buf = vec![0u8; max_len];
        with_tlv_refs(
            &owned_attrs,
            owned_body.as_ref(),
            |tlv_refs, body_ref| match encode_log_event(
                &mut buf,
                &LogEventWrite {
                    scope_ref: self.scope_ref,
                    time_unix_nano,
                    observed_time_unix_nano,
                    severity_number,
                    severity_text: record.severity_text.filter(|s| !s.is_empty()),
                    event_name_ref,
                    dropped_attributes_count: (dropped > 0).then_some(dropped),
                    span_context,
                    body: body_ref,
                    attrs: tlv_refs,
                },
            ) {
                Ok(len) => {
                    if let Err(err) = self.inner.write_log_frame(&buf[..len]) {
                        log_ring_write_error("logs", err, &self.inner.write_err_limiter);
                    }
                }
                Err(err) => {
                    if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                        otel_warn!(
                            name: "OtlpMmap.Logs.EncodeFailed",
                            error = err.to_string().as_str(),
                            suppressed_similar = suppressed
                        );
                    }
                }
            },
        );
    }

    fn event_enabled(&self, _level: Severity, _target: &str, _name: Option<&str>) -> bool {
        !self.inner.is_closed() && !Context::is_current_telemetry_suppressed()
    }
}
