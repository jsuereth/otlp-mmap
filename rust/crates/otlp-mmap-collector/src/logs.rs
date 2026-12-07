#![deny(unsafe_code)]

use crate::convert::{
    any_value_view_to_proto, resource_entry_to_proto, scope_entry_to_proto, tlv_attr_view_to_proto,
};
use ahash::AHashMap;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use otlp_mmap_core::codec01::LogEventView;
use otlp_mmap_core::codec02::{LogAuxView, LogsBatchView};
use otlp_mmap_core::dict::DictionaryReader;

/// Flat per-scope bucket collector with a single-scope fast path (ADR-004).
pub struct EventCollector {
    /// `(scope_ref, Vec<LogRecord>)` buckets. Fast path checks `last_scope_idx` first.
    buckets: Vec<(u32, Vec<LogRecord>)>,
    last_scope_ref: u32,
    last_bucket_idx: usize,
    total_records: usize,
    max_batch_size: usize,
}

impl EventCollector {
    pub fn new(max_batch_size: usize) -> Self {
        Self {
            buckets: Vec::with_capacity(4),
            last_scope_ref: 0,
            last_bucket_idx: usize::MAX,
            total_records: 0,
            max_batch_size,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.total_records
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.total_records == 0
    }

    #[inline]
    pub fn is_full(&self) -> bool {
        self.total_records >= self.max_batch_size
    }

    #[inline]
    fn push_record(&mut self, scope_ref: u32, record: LogRecord) {
        self.total_records += 1;
        if self.last_bucket_idx < self.buckets.len() && self.last_scope_ref == scope_ref {
            self.buckets[self.last_bucket_idx].1.push(record);
            return;
        }
        if let Some((idx, (_, vec))) = self
            .buckets
            .iter_mut()
            .enumerate()
            .find(|(_, (sr, _))| *sr == scope_ref)
        {
            vec.push(record);
            self.last_scope_ref = scope_ref;
            self.last_bucket_idx = idx;
        } else {
            let idx = self.buckets.len();
            let mut vec = Vec::with_capacity(64);
            vec.push(record);
            self.buckets.push((scope_ref, vec));
            self.last_scope_ref = scope_ref;
            self.last_bucket_idx = idx;
        }
    }

    /// Ingests a Codec `0x01` `LogEventView` directly into `ScopeLogBuckets`.
    pub fn record_log_view(&mut self, view: &LogEventView<'_>, dict: &DictionaryReader) {
        let event_name = view
            .event_name_ref
            .and_then(|r| dict.get_string(r).ok())
            .map(|a| a.as_str().to_owned())
            .unwrap_or_default();
        let body = view.body.as_ref().map(|b| any_value_view_to_proto(b, dict));
        let attributes = view
            .attrs()
            .flatten()
            .map(|a| tlv_attr_view_to_proto(&a, dict))
            .collect();
        let (flags, trace_id, span_id) = match view.span_context {
            Some(ctx) => (ctx.flags, ctx.trace_id.to_vec(), ctx.span_id.to_vec()),
            None => (0, Vec::new(), Vec::new()),
        };

        let record = LogRecord {
            time_unix_nano: view.time_unix_nano,
            observed_time_unix_nano: view.observed_time_unix_nano.unwrap_or(0),
            severity_number: view.severity_number as i32,
            severity_text: view.severity_text.unwrap_or("").to_owned(),
            body,
            attributes,
            dropped_attributes_count: view.dropped_attributes_count,
            flags,
            trace_id,
            span_id,
            event_name,
        };
        self.push_record(view.scope_ref, record);
    }

    /// Ingests a Codec `0x02` `LogsBatchView` directly into `ScopeLogBuckets`.
    pub fn record_logs_batch(&mut self, batch: &LogsBatchView<'_>, dict: &DictionaryReader) {
        let aux_entries: Vec<LogAuxView<'_>> = batch.aux_iter().flatten().collect();

        for row in 0..batch.row_count() {
            let scope_ref = batch.scope_ref(row);
            let event_name_ref = batch.event_name_ref(row);
            let event_name = if event_name_ref != 0 {
                dict.get_string(event_name_ref)
                    .map(|a| a.as_str().to_owned())
                    .unwrap_or_default()
            } else {
                String::new()
            };
            let body = batch
                .body(row)
                .ok()
                .map(|b| any_value_view_to_proto(&b, dict));
            let attributes = batch
                .csr
                .row_attrs(row)
                .flatten()
                .map(|a| tlv_attr_view_to_proto(&a, dict))
                .collect();

            let aux = if batch.row_flags(row) != 0 {
                aux_entries.iter().find(|a| a.row_idx as usize == row)
            } else {
                None
            };

            let (
                observed_time_unix_nano,
                severity_text,
                dropped_attributes_count,
                flags,
                trace_id,
                span_id,
            ) = match aux {
                Some(a) => {
                    let (fl, tid, sid) = match a.span_context {
                        Some(ctx) => (ctx.flags, ctx.trace_id.to_vec(), ctx.span_id.to_vec()),
                        None => (0, Vec::new(), Vec::new()),
                    };
                    (
                        a.observed_time_unix_nano.unwrap_or(0),
                        a.severity_text.unwrap_or("").to_owned(),
                        a.dropped_attributes_count,
                        fl,
                        tid,
                        sid,
                    )
                }
                None => (0, String::new(), 0, 0, Vec::new(), Vec::new()),
            };

            let record = LogRecord {
                time_unix_nano: batch.timestamp_ns(row),
                observed_time_unix_nano,
                severity_number: batch.severity_number(row) as i32,
                severity_text,
                body,
                attributes,
                dropped_attributes_count,
                flags,
                trace_id,
                span_id,
                event_name,
            };
            self.push_record(scope_ref, record);
        }
    }

    /// Drains all buffered log records into an OTLP `ExportLogsServiceRequest`.
    pub fn take_batch_otlp(&mut self, dict: &DictionaryReader) -> Option<ExportLogsServiceRequest> {
        if self.total_records == 0 {
            return None;
        }
        let buckets = std::mem::take(&mut self.buckets);
        self.total_records = 0;
        self.last_scope_ref = 0;
        self.last_bucket_idx = usize::MAX;

        let mut by_resource: AHashMap<u32, Vec<ScopeLogs>> = AHashMap::new();
        for (scope_ref, log_records) in buckets {
            if log_records.is_empty() {
                continue;
            }
            let (resource_ref, scope, schema_url) = match dict.get_scope(scope_ref) {
                Ok(s) => {
                    let (ps, su) = scope_entry_to_proto(&s, dict);
                    (s.resource_ref, Some(ps), su)
                }
                Err(_) => (0, None, String::new()),
            };
            by_resource
                .entry(resource_ref)
                .or_default()
                .push(ScopeLogs {
                    scope,
                    log_records,
                    schema_url,
                });
        }

        let mut resource_logs = Vec::with_capacity(by_resource.len());
        for (res_ref, scope_logs) in by_resource {
            let (resource, schema_url) = if res_ref != 0 {
                dict.get_resource(res_ref)
                    .map(|r| resource_entry_to_proto(&r, dict))
                    .map(|(r, u)| (Some(r), u))
                    .unwrap_or((None, String::new()))
            } else {
                (None, String::new())
            };
            resource_logs.push(ResourceLogs {
                resource,
                scope_logs,
                schema_url,
            });
        }

        Some(ExportLogsServiceRequest { resource_logs })
    }
}
