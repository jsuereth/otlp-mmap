#![deny(unsafe_code)]

use crate::compact::{
    CompactAnyValue, CompactAttr, CompactAttrVec, CompactLogRecord, CompactLogsBatch,
    CompactResource, CompactResourceLogs, CompactScope, CompactScopeLogs, CompactStr,
};
use ahash::{AHashMap, RandomState};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use otlp_mmap_core::codec01::LogEventView;
use otlp_mmap_core::codec02::{LogAuxView, LogsBatchView};
use otlp_mmap_core::dict::DictionaryReader;
use std::collections::HashMap;

/// Default maximum distinct `scope_ref` buckets buffered per log batch (`R-11`).
pub const DEFAULT_MAX_SCOPE_BUCKETS: usize = 256;
const LINEAR_BUCKET_THRESHOLD: usize = 8;

/// Flat per-scope bucket collector with a single-scope fast path (ADR-004),
/// O(1) indexed lookup above 8 scopes, compact dictionary-interned records, and strict
/// batch/bucket caps (`R-11`).
pub struct EventCollector {
    /// `(scope_ref, Vec<CompactLogRecord>)` buckets. Fast path checks `last_scope_idx` first.
    buckets: Vec<(u32, Vec<CompactLogRecord>)>,
    /// Seeded O(1) scope index activated once `buckets.len() > LINEAR_BUCKET_THRESHOLD`.
    bucket_index: Option<HashMap<u32, usize, RandomState>>,
    last_scope_ref: u32,
    last_bucket_idx: usize,
    total_records: usize,
    max_batch_size: usize,
    max_buckets: usize,
    dropped_records: u64,
}

impl EventCollector {
    pub fn new(max_batch_size: usize) -> Self {
        Self::with_limits(max_batch_size, DEFAULT_MAX_SCOPE_BUCKETS)
    }

    pub fn with_limits(max_batch_size: usize, max_buckets: usize) -> Self {
        Self {
            buckets: Vec::with_capacity(4),
            bucket_index: None,
            last_scope_ref: 0,
            last_bucket_idx: usize::MAX,
            total_records: 0,
            max_batch_size: max_batch_size.max(1),
            max_buckets: max_buckets.max(1),
            dropped_records: 0,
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
    pub fn remaining_capacity(&self) -> usize {
        self.max_batch_size.saturating_sub(self.total_records)
    }

    #[inline]
    pub fn bucket_count(&self) -> usize {
        self.buckets.len()
    }

    #[inline]
    pub fn dropped_records(&self) -> u64 {
        self.dropped_records
    }

    #[inline]
    fn push_record(&mut self, scope_ref: u32, record: CompactLogRecord) {
        if self.total_records >= self.max_batch_size {
            self.dropped_records = self.dropped_records.saturating_add(1);
            return;
        }
        if self.last_bucket_idx < self.buckets.len() && self.last_scope_ref == scope_ref {
            self.buckets[self.last_bucket_idx].1.push(record);
            self.total_records += 1;
            return;
        }

        let found_idx = if let Some(ref index) = self.bucket_index {
            index.get(&scope_ref).copied()
        } else {
            self.buckets.iter().position(|(sr, _)| *sr == scope_ref)
        };

        if let Some(idx) = found_idx {
            self.buckets[idx].1.push(record);
            self.last_scope_ref = scope_ref;
            self.last_bucket_idx = idx;
            self.total_records += 1;
            return;
        }

        if self.buckets.len() >= self.max_buckets {
            self.dropped_records = self.dropped_records.saturating_add(1);
            return;
        }

        let idx = self.buckets.len();
        let mut vec = Vec::with_capacity(64.min(self.max_batch_size));
        vec.push(record);
        self.buckets.push((scope_ref, vec));
        if let Some(ref mut index) = self.bucket_index {
            index.insert(scope_ref, idx);
        } else if self.buckets.len() > LINEAR_BUCKET_THRESHOLD {
            let mut index =
                HashMap::with_capacity_and_hasher(self.buckets.len() * 2, RandomState::new());
            for (i, (sr, _)) in self.buckets.iter().enumerate() {
                index.insert(*sr, i);
            }
            self.bucket_index = Some(index);
        }
        self.last_scope_ref = scope_ref;
        self.last_bucket_idx = idx;
        self.total_records += 1;
    }

    /// Ingests a Codec `0x01` `LogEventView` directly into compact per-scope buckets.
    pub fn record_log_view(&mut self, view: &LogEventView<'_>, dict: &DictionaryReader) {
        if self.total_records >= self.max_batch_size {
            self.dropped_records = self.dropped_records.saturating_add(1);
            return;
        }
        let event_name = view
            .event_name_ref
            .map(|r| CompactStr::from_dict_ref(dict, r))
            .unwrap_or(CompactStr::Empty);
        let body = view
            .body
            .as_ref()
            .map(|b| CompactAnyValue::from_tlv_view(b, dict));
        let attributes: CompactAttrVec = view
            .attrs()
            .flatten()
            .map(|a| CompactAttr::from_tlv_view(&a, dict))
            .collect();
        let (flags, trace_id, span_id) = match view.span_context {
            Some(ctx) => (ctx.flags, Some(ctx.trace_id), Some(ctx.span_id)),
            None => (0, None, None),
        };

        let record = CompactLogRecord {
            time_unix_nano: view.time_unix_nano,
            observed_time_unix_nano: view.observed_time_unix_nano.unwrap_or(0),
            severity_number: view.severity_number as i32,
            severity_text: view
                .severity_text
                .map(CompactStr::from_severity_text)
                .unwrap_or(CompactStr::Empty),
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

    /// Ingests a Codec `0x02` `LogsBatchView` directly into compact per-scope buckets.
    pub fn record_logs_batch(&mut self, batch: &LogsBatchView<'_>, dict: &DictionaryReader) {
        if self.total_records >= self.max_batch_size {
            self.dropped_records = self
                .dropped_records
                .saturating_add(batch.row_count() as u64);
            return;
        }
        let mut aux_iter = batch.aux_iter().flatten().peekable();
        let aux_entries: Vec<LogAuxView<'_>> = if aux_iter.peek().is_some() {
            aux_iter.collect()
        } else {
            Vec::new()
        };

        for row in 0..batch.row_count() {
            if self.total_records >= self.max_batch_size {
                self.dropped_records = self
                    .dropped_records
                    .saturating_add((batch.row_count() - row) as u64);
                break;
            }
            let scope_ref = batch.scope_ref(row);
            let event_name = CompactStr::from_dict_ref(dict, batch.event_name_ref(row));
            let body = batch
                .body(row)
                .ok()
                .map(|b| CompactAnyValue::from_tlv_view(&b, dict));
            let attributes: CompactAttrVec = batch
                .csr
                .row_attrs(row)
                .flatten()
                .map(|a| CompactAttr::from_tlv_view(&a, dict))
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
                        Some(ctx) => (ctx.flags, Some(ctx.trace_id), Some(ctx.span_id)),
                        None => (0, None, None),
                    };
                    (
                        a.observed_time_unix_nano.unwrap_or(0),
                        a.severity_text
                            .map(CompactStr::from_severity_text)
                            .unwrap_or(CompactStr::Empty),
                        a.dropped_attributes_count,
                        fl,
                        tid,
                        sid,
                    )
                }
                None => (0, CompactStr::Empty, 0, 0, None, None),
            };

            let record = CompactLogRecord {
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

    /// Drains all buffered log records into a zero-protobuf [`CompactLogsBatch`] suitable for
    /// direct OTAP Arrow encoding via `encode_logs_otap_batch`.
    pub fn take_batch_compact(&mut self, dict: &DictionaryReader) -> Option<CompactLogsBatch> {
        if self.total_records == 0 {
            return None;
        }
        let buckets = std::mem::take(&mut self.buckets);
        self.bucket_index = None;
        self.total_records = 0;
        self.last_scope_ref = 0;
        self.last_bucket_idx = usize::MAX;

        let mut by_resource: AHashMap<u32, Vec<CompactScopeLogs>> = AHashMap::new();
        for (scope_ref, log_records) in buckets {
            if log_records.is_empty() {
                continue;
            }
            let (resource_ref, scope, schema_url) = match dict.get_scope(scope_ref) {
                Ok(s) => {
                    let (cs, su) = CompactScope::from_entry(&s, dict);
                    (s.resource_ref, Some(cs), su)
                }
                Err(_) => (0, None, CompactStr::Empty),
            };
            by_resource
                .entry(resource_ref)
                .or_default()
                .push(CompactScopeLogs {
                    scope,
                    log_records,
                    schema_url,
                });
        }

        let mut resource_logs = Vec::with_capacity(by_resource.len());
        for (res_ref, scope_logs) in by_resource {
            let (resource, schema_url) = if res_ref != 0 {
                dict.get_resource(res_ref)
                    .map(|r| CompactResource::from_entry(&r, dict))
                    .map(|(r, u)| (Some(r), u))
                    .unwrap_or((None, CompactStr::Empty))
            } else {
                (None, CompactStr::Empty)
            };
            resource_logs.push(CompactResourceLogs {
                resource,
                scope_logs,
                schema_url,
            });
        }

        Some(CompactLogsBatch { resource_logs })
    }

    /// Drains all buffered log records into an OTLP `ExportLogsServiceRequest`.
    pub fn take_batch_otlp(&mut self, dict: &DictionaryReader) -> Option<ExportLogsServiceRequest> {
        self.take_batch_compact(dict)
            .map(CompactLogsBatch::into_proto)
    }
}
