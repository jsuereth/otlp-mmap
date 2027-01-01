#![deny(unsafe_code)]

use crate::compact::{
    AttributeValueLimits, CompactAnyValue, CompactLogRecord, CompactLogsBatch, CompactResource,
    CompactResourceLogs, CompactScope, CompactScopeLogs, CompactStr,
    collect_compact_attrs_dedup_capped,
};
use crate::config::{
    CompiledLanePolicy, CompiledLoggerConfigurator, EntityResourceMerger, LaneBackpressureMode,
    LogLimits, ResolvedLoggerConfig,
};
use ahash::{AHashMap, RandomState};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use otlp_mmap_core::codec01::LogEventView;
use otlp_mmap_core::codec02::{LogAuxView, LogsBatchView};
use otlp_mmap_core::dict::DictionaryReader;
use otlp_mmap_core::shm::now_unix_nanos;
use std::collections::HashMap;
use std::sync::Arc;

/// Default maximum distinct `scope_ref` buckets buffered per log batch (`R-11`).
pub const DEFAULT_MAX_SCOPE_BUCKETS: usize = 256;
const LINEAR_BUCKET_THRESHOLD: usize = 8;
const MAX_SCOPE_CONFIG_CACHE: usize = 4096;
const MAX_MERGED_RESOURCE_CACHE: usize = 256;

/// Flat per-scope bucket collector with a single-scope fast path (ADR-004),
/// O(1) indexed lookup above 8 scopes, per-`scope_ref` cached `logger_configurator`,
/// Entity-aware Resource merging, compact dictionary-interned records, and strict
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
    filtered_records: u64,
    shed_records: u64,
    limits: LogLimits,
    logger_configurator: Arc<CompiledLoggerConfigurator>,
    scope_config_cache: AHashMap<u32, ResolvedLoggerConfig>,
    /// 1-entry inline L0 cache for consecutive logs from the same `scope_ref`.
    last_cfg_scope_ref: u32,
    last_cfg_resolved: ResolvedLoggerConfig,
    lane_policy: CompiledLanePolicy,
    shedding_active: bool,
    resource_merger: Arc<EntityResourceMerger>,
    merged_resource_cache: AHashMap<u32, (Option<CompactResource>, CompactStr)>,
}

impl EventCollector {
    pub fn new(max_batch_size: usize) -> Self {
        Self::with_limits(max_batch_size, DEFAULT_MAX_SCOPE_BUCKETS)
    }

    pub fn with_limits(max_batch_size: usize, max_buckets: usize) -> Self {
        Self::with_policies(
            max_batch_size,
            max_buckets,
            LogLimits::default(),
            Arc::new(CompiledLoggerConfigurator::default()),
            CompiledLanePolicy::default(),
            Arc::new(EntityResourceMerger::default()),
        )
    }

    pub fn with_policies(
        max_batch_size: usize,
        max_buckets: usize,
        limits: LogLimits,
        logger_configurator: Arc<CompiledLoggerConfigurator>,
        lane_policy: CompiledLanePolicy,
        resource_merger: Arc<EntityResourceMerger>,
    ) -> Self {
        Self {
            buckets: Vec::with_capacity(4),
            bucket_index: None,
            last_scope_ref: 0,
            last_bucket_idx: usize::MAX,
            total_records: 0,
            max_batch_size: max_batch_size.max(1),
            max_buckets: max_buckets.max(1),
            dropped_records: 0,
            filtered_records: 0,
            shed_records: 0,
            limits,
            logger_configurator,
            scope_config_cache: AHashMap::new(),
            last_cfg_scope_ref: u32::MAX,
            last_cfg_resolved: ResolvedLoggerConfig::default(),
            lane_policy,
            shedding_active: false,
            resource_merger,
            merged_resource_cache: AHashMap::new(),
        }
    }

    /// Updates collector-side queue-pressure shedding state based on the file's export queue fill.
    #[inline]
    pub fn set_queue_fill_pct(&mut self, fill_pct: u8) {
        self.shedding_active = self.lane_policy.backpressure == LaneBackpressureMode::Shed
            && fill_pct >= self.lane_policy.shed_watermark_pct;
    }

    /// Updates the logs lane backpressure/shedding policy (e.g., when a `service_name` policy rule matches).
    #[inline]
    pub fn set_lane_policy(&mut self, lane_policy: CompiledLanePolicy) {
        self.lane_policy = lane_policy;
    }

    #[inline]
    pub fn filtered_records(&self) -> u64 {
        self.filtered_records
    }

    #[inline]
    pub fn shed_records(&self) -> u64 {
        self.shed_records
    }

    /// Resolves and caches the `ResolvedLoggerConfig` for an immutable `scope_ref` (O(1), 0 allocs warm).
    #[inline]
    fn resolve_scope_config(
        &mut self,
        scope_ref: u32,
        dict: &DictionaryReader,
    ) -> ResolvedLoggerConfig {
        if self.logger_configurator.is_passthrough() {
            return ResolvedLoggerConfig::default();
        }
        if scope_ref == self.last_cfg_scope_ref {
            return self.last_cfg_resolved;
        }
        if let Some(&cfg) = self.scope_config_cache.get(&scope_ref) {
            self.last_cfg_scope_ref = scope_ref;
            self.last_cfg_resolved = cfg;
            return cfg;
        }
        self.resolve_scope_config_cold(scope_ref, dict)
    }

    #[cold]
    #[inline(never)]
    fn resolve_scope_config_cold(
        &mut self,
        scope_ref: u32,
        dict: &DictionaryReader,
    ) -> ResolvedLoggerConfig {
        let cfg = dict
            .get_scope(scope_ref)
            .ok()
            .and_then(|s| dict.get_string(s.name_ref).ok())
            .map(|name| self.logger_configurator.resolve_scope_name(name.as_str()))
            .unwrap_or(self.logger_configurator.default_config);
        if self.scope_config_cache.len() < MAX_SCOPE_CONFIG_CACHE {
            self.scope_config_cache.insert(scope_ref, cfg);
        }
        self.last_cfg_scope_ref = scope_ref;
        self.last_cfg_resolved = cfg;
        cfg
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
        // Zero-alloc pre-decode logger_configurator & queue-shedding gates!
        let scope_cfg = self.resolve_scope_config(view.scope_ref, dict);
        if !scope_cfg.should_keep(view.severity_number, view.span_context) {
            self.filtered_records = self.filtered_records.saturating_add(1);
            return;
        }
        if self.shedding_active
            && view.severity_number > 0
            && view.severity_number < self.lane_policy.min_severity
        {
            self.shed_records = self.shed_records.saturating_add(1);
            return;
        }
        if self.total_records >= self.max_batch_size {
            self.dropped_records = self.dropped_records.saturating_add(1);
            return;
        }
        let lim = self.limits;
        let event_name = view
            .event_name_ref
            .map(|r| CompactStr::from_dict_ref(dict, r))
            .unwrap_or(CompactStr::Empty);
        let body = view
            .body
            .as_ref()
            .map(|b| CompactAnyValue::from_tlv_view(b, dict));
        let val_limits = AttributeValueLimits {
            max_len: lim.attribute_value_length_limit,
            max_depth: lim.attribute_value_depth_limit,
            oversized_bytes_policy: lim.oversized_bytes_policy,
        };
        let (attributes, extra_dropped) = collect_compact_attrs_dedup_capped(
            view.attrs(),
            dict,
            lim.attribute_count_limit,
            val_limits,
        );
        let (flags, trace_id, span_id) = match view.span_context {
            // Per OTLP Logs proto spec, LogRecord.flags uses only bits 0..=7 (W3C trace flags).
            Some(ctx) => (ctx.flags & 0xFF, Some(ctx.trace_id), Some(ctx.span_id)),
            None => (0, None, None),
        };

        let observed_time_unix_nano = match view.observed_time_unix_nano {
            Some(ts) if ts != 0 => ts,
            _ => now_unix_nanos(),
        };

        let record = CompactLogRecord {
            time_unix_nano: view.time_unix_nano,
            observed_time_unix_nano,
            severity_number: view.severity_number as i32,
            severity_text: view
                .severity_text
                .map(CompactStr::from_severity_text)
                .unwrap_or(CompactStr::Empty),
            body,
            attributes,
            dropped_attributes_count: view.dropped_attributes_count.saturating_add(extra_dropped),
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
        let lim = self.limits;
        let mut batch_observed_ns: Option<u64> = None;

        for row in 0..batch.row_count() {
            let scope_ref = batch.scope_ref(row);
            let sev = batch.severity_number(row);
            let aux = if batch.row_flags(row) != 0 {
                aux_entries.iter().find(|a| a.row_idx as usize == row)
            } else {
                None
            };
            let span_ctx = aux.and_then(|a| a.span_context);
            let scope_cfg = self.resolve_scope_config(scope_ref, dict);
            if !scope_cfg.should_keep(sev, span_ctx) {
                self.filtered_records = self.filtered_records.saturating_add(1);
                continue;
            }
            if self.shedding_active && sev > 0 && sev < self.lane_policy.min_severity {
                self.shed_records = self.shed_records.saturating_add(1);
                continue;
            }
            if self.total_records >= self.max_batch_size {
                self.dropped_records = self
                    .dropped_records
                    .saturating_add((batch.row_count() - row) as u64);
                break;
            }
            let event_name = CompactStr::from_dict_ref(dict, batch.event_name_ref(row));
            let body = batch
                .body(row)
                .ok()
                .map(|b| CompactAnyValue::from_tlv_view(&b, dict));
            let val_limits = AttributeValueLimits {
                max_len: lim.attribute_value_length_limit,
                max_depth: lim.attribute_value_depth_limit,
                oversized_bytes_policy: lim.oversized_bytes_policy,
            };
            let (attributes, extra_dropped) = collect_compact_attrs_dedup_capped(
                batch.csr.row_attrs(row),
                dict,
                lim.attribute_count_limit,
                val_limits,
            );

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
                        // Per OTLP Logs proto spec, LogRecord.flags uses only bits 0..=7 (W3C trace flags).
                        Some(ctx) => (ctx.flags & 0xFF, Some(ctx.trace_id), Some(ctx.span_id)),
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

            let observed_time_unix_nano = if observed_time_unix_nano == 0 {
                *batch_observed_ns.get_or_insert_with(now_unix_nanos)
            } else {
                observed_time_unix_nano
            };

            let record = CompactLogRecord {
                time_unix_nano: batch.timestamp_ns(row),
                observed_time_unix_nano,
                severity_number: sev as i32,
                severity_text,
                body,
                attributes,
                dropped_attributes_count: dropped_attributes_count.saturating_add(extra_dropped),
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
            let (resource, schema_url) = self.resolve_merged_resource(res_ref, dict);
            resource_logs.push(CompactResourceLogs {
                resource,
                scope_logs,
                schema_url,
            });
        }

        Some(CompactLogsBatch { resource_logs })
    }

    fn resolve_merged_resource(
        &mut self,
        res_ref: u32,
        dict: &DictionaryReader,
    ) -> (Option<CompactResource>, CompactStr) {
        if self.resource_merger.is_noop() {
            return if res_ref != 0 {
                dict.get_resource(res_ref)
                    .map(|r| CompactResource::from_entry(&r, dict))
                    .map(|(r, u)| (Some(r), u))
                    .unwrap_or((None, CompactStr::Empty))
            } else {
                (None, CompactStr::Empty)
            };
        }
        if let Some(cached) = self.merged_resource_cache.get(&res_ref) {
            return cached.clone();
        }
        let sdk_res = if res_ref != 0 {
            dict.get_resource(res_ref).ok()
        } else {
            None
        };
        let merged = self.resource_merger.merge_compact(sdk_res.as_deref(), dict);
        if self.merged_resource_cache.len() < MAX_MERGED_RESOURCE_CACHE {
            self.merged_resource_cache.insert(res_ref, merged.clone());
        }
        merged
    }

    /// Drains all buffered log records into an OTLP `ExportLogsServiceRequest`.
    pub fn take_batch_otlp(&mut self, dict: &DictionaryReader) -> Option<ExportLogsServiceRequest> {
        self.take_batch_compact(dict)
            .map(CompactLogsBatch::into_proto)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use otlp_mmap_core::codec01::{LogEventWrite, decode_log_event, encode_log_event};
    use otlp_mmap_core::codec02::{LogsBatchBuilder, decode_logs_batch};
    use otlp_mmap_core::dict_codec::{ResourceEntry, ScopeEntry};
    use otlp_mmap_core::file::{MmapReader, MmapWriter};
    use otlp_mmap_core::layout::FileConfig;
    use otlp_mmap_core::tlv::{AnyValueRef, SpanContext};
    use tempfile::tempdir;

    #[test]
    fn log_record_flags_masked_to_8bit_w3c_trace_flags_codec01_and_codec02() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("log_flags.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        let d = writer.dict();
        let res_ref = d
            .write_resource(&ResourceEntry {
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
                entity_refs: vec![],
            })
            .unwrap();
        let sname = d.intern_string("test.logger").unwrap();
        let scope_ref = d
            .write_scope(&ScopeEntry {
                resource_ref: res_ref,
                name_ref: sname,
                version_ref: 0,
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
            })
            .unwrap();

        let reader = MmapReader::open(&path).unwrap();
        let dict = reader.dict();
        let mut collector = EventCollector::new(64);

        // Codec 0x01 with 32-bit SpanFlags (HAS_IS_REMOTE | IS_REMOTE | SAMPLED = 0x301)
        let mut buf = [0u8; 256];
        let n = encode_log_event(
            &mut buf,
            &LogEventWrite {
                scope_ref,
                time_unix_nano: 1_000,
                observed_time_unix_nano: Some(1_000),
                severity_number: 9,
                severity_text: Some("INFO"),
                event_name_ref: None,
                dropped_attributes_count: None,
                span_context: Some(SpanContext {
                    trace_id: [1u8; 16],
                    span_id: [2u8; 8],
                    flags: 0x301,
                }),
                body: Some(AnyValueRef::String("c01")),
                attrs: &[],
            },
        )
        .unwrap();
        collector.record_log_view(&decode_log_event(&buf[..n]).unwrap(), dict);

        // Codec 0x02 with HAS_IS_REMOTE only (0x100 -> must mask to 0x00)
        let mut lb = LogsBatchBuilder::new(4096);
        lb.push_row(
            2_000,
            scope_ref,
            0,
            9,
            AnyValueRef::String("c02"),
            Some(2_000),
            Some("INFO"),
            Some(SpanContext {
                trace_id: [3u8; 16],
                span_id: [4u8; 8],
                flags: 0x100,
            }),
            None,
            &[],
        )
        .unwrap();
        let mut soa_buf = [0u8; 4096];
        let soa_len = lb.finish(&mut soa_buf).unwrap();
        collector.record_logs_batch(&decode_logs_batch(&soa_buf[..soa_len]).unwrap(), dict);

        let batch = collector.take_batch_otlp(dict).unwrap();
        let recs = &batch.resource_logs[0].scope_logs[0].log_records;
        assert_eq!(recs.len(), 2);
        assert_eq!(
            recs[0].flags, 0x01,
            "Codec 0x01 LogRecord.flags must be masked to 8-bit W3C trace flags"
        );
        assert_eq!(
            recs[1].flags, 0x00,
            "Codec 0x02 LogRecord.flags must be masked to 8-bit W3C trace flags"
        );
    }

    #[test]
    fn defensive_guard_drops_empty_log_attr_keys_and_preserves_nested_kvlist_body() {
        use opentelemetry_proto::tonic::common::v1::any_value::Value as ProtoValue;
        use otlp_mmap_core::tlv::TlvAttrRef;

        let dir = tempdir().unwrap();
        let path = dir.path().join("log_empty_key.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        let d = writer.dict();
        let k_valid = d.intern_string("valid.key").unwrap();
        let res_ref = d
            .write_resource(&ResourceEntry {
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
                entity_refs: vec![],
            })
            .unwrap();
        let sname = d.intern_string("test.logger").unwrap();
        let scope_ref = d
            .write_scope(&ScopeEntry {
                resource_ref: res_ref,
                name_ref: sname,
                version_ref: 0,
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
            })
            .unwrap();
        let reader = MmapReader::open(&path).unwrap();
        let dict = reader.dict();
        let mut collector = EventCollector::new(64);

        let body_kvs = [TlvAttrRef::new(0, AnyValueRef::String("nested-empty-ok"))];
        let attrs = [
            TlvAttrRef::new(0, AnyValueRef::String("drop-top-level")),
            TlvAttrRef::new(k_valid as u64, AnyValueRef::String("")),
        ];

        let mut buf = [0u8; 512];
        let n = encode_log_event(
            &mut buf,
            &LogEventWrite {
                scope_ref,
                time_unix_nano: 1_000,
                observed_time_unix_nano: Some(1_000),
                severity_number: 9,
                severity_text: Some("INFO"),
                event_name_ref: None,
                dropped_attributes_count: None,
                span_context: None,
                body: Some(AnyValueRef::KvList(&body_kvs)),
                attrs: &attrs,
            },
        )
        .unwrap();
        collector.record_log_view(&decode_log_event(&buf[..n]).unwrap(), dict);

        let mut lb = LogsBatchBuilder::new(4096);
        lb.push_row(
            2_000,
            scope_ref,
            0,
            9,
            AnyValueRef::KvList(&body_kvs),
            Some(2_000),
            Some("INFO"),
            None,
            None,
            &attrs,
        )
        .unwrap();
        let mut soa_buf = [0u8; 4096];
        let soa_len = lb.finish(&mut soa_buf).unwrap();
        collector.record_logs_batch(&decode_logs_batch(&soa_buf[..soa_len]).unwrap(), dict);

        let batch = collector.take_batch_otlp(dict).unwrap();
        let recs = &batch.resource_logs[0].scope_logs[0].log_records;
        assert_eq!(recs.len(), 2);
        for rec in recs {
            assert_eq!(rec.dropped_attributes_count, 0);
            assert_eq!(rec.attributes.len(), 1);
            assert_eq!(rec.attributes[0].key, "valid.key");
            assert_eq!(
                rec.attributes[0]
                    .value
                    .as_ref()
                    .and_then(|v| v.value.as_ref()),
                Some(&ProtoValue::StringValue(String::new()))
            );
            let Some(ProtoValue::KvlistValue(kv)) =
                rec.body.as_ref().and_then(|b| b.value.as_ref())
            else {
                panic!("expected KvlistValue body");
            };
            assert_eq!(kv.values.len(), 1);
            assert_eq!(kv.values[0].key, "");
        }
    }

    #[test]
    fn duplicate_log_attribute_keys_dedup_last_write_wins_before_count_limit_codec01_and_codec02() {
        use opentelemetry_proto::tonic::common::v1::any_value::Value as ProtoVal;
        use otlp_mmap_core::tlv::TlvAttrRef;

        let dir = tempdir().unwrap();
        let path = dir.path().join("log_dedup.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        let d = writer.dict();
        let res_ref = d
            .write_resource(&ResourceEntry {
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
                entity_refs: vec![],
            })
            .unwrap();
        let sname = d.intern_string("dedup.logger").unwrap();
        let k1 = d.intern_string("dup.key").unwrap();
        let k2 = d.intern_string("second.key").unwrap();
        let k3 = d.intern_string("dropped.key").unwrap();
        let scope_ref = d
            .write_scope(&ScopeEntry {
                resource_ref: res_ref,
                name_ref: sname,
                version_ref: 0,
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
            })
            .unwrap();

        let reader = MmapReader::open(&path).unwrap();
        let dict = reader.dict();
        let limits = LogLimits {
            attribute_count_limit: 2,
            ..LogLimits::default()
        };
        let mut collector = EventCollector::with_policies(
            64,
            16,
            limits,
            Arc::new(CompiledLoggerConfigurator::default()),
            CompiledLanePolicy::default(),
            Arc::new(EntityResourceMerger::default()),
        );

        // 5 raw entries -> 3 unique keys (`dup.key` x2, `second.key` x1, `dropped.key` x2)
        // With count limit = 2: keep `dup.key="second"` and `second.key="ok"`, drop 1 unique key!
        let attrs = [
            TlvAttrRef::new(k1 as u64, AnyValueRef::String("first")),
            TlvAttrRef::new(k2 as u64, AnyValueRef::String("ok")),
            TlvAttrRef::new(k1 as u64, AnyValueRef::String("second")),
            TlvAttrRef::new(k3 as u64, AnyValueRef::String("drop-1")),
            TlvAttrRef::new(k3 as u64, AnyValueRef::String("drop-2")),
        ];

        // Codec 0x01
        let mut buf = [0u8; 512];
        let n = encode_log_event(
            &mut buf,
            &LogEventWrite {
                scope_ref,
                time_unix_nano: 1_000,
                observed_time_unix_nano: Some(1_000),
                severity_number: 9,
                severity_text: Some("INFO"),
                event_name_ref: None,
                dropped_attributes_count: None,
                span_context: None,
                body: Some(AnyValueRef::String("c01")),
                attrs: &attrs,
            },
        )
        .unwrap();
        collector.record_log_view(&decode_log_event(&buf[..n]).unwrap(), dict);

        // Codec 0x02
        let mut lb = LogsBatchBuilder::new(4096);
        lb.push_row(
            2_000,
            scope_ref,
            0,
            9,
            AnyValueRef::String("c02"),
            Some(2_000),
            Some("INFO"),
            None,
            None,
            &attrs,
        )
        .unwrap();
        let mut soa_buf = [0u8; 4096];
        let soa_len = lb.finish(&mut soa_buf).unwrap();
        collector.record_logs_batch(&decode_logs_batch(&soa_buf[..soa_len]).unwrap(), dict);

        let batch = collector.take_batch_otlp(dict).unwrap();
        let recs = &batch.resource_logs[0].scope_logs[0].log_records;
        assert_eq!(recs.len(), 2);
        for (idx, rec) in recs.iter().enumerate() {
            assert_eq!(
                rec.attributes.len(),
                2,
                "record {idx} should keep 2 unique attrs"
            );
            assert_eq!(
                rec.dropped_attributes_count, 1,
                "record {idx} should count 1 unique dropped key"
            );
            assert_eq!(rec.attributes[0].key, "dup.key");
            assert_eq!(
                rec.attributes[0].value.as_ref().unwrap().value,
                Some(ProtoVal::StringValue("second".into()))
            );
            assert_eq!(rec.attributes[1].key, "second.key");
            assert_eq!(
                rec.attributes[1].value.as_ref().unwrap().value,
                Some(ProtoVal::StringValue("ok".into()))
            );
        }
    }
}
