#![deny(unsafe_code)]

use crate::compact::{
    CompactAttr, CompactAttrVec, CompactEvent, CompactLink, CompactResource, CompactResourceSpans,
    CompactScope, CompactScopeSpans, CompactSpan, CompactStr, CompactTracesBatch,
};
use ahash::{AHashMap, RandomState};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use otlp_mmap_core::codec01::{LinkRecordView, SpanEventBodyView, SpanEventKind, SpanEventView};
use otlp_mmap_core::codec02::{TraceAuxView, TracesBatchView};
use otlp_mmap_core::dict::DictionaryReader;
use otlp_mmap_core::tlv::TlvAttrIter;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Hard per-span caps enforcing O(1) bounded memory per in-flight span (`R-07`).
pub const MAX_ATTRS_PER_SPAN: usize = 128;
pub const MAX_EVENTS_PER_SPAN: usize = 128;
pub const MAX_LINKS_PER_SPAN: usize = 128;
/// Default maximum completed spans buffered before triggering immediate export flush (`R-07`).
pub const DEFAULT_MAX_COMPLETED_SPANS: usize = 4096;

type SpanKey = ([u8; 16], [u8; 8]);

struct InFlightSpan {
    scope_ref: u32,
    trace_id: [u8; 16],
    span_id: [u8; 8],
    parent_span_id: Option<[u8; 8]>,
    trace_state: CompactStr,
    flags: u32,
    name: String,
    kind: i32,
    start_time_unix_nano: u64,
    end_time_unix_nano: u64,
    attributes: CompactAttrVec,
    /// Persistent seeded key->slot index activated once `attributes.len() > 16`
    /// so repeated `UpdateAttributes` merge in O(1) instead of O(N^2) (`R-07`).
    attr_index: Option<HashMap<Arc<String>, usize, RandomState>>,
    dropped_attributes_count: u32,
    events: Vec<CompactEvent>,
    dropped_events_count: u32,
    links: Vec<CompactLink>,
    dropped_links_count: u32,
    status_code: i32,
    status_message: CompactStr,
    has_status: bool,
    last_updated: Instant,
}

impl InFlightSpan {
    fn new(scope_ref: u32, trace_id: [u8; 16], span_id: [u8; 8], now: Instant) -> Self {
        Self {
            scope_ref,
            trace_id,
            span_id,
            parent_span_id: None,
            trace_state: CompactStr::Empty,
            flags: 0,
            name: String::new(),
            kind: 0,
            start_time_unix_nano: 0,
            end_time_unix_nano: 0,
            attributes: CompactAttrVec::new(),
            attr_index: None,
            dropped_attributes_count: 0,
            events: Vec::new(),
            dropped_events_count: 0,
            links: Vec::new(),
            dropped_links_count: 0,
            status_code: 0,
            status_message: CompactStr::Empty,
            has_status: false,
            last_updated: now,
        }
    }

    /// Merges attributes with last-write-wins semantics, capped at `MAX_ATTRS_PER_SPAN` (`128`),
    /// incrementing `dropped_attributes_count` for dropped keys (`R-07`).
    fn merge_attributes(&mut self, incoming: CompactAttrVec) {
        if incoming.is_empty() {
            return;
        }
        // Promote to persistent O(1) index once total attributes exceed 16.
        if self.attr_index.is_none() && self.attributes.len() + incoming.len() > 16 {
            let mut idx_map = HashMap::with_capacity_and_hasher(
                (self.attributes.len() + incoming.len()).min(MAX_ATTRS_PER_SPAN),
                RandomState::new(),
            );
            for (i, kv) in self.attributes.iter().enumerate() {
                idx_map.insert(Arc::clone(&kv.key), i);
            }
            self.attr_index = Some(idx_map);
        }

        if let Some(ref mut idx_map) = self.attr_index {
            for kv in incoming {
                if let Some(&idx) = idx_map.get(&kv.key) {
                    self.attributes[idx].value = kv.value;
                } else if self.attributes.len() < MAX_ATTRS_PER_SPAN {
                    let idx = self.attributes.len();
                    idx_map.insert(Arc::clone(&kv.key), idx);
                    self.attributes.push(kv);
                } else {
                    self.dropped_attributes_count = self.dropped_attributes_count.saturating_add(1);
                }
            }
        } else {
            for kv in incoming {
                if let Some(existing) = self
                    .attributes
                    .iter_mut()
                    .find(|a| Arc::ptr_eq(&a.key, &kv.key) || a.key.as_str() == kv.key.as_str())
                {
                    existing.value = kv.value;
                } else if self.attributes.len() < MAX_ATTRS_PER_SPAN {
                    self.attributes.push(kv);
                } else {
                    self.dropped_attributes_count = self.dropped_attributes_count.saturating_add(1);
                }
            }
        }
    }

    #[inline]
    fn push_event(&mut self, event: CompactEvent) {
        if self.events.len() < MAX_EVENTS_PER_SPAN {
            self.events.push(event);
        } else {
            self.dropped_events_count = self.dropped_events_count.saturating_add(1);
        }
    }

    #[inline]
    fn push_link(&mut self, link: CompactLink) {
        if self.links.len() < MAX_LINKS_PER_SPAN {
            self.links.push(link);
        } else {
            self.dropped_links_count = self.dropped_links_count.saturating_add(1);
        }
    }

    #[inline]
    fn into_compact(self) -> (u32, CompactSpan) {
        (
            self.scope_ref,
            CompactSpan {
                trace_id: self.trace_id,
                span_id: self.span_id,
                parent_span_id: self.parent_span_id,
                trace_state: self.trace_state,
                flags: self.flags,
                name: self.name,
                kind: self.kind,
                start_time_unix_nano: self.start_time_unix_nano,
                end_time_unix_nano: self.end_time_unix_nano,
                attributes: self.attributes,
                dropped_attributes_count: self.dropped_attributes_count,
                events: self.events,
                dropped_events_count: self.dropped_events_count,
                links: self.links,
                dropped_links_count: self.dropped_links_count,
                status_code: self.status_code,
                status_message: self.status_message,
                has_status: self.has_status,
            },
        )
    }
}

/// Active span assembler supporting all 7 OTLP SpanEvent lifecycle operations across
/// Codec `0x01` and Codec `0x02`, seeded `AHash`, strict per-span & table bounds (`R-07`),
/// and O(N) stale-span GC.
pub struct ActiveSpans {
    inflight: HashMap<SpanKey, InFlightSpan, RandomState>,
    completed_buckets: Vec<(u32, Vec<CompactSpan>)>,
    last_completed_scope_ref: u32,
    last_completed_bucket_idx: usize,
    completed_total: usize,
    max_inflight: usize,
    max_completed: usize,
    stale_timeout: Duration,
    last_full_gc: Option<Instant>,
    dropped_inflight_spans: u64,
    dropped_completed_spans: u64,
}

impl ActiveSpans {
    pub fn new(max_inflight: usize, stale_timeout: Duration) -> Self {
        Self::with_limits(max_inflight, DEFAULT_MAX_COMPLETED_SPANS, stale_timeout)
    }

    pub fn with_limits(max_inflight: usize, max_completed: usize, stale_timeout: Duration) -> Self {
        Self {
            inflight: HashMap::with_capacity_and_hasher(256, RandomState::new()),
            completed_buckets: Vec::with_capacity(4),
            last_completed_scope_ref: 0,
            last_completed_bucket_idx: usize::MAX,
            completed_total: 0,
            max_inflight: max_inflight.max(1),
            max_completed: max_completed.max(1),
            stale_timeout,
            last_full_gc: None,
            dropped_inflight_spans: 0,
            dropped_completed_spans: 0,
        }
    }

    #[inline]
    pub fn inflight_len(&self) -> usize {
        self.inflight.len()
    }

    #[inline]
    pub fn completed_len(&self) -> usize {
        self.completed_total
    }

    #[inline]
    pub fn is_completed_full(&self) -> bool {
        self.completed_total >= self.max_completed
    }

    #[inline]
    pub fn dropped_inflight_spans(&self) -> u64 {
        self.dropped_inflight_spans
    }

    #[inline]
    pub fn dropped_completed_spans(&self) -> u64 {
        self.dropped_completed_spans
    }

    /// Looks up or inserts an in-flight span while strictly enforcing `max_inflight` (`R-07`).
    /// When full, attempts bounded stale-span GC (throttled to avoid O(N^2) churn under flood);
    /// if still full, drops the new span and returns `None`.
    fn get_or_insert_inflight(
        &mut self,
        key: SpanKey,
        scope_ref: u32,
        now: Instant,
    ) -> Option<&mut InFlightSpan> {
        if self.inflight.contains_key(&key) {
            return self.inflight.get_mut(&key);
        }
        if self.inflight.len() >= self.max_inflight {
            let min_gc_gap = self.stale_timeout.min(Duration::from_millis(100));
            let should_gc = self
                .last_full_gc
                .is_none_or(|prev| now.duration_since(prev) >= min_gc_gap);
            if should_gc {
                self.last_full_gc = Some(now);
                self.gc_stale_spans(now);
            }
            if self.inflight.len() >= self.max_inflight {
                self.dropped_inflight_spans = self.dropped_inflight_spans.saturating_add(1);
                return None;
            }
        }
        let (trace_id, span_id) = key;
        Some(
            self.inflight
                .entry(key)
                .or_insert_with(|| InFlightSpan::new(scope_ref, trace_id, span_id, now)),
        )
    }

    #[inline]
    fn push_completed(&mut self, item: (u32, CompactSpan)) {
        if self.completed_total >= self.max_completed {
            self.dropped_completed_spans = self.dropped_completed_spans.saturating_add(1);
            return;
        }
        self.push_completed_unbounded(item);
    }

    #[inline]
    fn push_completed_unbounded(&mut self, (scope_ref, span): (u32, CompactSpan)) {
        if self.last_completed_bucket_idx < self.completed_buckets.len()
            && self.last_completed_scope_ref == scope_ref
        {
            self.completed_buckets[self.last_completed_bucket_idx]
                .1
                .push(span);
            self.completed_total += 1;
            return;
        }
        if let Some(idx) = self
            .completed_buckets
            .iter()
            .position(|(sr, _)| *sr == scope_ref)
        {
            self.completed_buckets[idx].1.push(span);
            self.last_completed_scope_ref = scope_ref;
            self.last_completed_bucket_idx = idx;
            self.completed_total += 1;
            return;
        }
        let idx = self.completed_buckets.len();
        let mut vec = Vec::with_capacity(64.min(self.max_completed));
        vec.push(span);
        self.completed_buckets.push((scope_ref, vec));
        self.last_completed_scope_ref = scope_ref;
        self.last_completed_bucket_idx = idx;
        self.completed_total += 1;
    }

    /// Processes a Codec `0x01` `SpanEventView`.
    pub fn apply_event(&mut self, ev: &SpanEventView<'_>, dict: &DictionaryReader, now: Instant) {
        let key = (ev.trace_id, ev.span_id);
        match ev.body {
            SpanEventBodyView::StartSpan {
                span_kind,
                flags,
                parent_span_id,
                dropped_attributes_count,
                name,
                trace_state,
                ..
            } => {
                let attrs = collect_tlv_attrs(ev.body.attrs(), dict);
                let Some(span) = self.get_or_insert_inflight(key, ev.scope_ref, now) else {
                    return;
                };
                span.scope_ref = ev.scope_ref;
                span.kind = span_kind as i32;
                span.flags = flags;
                span.parent_span_id = parent_span_id;
                span.start_time_unix_nano = ev.timestamp_ns;
                span.name = name.to_owned();
                if let Some(ts) = trace_state {
                    span.trace_state = CompactStr::from_str_opt(ts);
                }
                span.dropped_attributes_count = span
                    .dropped_attributes_count
                    .saturating_add(dropped_attributes_count);
                span.merge_attributes(attrs);
                span.last_updated = now;
            }
            SpanEventBodyView::EndSpan {
                status_code,
                dropped_attributes_count,
                dropped_events_count,
                dropped_links_count,
                status_message,
            } => {
                let mut span = self.inflight.remove(&key).unwrap_or_else(|| {
                    InFlightSpan::new(ev.scope_ref, ev.trace_id, ev.span_id, now)
                });
                if span.scope_ref == 0 {
                    span.scope_ref = ev.scope_ref;
                }
                span.end_time_unix_nano = ev.timestamp_ns;
                if status_code != 0 || status_message.is_some() {
                    span.status_code = status_code as i32;
                    if let Some(msg) = status_message {
                        span.status_message = CompactStr::from_str_opt(msg);
                    }
                    span.has_status = true;
                }
                span.dropped_attributes_count = span
                    .dropped_attributes_count
                    .saturating_add(dropped_attributes_count);
                span.dropped_events_count = span
                    .dropped_events_count
                    .saturating_add(dropped_events_count);
                span.dropped_links_count =
                    span.dropped_links_count.saturating_add(dropped_links_count);
                self.push_completed(span.into_compact());
            }
            SpanEventBodyView::ChangeSpanName { name } => {
                let Some(span) = self.get_or_insert_inflight(key, ev.scope_ref, now) else {
                    return;
                };
                span.name = name.to_owned();
                span.last_updated = now;
            }
            SpanEventBodyView::UpdateAttributes {
                dropped_attributes_count,
                ..
            } => {
                let attrs = collect_tlv_attrs(ev.body.attrs(), dict);
                let Some(span) = self.get_or_insert_inflight(key, ev.scope_ref, now) else {
                    return;
                };
                span.dropped_attributes_count = span
                    .dropped_attributes_count
                    .saturating_add(dropped_attributes_count);
                span.merge_attributes(attrs);
                span.last_updated = now;
            }
            SpanEventBodyView::AddLink { .. } => {
                let mut links = Vec::new();
                if let Some(iter) = ev.body.links() {
                    for link in iter.flatten() {
                        links.push(link_view_to_compact(&link, dict));
                    }
                }
                let Some(span) = self.get_or_insert_inflight(key, ev.scope_ref, now) else {
                    return;
                };
                for link in links {
                    span.push_link(link);
                }
                span.last_updated = now;
            }
            SpanEventBodyView::SetStatus {
                status_code,
                status_message,
            } => {
                let Some(span) = self.get_or_insert_inflight(key, ev.scope_ref, now) else {
                    return;
                };
                span.status_code = status_code as i32;
                span.status_message = status_message
                    .map(CompactStr::from_str_opt)
                    .unwrap_or(CompactStr::Empty);
                span.has_status = true;
                span.last_updated = now;
            }
            SpanEventBodyView::AddEvent {
                dropped_attributes_count,
                name,
                ..
            } => {
                let attrs = collect_tlv_attrs(ev.body.attrs(), dict);
                let Some(span) = self.get_or_insert_inflight(key, ev.scope_ref, now) else {
                    return;
                };
                span.push_event(CompactEvent {
                    time_unix_nano: ev.timestamp_ns,
                    name: name.to_owned(),
                    attributes: attrs,
                    dropped_attributes_count,
                });
                span.last_updated = now;
            }
        }
    }

    /// Processes a Codec `0x02` `TracesBatchView`.
    pub fn apply_batch(
        &mut self,
        batch: &TracesBatchView<'_>,
        dict: &DictionaryReader,
        now: Instant,
    ) {
        let mut aux_iter = batch.aux_iter().flatten().peekable();
        let aux_entries: Vec<TraceAuxView<'_>> = if aux_iter.peek().is_some() {
            aux_iter.collect()
        } else {
            Vec::new()
        };

        for row in 0..batch.row_count() {
            let Ok(kind) = batch.event_kind(row) else {
                continue;
            };
            let trace_id = batch.trace_id(row);
            let span_id = batch.span_id(row);
            let scope_ref = batch.scope_ref(row);
            let ts = batch.timestamp_ns(row);
            let name = batch.name(row);
            let meta = batch.row_meta_low4(row);
            let key = (trace_id, span_id);
            let attrs: CompactAttrVec = batch
                .csr
                .row_attrs(row)
                .flatten()
                .map(|a| CompactAttr::from_tlv_view(&a, dict))
                .collect();

            let aux_for_row = if batch.has_aux_row(row) {
                aux_entries.iter().find(|a| a.row_idx() as usize == row)
            } else {
                None
            };

            match kind {
                SpanEventKind::StartSpan => {
                    let Some(span) = self.get_or_insert_inflight(key, scope_ref, now) else {
                        continue;
                    };
                    span.scope_ref = scope_ref;
                    span.kind = meta as i32;
                    span.flags = batch.span_flags(row);
                    span.start_time_unix_nano = ts;
                    span.name = name.to_owned();
                    if let Some(TraceAuxView::StartAux {
                        parent_span_id,
                        trace_state,
                        dropped_attributes_count,
                        ..
                    }) = aux_for_row
                    {
                        if *parent_span_id != [0u8; 8] {
                            span.parent_span_id = Some(*parent_span_id);
                        }
                        if !trace_state.is_empty() {
                            span.trace_state = CompactStr::from_str_opt(trace_state);
                        }
                        span.dropped_attributes_count = span
                            .dropped_attributes_count
                            .saturating_add(*dropped_attributes_count);
                    }
                    span.merge_attributes(attrs);
                    span.last_updated = now;
                }
                SpanEventKind::EndSpan => {
                    let mut span = self
                        .inflight
                        .remove(&key)
                        .unwrap_or_else(|| InFlightSpan::new(scope_ref, trace_id, span_id, now));
                    if span.scope_ref == 0 {
                        span.scope_ref = scope_ref;
                    }
                    span.end_time_unix_nano = ts;
                    if meta != 0 || !name.is_empty() {
                        span.status_code = meta as i32;
                        if !name.is_empty() {
                            span.status_message = CompactStr::from_str_opt(name);
                        }
                        span.has_status = true;
                    }
                    if let Some(TraceAuxView::EndDroppedAux {
                        dropped_attributes_count,
                        dropped_events_count,
                        dropped_links_count,
                        ..
                    }) = aux_for_row
                    {
                        span.dropped_attributes_count = span
                            .dropped_attributes_count
                            .saturating_add(*dropped_attributes_count);
                        span.dropped_events_count = span
                            .dropped_events_count
                            .saturating_add(*dropped_events_count);
                        span.dropped_links_count = span
                            .dropped_links_count
                            .saturating_add(*dropped_links_count);
                    }
                    self.push_completed(span.into_compact());
                }
                SpanEventKind::ChangeSpanName => {
                    let Some(span) = self.get_or_insert_inflight(key, scope_ref, now) else {
                        continue;
                    };
                    span.name = name.to_owned();
                    span.last_updated = now;
                }
                SpanEventKind::UpdateAttributes => {
                    let Some(span) = self.get_or_insert_inflight(key, scope_ref, now) else {
                        continue;
                    };
                    if let Some(TraceAuxView::DroppedAttrsAux {
                        dropped_attributes_count,
                        ..
                    }) = aux_for_row
                    {
                        span.dropped_attributes_count = span
                            .dropped_attributes_count
                            .saturating_add(*dropped_attributes_count);
                    }
                    span.merge_attributes(attrs);
                    span.last_updated = now;
                }
                SpanEventKind::AddLink => {
                    if let Some(aux @ TraceAuxView::LinksAux { .. }) = aux_for_row {
                        let Some(span) = self.get_or_insert_inflight(key, scope_ref, now) else {
                            continue;
                        };
                        if let Some(iter) = aux.links() {
                            for link in iter.flatten() {
                                span.push_link(link_view_to_compact(&link, dict));
                            }
                        }
                        span.last_updated = now;
                    }
                }
                SpanEventKind::SetStatus => {
                    let Some(span) = self.get_or_insert_inflight(key, scope_ref, now) else {
                        continue;
                    };
                    span.status_code = meta as i32;
                    span.status_message = CompactStr::from_str_opt(name);
                    span.has_status = true;
                    span.last_updated = now;
                }
                SpanEventKind::AddEvent => {
                    let Some(span) = self.get_or_insert_inflight(key, scope_ref, now) else {
                        continue;
                    };
                    let dropped = match aux_for_row {
                        Some(TraceAuxView::DroppedAttrsAux {
                            dropped_attributes_count,
                            ..
                        }) => *dropped_attributes_count,
                        _ => 0,
                    };
                    span.push_event(CompactEvent {
                        time_unix_nano: ts,
                        name: name.to_owned(),
                        attributes: attrs,
                        dropped_attributes_count: dropped,
                    });
                    span.last_updated = now;
                }
            }
        }
    }

    /// O(N) garbage collection of expired or over-capacity in-flight spans (ADR-004).
    pub fn gc_stale_spans(&mut self, now: Instant) -> usize {
        let mut evicted = 0usize;
        let timeout = self.stale_timeout;
        self.inflight.retain(|_, span| {
            let keep = now.duration_since(span.last_updated) < timeout;
            if !keep {
                evicted += 1;
            }
            keep
        });

        if self.inflight.len() > self.max_inflight {
            let excess = self.inflight.len() - self.max_inflight;
            let mut entries: Vec<(SpanKey, Instant)> = self
                .inflight
                .iter()
                .map(|(&k, v)| (k, v.last_updated))
                .collect();
            if excess < entries.len() {
                entries.select_nth_unstable_by_key(excess, |&(_, ts)| ts);
            }
            for &(k, _) in &entries[..excess.min(entries.len())] {
                if self.inflight.remove(&k).is_some() {
                    evicted += 1;
                }
            }
        }
        evicted
    }

    /// Flushes any remaining in-flight spans as partial/salvaged spans (e.g., on producer crash/close).
    pub fn flush_inflight_on_shutdown(&mut self) {
        let remaining: Vec<_> = self.inflight.drain().collect();
        for (_, span) in remaining {
            self.push_completed_unbounded(span.into_compact());
        }
    }

    /// Drains completed spans into a zero-protobuf [`CompactTracesBatch`] suitable for direct
    /// OTAP Arrow encoding via `encode_spans_otap_batch`.
    pub fn take_completed_compact(
        &mut self,
        dict: &DictionaryReader,
    ) -> Option<CompactTracesBatch> {
        if self.completed_total == 0 {
            return None;
        }
        let buckets = std::mem::take(&mut self.completed_buckets);
        self.completed_total = 0;
        self.last_completed_scope_ref = 0;
        self.last_completed_bucket_idx = usize::MAX;

        let mut by_resource: AHashMap<u32, Vec<CompactScopeSpans>> = AHashMap::new();
        for (scope_ref, spans) in buckets {
            if spans.is_empty() {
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
                .push(CompactScopeSpans {
                    scope,
                    spans,
                    schema_url,
                });
        }

        let mut resource_spans = Vec::with_capacity(by_resource.len());
        for (res_ref, scope_spans) in by_resource {
            let (resource, schema_url) = if res_ref != 0 {
                dict.get_resource(res_ref)
                    .map(|r| CompactResource::from_entry(&r, dict))
                    .map(|(r, u)| (Some(r), u))
                    .unwrap_or((None, CompactStr::Empty))
            } else {
                (None, CompactStr::Empty)
            };
            resource_spans.push(CompactResourceSpans {
                resource,
                scope_spans,
                schema_url,
            });
        }

        Some(CompactTracesBatch { resource_spans })
    }

    /// Drains completed spans into an OTLP `ExportTraceServiceRequest`.
    pub fn take_completed_otlp(
        &mut self,
        dict: &DictionaryReader,
    ) -> Option<ExportTraceServiceRequest> {
        self.take_completed_compact(dict)
            .map(CompactTracesBatch::into_proto)
    }
}

fn collect_tlv_attrs(iter: Option<TlvAttrIter<'_>>, dict: &DictionaryReader) -> CompactAttrVec {
    match iter {
        Some(it) => it
            .flatten()
            .map(|a| CompactAttr::from_tlv_view(&a, dict))
            .collect(),
        None => CompactAttrVec::new(),
    }
}

fn link_view_to_compact(link: &LinkRecordView<'_>, dict: &DictionaryReader) -> CompactLink {
    let attributes: CompactAttrVec = link
        .attrs()
        .flatten()
        .map(|a| CompactAttr::from_tlv_view(&a, dict))
        .collect();
    CompactLink {
        trace_id: link.trace_id,
        span_id: link.span_id,
        trace_state: CompactStr::from_str_opt(link.trace_state),
        attributes,
        dropped_attributes_count: link.dropped_attributes_count,
        flags: link.flags,
    }
}
