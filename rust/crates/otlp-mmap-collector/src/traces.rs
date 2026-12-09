#![deny(unsafe_code)]

use crate::convert::{resource_entry_to_proto, scope_entry_to_proto, tlv_attr_view_to_proto};
use ahash::{AHashMap, RandomState};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::trace::v1::{
    ResourceSpans, ScopeSpans, Span, Status,
    span::{Event, Link},
};
use otlp_mmap_core::codec01::{LinkRecordView, SpanEventBodyView, SpanEventKind, SpanEventView};
use otlp_mmap_core::codec02::{TraceAuxView, TracesBatchView};
use otlp_mmap_core::dict::DictionaryReader;
use otlp_mmap_core::tlv::TlvAttrIter;
use std::collections::HashMap;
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
    trace_state: String,
    flags: u32,
    name: String,
    kind: i32,
    start_time_unix_nano: u64,
    end_time_unix_nano: u64,
    attributes: Vec<KeyValue>,
    /// Persistent seeded key->slot index activated once `attributes.len() > 16`
    /// so repeated `UpdateAttributes` merge in O(1) instead of O(N^2) (`R-07`).
    attr_index: Option<HashMap<String, usize, RandomState>>,
    dropped_attributes_count: u32,
    events: Vec<Event>,
    dropped_events_count: u32,
    links: Vec<Link>,
    dropped_links_count: u32,
    status_code: i32,
    status_message: String,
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
            trace_state: String::new(),
            flags: 0,
            name: String::new(),
            kind: 0,
            start_time_unix_nano: 0,
            end_time_unix_nano: 0,
            attributes: Vec::new(),
            attr_index: None,
            dropped_attributes_count: 0,
            events: Vec::new(),
            dropped_events_count: 0,
            links: Vec::new(),
            dropped_links_count: 0,
            status_code: 0,
            status_message: String::new(),
            has_status: false,
            last_updated: now,
        }
    }

    /// Merges attributes with last-write-wins semantics, capped at `MAX_ATTRS_PER_SPAN` (`128`),
    /// incrementing `dropped_attributes_count` for dropped keys (`R-07`).
    fn merge_attributes(&mut self, incoming: Vec<KeyValue>) {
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
                idx_map.insert(kv.key.clone(), i);
            }
            self.attr_index = Some(idx_map);
        }

        if let Some(ref mut idx_map) = self.attr_index {
            for kv in incoming {
                if let Some(&idx) = idx_map.get(&kv.key) {
                    self.attributes[idx].value = kv.value;
                } else if self.attributes.len() < MAX_ATTRS_PER_SPAN {
                    let idx = self.attributes.len();
                    idx_map.insert(kv.key.clone(), idx);
                    self.attributes.push(kv);
                } else {
                    self.dropped_attributes_count = self.dropped_attributes_count.saturating_add(1);
                }
            }
        } else {
            for kv in incoming {
                if let Some(existing) = self.attributes.iter_mut().find(|a| a.key == kv.key) {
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
    fn push_event(&mut self, event: Event) {
        if self.events.len() < MAX_EVENTS_PER_SPAN {
            self.events.push(event);
        } else {
            self.dropped_events_count = self.dropped_events_count.saturating_add(1);
        }
    }

    #[inline]
    fn push_link(&mut self, link: Link) {
        if self.links.len() < MAX_LINKS_PER_SPAN {
            self.links.push(link);
        } else {
            self.dropped_links_count = self.dropped_links_count.saturating_add(1);
        }
    }

    fn into_proto(self) -> (u32, Span) {
        let status = if self.has_status || self.status_code != 0 || !self.status_message.is_empty()
        {
            Some(Status {
                message: self.status_message,
                code: self.status_code,
            })
        } else {
            None
        };
        let span = Span {
            trace_id: self.trace_id.to_vec(),
            span_id: self.span_id.to_vec(),
            trace_state: self.trace_state,
            parent_span_id: self.parent_span_id.map(|p| p.to_vec()).unwrap_or_default(),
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
            status,
        };
        (self.scope_ref, span)
    }
}

/// Active span assembler supporting all 7 OTLP SpanEvent lifecycle operations across
/// Codec `0x01` and Codec `0x02`, seeded `AHash`, strict per-span & table bounds (`R-07`),
/// and O(N) stale-span GC.
pub struct ActiveSpans {
    inflight: HashMap<SpanKey, InFlightSpan, RandomState>,
    completed: Vec<(u32, Span)>,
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
            completed: Vec::with_capacity(256),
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
        self.completed.len()
    }

    #[inline]
    pub fn is_completed_full(&self) -> bool {
        self.completed.len() >= self.max_completed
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
    fn push_completed(&mut self, item: (u32, Span)) {
        if self.completed.len() < self.max_completed {
            self.completed.push(item);
        } else {
            self.dropped_completed_spans = self.dropped_completed_spans.saturating_add(1);
        }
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
                    span.trace_state = ts.to_owned();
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
                        span.status_message = msg.to_owned();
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
                self.push_completed(span.into_proto());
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
                        links.push(link_view_to_proto(&link, dict));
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
                span.status_message = status_message.unwrap_or("").to_owned();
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
                span.push_event(Event {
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
        // Index sparse aux entries by row_idx (small per-batch vec)
        let aux_entries: Vec<TraceAuxView<'_>> = batch.aux_iter().flatten().collect();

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
            let attrs: Vec<KeyValue> = batch
                .csr
                .row_attrs(row)
                .flatten()
                .map(|a| tlv_attr_view_to_proto(&a, dict))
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
                            span.trace_state = (*trace_state).to_owned();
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
                            span.status_message = name.to_owned();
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
                    self.push_completed(span.into_proto());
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
                                span.push_link(link_view_to_proto(&link, dict));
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
                    span.status_message = name.to_owned();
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
                    span.push_event(Event {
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
        for (_, span) in self.inflight.drain() {
            self.completed.push(span.into_proto());
        }
    }

    /// Drains completed spans into an OTLP `ExportTraceServiceRequest`.
    pub fn take_completed_otlp(
        &mut self,
        dict: &DictionaryReader,
    ) -> Option<ExportTraceServiceRequest> {
        if self.completed.is_empty() {
            return None;
        }
        let completed = std::mem::take(&mut self.completed);
        let mut by_resource_scope: AHashMap<(u32, u32), Vec<Span>> = AHashMap::new();
        for (scope_ref, span) in completed {
            let resource_ref = dict
                .get_scope(scope_ref)
                .map(|s| s.resource_ref)
                .unwrap_or(0);
            by_resource_scope
                .entry((resource_ref, scope_ref))
                .or_default()
                .push(span);
        }

        let mut by_resource: AHashMap<u32, Vec<ScopeSpans>> = AHashMap::new();
        for ((res_ref, scope_ref), spans) in by_resource_scope {
            let (scope, schema_url) = dict
                .get_scope(scope_ref)
                .map(|s| scope_entry_to_proto(&s, dict))
                .map(|(s, u)| (Some(s), u))
                .unwrap_or((None, String::new()));
            by_resource.entry(res_ref).or_default().push(ScopeSpans {
                scope,
                spans,
                schema_url,
            });
        }

        let mut resource_spans = Vec::with_capacity(by_resource.len());
        for (res_ref, scope_spans) in by_resource {
            let (resource, schema_url) = if res_ref != 0 {
                dict.get_resource(res_ref)
                    .map(|r| resource_entry_to_proto(&r, dict))
                    .map(|(r, u)| (Some(r), u))
                    .unwrap_or((None, String::new()))
            } else {
                (None, String::new())
            };
            resource_spans.push(ResourceSpans {
                resource,
                scope_spans,
                schema_url,
            });
        }

        Some(ExportTraceServiceRequest { resource_spans })
    }
}

fn collect_tlv_attrs(iter: Option<TlvAttrIter<'_>>, dict: &DictionaryReader) -> Vec<KeyValue> {
    match iter {
        Some(it) => it
            .flatten()
            .map(|a| tlv_attr_view_to_proto(&a, dict))
            .collect(),
        None => Vec::new(),
    }
}

fn link_view_to_proto(link: &LinkRecordView<'_>, dict: &DictionaryReader) -> Link {
    let attributes = link
        .attrs()
        .flatten()
        .map(|a| tlv_attr_view_to_proto(&a, dict))
        .collect();
    Link {
        trace_id: link.trace_id.to_vec(),
        span_id: link.span_id.to_vec(),
        trace_state: link.trace_state.to_owned(),
        attributes,
        dropped_attributes_count: link.dropped_attributes_count,
        flags: link.flags,
    }
}
