#![deny(unsafe_code)]

use crate::compact::{
    AttributeValueLimits, CompactAttrVec, CompactEvent, CompactLink, CompactResource,
    CompactResourceSpans, CompactScope, CompactScopeSpans, CompactSpan, CompactStr,
    CompactTracesBatch, collect_compact_attrs_dedup_capped,
};
use crate::config::{
    CompiledLanePolicy, EntityResourceMerger, LaneBackpressureMode, SpanLimits, TraceSamplerPolicy,
    deterministic_trace_keep,
};
use ahash::{AHashMap, AHashSet, RandomState};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use otlp_mmap_core::codec01::{LinkRecordView, SpanEventBodyView, SpanEventKind, SpanEventView};
use otlp_mmap_core::codec02::{TraceAuxView, TracesBatchView};
use otlp_mmap_core::dict::DictionaryReader;
use otlp_mmap_core::tlv::TlvAttrIter;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Default per-span caps enforcing O(1) bounded memory per in-flight span (`R-07`).
pub const MAX_ATTRS_PER_SPAN: usize = 128;
pub const MAX_EVENTS_PER_SPAN: usize = 128;
pub const MAX_LINKS_PER_SPAN: usize = 128;
/// Default maximum completed spans buffered before triggering immediate export flush (`R-07`).
pub const DEFAULT_MAX_COMPLETED_SPANS: usize = 4096;
/// Default maximum recently-ended span keys tracked for post-`EndSpan` immutability (`R-07`).
pub const MAX_RECENTLY_ENDED_SPANS: usize = 4096;
const MAX_MERGED_RESOURCE_CACHE: usize = 256;

type SpanKey = ([u8; 16], [u8; 8]);

/// Bounded O(1) FIFO-set of recently ended or evicted span keys.
/// Prevents post-`EndSpan` mutations or duplicate `EndSpan` events from resurrecting phantom spans
/// while strictly bounding memory (`R-07`).
struct RecentlyEndedSpans {
    order: VecDeque<SpanKey>,
    set: AHashSet<SpanKey>,
    cap: usize,
}

impl RecentlyEndedSpans {
    fn new(cap: usize) -> Self {
        let initial = cap.min(256);
        Self {
            order: VecDeque::with_capacity(initial),
            set: AHashSet::with_capacity(initial),
            cap,
        }
    }

    #[inline]
    fn contains(&self, key: &SpanKey) -> bool {
        !self.set.is_empty() && self.set.contains(key)
    }

    #[inline]
    fn len(&self) -> usize {
        self.set.len()
    }

    #[inline]
    fn record(&mut self, key: SpanKey) {
        if self.cap == 0 || !self.set.insert(key) {
            return;
        }
        if self.order.len() >= self.cap
            && let Some(oldest) = self.order.pop_front()
        {
            self.set.remove(&oldest);
        }
        self.order.push_back(key);
    }
}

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

    /// Merges attributes with last-write-wins semantics, capped at `max_attrs`,
    /// incrementing `dropped_attributes_count` for dropped keys (`R-07`).
    fn merge_attributes(&mut self, incoming: CompactAttrVec, max_attrs: usize) {
        if incoming.is_empty() {
            return;
        }
        // Promote to persistent O(1) index once total attributes exceed 16.
        if self.attr_index.is_none() && self.attributes.len() + incoming.len() > 16 {
            let mut idx_map = HashMap::with_capacity_and_hasher(
                (self.attributes.len() + incoming.len()).min(max_attrs),
                RandomState::new(),
            );
            for (i, kv) in self.attributes.iter().enumerate() {
                idx_map.insert(Arc::clone(&kv.key), i);
            }
            self.attr_index = Some(idx_map);
        }

        if let Some(ref mut idx_map) = self.attr_index {
            for kv in incoming {
                if kv.key.is_empty() {
                    continue;
                }
                if let Some(&idx) = idx_map.get(&kv.key) {
                    self.attributes[idx].value = kv.value;
                } else if self.attributes.len() < max_attrs {
                    let idx = self.attributes.len();
                    idx_map.insert(Arc::clone(&kv.key), idx);
                    self.attributes.push(kv);
                } else {
                    self.dropped_attributes_count = self.dropped_attributes_count.saturating_add(1);
                }
            }
        } else {
            for kv in incoming {
                if kv.key.is_empty() {
                    continue;
                }
                if let Some(existing) = self
                    .attributes
                    .iter_mut()
                    .find(|a| Arc::ptr_eq(&a.key, &kv.key) || a.key.as_str() == kv.key.as_str())
                {
                    existing.value = kv.value;
                } else if self.attributes.len() < max_attrs {
                    self.attributes.push(kv);
                } else {
                    self.dropped_attributes_count = self.dropped_attributes_count.saturating_add(1);
                }
            }
        }
    }

    #[inline]
    fn push_event(&mut self, event: CompactEvent, max_events: usize) {
        if self.events.len() < max_events {
            self.events.push(event);
        } else {
            self.dropped_events_count = self.dropped_events_count.saturating_add(1);
        }
    }

    #[inline]
    fn push_link(&mut self, link: CompactLink, max_links: usize) {
        if self.links.len() < max_links {
            self.links.push(link);
        } else {
            self.dropped_links_count = self.dropped_links_count.saturating_add(1);
        }
    }

    /// Applies a span status update enforcing the OpenTelemetry Traces SDK strict total order
    /// **`Ok` (1) > `Error` (2) > `Unset` (0)** and description rules:
    /// - `Unset` (0) (or any unknown status code) is ignored completely.
    /// - Once `Ok` (1) is set, it is terminal and cannot be overwritten.
    /// - Setting `Ok` (1) always clears `status_message` (description MUST NOT be stored for `Ok`).
    /// - Setting `Error` (2) updates `status_code` and replaces `status_message`.
    #[inline]
    fn apply_status(&mut self, code: u8, msg: Option<&str>) {
        if self.status_code == 1 {
            return;
        }
        match code {
            0 => {}
            1 => {
                self.status_code = 1;
                self.status_message = CompactStr::Empty;
                self.has_status = true;
            }
            2 => {
                self.status_code = 2;
                self.status_message = msg
                    .map(CompactStr::from_str_opt)
                    .unwrap_or(CompactStr::Empty);
                self.has_status = true;
            }
            _ => {}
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
    recently_ended: RecentlyEndedSpans,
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
    shed_spans: u64,
    limits: SpanLimits,
    sampler: TraceSamplerPolicy,
    lane_policy: CompiledLanePolicy,
    shedding_active: bool,
    resource_merger: Arc<EntityResourceMerger>,
    merged_resource_cache: AHashMap<u32, (Option<CompactResource>, CompactStr)>,
}

impl ActiveSpans {
    pub fn new(max_inflight: usize, stale_timeout: Duration) -> Self {
        Self::with_limits(max_inflight, DEFAULT_MAX_COMPLETED_SPANS, stale_timeout)
    }

    pub fn with_limits(max_inflight: usize, max_completed: usize, stale_timeout: Duration) -> Self {
        Self::with_policies(
            max_inflight,
            max_completed,
            stale_timeout,
            SpanLimits::default(),
            TraceSamplerPolicy::AlwaysOn,
            CompiledLanePolicy::default(),
            Arc::new(EntityResourceMerger::default()),
        )
    }

    pub fn with_policies(
        max_inflight: usize,
        max_completed: usize,
        stale_timeout: Duration,
        limits: SpanLimits,
        sampler: TraceSamplerPolicy,
        lane_policy: CompiledLanePolicy,
        resource_merger: Arc<EntityResourceMerger>,
    ) -> Self {
        Self {
            inflight: HashMap::with_capacity_and_hasher(256, RandomState::new()),
            recently_ended: RecentlyEndedSpans::new(MAX_RECENTLY_ENDED_SPANS),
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
            shed_spans: 0,
            limits,
            sampler,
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

    /// Updates the traces lane backpressure/shedding policy (e.g., when a `service_name` policy rule matches).
    #[inline]
    pub fn set_lane_policy(&mut self, lane_policy: CompiledLanePolicy) {
        self.lane_policy = lane_policy;
    }

    #[inline]
    pub fn shed_spans(&self) -> u64 {
        self.shed_spans
    }

    #[inline]
    pub fn inflight_len(&self) -> usize {
        self.inflight.len()
    }

    #[inline]
    pub fn recently_ended_len(&self) -> usize {
        self.recently_ended.len()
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
    #[inline]
    fn get_or_insert_inflight(
        &mut self,
        key: SpanKey,
        scope_ref: u32,
        now: Instant,
    ) -> Option<&mut InFlightSpan> {
        if self.inflight.len() < self.max_inflight {
            let (trace_id, span_id) = key;
            return Some(
                self.inflight
                    .entry(key)
                    .or_insert_with(|| InFlightSpan::new(scope_ref, trace_id, span_id, now)),
            );
        }
        self.get_or_insert_inflight_full(key, scope_ref, now)
    }

    #[cold]
    #[inline(never)]
    fn get_or_insert_inflight_full(
        &mut self,
        key: SpanKey,
        scope_ref: u32,
        now: Instant,
    ) -> Option<&mut InFlightSpan> {
        if self.inflight.contains_key(&key) {
            return self.inflight.get_mut(&key);
        }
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
        if !self.sampler.should_keep(&ev.trace_id) {
            return;
        }
        let key = (ev.trace_id, ev.span_id);
        if self.recently_ended.contains(&key) {
            return;
        }
        let lim = self.limits;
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
                let attrs = collect_tlv_attrs(ev.body.attrs(), dict, span_value_limits(lim));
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
                span.merge_attributes(attrs, lim.attribute_count_limit);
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
                span.apply_status(status_code, status_message);
                if self.shedding_active
                    && span.status_code != 2
                    && !deterministic_trace_keep(&ev.trace_id, self.lane_policy.trace_sample_rate)
                {
                    self.recently_ended.record(key);
                    self.shed_spans = self.shed_spans.saturating_add(1);
                    return;
                }
                span.dropped_attributes_count = span
                    .dropped_attributes_count
                    .saturating_add(dropped_attributes_count);
                span.dropped_events_count = span
                    .dropped_events_count
                    .saturating_add(dropped_events_count);
                span.dropped_links_count =
                    span.dropped_links_count.saturating_add(dropped_links_count);
                self.recently_ended.record(key);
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
                let attrs = collect_tlv_attrs(ev.body.attrs(), dict, span_value_limits(lim));
                let Some(span) = self.get_or_insert_inflight(key, ev.scope_ref, now) else {
                    return;
                };
                span.dropped_attributes_count = span
                    .dropped_attributes_count
                    .saturating_add(dropped_attributes_count);
                span.merge_attributes(attrs, lim.attribute_count_limit);
                span.last_updated = now;
            }
            SpanEventBodyView::AddLink { .. } => {
                let mut links = Vec::new();
                if let Some(iter) = ev.body.links() {
                    for link in iter.flatten() {
                        links.push(link_view_to_compact(&link, dict, lim));
                    }
                }
                let Some(span) = self.get_or_insert_inflight(key, ev.scope_ref, now) else {
                    return;
                };
                for link in links {
                    span.push_link(link, lim.link_count_limit);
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
                span.apply_status(status_code, status_message);
                span.last_updated = now;
            }
            SpanEventBodyView::AddEvent {
                dropped_attributes_count,
                name,
                ..
            } => {
                let (attrs, extra_dropped) = collect_tlv_attrs_capped(
                    ev.body.attrs(),
                    dict,
                    lim.event_attribute_count_limit,
                    span_value_limits(lim),
                );
                let Some(span) = self.get_or_insert_inflight(key, ev.scope_ref, now) else {
                    return;
                };
                span.push_event(
                    CompactEvent {
                        time_unix_nano: ev.timestamp_ns,
                        name: name.to_owned(),
                        attributes: attrs,
                        dropped_attributes_count: dropped_attributes_count
                            .saturating_add(extra_dropped),
                    },
                    lim.event_count_limit,
                );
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
        let lim = self.limits;

        for row in 0..batch.row_count() {
            let Ok(kind) = batch.event_kind(row) else {
                continue;
            };
            let trace_id = batch.trace_id(row);
            if !self.sampler.should_keep(&trace_id) {
                continue;
            }
            let span_id = batch.span_id(row);
            let key = (trace_id, span_id);
            if self.recently_ended.contains(&key) {
                continue;
            }
            let scope_ref = batch.scope_ref(row);
            let ts = batch.timestamp_ns(row);
            let name = batch.name(row);
            let meta = batch.row_meta_low4(row);
            let val_limits = span_value_limits(lim);

            let aux_for_row = if batch.has_aux_row(row) {
                aux_entries.iter().find(|a| a.row_idx() as usize == row)
            } else {
                None
            };

            match kind {
                SpanEventKind::StartSpan => {
                    let (attrs, _) = collect_compact_attrs_dedup_capped(
                        batch.csr.row_attrs(row),
                        dict,
                        usize::MAX,
                        val_limits,
                    );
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
                    span.merge_attributes(attrs, lim.attribute_count_limit);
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
                    span.apply_status(meta, (!name.is_empty()).then_some(name));
                    if self.shedding_active
                        && span.status_code != 2
                        && !deterministic_trace_keep(&trace_id, self.lane_policy.trace_sample_rate)
                    {
                        self.recently_ended.record(key);
                        self.shed_spans = self.shed_spans.saturating_add(1);
                        continue;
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
                    self.recently_ended.record(key);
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
                    let (attrs, _) = collect_compact_attrs_dedup_capped(
                        batch.csr.row_attrs(row),
                        dict,
                        usize::MAX,
                        val_limits,
                    );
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
                    span.merge_attributes(attrs, lim.attribute_count_limit);
                    span.last_updated = now;
                }
                SpanEventKind::AddLink => {
                    if let Some(aux @ TraceAuxView::LinksAux { .. }) = aux_for_row {
                        let Some(span) = self.get_or_insert_inflight(key, scope_ref, now) else {
                            continue;
                        };
                        if let Some(iter) = aux.links() {
                            for link in iter.flatten() {
                                span.push_link(
                                    link_view_to_compact(&link, dict, lim),
                                    lim.link_count_limit,
                                );
                            }
                        }
                        span.last_updated = now;
                    }
                }
                SpanEventKind::SetStatus => {
                    let Some(span) = self.get_or_insert_inflight(key, scope_ref, now) else {
                        continue;
                    };
                    span.apply_status(meta, (!name.is_empty()).then_some(name));
                    span.last_updated = now;
                }
                SpanEventKind::AddEvent => {
                    let (event_attrs, extra_dropped) = collect_compact_attrs_dedup_capped(
                        batch.csr.row_attrs(row),
                        dict,
                        lim.event_attribute_count_limit,
                        val_limits,
                    );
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
                    span.push_event(
                        CompactEvent {
                            time_unix_nano: ts,
                            name: name.to_owned(),
                            attributes: event_attrs,
                            dropped_attributes_count: dropped.saturating_add(extra_dropped),
                        },
                        lim.event_count_limit,
                    );
                    span.last_updated = now;
                }
            }
        }
    }

    /// O(N) garbage collection of expired or over-capacity in-flight spans (ADR-004).
    pub fn gc_stale_spans(&mut self, now: Instant) -> usize {
        let mut evicted = 0usize;
        let timeout = self.stale_timeout;
        let recently_ended = &mut self.recently_ended;
        self.inflight.retain(|&key, span| {
            let keep = now.duration_since(span.last_updated) < timeout;
            if !keep {
                recently_ended.record(key);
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
                    self.recently_ended.record(k);
                    evicted += 1;
                }
            }
        }
        evicted
    }

    /// Flushes any remaining in-flight spans as partial/salvaged spans (e.g., on producer crash/close).
    pub fn flush_inflight_on_shutdown(&mut self) {
        let remaining: Vec<_> = self.inflight.drain().collect();
        for (key, span) in remaining {
            self.recently_ended.record(key);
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
            let (resource, schema_url) = self.resolve_merged_resource(res_ref, dict);
            resource_spans.push(CompactResourceSpans {
                resource,
                scope_spans,
                schema_url,
            });
        }

        Some(CompactTracesBatch { resource_spans })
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

    /// Drains completed spans into an OTLP `ExportTraceServiceRequest`.
    pub fn take_completed_otlp(
        &mut self,
        dict: &DictionaryReader,
    ) -> Option<ExportTraceServiceRequest> {
        self.take_completed_compact(dict)
            .map(CompactTracesBatch::into_proto)
    }
}

#[inline]
fn span_value_limits(lim: SpanLimits) -> AttributeValueLimits {
    AttributeValueLimits {
        max_len: lim.attribute_value_length_limit,
        max_depth: lim.attribute_value_depth_limit,
        oversized_bytes_policy: lim.oversized_bytes_policy,
    }
}

fn collect_tlv_attrs(
    iter: Option<TlvAttrIter<'_>>,
    dict: &DictionaryReader,
    val_limits: AttributeValueLimits,
) -> CompactAttrVec {
    match iter {
        Some(it) => collect_compact_attrs_dedup_capped(it, dict, usize::MAX, val_limits).0,
        None => CompactAttrVec::new(),
    }
}

fn collect_tlv_attrs_capped(
    iter: Option<TlvAttrIter<'_>>,
    dict: &DictionaryReader,
    max_count: usize,
    val_limits: AttributeValueLimits,
) -> (CompactAttrVec, u32) {
    match iter {
        Some(it) => collect_compact_attrs_dedup_capped(it, dict, max_count, val_limits),
        None => (CompactAttrVec::new(), 0),
    }
}

fn link_view_to_compact(
    link: &LinkRecordView<'_>,
    dict: &DictionaryReader,
    lim: SpanLimits,
) -> CompactLink {
    let (attributes, extra_dropped) = collect_compact_attrs_dedup_capped(
        link.attrs(),
        dict,
        lim.link_attribute_count_limit,
        span_value_limits(lim),
    );
    CompactLink {
        trace_id: link.trace_id,
        span_id: link.span_id,
        trace_state: CompactStr::from_str_opt(link.trace_state),
        attributes,
        dropped_attributes_count: link.dropped_attributes_count.saturating_add(extra_dropped),
        flags: link.flags,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use otlp_mmap_core::codec01::{
        LinkRecordWrite, SpanEventBodyWrite, SpanEventWrite, decode_span_event, encode_span_event,
    };
    use otlp_mmap_core::codec02::{TraceAuxWrite, TracesBatchBuilder, decode_traces_batch};
    use otlp_mmap_core::dict_codec::{ResourceEntry, ScopeEntry};
    use otlp_mmap_core::file::{MmapReader, MmapWriter};
    use otlp_mmap_core::layout::FileConfig;
    use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};
    use tempfile::tempdir;

    fn test_dict() -> (tempfile::TempDir, MmapWriter, MmapReader, u32, u32) {
        let dir = tempdir().unwrap();
        let path = dir.path().join("traces_test.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        let d = writer.dict();
        let k_ref = d.intern_string("test.key").unwrap();
        let scope_name = d.intern_string("test.scope").unwrap();
        let res_ref = d
            .write_resource(&ResourceEntry {
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
                entity_refs: vec![],
            })
            .unwrap();
        let scope_ref = d
            .write_scope(&ScopeEntry {
                resource_ref: res_ref,
                name_ref: scope_name,
                version_ref: 0,
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
            })
            .unwrap();
        let reader = MmapReader::open(&path).unwrap();
        (dir, writer, reader, scope_ref, k_ref)
    }

    fn apply_c01(
        spans: &mut ActiveSpans,
        dict: &DictionaryReader,
        now: Instant,
        ev: &SpanEventWrite<'_>,
    ) {
        let mut buf = [0u8; 4096];
        let len = encode_span_event(&mut buf, ev).unwrap();
        spans.apply_event(&decode_span_event(&buf[..len]).unwrap(), dict, now);
    }

    fn apply_c02(
        spans: &mut ActiveSpans,
        dict: &DictionaryReader,
        now: Instant,
        builder: &TracesBatchBuilder,
    ) {
        let mut buf = [0u8; 8192];
        let len = builder.finish(&mut buf).unwrap();
        let batch = decode_traces_batch(&buf[..len]).unwrap();
        spans.apply_batch(&batch, dict, now);
    }

    fn take_single_span(
        spans: &mut ActiveSpans,
        dict: &DictionaryReader,
    ) -> opentelemetry_proto::tonic::trace::v1::Span {
        let req = spans
            .take_completed_otlp(dict)
            .expect("expected completed batch");
        assert_eq!(req.resource_spans.len(), 1);
        assert_eq!(req.resource_spans[0].scope_spans.len(), 1);
        assert_eq!(req.resource_spans[0].scope_spans[0].spans.len(), 1);
        req.resource_spans[0].scope_spans[0].spans[0].clone()
    }

    fn make_key(id: u64) -> ([u8; 16], [u8; 8]) {
        let mut trace_id = [0u8; 16];
        trace_id[8..16].copy_from_slice(&(id + 1).to_be_bytes());
        let span_id = (id + 1).to_be_bytes();
        (trace_id, span_id)
    }

    #[test]
    fn codec01_status_precedence_and_description_rules() {
        let (_dir, _writer, reader, scope_ref, _) = test_dict();
        let dict = reader.dict();
        let now = Instant::now();
        let mut spans = ActiveSpans::new(64, Duration::from_secs(60));

        // 1. Unset -> Error("boom") -> Ok (clears msg) -> Error("ignored") -> Unset => Ok with empty msg
        let (tid1, sid1) = make_key(1);
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid1,
                span_id: sid1,
                timestamp_ns: 100,
                body: SpanEventBodyWrite::StartSpan {
                    span_kind: 1,
                    flags: 1,
                    parent_span_id: None,
                    dropped_attributes_count: None,
                    name: "s1",
                    trace_state: None,
                    attrs: &[],
                },
            },
        );
        for (code, msg) in [
            (0, Some("unset-msg-ignored")),
            (2, Some("boom")),
            (1, Some("ok-msg-must-clear")),
            (2, Some("ignored-after-ok")),
            (0, Some("unset-after-ok")),
            (9, Some("unknown-code")),
        ] {
            apply_c01(
                &mut spans,
                dict,
                now,
                &SpanEventWrite {
                    scope_ref,
                    trace_id: tid1,
                    span_id: sid1,
                    timestamp_ns: 110,
                    body: SpanEventBodyWrite::SetStatus {
                        status_code: code,
                        status_message: msg,
                    },
                },
            );
        }
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid1,
                span_id: sid1,
                timestamp_ns: 200,
                body: SpanEventBodyWrite::EndSpan {
                    status_code: 0,
                    dropped_counts: None,
                    status_message: None,
                },
            },
        );
        let s1 = take_single_span(&mut spans, dict);
        let st1 = s1.status.expect("status present");
        assert_eq!(st1.code, 1);
        assert_eq!(st1.message, "");

        // 2. Error("first") -> Error("second") -> Unset => Error("second")
        let (tid2, sid2) = make_key(2);
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid2,
                span_id: sid2,
                timestamp_ns: 100,
                body: SpanEventBodyWrite::StartSpan {
                    span_kind: 1,
                    flags: 1,
                    parent_span_id: None,
                    dropped_attributes_count: None,
                    name: "s2",
                    trace_state: None,
                    attrs: &[],
                },
            },
        );
        for (code, msg) in [
            (2, Some("first")),
            (2, Some("second")),
            (0, Some("unset-ignored")),
        ] {
            apply_c01(
                &mut spans,
                dict,
                now,
                &SpanEventWrite {
                    scope_ref,
                    trace_id: tid2,
                    span_id: sid2,
                    timestamp_ns: 120,
                    body: SpanEventBodyWrite::SetStatus {
                        status_code: code,
                        status_message: msg,
                    },
                },
            );
        }
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid2,
                span_id: sid2,
                timestamp_ns: 200,
                body: SpanEventBodyWrite::EndSpan {
                    status_code: 0,
                    dropped_counts: None,
                    status_message: Some("end-unset-ignored"),
                },
            },
        );
        let s2 = take_single_span(&mut spans, dict);
        let st2 = s2.status.expect("status present");
        assert_eq!(st2.code, 2);
        assert_eq!(st2.message, "second");

        // 3. SetStatus(Ok) followed by EndSpan(Error("late")) stays Ok with empty message
        let (tid3, sid3) = make_key(3);
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid3,
                span_id: sid3,
                timestamp_ns: 100,
                body: SpanEventBodyWrite::StartSpan {
                    span_kind: 1,
                    flags: 1,
                    parent_span_id: None,
                    dropped_attributes_count: None,
                    name: "s3",
                    trace_state: None,
                    attrs: &[],
                },
            },
        );
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid3,
                span_id: sid3,
                timestamp_ns: 110,
                body: SpanEventBodyWrite::SetStatus {
                    status_code: 1,
                    status_message: Some("should be ignored"),
                },
            },
        );
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid3,
                span_id: sid3,
                timestamp_ns: 200,
                body: SpanEventBodyWrite::EndSpan {
                    status_code: 2,
                    dropped_counts: None,
                    status_message: Some("late"),
                },
            },
        );
        let s3 = take_single_span(&mut spans, dict);
        let st3 = s3.status.expect("status present");
        assert_eq!(st3.code, 1);
        assert_eq!(st3.message, "");

        // 4. Unset only (with message) leaves status omitted/Unset with no description
        let (tid4, sid4) = make_key(4);
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid4,
                span_id: sid4,
                timestamp_ns: 100,
                body: SpanEventBodyWrite::StartSpan {
                    span_kind: 1,
                    flags: 1,
                    parent_span_id: None,
                    dropped_attributes_count: None,
                    name: "s4",
                    trace_state: None,
                    attrs: &[],
                },
            },
        );
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid4,
                span_id: sid4,
                timestamp_ns: 110,
                body: SpanEventBodyWrite::SetStatus {
                    status_code: 0,
                    status_message: Some("must be ignored"),
                },
            },
        );
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid4,
                span_id: sid4,
                timestamp_ns: 200,
                body: SpanEventBodyWrite::EndSpan {
                    status_code: 0,
                    dropped_counts: None,
                    status_message: Some("must also be ignored"),
                },
            },
        );
        let s4 = take_single_span(&mut spans, dict);
        assert!(s4.status.is_none());
    }

    #[test]
    fn codec02_status_precedence_and_description_rules() {
        let (_dir, _writer, reader, scope_ref, _) = test_dict();
        let dict = reader.dict();
        let now = Instant::now();
        let mut spans = ActiveSpans::new(64, Duration::from_secs(60));

        // 1. Unset -> Error("boom") -> Ok("should be ignored") -> Error("ignored") -> Unset => Ok("")
        let (tid1, sid1) = make_key(10);
        let mut b = TracesBatchBuilder::new(8192);
        b.push_row(
            100,
            scope_ref,
            1,
            "c02-s1",
            tid1,
            sid1,
            SpanEventKind::StartSpan,
            1,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            105,
            scope_ref,
            0,
            "unset-ignored",
            tid1,
            sid1,
            SpanEventKind::SetStatus,
            0,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            110,
            scope_ref,
            0,
            "boom",
            tid1,
            sid1,
            SpanEventKind::SetStatus,
            2,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            120,
            scope_ref,
            0,
            "should be ignored",
            tid1,
            sid1,
            SpanEventKind::SetStatus,
            1,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            130,
            scope_ref,
            0,
            "ignored",
            tid1,
            sid1,
            SpanEventKind::SetStatus,
            2,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            140,
            scope_ref,
            0,
            "still-ignored",
            tid1,
            sid1,
            SpanEventKind::SetStatus,
            0,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            200,
            scope_ref,
            0,
            "",
            tid1,
            sid1,
            SpanEventKind::EndSpan,
            0,
            &[],
            None,
        )
        .unwrap();
        apply_c02(&mut spans, dict, now, &b);

        let s1 = take_single_span(&mut spans, dict);
        let st1 = s1.status.expect("status present");
        assert_eq!(st1.code, 1);
        assert_eq!(st1.message, "");

        // 2. Error("first") -> Error("second") -> Unset => Error("second")
        let (tid2, sid2) = make_key(11);
        b.clear();
        b.push_row(
            100,
            scope_ref,
            1,
            "c02-s2",
            tid2,
            sid2,
            SpanEventKind::StartSpan,
            1,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            110,
            scope_ref,
            0,
            "first",
            tid2,
            sid2,
            SpanEventKind::SetStatus,
            2,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            120,
            scope_ref,
            0,
            "second",
            tid2,
            sid2,
            SpanEventKind::SetStatus,
            2,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            130,
            scope_ref,
            0,
            "unset",
            tid2,
            sid2,
            SpanEventKind::SetStatus,
            0,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            200,
            scope_ref,
            0,
            "end-unset",
            tid2,
            sid2,
            SpanEventKind::EndSpan,
            0,
            &[],
            None,
        )
        .unwrap();
        apply_c02(&mut spans, dict, now, &b);

        let s2 = take_single_span(&mut spans, dict);
        let st2 = s2.status.expect("status present");
        assert_eq!(st2.code, 2);
        assert_eq!(st2.message, "second");

        // 3. SetStatus(Ok, "should be ignored") followed by EndSpan(Error("late")) => Ok("")
        let (tid3, sid3) = make_key(12);
        b.clear();
        b.push_row(
            100,
            scope_ref,
            1,
            "c02-s3",
            tid3,
            sid3,
            SpanEventKind::StartSpan,
            1,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            110,
            scope_ref,
            0,
            "should be ignored",
            tid3,
            sid3,
            SpanEventKind::SetStatus,
            1,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            200,
            scope_ref,
            0,
            "late",
            tid3,
            sid3,
            SpanEventKind::EndSpan,
            2,
            &[],
            None,
        )
        .unwrap();
        apply_c02(&mut spans, dict, now, &b);

        let s3 = take_single_span(&mut spans, dict);
        let st3 = s3.status.expect("status present");
        assert_eq!(st3.code, 1);
        assert_eq!(st3.message, "");

        // 4. Error("boom") followed by EndSpan(Ok, "ignored") => Ok("")
        let (tid4, sid4) = make_key(13);
        b.clear();
        b.push_row(
            100,
            scope_ref,
            1,
            "c02-s4",
            tid4,
            sid4,
            SpanEventKind::StartSpan,
            1,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            110,
            scope_ref,
            0,
            "boom",
            tid4,
            sid4,
            SpanEventKind::SetStatus,
            2,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            200,
            scope_ref,
            0,
            "ok-desc-ignored",
            tid4,
            sid4,
            SpanEventKind::EndSpan,
            1,
            &[],
            None,
        )
        .unwrap();
        apply_c02(&mut spans, dict, now, &b);

        let s4 = take_single_span(&mut spans, dict);
        let st4 = s4.status.expect("status present");
        assert_eq!(st4.code, 1);
        assert_eq!(st4.message, "");
    }

    #[test]
    fn codec01_post_end_immutability_prevents_phantom_resurrection() {
        let (_dir, _writer, reader, scope_ref, k_ref) = test_dict();
        let dict = reader.dict();
        let now = Instant::now();
        let mut spans = ActiveSpans::new(64, Duration::from_secs(60));
        let (tid, sid) = make_key(100);

        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 1000,
                body: SpanEventBodyWrite::StartSpan {
                    span_kind: 1,
                    flags: 1,
                    parent_span_id: None,
                    dropped_attributes_count: None,
                    name: "original",
                    trace_state: None,
                    attrs: &[],
                },
            },
        );
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 2000,
                body: SpanEventBodyWrite::EndSpan {
                    status_code: 1,
                    dropped_counts: None,
                    status_message: None,
                },
            },
        );
        assert_eq!(spans.inflight_len(), 0);
        assert_eq!(spans.completed_len(), 1);
        assert_eq!(spans.recently_ended_len(), 1);

        // Attempt every mutation + duplicate EndSpan + late StartSpan after EndSpan.
        let attrs = [TlvAttrRef::new(k_ref as u64, AnyValueRef::String("late"))];
        let links = [LinkRecordWrite {
            trace_id: [0xAB; 16],
            span_id: [0xCD; 8],
            flags: 1,
            dropped_attributes_count: 0,
            trace_state: "",
            attrs: &[],
        }];
        let late_events = [
            SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 2001,
                body: SpanEventBodyWrite::ChangeSpanName { name: "mutated" },
            },
            SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 2002,
                body: SpanEventBodyWrite::UpdateAttributes {
                    dropped_attributes_count: Some(1),
                    attrs: &attrs,
                },
            },
            SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 2003,
                body: SpanEventBodyWrite::AddEvent {
                    dropped_attributes_count: None,
                    name: "late-event",
                    attrs: &attrs,
                },
            },
            SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 2004,
                body: SpanEventBodyWrite::AddLink { links: &links },
            },
            SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 2005,
                body: SpanEventBodyWrite::SetStatus {
                    status_code: 2,
                    status_message: Some("late-error"),
                },
            },
            SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 2006,
                body: SpanEventBodyWrite::StartSpan {
                    span_kind: 2,
                    flags: 1,
                    parent_span_id: None,
                    dropped_attributes_count: None,
                    name: "resurrected",
                    trace_state: None,
                    attrs: &[],
                },
            },
            SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 2007,
                body: SpanEventBodyWrite::EndSpan {
                    status_code: 2,
                    dropped_counts: None,
                    status_message: Some("dup-end"),
                },
            },
        ];
        for ev in &late_events {
            apply_c01(&mut spans, dict, now, ev);
        }

        // No phantom span resurrected, and no duplicate completed span emitted!
        assert_eq!(spans.inflight_len(), 0);
        assert_eq!(spans.completed_len(), 1);
        spans.flush_inflight_on_shutdown();
        assert_eq!(spans.completed_len(), 1);

        let span = take_single_span(&mut spans, dict);
        assert_eq!(span.name, "original");
        assert!(span.attributes.is_empty());
        assert!(span.events.is_empty());
        assert!(span.links.is_empty());
        assert_eq!(span.status.as_ref().unwrap().code, 1);
        assert_eq!(span.status.as_ref().unwrap().message, "");
    }

    #[test]
    fn codec02_post_end_immutability_prevents_phantom_resurrection() {
        let (_dir, _writer, reader, scope_ref, k_ref) = test_dict();
        let dict = reader.dict();
        let now = Instant::now();
        let mut spans = ActiveSpans::new(64, Duration::from_secs(60));
        let (tid, sid) = make_key(200);
        let attrs = [TlvAttrRef::new(k_ref as u64, AnyValueRef::String("late"))];
        let links = [LinkRecordWrite {
            trace_id: [0xAB; 16],
            span_id: [0xCD; 8],
            flags: 1,
            dropped_attributes_count: 0,
            trace_state: "",
            attrs: &[],
        }];

        // Put StartSpan, EndSpan, and immediate post-EndSpan mutations in the same batch!
        let mut b = TracesBatchBuilder::new(8192);
        b.push_row(
            1000,
            scope_ref,
            1,
            "original-c02",
            tid,
            sid,
            SpanEventKind::StartSpan,
            1,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            2000,
            scope_ref,
            0,
            "",
            tid,
            sid,
            SpanEventKind::EndSpan,
            1,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            2001,
            scope_ref,
            0,
            "mutated",
            tid,
            sid,
            SpanEventKind::ChangeSpanName,
            0,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            2002,
            scope_ref,
            0,
            "",
            tid,
            sid,
            SpanEventKind::UpdateAttributes,
            0,
            &attrs,
            None,
        )
        .unwrap();
        b.push_row(
            2003,
            scope_ref,
            0,
            "late-ev",
            tid,
            sid,
            SpanEventKind::AddEvent,
            0,
            &attrs,
            None,
        )
        .unwrap();
        b.push_row(
            2004,
            scope_ref,
            0,
            "",
            tid,
            sid,
            SpanEventKind::AddLink,
            0,
            &[],
            Some(TraceAuxWrite::LinksAux {
                row_idx: 5,
                links: &links,
            }),
        )
        .unwrap();
        b.push_row(
            2005,
            scope_ref,
            0,
            "late-err",
            tid,
            sid,
            SpanEventKind::SetStatus,
            2,
            &[],
            None,
        )
        .unwrap();
        b.push_row(
            2006,
            scope_ref,
            0,
            "dup-end",
            tid,
            sid,
            SpanEventKind::EndSpan,
            2,
            &[],
            None,
        )
        .unwrap();
        apply_c02(&mut spans, dict, now, &b);

        // Also send a subsequent batch with late mutations and duplicate EndSpan.
        b.clear();
        b.push_row(
            3000,
            scope_ref,
            0,
            "",
            tid,
            sid,
            SpanEventKind::UpdateAttributes,
            0,
            &attrs,
            None,
        )
        .unwrap();
        b.push_row(
            3001,
            scope_ref,
            0,
            "dup-end-2",
            tid,
            sid,
            SpanEventKind::EndSpan,
            2,
            &[],
            None,
        )
        .unwrap();
        apply_c02(&mut spans, dict, now, &b);

        assert_eq!(spans.inflight_len(), 0);
        assert_eq!(spans.completed_len(), 1);
        spans.flush_inflight_on_shutdown();
        assert_eq!(spans.completed_len(), 1);

        let span = take_single_span(&mut spans, dict);
        assert_eq!(span.name, "original-c02");
        assert!(span.attributes.is_empty());
        assert!(span.events.is_empty());
        assert!(span.links.is_empty());
        assert_eq!(span.status.as_ref().unwrap().code, 1);
        assert_eq!(span.status.as_ref().unwrap().message, "");
    }

    #[test]
    fn stale_evicted_span_is_recorded_in_recently_ended() {
        let (_dir, _writer, reader, scope_ref, k_ref) = test_dict();
        let dict = reader.dict();
        let t0 = Instant::now();
        let mut spans = ActiveSpans::new(16, Duration::from_secs(5));
        let (tid, sid) = make_key(300);

        apply_c01(
            &mut spans,
            dict,
            t0,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 1000,
                body: SpanEventBodyWrite::StartSpan {
                    span_kind: 1,
                    flags: 1,
                    parent_span_id: None,
                    dropped_attributes_count: None,
                    name: "stale-op",
                    trace_state: None,
                    attrs: &[],
                },
            },
        );
        assert_eq!(spans.inflight_len(), 1);

        let t1 = t0 + Duration::from_secs(10);
        assert_eq!(spans.gc_stale_spans(t1), 1);
        assert_eq!(spans.inflight_len(), 0);
        assert_eq!(spans.recently_ended_len(), 1);

        // Stray update after stale eviction must NOT resurrect a phantom span.
        let attrs = [TlvAttrRef::new(k_ref as u64, AnyValueRef::Int(1))];
        apply_c01(
            &mut spans,
            dict,
            t1,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 2000,
                body: SpanEventBodyWrite::UpdateAttributes {
                    dropped_attributes_count: None,
                    attrs: &attrs,
                },
            },
        );
        assert_eq!(spans.inflight_len(), 0);
        assert_eq!(spans.completed_len(), 0);
    }

    #[test]
    fn recently_ended_fifo_ring_enforces_capacity_cap() {
        // 1. Direct FIFO ring invariant check with tiny cap.
        let mut ring = RecentlyEndedSpans::new(3);
        let k1 = make_key(1);
        let k2 = make_key(2);
        let k3 = make_key(3);
        let k4 = make_key(4);

        ring.record(k1);
        ring.record(k2);
        ring.record(k3);
        // Duplicate insert must be a no-op and must not desync order vs set.
        ring.record(k2);
        assert_eq!(ring.len(), 3);
        assert_eq!(ring.order.len(), 3);
        assert!(ring.contains(&k1));
        assert!(ring.contains(&k2));
        assert!(ring.contains(&k3));

        // 4th distinct key evicts oldest (k1).
        ring.record(k4);
        assert_eq!(ring.len(), 3);
        assert_eq!(ring.order.len(), 3);
        assert!(!ring.contains(&k1));
        assert!(ring.contains(&k2));
        assert!(ring.contains(&k3));
        assert!(ring.contains(&k4));

        // 2. ActiveSpans bounded cap verification at MAX_RECENTLY_ENDED_SPANS (4096).
        let (_dir, _writer, reader, scope_ref, _) = test_dict();
        let dict = reader.dict();
        let now = Instant::now();
        let mut spans = ActiveSpans::with_limits(64, 64, Duration::from_secs(60));
        let overflow = 64u64;
        let total = (MAX_RECENTLY_ENDED_SPANS as u64) + overflow;

        for i in 0..total {
            let (tid, sid) = make_key(10_000 + i);
            apply_c01(
                &mut spans,
                dict,
                now,
                &SpanEventWrite {
                    scope_ref,
                    trace_id: tid,
                    span_id: sid,
                    timestamp_ns: 1000 + i,
                    body: SpanEventBodyWrite::EndSpan {
                        status_code: 1,
                        dropped_counts: None,
                        status_message: None,
                    },
                },
            );
            if spans.is_completed_full() {
                let _ = spans.take_completed_compact(dict);
            }
        }
        let _ = spans.take_completed_compact(dict);

        assert_eq!(spans.recently_ended_len(), MAX_RECENTLY_ENDED_SPANS);
        assert_eq!(spans.recently_ended.order.len(), MAX_RECENTLY_ENDED_SPANS);

        // Oldest keys (0..overflow) were evicted; newest keys (overflow..total) remain protected.
        assert!(!spans.recently_ended.contains(&make_key(10_000)));
        assert!(
            !spans
                .recently_ended
                .contains(&make_key(10_000 + overflow - 1))
        );
        assert!(spans.recently_ended.contains(&make_key(10_000 + overflow)));
        assert!(spans.recently_ended.contains(&make_key(10_000 + total - 1)));
    }

    #[test]
    fn defensive_guard_drops_empty_attribute_keys_without_incrementing_dropped_count() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("traces_empty_key.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        let d = writer.dict();
        let k_valid = d.intern_string("valid.key").unwrap();
        let scope_name = d.intern_string("test.scope").unwrap();
        let res_ref = d
            .write_resource(&ResourceEntry {
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![
                    otlp_mmap_core::tlv::OwnedTlvAttr {
                        key_ref: 0,
                        value: otlp_mmap_core::tlv::OwnedAnyValue::String("drop-res".into()),
                    },
                    otlp_mmap_core::tlv::OwnedTlvAttr {
                        key_ref: k_valid as u64,
                        value: otlp_mmap_core::tlv::OwnedAnyValue::String(String::new()),
                    },
                ],
                entity_refs: vec![],
            })
            .unwrap();
        let scope_ref = d
            .write_scope(&ScopeEntry {
                resource_ref: res_ref,
                name_ref: scope_name,
                version_ref: 0,
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![
                    otlp_mmap_core::tlv::OwnedTlvAttr {
                        key_ref: 0,
                        value: otlp_mmap_core::tlv::OwnedAnyValue::String("drop-scope".into()),
                    },
                    otlp_mmap_core::tlv::OwnedTlvAttr {
                        key_ref: k_valid as u64,
                        value: otlp_mmap_core::tlv::OwnedAnyValue::String(String::new()),
                    },
                ],
            })
            .unwrap();
        let reader = MmapReader::open(&path).unwrap();
        let dict = reader.dict();
        let now = Instant::now();
        let mut spans = ActiveSpans::new(64, Duration::from_secs(60));
        let (tid, sid) = make_key(777);

        let mixed = [
            TlvAttrRef::new(0, AnyValueRef::String("drop")),
            TlvAttrRef::new(k_valid as u64, AnyValueRef::String("")),
        ];
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 100,
                body: SpanEventBodyWrite::StartSpan {
                    span_kind: 1,
                    flags: 1,
                    parent_span_id: None,
                    dropped_attributes_count: None,
                    name: "guarded",
                    trace_state: None,
                    attrs: &mixed,
                },
            },
        );
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 110,
                body: SpanEventBodyWrite::AddEvent {
                    dropped_attributes_count: None,
                    name: "ev",
                    attrs: &mixed,
                },
            },
        );
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 0,
                body: SpanEventBodyWrite::AddLink {
                    links: &[LinkRecordWrite {
                        trace_id: [9u8; 16],
                        span_id: [8u8; 8],
                        flags: 1,
                        dropped_attributes_count: 0,
                        trace_state: "",
                        attrs: &mixed,
                    }],
                },
            },
        );
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid,
                span_id: sid,
                timestamp_ns: 200,
                body: SpanEventBodyWrite::EndSpan {
                    status_code: 1,
                    dropped_counts: None,
                    status_message: None,
                },
            },
        );

        let req = spans.take_completed_otlp(dict).unwrap();
        let res = req.resource_spans[0].resource.as_ref().unwrap();
        assert_eq!(res.dropped_attributes_count, 0);
        assert_eq!(res.attributes.len(), 1);
        assert_eq!(res.attributes[0].key, "valid.key");

        let scope = req.resource_spans[0].scope_spans[0].scope.as_ref().unwrap();
        assert_eq!(scope.dropped_attributes_count, 0);
        assert_eq!(scope.attributes.len(), 1);
        assert_eq!(scope.attributes[0].key, "valid.key");

        let sp = &req.resource_spans[0].scope_spans[0].spans[0];
        assert_eq!(sp.dropped_attributes_count, 0);
        assert_eq!(sp.attributes.len(), 1);
        assert_eq!(sp.attributes[0].key, "valid.key");
        assert_eq!(sp.events[0].dropped_attributes_count, 0);
        assert_eq!(sp.events[0].attributes.len(), 1);
        assert_eq!(sp.events[0].attributes[0].key, "valid.key");
        assert_eq!(sp.links[0].dropped_attributes_count, 0);
        assert_eq!(sp.links[0].attributes.len(), 1);
        assert_eq!(sp.links[0].attributes[0].key, "valid.key");
    }

    #[test]
    fn duplicate_event_and_link_attributes_dedup_last_write_wins_before_count_limit_codec01_and_codec02()
     {
        use opentelemetry_proto::tonic::common::v1::any_value::Value as ProtoVal;

        let (_dir, writer, reader, scope_ref, _) = test_dict();
        let d = writer.dict();
        let k1 = d.intern_string("dup.key").unwrap();
        let k2 = d.intern_string("keep.key").unwrap();
        let k3 = d.intern_string("drop.key").unwrap();
        let dict = reader.dict();
        let now = Instant::now();

        let limits = SpanLimits {
            event_attribute_count_limit: 2,
            link_attribute_count_limit: 2,
            attribute_count_limit: 2,
            ..SpanLimits::default()
        };
        let mut spans = ActiveSpans::with_policies(
            64,
            64,
            Duration::from_secs(60),
            limits,
            TraceSamplerPolicy::AlwaysOn,
            CompiledLanePolicy::default(),
            Arc::new(EntityResourceMerger::default()),
        );

        let attrs = [
            TlvAttrRef::new(k1 as u64, AnyValueRef::String("v1")),
            TlvAttrRef::new(k2 as u64, AnyValueRef::String("ok")),
            TlvAttrRef::new(k1 as u64, AnyValueRef::String("v2")),
            TlvAttrRef::new(k3 as u64, AnyValueRef::String("drop-a")),
            TlvAttrRef::new(k3 as u64, AnyValueRef::String("drop-b")),
        ];

        // 1. Codec 0x01: StartSpan + AddEvent + AddLink + EndSpan
        let (tid1, sid1) = make_key(701);
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid1,
                span_id: sid1,
                timestamp_ns: 100,
                body: SpanEventBodyWrite::StartSpan {
                    span_kind: 1,
                    flags: 1,
                    parent_span_id: None,
                    dropped_attributes_count: None,
                    name: "c01-dedup",
                    trace_state: None,
                    attrs: &attrs,
                },
            },
        );
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid1,
                span_id: sid1,
                timestamp_ns: 110,
                body: SpanEventBodyWrite::AddEvent {
                    dropped_attributes_count: None,
                    name: "ev1",
                    attrs: &attrs,
                },
            },
        );
        let link_rec = LinkRecordWrite {
            trace_id: [0xAB; 16],
            span_id: [0xCD; 8],
            flags: 1,
            dropped_attributes_count: 0,
            trace_state: "",
            attrs: &attrs,
        };
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid1,
                span_id: sid1,
                timestamp_ns: 120,
                body: SpanEventBodyWrite::AddLink {
                    links: std::slice::from_ref(&link_rec),
                },
            },
        );
        apply_c01(
            &mut spans,
            dict,
            now,
            &SpanEventWrite {
                scope_ref,
                trace_id: tid1,
                span_id: sid1,
                timestamp_ns: 200,
                body: SpanEventBodyWrite::EndSpan {
                    status_code: 1,
                    dropped_counts: None,
                    status_message: None,
                },
            },
        );
        let s1 = take_single_span(&mut spans, dict);

        // 2. Codec 0x02: StartSpan + AddEvent + AddLink + EndSpan
        let (tid2, sid2) = make_key(702);
        let mut tb = TracesBatchBuilder::new(8192);
        tb.push_row(
            100,
            scope_ref,
            1,
            "c02-dedup",
            tid2,
            sid2,
            SpanEventKind::StartSpan,
            1,
            &attrs,
            None,
        )
        .unwrap();
        tb.push_row(
            110,
            scope_ref,
            0,
            "ev2",
            tid2,
            sid2,
            SpanEventKind::AddEvent,
            0,
            &attrs,
            None,
        )
        .unwrap();
        tb.push_row(
            120,
            scope_ref,
            0,
            "",
            tid2,
            sid2,
            SpanEventKind::AddLink,
            0,
            &[],
            Some(TraceAuxWrite::LinksAux {
                row_idx: 2,
                links: std::slice::from_ref(&link_rec),
            }),
        )
        .unwrap();
        tb.push_row(
            200,
            scope_ref,
            0,
            "",
            tid2,
            sid2,
            SpanEventKind::EndSpan,
            1,
            &[],
            None,
        )
        .unwrap();
        apply_c02(&mut spans, dict, now, &tb);
        let s2 = take_single_span(&mut spans, dict);

        for (label, sp) in [("c01", &s1), ("c02", &s2)] {
            // Span attrs
            assert_eq!(sp.attributes.len(), 2, "{label} span attrs");
            assert_eq!(sp.dropped_attributes_count, 1, "{label} span dropped");
            assert_eq!(
                sp.attributes[0].value.as_ref().unwrap().value,
                Some(ProtoVal::StringValue("v2".into()))
            );
            // Event attrs
            assert_eq!(sp.events.len(), 1);
            assert_eq!(sp.events[0].attributes.len(), 2, "{label} event attrs");
            assert_eq!(
                sp.events[0].dropped_attributes_count, 1,
                "{label} event dropped"
            );
            assert_eq!(sp.events[0].attributes[0].key, "dup.key");
            assert_eq!(
                sp.events[0].attributes[0].value.as_ref().unwrap().value,
                Some(ProtoVal::StringValue("v2".into()))
            );
            // Link attrs
            assert_eq!(sp.links.len(), 1);
            assert_eq!(sp.links[0].attributes.len(), 2, "{label} link attrs");
            assert_eq!(
                sp.links[0].dropped_attributes_count, 1,
                "{label} link dropped"
            );
            assert_eq!(sp.links[0].attributes[0].key, "dup.key");
            assert_eq!(
                sp.links[0].attributes[0].value.as_ref().unwrap().value,
                Some(ProtoVal::StringValue("v2".into()))
            );
        }
    }
}
