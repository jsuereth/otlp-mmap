use super::convert::{
    convert_kvs_with_drops, span_flags_32bit, system_time_to_nanos, with_tlv_refs,
};
use super::{ProviderInner, log_ring_write_error};
use crate::with_tl_leases;
use opentelemetry::trace::{
    Link as OtelLink, Span as OtelSpan, SpanBuilder, SpanContext as OtelSpanContext, SpanId,
    SpanKind as OtelSpanKind, Status as OtelStatus, TraceContextExt, TraceFlags, TraceId,
    TraceState, Tracer as OtelTracer, TracerProvider as OtelTracerProvider,
};
use opentelemetry::{Context, InstrumentationScope, KeyValue, otel_warn};
use otlp_mmap_core::codec01::{
    LinkRecordWrite, SpanEventBodyWrite, SpanEventWrite, encode_span_event,
};
use otlp_mmap_core::layout::SignalKind;
use otlp_mmap_core::shm::now_unix_nanos;
use parking_lot::Mutex;
use std::borrow::Cow;
use std::error::Error;
use std::sync::Arc;
use std::time::SystemTime;

/// OpenTelemetry [`TracerProvider`](OtelTracerProvider) backed by OTLP-MMAP v2.
#[derive(Clone)]
pub struct OtlpMmapTracerProvider {
    inner: Arc<ProviderInner>,
}

impl OtlpMmapTracerProvider {
    pub(crate) fn new(inner: Arc<ProviderInner>) -> Self {
        Self { inner }
    }
}

impl OtelTracerProvider for OtlpMmapTracerProvider {
    type Tracer = OtlpMmapTracer;

    fn tracer_with_scope(&self, scope: InstrumentationScope) -> Self::Tracer {
        let scope_ref = self.inner.intern_scope(&scope);
        OtlpMmapTracer {
            inner: Arc::clone(&self.inner),
            scope_ref,
        }
    }
}

/// OpenTelemetry [`Tracer`](OtelTracer) backed by OTLP-MMAP v2.
#[derive(Clone)]
pub struct OtlpMmapTracer {
    inner: Arc<ProviderInner>,
    scope_ref: u32,
}

/// W3C Trace Context Level 2 `SAMPLED` trace flag bit (`0x01`).
const TRACE_FLAG_SAMPLED: u8 = 0x01;
/// W3C Trace Context Level 2 `RANDOM` trace flag bit (`0x02`).
const TRACE_FLAG_RANDOM: u8 = 0x02;
/// Mask of recognized W3C Trace Context Level 2 trace flags (`SAMPLED | RANDOM`).
const TRACE_FLAGS_W3C_MASK: u8 = TRACE_FLAG_SAMPLED | TRACE_FLAG_RANDOM;

fn map_span_kind(kind: Option<OtelSpanKind>) -> u8 {
    match kind.unwrap_or(OtelSpanKind::Internal) {
        OtelSpanKind::Internal => 1,
        OtelSpanKind::Server => 2,
        OtelSpanKind::Client => 3,
        OtelSpanKind::Producer => 4,
        OtelSpanKind::Consumer => 5,
    }
}

impl OtelTracer for OtlpMmapTracer {
    type Span = OtlpMmapSpan;

    fn build_with_context(&self, mut builder: SpanBuilder, parent_cx: &Context) -> Self::Span {
        let (parent_sc, has_parent) = if parent_cx.has_active_span() {
            let span = parent_cx.span();
            let sc = span.span_context();
            if sc.is_valid() {
                (Some(sc.clone()), true)
            } else {
                (None, false)
            }
        } else {
            (None, false)
        };

        let (trace_id_bytes, span_id_bytes, parent_span_id) =
            with_tl_leases(&self.inner.writer, |tl| {
                let sid = tl.next_span_id();
                let (tid, psid) = match &parent_sc {
                    Some(p) => (p.trace_id().to_bytes(), Some(p.span_id().to_bytes())),
                    None => (tl.next_trace_id(), None),
                };
                (tid, sid, psid)
            });

        let parent_is_remote = parent_sc.as_ref().is_some_and(OtelSpanContext::is_remote);
        let trace_state = parent_sc
            .as_ref()
            .map(|p| p.trace_state().clone())
            .unwrap_or(TraceState::NONE);

        let closed = self.inner.is_closed() || Context::is_current_telemetry_suppressed();
        let recording = !closed;
        let raw_trace_flags = match &parent_sc {
            Some(p) => p.trace_flags().to_u8() & TRACE_FLAGS_W3C_MASK,
            None => TRACE_FLAGS_W3C_MASK,
        };
        // OTel Trace SDK spec forbids Sampled=true with IsRecording=false.
        let effective_trace_flags = if recording {
            raw_trace_flags
        } else {
            raw_trace_flags & !TRACE_FLAG_SAMPLED
        };

        let sc = OtelSpanContext::new(
            TraceId::from_bytes(trace_id_bytes),
            SpanId::from_bytes(span_id_bytes),
            TraceFlags::new(effective_trace_flags),
            false,
            trace_state,
        );

        let span = OtlpMmapSpan {
            inner: Arc::clone(&self.inner),
            scope_ref: self.scope_ref,
            span_context: sc,
            state: Mutex::new(SpanState {
                recording,
                status_code: 0,
                status_desc: String::new(),
            }),
        };

        if !recording {
            return span;
        }

        let start_ns = builder
            .start_time
            .map(system_time_to_nanos)
            .unwrap_or_else(now_unix_nanos);

        let d = self.inner.writer.dict();
        let raw_attrs = builder.attributes.take().unwrap_or_default();
        let (owned_attrs, dropped) = convert_kvs_with_drops(d, raw_attrs.iter());

        let ts_str = span.span_context.trace_state().header();
        let trace_state_opt = if ts_str.is_empty() {
            None
        } else {
            Some(ts_str.as_str())
        };
        let flags = span_flags_32bit(
            span.span_context.trace_flags().to_u8(),
            has_parent && parent_is_remote,
        );

        let max_len = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let mut buf = vec![0u8; max_len];
        with_tlv_refs(&owned_attrs, None, |tlv_refs, _| {
            match encode_span_event(
                &mut buf,
                &SpanEventWrite {
                    scope_ref: self.scope_ref,
                    trace_id: trace_id_bytes,
                    span_id: span_id_bytes,
                    timestamp_ns: start_ns,
                    body: SpanEventBodyWrite::StartSpan {
                        span_kind: map_span_kind(builder.span_kind),
                        flags,
                        parent_span_id,
                        dropped_attributes_count: (dropped > 0).then_some(dropped),
                        name: builder.name.as_ref(),
                        trace_state: trace_state_opt,
                        attrs: tlv_refs,
                    },
                },
            ) {
                Ok(len) => {
                    if let Err(err) = self.inner.write_trace_frame(&buf[..len]) {
                        log_ring_write_error("traces", err, &self.inner.write_err_limiter);
                    }
                }
                Err(err) => {
                    if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                        otel_warn!(
                            name: "OtlpMmap.Traces.EncodeFailed",
                            event = "start_span",
                            error = err.to_string().as_str(),
                            suppressed_similar = suppressed
                        );
                    }
                }
            }
        });

        if let Some(links) = builder.links.take() {
            for link in links {
                span.emit_link(&link);
            }
        }
        if let Some(events) = builder.events.take() {
            for ev in events {
                span.emit_event(ev.name.as_ref(), ev.timestamp, &ev.attributes);
            }
        }

        span
    }
}

struct SpanState {
    recording: bool,
    status_code: u8,
    status_desc: String,
}

/// OpenTelemetry [`Span`](OtelSpan) emitting crash-immediate Codec `0x01` events to OTLP-MMAP v2.
pub struct OtlpMmapSpan {
    inner: Arc<ProviderInner>,
    scope_ref: u32,
    span_context: OtelSpanContext,
    state: Mutex<SpanState>,
}

impl OtlpMmapSpan {
    fn is_currently_recording(&self) -> bool {
        if self.inner.is_closed() {
            return false;
        }
        self.state.lock().recording
    }

    fn emit_event(&self, name: &str, timestamp: SystemTime, attributes: &[KeyValue]) {
        if self.inner.is_closed() {
            return;
        }
        let d = self.inner.writer.dict();
        let (owned_attrs, dropped) = convert_kvs_with_drops(d, attributes.iter());
        let max_len = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let mut buf = vec![0u8; max_len];
        let ts_ns = system_time_to_nanos(timestamp);
        let tid = self.span_context.trace_id().to_bytes();
        let sid = self.span_context.span_id().to_bytes();

        with_tlv_refs(&owned_attrs, None, |tlv_refs, _| {
            match encode_span_event(
                &mut buf,
                &SpanEventWrite {
                    scope_ref: self.scope_ref,
                    trace_id: tid,
                    span_id: sid,
                    timestamp_ns: ts_ns,
                    body: SpanEventBodyWrite::AddEvent {
                        dropped_attributes_count: (dropped > 0).then_some(dropped),
                        name,
                        attrs: tlv_refs,
                    },
                },
            ) {
                Ok(len) => {
                    if let Err(err) = self.inner.write_trace_frame(&buf[..len]) {
                        log_ring_write_error("traces", err, &self.inner.write_err_limiter);
                    }
                }
                Err(err) => {
                    if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                        otel_warn!(
                            name: "OtlpMmap.Traces.EncodeFailed",
                            event = "add_event",
                            error = err.to_string().as_str(),
                            suppressed_similar = suppressed
                        );
                    }
                }
            }
        });
    }

    fn emit_link(&self, link: &OtelLink) {
        if !link.span_context.is_valid() || self.inner.is_closed() {
            return;
        }
        let d = self.inner.writer.dict();
        let (owned_attrs, dropped) = convert_kvs_with_drops(d, link.attributes.iter());
        let ts_str = link.span_context.trace_state().header();
        let link_flags = span_flags_32bit(
            link.span_context.trace_flags().to_u8(),
            link.span_context.is_remote(),
        );
        let max_len = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let mut buf = vec![0u8; max_len];
        let tid = self.span_context.trace_id().to_bytes();
        let sid = self.span_context.span_id().to_bytes();

        with_tlv_refs(&owned_attrs, None, |tlv_refs, _| {
            let links = [LinkRecordWrite {
                trace_id: link.span_context.trace_id().to_bytes(),
                span_id: link.span_context.span_id().to_bytes(),
                flags: link_flags,
                dropped_attributes_count: link.dropped_attributes_count.saturating_add(dropped),
                trace_state: ts_str.as_str(),
                attrs: tlv_refs,
            }];
            match encode_span_event(
                &mut buf,
                &SpanEventWrite {
                    scope_ref: self.scope_ref,
                    trace_id: tid,
                    span_id: sid,
                    timestamp_ns: 0,
                    body: SpanEventBodyWrite::AddLink { links: &links },
                },
            ) {
                Ok(len) => {
                    if let Err(err) = self.inner.write_trace_frame(&buf[..len]) {
                        log_ring_write_error("traces", err, &self.inner.write_err_limiter);
                    }
                }
                Err(err) => {
                    if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                        otel_warn!(
                            name: "OtlpMmap.Traces.EncodeFailed",
                            event = "add_link",
                            error = err.to_string().as_str(),
                            suppressed_similar = suppressed
                        );
                    }
                }
            }
        });
    }
}

impl OtelSpan for OtlpMmapSpan {
    fn add_event_with_timestamp<T>(
        &mut self,
        name: T,
        timestamp: SystemTime,
        attributes: Vec<KeyValue>,
    ) where
        T: Into<Cow<'static, str>>,
    {
        if !self.is_currently_recording() {
            return;
        }
        let name: Cow<'static, str> = name.into();
        self.emit_event(name.as_ref(), timestamp, &attributes);
    }

    fn record_error(&mut self, err: &dyn Error) {
        if !self.is_currently_recording() {
            return;
        }
        let attrs = vec![
            KeyValue::new("exception.type", std::any::type_name_of_val(err).to_owned()),
            KeyValue::new("exception.message", err.to_string()),
        ];
        self.add_event("exception", attrs);
    }

    fn span_context(&self) -> &OtelSpanContext {
        &self.span_context
    }

    fn is_recording(&self) -> bool {
        self.is_currently_recording()
    }

    fn set_attribute(&mut self, attribute: KeyValue) {
        self.set_attributes(std::iter::once(attribute));
    }

    fn set_attributes(&mut self, attributes: impl IntoIterator<Item = KeyValue>) {
        if !self.is_currently_recording() {
            return;
        }
        let raw: Vec<KeyValue> = attributes.into_iter().collect();
        if raw.is_empty() {
            return;
        }
        let d = self.inner.writer.dict();
        let (owned_attrs, dropped) = convert_kvs_with_drops(d, raw.iter());
        if owned_attrs.is_empty() && dropped == 0 {
            return;
        }
        let max_len = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let mut buf = vec![0u8; max_len];
        let tid = self.span_context.trace_id().to_bytes();
        let sid = self.span_context.span_id().to_bytes();

        with_tlv_refs(&owned_attrs, None, |tlv_refs, _| {
            match encode_span_event(
                &mut buf,
                &SpanEventWrite {
                    scope_ref: self.scope_ref,
                    trace_id: tid,
                    span_id: sid,
                    timestamp_ns: 0,
                    body: SpanEventBodyWrite::UpdateAttributes {
                        dropped_attributes_count: (dropped > 0).then_some(dropped),
                        attrs: tlv_refs,
                    },
                },
            ) {
                Ok(len) => {
                    if let Err(err) = self.inner.write_trace_frame(&buf[..len]) {
                        log_ring_write_error("traces", err, &self.inner.write_err_limiter);
                    }
                }
                Err(err) => {
                    if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                        otel_warn!(
                            name: "OtlpMmap.Traces.EncodeFailed",
                            event = "update_attributes",
                            error = err.to_string().as_str(),
                            suppressed_similar = suppressed
                        );
                    }
                }
            }
        });
    }

    fn set_status(&mut self, status: OtelStatus) {
        if self.inner.is_closed() {
            return;
        }
        let (wire_code, wire_desc) = {
            let mut st = self.state.lock();
            if !st.recording {
                return;
            }
            // OTel status precedence: Ok (1) > Error (2) > Unset (0).
            if st.status_code == 1 {
                return;
            }
            match status {
                OtelStatus::Unset => return,
                OtelStatus::Ok => {
                    st.status_code = 1;
                    st.status_desc.clear();
                }
                OtelStatus::Error { description } => {
                    st.status_code = 2;
                    st.status_desc = description.into_owned();
                }
            }
            (st.status_code, st.status_desc.clone())
        };

        let max_len = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let mut buf = vec![0u8; max_len];
        let status_message = if wire_desc.is_empty() {
            None
        } else {
            Some(wire_desc.as_str())
        };
        match encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref: self.scope_ref,
                trace_id: self.span_context.trace_id().to_bytes(),
                span_id: self.span_context.span_id().to_bytes(),
                timestamp_ns: 0,
                body: SpanEventBodyWrite::SetStatus {
                    status_code: wire_code,
                    status_message,
                },
            },
        ) {
            Ok(len) => {
                if let Err(err) = self.inner.write_trace_frame(&buf[..len]) {
                    log_ring_write_error("traces", err, &self.inner.write_err_limiter);
                }
            }
            Err(err) => {
                if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                    otel_warn!(
                        name: "OtlpMmap.Traces.EncodeFailed",
                        event = "set_status",
                        error = err.to_string().as_str(),
                        suppressed_similar = suppressed
                    );
                }
            }
        }
    }

    fn update_name<T>(&mut self, new_name: T)
    where
        T: Into<Cow<'static, str>>,
    {
        if !self.is_currently_recording() {
            return;
        }
        let new_name: Cow<'static, str> = new_name.into();
        let max_len = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let mut buf = vec![0u8; max_len];
        match encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref: self.scope_ref,
                trace_id: self.span_context.trace_id().to_bytes(),
                span_id: self.span_context.span_id().to_bytes(),
                timestamp_ns: 0,
                body: SpanEventBodyWrite::ChangeSpanName {
                    name: new_name.as_ref(),
                },
            },
        ) {
            Ok(len) => {
                if let Err(err) = self.inner.write_trace_frame(&buf[..len]) {
                    log_ring_write_error("traces", err, &self.inner.write_err_limiter);
                }
            }
            Err(err) => {
                if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                    otel_warn!(
                        name: "OtlpMmap.Traces.EncodeFailed",
                        event = "change_span_name",
                        error = err.to_string().as_str(),
                        suppressed_similar = suppressed
                    );
                }
            }
        }
    }

    fn add_link(&mut self, span_context: OtelSpanContext, attributes: Vec<KeyValue>) {
        if !self.is_currently_recording() || !span_context.is_valid() {
            return;
        }
        let link = OtelLink::new(span_context, attributes, 0);
        self.emit_link(&link);
    }

    fn end_with_timestamp(&mut self, timestamp: SystemTime) {
        let (wire_code, wire_desc) = {
            let mut st = self.state.lock();
            if !st.recording {
                return;
            }
            st.recording = false;
            (st.status_code, st.status_desc.clone())
        };
        if self.inner.is_closed() {
            return;
        }

        let max_len = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let mut buf = vec![0u8; max_len];
        let status_message = if wire_desc.is_empty() {
            None
        } else {
            Some(wire_desc.as_str())
        };
        match encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref: self.scope_ref,
                trace_id: self.span_context.trace_id().to_bytes(),
                span_id: self.span_context.span_id().to_bytes(),
                timestamp_ns: system_time_to_nanos(timestamp),
                body: SpanEventBodyWrite::EndSpan {
                    status_code: wire_code,
                    dropped_counts: None,
                    status_message,
                },
            },
        ) {
            Ok(len) => {
                if let Err(err) = self.inner.write_trace_frame(&buf[..len]) {
                    log_ring_write_error("traces", err, &self.inner.write_err_limiter);
                }
            }
            Err(err) => {
                if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                    otel_warn!(
                        name: "OtlpMmap.Traces.EncodeFailed",
                        event = "end_span",
                        error = err.to_string().as_str(),
                        suppressed_similar = suppressed
                    );
                }
            }
        }
    }
}

impl Drop for OtlpMmapSpan {
    fn drop(&mut self) {
        self.end();
    }
}
