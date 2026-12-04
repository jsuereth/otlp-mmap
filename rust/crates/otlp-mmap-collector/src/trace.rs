//! Contains components that implement the necessary pieces of the OpenTelemetry tracing SDK on the collection side of the mmap.
//!
//! This expects incoming SpanEvents from the OTLP-MMAP protocol, and generates TrackedSpan structures when these spans complete.
//! The `ActiveSpans` struct stores spans in-flight, and periodically evicts stale or excess spans
//! to prevent unbounded memory growth if a producer crashes before ending spans.

use crate::{AsyncEventQueue, AttributeLookup, Error};
use opentelemetry_proto::tonic::{
    common::v1::KeyValue,
    trace::v1::{Status as OtlpStatus, span},
};
use otlp_mmap_protocol::{SpanEvent, Status, span_event::Event, status::StatusCode};
use std::collections::HashMap;
use tokio::time::{Duration, Instant};

/// Default TTL for active in-flight spans before garbage collection (5 minutes).
pub const DEFAULT_ACTIVE_SPAN_TTL: Duration = Duration::from_secs(300);

/// Default maximum number of active in-flight spans retained simultaneously.
pub const DEFAULT_MAX_ACTIVE_SPANS: usize = 100_000;

/// An efficient mechanism to hash and lookup spans.
#[derive(Clone, Copy, Hash, PartialEq, Eq)]
struct FullSpanId {
    trace_id: [u8; 16],
    span_id: [u8; 8],
}

impl FullSpanId {
    fn try_from_event(e: &SpanEvent) -> Result<FullSpanId, Error> {
        Ok(FullSpanId {
            trace_id: e
                .trace_id
                .as_slice()
                .try_into()
                .map_err(|_| Error::InvalidTraceIdError)?,
            span_id: e
                .span_id
                .as_slice()
                .try_into()
                .map_err(|_| Error::InvalidSpanIdError)?,
        })
    }
}

/// Used for debugging trace/span ids.
fn bytes_to_hex_string(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

impl std::fmt::Display for FullSpanId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "span {} @ {}",
            bytes_to_hex_string(&self.trace_id),
            bytes_to_hex_string(&self.span_id)
        )
    }
}

/// Updates an existing attribute in place if its key is already present, otherwise appends it.
fn upsert_attribute(attributes: &mut Vec<KeyValue>, kv: KeyValue) {
    if let Some(existing) = attributes.iter_mut().find(|a| a.key == kv.key) {
        existing.value = kv.value;
    } else {
        attributes.push(kv);
    }
}

/// Applies OpenTelemetry status precedence rules:
/// - `OK` (1) is final and can never be overwritten.
/// - `UNSET` (0) or `None` is ignored and never overwrites an existing status.
/// - `ERROR` (2) can be set when current status is `None`, `UNSET`, or `ERROR`, and can be
///   overwritten by `OK` or a newer `ERROR`.
fn apply_status(current: &mut Option<OtlpStatus>, incoming: Option<Status>) {
    let Some(incoming) = incoming else {
        return;
    };
    let incoming_code = StatusCode::try_from(incoming.code).unwrap_or(StatusCode::Unset);
    if incoming_code == StatusCode::Unset {
        return;
    }
    if let Some(existing) = current.as_ref()
        && existing.code == StatusCode::Ok as i32
    {
        return;
    }
    *current = Some(OtlpStatus {
        message: incoming.message,
        code: incoming.code,
    });
}

/// Tracks current status of a span from span events.
pub(crate) struct TrackedSpan {
    /// Index into scope to use.
    pub scope_ref: i64,
    pub current: opentelemetry_proto::tonic::trace::v1::Span,
}

struct ActiveSpanEntry {
    tracked: TrackedSpan,
    last_updated: Instant,
}

/// A tracker of active spans from span events.
pub(crate) struct ActiveSpans {
    /// A cache of all active spans that have not seen an `end` event.
    spans: HashMap<FullSpanId, ActiveSpanEntry>,
    /// Maximum time a span can remain active without updates before GC.
    ttl: Duration,
    /// Maximum number of active spans held before oldest entries are evicted.
    max_active_spans: usize,
}

impl Default for ActiveSpans {
    fn default() -> Self {
        Self::new()
    }
}

impl ActiveSpans {
    /// Constructs a new active span tracker with default GC limits.
    pub fn new() -> ActiveSpans {
        Self::with_limits(DEFAULT_ACTIVE_SPAN_TTL, DEFAULT_MAX_ACTIVE_SPANS)
    }

    /// Constructs a new active span tracker with custom TTL and capacity limits.
    pub fn with_limits(ttl: Duration, max_active_spans: usize) -> ActiveSpans {
        ActiveSpans {
            spans: HashMap::new(),
            ttl,
            max_active_spans,
        }
    }

    /// Returns the number of active spans.
    #[allow(dead_code)]
    pub fn num_active(&self) -> usize {
        self.spans.len()
    }

    /// Evicts spans that have exceeded `ttl` without updates, and trims oldest spans
    /// if the active map still exceeds `max_active_spans`.
    pub fn gc_stale_spans(&mut self) -> usize {
        let now = Instant::now();
        let before = self.spans.len();

        if !self.ttl.is_zero() {
            let ttl = self.ttl;
            self.spans
                .retain(|_, entry| now.saturating_duration_since(entry.last_updated) < ttl);
        }

        if self.max_active_spans > 0 && self.spans.len() > self.max_active_spans {
            let excess = self.spans.len() - self.max_active_spans;
            let mut entries: Vec<(FullSpanId, Instant)> = self
                .spans
                .iter()
                .map(|(k, v)| (*k, v.last_updated))
                .collect();
            entries.sort_by_key(|(_, ts)| *ts);
            for (id, _) in entries.into_iter().take(excess) {
                self.spans.remove(&id);
            }
        }

        before.saturating_sub(self.spans.len())
    }

    /// Reads events, tracking spans and attempting to construct a buffer.
    ///
    /// If timeout is met before buffer is filled, the buffer is returned.
    pub async fn try_buffer_spans<Q: AsyncEventQueue<SpanEvent>, L: AttributeLookup>(
        &mut self,
        event_queue: &Q,
        lookup: &L,
        len: usize,
        timeout: Duration,
    ) -> Result<Vec<TrackedSpan>, Error> {
        let mut buf = Vec::new();
        let send_by_time = tokio::time::sleep_until(Instant::now() + timeout);
        tokio::pin!(send_by_time);
        loop {
            tokio::select! {
                event = event_queue.try_read_next() => {
                    if let Some(span) = self.try_handle_span_event(event?, lookup)? {
                        buf.push(span);
                        if buf.len() >= len {
                            return Ok(buf);
                        }
                    }
                },
                () = &mut send_by_time => {
                    self.gc_stale_spans();
                    return Ok(buf);
                }
            }
        }
    }

    /// Handles a span event.
    ///
    /// Returns a span if this event has completed it.
    fn try_handle_span_event<AL: AttributeLookup>(
        &mut self,
        e: SpanEvent,
        attr_lookup: &AL,
    ) -> Result<Option<TrackedSpan>, Error> {
        let hash = FullSpanId::try_from_event(&e)?;
        let now = Instant::now();
        match e.event {
            Some(Event::Start(start)) => {
                let mut attributes = Vec::with_capacity(start.attributes.len());
                for kvr in start.attributes {
                    upsert_attribute(&mut attributes, attr_lookup.try_convert_attribute(kvr)?);
                }
                let span_state = opentelemetry_proto::tonic::trace::v1::Span {
                    trace_id: e.trace_id,
                    span_id: e.span_id,
                    trace_state: start.trace_state,
                    parent_span_id: start.parent_span_id,
                    flags: start.flags,
                    name: start.name,
                    kind: start.kind,
                    start_time_unix_nano: start.start_time_unix_nano,
                    attributes,
                    end_time_unix_nano: 0,
                    dropped_attributes_count: start.dropped_attributes_count,
                    events: Vec::new(),
                    dropped_events_count: 0,
                    links: Vec::new(),
                    dropped_links_count: 0,
                    status: None,
                };
                self.spans.insert(
                    hash,
                    ActiveSpanEntry {
                        tracked: TrackedSpan {
                            current: span_state,
                            scope_ref: e.scope_ref,
                        },
                        last_updated: now,
                    },
                );
                if self.max_active_spans > 0 && self.spans.len() > self.max_active_spans {
                    self.gc_stale_spans();
                }
            }
            Some(Event::Link(le)) => {
                if let Some(entry) = self.spans.get_mut(&hash) {
                    entry.last_updated = now;
                    for link in le.links {
                        let mut attributes = Vec::with_capacity(link.attributes.len());
                        for kvr in link.attributes {
                            upsert_attribute(
                                &mut attributes,
                                attr_lookup.try_convert_attribute(kvr)?,
                            );
                        }
                        entry.tracked.current.links.push(span::Link {
                            trace_id: link.trace_id,
                            span_id: link.span_id,
                            trace_state: link.trace_state,
                            attributes,
                            dropped_attributes_count: link.dropped_attributes_count,
                            flags: link.flags,
                        });
                    }
                }
            }
            Some(Event::Name(ne)) => {
                if let Some(entry) = self.spans.get_mut(&hash) {
                    entry.last_updated = now;
                    entry.tracked.current.name = ne.name;
                }
            }
            Some(Event::Attributes(ae)) => {
                if let Some(entry) = self.spans.get_mut(&hash) {
                    entry.last_updated = now;
                    for kvr in ae.attributes {
                        let kv = attr_lookup.try_convert_attribute(kvr)?;
                        upsert_attribute(&mut entry.tracked.current.attributes, kv);
                    }
                    entry.tracked.current.dropped_attributes_count = entry
                        .tracked
                        .current
                        .dropped_attributes_count
                        .saturating_add(ae.dropped_attributes_count);
                }
            }
            Some(Event::SetStatus(ss)) => {
                if let Some(entry) = self.spans.get_mut(&hash) {
                    entry.last_updated = now;
                    apply_status(&mut entry.tracked.current.status, ss.status);
                }
            }
            Some(Event::AddEvent(ae)) => {
                if let Some(entry) = self.spans.get_mut(&hash) {
                    entry.last_updated = now;
                    let mut attributes = Vec::with_capacity(ae.attributes.len());
                    for kvr in ae.attributes {
                        upsert_attribute(&mut attributes, attr_lookup.try_convert_attribute(kvr)?);
                    }
                    entry.tracked.current.events.push(span::Event {
                        time_unix_nano: ae.time_unix_nano,
                        name: ae.name,
                        attributes,
                        dropped_attributes_count: ae.dropped_attributes_count,
                    });
                }
            }
            Some(Event::End(se)) => {
                if let Some(mut entry) = self.spans.remove(&hash) {
                    entry.tracked.current.end_time_unix_nano = se.end_time_unix_nano;
                    entry.tracked.current.dropped_attributes_count = entry
                        .tracked
                        .current
                        .dropped_attributes_count
                        .saturating_add(se.dropped_attributes_count);
                    entry.tracked.current.dropped_events_count = entry
                        .tracked
                        .current
                        .dropped_events_count
                        .saturating_add(se.dropped_events_count);
                    entry.tracked.current.dropped_links_count = entry
                        .tracked
                        .current
                        .dropped_links_count
                        .saturating_add(se.dropped_links_count);
                    apply_status(&mut entry.tracked.current.status, se.status);
                    return Ok(Some(entry.tracked));
                }
            }
            None => {
                eprintln!("Warning: ignoring SpanEvent with missing event payload for {hash}");
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::test_utils::{MockSdkLookup, TestEventQueue};
    use crate::{Error, trace::ActiveSpans};
    use otlp_mmap_protocol::{
        AnyValue, KeyValueRef, SpanEvent, Status,
        any_value::Value,
        span_event::{AddEvent, EndSpan, Event, SetStatus, StartSpan, UpdateAttributes},
    };

    #[test]
    fn test_active_spans_returns_completed_span() -> Result<(), Error> {
        let mut lookup = MockSdkLookup::new();
        lookup.strings.insert(1, "one".to_owned());

        let mut tracker = ActiveSpans::new();
        let scope_ref = 10i64;
        let trace_id: Vec<u8> = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
        let span_id: Vec<u8> = vec![0, 1, 2, 3, 4, 5, 6, 7];
        let parent_span_id: Vec<u8> = vec![7, 6, 5, 4, 3, 2, 1, 0];
        let start = SpanEvent {
            scope_ref,
            trace_id: trace_id.clone(),
            span_id: span_id.clone(),
            event: Some(Event::Start(StartSpan {
                trace_state: "vendor=1".to_owned(),
                parent_span_id: parent_span_id.clone(),
                flags: 1,
                name: "name".to_owned(),
                kind: 1,
                start_time_unix_nano: 1,
                attributes: vec![KeyValueRef {
                    key_ref: 1,
                    value: Some(AnyValue {
                        value: Some(Value::IntValue(1)),
                    }),
                }],
                dropped_attributes_count: 2,
            })),
        };
        let result = tracker.try_handle_span_event(start, &lookup)?;
        assert!(
            result.is_none(),
            "Should not return complete span on start event"
        );
        let end = SpanEvent {
            scope_ref,
            trace_id: trace_id.clone(),
            span_id: span_id.clone(),
            event: Some(Event::End(EndSpan {
                end_time_unix_nano: 10,
                dropped_attributes_count: 3,
                dropped_events_count: 4,
                dropped_links_count: 5,
                status: Some(Status {
                    message: "Test status".to_owned(),
                    code: StatusCode::Error as i32,
                }),
            })),
        };
        let result2 = tracker.try_handle_span_event(end, &lookup)?;
        assert!(
            result2.is_some(),
            "Should return complete span after span end."
        );
        if let Some(span) = result2 {
            assert_eq!(span.scope_ref, scope_ref);
            assert_eq!(span.current.trace_id, trace_id);
            assert_eq!(span.current.span_id, span_id);
            assert_eq!(span.current.trace_state, "vendor=1");
            assert_eq!(span.current.parent_span_id, parent_span_id);
            assert_eq!(span.current.start_time_unix_nano, 1);
            assert_eq!(span.current.end_time_unix_nano, 10);
            assert_eq!(span.current.kind, 1);
            assert_eq!(span.current.name, "name");
            assert_eq!(span.current.dropped_attributes_count, 5);
            assert_eq!(span.current.dropped_events_count, 4);
            assert_eq!(span.current.dropped_links_count, 5);
            assert!(span.current.status.is_some());
            assert_eq!(span.current.attributes.len(), 1);
            if let Some(attr) = span.current.attributes.first() {
                assert_eq!(attr.key, "one");
            }
        }
        Ok(())
    }

    #[test]
    fn test_span_event_attribute_types() -> Result<(), Error> {
        use otlp_mmap_protocol::{ArrayValue, KeyValueList};
        let mut lookup = MockSdkLookup::new();
        lookup.strings.insert(1, "str_key".to_owned());
        lookup.strings.insert(2, "bool_key".to_owned());
        lookup.strings.insert(3, "int_key".to_owned());
        lookup.strings.insert(4, "double_key".to_owned());
        lookup.strings.insert(5, "array_key".to_owned());
        lookup.strings.insert(6, "kvlist_key".to_owned());
        lookup.strings.insert(7, "val_ref_key".to_owned());
        lookup.strings.insert(100, "interned_value".to_owned());

        let mut tracker = ActiveSpans::new();
        let start = SpanEvent {
            scope_ref: 1,
            trace_id: vec![0; 16],
            span_id: vec![0; 8],
            event: Some(Event::Start(StartSpan {
                name: "test".to_owned(),
                kind: 1,
                start_time_unix_nano: 1,
                parent_span_id: vec![],
                flags: 0,
                attributes: vec![
                    KeyValueRef {
                        key_ref: 1,
                        value: Some(AnyValue {
                            value: Some(Value::StringValue("val".to_owned())),
                        }),
                    },
                    KeyValueRef {
                        key_ref: 2,
                        value: Some(AnyValue {
                            value: Some(Value::BoolValue(true)),
                        }),
                    },
                    KeyValueRef {
                        key_ref: 3,
                        value: Some(AnyValue {
                            value: Some(Value::IntValue(42)),
                        }),
                    },
                    KeyValueRef {
                        key_ref: 4,
                        value: Some(AnyValue {
                            value: Some(Value::DoubleValue(1.5)),
                        }),
                    },
                    KeyValueRef {
                        key_ref: 5,
                        value: Some(AnyValue {
                            value: Some(Value::ArrayValue(ArrayValue {
                                values: vec![AnyValue {
                                    value: Some(Value::StringValue("a".to_owned())),
                                }],
                            })),
                        }),
                    },
                    KeyValueRef {
                        key_ref: 6,
                        value: Some(AnyValue {
                            value: Some(Value::KvlistValue(KeyValueList {
                                values: vec![KeyValueRef {
                                    key_ref: 1,
                                    value: Some(AnyValue {
                                        value: Some(Value::StringValue("inner".to_owned())),
                                    }),
                                }],
                            })),
                        }),
                    },
                    KeyValueRef {
                        key_ref: 7,
                        value: Some(AnyValue {
                            value: Some(Value::ValueRef(100)),
                        }),
                    },
                ],
                ..Default::default()
            })),
        };

        tracker.try_handle_span_event(start, &lookup)?;
        let span = tracker
            .spans
            .get(&FullSpanId {
                trace_id: [0; 16],
                span_id: [0; 8],
            })
            .expect("Span should have been inserted into active spans tracker");

        assert_eq!(span.tracked.current.attributes.len(), 7);
        assert_eq!(span.tracked.current.attributes[0].key, "str_key");
        assert_eq!(span.tracked.current.attributes[1].key, "bool_key");
        assert_eq!(span.tracked.current.attributes[2].key, "int_key");
        assert_eq!(span.tracked.current.attributes[3].key, "double_key");
        assert_eq!(span.tracked.current.attributes[4].key, "array_key");
        assert_eq!(span.tracked.current.attributes[5].key, "kvlist_key");
        assert_eq!(span.tracked.current.attributes[6].key, "val_ref_key");

        Ok(())
    }

    #[test]
    fn test_span_add_event_and_update_attributes_dedup() -> Result<(), Error> {
        let mut lookup = MockSdkLookup::new();
        lookup.strings.insert(1, "http.status".to_owned());
        lookup.strings.insert(2, "extra".to_owned());
        lookup.strings.insert(3, "exception.message".to_owned());

        let mut tracker = ActiveSpans::new();
        let trace_id = vec![1; 16];
        let span_id = vec![2; 8];

        tracker.try_handle_span_event(
            SpanEvent {
                scope_ref: 1,
                trace_id: trace_id.clone(),
                span_id: span_id.clone(),
                event: Some(Event::Start(StartSpan {
                    name: "op".to_owned(),
                    start_time_unix_nano: 100,
                    attributes: vec![KeyValueRef {
                        key_ref: 1,
                        value: Some(AnyValue {
                            value: Some(Value::IntValue(200)),
                        }),
                    }],
                    dropped_attributes_count: 1,
                    ..Default::default()
                })),
            },
            &lookup,
        )?;

        // Update existing key 1 in place + add key 2 + accumulate dropped_attributes_count
        tracker.try_handle_span_event(
            SpanEvent {
                scope_ref: 1,
                trace_id: trace_id.clone(),
                span_id: span_id.clone(),
                event: Some(Event::Attributes(UpdateAttributes {
                    attributes: vec![
                        KeyValueRef {
                            key_ref: 1,
                            value: Some(AnyValue {
                                value: Some(Value::IntValue(500)),
                            }),
                        },
                        KeyValueRef {
                            key_ref: 2,
                            value: Some(AnyValue {
                                value: Some(Value::StringValue("added".to_owned())),
                            }),
                        },
                    ],
                    dropped_attributes_count: 2,
                })),
            },
            &lookup,
        )?;

        // AddEvent
        tracker.try_handle_span_event(
            SpanEvent {
                scope_ref: 1,
                trace_id: trace_id.clone(),
                span_id: span_id.clone(),
                event: Some(Event::AddEvent(AddEvent {
                    time_unix_nano: 150,
                    name: "exception".to_owned(),
                    attributes: vec![KeyValueRef {
                        key_ref: 3,
                        value: Some(AnyValue {
                            value: Some(Value::StringValue("boom".to_owned())),
                        }),
                    }],
                    dropped_attributes_count: 1,
                })),
            },
            &lookup,
        )?;

        let completed = tracker
            .try_handle_span_event(
                SpanEvent {
                    scope_ref: 1,
                    trace_id,
                    span_id,
                    event: Some(Event::End(EndSpan {
                        end_time_unix_nano: 200,
                        ..Default::default()
                    })),
                },
                &lookup,
            )?
            .expect("completed span");

        // No duplicate keys!
        assert_eq!(completed.current.attributes.len(), 2);
        assert_eq!(completed.current.attributes[0].key, "http.status");
        assert_eq!(
            completed.current.attributes[0]
                .value
                .as_ref()
                .and_then(|v| v.value.as_ref()),
            Some(&opentelemetry_proto::tonic::common::v1::any_value::Value::IntValue(500))
        );
        assert_eq!(completed.current.attributes[1].key, "extra");
        assert_eq!(completed.current.dropped_attributes_count, 3);

        // Event recorded properly
        assert_eq!(completed.current.events.len(), 1);
        let ev = &completed.current.events[0];
        assert_eq!(ev.time_unix_nano, 150);
        assert_eq!(ev.name, "exception");
        assert_eq!(ev.dropped_attributes_count, 1);
        assert_eq!(ev.attributes.len(), 1);
        assert_eq!(ev.attributes[0].key, "exception.message");

        Ok(())
    }

    #[test]
    fn test_span_status_precedence_and_empty_event_no_panic() -> Result<(), Error> {
        let lookup = MockSdkLookup::new();
        let mut tracker = ActiveSpans::new();
        let trace_id = vec![1; 16];
        let span_id = vec![2; 8];

        // Case 1: Error cannot be overwritten by Unset, but CAN be overwritten by Ok,
        // and Ok is final (cannot be overwritten by Error in SetStatus or EndSpan).
        tracker.try_handle_span_event(
            SpanEvent {
                scope_ref: 1,
                trace_id: trace_id.clone(),
                span_id: span_id.clone(),
                event: Some(Event::Start(StartSpan {
                    name: "status_test".to_owned(),
                    start_time_unix_nano: 10,
                    ..Default::default()
                })),
            },
            &lookup,
        )?;

        // Empty event payload must NOT panic
        assert!(
            tracker
                .try_handle_span_event(
                    SpanEvent {
                        scope_ref: 1,
                        trace_id: trace_id.clone(),
                        span_id: span_id.clone(),
                        event: None,
                    },
                    &lookup,
                )?
                .is_none()
        );

        // Set Error
        tracker.try_handle_span_event(
            SpanEvent {
                scope_ref: 1,
                trace_id: trace_id.clone(),
                span_id: span_id.clone(),
                event: Some(Event::SetStatus(SetStatus {
                    status: Some(Status {
                        code: StatusCode::Error as i32,
                        message: "first error".to_owned(),
                    }),
                })),
            },
            &lookup,
        )?;
        // Attempt Unset -> ignored
        tracker.try_handle_span_event(
            SpanEvent {
                scope_ref: 1,
                trace_id: trace_id.clone(),
                span_id: span_id.clone(),
                event: Some(Event::SetStatus(SetStatus {
                    status: Some(Status {
                        code: StatusCode::Unset as i32,
                        message: String::new(),
                    }),
                })),
            },
            &lookup,
        )?;
        // Verify still Error
        let active = tracker
            .spans
            .get(&FullSpanId {
                trace_id: [1; 16],
                span_id: [2; 8],
            })
            .expect("active span");
        assert_eq!(
            active.tracked.current.status.as_ref().map(|s| s.code),
            Some(StatusCode::Error as i32)
        );

        // Set Ok -> overwrites Error
        tracker.try_handle_span_event(
            SpanEvent {
                scope_ref: 1,
                trace_id: trace_id.clone(),
                span_id: span_id.clone(),
                event: Some(Event::SetStatus(SetStatus {
                    status: Some(Status {
                        code: StatusCode::Ok as i32,
                        message: String::new(),
                    }),
                })),
            },
            &lookup,
        )?;

        // EndSpan with Error -> must NOT overwrite Ok!
        let completed = tracker
            .try_handle_span_event(
                SpanEvent {
                    scope_ref: 1,
                    trace_id,
                    span_id,
                    event: Some(Event::End(EndSpan {
                        end_time_unix_nano: 20,
                        status: Some(Status {
                            code: StatusCode::Error as i32,
                            message: "late error".to_owned(),
                        }),
                        ..Default::default()
                    })),
                },
                &lookup,
            )?
            .expect("completed");

        let final_status = completed.current.status.expect("status");
        assert_eq!(final_status.code, StatusCode::Ok as i32);
        Ok(())
    }

    #[tokio::test]
    async fn test_stale_active_span_gc_ttl_and_capacity() -> Result<(), Error> {
        tokio::time::pause();
        let lookup = MockSdkLookup::new();
        let mut tracker = ActiveSpans::with_limits(Duration::from_secs(60), 2);

        tracker.try_handle_span_event(make_span_start(make_span_id(1)), &lookup)?;
        tokio::time::advance(Duration::from_secs(10)).await;
        tracker.try_handle_span_event(make_span_start(make_span_id(2)), &lookup)?;
        assert_eq!(tracker.num_active(), 2);

        // Inserting a 3rd span exceeds max_active_spans (2), evicting oldest (span 1)
        tokio::time::advance(Duration::from_secs(10)).await;
        tracker.try_handle_span_event(make_span_start(make_span_id(3)), &lookup)?;
        assert_eq!(tracker.num_active(), 2);
        assert!(
            tracker
                .try_handle_span_event(make_span_end(make_span_id(1)), &lookup)?
                .is_none()
        );

        // Advance past TTL for span 2 (which is now 65s old) while span 3 is 55s old
        tokio::time::advance(Duration::from_secs(55)).await;
        let evicted = tracker.gc_stale_spans();
        assert_eq!(evicted, 1);
        assert_eq!(tracker.num_active(), 1);
        // Span 3 is still active and can complete
        assert!(
            tracker
                .try_handle_span_event(make_span_end(make_span_id(3)), &lookup)?
                .is_some()
        );
        assert_eq!(tracker.num_active(), 0);
        Ok(())
    }

    fn make_span_id(i: u8) -> Vec<u8> {
        vec![0, 1, 2, 3, 4, 5, 6, i]
    }

    fn make_span_start(span_id: Vec<u8>) -> SpanEvent {
        SpanEvent {
            scope_ref: 1,
            trace_id: vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
            span_id,
            event: Some(Event::Start(StartSpan {
                parent_span_id: Vec::new(),
                flags: 0,
                name: "name".to_owned(),
                kind: 1,
                start_time_unix_nano: 1,
                attributes: vec![],
                ..Default::default()
            })),
        }
    }

    fn make_span_end(span_id: Vec<u8>) -> SpanEvent {
        SpanEvent {
            scope_ref: 1,
            trace_id: vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
            span_id,
            event: Some(Event::End(EndSpan {
                end_time_unix_nano: 10,
                status: Some(Status {
                    message: "Test status".to_owned(),
                    code: 2,
                }),
                ..Default::default()
            })),
        }
    }

    #[tokio::test]
    async fn test_active_spans_create_batch() -> Result<(), Error> {
        let lookup = MockSdkLookup::new();
        let mut tracker = ActiveSpans::new();
        let event_queue = TestEventQueue::new([
            make_span_start(make_span_id(0)),
            make_span_start(make_span_id(1)),
            make_span_end(make_span_id(1)),
            make_span_start(make_span_id(3)),
            make_span_end(make_span_id(0)),
            make_span_start(make_span_id(2)),
            make_span_end(make_span_id(3)),
            make_span_end(make_span_id(2)),
        ]);
        let batch = tracker
            .try_buffer_spans(&event_queue, &lookup, 3, Duration::from_secs(10))
            .await?;
        assert_eq!(batch.len(), 3, "Failed to batch three spans");
        assert_eq!(tracker.num_active(), 1);
        Ok(())
    }

    #[test]
    fn test_span_event_links() -> Result<(), Error> {
        use otlp_mmap_protocol::span_event::{AddLink, add_link};
        let mut lookup = MockSdkLookup::new();
        lookup.strings.insert(1, "link_attr_key".to_owned());

        let mut tracker = ActiveSpans::new();
        let trace_id = vec![1; 16];
        let span_id = vec![2; 8];

        let start = SpanEvent {
            scope_ref: 1,
            trace_id: trace_id.clone(),
            span_id: span_id.clone(),
            event: Some(Event::Start(StartSpan {
                name: "test_links".to_owned(),
                kind: 1,
                start_time_unix_nano: 100,
                parent_span_id: vec![],
                flags: 0,
                attributes: vec![],
                ..Default::default()
            })),
        };
        tracker.try_handle_span_event(start, &lookup)?;

        let link_trace_id = vec![3; 16];
        let link_span_id = vec![4; 8];
        let link_event = SpanEvent {
            scope_ref: 1,
            trace_id: trace_id.clone(),
            span_id: span_id.clone(),
            event: Some(Event::Link(AddLink {
                links: vec![add_link::Link {
                    trace_id: link_trace_id.clone(),
                    span_id: link_span_id.clone(),
                    trace_state: "state".to_owned(),
                    flags: 1,
                    dropped_attributes_count: 0,
                    attributes: vec![KeyValueRef {
                        key_ref: 1,
                        value: Some(AnyValue {
                            value: Some(Value::StringValue("link_attr_val".to_owned())),
                        }),
                    }],
                }],
            })),
        };
        tracker.try_handle_span_event(link_event, &lookup)?;

        let end = SpanEvent {
            scope_ref: 1,
            trace_id: trace_id.clone(),
            span_id: span_id.clone(),
            event: Some(Event::End(EndSpan {
                end_time_unix_nano: 200,
                status: None,
                ..Default::default()
            })),
        };
        let result = tracker.try_handle_span_event(end, &lookup)?;
        let tracked_span = result.expect("Should return completed span");

        assert_eq!(tracked_span.current.links.len(), 1);
        let link = &tracked_span.current.links[0];
        assert_eq!(link.trace_id, link_trace_id);
        assert_eq!(link.span_id, link_span_id);
        assert_eq!(link.trace_state, "state");
        assert_eq!(link.flags, 1);
        assert_eq!(link.attributes.len(), 1);
        assert_eq!(link.attributes[0].key, "link_attr_key");

        Ok(())
    }
}
