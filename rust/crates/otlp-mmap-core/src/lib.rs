//! OTLP-MMAP Core processing/utilities for interacting with these files.

mod config;
mod convert;
mod dictionary;
mod error;
mod header;
mod ringbuffer;

use std::{fs::OpenOptions, path::Path};

// Exposes the various ringbuffer APIs we need.
pub use ringbuffer::{RingBufferReader, RingBufferWriter};
// Exposes the high level dictionary reader we need.
pub use convert::{OtlpDictionary, PartialResource, PartialScope};
// Exposes the configuration used for reading/writing.
pub use config::{DictionaryConfig, OtlpMmapConfig, RingBufferConfig};
// Exposes the error handling we use.
pub use error::Error;

use dictionary::Dictionary;
use header::MmapHeader;
use memmap2::MmapOptions;
use otlp_mmap_protocol::{Event, Measurement, SpanEvent};

use crate::header::calculate_minimum_file_size;

/// A very low-level writer of OTLP-MMAP files.
pub struct OtlpMmapWriter {
    header: MmapHeader,
    events: RingBufferWriter<Event>,
    spans: RingBufferWriter<SpanEvent>,
    metrics: RingBufferWriter<Measurement>,
    dictionary: Dictionary,
    start_time: u64,
}

impl OtlpMmapWriter {
    /// Constructs a new OTLP-MMAP writer with the given config.
    pub fn new(path: &Path, config: &OtlpMmapConfig) -> Result<OtlpMmapWriter, Error> {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let min_size = calculate_minimum_file_size(config);
        if f.metadata()?.len() < min_size {
            f.set_len(min_size)?;
        }
        let mut header = MmapHeader::new(&f)?;
        header.initialize(config)?;
        // This is the order of blocks in the file.
        // We use this to load separate MMap instances for the various sections.
        let event_start = header.events_offset();
        let span_start = header.spans_offset();
        let measurement_start = header.measurements_offset();
        let dictionary_start = header.dictionary_offset();
        // SAFETY: This MmapMut operation is unsafe because `map_mut` can cause
        // undefined behavior if the file descriptor is invalid or if the offset
        // and length specify an invalid memory region.
        // We rely on the header being appropriately sized and dividing areas safely in the mmap
        // for further calls. This is done in `header.initialize`.
        let (events, spans, metrics, dictionary) = unsafe {
            let events = {
                let event_area = MmapOptions::new()
                    .len((span_start - event_start) as usize)
                    .offset(event_start as u64)
                    .map_mut(&f)?;
                RingBufferWriter::<Event>::new(
                    event_area,
                    0,
                    config.events.buffer_size,
                    config.events.num_buffers,
                )?
            };
            let spans = {
                let span_area = MmapOptions::new()
                    .len((measurement_start - span_start) as usize)
                    .offset(span_start as u64)
                    .map_mut(&f)?;
                RingBufferWriter::<SpanEvent>::new(
                    span_area,
                    0,
                    config.spans.buffer_size,
                    config.spans.num_buffers,
                )?
            };
            let metrics = {
                let measurement_area = MmapOptions::new()
                    .len((dictionary_start - measurement_start) as usize)
                    .offset(measurement_start as u64)
                    .map_mut(&f)?;
                RingBufferWriter::<Measurement>::new(
                    measurement_area,
                    0,
                    config.measurements.buffer_size,
                    config.measurements.num_buffers,
                )?
            };
            // Dictionary may need to remap itself as the file grows, so we need to pass
            // in the file for this activity.
            let dictionary = Dictionary::try_new(
                f,
                dictionary_start as u64,
                Some(config.dictionary.initial_size),
            )?;
            (events, spans, metrics, dictionary)
        };
        let start_time = header.start_time();
        Ok(OtlpMmapWriter {
            header,
            events,
            spans,
            metrics,
            dictionary,
            start_time,
        })
    }

    /// Returns true if we detect the file has changed behind us.
    pub fn has_file_changed(&self) -> bool {
        self.start_time != self.header.start_time()
    }

    /// Channel for writing events.
    pub fn events(&self) -> &RingBufferWriter<Event> {
        &self.events
    }

    /// Channel for writing span events.
    pub fn spans(&self) -> &RingBufferWriter<SpanEvent> {
        &self.spans
    }

    /// Channel for writing metric measurements.
    pub fn measurements(&self) -> &RingBufferWriter<Measurement> {
        &self.metrics
    }

    // TODO - Dictionary interface...
    pub fn dictionary(&self) -> &Dictionary {
        &self.dictionary
    }
}

/// A very low-level reader of OTLP-MMAP files.
pub struct OtlpMmapReader {
    header: MmapHeader,
    events: RingBufferReader<Event>,
    spans: RingBufferReader<SpanEvent>,
    metrics: RingBufferReader<Measurement>,
    dictionary: OtlpDictionary,
    start_time: u64,
}

impl OtlpMmapReader {
    /// Constructs a new OTLP-MMAP File handler at the given location.
    pub fn new(path: &Path) -> Result<OtlpMmapReader, Error> {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let header = MmapHeader::new(&f)?;
        header.check_version()?;
        let start_time = header.start_time();
        // This is the order of blocks in the file.
        // We use this to load separate MMap instances for the various sections.
        let event_start = header.events_offset();
        let span_start = header.spans_offset();
        let measurement_start = header.measurements_offset();
        let dictionary_start = header.dictionary_offset();
        // SAFETY: This MmapMut operation is unsafe because `map_mut` can cause
        // undefined behavior if the file descriptor is invalid or if the offset
        // and length specify an invalid memory region.
        // We rely on the header being appropriately sized and dividing areas safely in the mmap
        // for further calls. The "check_version" call is our attempt to ensure this is true.
        let (events, spans, metrics) = unsafe {
            let events = {
                let event_area = MmapOptions::new()
                    .len((span_start - event_start) as usize)
                    .offset(event_start as u64)
                    .map_mut(&f)?;
                RingBufferReader::<Event>::new(event_area, 0)?
            };
            let spans = {
                let span_area = MmapOptions::new()
                    .len((measurement_start - span_start) as usize)
                    .offset(span_start as u64)
                    .map_mut(&f)?;
                RingBufferReader::<SpanEvent>::new(span_area, 0)?
            };
            let metrics = {
                let measurement_area = MmapOptions::new()
                    .len((dictionary_start - measurement_start) as usize)
                    .offset(measurement_start as u64)
                    .map_mut(&f)?;
                RingBufferReader::<Measurement>::new(measurement_area, 0)?
            };
            (events, spans, metrics)
        };
        // Dictionary may need to remap itself.
        let dictionary =
            OtlpDictionary::new(Dictionary::try_new(f, dictionary_start as u64, None)?);

        Ok(OtlpMmapReader {
            header,
            events,
            spans,
            metrics,
            dictionary,
            start_time,
        })
    }

    /// Ring of events coming in.
    pub fn events(&self) -> &RingBufferReader<Event> {
        &self.events
    }
    /// Ring of span events coming in.
    pub fn spans(&self) -> &RingBufferReader<SpanEvent> {
        &self.spans
    }
    /// Ring of measurements coming in.
    pub fn metrics(&self) -> &RingBufferReader<Measurement> {
        &self.metrics
    }
    /// Dictionary for looking up things.
    pub fn dictionary(&self) -> &OtlpDictionary {
        &self.dictionary
    }

    /// Returns true if we detect the file has changed behind us.
    pub fn has_file_changed(&self) -> bool {
        self.start_time != self.header.start_time()
    }

    /// The start time of the MMAP file in nanoseconds since epoch.
    pub fn start_time(&self) -> u64 {
        self.start_time
    }
}

#[cfg(test)]
mod tests {
    use crate::{Error, OtlpMmapReader, OtlpMmapWriter};
    use otlp_mmap_protocol::{
        AnyValue, Event, InstrumentationScope, KeyValueRef, Resource, any_value::Value,
    };
    use tempfile::NamedTempFile;

    #[test]
    fn test_simple_write_then_read() -> Result<(), Error> {
        let file = NamedTempFile::new()?;
        let config = crate::OtlpMmapConfig::default();
        let writer = OtlpMmapWriter::new(file.path(), &config)?;
        let event_name_ref = writer.dictionary.try_write_string("event")?;
        let scope_name_ref = writer.dictionary.try_write_string("scope")?;
        let scope_version_ref = writer.dictionary.try_write_string("1.0")?;
        let key_ref = writer.dictionary.try_write_string("key")?;
        let resource_schema_ref = writer
            .dictionary
            .try_write_string("https://opentelemetry.io/schemas/1.26.0")?;
        let scope_schema_ref = writer
            .dictionary
            .try_write_string("https://opentelemetry.io/schemas/1.27.0")?;
        let resource_ref = writer.dictionary.try_write(&Resource {
            attributes: vec![KeyValueRef {
                key_ref,
                value: Some(AnyValue {
                    value: Some(Value::StringValue("value".to_string())),
                }),
            }],
            dropped_attributes_count: 0,
            entity_refs: vec![],
            schema_url_ref: resource_schema_ref,
        })?;
        let scope_ref = writer.dictionary.try_write(&InstrumentationScope {
            name_ref: scope_name_ref,
            version_ref: scope_version_ref,
            attributes: vec![],
            dropped_attributes_count: 0,
            resource_ref,
            schema_url_ref: scope_schema_ref,
        })?;
        writer.events.try_write(&Event {
            event_name_ref,
            scope_ref,
            time_unix_nano: 1,
            observed_time_unix_nano: 2,
            severity_number: 0,
            severity_text: "SEVERE".to_string(),
            body: None,
            span_context: None,
            attributes: vec![],
            dropped_attributes_count: 1,
        })?;
        // Now try to read the file.
        let reader = OtlpMmapReader::new(file.path())?;
        let read_resource = reader
            .dictionary
            .try_lookup_resource_with_schema(resource_ref)?;
        assert_eq!(
            read_resource.schema_url,
            "https://opentelemetry.io/schemas/1.26.0"
        );
        assert_eq!(read_resource.resource.attributes.len(), 1);
        let attr = read_resource
            .resource
            .attributes
            .first()
            .expect("Failed to return attribute");
        assert_eq!(attr.key, "key");
        assert_eq!(read_resource.resource.dropped_attributes_count, 0);

        let read_scope = reader.dictionary.try_lookup_scope(scope_ref)?;
        assert_eq!(
            read_scope.schema_url,
            "https://opentelemetry.io/schemas/1.27.0"
        );

        // Now read an event.
        let event = reader.events.try_read()?.expect("Failed to read an event");
        assert_eq!(event.event_name_ref, event_name_ref);
        assert_eq!(event.time_unix_nano, 1);
        assert_eq!(event.observed_time_unix_nano, 2);
        assert_eq!(event.dropped_attributes_count, 1);

        Ok(())
    }
}
