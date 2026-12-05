//! Multi-Producer, single-consumer ring buffer.
//!
//! A RingBuffer is the heart of the OTLP-MMAP implementation.
//! This package provides everything we need to read, efficiently, from a RingBuffer.
//!
//! A RingBuffer is structured as follows:
//! | Header | Availability Array | Buffer1 | ... | BufferN |
//!
//! More than one process is expected to mount a file containing the ring buffer, and
//! communication between processes MUST be done via atomic memory operations (e.g. CAS).
//!
//! This ringbuffer is designed to allow multi-producer, single-consumer.
//! The header contains information about the position of the single reader, in
//! addition to the *maximum taken* buffers for writing. When a producer is finished
//! writing to a buffer, it will update the availability array with a given flag.
//! Reader MUST check the availability array to ensure a buffer is complete before reading.

use crate::Error;
use memmap2::MmapMut;
use std::{
    cell::UnsafeCell,
    marker::PhantomData,
    ops::{Deref, DerefMut},
    sync::atomic::{AtomicI32, AtomicI64, Ordering},
};

// TODO - make this typed?

/// Reads typed messages from a ring buffer.
pub struct RingBufferReader<T> {
    ring: RingBuffer,
    _phantom: PhantomData<T>,
}

impl<T: prost::Message + Default> RingBufferReader<T> {
    /// Constructs a new reader of ring buffers.
    pub fn new(data: MmapMut, offset: usize) -> Result<RingBufferReader<T>, Error> {
        Ok(Self {
            ring: RingBuffer::new(data, offset)?,
            _phantom: PhantomData,
        })
    }

    /// Attempts to read a message from a ringbuffer.
    ///
    /// Returns None if the ringbuffer is empty or otherwise unavailable.
    pub fn try_read(&self) -> Result<Option<T>, Error> {
        self.ring.try_read()
    }
}

/// Writes typed messages to a ring buffer.
pub struct RingBufferWriter<T> {
    ring: RingBuffer,
    _phantom: PhantomData<T>,
}

/// Writes types messages to a ring buffer.
impl<T: prost::Message + std::fmt::Debug> RingBufferWriter<T> {
    /// Constructs a new writer of ring buffers.
    pub fn new(
        data: MmapMut,
        offset: usize,
        buffer_size: usize,
        num_buffers: usize,
    ) -> Result<RingBufferWriter<T>, Error> {
        Ok(Self {
            ring: RingBuffer::new_for_write(data, offset, buffer_size, num_buffers)?,
            _phantom: PhantomData,
        })
    }

    /// Attempts to write a message to a ringbuffer.
    ///
    /// Returns false if the ringbuffer is full or otherwise unavailable.
    pub fn try_write(&self, msg: &T) -> Result<bool, Error> {
        self.ring.try_write(msg)
    }
}

/// A mmap ringbuffer implementation.
///
/// Note: This is currently designed to only allow ONE consumer
///       but multiple prodcuers.
struct RingBuffer {
    /// The mmap data
    data: UnsafeCell<MmapMut>,
    /// The offset into the mmap data where the ringbuffer starts.
    offset: usize,
    /// Efficient mechanism to convert a message index into
    /// an availability flag.  Effectively - size.ilog2()
    shift: u32,
    /// Mask used for bitwise AND to calculate the ring buffer index.
    /// This is `num_buffers - 1`.
    mask: i64,
}

// SAFETY: RingBuffer contains an `UnsafeCell<MmapMut>`.
// The `Send` implementation is sound because the `MmapMut` itself is `Send`,
// and all accesses to the inner `MmapMut` through the `UnsafeCell` are protected
// by atomic operations (`AtomicI64`, `AtomicI32`) or logical partitioning of the
// memory by the ring buffer's design, preventing data races when moved to another thread.
unsafe impl Send for RingBuffer {}
// SAFETY: RingBuffer contains an `UnsafeCell<MmapMut>`.
// The `Sync` implementation is sound because the `MmapMut` itself is `Sync`,
// and all accesses to the inner `MmapMut` through the `UnsafeCell` are protected
// by atomic operations (`AtomicI64`, `AtomicI32`) or logical partitioning of the
// memory by the ring buffer's design, preventing data races when shared across threads.
unsafe impl Sync for RingBuffer {}

impl RingBuffer {
    /// Calculates the required byte length for a ring buffer starting at `offset`.
    fn required_bytes(
        offset: usize,
        num_buffers: usize,
        buffer_size: usize,
    ) -> Result<usize, Error> {
        let avail_size = num_buffers.checked_mul(4).ok_or_else(|| {
            Error::InvalidConfiguration("ring buffer availability array size overflow".to_string())
        })?;
        let data_size = num_buffers.checked_mul(buffer_size).ok_or_else(|| {
            Error::InvalidConfiguration("ring buffer data size overflow".to_string())
        })?;
        offset
            .checked_add(32)
            .and_then(|v| v.checked_add(avail_size))
            .and_then(|v| v.checked_add(data_size))
            .ok_or_else(|| {
                Error::InvalidConfiguration("ring buffer total size overflow".to_string())
            })
    }

    /// Constructs a new ring buffer on an mmap at the offset.
    fn new(data: MmapMut, offset: usize) -> Result<RingBuffer, Error> {
        let header_end = offset.checked_add(32).ok_or_else(|| {
            Error::InvalidConfiguration("ring buffer offset overflow".to_string())
        })?;
        if header_end > data.len() {
            return Err(Error::InvalidConfiguration(format!(
                "mmap size {} is too small for ring buffer header at offset {}",
                data.len(),
                offset
            )));
        }
        // SAFETY: We verified `offset + 32 <= data.len()` above.
        // The memory region at `offset` MUST contain an initialized `RingBufferHeader`
        // (e.g. via `new_for_write`, guarded by the file header version check).
        let hdr = unsafe { &*(data.as_ref().as_ptr().add(offset) as *const RingBufferHeader) };
        if hdr.num_buffers <= 0 || (hdr.num_buffers & (hdr.num_buffers - 1)) != 0 {
            return Err(Error::InvalidConfiguration(format!(
                "num_buffers must be a power of two, found {}",
                hdr.num_buffers
            )));
        }
        if hdr.buffer_size <= 0 {
            return Err(Error::InvalidConfiguration(format!(
                "buffer_size must be positive, found {}",
                hdr.buffer_size
            )));
        }
        let required =
            Self::required_bytes(offset, hdr.num_buffers as usize, hdr.buffer_size as usize)?;
        if required > data.len() {
            return Err(Error::InvalidConfiguration(format!(
                "mmap size {} is smaller than required ring buffer size {}",
                data.len(),
                required
            )));
        }
        Ok(RingBuffer {
            data: UnsafeCell::new(data),
            offset,
            shift: (hdr.num_buffers as u32).ilog2(),
            mask: hdr.num_buffers - 1,
        })
    }

    /// Constructs a new ring buffer, but sets the header values for it as well.
    fn new_for_write(
        mut data: MmapMut,
        offset: usize,
        buffer_size: usize,
        num_buffers: usize,
    ) -> Result<RingBuffer, Error> {
        if num_buffers == 0 || (num_buffers & (num_buffers - 1)) != 0 {
            return Err(Error::InvalidConfiguration(format!(
                "num_buffers must be a power of two, found {}",
                num_buffers
            )));
        }
        if buffer_size == 0 {
            return Err(Error::InvalidConfiguration(
                "buffer_size must be greater than 0".to_string(),
            ));
        }
        let required = Self::required_bytes(offset, num_buffers, buffer_size)?;
        if required > data.len() {
            return Err(Error::InvalidConfiguration(format!(
                "mmap size {} is smaller than required ring buffer size {}",
                data.len(),
                required
            )));
        }
        // SAFETY: We validated that `offset + 32 + 4 * num_buffers + num_buffers * buffer_size <= data.len()`
        // above, and `data` is exclusively owned (`mut MmapMut`) during initialization.
        unsafe {
            // Set header for RingBuffer
            let num_buffers_ptr = data.as_mut_ptr().add(offset) as *mut i64;
            *num_buffers_ptr = num_buffers as i64;
            let buffer_size_ptr = data.as_mut_ptr().add(offset + 8) as *mut i64;
            *buffer_size_ptr = buffer_size as i64;
            let read_position_ptr = data.as_mut_ptr().add(offset + 16) as *mut i64;
            *read_position_ptr = -1;
            let write_position_ptr = data.as_mut_ptr().add(offset + 24) as *mut i64;
            *write_position_ptr = -1;
            // Set availability array to -1.
            for i in 0..num_buffers {
                // Offset is overall offset + HEADER + offset into availability array.
                let av_offset = offset + 32 + i * 4;
                let av_ptr = data.as_mut_ptr().add(av_offset) as *mut i32;
                *av_ptr = -1;
            }
        }
        Self::new(data, offset)
    }

    /// Attempts to read a protobuf meesage from the ringbuffer.
    fn try_read<T: prost::Message + std::default::Default>(&self) -> Result<Option<T>, Error> {
        if let Some(idx) = self.try_obtain_read_idx() {
            let result = Ok(Some(T::decode_length_delimited(self.entry(idx).deref())?));
            // Bump reader position to mark we've read this value.
            self.header().reader_index.store(idx, Ordering::Release);
            result
        } else {
            Ok(None)
        }
    }

    /// Attempts to write a protobuf message to the ringbuffer.
    fn try_write<T: prost::Message + std::fmt::Debug>(&self, msg: &T) -> Result<bool, Error> {
        let encoded_len = msg.encoded_len();
        let required = prost::length_delimiter_len(encoded_len) + encoded_len;
        let capacity = self.header().buffer_size as usize;
        if required > capacity {
            return Err(Error::MessageTooLarge { required, capacity });
        }
        if let Some(idx) = self.try_obtain_write_idx() {
            msg.encode_length_delimited(&mut self.entry_mut(idx).deref_mut())?;
            self.set_read_available(idx);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Checks to see if we can read the next available buffer.
    ///
    /// Note: This will perform TWO atomic operations, one to get current position
    ///       an a second to confirm buffer availability.
    fn try_obtain_read_idx(&self) -> Option<i64> {
        let next = self.header().reader_index.load(Ordering::Acquire) + 1;
        if self.is_read_available(next) {
            Some(next)
        } else {
            None
        }
    }

    /// Attempts to obtain a write index or None, if buffer is full.
    fn try_obtain_write_idx(&self) -> Option<i64> {
        let current = self.header().writer_index.load(Ordering::Acquire);
        let reader = self.header().reader_index.load(Ordering::Acquire);
        let num_buffers = self.header().num_buffers;
        let has_capacity = (current + 1 - num_buffers) < reader;
        if has_capacity
            && self
                .header()
                .writer_index
                .compare_exchange(current, current + 1, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
        {
            Some(current + 1)
        } else {
            None
        }
    }

    /// The ring buffer header (with atomic access).
    fn header(&self) -> &RingBufferHeader {
        // SAFETY: This relies on the invariant that the `MmapMut` in `self.data` is initialized and the
        // memory region at `self.offset` contains a valid `RingBufferHeader`.
        // This is guaranteed by `RingBuffer::new` or `RingBuffer::new_for_write`.
        // RingBuffferHeader is `repr(C)` to account for the layout.
        unsafe {
            &*((*self.data.get()).as_ref().as_ptr().add(self.offset) as *const RingBufferHeader)
        }
    }
    /// The availability array for ring buffer entries.
    fn availability_array(&self) -> &[AtomicI32] {
        // SAFETY: This block creates a slice of `AtomicI32` from a raw pointer.
        // 1. `start_ptr`: Is calculated from a valid `MmapMut` pointer (`*self.data.get()`)
        //    and `self.availability_array_offset()`, ensuring it points within the mapped region.
        //    The memory is page-aligned, which satisfies `AtomicI32`'s alignment requirements.
        // 2. `num_buffers`: This length is obtained from the `RingBufferHeader`, which is
        //    initialized by `RingBuffer::new_for_write`, guaranteeing a correct length.
        // 3. Validity for reads: The memory region is part of the `MmapMut` and is guaranteed
        //    to be valid for reads. `RingBuffer::new_for_write` initializes this region with `i32` values,
        //    which are then accessed as `AtomicI32`, ensuring each element is a valid `AtomicI32`.
        // 4. No overlap: This array occupies a distinct, non-overlapping section of the `MmapMut`.
        unsafe {
            let start_ptr = (*self.data.get())
                .as_ref()
                .as_ptr()
                .add(self.availability_array_offset())
                .cast::<AtomicI32>();
            std::slice::from_raw_parts(start_ptr, self.header().num_buffers as usize)
        }
    }
    /// The number of bytes this ring buffer will take.
    #[allow(dead_code)]
    fn byte_size(&self) -> usize {
        // Header + Availability Array + Ring Buffer
        self.first_buffer_offset()
            + (self.header().num_buffers * self.header().buffer_size) as usize
    }

    fn availability_array_offset(&self) -> usize {
        self.offset + 32
    }

    fn first_buffer_offset(&self) -> usize {
        self.offset + 32 + (4 * self.header().num_buffers) as usize
    }

    fn ring_buffer_index(&self, idx: i64) -> usize {
        (idx & self.mask) as usize
    }

    /// Checks whether a given ring buffer is available to read.
    /// Note: This uses an atomic operation.
    fn is_read_available(&self, idx: i64) -> bool {
        let flag = ((idx as u64) >> self.shift) as i32;
        let ring_index = self.ring_buffer_index(idx);
        self.availability_array()[ring_index].load(Ordering::Acquire) == flag
    }

    /// Marks a buffer as available to read.
    fn set_read_available(&self, idx: i64) {
        let ring_index = self.ring_buffer_index(idx);
        let flag = ((idx as u64) >> self.shift) as i32;
        self.availability_array()[ring_index].store(flag, Ordering::Release);
    }

    /// Returns a ring buffer entry that we can use as a byte slice.
    fn entry<'a>(&'a self, idx: i64) -> RingBufferEntry<'a> {
        let offset_to_ring = self.first_buffer_offset();
        let ring_index = self.ring_buffer_index(idx);
        let start_byte_idx = offset_to_ring + (ring_index * (self.header().buffer_size as usize));
        let end_byte_idx = start_byte_idx + (self.header().buffer_size as usize);
        //
        // SAFETY: We have used atomic integers to lock this PORTION of memory safely away for the lifetime of this reference.
        // The availability aray ensures that at the point this method is called for a given `idx`, that specific memory region
        // corresponding to `idx` is logically reserved for reading and is not subject to concurrent mutable access by `entry_mut`.
        let data = unsafe { &*self.data.get() };
        RingBufferEntry {
            data,
            start_offset: start_byte_idx,
            end_offset: end_byte_idx,
        }
    }

    /// Returns a mutable entry for writing.
    fn entry_mut<'a>(&'a self, idx: i64) -> RingBufferEntryMut<'a> {
        let offset_to_ring = self.first_buffer_offset();
        let ring_index = self.ring_buffer_index(idx);
        let start_byte_idx = offset_to_ring + (ring_index * (self.header().buffer_size as usize));
        let end_byte_idx = start_byte_idx + (self.header().buffer_size as usize);
        // We have used atomic integers to lock this PORTION of memory safely away for the lifetime of this reference.
        // SAFETY: We have used atomic integers to lock this PORTION of memory safely away for the lifetime of this reference.
        // The availability aray ensures that at the point this method is called for a given `idx`, that specific memory region
        // corresponding to `idx` is logically reserved for writing and is not subject to concurrent read access by `entry`.
        let data = unsafe { &mut *self.data.get() };
        RingBufferEntryMut {
            data,
            start_offset: start_byte_idx,
            end_offset: end_byte_idx,
        }
    }
}

struct RingBufferEntry<'a> {
    data: &'a MmapMut,
    start_offset: usize,
    end_offset: usize,
}
impl<'a> Deref for RingBufferEntry<'a> {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.data[self.start_offset..self.end_offset]
    }
}

struct RingBufferEntryMut<'a> {
    data: &'a mut MmapMut,
    start_offset: usize,
    end_offset: usize,
}

impl<'a> Deref for RingBufferEntryMut<'a> {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.data[self.start_offset..self.end_offset]
    }
}

impl<'a> DerefMut for RingBufferEntryMut<'a> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.data[self.start_offset..self.end_offset]
    }
}

/// This first 32 bytes of any ringbuffer in OTLP-MMAP has this format.
/// We use this struct to "reinterpret_cast" and use memory safe primitives for access.
#[repr(C)]
struct RingBufferHeader {
    /// Number of buffers in the ring.
    num_buffers: i64,
    /// Size (in bytes) of each buffer
    buffer_size: i64,
    /// Number of events that have been read.
    reader_index: AtomicI64,
    /// Number of events claimed by writers.
    writer_index: AtomicI64,
}

#[cfg(test)]
mod test {
    use crate::ringbuffer::RingBuffer;
    use memmap2::MmapOptions;
    use std::fs::OpenOptions;
    use std::sync::atomic::Ordering;

    /// A helper to create a RingBuffer for testing with a specific state.
    struct TestRingBuffer {
        // Keep file alive for the duration of the test
        _file: tempfile::NamedTempFile,
        pub buffer: RingBuffer,
    }

    #[derive(Clone, Copy)]
    struct TestRingBufferOptions {
        num_buffers: usize,
        buffer_size: usize,
        reader_idx: i64,
        writer_idx: i64,
    }
    impl Default for TestRingBufferOptions {
        fn default() -> Self {
            Self {
                num_buffers: 8,
                buffer_size: 64,
                reader_idx: -1,
                writer_idx: -1,
            }
        }
    }

    impl TestRingBuffer {
        fn new(opts: TestRingBufferOptions) -> TestRingBuffer {
            let file =
                tempfile::NamedTempFile::new().expect("Failed to create temp file for testing");
            let f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(file.path())
                .expect("Failed to open temp file for testing");
            // Calculate required size. Header + availability array + buffers
            let header_size = 32;
            let availability_array_size = opts.num_buffers * 4;
            let buffers_size = opts.num_buffers * opts.buffer_size;
            let total_size = header_size + availability_array_size + buffers_size;
            f.set_len(total_size as u64)
                .expect("Failed to set file length for testing");
            let data = unsafe {
                MmapOptions::new()
                    .map_mut(&f)
                    .expect("Failed to create mmap for testing")
            };

            let buffer = RingBuffer::new_for_write(data, 0, opts.buffer_size, opts.num_buffers)
                .expect("Failed to create ring buffer for testing");
            buffer
                .header()
                .reader_index
                .store(opts.reader_idx, Ordering::SeqCst);
            buffer
                .header()
                .writer_index
                .store(opts.writer_idx, Ordering::SeqCst);

            TestRingBuffer {
                _file: file,
                buffer,
            }
        }
    }

    #[test]
    fn test_ring_buffer_index() {
        let test_buffer = TestRingBuffer::new(TestRingBufferOptions::default());
        let ring = &test_buffer.buffer;

        assert_eq!(ring.ring_buffer_index(0), 0);
        assert_eq!(ring.ring_buffer_index(7), 7);
        assert_eq!(ring.ring_buffer_index(8), 0, "should wrap around");
        assert_eq!(ring.ring_buffer_index(15), 7, "should wrap around");
    }

    #[test]
    fn test_is_and_set_read_available() {
        // The number of buffers must be a power of two for the shift logic to be correct.
        let test_buffer = TestRingBuffer::new(TestRingBufferOptions::default());
        let ring = &test_buffer.buffer;
        assert_eq!(ring.shift, 3);

        let idx = 10; // ring index 2
        let flag = (idx as u32 >> ring.shift) as i32; // 10 >> 3 = 1
        assert_eq!(flag, 1);

        assert!(
            !ring.is_read_available(idx),
            "should not be available initially"
        );
        ring.set_read_available(idx);
        assert!(ring.is_read_available(idx), "should be available after set");

        // Check another index that maps to the same ring slot but needs a different flag
        let idx2 = idx + (1 << ring.shift); // 10 + 8 = 18, ring index 2
        let flag2 = (idx2 as u32 >> ring.shift) as i32; // 18 >> 3 = 2
        assert_eq!(flag2, 2);
        assert!(
            !ring.is_read_available(idx2),
            "should not be available, as flag is different"
        );
    }

    #[test]
    fn test_try_obtain_write_idx() {
        // Buffer with space
        let test_buffer_space = TestRingBuffer::new(TestRingBufferOptions {
            writer_idx: 4,
            ..Default::default()
        });
        let ring_space = &test_buffer_space.buffer;
        assert_eq!(ring_space.try_obtain_write_idx(), Some(5));
        assert_eq!(ring_space.header().writer_index.load(Ordering::SeqCst), 5);

        // Buffer full condition
        // Writer is at 7, reader is at 0. `has_capacity` is `(7 + 1 - 8) < 0` which is `0 < 0` -> false.
        // So the buffer is considered full when writer_index == reader_index + num_buffers - 1
        let test_buffer_full = TestRingBuffer::new(TestRingBufferOptions {
            writer_idx: 7,
            reader_idx: 0,
            ..Default::default()
        });
        let ring_full = &test_buffer_full.buffer;
        assert_eq!(
            ring_full.try_obtain_write_idx(),
            None,
            "buffer should be full"
        );
    }

    #[test]
    fn test_try_obtain_read_idx() {
        // Happy path
        let test_buffer_happy = TestRingBuffer::new(TestRingBufferOptions {
            reader_idx: 4,
            writer_idx: 5,
            ..Default::default()
        });
        let ring_happy = &test_buffer_happy.buffer;
        ring_happy.set_read_available(5);
        assert_eq!(ring_happy.try_obtain_read_idx(), Some(5));

        // Empty (reader has caught up to writer)
        let test_buffer_empty = TestRingBuffer::new(TestRingBufferOptions {
            reader_idx: 4,
            writer_idx: 4,
            ..Default::default()
        });
        let ring_empty = &test_buffer_empty.buffer;
        assert_eq!(ring_empty.try_obtain_read_idx(), None);

        // Not yet available
        let test_buffer_not_ready = TestRingBuffer::new(TestRingBufferOptions {
            reader_idx: 4,
            writer_idx: 5,
            ..Default::default()
        });
        let ring_not_ready = &test_buffer_not_ready.buffer;
        // writer is at 5, but `set_read_available(5)` has not been called
        assert!(!ring_not_ready.is_read_available(5));
        assert_eq!(ring_not_ready.try_obtain_read_idx(), None);
    }

    #[test]
    fn test_write_then_read_wraparound() -> Result<(), crate::Error> {
        use otlp_mmap_protocol::{AnyValue, any_value::Value};

        let test_buffer = TestRingBuffer::new(TestRingBufferOptions {
            num_buffers: 8,
            buffer_size: 64,
            ..Default::default()
        });
        let ring = &test_buffer.buffer;

        // Write and read 1000 messages across an 8-slot ring buffer to exercise wraparound.
        for i in 0..1000 {
            let msg = AnyValue {
                value: Some(Value::StringValue(format!("msg-{i}"))),
            };
            assert!(ring.try_write(&msg)?);
            let read_back: AnyValue = ring.try_read()?.expect("expected written message");
            assert_eq!(read_back, msg);
        }
        assert!(ring.try_read::<AnyValue>()?.is_none());
        Ok(())
    }

    #[test]
    fn test_mpsc_concurrent_writers_and_reader() -> Result<(), crate::Error> {
        use otlp_mmap_protocol::{AnyValue, any_value::Value};
        use std::collections::HashSet;

        let test_buffer = TestRingBuffer::new(TestRingBufferOptions {
            num_buffers: 16,
            buffer_size: 64,
            ..Default::default()
        });
        let ring = &test_buffer.buffer;
        let num_producers = 4usize;
        let per_producer = 250usize;
        let total = num_producers * per_producer;

        let received = std::thread::scope(|s| {
            for p in 0..num_producers {
                s.spawn(move || {
                    for i in 0..per_producer {
                        let msg = AnyValue {
                            value: Some(Value::IntValue((p * per_producer + i) as i64)),
                        };
                        while !ring.try_write(&msg).expect("write failed") {
                            std::thread::yield_now();
                        }
                    }
                });
            }

            let consumer = s.spawn(move || {
                let mut seen = HashSet::with_capacity(total);
                while seen.len() < total {
                    if let Some(val) = ring.try_read::<AnyValue>().expect("read failed") {
                        match val.value {
                            Some(Value::IntValue(v)) => {
                                assert!(seen.insert(v), "duplicate value {v}");
                            }
                            other => panic!("unexpected value: {other:?}"),
                        }
                    } else {
                        std::thread::yield_now();
                    }
                }
                seen
            });

            consumer.join().expect("consumer panicked")
        });

        assert_eq!(received.len(), total);
        for expected in 0..total as i64 {
            assert!(received.contains(&expected), "missing {expected}");
        }
        Ok(())
    }

    #[test]
    fn test_oversized_message_does_not_wedge_ringbuffer() -> Result<(), crate::Error> {
        use otlp_mmap_protocol::{AnyValue, any_value::Value};

        let test_buffer = TestRingBuffer::new(TestRingBufferOptions {
            num_buffers: 4,
            buffer_size: 16,
            ..Default::default()
        });
        let ring = &test_buffer.buffer;

        let oversized = AnyValue {
            value: Some(Value::StringValue("x".repeat(64))),
        };
        let err = ring.try_write(&oversized);
        assert!(matches!(err, Err(crate::Error::MessageTooLarge { .. })));

        // Ring buffer must still accept and read subsequent valid messages cleanly.
        let small = AnyValue {
            value: Some(Value::StringValue("ok".to_string())),
        };
        assert!(ring.try_write(&small)?);
        let read_back: AnyValue = ring.try_read()?.expect("expected small message");
        assert_eq!(read_back, small);
        Ok(())
    }

    #[test]
    fn test_invalid_configuration_and_bounds() {
        let file = tempfile::NamedTempFile::new().expect("temp file");
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(file.path())
            .expect("open");
        f.set_len(64).expect("set_len");

        // Non-power-of-two num_buffers
        let mmap = unsafe { MmapOptions::new().map_mut(&f).expect("mmap") };
        assert!(matches!(
            RingBuffer::new_for_write(mmap, 0, 16, 3),
            Err(crate::Error::InvalidConfiguration(_))
        ));

        // Zero buffer_size
        let mmap = unsafe { MmapOptions::new().map_mut(&f).expect("mmap") };
        assert!(matches!(
            RingBuffer::new_for_write(mmap, 0, 0, 4),
            Err(crate::Error::InvalidConfiguration(_))
        ));

        // Mmap too small for requested num_buffers * buffer_size
        let mmap = unsafe { MmapOptions::new().map_mut(&f).expect("mmap") };
        assert!(matches!(
            RingBuffer::new_for_write(mmap, 0, 64, 8),
            Err(crate::Error::InvalidConfiguration(_))
        ));
    }
}
