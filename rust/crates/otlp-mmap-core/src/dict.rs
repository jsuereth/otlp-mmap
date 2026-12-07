#![deny(unsafe_code)]

use crate::dict_codec::{
    AttributeSetEntry, DictEntry, DictEntryKind, MetricRefEntry, ResourceEntry, ScopeEntry,
    decode_attribute_set_payload, decode_metric_ref_payload, decode_resource_payload,
    decode_scope_payload, encode_attribute_set_entry, encode_metric_ref_entry,
    encode_resource_entry, encode_scope_entry, encode_string_entry,
};
use crate::error::{DictError, ProtocolError};
use crate::layout::{DICT_FIRST_ENTRY_OFFSET, DICT_HEADER_SIZE, align_up_u64};
use crate::shm::{ShmMapping, ShmReadOnlyMapping};
use ahash::AHashMap;
use parking_lot::{Mutex, RwLock};
use std::fs::File;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};

// Dictionary header offsets relative to `dict_offset` (64 B total)
const DICT_END_OFF: usize = 0;
const DICT_NUM_ENTRIES_OFF: usize = 8;
const DICT_CAPACITY_OFF: usize = 16;
const DICT_WRITE_LOCK_OFF: usize = 24;

const LOCK_UNLOCKED: u32 = 0;
const LOCK_LOCKED: u32 = 1;

// ============================================================================
// Two-Tier Immutable Reader Cache (ADR-004):
//   L1: Direct-mapped wait-free OnceLock<(u32, Arc<T>)> (~20 ns, 0 allocs)
//   L2: 16 cache-line-aligned RwLock<AHashMap<u32, Arc<T>>> shards (cap 65,536/shard)
// ============================================================================

const L2_SHARDS: usize = 16;
const L2_SHARD_CAP: usize = 65_536;

type L1Slot<T> = OnceLock<(u32, Arc<T>)>;

/// Power-of-two direct-mapped wait-free L1 cache.
struct DirectL1Cache<T, const N: usize> {
    slots: Box<[L1Slot<T>]>,
}

impl<T, const N: usize> DirectL1Cache<T, N> {
    fn new() -> Self {
        let mut v = Vec::with_capacity(N);
        for _ in 0..N {
            v.push(OnceLock::new());
        }
        Self {
            slots: v.into_boxed_slice(),
        }
    }

    #[inline]
    fn slot_index(dict_ref: u32) -> usize {
        // Refs are 8-byte aligned (>= 64); shift right by 3 and mix with Fibonacci multiplier.
        let shifted = (dict_ref >> 3) as usize;
        (shifted.wrapping_mul(0x9E37_79B9) >> 16) & (N - 1)
    }

    #[inline]
    fn get(&self, dict_ref: u32) -> Option<&Arc<T>> {
        let idx = Self::slot_index(dict_ref);
        let entry = self.slots[idx].get()?;
        if entry.0 == dict_ref {
            Some(&entry.1)
        } else {
            None
        }
    }

    #[inline]
    fn insert_if_empty(&self, dict_ref: u32, val: Arc<T>) {
        let idx = Self::slot_index(dict_ref);
        let _ = self.slots[idx].set((dict_ref, val));
    }
}

#[repr(align(64))]
struct CacheShard<T> {
    map: RwLock<AHashMap<u32, Arc<T>>>,
}

struct TwoTierCache<T, const L1_SIZE: usize> {
    l1: DirectL1Cache<T, L1_SIZE>,
    l2: [CacheShard<T>; L2_SHARDS],
}

impl<T, const L1_SIZE: usize> TwoTierCache<T, L1_SIZE> {
    fn new() -> Self {
        Self {
            l1: DirectL1Cache::new(),
            l2: std::array::from_fn(|_| CacheShard {
                map: RwLock::new(AHashMap::new()),
            }),
        }
    }

    #[inline]
    fn shard_idx(dict_ref: u32) -> usize {
        ((dict_ref >> 3) as usize) & (L2_SHARDS - 1)
    }

    #[inline]
    fn get_arc(&self, dict_ref: u32) -> Option<Arc<T>> {
        if let Some(arc) = self.l1.get(dict_ref) {
            return Some(Arc::clone(arc));
        }
        let shard = &self.l2[Self::shard_idx(dict_ref)];
        let guard = shard.map.read();
        guard.get(&dict_ref).cloned()
    }

    #[inline]
    fn get_ref_l1(&self, dict_ref: u32) -> Option<&Arc<T>> {
        self.l1.get(dict_ref)
    }

    fn insert(&self, dict_ref: u32, val: Arc<T>) -> Arc<T> {
        self.l1.insert_if_empty(dict_ref, Arc::clone(&val));
        let shard = &self.l2[Self::shard_idx(dict_ref)];
        let mut guard = shard.map.write();
        if let Some(existing) = guard.get(&dict_ref) {
            return Arc::clone(existing);
        }
        if guard.len() < L2_SHARD_CAP {
            guard.insert(dict_ref, Arc::clone(&val));
        }
        val
    }
}

// ============================================================================
// Dictionary v2 Writer (Producer side)
// ============================================================================

/// Initializes the `64 B` Dictionary v2 header at `dict_offset`.
pub fn init_dict_header(shm: &ShmMapping, dict_offset: usize, initial_capacity: u64) {
    shm.atomic_u64(dict_offset + DICT_END_OFF)
        .store(DICT_FIRST_ENTRY_OFFSET, Ordering::Release);
    shm.atomic_u64(dict_offset + DICT_NUM_ENTRIES_OFF)
        .store(0, Ordering::Release);
    shm.atomic_u64(dict_offset + DICT_CAPACITY_OFF)
        .store(initial_capacity, Ordering::Release);
    shm.atomic_u32(dict_offset + DICT_WRITE_LOCK_OFF)
        .store(LOCK_UNLOCKED, Ordering::Release);
}

/// Thread-safe, growable Dictionary v2 writer with local deduplication caches.
pub struct DictionaryWriter {
    file: File,
    dict_offset: u64,
    max_dict_bytes: u64,
    mapping: RwLock<ShmMapping>,
    string_cache: Mutex<AHashMap<String, u32>>,
}

impl DictionaryWriter {
    pub fn new(
        file: File,
        dict_offset: u64,
        initial_capacity: u64,
        max_dict_bytes: u64,
    ) -> Result<Self, DictError> {
        let total_len = (dict_offset + initial_capacity) as usize;
        let mapping = ShmMapping::map_mut_range(&file, 0, total_len)
            .map_err(|e| DictError::Io(e.to_string()))?;
        Ok(Self {
            file,
            dict_offset,
            max_dict_bytes,
            mapping: RwLock::new(mapping),
            string_cache: Mutex::new(AHashMap::with_capacity(256)),
        })
    }

    /// Interns a UTF-8 string (`entry_kind = 1`). Returns `0` for the empty string `""`.
    pub fn intern_string(&self, s: &str) -> Result<u32, DictError> {
        if s.is_empty() {
            return Ok(0);
        }
        {
            let cache = self.string_cache.lock();
            if let Some(&dict_ref) = cache.get(s) {
                return Ok(dict_ref);
            }
        }
        let encoded = encode_string_entry(s)?;
        let dict_ref = self.append_framed_entry(&encoded)?;
        let mut cache = self.string_cache.lock();
        cache.insert(s.to_owned(), dict_ref);
        Ok(dict_ref)
    }

    /// Appends a `Resource` entry (`entry_kind = 2`).
    pub fn write_resource(&self, entry: &ResourceEntry) -> Result<u32, DictError> {
        let encoded = encode_resource_entry(entry)?;
        self.append_framed_entry(&encoded)
    }

    /// Appends an `InstrumentationScope` entry (`entry_kind = 3`).
    pub fn write_scope(&self, entry: &ScopeEntry) -> Result<u32, DictError> {
        let encoded = encode_scope_entry(entry)?;
        self.append_framed_entry(&encoded)
    }

    /// Appends a `MetricRef` entry (`entry_kind = 4`).
    pub fn write_metric_ref(&self, entry: &MetricRefEntry) -> Result<u32, DictError> {
        let encoded = encode_metric_ref_entry(entry)?;
        self.append_framed_entry(&encoded)
    }

    /// Appends an `AttributeSet` entry (`entry_kind = 5`).
    pub fn write_attribute_set(&self, entry: &AttributeSetEntry) -> Result<u32, DictError> {
        let encoded = encode_attribute_set_entry(entry)?;
        self.append_framed_entry(&encoded)
    }

    /// Returns the current committed dictionary `end` offset (relative to `dict_offset`).
    pub fn current_end(&self) -> u64 {
        let map = self.mapping.read();
        map.atomic_u64(self.dict_offset as usize + DICT_END_OFF)
            .load(Ordering::Acquire)
    }

    /// Returns the total committed entry count.
    pub fn num_entries(&self) -> u64 {
        let map = self.mapping.read();
        map.atomic_u64(self.dict_offset as usize + DICT_NUM_ENTRIES_OFF)
            .load(Ordering::Acquire)
    }

    /// Appends a pre-framed 8-byte-aligned dictionary entry following Spec Section 9.1.
    fn append_framed_entry(&self, framed: &[u8]) -> Result<u32, DictError> {
        if framed.len() < 8 || !framed.len().is_multiple_of(8) {
            return Err(DictError::Decode(ProtocolError::InvalidLayout(
                "framed dict entry must be >= 8 and 8-byte aligned",
            )));
        }
        let aligned_len = framed.len() as u64;
        let entry_len_val = u32::from_le_bytes([framed[0], framed[1], framed[2], framed[3]]);
        let dict_off = self.dict_offset as usize;

        // Hold Rust write lock across append + potential ftruncate remap
        let mut map = self.mapping.write();

        // Acquire cross-process `write_lock` in Dictionary Header
        let lock_atom = map.atomic_u32(dict_off + DICT_WRITE_LOCK_OFF);
        let mut spins = 0u32;
        while lock_atom
            .compare_exchange_weak(
                LOCK_UNLOCKED,
                LOCK_LOCKED,
                Ordering::Acquire,
                Ordering::Relaxed,
            )
            .is_err()
        {
            spins += 1;
            if spins < 64 {
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
        }

        let res = (|| -> Result<u32, DictError> {
            let old_end = map
                .atomic_u64(dict_off + DICT_END_OFF)
                .load(Ordering::Acquire);
            let new_end = old_end
                .checked_add(aligned_len)
                .ok_or(DictError::BudgetExceeded {
                    max_bytes: self.max_dict_bytes,
                })?;

            if new_end > self.max_dict_bytes {
                return Err(DictError::BudgetExceeded {
                    max_bytes: self.max_dict_bytes,
                });
            }

            let cur_cap = map
                .atomic_u64(dict_off + DICT_CAPACITY_OFF)
                .load(Ordering::Acquire);

            if new_end > cur_cap || (self.dict_offset + new_end) as usize > map.len() {
                let mut new_cap = cur_cap.max(DICT_HEADER_SIZE as u64);
                while new_cap < new_end {
                    new_cap = new_cap.saturating_mul(2);
                }
                new_cap = align_up_u64(new_cap.min(self.max_dict_bytes), 4096).max(new_end);
                let new_file_len =
                    self.dict_offset
                        .checked_add(new_cap)
                        .ok_or(DictError::BudgetExceeded {
                            max_bytes: self.max_dict_bytes,
                        })?;

                self.file
                    .set_len(new_file_len)
                    .map_err(|e| DictError::Io(e.to_string()))?;
                let new_map = ShmMapping::map_mut_range(&self.file, 0, new_file_len as usize)
                    .map_err(|e| DictError::Io(e.to_string()))?;
                *map = new_map;
                map.atomic_u64(dict_off + DICT_CAPACITY_OFF)
                    .store(new_cap, Ordering::Release);
            }

            let abs_pos = dict_off + (old_end as usize);
            // Write bytes [4..framed.len()] first (kind, flags, reserved, payload, zero pad)
            map.write_bytes(abs_pos + 4, &framed[4..]);
            // Publish entry_len with Release
            map.atomic_u32(abs_pos)
                .store(entry_len_val, Ordering::Release);
            // Increment num_entries and publish new end with Release
            map.atomic_u64(dict_off + DICT_NUM_ENTRIES_OFF)
                .fetch_add(1, Ordering::Relaxed);
            map.atomic_u64(dict_off + DICT_END_OFF)
                .store(new_end, Ordering::Release);

            u32::try_from(old_end).map_err(|_| DictError::InvalidRef(old_end))
        })();

        // Release cross-process `write_lock`
        map.atomic_u32(dict_off + DICT_WRITE_LOCK_OFF)
            .store(LOCK_UNLOCKED, Ordering::Release);

        res
    }
}

// ============================================================================
// Dictionary v2 Reader (Collector side)
// ============================================================================

/// Thread-safe, sound-remapping Dictionary v2 reader with 2-tier L1 (`OnceLock`) + L2 cache.
pub struct DictionaryReader {
    file: File,
    dict_offset: u64,
    mapping: RwLock<ShmReadOnlyMapping>,
    strings: TwoTierCache<String, 1024>,
    resources: TwoTierCache<ResourceEntry, 64>,
    scopes: TwoTierCache<ScopeEntry, 128>,
    metrics: TwoTierCache<MetricRefEntry, 512>,
    attr_sets: TwoTierCache<AttributeSetEntry, 512>,
}

impl DictionaryReader {
    pub fn open(file: File, dict_offset: u64) -> Result<Self, DictError> {
        let file_len = file
            .metadata()
            .map_err(|e| DictError::Io(e.to_string()))?
            .len();
        if file_len < dict_offset + DICT_HEADER_SIZE as u64 {
            return Err(DictError::Decode(ProtocolError::InvalidLayout(
                "file too small for dictionary header",
            )));
        }
        let mapping = ShmReadOnlyMapping::map_range(&file, 0, file_len as usize)
            .map_err(|e| DictError::Io(e.to_string()))?;
        Ok(Self {
            file,
            dict_offset,
            mapping: RwLock::new(mapping),
            strings: TwoTierCache::new(),
            resources: TwoTierCache::new(),
            scopes: TwoTierCache::new(),
            metrics: TwoTierCache::new(),
            attr_sets: TwoTierCache::new(),
        })
    }

    /// Reads and caches a `String` entry (`ref == 0` returns empty string without touching mmap).
    pub fn get_string(&self, dict_ref: u32) -> Result<Arc<String>, DictError> {
        if dict_ref == 0 {
            static EMPTY: OnceLock<Arc<String>> = OnceLock::new();
            return Ok(Arc::clone(EMPTY.get_or_init(|| Arc::new(String::new()))));
        }
        if let Some(hit) = self.strings.get_arc(dict_ref) {
            return Ok(hit);
        }
        let s = self.read_and_decode(dict_ref, DictEntryKind::String, |payload| {
            std::str::from_utf8(payload)
                .map(|s| s.to_owned())
                .map_err(|_| ProtocolError::InvalidUtf8)
        })?;
        Ok(self.strings.insert(dict_ref, Arc::new(s)))
    }

    /// Fast zero-alloc borrow of a cached `String` if present in L1.
    #[inline]
    pub fn get_string_l1(&self, dict_ref: u32) -> Option<&str> {
        if dict_ref == 0 {
            return Some("");
        }
        self.strings.get_ref_l1(dict_ref).map(|a| a.as_str())
    }

    /// Reads and caches a `Resource` entry (`entry_kind = 2`).
    pub fn get_resource(&self, dict_ref: u32) -> Result<Arc<ResourceEntry>, DictError> {
        if let Some(hit) = self.resources.get_arc(dict_ref) {
            return Ok(hit);
        }
        let entry =
            self.read_and_decode(dict_ref, DictEntryKind::Resource, decode_resource_payload)?;
        Ok(self.resources.insert(dict_ref, Arc::new(entry)))
    }

    /// Reads and caches an `InstrumentationScope` entry (`entry_kind = 3`).
    pub fn get_scope(&self, dict_ref: u32) -> Result<Arc<ScopeEntry>, DictError> {
        if let Some(hit) = self.scopes.get_arc(dict_ref) {
            return Ok(hit);
        }
        let entry = self.read_and_decode(
            dict_ref,
            DictEntryKind::InstrumentationScope,
            decode_scope_payload,
        )?;
        Ok(self.scopes.insert(dict_ref, Arc::new(entry)))
    }

    /// Reads and caches a `MetricRef` entry (`entry_kind = 4`).
    pub fn get_metric_ref(&self, dict_ref: u32) -> Result<Arc<MetricRefEntry>, DictError> {
        if let Some(hit) = self.metrics.get_arc(dict_ref) {
            return Ok(hit);
        }
        let entry = self.read_and_decode(
            dict_ref,
            DictEntryKind::MetricRef,
            decode_metric_ref_payload,
        )?;
        Ok(self.metrics.insert(dict_ref, Arc::new(entry)))
    }

    /// Reads and caches an `AttributeSet` entry (`entry_kind = 5`).
    pub fn get_attribute_set(&self, dict_ref: u32) -> Result<Arc<AttributeSetEntry>, DictError> {
        if let Some(hit) = self.attr_sets.get_arc(dict_ref) {
            return Ok(hit);
        }
        let entry = self.read_and_decode(
            dict_ref,
            DictEntryKind::AttributeSet,
            decode_attribute_set_payload,
        )?;
        Ok(self.attr_sets.insert(dict_ref, Arc::new(entry)))
    }

    /// Decodes any dictionary entry by reference without restricting its kind (useful for tests/tooling).
    pub fn get_any(&self, dict_ref: u32) -> Result<DictEntry, DictError> {
        self.validate_ref_format(dict_ref)?;
        self.ensure_mapped_for(dict_ref as u64)?;
        let map = self.mapping.read();
        let dict_off = self.dict_offset as usize;
        let cur_end = map
            .atomic_u64(dict_off + DICT_END_OFF)
            .load(Ordering::Acquire);
        let r = dict_ref as u64;
        if r + 8 > cur_end {
            return Err(DictError::InvalidRef(r));
        }
        let abs = dict_off + (dict_ref as usize);
        let entry_len = map.atomic_u32(abs).load(Ordering::Acquire) as usize;
        if entry_len < 8 || r + (entry_len as u64) > cur_end || abs + entry_len > map.len() {
            return Err(DictError::InvalidRef(r));
        }
        let slice = map.slice(abs, entry_len);
        let kind = DictEntryKind::from_u8(slice[4])?;
        if slice[5] != 0 || slice[6] != 0 || slice[7] != 0 {
            return Err(DictError::Decode(ProtocolError::NonZeroReserved));
        }
        crate::dict_codec::decode_dict_payload(kind, &slice[8..entry_len]).map_err(DictError::from)
    }

    #[inline]
    fn validate_ref_format(&self, dict_ref: u32) -> Result<(), DictError> {
        let r = dict_ref as u64;
        if r < DICT_FIRST_ENTRY_OFFSET || !r.is_multiple_of(8) {
            return Err(DictError::InvalidRef(r));
        }
        Ok(())
    }

    fn ensure_mapped_for(&self, dict_ref: u64) -> Result<(), DictError> {
        let needs_remap = {
            let map = self.mapping.read();
            let dict_off = self.dict_offset as usize;
            let cur_cap = map
                .atomic_u64(dict_off + DICT_CAPACITY_OFF)
                .load(Ordering::Acquire);
            let cur_end = map
                .atomic_u64(dict_off + DICT_END_OFF)
                .load(Ordering::Acquire);
            let needed_len = self.dict_offset.saturating_add(cur_cap.max(cur_end));
            (needed_len as usize) > map.len()
                || (self.dict_offset.saturating_add(dict_ref + 8) as usize) > map.len()
        };

        if needs_remap {
            let mut map = self.mapping.write();
            let file_len = self
                .file
                .metadata()
                .map_err(|e| DictError::Io(e.to_string()))?
                .len();
            if (file_len as usize) > map.len() {
                let new_map = ShmReadOnlyMapping::map_range(&self.file, 0, file_len as usize)
                    .map_err(|e| DictError::Io(e.to_string()))?;
                *map = new_map;
            }
        }
        Ok(())
    }

    fn read_and_decode<T, F>(
        &self,
        dict_ref: u32,
        expected_kind: DictEntryKind,
        decode: F,
    ) -> Result<T, DictError>
    where
        F: FnOnce(&[u8]) -> Result<T, ProtocolError>,
    {
        self.validate_ref_format(dict_ref)?;
        self.ensure_mapped_for(dict_ref as u64)?;

        let map = self.mapping.read();
        let dict_off = self.dict_offset as usize;
        let cur_end = map
            .atomic_u64(dict_off + DICT_END_OFF)
            .load(Ordering::Acquire);
        let r = dict_ref as u64;
        if r + 8 > cur_end {
            return Err(DictError::InvalidRef(r));
        }

        let abs = dict_off + (dict_ref as usize);
        if abs + 8 > map.len() {
            return Err(DictError::InvalidRef(r));
        }
        let entry_len = map.atomic_u32(abs).load(Ordering::Acquire) as usize;
        if entry_len < 8 || r + (entry_len as u64) > cur_end || abs + entry_len > map.len() {
            return Err(DictError::InvalidRef(r));
        }
        let raw = map.slice(abs, entry_len);
        let actual_kind = raw[4];
        if actual_kind != expected_kind as u8 {
            return Err(DictError::KindMismatch {
                expected: expected_kind as u8,
                actual: actual_kind,
            });
        }
        if raw[5] != 0 || raw[6] != 0 || raw[7] != 0 {
            return Err(DictError::Decode(ProtocolError::NonZeroReserved));
        }
        decode(&raw[8..entry_len]).map_err(DictError::from)
    }
}
