#![deny(unsafe_code)]

use crate::dict_codec::{
    AttributeSetEntry, DictEntry, DictEntryKind, MetricRefEntry, ResourceEntry, ScopeEntry,
    decode_attribute_set_payload, decode_metric_ref_payload, decode_resource_payload,
    decode_scope_payload, encode_attribute_set_entry, encode_metric_ref_entry,
    encode_resource_entry, encode_scope_entry, encode_string_entry,
};
use crate::error::{DictError, ProtocolError};
use crate::layout::{
    DICT_FIRST_ENTRY_OFFSET, DICT_HEADER_SIZE, MAX_DICT_BYTES, MAX_DICT_ENTRY_BYTES, MAX_FILE_SIZE,
    align_up_u64,
};
use crate::shm::{ShmMapping, ShmReadOnlyMapping};
use ahash::AHashMap;
use parking_lot::{Mutex, RwLock};
use std::fs::File;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
//   L2: 16 cache-line-aligned RwLock<AHashMap<u32, Arc<T>>> shards (bounded entries & byte budget)
// ============================================================================

const L2_SHARDS: usize = 16;
const L2_SHARD_CAP: usize = 1024;
/// Maximum total cached dictionary bytes per `DictionaryReader` across all 5 caches (`16 MiB`).
pub const MAX_DICT_CACHE_BYTES: usize = 16 * 1024 * 1024;
const STACK_DICT_SCRATCH_SIZE: usize = 512;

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

    fn insert_with_budget(
        &self,
        dict_ref: u32,
        val: Arc<T>,
        entry_bytes: usize,
        cache_bytes: &AtomicUsize,
        max_cache_bytes: usize,
    ) -> Arc<T> {
        let charge = entry_bytes.max(32);
        let shard = &self.l2[Self::shard_idx(dict_ref)];
        let mut guard = shard.map.write();
        if let Some(existing) = guard.get(&dict_ref) {
            self.l1.insert_if_empty(dict_ref, Arc::clone(existing));
            return Arc::clone(existing);
        }
        // Enforce both per-shard entry cap and per-file total byte budget.
        let prev = cache_bytes.load(Ordering::Relaxed);
        if prev.saturating_add(charge) <= max_cache_bytes {
            let old = cache_bytes.fetch_add(charge, Ordering::Relaxed);
            if old.saturating_add(charge) <= max_cache_bytes {
                self.l1.insert_if_empty(dict_ref, Arc::clone(&val));
                if guard.len() < L2_SHARD_CAP {
                    guard.insert(dict_ref, Arc::clone(&val));
                }
            } else {
                cache_bytes.fetch_sub(charge, Ordering::Relaxed);
            }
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

/// Thread-safe, sound-remapping Dictionary v2 reader with 2-tier L1 (`OnceLock`) + L2 cache,
/// strict byte/entry caps (`R-05`), and zero-UB atomic snapshot decoding (`R-01`).
pub struct DictionaryReader {
    file: File,
    dict_offset: u64,
    max_dict_bytes: u64,
    max_mapped_file_len: u64,
    mapping: RwLock<ShmReadOnlyMapping>,
    poisoned: AtomicBool,
    cache_bytes: AtomicUsize,
    max_cache_bytes: usize,
    strings: TwoTierCache<String, 1024>,
    resources: TwoTierCache<ResourceEntry, 64>,
    scopes: TwoTierCache<ScopeEntry, 128>,
    metrics: TwoTierCache<MetricRefEntry, 512>,
    attr_sets: TwoTierCache<AttributeSetEntry, 512>,
}

impl DictionaryReader {
    pub fn open(file: File, dict_offset: u64) -> Result<Self, DictError> {
        Self::open_with_limit(file, dict_offset, MAX_DICT_BYTES)
    }

    pub fn open_with_limit(
        file: File,
        dict_offset: u64,
        max_dict_bytes: u64,
    ) -> Result<Self, DictError> {
        Self::open_with_budgets(file, dict_offset, max_dict_bytes, MAX_DICT_CACHE_BYTES)
    }

    pub fn open_with_budgets(
        file: File,
        dict_offset: u64,
        max_dict_bytes: u64,
        max_cache_bytes: usize,
    ) -> Result<Self, DictError> {
        let clamped_max_dict = max_dict_bytes
            .max(DICT_HEADER_SIZE as u64)
            .min(MAX_DICT_BYTES);
        let max_mapped_file_len = dict_offset
            .checked_add(clamped_max_dict)
            .unwrap_or(MAX_FILE_SIZE)
            .min(MAX_FILE_SIZE);
        let file_len = file
            .metadata()
            .map_err(|e| DictError::Io(e.to_string()))?
            .len();
        let min_len = dict_offset
            .checked_add(DICT_HEADER_SIZE as u64)
            .ok_or(DictError::Decode(ProtocolError::InvalidLayout(
                "dict_offset overflow",
            )))?;
        if file_len < min_len {
            return Err(DictError::Decode(ProtocolError::InvalidLayout(
                "file too small for dictionary header",
            )));
        }
        if file_len > MAX_FILE_SIZE {
            return Err(DictError::Decode(ProtocolError::InvalidLayout(
                "file exceeds MAX_FILE_SIZE",
            )));
        }
        let initial_map_len = file_len.min(max_mapped_file_len) as usize;
        let mapping = ShmReadOnlyMapping::map_range(&file, 0, initial_map_len)
            .map_err(|e| DictError::Io(e.to_string()))?;
        Ok(Self {
            file,
            dict_offset,
            max_dict_bytes: clamped_max_dict,
            max_mapped_file_len,
            mapping: RwLock::new(mapping),
            poisoned: AtomicBool::new(false),
            cache_bytes: AtomicUsize::new(0),
            max_cache_bytes,
            strings: TwoTierCache::new(),
            resources: TwoTierCache::new(),
            scopes: TwoTierCache::new(),
            metrics: TwoTierCache::new(),
            attr_sets: TwoTierCache::new(),
        })
    }

    /// Returns the total cached byte budget currently consumed by this reader.
    #[inline]
    pub fn cached_bytes(&self) -> usize {
        self.cache_bytes.load(Ordering::Relaxed)
    }

    /// Returns `true` if a `SIGBUS` truncation fault was observed on this dictionary mapping.
    #[inline]
    pub fn is_poisoned(&self) -> bool {
        if self.poisoned.load(Ordering::Acquire) {
            return true;
        }
        let p = self.mapping.read().is_poisoned();
        if p {
            self.poisoned.store(true, Ordering::Release);
        }
        p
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
        let (s, bytes) = self.read_and_decode(dict_ref, DictEntryKind::String, |payload| {
            std::str::from_utf8(payload)
                .map(|s| s.to_owned())
                .map_err(|_| ProtocolError::InvalidUtf8)
        })?;
        Ok(self.strings.insert_with_budget(
            dict_ref,
            Arc::new(s),
            bytes,
            &self.cache_bytes,
            self.max_cache_bytes,
        ))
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
        let (entry, bytes) =
            self.read_and_decode(dict_ref, DictEntryKind::Resource, decode_resource_payload)?;
        Ok(self.resources.insert_with_budget(
            dict_ref,
            Arc::new(entry),
            bytes,
            &self.cache_bytes,
            self.max_cache_bytes,
        ))
    }

    /// Reads and caches an `InstrumentationScope` entry (`entry_kind = 3`).
    pub fn get_scope(&self, dict_ref: u32) -> Result<Arc<ScopeEntry>, DictError> {
        if let Some(hit) = self.scopes.get_arc(dict_ref) {
            return Ok(hit);
        }
        let (entry, bytes) = self.read_and_decode(
            dict_ref,
            DictEntryKind::InstrumentationScope,
            decode_scope_payload,
        )?;
        Ok(self.scopes.insert_with_budget(
            dict_ref,
            Arc::new(entry),
            bytes,
            &self.cache_bytes,
            self.max_cache_bytes,
        ))
    }

    /// Reads and caches a `MetricRef` entry (`entry_kind = 4`).
    pub fn get_metric_ref(&self, dict_ref: u32) -> Result<Arc<MetricRefEntry>, DictError> {
        if let Some(hit) = self.metrics.get_arc(dict_ref) {
            return Ok(hit);
        }
        let (entry, bytes) = self.read_and_decode(
            dict_ref,
            DictEntryKind::MetricRef,
            decode_metric_ref_payload,
        )?;
        Ok(self.metrics.insert_with_budget(
            dict_ref,
            Arc::new(entry),
            bytes,
            &self.cache_bytes,
            self.max_cache_bytes,
        ))
    }

    /// Reads and caches an `AttributeSet` entry (`entry_kind = 5`).
    pub fn get_attribute_set(&self, dict_ref: u32) -> Result<Arc<AttributeSetEntry>, DictError> {
        if let Some(hit) = self.attr_sets.get_arc(dict_ref) {
            return Ok(hit);
        }
        let (entry, bytes) = self.read_and_decode(
            dict_ref,
            DictEntryKind::AttributeSet,
            decode_attribute_set_payload,
        )?;
        Ok(self.attr_sets.insert_with_budget(
            dict_ref,
            Arc::new(entry),
            bytes,
            &self.cache_bytes,
            self.max_cache_bytes,
        ))
    }

    /// Decodes any dictionary entry by reference without restricting its kind (useful for tests/tooling).
    pub fn get_any(&self, dict_ref: u32) -> Result<DictEntry, DictError> {
        let (entry, _) = self.read_raw_snapshot(dict_ref, |raw| {
            let kind = DictEntryKind::from_u8(raw[4])?;
            if raw[5] != 0 || raw[6] != 0 || raw[7] != 0 {
                return Err(DictError::Decode(ProtocolError::NonZeroReserved));
            }
            crate::dict_codec::decode_dict_payload(kind, &raw[8..]).map_err(DictError::from)
        })?;
        Ok(entry)
    }

    /// Scans up to `max_scan_entries` committed Dictionary v2 entries sequentially starting at
    /// `DICT_FIRST_ENTRY_OFFSET` and returns the first valid `Resource` entry found.
    ///
    /// Uses `read_raw_snapshot` so every read is atomic (`R-01`), bounded (`R-05`), and
    /// `SIGBUS`-safe. Returns `None` if no `Resource` entry has been committed yet.
    pub fn find_first_resource(&self, max_scan_entries: usize) -> Option<Arc<ResourceEntry>> {
        if self.is_poisoned() || max_scan_entries == 0 {
            return None;
        }
        let mut offset = DICT_FIRST_ENTRY_OFFSET;
        for _ in 0..max_scan_entries {
            let Ok(dict_ref) = u32::try_from(offset) else {
                break;
            };
            let Ok((kind, entry_len)) = self.read_raw_snapshot(dict_ref, |raw| Ok(raw[4])) else {
                break;
            };
            if kind == DictEntryKind::Resource as u8
                && let Ok(res) = self.get_resource(dict_ref)
            {
                return Some(res);
            }
            let aligned_len = align_up_u64(entry_len as u64, 8);
            if aligned_len < 8 {
                break;
            }
            let Some(next) = offset.checked_add(aligned_len) else {
                break;
            };
            if next <= offset || next > self.max_dict_bytes {
                break;
            }
            offset = next;
        }
        None
    }

    #[inline]
    fn validate_ref_format(&self, dict_ref: u32) -> Result<(), DictError> {
        let r = dict_ref as u64;
        if r < DICT_FIRST_ENTRY_OFFSET
            || !r.is_multiple_of(8)
            || r.checked_add(8).is_none_or(|e| e > self.max_dict_bytes)
        {
            return Err(DictError::InvalidRef(r));
        }
        Ok(())
    }

    fn ensure_mapped_for(&self, dict_ref: u64) -> Result<(), DictError> {
        let Some(min_entry_end) = dict_ref.checked_add(8) else {
            return Err(DictError::InvalidRef(dict_ref));
        };
        if min_entry_end > self.max_dict_bytes {
            return Err(DictError::InvalidRef(dict_ref));
        }

        let needs_remap = {
            let map = self.mapping.read();
            let dict_off = self.dict_offset as usize;
            let cur_cap = map
                .try_atomic_u64(dict_off + DICT_CAPACITY_OFF)?
                .load(Ordering::Acquire)
                .min(self.max_dict_bytes);
            let cur_end = map
                .try_atomic_u64(dict_off + DICT_END_OFF)?
                .load(Ordering::Acquire)
                .min(self.max_dict_bytes);
            let target_dict_len = cur_cap.max(cur_end).max(min_entry_end);
            let needed_len = self
                .dict_offset
                .saturating_add(target_dict_len)
                .min(self.max_mapped_file_len);
            (needed_len as usize) > map.len()
        };

        if needs_remap {
            let mut map = self.mapping.write();
            let file_len = self
                .file
                .metadata()
                .map_err(|e| DictError::Io(e.to_string()))?
                .len();
            let capped_len = file_len.min(self.max_mapped_file_len) as usize;
            if capped_len > map.len() {
                let new_map = ShmReadOnlyMapping::map_range(&self.file, 0, capped_len)
                    .map_err(|e| DictError::Io(e.to_string()))?;
                *map = new_map;
            }
        }
        Ok(())
    }

    /// Validates `dict_ref`, atomically copies the entry bytes into consumer-private memory
    /// (`R-01`), enforces `MAX_DICT_ENTRY_BYTES` (`R-05`), and invokes `parse` on the private copy.
    fn read_raw_snapshot<T, F>(&self, dict_ref: u32, parse: F) -> Result<(T, usize), DictError>
    where
        F: FnOnce(&[u8]) -> Result<T, DictError>,
    {
        if self.is_poisoned() {
            return Err(DictError::Decode(ProtocolError::MappingTruncated));
        }
        self.validate_ref_format(dict_ref)?;
        self.ensure_mapped_for(dict_ref as u64)?;

        let map = self.mapping.read();
        if map.is_poisoned() {
            self.poisoned.store(true, Ordering::Release);
            return Err(DictError::Decode(ProtocolError::MappingTruncated));
        }
        let dict_off = self.dict_offset as usize;
        let cur_end = map
            .try_atomic_u64(dict_off + DICT_END_OFF)?
            .load(Ordering::Acquire)
            .min(self.max_dict_bytes);
        let r = dict_ref as u64;
        if r.checked_add(8).is_none_or(|e| e > cur_end) {
            return Err(DictError::InvalidRef(r));
        }

        let abs = dict_off
            .checked_add(dict_ref as usize)
            .ok_or(DictError::InvalidRef(r))?;
        if abs.checked_add(8).is_none_or(|e| e > map.len()) {
            return Err(DictError::InvalidRef(r));
        }
        let entry_len = map.try_atomic_u32(abs)?.load(Ordering::Acquire) as usize;
        if !(8..=MAX_DICT_ENTRY_BYTES).contains(&entry_len)
            || r.checked_add(entry_len as u64).is_none_or(|e| e > cur_end)
            || abs.checked_add(entry_len).is_none_or(|e| e > map.len())
        {
            return Err(DictError::InvalidRef(r));
        }

        // Snapshot into private memory via relaxed atomic loads (never borrow MAP_SHARED!).
        if entry_len <= STACK_DICT_SCRATCH_SIZE {
            let mut stack_buf = [0u8; STACK_DICT_SCRATCH_SIZE];
            map.copy_from_shm_relaxed(abs, &mut stack_buf[..entry_len])?;
            let faulted = map.is_poisoned();
            drop(map);
            if faulted {
                self.poisoned.store(true, Ordering::Release);
                return Err(DictError::Decode(ProtocolError::MappingTruncated));
            }
            let val = parse(&stack_buf[..entry_len])?;
            Ok((val, entry_len))
        } else {
            let mut heap_buf = vec![0u8; entry_len];
            map.copy_from_shm_relaxed(abs, &mut heap_buf)?;
            let faulted = map.is_poisoned();
            drop(map);
            if faulted {
                self.poisoned.store(true, Ordering::Release);
                return Err(DictError::Decode(ProtocolError::MappingTruncated));
            }
            let val = parse(&heap_buf)?;
            Ok((val, entry_len))
        }
    }

    fn read_and_decode<T, F>(
        &self,
        dict_ref: u32,
        expected_kind: DictEntryKind,
        decode: F,
    ) -> Result<(T, usize), DictError>
    where
        F: FnOnce(&[u8]) -> Result<T, ProtocolError>,
    {
        self.read_raw_snapshot(dict_ref, |raw| {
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
            decode(&raw[8..]).map_err(DictError::from)
        })
    }
}
