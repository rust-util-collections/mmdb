//! SST block caches backed by a sharded Clock pool. A [`BlockCachePool`]
//! shares weighted storage across DBs. Each [`BlockCache`] member has a
//! distinct cache-key namespace and its own L0 block pins. [`BlockCache::new`]
//! creates a private pool with a single member.

use std::{
    collections::{HashMap, HashSet},
    hash::{BuildHasher, Hasher},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
};

use arc_swap::ArcSwap;
use parking_lot::{Mutex, RwLock};

use crate::sst::block::Block;

/// Pool cache key: (member_id, sst_file_number, block_offset).
type CacheKey = (u64, u64, u64);

/// Fast non-cryptographic 64-bit mixer for internal integer cache keys.
/// Keys are engine-assigned `(member_id, file_number, block_offset)` tuples,
/// never caller-controlled strings. SplitMix64 finalization mixes all 64 bits
/// for segment selection and hash-table lookups.
#[derive(Clone, Copy, Default)]
pub(crate) struct FastBuildHasher;

impl BuildHasher for FastBuildHasher {
    type Hasher = FastHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        FastHasher(0x517c_c1b7_2722_0a95)
    }
}

pub(crate) struct FastHasher(u64);

impl Hasher for FastHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = (self.0 ^ b as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        }
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = (self.0.rotate_left(5) ^ i).wrapping_mul(0x517c_c1b7_2722_0a95);
    }

    #[inline]
    fn finish(&self) -> u64 {
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

/// Role of a pre-validated `Block` stored in [`BlockCache`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ValidatedKind {
    Data,
    DataOrdered,
    Index,
    RangeDel,
}

/// Shared cached block entry holding both the backing bytes and optional
/// pre-validated `Block` view behind a single `Arc` reference count.
pub(crate) struct CachedBlock {
    /// Holds the raw bytes (`restart_offset == usize::MAX` before `Block` validation).
    block: Block,
    /// On-disk payload size from `BlockHandle::size`, or `u64::MAX` for raw inserts.
    compressed_size: u64,
    kind: Option<ValidatedKind>,
    /// Upgrades `ValidatedKind::Data` to `DataOrdered` in place with zero allocations.
    data_ordered: AtomicBool,
    /// Memoized `(partition, leaf_idx)` tag confirming `DataOrdered` index bounds.
    verified_slot: AtomicU64,
}

impl CachedBlock {
    #[inline]
    pub(crate) fn compressed_size(&self) -> u64 {
        self.compressed_size
    }

    #[inline]
    pub(crate) fn raw_arc(&self) -> &Arc<Vec<u8>> {
        self.block.data_arc()
    }

    /// Borrow the pre-validated `Block` and its effective role without cloning
    /// the inner `Arc<Vec<u8>>`.
    #[inline]
    pub(crate) fn validated_ref(&self) -> Option<(&Block, ValidatedKind)> {
        let mut kind = self.kind?;
        if self.block.data_end_offset() == usize::MAX {
            return None;
        }
        if kind == ValidatedKind::Data && self.data_ordered.load(Ordering::Acquire) {
            kind = ValidatedKind::DataOrdered;
        }
        Some((&self.block, kind))
    }

    #[inline]
    pub(crate) fn mark_data_ordered(&self) {
        self.data_ordered.store(true, Ordering::Release);
    }

    #[inline]
    pub(crate) fn verified_slot(&self) -> u64 {
        self.verified_slot.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn set_verified_slot(&self, slot: u64) {
        self.verified_slot.store(slot, Ordering::Release);
    }
}

/// Cached block handle cloned on pin-map or owned lookups with a single atomic RMW.
#[derive(Clone)]
struct CacheValue(Arc<CachedBlock>);

impl CacheValue {
    fn raw(data: Arc<Vec<u8>>) -> Self {
        Self(Arc::new(CachedBlock {
            block: Block::from_validated(data, usize::MAX, 0),
            compressed_size: u64::MAX,
            kind: None,
            data_ordered: AtomicBool::new(false),
            verified_slot: AtomicU64::new(0),
        }))
    }

    fn from_block(block: &Block, compressed_size: u64, kind: ValidatedKind) -> Self {
        let ordered = kind == ValidatedKind::DataOrdered;
        Self(Arc::new(CachedBlock {
            block: block.clone(),
            compressed_size,
            kind: Some(kind),
            data_ordered: AtomicBool::new(ordered),
            verified_slot: AtomicU64::new(0),
        }))
    }
}

/// Immutable member-local pins, published together with their byte total.
#[derive(Clone, Default)]
struct PinnedBlocks {
    entries: HashMap<(u64, u64), CacheValue, FastBuildHasher>,
    bytes: u64,
}

/// Number of shards in the reverse index. Must be a power of two.
///
/// Sharding lets inserts and evictions for different files update the reverse
/// index without serializing every member on one lock.
const FO_SHARDS: usize = 16;

#[cfg(test)]
thread_local! {
    static CACHE_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static BEFORE_TAKE_FILE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static AFTER_TAKE_FILE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static AFTER_TAKE_MEMBER: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[inline]
fn hash_cache_key(key: &CacheKey) -> u64 {
    FastBuildHasher.hash_one(key)
}

#[inline]
fn pin_bit(file_number: u64, block_offset: u64) -> u64 {
    let mixed = file_number
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .wrapping_add(block_offset.rotate_left(23));
    1u64 << (((mixed >> 58) ^ mixed) & 63)
}

fn compute_pin_mask(entries: &HashMap<(u64, u64), CacheValue, FastBuildHasher>) -> u64 {
    entries
        .keys()
        .fold(0u64, |acc, &(file, offset)| acc | pin_bit(file, offset))
}

struct ClockSlot {
    key: CacheKey,
    value: CacheValue,
    charge: u64,
    referenced: AtomicBool,
}

struct ClockShard {
    index: HashMap<CacheKey, usize, FastBuildHasher>,
    slots: Vec<ClockSlot>,
    hand: usize,
    bytes: u64,
    limit: u64,
}

impl ClockShard {
    fn new(limit: u64) -> Self {
        Self {
            index: HashMap::with_hasher(FastBuildHasher),
            slots: Vec::new(),
            hand: 0,
            bytes: 0,
            limit,
        }
    }

    #[inline]
    fn get_arc(&self, key: &CacheKey) -> Option<&Arc<CachedBlock>> {
        let &idx = self.index.get(key)?;
        let slot = &self.slots[idx];
        // Check-before-store avoids dirtying the slot cache line on repeated hot hits.
        if !slot.referenced.load(Ordering::Relaxed) {
            slot.referenced.store(true, Ordering::Relaxed);
        }
        Some(&slot.value.0)
    }

    fn remove_key(&mut self, key: &CacheKey) -> bool {
        let Some(idx) = self.index.remove(key) else {
            return false;
        };
        let removed = self.slots.swap_remove(idx);
        self.bytes -= removed.charge;
        if idx < self.slots.len() {
            let moved_key = self.slots[idx].key;
            *self
                .index
                .get_mut(&moved_key)
                .expect("moved clock slot indexed") = idx;
        }
        if self.hand >= self.slots.len() {
            self.hand = 0;
        }
        true
    }

    fn evict_one(&mut self, reverse_index: &FileOffsetsIndex) -> Option<CacheKey> {
        if self.slots.is_empty() {
            return None;
        }
        loop {
            if self.hand >= self.slots.len() {
                self.hand = 0;
            }
            if self.slots[self.hand]
                .referenced
                .swap(false, Ordering::Relaxed)
            {
                self.hand += 1;
                continue;
            }
            let victim = self.hand;
            let removed = self.slots.swap_remove(victim);
            self.index.remove(&removed.key);
            self.bytes -= removed.charge;
            if victim < self.slots.len() {
                let moved_key = self.slots[victim].key;
                *self
                    .index
                    .get_mut(&moved_key)
                    .expect("moved clock slot indexed") = victim;
            }
            if self.hand >= self.slots.len() {
                self.hand = 0;
            }
            reverse_index.remove(&removed.key);
            return Some(removed.key);
        }
    }

    fn insert(
        &mut self,
        key: CacheKey,
        value: CacheValue,
        charge: u64,
        reverse_index: &FileOffsetsIndex,
        cross_tier_removed: bool,
    ) {
        let replaced = self.remove_key(&key) || cross_tier_removed;
        if charge > self.limit {
            if replaced {
                reverse_index.remove(&key);
            }
            return;
        }
        while self.bytes.saturating_add(charge) > self.limit {
            if self.evict_one(reverse_index).is_none() {
                if replaced {
                    reverse_index.remove(&key);
                }
                return;
            }
        }
        if !replaced {
            reverse_index.add(key.0, key.1, key.2);
        }
        let idx = self.slots.len();
        self.index.insert(key, idx);
        self.slots.push(ClockSlot {
            key,
            value,
            charge,
            referenced: AtomicBool::new(true),
        });
        self.bytes += charge;
    }
}

#[repr(align(128))]
struct PaddedShard {
    shard: RwLock<ClockShard>,
    overflow_entries: AtomicUsize,
}

impl PaddedShard {
    fn new(limit: u64) -> Self {
        Self {
            shard: RwLock::new(ClockShard::new(limit)),
            overflow_entries: AtomicUsize::new(0),
        }
    }
}

/// Maximum number of segments in the pool's main Clock store.
///
/// A shared pool serves the hit traffic of every member DB. Benchmarks of the
/// previous moka implementation measured segment count on concurrent reads
/// (vsdb Q1 bench, 8 threads x 16 members, 100%-hit uniform reads:
/// +14.6% vs private caches unsegmented; +6.8% at 16 segments; noise
/// at 64 segments, while the skewed-load win stays at -72%/-81%).
/// The Clock store also partitions by key hash. Small caches use fewer
/// segments to leave enough room for typical blocks in each segment.
const MAX_LRU_SEGMENTS: usize = 64;
/// Preserve at least 1 MiB of admission capacity per segment. This keeps
/// the benchmarked 64-segment layout unchanged for the default 64 MiB cache.
const MIN_LRU_SEGMENT_CAPACITY: u64 = 1024 * 1024;
const _: () = assert!(FO_SHARDS.is_power_of_two());

fn lru_segments(capacity_bytes: u64) -> usize {
    let raw =
        (capacity_bytes / MIN_LRU_SEGMENT_CAPACITY).clamp(1, MAX_LRU_SEGMENTS as u64) as usize;
    let rounded_up = raw.next_power_of_two();
    if rounded_up == raw {
        raw
    } else {
        rounded_up / 2
    }
}

/// One shard of the reverse index: `(member, file_number)` → offsets.
type FoShard = Mutex<HashMap<(u64, u64), HashSet<u64, FastBuildHasher>, FastBuildHasher>>;

/// Maps each (member, file) to block offsets for bulk invalidation.
/// Clock eviction removes offsets synchronously under the shard lock.
struct FileOffsetsIndex {
    shards: [FoShard; FO_SHARDS],
}

impl FileOffsetsIndex {
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(HashMap::with_hasher(FastBuildHasher))),
        }
    }

    #[inline]
    fn shard_for(member: u64, file_number: u64) -> usize {
        // Cheap avalanche mix; both halves of the key must influence the
        // shard so one member's files (and one hot file) spread out.
        let h = (member ^ file_number.rotate_left(17)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        (h >> 60) as usize & (FO_SHARDS - 1)
    }

    fn add(&self, member: u64, file_number: u64, block_offset: u64) {
        self.shards[Self::shard_for(member, file_number)]
            .lock()
            .entry((member, file_number))
            .or_default()
            .insert(block_offset);
    }

    /// Prune the offset when its cache entry leaves the store.
    fn remove(&self, &(member, file_number, block_offset): &CacheKey) {
        let mut map = self.shards[Self::shard_for(member, file_number)].lock();
        if let Some(set) = map.get_mut(&(member, file_number)) {
            set.remove(&block_offset);
            if set.is_empty() {
                map.remove(&(member, file_number));
            }
        }
    }

    /// Remove and return every tracked offset of one (member, file).
    fn take_file(&self, member: u64, file_number: u64) -> Option<HashSet<u64, FastBuildHasher>> {
        #[cfg(test)]
        if let Some(hook) = BEFORE_TAKE_FILE.with(|cell| cell.borrow_mut().take()) {
            hook();
        }
        let taken = self.shards[Self::shard_for(member, file_number)]
            .lock()
            .remove(&(member, file_number));
        #[cfg(test)]
        if let Some(hook) = AFTER_TAKE_FILE.with(|cell| cell.borrow_mut().take()) {
            hook();
        }
        taken
    }

    /// Remove and return every tracked (file, offsets) of one member —
    /// the detach sweep. O(total index entries), acceptable: detach is
    /// a close-time event.
    fn take_member(&self, member: u64) -> Vec<(u64, HashSet<u64, FastBuildHasher>)> {
        let mut out = Vec::new();
        for shard in &self.shards {
            let mut map = shard.lock();
            let files: Vec<u64> = map
                .keys()
                .filter(|&&(m, _)| m == member)
                .map(|&(_, f)| f)
                .collect();
            for f in files {
                if let Some(set) = map.remove(&(member, f)) {
                    out.push((f, set));
                }
            }
        }
        #[cfg(test)]
        if let Some(hook) = AFTER_TAKE_MEMBER.with(|cell| cell.borrow_mut().take()) {
            hook();
        }
        out
    }
}

/// Capacity and evictable charge of a whole [`BlockCachePool`].
///
/// Each store charges the capacity of an admitted block's byte buffer, with a
/// minimum charge of one byte. Insertion, eviction, and invalidation update
/// each shard's byte charge synchronously under its write lock; sampling
/// [`BlockCachePool::usage`] under concurrent traffic observes shards at
/// slightly different instants. Member-local L0 pins are accounted for by
/// [`DB::memory_usage`](crate::DB::memory_usage).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct BlockCachePoolUsage {
    /// Configured capacity in bytes across all segments of the main store.
    pub segmented_capacity_bytes: u64,
    /// Configured capacity in bytes of the separate overflow store.
    pub overflow_capacity_bytes: u64,
    /// Approximate charge in bytes across all segments of the main store.
    pub segmented_weighted_bytes: u64,
    /// Approximate charge in bytes in the overflow store.
    pub overflow_weighted_bytes: u64,
}

/// Shared weighted storage for one or more DBs' block caches.
///
/// Blocks that fit a segment's share use the segmented cache. Blocks larger
/// than that share and within the configured capacity use an unsegmented
/// overflow cache. Each store has its own capacity limit and weighs a block
/// by its buffer capacity. Their combined weight can exceed the configured
/// capacity. L0 pins are accounted for separately on each member.
///
/// Supply the same `Arc<BlockCachePool>` to multiple DBs through
/// [`DbOptions::block_cache`](crate::DbOptions::block_cache) to share these stores.
pub struct BlockCachePool {
    inner: Box<[PaddedShard]>,
    /// Unsegmented fallback for valid blocks whose weight exceeds a single
    /// segment's share and fit within `capacity_bytes`.
    overflow: PaddedShard,
    overflow_entries: AtomicUsize,
    capacity_bytes: u64,
    segment_capacity: u64,
    /// Track which offsets belong to each (member, file) for bulk invalidation.
    /// Lock order: `PaddedShard` -> `FileOffsetsIndex` (invalidation/detach take
    /// offsets from `FileOffsetsIndex` and release its lock before touching shards).
    index: Arc<FileOffsetsIndex>,
    /// Member-id allocator for [`attach`](Self::attach).
    next_member: AtomicU64,
    /// When true (capacity 0), caching is disabled: inserts are no-ops and
    /// lookups always miss. Honors the documented "0 disables caching" option.
    disabled: bool,
}

impl BlockCachePool {
    /// Set the capacity in bytes for each of the segmented and overflow stores.
    /// A capacity of 0 disables caching entirely.
    pub fn new(capacity_bytes: u64) -> Self {
        let index = Arc::new(FileOffsetsIndex::new());
        let segments = lru_segments(capacity_bytes);
        debug_assert!(segments.is_power_of_two());
        let segment_capacity = capacity_bytes / segments as u64;
        let remainder = capacity_bytes % segments as u64;
        let inner: Box<[PaddedShard]> = (0..segments)
            .map(|i| PaddedShard::new(segment_capacity + u64::from((i as u64) < remainder)))
            .collect();
        let overflow = PaddedShard::new(capacity_bytes);
        Self {
            inner,
            overflow,
            overflow_entries: AtomicUsize::new(0),
            capacity_bytes,
            segment_capacity,
            index,
            next_member: AtomicU64::new(0),
            disabled: capacity_bytes == 0,
        }
    }

    #[inline]
    fn segment_for_hash(&self, hash: u64) -> &PaddedShard {
        let idx = ((hash >> 32) as usize) & (self.inner.len() - 1);
        &self.inner[idx]
    }

    fn insert_into_overflow(
        &self,
        overflow: &mut ClockShard,
        seg_padded: &PaddedShard,
        key: CacheKey,
        value: CacheValue,
        charge: u64,
        seg_removed: bool,
    ) {
        let ov_replaced = overflow.remove_key(&key);
        if ov_replaced {
            seg_padded.overflow_entries.fetch_sub(1, Ordering::AcqRel);
            self.overflow_entries.fetch_sub(1, Ordering::AcqRel);
        }
        let replaced = seg_removed || ov_replaced;
        if charge > overflow.limit {
            if replaced {
                self.index.remove(&key);
            }
            return;
        }
        while overflow.bytes.saturating_add(charge) > overflow.limit {
            let Some(evicted_key) = overflow.evict_one(&self.index) else {
                if replaced {
                    self.index.remove(&key);
                }
                return;
            };
            let victim_seg = self.segment_for_hash(hash_cache_key(&evicted_key));
            victim_seg.overflow_entries.fetch_sub(1, Ordering::AcqRel);
            self.overflow_entries.fetch_sub(1, Ordering::AcqRel);
        }
        if !replaced {
            self.index.add(key.0, key.1, key.2);
        }
        let idx = overflow.slots.len();
        overflow.index.insert(key, idx);
        overflow.slots.push(ClockSlot {
            key,
            value,
            charge,
            referenced: AtomicBool::new(true),
        });
        overflow.bytes += charge;
        seg_padded.overflow_entries.fetch_add(1, Ordering::AcqRel);
        self.overflow_entries.fetch_add(1, Ordering::AcqRel);
    }

    fn invalidate_key(&self, key: &CacheKey) {
        let hash = hash_cache_key(key);
        let seg_padded = self.segment_for_hash(hash);
        let mut seg = seg_padded.shard.write();
        let mut removed = seg.remove_key(key);
        if seg_padded.overflow_entries.load(Ordering::Acquire) != 0 {
            let mut overflow = self.overflow.shard.write();
            if overflow.remove_key(key) {
                seg_padded.overflow_entries.fetch_sub(1, Ordering::AcqRel);
                self.overflow_entries.fetch_sub(1, Ordering::AcqRel);
                removed = true;
            }
        }
        if removed {
            self.index.remove(key);
        }
    }

    /// Join the pool: returns a new member's view. Member ids are
    /// pool-unique and never reused, so a detached member's stale keys
    /// can never alias a later member's.
    pub fn attach(self: &Arc<Self>) -> BlockCache {
        BlockCache {
            pool: self.clone(),
            member: self.next_member.fetch_add(1, Ordering::Relaxed),
            detached: AtomicBool::new(false),
            pinned_mask: AtomicU64::new(0),
            pinned: ArcSwap::from_pointee(PinnedBlocks::default()),
            pin_updates: Mutex::new(()),
            sweep_lock: Mutex::new(()),
        }
    }

    /// Approximate entry count across both stores and all members, excluding pins.
    pub fn entry_count(&self) -> u64 {
        let main: u64 = self
            .inner
            .iter()
            .map(|seg| seg.shard.read().slots.len() as u64)
            .sum();
        let extra = if self.overflow_entries.load(Ordering::Acquire) != 0 {
            self.overflow.shard.read().slots.len() as u64
        } else {
            0
        };
        main + extra
    }

    /// Sample both evictable stores across every member. Count each pool once
    /// when accounting for a group of DB handles sharing it.
    pub fn usage(&self) -> BlockCachePoolUsage {
        let segmented_weighted_bytes: u64 =
            self.inner.iter().map(|seg| seg.shard.read().bytes).sum();
        let overflow_weighted_bytes = if self.overflow_entries.load(Ordering::Acquire) != 0 {
            self.overflow.shard.read().bytes
        } else {
            0
        };
        BlockCachePoolUsage {
            segmented_capacity_bytes: self.capacity_bytes,
            overflow_capacity_bytes: self.capacity_bytes,
            segmented_weighted_bytes,
            overflow_weighted_bytes,
        }
    }

    /// Test-only hook retained for compatibility; Clock eviction is synchronous.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn run_pending_tasks(&self) {}
}

/// One DB's view of a [`BlockCachePool`]. Cache keys include the member ID.
/// The member also owns its pinned entries, such as the first data block
/// of a newly flushed L0 file. See [`insert_pinned`](Self::insert_pinned).
pub struct BlockCache {
    pub(crate) pool: Arc<BlockCachePool>,
    member: u64,
    /// Set once by [`detach`](Self::detach); afterwards the view is a
    /// cache-bypass (misses on read, caches nothing on write). This is
    /// a cutoff, not a barrier: an in-flight *unpinned* insert racing
    /// the detach sweep may leave a transient orphan entry, which Clock
    /// reclaims like any cold block (its member id is retired, so it
    /// can never be read again). Pinned inserts cannot race the sweep:
    /// both sides serialize on the `pin_updates` mutex.
    detached: AtomicBool,
    /// 64-bit signature of pinned `(file_number, block_offset)` keys (`0` when
    /// empty), skipping `ArcSwap` + `HashMap` probes on unpinned block lookups.
    pinned_mask: AtomicU64,
    /// Pinned entries — never evicted by Clock. **Member-local** (keyed
    /// `(file_number, block_offset)`): pins are never shared, never
    /// weighed against the pool's capacity, and keeping them here means
    /// one member's pins add zero lock traffic to other members' `get`
    /// fast paths — exactly the per-DB behavior of the pre-pool cache.
    /// Readers retain an immutable snapshot without taking the update lock.
    /// Removed blocks stay valid for in-flight readers through their Arcs.
    pinned: ArcSwap<PinnedBlocks>,
    /// Serializes snapshot updates, including detach, so concurrent writers
    /// cannot overwrite each other's pins or restore a retired snapshot.
    pin_updates: Mutex<()>,
    /// Serializes this member's `invalidate_file` and `detach` sweeps through
    /// completion so a second caller cannot return before the first finishes
    /// removing blocks or clearing pool charges. Acquired strictly outside
    /// `pin_updates`, `segment[i]`, `overflow`, and `FileOffsetsIndex`.
    sweep_lock: Mutex<()>,
}

impl BlockCache {
    #[inline]
    pub(crate) fn is_enabled(&self) -> bool {
        !self.pool.disabled && !self.detached.load(Ordering::Relaxed)
    }

    /// Create a private pool with [`BlockCachePool::new`] and attach one member.
    /// A capacity of 0 disables caching entirely.
    pub fn new(capacity_bytes: u64) -> Self {
        Arc::new(BlockCachePool::new(capacity_bytes)).attach()
    }

    /// Borrow a cached block without touching `Arc<CachedBlock>`'s reference
    /// count on shared pool hits. `visit` must not insert into or invalidate
    /// `BlockCache` on the same thread.
    #[inline]
    pub(crate) fn with_cached_arc<R>(
        &self,
        file_number: u64,
        block_offset: u64,
        visit: impl FnOnce(&Arc<CachedBlock>) -> R,
    ) -> Option<R> {
        #[cfg(test)]
        CACHE_PROBES.set(CACHE_PROBES.get() + 1);
        if !self.is_enabled() {
            return None;
        }
        let mask = self.pinned_mask.load(Ordering::Acquire);
        if mask != 0
            && (mask & pin_bit(file_number, block_offset)) != 0
            && let Some(v) = self.pinned.load().entries.get(&(file_number, block_offset))
        {
            return Some(visit(&v.0));
        }
        let key = (self.member, file_number, block_offset);
        let hash = hash_cache_key(&key);
        let seg_padded = self.pool.segment_for_hash(hash);
        {
            let shard = seg_padded.shard.read();
            if let Some(arc) = shard.get_arc(&key) {
                return Some(visit(arc));
            }
        }
        if seg_padded.overflow_entries.load(Ordering::Acquire) != 0 {
            let overflow = self.pool.overflow.shard.read();
            if let Some(arc) = overflow.get_arc(&key) {
                return Some(visit(arc));
            }
        }
        None
    }

    #[inline]
    pub(crate) fn get_cached_entry(
        &self,
        file_number: u64,
        block_offset: u64,
    ) -> Option<Arc<CachedBlock>> {
        self.with_cached_arc(file_number, block_offset, Arc::clone)
    }

    /// Look up a cached block. Pinned entries are checked first.
    pub fn get(&self, file_number: u64, block_offset: u64) -> Option<Arc<Vec<u8>>> {
        self.with_cached_arc(file_number, block_offset, |entry| entry.raw_arc().clone())
    }

    fn insert_entry(&self, file_number: u64, block_offset: u64, value: CacheValue) {
        if !self.is_enabled() {
            return;
        }
        let key = (self.member, file_number, block_offset);
        // Charge the backing allocation as a u32 byte weight. An allocation
        // whose capacity cannot be represented, or exceeds the whole cache,
        // is not admitted; retire any older cached value at this key so a
        // rejected replacement cannot leave stale bytes visible.
        // Lock hierarchy: `segment[i]` -> `overflow` -> `FileOffsetsIndex`.
        let Ok(weight) = u32::try_from(value.0.raw_arc().capacity().max(1)) else {
            self.pool.invalidate_key(&key);
            return;
        };
        let weight_u64 = weight as u64;
        if weight_u64 > self.pool.capacity_bytes {
            self.pool.invalidate_key(&key);
            return;
        }
        let hash = hash_cache_key(&key);
        let seg_padded = self.pool.segment_for_hash(hash);
        if weight_u64 > self.pool.segment_capacity {
            let mut seg = seg_padded.shard.write();
            let mut overflow = self.pool.overflow.shard.write();
            let seg_removed = seg.remove_key(&key);
            self.pool.insert_into_overflow(
                &mut overflow,
                seg_padded,
                key,
                value,
                weight_u64,
                seg_removed,
            );
            return;
        }
        let mut shard = seg_padded.shard.write();
        let mut ov_removed = false;
        if seg_padded.overflow_entries.load(Ordering::Acquire) != 0 {
            let mut overflow = self.pool.overflow.shard.write();
            if overflow.remove_key(&key) {
                seg_padded.overflow_entries.fetch_sub(1, Ordering::AcqRel);
                self.pool.overflow_entries.fetch_sub(1, Ordering::AcqRel);
                ov_removed = true;
            }
        }
        shard.insert(key, value, weight_u64, &self.pool.index, ov_removed);
    }

    /// Insert a block into the cache.
    pub fn insert(&self, file_number: u64, block_offset: u64, data: Vec<u8>) -> Arc<Vec<u8>> {
        let arc = Arc::new(data);
        self.insert_entry(file_number, block_offset, CacheValue::raw(arc.clone()));
        arc
    }

    pub(crate) fn insert_validated_block(
        &self,
        file_number: u64,
        block_offset: u64,
        compressed_size: u64,
        block: &Block,
        kind: ValidatedKind,
    ) {
        self.insert_entry(
            file_number,
            block_offset,
            CacheValue::from_block(block, compressed_size, kind),
        );
    }

    fn insert_pinned_entry(&self, file_number: u64, block_offset: u64, value: CacheValue) {
        if self.pool.disabled {
            return;
        }
        let _update = self.pin_updates.lock();
        // Re-checked under the mutex: `detach` sweeps this map under the
        // same lock, so a pin can never slip in after the sweep (an
        // unremovable leak); see the `detached` field docs.
        if self.detached.load(Ordering::Relaxed) {
            return;
        }
        let mut pinned = (**self.pinned.load()).clone();
        let len = value.0.raw_arc().len() as u64;
        if let Some(old) = pinned.entries.insert((file_number, block_offset), value) {
            pinned.bytes -= old.0.raw_arc().len() as u64;
        }
        pinned.bytes += len;
        let mask = compute_pin_mask(&pinned.entries);
        self.pinned.store(Arc::new(pinned));
        self.pinned_mask.store(mask, Ordering::Release);
    }

    /// Insert a pinned block — never evicted by Clock.
    /// Used to pin the first data block (smallest key) of an L0 file, so the
    /// merging iterator's initial `peek()` is always a cache hit. Index leaves use ordinary cache admission.
    /// Filter lines and partition directories are retained by the table reader.
    pub fn insert_pinned(
        &self,
        file_number: u64,
        block_offset: u64,
        data: Vec<u8>,
    ) -> Arc<Vec<u8>> {
        let arc = Arc::new(data);
        self.insert_pinned_entry(file_number, block_offset, CacheValue::raw(arc.clone()));
        arc
    }

    pub(crate) fn insert_pinned_validated_block(
        &self,
        file_number: u64,
        block_offset: u64,
        compressed_size: u64,
        block: &Block,
        kind: ValidatedKind,
    ) {
        self.insert_pinned_entry(
            file_number,
            block_offset,
            CacheValue::from_block(block, compressed_size, kind),
        );
    }

    /// Unpin all entries for a specific file (e.g., when L0 file is compacted away).
    pub fn unpin_file(&self, file_number: u64) {
        let _update = self.pin_updates.lock();
        if self.detached.load(Ordering::Acquire) {
            return;
        }
        let current = self.pinned.load();
        if !current.entries.keys().any(|&(f, _)| f == file_number) {
            return;
        }
        let mut pinned = (**current).clone();
        let mut removed_bytes = 0u64;
        pinned.entries.retain(|&(f, _), v| {
            if f == file_number {
                removed_bytes += v.0.raw_arc().len() as u64;
                false
            } else {
                true
            }
        });
        pinned.bytes -= removed_bytes;
        let mask = compute_pin_mask(&pinned.entries);
        self.pinned.store(Arc::new(pinned));
        self.pinned_mask.store(mask, Ordering::Release);
    }

    /// Invalidate all cached blocks this member holds for a specific file.
    /// Called after compaction removes an SST file. Other members'
    /// same-numbered files (unrelated DBs) are untouched.
    pub fn invalidate_file(&self, file_number: u64) {
        let _sweep = self.sweep_lock.lock();
        if self.detached.load(Ordering::Acquire) {
            return;
        }
        self.unpin_file(file_number);
        if let Some(offsets) = self.pool.index.take_file(self.member, file_number) {
            for offset in offsets {
                let key = (self.member, file_number, offset);
                self.pool.invalidate_key(&key);
            }
        }
    }

    /// Leave the pool: sweep every entry this member holds (pinned and
    /// unpinned) and turn this view into a permanent cache-bypass.
    /// Idempotent; called eagerly from `DB::close`, `DB::drop`, and failed
    /// `DB::open` paths, and automatically when `BlockCache` is dropped. For
    /// a private cache this is a fast cleanup; for a shared pool it releases
    /// the member's capacity promptly instead of waiting for eviction pressure.
    pub fn detach(&self) {
        let _sweep = self.sweep_lock.lock();
        // Publish `detached` and clear pinned entries under `pin_updates`,
        // which excludes racing `insert_pinned` and `unpin_file` calls.
        {
            let _update = self.pin_updates.lock();
            if self.detached.swap(true, Ordering::AcqRel) {
                return;
            }
            self.pinned.store(Arc::new(PinnedBlocks::default()));
            self.pinned_mask.store(0, Ordering::Release);
        }
        let files = self.pool.index.take_member(self.member);
        for (file_number, offsets) in files {
            for offset in offsets {
                let key = (self.member, file_number, offset);
                self.pool.invalidate_key(&key);
            }
        }
    }

    /// Bytes currently pinned by this member.
    pub fn pinned_bytes(&self) -> u64 {
        self.pinned.load().bytes
    }

    /// Approximate entry count across both pool stores for all members, plus
    /// this member's pinned entries. A detached view reports zero.
    pub fn entry_count(&self) -> u64 {
        if self.detached.load(Ordering::Relaxed) {
            return 0;
        }
        self.pool.entry_count() + self.pinned.load().entries.len() as u64
    }
}

impl Drop for BlockCache {
    fn drop(&mut self) {
        self.detach();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn scalar_sst_read_probes_each_cache_key_once() {
        use crate::{DB, DbOptions, ReadOptions};

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.ingest_sorted([(b"k", b"value")]).unwrap();
        for admit in [false, false, true, true] {
            let opts = ReadOptions::default().with_fill_cache(admit);
            CACHE_PROBES.set(0);
            let value = db.get_pinned_with_options(&opts, b"k").unwrap().unwrap();
            assert_eq!(value.as_ref(), b"value");
            assert_eq!(CACHE_PROBES.get(), 2, "one index and one data lookup");
        }
    }

    #[test]
    fn empty_blocks_and_spare_capacity_count_toward_the_limit() {
        let cache = BlockCache::new(1);
        for offset in 0..16 {
            cache.insert(1, offset, Vec::new());
        }
        cache.insert(2, 0, Vec::with_capacity(4096));
        cache.pool.run_pending_tasks();
        assert!(cache.entry_count() <= 1);
        assert!(cache.get(2, 0).is_none());
        let tracked: usize = cache
            .pool
            .index
            .shards
            .iter()
            .map(|shard| shard.lock().values().map(HashSet::len).sum::<usize>())
            .sum();
        assert!(tracked <= 1);
    }

    #[test]
    fn eviction_during_insert_prunes_reverse_offsets() {
        let cache = BlockCache::new(1);
        for offset in 0..1024 {
            // Each one-byte insert evicts the preceding block synchronously.
            cache.insert(1, offset, vec![7]);
        }
        assert_eq!(cache.entry_count(), 1);
        assert_eq!(*cache.get(1, 1023).unwrap(), vec![7]);
        {
            let shard =
                cache.pool.index.shards[FileOffsetsIndex::shard_for(cache.member, 1)].lock();
            let offsets = shard.get(&(cache.member, 1)).unwrap();
            assert_eq!(offsets.len(), 1);
            assert!(offsets.contains(&1023));
        }
        cache.invalidate_file(1);
        assert_eq!(cache.entry_count(), 0);
        for shard in &cache.pool.index.shards {
            assert!(shard.lock().is_empty());
        }
    }

    #[test]
    fn test_lru_segments_scale_with_capacity() {
        assert_eq!(lru_segments(0), 1);
        assert_eq!(lru_segments(4096), 1);
        assert_eq!(lru_segments(1024 * 1024), 1);
        assert_eq!(lru_segments(5 * 1024 * 1024), 4);
        assert_eq!(lru_segments(8 * 1024 * 1024), 8);
        assert_eq!(lru_segments(63 * 1024 * 1024), 32);
        assert_eq!(lru_segments(64 * 1024 * 1024), MAX_LRU_SEGMENTS);
        assert_eq!(lru_segments(u64::MAX), MAX_LRU_SEGMENTS);

        for capacity in [5, 6, 31, 63].map(|mib| mib * 1024 * 1024) {
            let segments = lru_segments(capacity);
            assert!(segments.is_power_of_two());
            assert!(
                capacity.div_ceil(segments as u64) >= MIN_LRU_SEGMENT_CAPACITY,
                "capacity {capacity} across {segments} segments fell below the admission floor"
            );
        }
    }

    #[test]
    fn test_cache_capacity_of_one_block_admits_that_block() {
        let cache = BlockCache::new(4096);
        cache.insert(1, 0, vec![0xAB; 4096]);
        cache.pool.run_pending_tasks();

        assert_eq!(*cache.get(1, 0).unwrap(), vec![0xAB; 4096]);
    }

    #[test]
    fn test_block_cache_basic() {
        let cache = BlockCache::new(1024 * 1024); // 1MB

        // Insert
        cache.insert(1, 0, vec![1, 2, 3]);
        cache.insert(1, 4096, vec![4, 5, 6]);
        cache.insert(2, 0, vec![7, 8, 9]);

        // Lookup
        assert_eq!(*cache.get(1, 0).unwrap(), vec![1, 2, 3]);
        assert_eq!(*cache.get(1, 4096).unwrap(), vec![4, 5, 6]);
        assert_eq!(*cache.get(2, 0).unwrap(), vec![7, 8, 9]);

        // Miss
        assert!(cache.get(3, 0).is_none());
    }

    #[test]
    fn test_block_cache_pinned_fast_path() {
        let cache = BlockCache::new(1024 * 1024);

        // An empty pin snapshot still misses cleanly.
        assert_eq!(cache.pinned.load().entries.len(), 0);
        assert!(cache.get(1, 0).is_none());

        // Publishing a pin makes it immediately visible via get().
        cache.insert_pinned(1, 0, vec![9, 9, 9]);
        assert_eq!(cache.pinned.load().entries.len(), 1);
        assert_eq!(*cache.get(1, 0).unwrap(), vec![9, 9, 9]);

        // Re-pinning the same key must not double-count.
        cache.insert_pinned(1, 0, vec![9, 9, 9]);
        assert_eq!(cache.pinned.load().entries.len(), 1);

        // A normal (non-pinned) insert for another key does not change the pins,
        // and is still reachable once the fast path falls through to Clock.
        cache.insert(2, 0, vec![1, 2, 3]);
        assert_eq!(cache.pinned.load().entries.len(), 1);
        assert_eq!(*cache.get(2, 0).unwrap(), vec![1, 2, 3]);

        // Unpinning publishes an empty snapshot; pinned entries are never
        // mirrored into the Clock store, so the lookup now misses entirely.
        cache.unpin_file(1);
        assert_eq!(cache.pinned.load().entries.len(), 0);
        assert!(cache.get(1, 0).is_none());
    }

    #[test]
    fn pinned_and_lru_reads_do_not_wait_for_pin_updates() {
        use std::{sync::mpsc, time::Duration};

        let cache = BlockCache::new(1024 * 1024);
        cache.insert_pinned(1, 0, vec![1]);
        cache.insert(2, 0, vec![2]);
        let update = cache.pin_updates.lock();
        thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let cache = &cache;
            scope.spawn(move || {
                let result = (cache.get(1, 0), cache.get(2, 0));
                tx.send(result).unwrap();
            });
            let result = rx.recv_timeout(Duration::from_secs(5));
            // Release before asserting so a regression cannot hang scope join.
            drop(update);
            let (pinned, lru) = result.expect("read waited for pin update lock");
            assert_eq!(pinned.as_deref(), Some(&vec![1]));
            assert_eq!(lru.as_deref(), Some(&vec![2]));
        });
    }

    #[test]
    fn concurrent_pin_updates_preserve_other_files_and_retired_blocks() {
        use std::sync::Barrier;

        let cache = BlockCache::new(1024 * 1024);
        cache.insert_pinned(0, 0, vec![0]);
        let retired = cache.pinned.load_full();
        let barrier = Barrier::new(9);
        thread::scope(|scope| {
            for file in 1..=8 {
                let (cache, barrier) = (&cache, &barrier);
                scope.spawn(move || {
                    barrier.wait();
                    cache.insert_pinned(file, 0, vec![file as u8; file as usize]);
                });
            }
            barrier.wait();
            cache.unpin_file(0);
        });
        assert!(cache.get(0, 0).is_none());
        assert_eq!(
            retired.entries.get(&(0, 0)).unwrap().0.raw_arc().as_slice(),
            &[0]
        );
        for file in 1..=8 {
            assert_eq!(
                cache.get(file, 0).unwrap().as_slice(),
                vec![file as u8; file as usize]
            );
        }
        assert_eq!(cache.pinned.load().entries.len(), 8);
        assert_eq!(cache.pinned_bytes(), 36);

        let barrier = Barrier::new(9);
        thread::scope(|scope| {
            for file in 1..=8 {
                let (cache, barrier) = (&cache, &barrier);
                scope.spawn(move || {
                    barrier.wait();
                    cache.insert_pinned(file, 0, vec![9]);
                    cache.unpin_file(file);
                });
            }
            barrier.wait();
            cache.detach();
        });
        assert!(cache.pinned.load().entries.is_empty());
        assert_eq!(cache.pinned_bytes(), 0);
    }

    #[test]
    fn test_block_cache_unpin_file_multiple_pinned_entries() {
        let cache = BlockCache::new(1024 * 1024);
        cache.insert_pinned(1, 0, vec![1]);
        cache.insert_pinned(1, 4096, vec![2]);
        cache.insert_pinned(2, 0, vec![3]);
        assert_eq!(cache.pinned.load().entries.len(), 3);

        // Unpinning one file must decrement by exactly the number of entries
        // removed for that file, leaving other files' pinned entries intact.
        cache.unpin_file(1);
        assert_eq!(cache.pinned.load().entries.len(), 1);
        assert!(cache.get(1, 0).is_none());
        assert!(cache.get(1, 4096).is_none());
        assert_eq!(*cache.get(2, 0).unwrap(), vec![3]);
    }

    #[test]
    fn test_pool_members_never_collide() {
        // The wrong-data guard: two members both own "file 5, offset 0"
        // with different contents; each must read back exactly its own,
        // for unpinned and pinned entries alike.
        let pool = Arc::new(BlockCachePool::new(1024 * 1024));
        let a = pool.attach();
        let b = pool.attach();

        a.insert(5, 0, vec![0xAA]);
        b.insert(5, 0, vec![0xBB]);
        assert_eq!(*a.get(5, 0).unwrap(), vec![0xAA]);
        assert_eq!(*b.get(5, 0).unwrap(), vec![0xBB]);

        a.insert_pinned(6, 0, vec![0xA1]);
        b.insert_pinned(6, 0, vec![0xB1]);
        assert_eq!(*a.get(6, 0).unwrap(), vec![0xA1]);
        assert_eq!(*b.get(6, 0).unwrap(), vec![0xB1]);

        // Per-member file invalidation must not cross members.
        a.invalidate_file(5);
        assert!(a.get(5, 0).is_none());
        assert_eq!(*b.get(5, 0).unwrap(), vec![0xBB]);
        a.unpin_file(6);
        assert!(a.get(6, 0).is_none());
        assert_eq!(*b.get(6, 0).unwrap(), vec![0xB1]);
    }

    #[test]
    fn test_pool_detach_sweeps_only_the_member() {
        let pool = Arc::new(BlockCachePool::new(1024 * 1024));
        let a = pool.attach();
        let b = pool.attach();

        a.insert(1, 0, vec![1]);
        a.insert(2, 0, vec![2]);
        a.insert_pinned(3, 0, vec![3]);
        b.insert(1, 0, vec![9]);
        b.insert_pinned(3, 0, vec![8]);

        a.detach();

        // Every entry of `a` is gone — pinned included.
        assert!(a.get(1, 0).is_none());
        assert!(a.get(2, 0).is_none());
        assert!(a.get(3, 0).is_none());
        assert_eq!(a.pinned_bytes(), 0);
        assert_eq!(a.entry_count(), 0);

        // `b` is untouched.
        assert_eq!(*b.get(1, 0).unwrap(), vec![9]);
        assert_eq!(*b.get(3, 0).unwrap(), vec![8]);
        assert_eq!(b.pinned.load().entries.len(), 1);

        // The detached view is a permanent cache-bypass.
        let arc = a.insert(4, 0, vec![4]);
        assert_eq!(*arc, vec![4]); // data still returned to the caller
        assert!(a.get(4, 0).is_none());
        let arc = a.insert_pinned(5, 0, vec![5]);
        assert_eq!(*arc, vec![5]);
        assert!(a.get(5, 0).is_none());
        assert_eq!(a.pinned.load().entries.len(), 0); // no leak

        // Idempotent.
        a.detach();
        assert_eq!(*b.get(1, 0).unwrap(), vec![9]);
    }

    #[test]
    fn test_pinned_bytes_accounting() {
        let cache = BlockCache::new(1024 * 1024);
        assert_eq!(cache.pinned_bytes(), 0);

        cache.insert_pinned(1, 0, vec![0; 100]);
        assert_eq!(cache.pinned_bytes(), 100);

        // Replacement adjusts by the delta, both directions.
        cache.insert_pinned(1, 0, vec![0; 150]);
        assert_eq!(cache.pinned_bytes(), 150);
        cache.insert_pinned(1, 0, vec![0; 60]);
        assert_eq!(cache.pinned_bytes(), 60);

        cache.insert_pinned(2, 0, vec![0; 40]);
        assert_eq!(cache.pinned_bytes(), 100);

        cache.unpin_file(1);
        assert_eq!(cache.pinned_bytes(), 40);
        cache.unpin_file(2);
        assert_eq!(cache.pinned_bytes(), 0);
    }

    #[test]
    fn test_disabled_pool_disables_every_member() {
        let pool = Arc::new(BlockCachePool::new(0));
        let a = pool.attach();
        let arc = a.insert(1, 0, vec![1, 2, 3]);
        assert_eq!(*arc, vec![1, 2, 3]); // passthrough
        assert!(a.get(1, 0).is_none());
        let arc = a.insert_pinned(1, 0, vec![4]);
        assert_eq!(*arc, vec![4]);
        assert!(a.get(1, 0).is_none());
        assert_eq!(a.entry_count(), 0);
        assert_eq!(
            pool.usage(),
            BlockCachePoolUsage {
                segmented_capacity_bytes: 0,
                overflow_capacity_bytes: 0,
                segmented_weighted_bytes: 0,
                overflow_weighted_bytes: 0,
            }
        );
    }

    #[test]
    fn oversized_block_above_segment_share_is_retained_and_invalidated() {
        // Default 64 MiB pool splits `inner` into 64 segments (1 MiB each).
        // A 2 MiB block must still be retained via the pool overflow store.
        let pool = Arc::new(BlockCachePool::new(64 * 1024 * 1024));
        let cache = pool.attach();
        cache.insert(7, 0, vec![0xCD; 2 * 1024 * 1024]);
        pool.run_pending_tasks();
        assert_eq!(cache.entry_count(), 1);
        assert_eq!(cache.get(7, 0).unwrap().len(), 2 * 1024 * 1024);

        cache.invalidate_file(7);
        assert!(cache.get(7, 0).is_none());
        assert_eq!(cache.entry_count(), 0);

        cache.insert(8, 0, vec![0xEF; 2 * 1024 * 1024]);
        pool.run_pending_tasks();
        assert_eq!(cache.entry_count(), 1);
        cache.detach();
        assert!(cache.get(8, 0).is_none());
        assert_eq!(pool.entry_count(), 0);
    }

    #[test]
    fn first_overflow_insert_racing_invalidate_file_is_not_stranded() {
        let pool = Arc::new(BlockCachePool::new(64 * 1024 * 1024));
        let cache = Arc::new(pool.attach());
        let cache_for_hook = Arc::clone(&cache);
        BEFORE_TAKE_FILE.with(|cell| {
            *cell.borrow_mut() = Some(Box::new(move || {
                cache_for_hook.insert(7, 0, vec![0xAB; 2 * 1024 * 1024]);
            }));
        });

        cache.invalidate_file(7);
        let hit_after_invalidate = cache.get(7, 0).is_some();

        cache.detach();
        pool.run_pending_tasks();
        assert!(
            !hit_after_invalidate,
            "invalidate_file left first oversized block readable"
        );
        assert_eq!(pool.entry_count(), 0);
        assert_eq!(pool.usage().overflow_weighted_bytes, 0);
    }

    #[test]
    fn clock_eviction_retains_referenced_blocks_and_borrows_in_place() {
        // Single-segment pool (300 bytes) holding at most three 100-byte blocks.
        let cache = BlockCache::new(300);
        for offset in 0..3u64 {
            cache.insert(1, offset, vec![offset as u8; 100]);
        }
        assert_eq!(cache.entry_count(), 3);

        // Clear all reference bits via one sweep, then touch offset 0 via `with_cached_arc`.
        {
            let shard = cache.pool.inner[0].shard.read();
            for slot in &shard.slots {
                slot.referenced.store(false, Ordering::Relaxed);
            }
        }
        let strong_during_borrow = cache
            .with_cached_arc(1, 0, Arc::strong_count)
            .expect("offset 0 cached");
        assert_eq!(
            strong_during_borrow, 1,
            "with_cached_arc must borrow without cloning Arc<CachedBlock>"
        );

        // Admitting offset 3 must evict an unreferenced block (offset 1) and keep offset 0.
        cache.insert(1, 3, vec![3; 100]);
        assert_eq!(cache.entry_count(), 3);
        assert!(cache.get(1, 0).is_some());
        assert!(cache.get(1, 3).is_some());
        assert!(cache.get(1, 1).is_none());
    }

    #[test]
    fn cross_tier_and_oversized_replacements_keep_file_index_consistent() {
        let pool = Arc::new(BlockCachePool::new(64 * 1024 * 1024));
        let cache = Arc::new(pool.attach());

        // Transition same key main -> overflow -> main -> over-capacity -> main,
        // including concurrent threads racing across tiers.
        let threads: Vec<_> = (0..4)
            .map(|t| {
                let c = Arc::clone(&cache);
                thread::spawn(move || {
                    for step in 0..32u32 {
                        let size = match (t + step) % 3 {
                            0 => 1024,
                            1 => 2 * 1024 * 1024,
                            _ => 70 * 1024 * 1024,
                        };
                        c.insert(1, 0, vec![step as u8; size]);
                    }
                })
            })
            .collect();
        for handle in threads {
            handle.join().unwrap();
        }

        // Ensure a valid entry is resident, then verify `invalidate_file` and `detach`
        // sweep both tiers cleanly with zero stranded entries.
        cache.insert(1, 0, vec![0x5A; 2 * 1024 * 1024]);
        cache.insert(1, 0, vec![0xA5; 512]);
        assert_eq!(pool.entry_count(), 1);
        cache.invalidate_file(1);
        assert!(cache.get(1, 0).is_none());
        assert_eq!(pool.entry_count(), 0);

        cache.insert(2, 0, vec![0xCC; 2 * 1024 * 1024]);
        assert_eq!(pool.entry_count(), 1);
        cache.detach();
        assert_eq!(pool.entry_count(), 0);
        assert_eq!(pool.usage().segmented_weighted_bytes, 0);
        assert_eq!(pool.usage().overflow_weighted_bytes, 0);
        assert_eq!(pool.overflow_entries.load(Ordering::Acquire), 0);
        assert!(
            pool.inner
                .iter()
                .all(|seg| seg.overflow_entries.load(Ordering::Acquire) == 0)
        );
    }

    #[test]
    fn overflow_replacement_after_take_file_prunes_reverse_index_and_overflow_count() {
        let pool = Arc::new(BlockCachePool::new(64 * 1024 * 1024));
        let cache = Arc::new(pool.attach());
        cache.insert(7, 0, vec![0x11; 512]);

        let cache_for_hook = Arc::clone(&cache);
        AFTER_TAKE_FILE.with(|cell| {
            *cell.borrow_mut() = Some(Box::new(move || {
                // `take_file` drains only the reverse index; the segmented
                // tier still holds `(member, 7, 0)`. The concurrent overflow
                // admission therefore replaces that live segmented entry
                // (`seg.remove_key == true`, `replaced == true`) and skips
                // `index.add`; `invalidate_file` then removes the moved
                // overflow entry through `invalidate_key`.
                cache_for_hook.insert(7, 0, vec![0x22; 2 * 1024 * 1024]);
            }));
        });

        cache.invalidate_file(7);
        assert!(cache.get(7, 0).is_none());
        assert_eq!(pool.entry_count(), 0);
        assert_eq!(pool.usage().overflow_weighted_bytes, 0);
        assert_eq!(pool.overflow_entries.load(Ordering::Acquire), 0);
        for shard in &pool.index.shards {
            assert!(
                shard.lock().is_empty(),
                "reverse index leaked retired offset after take_file race"
            );
        }
    }

    #[test]
    fn concurrent_invalidate_file_waits_for_first_sweep_to_remove_block() {
        use std::sync::mpsc;
        use std::thread;
        use std::time::Duration;

        let pool = Arc::new(BlockCachePool::new(8 * 1024 * 1024));
        let a = Arc::new(pool.attach());
        let b = Arc::new(pool.attach());
        a.insert(1, 0, vec![0xaa; 512]);
        b.insert(1, 0, vec![0xbb; 512]);

        let (paused_tx, paused_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let a1 = Arc::clone(&a);
        let first = thread::spawn(move || {
            AFTER_TAKE_FILE.with(|cell| {
                *cell.borrow_mut() = Some(Box::new(move || {
                    paused_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                }));
            });
            a1.invalidate_file(1);
        });

        paused_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let (second_done_tx, second_done_rx) = mpsc::channel();
        let a2 = Arc::clone(&a);
        let second = thread::spawn(move || {
            a2.invalidate_file(1);
            let hit = a2.get(1, 0);
            second_done_tx.send(hit).unwrap();
        });

        // Second invalidation must not return before first finishes sweeping.
        assert!(
            second_done_rx
                .recv_timeout(Duration::from_millis(50))
                .is_err(),
            "second invalidate_file returned while first sweep was still paused"
        );
        release_tx.send(()).unwrap();

        let hit = second_done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("second invalidate_file did not complete");
        assert!(
            hit.is_none(),
            "lookup after second invalidate_file must miss"
        );
        first.join().unwrap();
        second.join().unwrap();
        assert_eq!(b.get(1, 0).as_deref(), Some(&vec![0xbb; 512]));
    }

    #[test]
    fn concurrent_detach_waits_for_first_sweep_to_clear_member_charges() {
        use std::sync::mpsc;
        use std::thread;
        use std::time::Duration;

        let pool = Arc::new(BlockCachePool::new(8 * 1024 * 1024));
        let a = Arc::new(pool.attach());
        let b = Arc::new(pool.attach());
        a.insert(1, 0, vec![0xaa; 512]);
        a.insert_pinned(2, 0, vec![0xcc; 256]);
        b.insert(1, 0, vec![0xbb; 512]);
        let b_charge =
            pool.usage().segmented_weighted_bytes - (a.get(1, 0).unwrap().capacity() as u64);

        let (paused_tx, paused_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let a1 = Arc::clone(&a);
        let first = thread::spawn(move || {
            AFTER_TAKE_MEMBER.with(|cell| {
                *cell.borrow_mut() = Some(Box::new(move || {
                    paused_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                }));
            });
            a1.detach();
        });

        paused_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let (second_done_tx, second_done_rx) = mpsc::channel();
        let a2 = Arc::clone(&a);
        let pool2 = Arc::clone(&pool);
        let second = thread::spawn(move || {
            a2.detach();
            second_done_tx
                .send((a2.pinned_bytes(), pool2.usage().segmented_weighted_bytes))
                .unwrap();
        });

        assert!(
            second_done_rx
                .recv_timeout(Duration::from_millis(50))
                .is_err(),
            "second detach returned while first detach sweep was still paused"
        );
        release_tx.send(()).unwrap();

        let (pinned_after, seg_after) = second_done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("second detach did not complete");
        assert_eq!(pinned_after, 0);
        assert_eq!(seg_after, b_charge);
        first.join().unwrap();
        second.join().unwrap();
        assert_eq!(b.get(1, 0).as_deref(), Some(&vec![0xbb; 512]));
    }
}
