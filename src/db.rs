//! Core DB implementation with WAL, MemTable, SST, MANIFEST, and Iterator.

pub(crate) mod directory;
mod flush;
mod ingest;
mod memory;
mod read;
mod snapshot;
use flush::{FlushContext, FlushQueue};
pub use memory::DbMemoryUsage;
use read::ReadState;
use snapshot::NEXT_DB_ID;
pub use snapshot::{ArcSnapshot, Snapshot, SnapshotRef};

use std::{
    collections::{HashSet, VecDeque},
    fs::{self, OpenOptions},
    io, mem,
    panic::{AssertUnwindSafe, catch_unwind},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use arc_swap::ArcSwap;
use parking_lot::{Condvar, Mutex, MutexGuard, RwLock};

use crate::cache::block_cache::BlockCache;
use crate::cache::table_cache::TableCache;
use crate::compaction::LeveledCompaction;
use crate::compaction::leveled::{CompactionContext, CompactionHint, PostCompactionCleanup};
use crate::error::{Error, Result, ResultExt};
use crate::iterator::db_iter::DBIterator;
use crate::iterator::level_iter::LevelIterator;
use crate::iterator::merge::IterSource;
use crate::manifest::file_numbers::{FileNumbers, PendingSsts};
use crate::manifest::version::Version;
use crate::manifest::version_edit::{FileMetaData, VersionEdit};
use crate::manifest::version_set::{
    StoreFileKind, VersionSet, confirm_manifest_durable, parse_store_file_name,
    sync_new_sst_parent_dir,
};
use crate::memtable::MemTable;
use crate::memtable::skiplist::MemTableCursorIter;
use crate::options::{
    CompactionFilter, CompactionFilterDecision, DbOptions, DurabilityMode, ReadOptions,
    WriteOptions,
};
use crate::rate_limiter::RateLimiter;
use crate::sst::SstBuilds;
use crate::sst::filter::BloomFilter;
use crate::sst::table_builder::{
    MAX_RANGE_STRIPES, META_BLOCK_SPLIT_THRESHOLD, TableBuildOptions, TableBuildResult,
    TableBuilder,
};
use crate::sst::table_reader::TableIterator;
use crate::stats::DbStats;
use crate::types::{
    self, MAX_RANGE_DELETE_SIZE, MAX_SEQUENCE_NUMBER, MAX_USER_KEY_SIZE, MAX_WRITE_ENTRY_SIZE,
    SequenceNumber, ValueType, WriteBatch, WriteBatchWithIndex, range_is_empty,
    tombstone_overlaps_bounds,
};
use crate::wal::{WalReader, WalWriter};
use crate::{PinnedSlice, options::IterConfig};

/// Maximum number of dead-key registrations probed for auto-pruning after
/// each flush. Bounds the extra read work per pass; the probes run off the
/// writer-serializing paths (explicit `flush()` prunes after releasing the
/// write-queue lock; an auto-flush leader prunes after waking its waiters).
/// Explicit `compact()` / `compact_range()` calls prune without a cap.
const DEAD_KEY_PRUNE_PER_FLUSH: usize = 1024;

/// How many settled dead keys `prune_settled_dead_keys` re-verifies per
/// `write_queue` acquisition. Only each key's own re-verify-and-remove pair
/// needs to be atomic against concurrent writes, so the locked phase is
/// chunked: writers wait at most one chunk of lookups instead of the whole
/// (uncapped, for explicit `compact`/`compact_range`) settled list.
const DEAD_KEY_RECONFIRM_CHUNK: usize = 64;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
enum DeadKeySweepState {
    Idle,
    Pending,
    Running,
    RunningPending,
}

impl DeadKeySweepState {
    fn from_raw(state: u8) -> Self {
        match state {
            value if value == Self::Idle as u8 => Self::Idle,
            value if value == Self::Pending as u8 => Self::Pending,
            value if value == Self::Running as u8 => Self::Running,
            value if value == Self::RunningPending as u8 => Self::RunningPending,
            _ => unreachable!("invalid dead-key sweep state"),
        }
    }
}

/// Coalesces sweep requests without losing work queued during a running pass.
struct DeadKeySweepScheduler {
    state: AtomicU8,
    /// Registrations that were live when a threshold crossing last requested
    /// a sweep and have not been pruned since. SST publication re-arms a sweep
    /// only while this set is non-empty, so a request cannot migrate to a
    /// registration that never reached `lazy_delete_compaction_threshold`
    /// after the crossing cohort was partially pruned.
    ///
    /// This is always a subset of the registry and is mutated only while the
    /// registry's write lock is held; `rearm_dead_key_sweep` reads it while
    /// holding the registry's read lock, so membership and the registry are
    /// observed together.
    owed: Mutex<HashSet<Vec<u8>>>,
    /// Per-DB seams for scheduling real workers without affecting other tests.
    #[cfg(test)]
    before_deferred_finish: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Runs at the top of `rearm_dead_key_sweep`, before either the registry
    /// or the owed set is read. A regression test uses it to hand the
    /// contested state to a mutator deterministically.
    #[cfg(test)]
    before_rearm_decision: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    completed_passes: AtomicUsize,
    #[cfg(test)]
    started_sweeps: AtomicUsize,
    /// Cohort keys visited by the last marking calls (test observation). A
    /// batch registration above the threshold must mark only its own keys, not
    /// rescan the registry.
    #[cfg(test)]
    cohort_examined: AtomicUsize,
}

impl DeadKeySweepScheduler {
    fn new() -> Self {
        Self {
            state: AtomicU8::new(DeadKeySweepState::Idle as u8),
            owed: Mutex::new(HashSet::new()),
            #[cfg(test)]
            before_deferred_finish: Mutex::new(None),
            #[cfg(test)]
            before_rearm_decision: Mutex::new(None),
            #[cfg(test)]
            completed_passes: AtomicUsize::new(0),
            #[cfg(test)]
            started_sweeps: AtomicUsize::new(0),
            #[cfg(test)]
            cohort_examined: AtomicUsize::new(0),
        }
    }

    /// Add one registration to the owed cohort. The caller holds the registry
    /// write lock; a registration made while the registry is already at or
    /// above the threshold joins the cohort that the pending sweep covers.
    fn mark_owed(&self, key: &[u8]) {
        #[cfg(test)]
        self.cohort_examined.fetch_add(1, Ordering::Relaxed);
        self.owed.lock().insert(key.to_vec());
    }

    /// Add each key in `keys` to the owed cohort, skipping keys already owed.
    /// The caller holds the registry write lock.
    fn mark_owed_many<'a>(&self, keys: impl IntoIterator<Item = &'a [u8]>) {
        let mut owed = self.owed.lock();
        for key in keys {
            #[cfg(test)]
            self.cohort_examined.fetch_add(1, Ordering::Relaxed);
            if !owed.contains(key) {
                owed.insert(key.to_vec());
            }
        }
    }

    /// Record that `keys` (the whole registry at the moment a threshold was
    /// crossed) are owed a sweep. The caller holds the registry write lock.
    fn mark_cohort(&self, keys: &HashSet<Vec<u8>>) {
        let mut owed = self.owed.lock();
        // Once the registry is at or above the threshold the cohort already
        // contains every live registration, so re-adding the whole registry on
        // each batch would clone it for nothing. Only keys that are not owed
        // yet are new; they still need a copy because `owed` outlives the
        // registry entries it mirrors.
        for key in keys {
            #[cfg(test)]
            self.cohort_examined.fetch_add(1, Ordering::Relaxed);
            if !owed.contains(key) {
                owed.insert(key.clone());
            }
        }
    }

    /// Drop pruned registrations from the owed cohort. The caller holds the
    /// registry write lock.
    fn forget_owed<'a>(&self, keys: impl IntoIterator<Item = &'a Vec<u8>>) {
        let mut owed = self.owed.lock();
        for key in keys {
            owed.remove(key);
        }
        if owed.is_empty() {
            self.cancel_pending();
        }
    }

    /// Whether any registration that reached the threshold is still live.
    #[cfg(test)]
    fn is_owed(&self) -> bool {
        !self.owed.lock().is_empty()
    }

    /// Whether the owed cohort is non-empty and satisfies `predicate`.
    pub(super) fn is_owed_matching(
        &self,
        predicate: impl FnOnce(&HashSet<Vec<u8>>) -> bool,
    ) -> bool {
        let owed = self.owed.lock();
        !owed.is_empty() && predicate(&owed)
    }

    /// Clone owed registrations falling inside the inclusive user-key span
    /// `[lower, upper]`. The caller holds at least the registry read lock.
    pub(super) fn owed_in_inclusive_range(&self, lower: &[u8], upper: &[u8]) -> Vec<Vec<u8>> {
        self.owed
            .lock()
            .iter()
            .filter(|k| k.as_slice() >= lower && k.as_slice() <= upper)
            .cloned()
            .collect()
    }

    /// Forget the threshold-triggered sweep once no registrations remain.
    fn clear_request(&self) {
        self.owed.lock().clear();
        self.cancel_pending();
    }

    fn cancel_pending(&self) {
        let _ = self
            .state
            .try_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                match DeadKeySweepState::from_raw(state) {
                    DeadKeySweepState::Pending => Some(DeadKeySweepState::Idle as u8),
                    DeadKeySweepState::RunningPending => Some(DeadKeySweepState::Running as u8),
                    _ => None,
                }
            });
    }

    fn queue(&self) {
        let _ = self
            .state
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                match DeadKeySweepState::from_raw(current) {
                    DeadKeySweepState::Idle => Some(DeadKeySweepState::Pending as u8),
                    DeadKeySweepState::Running => Some(DeadKeySweepState::RunningPending as u8),
                    DeadKeySweepState::Pending | DeadKeySweepState::RunningPending => None,
                }
            });
    }

    fn is_pending(&self) -> bool {
        DeadKeySweepState::from_raw(self.state.load(Ordering::Acquire))
            == DeadKeySweepState::Pending
    }

    fn try_start(&self) -> bool {
        let owed = self.owed.lock();
        if owed.is_empty() {
            self.cancel_pending();
            return false;
        }
        let started = self
            .state
            .compare_exchange(
                DeadKeySweepState::Pending as u8,
                DeadKeySweepState::Running as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok();
        #[cfg(test)]
        if started {
            self.started_sweeps.fetch_add(1, Ordering::Relaxed);
        }
        started
    }

    fn retry_if_running(&self) -> bool {
        match self
            .state
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                match DeadKeySweepState::from_raw(current) {
                    DeadKeySweepState::Running => Some(DeadKeySweepState::RunningPending as u8),
                    DeadKeySweepState::Idle
                    | DeadKeySweepState::Pending
                    | DeadKeySweepState::RunningPending => None,
                }
            }) {
            Ok(_) => true,
            Err(current) => matches!(
                DeadKeySweepState::from_raw(current),
                DeadKeySweepState::Pending | DeadKeySweepState::RunningPending
            ),
        }
    }

    fn retry_after_snapshot_release(&self) -> bool {
        self.retry_if_running()
    }

    fn finish(&self, retry: bool) {
        let owed = self.owed.lock();
        let owed_nonempty = !owed.is_empty();
        let _ = self
            .state
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                match DeadKeySweepState::from_raw(current) {
                    DeadKeySweepState::Running if retry && owed_nonempty => {
                        Some(DeadKeySweepState::Pending as u8)
                    }
                    DeadKeySweepState::Running => Some(DeadKeySweepState::Idle as u8),
                    DeadKeySweepState::RunningPending if owed_nonempty => {
                        Some(DeadKeySweepState::Pending as u8)
                    }
                    DeadKeySweepState::RunningPending => Some(DeadKeySweepState::Idle as u8),
                    DeadKeySweepState::Idle | DeadKeySweepState::Pending => None,
                }
            });
    }
}

/// Tracks active snapshots so compaction doesn't delete data still needed by readers.
struct SnapshotList {
    snapshots: Mutex<Vec<SequenceNumber>>,
    count: AtomicUsize,
    #[cfg(test)]
    range_stripe_limit: AtomicUsize,
}

impl SnapshotList {
    fn new() -> Self {
        Self {
            snapshots: Mutex::new(Vec::new()),
            count: AtomicUsize::new(0),
            #[cfg(test)]
            range_stripe_limit: AtomicUsize::new(MAX_RANGE_STRIPES),
        }
    }

    fn acquire(&self, seq: SequenceNumber) -> SequenceNumber {
        let mut snapshots = self.snapshots.lock();
        snapshots.push(seq);
        self.count.store(snapshots.len(), Ordering::Relaxed);
        seq
    }

    fn release(&self, seq: SequenceNumber) {
        let mut v = self.snapshots.lock();
        if v.last() == Some(&seq) {
            v.pop();
            self.count.store(v.len(), Ordering::Relaxed);
        } else if let Some(pos) = v.iter().rposition(|&s| s == seq) {
            v.swap_remove(pos);
            self.count.store(v.len(), Ordering::Relaxed);
        }
    }

    fn as_sorted_vec(&self) -> Vec<SequenceNumber> {
        let mut v = self.snapshots.lock().clone();
        v.sort_unstable();
        v.dedup();
        v
    }

    fn is_empty(&self) -> bool {
        self.snapshots.lock().is_empty()
    }
}

/// Lifecycle bitflags of a queued [`WriteRequest`].
const REQ_QUEUED: u8 = 0;
const STATE_PARKED: u8 = 1 << 0;
const STATE_IN_GROUP: u8 = 1 << 1;
const STATE_WAKE: u8 = 1 << 2;
const STATE_DONE: u8 = 1 << 3;

type WriteGroup = smallvec::SmallVec<[*mut WriteRequest; 16]>;

/// Group-commit identity and stage timings for an opt-in reported write.
///
/// Returned by [`DB::write_with_report`] and [`DB::write_and_snapshot_with_report`].
/// Ordinary writes do not sample wall-clock timers unless at least one batch
/// in the group requested a report.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteReport {
    /// Non-zero monotonically increasing identifier shared by all batches
    /// committed in the same write group, or `0` for an empty no-op batch.
    pub group_id: u64,
    /// Number of batches admitted and applied in this write group (`0` for an empty batch).
    pub group_size: usize,
    /// `true` when this report's request is the group's report leader: the
    /// group driver's own batch when that batch was admitted, otherwise the
    /// first admitted batch in the group. A `WalFence` driver (which carries
    /// no batch) and a driver batch rejected by `no_slowdown` capacity checks
    /// or the group admission budgets therefore mark the group's first
    /// admitted batch as leader. `false` for other admitted follower batches
    /// and for empty no-op batches, which bypass group commit. When only a
    /// subset of writers opt into [`DB::write_with_report`], deduplicate
    /// shared `wal_sync` timings by `group_id` rather than relying on
    /// `is_leader` alone.
    pub is_leader: bool,
    /// Highest sequence number assigned to this caller's batch, or the
    /// current committed sequence for an empty batch.
    pub sequence: SequenceNumber,
    /// Time spent waiting in the group-commit queue before completion or
    /// promotion to leader.
    pub queue_wait: Duration,
    /// Leader time spent encoding and buffering WAL records (plus OS-buffer
    /// flush when `WalSync` is not used) for this group.
    pub wal_append: Duration,
    /// Leader time spent inside `WalWriter::sync_data` (flushing buffered WAL
    /// bytes and calling `fdatasync`) when the group requested durable WAL sync,
    /// or [`Duration::ZERO`] otherwise.
    pub wal_sync: Duration,
    /// Leader time spent applying the group's batches to the active memtable.
    pub memtable_apply: Duration,
}

/// A pending write request for group commit.
struct WriteRequest {
    batch: WriteBatch,
    kind: WriteRequestKind,
    no_slowdown: bool,
    durability: DurabilityMode,
    wants_snapshot: bool,
    wants_report: bool,
    waiter: Option<thread::Thread>,
    result: Option<Result<()>>,
    snapshot: Option<ArcSnapshot>,
    report: Option<WriteReport>,
    state: AtomicU8,
}

#[derive(Clone, Copy)]
enum WriteRequestKind {
    Batch,
    WalFence { target_seq: u64 },
}

/// Group commit queue state. The `leader_active` flag prevents new arrivals
/// from becoming false "leaders" while the real leader holds `inner` lock.
struct WriteQueueState {
    waiting_barriers: usize,
    queue: VecDeque<*mut WriteRequest>,
    leader_active: bool,
}

// SAFETY: each pointer refers to a queued writer's live stack frame. While
// holding `write_queue`, an arriving writer that becomes a follower may inspect
// or wake an older queued request (`can_drain_with` reads its batch length and
// `wake_queue_head` clones its waiter and sets `STATE_WAKE`); after releasing
// the mutex to wait, its accesses are confined to its own stack-resident state,
// projecting `(*req_ptr).state` with Acquire loads and same-field atomic RMW
// until it observes `STATE_DONE`. The completing leader writes `result`, takes
// `waiter`, and swaps `STATE_DONE` with `AcqRel`; snapshot/report publication
// happens before that swap. After the swap neither the leader nor any
// non-owning thread dereferences the request pointer again, while the owning
// follower continues to access only its own stack-resident state to observe
// completion before returning. Neither side forms `&WriteRequest` or
// `&mut WriteRequest` while queued, preserving Stacked/Tree Borrows provenance.
unsafe impl Send for WriteQueueState {}

impl WriteQueueState {
    fn can_drain_with(&self, new_payload_len: usize, write_buffer_size: usize) -> bool {
        if self.queue.is_empty() {
            return true;
        }
        const MAX_WRITE_BATCH_GROUP_BYTES: usize = 16 << 20;
        let cap = (write_buffer_size / 2).min(MAX_WRITE_BATCH_GROUP_BYTES);
        let mut bytes = new_payload_len;
        if bytes > cap {
            return false;
        }
        for &request in &self.queue {
            // SAFETY: queued requests remain live until drained and completed.
            let len = unsafe { (*request).batch.payload.len() };
            bytes = bytes.saturating_add(len);
            if bytes > cap {
                return false;
            }
        }
        true
    }

    fn drain_group(&mut self, write_buffer_size: usize) -> WriteGroup {
        const MAX_WRITE_BATCH_GROUP_BYTES: usize = 16 << 20;
        let cap = (write_buffer_size / 2).min(MAX_WRITE_BATCH_GROUP_BYTES);
        let mut bytes = 0usize;
        #[cfg(feature = "bench-metrics")]
        let mut group_bytes = 0;
        let count = self
            .queue
            .iter()
            .enumerate()
            .take_while(|&(i, &request)| {
                // SAFETY: the owner's stack frame remains live and its batch is
                // immutable until the leader completes the request.
                let batch = unsafe { &(*request).batch };
                bytes = bytes.saturating_add(batch.payload.len());
                // A single batch is atomic and may exceed the group limit.
                let admitted = i == 0 || bytes <= cap;
                #[cfg(feature = "bench-metrics")]
                if admitted {
                    group_bytes = bytes as u64;
                }
                admitted
            })
            .count();
        #[cfg(feature = "bench-metrics")]
        crate::profile::record(|p| {
            p.groups += 1;
            p.requests += count as u64;
            p.payload_bytes += group_bytes;
            p.max_group_requests = p.max_group_requests.max(count as u64);
            p.max_group_bytes = p.max_group_bytes.max(group_bytes);
        });
        let group: WriteGroup = self.queue.drain(..count).collect();
        for &rp in &group {
            // SAFETY: drained requests remain live until `complete_write_group`
            // swaps `STATE_DONE`.
            unsafe {
                (*rp).state.fetch_or(STATE_IN_GROUP, Ordering::AcqRel);
            }
        }
        group
    }
}

/// RAII guard holding `write_queue` after draining any in-flight write leader.
/// Unless converted into write leadership via [`Self::claim_leadership`],
/// dropping the guard wakes the head queued writer when no leader or other
/// barrier remains active.
pub(super) struct WriteBarrier<'a> {
    wq: Option<MutexGuard<'a, WriteQueueState>>,
}

impl WriteBarrier<'_> {
    pub(super) fn claim_leadership(&mut self) {
        if let Some(ref mut wq) = self.wq {
            wq.leader_active = true;
        }
    }
}

impl Drop for WriteBarrier<'_> {
    fn drop(&mut self) {
        if let Some(wq) = self.wq.take() {
            let wake = if !wq.leader_active && wq.waiting_barriers == 0 {
                DB::wake_queue_head(&wq)
            } else {
                None
            };
            drop(wq);
            if let Some(t) = wake {
                t.unpark();
            }
        }
    }
}

fn acquire_write_barrier_on<'a>(
    write_queue: &'a Mutex<WriteQueueState>,
    write_cv: &Condvar,
) -> WriteBarrier<'a> {
    let mut wq = write_queue.lock();
    if wq.leader_active {
        wq.waiting_barriers += 1;
        while wq.leader_active {
            write_cv.wait(&mut wq);
        }
        wq.waiting_barriers -= 1;
        if wq.waiting_barriers > 0 {
            write_cv.notify_all();
        }
    }
    WriteBarrier { wq: Some(wq) }
}

struct DeadKeyPruneCtx<'a> {
    read: &'a ReadState,
    write_queue: &'a Mutex<WriteQueueState>,
    write_cv: &'a Condvar,
    dead_keys: &'a RwLock<HashSet<Vec<u8>>>,
    filtered_dead_keys: &'a Mutex<HashSet<Vec<u8>>>,
    dead_key_sweep: &'a DeadKeySweepScheduler,
}

impl DeadKeyPruneCtx<'_> {
    /// Probe `candidates` for absence outside locks, then re-verify in
    /// `DEAD_KEY_RECONFIRM_CHUNK` batches under `write_queue` before pruning from
    /// `dead_keys` and `dead_key_sweep.owed`. Exits early when `should_stop()`
    /// returns true.
    fn prune_candidates(&self, candidates: Vec<Vec<u8>>, should_stop: impl Fn() -> bool) {
        if candidates.is_empty() || should_stop() {
            return;
        }
        // One-shot probes: don't let them evict hot blocks from the cache.
        let read_options = ReadOptions {
            fill_cache: false,
            ..ReadOptions::default()
        };
        // Existence only: `point_lookup::<usize>` projects `usize` at the
        // visible entry, so a wide value is never copied into a fresh `Vec`.
        let mut settled = Vec::new();
        for key in candidates {
            if should_stop() {
                return;
            }
            if matches!(
                self.read.point_lookup::<usize>(&read_options, &key),
                Ok(None)
            ) {
                settled.push(key);
            }
        }
        if settled.is_empty() {
            return;
        }

        // Test-only: let a regression test deterministically run a
        // concurrent write right here — after the absence probe above but
        // before the re-verify-and-remove step below.
        #[cfg(test)]
        if let Some(hook) = PRUNE_SETTLED_RACE_HOOK.with(|h| h.borrow_mut().take()) {
            hook();
        }

        // The probe above is a lock-free, unlocked scan so a large candidate
        // set never stalls writers — but that leaves a check-then-act gap: a
        // concurrent put/write_batch can commit a new version of a key we
        // just saw absent before we remove its registration below, and the
        // removal would then permanently hide a rewrite that raced the
        // pruning decision from any future compaction filter. Re-verify each
        // key while holding `write_queue` after any in-flight leader
        // finishes: no writer can even enqueue past that lock (`write()`
        // takes the same mutex before joining or becoming leader), so nothing
        // can commit between a key's second check and its removal — the same
        // serialization `compact`/`compact_range`/`close` already rely on.
        //
        // Only each key's own re-verify-and-remove pair has to be atomic with
        // respect to writes, so the pass is chunked and the lock is released
        // between chunks.
        for chunk in settled.chunks(DEAD_KEY_RECONFIRM_CHUNK) {
            if should_stop() {
                return;
            }
            #[cfg(test)]
            PRUNE_SETTLED_LOCK_COUNT.with(|c| c.set(c.get() + 1));
            let reconfirmed: Vec<&Vec<u8>> = {
                let _barrier = acquire_write_barrier_on(self.write_queue, self.write_cv);
                let reconfirmed: Vec<&Vec<u8>> = chunk
                    .iter()
                    .filter(|key| {
                        matches!(
                            self.read.point_lookup::<usize>(&read_options, key),
                            Ok(None)
                        )
                    })
                    .collect();
                if reconfirmed.is_empty() {
                    continue;
                }
                let mut set = self.dead_keys.write();
                for key in &reconfirmed {
                    set.remove(*key);
                }
                // Pruned registrations leave the owed cohort too: a request paid
                // for by an earlier threshold crossing must not outlive the
                // registrations that justified it. The registry lock keeps a
                // concurrent registration from joining the cohort between the
                // removals and the emptiness check.
                self.dead_key_sweep.forget_owed(reconfirmed.iter().copied());
                if set.is_empty() {
                    self.dead_key_sweep.clear_request();
                }
                reconfirmed
            };
            let mut filtered = self.filtered_dead_keys.lock();
            if !filtered.is_empty() {
                for key in reconfirmed {
                    filtered.remove(key);
                }
            }
        }
    }
}

/// State captured during the freeze phase of a flush.
/// Holds the frozen memtable and metadata needed to complete the flush
/// after releasing the lock.
struct FrozenMemtable {
    old_mem: Arc<MemTable>,
    file_numbers: Arc<FileNumbers>,
    old_wal_number: u64,
    new_wal_number: u64,
    last_sequence: u64,
    snapshots: Vec<u64>,
}

/// Atomically install a fresh SuperVersion into the given `ArcSwap`.
/// Shared between `DB::install_super_version` and compaction threads
/// (which only hold an `Arc<ArcSwap<…>>`, not `&DB`).
fn refresh_super_version(target: &ArcSwap<SuperVersion>, inner: &DBInner) {
    target.store(Arc::new(SuperVersion {
        active_memtable: inner.active_memtable.clone(),
        immutable_memtables: inner.immutable_memtables.iter().cloned().collect(),
        version: inner.versions.current(),
        ingest_ceiling: inner.ingest_ceiling.clone(),
    }));
}

/// Unpin L0 input files that actually left L0 in `version`.
/// Covers normal rewrites, in-place L0 rewrites (new file numbers), and trivial
/// moves to L1+, while retaining first-block pins on discarded installs whose
/// inputs remain in L0.
fn unpin_departed_l0_inputs(
    version: &Version,
    block_cache: &BlockCache,
    l0_inputs: impl IntoIterator<Item = u64>,
) {
    let l0 = version.level_files(0);
    for num in l0_inputs {
        if !l0.iter().any(|tf| tf.meta.number == num) {
            block_cache.unpin_file(num);
        }
    }
}

/// Publish an installed compaction under `DB::inner`: unpin departed L0 inputs,
/// update the cached L0 file count, swap `SuperVersion`, and return the
/// MANIFEST sync handle so durability is confirmed after releasing `inner`.
/// Returns `None` when the compaction output was discarded without modifying
/// `inner.versions`.
fn publish_installed_compaction(
    cleanup: &PostCompactionCleanup,
    inner: &DBInner,
    block_cache: &BlockCache,
    l0_inputs: impl IntoIterator<Item = u64>,
    l0_count: &AtomicUsize,
    super_version: &ArcSwap<SuperVersion>,
    dead_key_sweep: Option<&DeadKeySweepScheduler>,
) -> Option<Arc<Mutex<Option<WalWriter>>>> {
    if !cleanup.installed {
        return None;
    }
    let current = inner.versions.current();
    unpin_departed_l0_inputs(&current, block_cache, l0_inputs);
    l0_count.store(current.l0_file_count(), Ordering::Relaxed);
    refresh_super_version(super_version, inner);
    if let Some(sweep) = dead_key_sweep {
        sweep.retry_if_running();
    }
    Some(inner.versions.manifest_sync_handle())
}

/// Table options for memtable flush outputs, which always land in L0.
/// Shared by live flushes and the open-time recovery flush.
fn l0_build_opts(options: &DbOptions) -> TableBuildOptions {
    let compression = if !options.compression_per_level.is_empty() {
        options.compression_per_level[0]
    } else {
        options.compression
    };
    TableBuildOptions {
        block_size: options.block_size,
        block_restart_interval: options.block_restart_interval,
        bloom_bits_per_key: options.bloom_bits_for_level(0),
        prefix_bloom_bits_per_key: Some(options.bloom_bits_per_key),
        compression,
        prefix_len: options.prefix_len,
        block_property_collectors: options
            .block_property_collectors
            .iter()
            .map(|f| f())
            .collect(),
    }
}

enum RewriteMode<'a> {
    Foreground(&'a ReadState, &'a DeadKeySweepScheduler),
    Background {
        shutdown: &'a AtomicBool,
        has_bg_error: &'a AtomicBool,
        manifest_poisoned: &'a AtomicBool,
        on_error: &'a dyn Fn(&Error),
        /// Non-locking fail-stop publisher used while a panic unwinds.
        on_panic: &'a dyn Fn(String),
    },
}

/// State shared by explicit full-level rewrites and the background sweep.
struct LevelRewrite<'a> {
    inner: &'a Mutex<DBInner>,
    snapshots: &'a SnapshotList,
    claims: &'a Arc<CompactionClaims>,
    table_cache: &'a Arc<TableCache>,
    block_cache: &'a Arc<BlockCache>,
    super_version: &'a ArcSwap<SuperVersion>,
    l0_count: &'a AtomicUsize,
    mode: RewriteMode<'a>,
}

struct LevelRewriteOutcome {
    swept: bool,
    blocked_by_snapshot: bool,
    waited_for_claim: bool,
}

impl LevelRewrite<'_> {
    fn latch_error(&self, error: &Error) {
        if let RewriteMode::Background { on_error, .. } = self.mode {
            on_error(error);
        }
    }

    fn run(
        &self,
        level: usize,
        ctx: &CompactionContext<'_>,
        mut move_l0: bool,
    ) -> Result<LevelRewriteOutcome> {
        let _build = ctx.builds.enter();
        let mut blocked_by_snapshot = false;
        let mut waited_for_claim = false;
        loop {
            let (task, numbers, snapshots, bottom, epoch, claim) = {
                let inner = self.inner.lock();
                match self.mode {
                    RewriteMode::Foreground(read, _) => {
                        if let Some(fatal) = read.fail_stop_error() {
                            return Err(fatal);
                        }
                    }
                    RewriteMode::Background {
                        shutdown,
                        has_bg_error,
                        manifest_poisoned,
                        ..
                    } => {
                        if has_bg_error.load(Ordering::Acquire)
                            || manifest_poisoned.load(Ordering::Acquire)
                        {
                            return Err(Error::background("database stopped"));
                        }
                        if shutdown.load(Ordering::Acquire) {
                            return Ok(LevelRewriteOutcome {
                                swept: false,
                                blocked_by_snapshot: true,
                                waited_for_claim,
                            });
                        }
                    }
                }
                let version = inner.versions.current();
                if level == 0 && !inner.immutable_memtables.is_empty() && !move_l0 {
                    return Ok(LevelRewriteOutcome {
                        swept: false,
                        blocked_by_snapshot,
                        waited_for_claim,
                    });
                }
                let mut claimed = self.claims.lock();
                // The lock-free pre-check above can race a failing worker
                // that publishes fail-stop without `inner` and then releases
                // its claim. Re-check under the claim lock, which
                // synchronizes with that release, before picking the
                // released inputs again.
                match self.mode {
                    RewriteMode::Foreground(read, _) => {
                        if let Some(fatal) = read.fail_stop_error() {
                            return Err(fatal);
                        }
                    }
                    RewriteMode::Background {
                        shutdown,
                        has_bg_error,
                        manifest_poisoned,
                        ..
                    } => {
                        if has_bg_error.load(Ordering::Acquire)
                            || manifest_poisoned.load(Ordering::Acquire)
                        {
                            return Err(Error::background("database stopped"));
                        }
                        if shutdown.load(Ordering::Acquire) {
                            return Ok(LevelRewriteOutcome {
                                swept: false,
                                blocked_by_snapshot: true,
                                waited_for_claim,
                            });
                        }
                    }
                }
                let task = if level == 0 && move_l0 {
                    LeveledCompaction::pick_l0_compaction(&version, &claimed)
                } else {
                    LeveledCompaction::full_level_task(&version, level)
                };
                let Some(task) = task else {
                    if move_l0 && level == 0 && version.l0_file_count() != 0 {
                        drop(claimed);
                        drop(inner);
                        waited_for_claim = true;
                        self.claims.wait_until_empty();
                        continue;
                    }
                    return Ok(LevelRewriteOutcome {
                        swept: level != 0 || inner.immutable_memtables.is_empty(),
                        blocked_by_snapshot,
                        waited_for_claim,
                    });
                };
                let inputs: Vec<_> = task
                    .input_files_level
                    .iter()
                    .chain(&task.input_files_next)
                    .cloned()
                    .collect();
                let selected: Vec<_> = inputs.iter().map(|tf| tf.meta.number).collect();
                if selected.iter().any(|n| claimed.contains(n)) {
                    drop(claimed);
                    drop(inner);
                    waited_for_claim = true;
                    self.claims.wait_until_empty();
                    continue;
                }
                let snapshots = self.snapshots.as_sorted_vec();
                blocked_by_snapshot |= !snapshots.is_empty();
                let bottom = LeveledCompaction::is_bottommost_level(
                    &version,
                    level,
                    ctx.options.num_levels,
                    &inputs,
                );
                claimed.extend(selected.iter().copied());
                let claim = CompactionClaim {
                    claims: self.claims.clone(),
                    numbers: selected,
                };
                (
                    task,
                    inner.versions.file_numbers.clone(),
                    snapshots,
                    bottom,
                    inner.l0_install_epoch,
                    claim,
                )
            };
            let panic_publisher = match &self.mode {
                RewriteMode::Background { on_panic, .. } => Some(*on_panic),
                RewriteMode::Foreground(_, _) => None,
            };
            let _publish_panic = PublishFailStopOnPanic(panic_publisher);
            // The background dead-key sweep may skip an in-place rewrite of a
            // single file when it cannot change the file's logical contents
            // (the filter has no work pending, or a snapshot retains every
            // version). Foreground `compact()` / `compact_range(None, None)`
            // must not skip: a lone L0 file is installed at the bottommost
            // level by trivial move with its tombstones intact, and only the
            // in-place rewrite reclaims those bytes and leftover versions.
            if matches!(self.mode, RewriteMode::Background { .. })
                && task.target_level == level
                && task.input_files_level.len() == 1
                && (!snapshots.is_empty()
                    || ctx
                        .options
                        .compaction_filter
                        .as_ref()
                        .is_none_or(|f| f.is_noop()))
            {
                return Ok(LevelRewriteOutcome {
                    swept: true,
                    blocked_by_snapshot,
                    waited_for_claim,
                });
            }
            let ctx = CompactionContext {
                active_snapshots: &snapshots,
                ..*ctx
            };
            let output = LeveledCompaction::execute_compaction_io(&ctx, &task, &numbers, bottom)
                .inspect_err(|e| self.latch_error(e))?;

            let (cleanup, manifest) = {
                let mut inner = self.inner.lock();
                if level == 0 && task.target_level == 0 && epoch != inner.l0_install_epoch {
                    drop(inner);
                    // A flush can allocate an older file number than our output.
                    // Discard the rewrite, then repick a move into L1 where file
                    // numbers do not determine read order.
                    for (_, m) in output.edit.new_files {
                        self.table_cache.evict(m.number);
                        let _ = fs::remove_file(
                            ctx.db_path.join(StoreFileKind::Sst.file_name(m.number)),
                        );
                    }
                    drop(claim);
                    move_l0 = true;
                    continue;
                }
                let live_snapshots = !self.snapshots.is_empty();
                blocked_by_snapshot |= live_snapshots;
                let cleanup = match LeveledCompaction::install_compaction(
                    output,
                    &mut inner.versions,
                    Some(self.table_cache),
                    Some(self.block_cache),
                    ctx.db_path,
                    ctx.stats,
                    live_snapshots,
                ) {
                    Ok(cleanup) => cleanup,
                    Err(e) => {
                        drop(inner);
                        self.latch_error(&e);
                        return Err(e);
                    }
                };
                let l0_iter = (level == 0)
                    .then(|| task.input_files_level.iter().map(|tf| tf.meta.number))
                    .into_iter()
                    .flatten();
                let dead_key_sweep = match self.mode {
                    RewriteMode::Foreground(_, sweep) => Some(sweep),
                    RewriteMode::Background { .. } => None,
                };
                let manifest = publish_installed_compaction(
                    &cleanup,
                    &inner,
                    self.block_cache,
                    l0_iter,
                    self.l0_count,
                    self.super_version,
                    dead_key_sweep,
                );
                (cleanup, manifest)
            };
            let Some(manifest) = manifest else {
                continue;
            };
            confirm_manifest_durable(&manifest, ctx.manifest_poisoned)
                .inspect_err(|e| self.latch_error(e))?;
            LeveledCompaction::run_post_compaction_cleanup(&cleanup, ctx.db_path);
            // Retry the sweep after the outstanding generation publishes its
            // L0 files. This move may also have introduced work at L1.
            return Ok(LevelRewriteOutcome {
                swept: !move_l0,
                blocked_by_snapshot,
                waited_for_claim,
            });
        }
    }
}

/// The `LOCK` file holding the directory flock. On targets where MMDB enables
/// `flock`-based locking, dropping it calls `LOCK_UN` before the fd closes:
/// flock belongs to the open file description, and a plain close releases it
/// only once every reference to that description is gone (a deferred final
/// `fput`, or a descriptor shared with a child), so a same-process reopen
/// could otherwise fail to lock. Other targets keep the handle for the open
/// lifetime and use the documented unlocked fallback. Every holder uses this —
/// the open path's error returns as well as the constructed `DB`.
struct DirLock(fs::File);

impl Drop for DirLock {
    fn drop(&mut self) {
        // Keep the retained handle read on every target: the unlock branch
        // below is compiled out where the fallback does not call `flock`, and
        // the fd must not become dead private state under `-D warnings`.
        let _ = &self.0;
        // `libc 0.2.191` provides `flock` and every `LOCK_*` flag on exactly
        // these Unix targets. Keep this predicate identical at every
        // directory-lock gate: acquisition, unlock, the test hook, and tests
        // that assert writer or reader exclusion.
        #[cfg(all(
            unix,
            any(
                target_vendor = "apple",
                target_os = "aix",
                target_os = "android",
                target_os = "cygwin",
                target_os = "dragonfly",
                target_os = "emscripten",
                target_os = "freebsd",
                target_os = "fuchsia",
                target_os = "haiku",
                target_os = "hurd",
                target_os = "illumos",
                target_os = "l4re",
                target_os = "linux",
                target_os = "netbsd",
                target_os = "nto",
                target_os = "openbsd",
                target_os = "qnx",
                target_os = "redox",
            )
        ))]
        {
            use std::os::fd::AsRawFd;
            // SAFETY: `self.0` is open for the whole call and is the fd that
            // acquired the flock.
            let _ = unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN) };
        }
    }
}

struct DeferredTeardown {
    flush_queue: Arc<FlushQueue>,
    storage_path: PathBuf,
    block_cache: Arc<BlockCache>,
    table_cache: Arc<TableCache>,
    inner: Arc<Mutex<DBInner>>,
    super_version: Arc<ArcSwap<SuperVersion>>,
    dir_sync: Arc<Mutex<Option<fs::File>>>,
    lock_file: Option<DirLock>,
    /// Whether `DB::simulate_crash` initiated this teardown. A crash abandons
    /// an unused standby WAL (leaving the 0-byte file for recovery) instead
    /// of unlinking it.
    crash: bool,
}

impl DeferredTeardown {
    fn run(self) {
        self.block_cache.detach();
        if self.crash {
            self.flush_queue.abandon_standby_wal_for_crash();
        } else {
            self.flush_queue.cleanup_standby_wal(&self.storage_path);
        }
        let mut inner = self.inner.lock();
        inner.wal_writer.take();
        inner.versions.release_files();
        inner.active_memtable = Arc::new(MemTable::new());
        inner.immutable_memtables.clear();
        refresh_super_version(&self.super_version, &inner);
        drop(inner);
        self.dir_sync.lock().take();
        self.table_cache.close();
        drop(self.lock_file);
    }
}

#[derive(Default)]
struct WorkerLifecycleState {
    live_workers: usize,
    teardown_in_progress: bool,
    deferred: Option<DeferredTeardown>,
}

/// Tracks live background workers so dropping the final `Arc<DB>` from inside
/// a worker or scoped subcompaction callback can hand final resource/LOCK
/// teardown to the last exiting worker without self-joining or deadlocking.
#[derive(Default)]
pub(super) struct WorkerLifecycle {
    state: Mutex<WorkerLifecycleState>,
    all_exited: Condvar,
}

struct WorkerExitGuard(Arc<WorkerLifecycle>);

impl WorkerExitGuard {
    fn run(self, work: impl FnOnce()) {
        work();
        drop(self);
    }
}

impl WorkerLifecycle {
    fn enter(this: &Arc<Self>) -> WorkerExitGuard {
        this.state.lock().live_workers += 1;
        WorkerExitGuard(Arc::clone(this))
    }

    fn defer_teardown(&self, deferred: DeferredTeardown) {
        let run_now = {
            let mut state = self.state.lock();
            if state.live_workers == 0 {
                Some(deferred)
            } else {
                state.deferred = Some(deferred);
                None
            }
        };
        if let Some(deferred) = run_now {
            deferred.run();
        }
    }

    pub(super) fn wait_until_stopped(&self) {
        let mut state = self.state.lock();
        while state.live_workers != 0 || state.teardown_in_progress {
            self.all_exited.wait(&mut state);
        }
    }
}

impl Drop for WorkerExitGuard {
    fn drop(&mut self) {
        let deferred = {
            let mut state = self.0.state.lock();
            state.live_workers -= 1;
            if state.live_workers == 0 {
                let d = state.deferred.take();
                if d.is_some() {
                    state.teardown_in_progress = true;
                } else {
                    self.0.all_exited.notify_all();
                }
                d
            } else {
                None
            }
        };
        if let Some(deferred) = deferred {
            deferred.run();
            let mut state = self.0.state.lock();
            state.teardown_in_progress = false;
            self.0.all_exited.notify_all();
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum L0Drain {
    Opportunistic,
    WaitForClaims,
    WriteStall,
}

/// File numbers claimed by in-flight compaction picks, paired with a condvar
/// so the explicit full-compaction path can wait for in-flight picks to
/// install or discard instead of silently skipping their input files.
struct CompactionClaims {
    files: Mutex<HashSet<u64>>,
    released: Condvar,
    #[cfg(test)]
    waiters: AtomicUsize,
    /// Runs once on the next pick-phase lock acquisition, before the guard is
    /// taken. Lets a test publish fail-stop or shutdown exactly while a picker
    /// is paused between its lock-free check and the claim lock.
    #[cfg(test)]
    before_lock: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl CompactionClaims {
    fn new() -> Self {
        Self {
            files: Mutex::new(HashSet::new()),
            released: Condvar::new(),
            #[cfg(test)]
            waiters: AtomicUsize::new(0),
            #[cfg(test)]
            before_lock: Mutex::new(None),
        }
    }

    #[cfg(test)]
    pub(super) fn on_next_lock(&self, hook: impl FnOnce() + Send + 'static) {
        *self.before_lock.lock() = Some(Box::new(hook));
    }

    /// Lock the claimed-file set. Pick phases insert claims while holding
    /// this guard, atomically with the pick itself.
    fn lock(&self) -> MutexGuard<'_, HashSet<u64>> {
        #[cfg(test)]
        if let Some(hook) = self.before_lock.lock().take() {
            hook();
        }
        self.files.lock()
    }

    /// Release claimed numbers and wake every waiter observing the set.
    fn release(&self, numbers: &[u64]) {
        let mut files = self.files.lock();
        for num in numbers {
            files.remove(num);
        }
        drop(files);
        self.released.notify_all();
    }

    /// Block until no compaction pick holds any claim. Callers must not hold
    /// `DB::inner` (claims are released only after install/discard, which
    /// needs that lock). Claims are RAII-released on every exit path — even a
    /// panicking compaction thread drops its `CompactionClaim` — so this
    /// terminates once in-flight work settles.
    fn wait_until_empty(&self) {
        let mut files = self.files.lock();
        #[cfg(test)]
        self.waiters.fetch_add(1, Ordering::Release);
        while !files.is_empty() {
            self.released.wait(&mut files);
        }
        #[cfg(test)]
        self.waiters.fetch_sub(1, Ordering::Release);
    }
}

/// RAII release for file numbers claimed in `DB::compacting_files` while a
/// compaction pick is in flight (between `pick_compaction` and
/// `install_compaction`/discard). The numbers are inserted under the pick
/// phase's lock (atomically with the pick itself); this guard is constructed
/// immediately afterwards so that EVERY exit — success, compaction-I/O
/// error, install error — releases the claim. A leaked claim would
/// permanently exclude those files from all future picks
/// (`pick_l0_compaction` refuses to run while any current L0 file is
/// claimed), silently disabling L0 compaction for the life of the process
/// and hanging `CompactionClaims::wait_until_empty` forever.
struct CompactionClaim {
    claims: Arc<CompactionClaims>,
    numbers: Vec<u64>,
}

impl Drop for CompactionClaim {
    fn drop(&mut self) {
        self.claims.release(&self.numbers);
    }
}

/// Fail-stop message published while a background panic unwinds, before the
/// worker's `catch_unwind` boundary can extract the payload. That boundary
/// replaces this placeholder with the real panic detail.
const PANIC_FAIL_STOP_PLACEHOLDER: &str = "compaction thread panicked";

/// Publishes a background fail-stop when a panic unwinds out of a claimed
/// compaction job. Declare it after the job's `CompactionClaim`: locals drop
/// in reverse order, so the fail-stop is visible before the claim releases
/// its inputs and wakes claim waiters. `None` disables it for foreground
/// rewrites, whose panics propagate to the caller instead of fail-stopping
/// the handle.
struct PublishFailStopOnPanic<'a>(Option<&'a dyn Fn(String)>);

impl Drop for PublishFailStopOnPanic<'_> {
    fn drop(&mut self) {
        if thread::panicking()
            && let Some(publish) = self.0
        {
            publish(PANIC_FAIL_STOP_PLACEHOLDER.to_string());
        }
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn hint_wal_writeback(file: &fs::File, offset: u64, length: u64) {
    use std::os::fd::AsRawFd;
    let (Ok(offset), Ok(length)) = (i64::try_from(offset), i64::try_from(length)) else {
        return;
    };
    // SAFETY: the borrowed fd stays open through the syscall, and checked
    // conversions keep offset and length non-negative in `off64_t`. This
    // advisory call never substitutes for sync_data at a durability boundary.
    unsafe {
        libc::sync_file_range(
            file.as_raw_fd(),
            offset,
            length,
            libc::SYNC_FILE_RANGE_WRITE,
        );
    }
}

/// The core database handle.
pub struct DB {
    read: Arc<ReadState>,
    path: PathBuf,
    storage_path: PathBuf,
    dir_sync: Arc<Mutex<Option<fs::File>>>,
    options: DbOptions,
    inner: Arc<Mutex<DBInner>>,
    /// Global sequence number (next to assign).
    sequence: Arc<AtomicU64>,
    /// Write queue and condvar for group commit.
    write_queue: Arc<Mutex<WriteQueueState>>,
    write_cv: Arc<Condvar>,
    next_write_group_id: AtomicU64,
    flush_queue: Arc<FlushQueue>,
    flush_worker: Mutex<Option<JoinHandle<()>>>,
    synced_wal_seq: AtomicU64,
    maintenance: Mutex<MaintenanceState>,
    maintenance_cv: Condvar,
    block_cache: Arc<BlockCache>,
    table_cache: Arc<TableCache>,
    rate_limiter: Arc<RateLimiter>,
    /// Shutdown flag for compaction threads.
    compaction_shutdown: Arc<AtomicBool>,
    /// Background compaction thread handles.
    compaction_handles: Mutex<Vec<JoinHandle<()>>>,
    worker_lifecycle: Arc<WorkerLifecycle>,
    /// File numbers currently claimed by an in-progress compaction pick
    /// (between `pick_compaction` and `install_compaction`/discard). Lets
    /// concurrent background compaction threads (multiple
    /// `max_background_compactions`) avoid redundantly picking and fully
    /// re-processing the same input files while one thread's pick is still
    /// doing unlocked I/O. `install_compaction`'s stale-input check already
    /// makes this safe on its own (the loser's output is discarded, never
    /// installed) — this only avoids wasting the loser's merge/compress/
    /// write work and rate-limiter budget. The paired condvar lets
    /// `force_compact_all` wait for in-flight picks to settle.
    compacting_files: Arc<CompactionClaims>,
    /// Cached L0 file count for fast write-throttle checks.
    /// Updated after flush/compaction. Avoids locking `inner` on every write.
    l0_file_count: Arc<AtomicUsize>,
    /// Tracks active snapshots for compaction safety.
    snapshot_list: Arc<SnapshotList>,
    /// Directory lock (`LOCK` file): shared reader locking and exclusive
    /// writer locking require `libc` to provide `flock` and all four flags
    /// `LOCK_SH`, `LOCK_EX`, `LOCK_NB`, and `LOCK_UN`. Where they are
    /// available, read-only handles take `LOCK_SH`, writable handles take
    /// `LOCK_EX`, and a read-only immutable snapshot without a `LOCK` file
    /// takes none. Everywhere else the `LOCK` file handle is retained without
    /// acquiring a lock, so a target whose `libc` declares `flock` but omits
    /// one of the flags (for example NuttX) uses that unlocked fallback.
    /// Interior mutability lets explicit `close()` release it before `DB` drops.
    lock_file: Mutex<Option<DirLock>>,
    /// Keys registered for lazy deletion. Checked during compaction
    /// and dropped without writing tombstones.
    dead_keys: Arc<RwLock<HashSet<Vec<u8>>>>,
    /// Leaf queue of dead keys matched with `Remove` by `LazyDeleteFilter`.
    /// Drained and pruned after installed background compactions and sweeps.
    filtered_dead_keys: Arc<Mutex<HashSet<Vec<u8>>>>,
    /// State machine for automatic dead-key sweeping. New unique registrations
    /// at or above the threshold queue another pass; a request arriving during
    /// a pass is retained for the next pass.
    dead_key_sweep: Arc<DeadKeySweepScheduler>,
    /// Rotating start offset for the capped post-flush dead-key prune, so
    /// successive capped passes cover the whole set instead of repeatedly
    /// probing the same iteration prefix.
    dead_key_prune_cursor: AtomicUsize,
}

#[derive(Default)]
struct MaintenanceState {
    closing: bool,
    active: usize,
}

struct MaintenanceGuard<'a>(&'a DB);

impl Drop for MaintenanceGuard<'_> {
    fn drop(&mut self) {
        self.0.maintenance.lock().active -= 1;
        self.0.maintenance_cv.notify_all();
    }
}

struct DBInner {
    active_memtable: Arc<MemTable>,
    immutable_memtables: VecDeque<Arc<MemTable>>,
    ingest_ceiling: Arc<AtomicU64>,
    l0_install_epoch: u64,
    wal_writer: Option<WalWriter>,
    wal_number: u64,
    versions: VersionSet,
    closed_properties: Option<ClosedProperties>,
}

struct ClosedProperties {
    files_per_level: Vec<usize>,
    total_sst_size: u64,
    compaction_pending: bool,
}

/// Snapshot of the read-visible state: memtables + current version.
///
/// Models RocksDB's `SuperVersion`. Published atomically via `ArcSwap`
/// so readers never lock `inner` — they just load a single `Arc`.
/// Writers update this after every memtable/version change.
struct SuperVersion {
    active_memtable: Arc<MemTable>,
    immutable_memtables: Vec<Arc<MemTable>>,
    version: Arc<crate::manifest::version::Version>,
    ingest_ceiling: Arc<AtomicU64>,
}

/// Internal compaction filter that checks the dead-keys set before
/// delegating to an optional user-provided filter.
struct LazyDeleteFilter {
    dead_keys: Arc<RwLock<HashSet<Vec<u8>>>>,
    filtered_keys: Arc<Mutex<HashSet<Vec<u8>>>>,
    user_filter: Option<Arc<dyn CompactionFilter>>,
}

impl CompactionFilter for LazyDeleteFilter {
    fn filter(&self, level: usize, key: &[u8], value: &[u8]) -> CompactionFilterDecision {
        let matched = self.dead_keys.read().contains(key);
        if matched {
            let mut filtered = self.filtered_keys.lock();
            if !filtered.contains(key) {
                filtered.insert(key.to_vec());
            }
            return CompactionFilterDecision::Remove;
        }
        if let Some(ref f) = self.user_filter {
            return f.filter(level, key, value);
        }
        CompactionFilterDecision::Keep
    }

    fn is_noop(&self) -> bool {
        // No-op only when there is no user filter to consult AND no key is
        // currently registered for lazy deletion. A dead key registered after a
        // trivial move is still removed by a later compaction that re-examines
        // the relocated file, so allowing the move here is safe.
        self.user_filter.as_ref().is_none_or(|f| f.is_noop()) && self.dead_keys.read().is_empty()
    }
}

/// Intersect query bounds before constructing or prefetching any source.
fn intersect_iter_bounds<'a>(
    options: &'a ReadOptions,
    lower: Option<&'a [u8]>,
    upper: Option<&'a [u8]>,
) -> (Option<&'a [u8]>, Option<&'a [u8]>) {
    let lower = match (options.iterate_lower_bound.as_deref(), lower) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    };
    let upper = match (options.iterate_upper_bound.as_deref(), upper) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    (lower, upper)
}

#[cfg(test)]
thread_local! {
    static BEFORE_READ_VIEW: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static AFTER_READ_VIEW: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

// Test-only seam for deterministically racing a concurrent write against
// `prune_settled_dead_keys`'s window between its unlocked absence probe and
// its locked re-verify-and-remove step. Thread-local (not a `DB` field) so
// it cannot leak across concurrently-running tests on other threads, and
// `#[cfg(test)]`-only so it never compiles into `test-utils` or release
// builds. Unused outside that one regression test.
#[cfg(test)]
thread_local! {
    static PRUNE_SETTLED_RACE_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    /// Counts `write_queue` acquisitions made by `prune_settled_dead_keys`'s
    /// re-verify phase, so a test can prove that phase is chunked instead of
    /// holding the writer barrier across every settled key. Thread-local for
    /// the same cross-test-isolation reason as the hook above.
    static PRUNE_SETTLED_LOCK_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Test-only seam for `DB::open`'s compaction-worker spawn loop: forces the
// spawn at this 0-based worker index to be reported as failed, so a test
// can exercise partial-startup cleanup without needing real OS thread
// exhaustion. Thread-local for the same cross-test-isolation reason as
// `PRUNE_SETTLED_RACE_HOOK` above.
#[cfg(test)]
thread_local! {
    static FAIL_COMPACTION_SPAWN_AT: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
    /// `DB::open` deposits its `compaction_shutdown` flag here on every
    /// call. Every worker thread — including one whose spawn is forced to
    /// fail above, since its (detached) real thread still shares this same
    /// `Arc` — holds a clone for its entire life, so a test can poll
    /// `Arc::strong_count` back down to the sink's own reference to confirm
    /// every worker actually exited instead of leaking.
    static LAST_COMPACTION_SHUTDOWN_FLAG: std::cell::RefCell<Option<Arc<AtomicBool>>> =
        const { std::cell::RefCell::new(None) };
    /// Runs once right after a writable open's directory-lock step, including
    /// the unlocked fallback where no `flock` is taken.
    static AFTER_DIRECTORY_LOCK: std::cell::RefCell<Option<DirectoryLockHook>> =
        const { std::cell::RefCell::new(None) };
    /// Makes the next supported `flock` call on this thread fail with this
    /// errno.
    #[cfg(all(
        unix,
        any(
            target_vendor = "apple",
            target_os = "aix",
            target_os = "android",
            target_os = "cygwin",
            target_os = "dragonfly",
            target_os = "emscripten",
            target_os = "freebsd",
            target_os = "fuchsia",
            target_os = "haiku",
            target_os = "hurd",
            target_os = "illumos",
            target_os = "l4re",
            target_os = "linux",
            target_os = "netbsd",
            target_os = "nto",
            target_os = "openbsd",
            target_os = "qnx",
            target_os = "redox",
        )
    ))]
    static FAIL_NEXT_FLOCK_ERRNO: std::cell::Cell<Option<i32>> = const { std::cell::Cell::new(None) };
}

#[cfg(all(
    unix,
    any(
        target_vendor = "apple",
        target_os = "aix",
        target_os = "android",
        target_os = "cygwin",
        target_os = "dragonfly",
        target_os = "emscripten",
        target_os = "freebsd",
        target_os = "fuchsia",
        target_os = "haiku",
        target_os = "hurd",
        target_os = "illumos",
        target_os = "l4re",
        target_os = "linux",
        target_os = "netbsd",
        target_os = "nto",
        target_os = "openbsd",
        target_os = "qnx",
        target_os = "redox",
    )
))]
fn acquire_dir_flock(
    file: &fs::File,
    lock_path: &Path,
    db_path: &Path,
    read_only: bool,
) -> Result<()> {
    use std::os::fd::AsRawFd;

    let op = if read_only {
        libc::LOCK_SH
    } else {
        libc::LOCK_EX
    };
    let err = loop {
        #[cfg(test)]
        if let Some(errno) = FAIL_NEXT_FLOCK_ERRNO.with(|cell| cell.take()) {
            break io::Error::from_raw_os_error(errno);
        }
        // SAFETY: flock only observes the valid fd borrowed from `file`.
        let ret = unsafe { libc::flock(file.as_raw_fd(), op | libc::LOCK_NB) };
        if ret == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        break err;
    };
    if err.kind() == io::ErrorKind::WouldBlock {
        let msg = if read_only {
            format!(
                "failed to lock DB directory {} for reading: {} (is a writer using it?)",
                db_path.display(),
                err
            )
        } else {
            format!(
                "failed to lock DB directory {}: {} (is another process using it?)",
                db_path.display(),
                err
            )
        };
        return Err(Error::invalid_argument(msg));
    }
    Err(err).with_ctx(|| format!("locking LOCK {}", lock_path.display()))
}

#[cfg(test)]
type DirectoryLockHook = Box<dyn FnOnce(&fs::File)>;

impl DB {
    /// Open an existing database without writing to its store directory.
    ///
    /// Valid records in residual WAL files are recovered into memory. Reads,
    /// iterators, snapshots, properties, [`close`](Self::close), and `Drop`
    /// leave the store unchanged. Fallible mutation APIs return
    /// [`ErrorKind::ReadOnly`](crate::ErrorKind::ReadOnly) before side effects;
    /// the existing infallible [`lazy_delete`](Self::lazy_delete) and
    /// [`lazy_delete_batch`](Self::lazy_delete_batch) methods are no-ops.
    ///
    /// This uses [`DbOptions::default`] for read/cache settings and adopts the
    /// persisted [`DbOptions::num_levels`] and [`DbOptions::prefix_len`] from
    /// the MANIFEST header. To customize cache or open-file settings, use
    /// [`open_read_only_with_options`](Self::open_read_only_with_options).
    ///
    /// # Locking and consistency
    ///
    /// On Unix targets where MMDB enables `flock`-based locking (whose `libc`
    /// provides `flock` and the `LOCK_*` flags), if the store contains
    /// `LOCK`, this takes a shared, non-blocking lock and rejects a concurrent
    /// writer. If `LOCK` is absent, opening proceeds unlocked so immutable
    /// snapshots remain usable; in that case the caller must keep the
    /// directory stable for this handle's entire lifetime. Targets where MMDB
    /// uses the unlocked fallback must also be treated as unlocked. Do not use
    /// an unlocked handle with a live writer: recovery could observe
    /// inconsistent MANIFEST, SST, and WAL states and return incomplete reads.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument)
    /// if `CURRENT` is absent or a cooperative lock conflicts. I/O, malformed
    /// metadata, or corrupt WAL/SST contents return their corresponding typed
    /// error.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_read_only_with_options(DbOptions::default(), path)
    }

    /// Open an existing database read-only with custom read/cache options.
    ///
    /// Writer-only options such as [`DbOptions::create_if_missing`],
    /// [`DbOptions::error_if_exists`], and the L0 write-throttling thresholds
    /// are ignored, and [`DbOptions::num_levels`] and [`DbOptions::prefix_len`]
    /// are adopted automatically from the persisted MANIFEST header rather than
    /// from `options`.
    ///
    /// Recovery, supported operations, errors, and the locking/stable-snapshot
    /// contract are identical to [`open_read_only`](Self::open_read_only).
    pub fn open_read_only_with_options(options: DbOptions, path: impl AsRef<Path>) -> Result<Self> {
        Self::open_impl(options, path, true)
    }

    /// Open or create a database.
    pub fn open(options: DbOptions, path: impl AsRef<Path>) -> Result<Self> {
        Self::open_impl(options, path, false)
    }

    fn open_impl(options: DbOptions, path: impl AsRef<Path>, read_only: bool) -> Result<Self> {
        let mut options = options;
        let requested_path = path.as_ref().to_path_buf();
        if requested_path.as_os_str().is_empty() {
            return Err(Error::invalid_argument("database path is empty"));
        }
        let path = if requested_path.is_relative() {
            std::env::current_dir().ctx()?.join(&requested_path)
        } else {
            requested_path.clone()
        };

        let current_path = path.join("CURRENT");
        let existing_db = current_path
            .try_exists()
            .with_ctx(|| format!("checking CURRENT {}", current_path.display()))?;
        if !read_only
            && !(options.adopt_manifest_geometry && existing_db)
            && (!(2..=16).contains(&options.num_levels)
                || u32::try_from(options.prefix_len).is_err())
        {
            return Err(Error::invalid_argument(
                "num_levels must be in 2..=16 and prefix_len must fit u32",
            ));
        }

        // The slowdown window must be positive and precede the stop trigger.
        // With slowdown == 0, every nonempty no_slowdown write fails with Busy
        // even on an empty store and normal writes throttle at 0 L0 files. With
        // slowdown > stop, normal writes block at the stop trigger before any
        // slowdown delay can engage, so the configured window is unreachable —
        // reject both misconfigurations loudly instead of silently
        // reinterpreting them at write time.
        if !read_only && options.l0_slowdown_trigger == 0 {
            return Err(Error::invalid_argument(
                "l0_slowdown_trigger must be positive",
            ));
        }
        if !read_only && options.l0_slowdown_trigger > options.l0_stop_trigger {
            return Err(Error::invalid_argument(format!(
                "l0_slowdown_trigger ({}) must be <= l0_stop_trigger ({})",
                options.l0_slowdown_trigger, options.l0_stop_trigger
            )));
        }

        if !read_only && options.max_immutable_memtables == 0 {
            return Err(Error::invalid_argument(
                "max_immutable_memtables must be positive",
            ));
        }
        let num_compaction_threads = if read_only {
            0
        } else {
            options.max_background_compactions.max(1)
        };
        let mut compaction_handles = Vec::new();
        compaction_handles
            .try_reserve_exact(num_compaction_threads)
            .map_err(|err| {
                Error::invalid_argument(format!(
                    "cannot reserve handles for {num_compaction_threads} compaction workers"
                ))
                .with_source(err)
            })?;

        // A filter too large for even one key would fail every flush after
        // writes were acknowledged; reject it before accepting any.
        if !read_only {
            BloomFilter::checked_size("bloom filter", 1, options.bloom_bits_per_key).ctx()?;
        }

        if read_only {
            // Read-only open always means "open an existing DB". Normalize
            // the creation/existence flags so the stored options reflect the
            // capability actually granted to this handle.
            options.create_if_missing = false;
            options.error_if_exists = false;
        }
        if !existing_db {
            if !options.create_if_missing {
                return Err(Error::invalid_argument(format!(
                    "DB does not exist: {}",
                    path.display()
                )));
            }
            directory::create_durable(&path, fs::File::sync_all)
                .with_ctx(|| format!("preparing database directory {}", path.display()))?;
        }

        if existing_db && options.error_if_exists {
            return Err(Error::invalid_argument(format!(
                "DB already exists: {}",
                path.display()
            )));
        }

        // Keep every later flush, compaction and cleanup in the directory
        // selected at open, even if a symlink in the caller's path changes.
        let path = fs::canonicalize(&path).ctx()?;
        let current_path = path.join("CURRENT");

        // Lock before reading CURRENT/MANIFEST/WAL. On targets where MMDB
        // enables `flock`-based locking, writable handles create the lock file
        // and take LOCK_EX, while read-only handles open an existing lock file
        // without write intent and take LOCK_SH. Immutable snapshots that do
        // not contain LOCK proceed unlocked by design, as does every target
        // using the documented unlocked fallback.
        let lock_file = if read_only {
            let lock_path = path.join("LOCK");
            match directory::verify_openable_store_path(&lock_path) {
                Ok(()) => {
                    let file = OpenOptions::new()
                        .read(true)
                        .open(&lock_path)
                        .with_ctx(|| format!("opening LOCK {}", lock_path.display()))?;
                    #[cfg(all(
                        unix,
                        any(
                            target_vendor = "apple",
                            target_os = "aix",
                            target_os = "android",
                            target_os = "cygwin",
                            target_os = "dragonfly",
                            target_os = "emscripten",
                            target_os = "freebsd",
                            target_os = "fuchsia",
                            target_os = "haiku",
                            target_os = "hurd",
                            target_os = "illumos",
                            target_os = "l4re",
                            target_os = "linux",
                            target_os = "netbsd",
                            target_os = "nto",
                            target_os = "openbsd",
                            target_os = "qnx",
                            target_os = "redox",
                        )
                    ))]
                    acquire_dir_flock(&file, &lock_path, &path, true)?;
                    Some(DirLock(file))
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                Err(e) => {
                    return Err(e).with_ctx(|| format!("checking LOCK {}", lock_path.display()));
                }
            }
        } else {
            let lock_path = path.join("LOCK");
            match directory::verify_openable_store_path(&lock_path) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(e).with_ctx(|| format!("checking LOCK {}", lock_path.display()));
                }
            }
            let file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&lock_path)
                .ctx()?;
            #[cfg(all(
                unix,
                any(
                    target_vendor = "apple",
                    target_os = "aix",
                    target_os = "android",
                    target_os = "cygwin",
                    target_os = "dragonfly",
                    target_os = "emscripten",
                    target_os = "freebsd",
                    target_os = "fuchsia",
                    target_os = "haiku",
                    target_os = "hurd",
                    target_os = "illumos",
                    target_os = "l4re",
                    target_os = "linux",
                    target_os = "netbsd",
                    target_os = "nto",
                    target_os = "openbsd",
                    target_os = "qnx",
                    target_os = "redox",
                )
            ))]
            acquire_dir_flock(&file, &lock_path, &path, false)?;
            #[cfg(test)]
            if let Some(hook) = AFTER_DIRECTORY_LOCK.with(|hook| hook.borrow_mut().take()) {
                hook(&file);
            }
            Some(DirLock(file))
        };

        // Create caches and infra
        let block_cache = Arc::new(match options.block_cache {
            // Shared pool supplied by the caller: attach as a member
            // (block_cache_capacity is ignored — capacity is the pool's).
            Some(ref pool) => pool.attach(),
            // Private single-member pool — the historical behavior.
            None => BlockCache::new(options.block_cache_capacity),
        });
        struct DetachOnOpenErr(Option<Arc<BlockCache>>);
        impl Drop for DetachOnOpenErr {
            fn drop(&mut self) {
                if let Some(ref cache) = self.0 {
                    cache.detach();
                }
            }
        }
        let mut detach_on_err = DetachOnOpenErr(Some(block_cache.clone()));
        let builds = Arc::new(SstBuilds::default());
        let rate_limiter = Arc::new(RateLimiter::new(options.rate_limiter_bytes_per_sec));
        let stats = Arc::new(DbStats::new());
        let table_cache = Arc::new(TableCache::new_with_stats(
            &path,
            options.max_open_files,
            Some(block_cache.clone()),
            Some(stats.clone()),
        ));

        // Open or create VersionSet (handles MANIFEST)
        let mut versions = if read_only {
            VersionSet::recover_db_read_only_with_cache(&path, Some(table_cache.clone())).ctx()?
        } else if current_path
            .try_exists()
            .with_ctx(|| format!("checking CURRENT {}", current_path.display()))?
        {
            // A competing creator may have finished between preflight and LOCK.
            if options.error_if_exists {
                return Err(Error::invalid_argument(format!(
                    "DB already exists: {}",
                    path.display()
                )));
            }
            if options.adopt_manifest_geometry {
                VersionSet::recover_db_adopting_geometry_with_cache(
                    &path,
                    Some(table_cache.clone()),
                )
                .ctx()?
            } else {
                VersionSet::recover_db_with_cache(
                    &path,
                    options.num_levels,
                    options.prefix_len,
                    Some(table_cache.clone()),
                )
                .ctx()?
            }
        } else if options.create_if_missing {
            if !(2..=16).contains(&options.num_levels) || u32::try_from(options.prefix_len).is_err()
            {
                return Err(Error::invalid_argument(
                    "num_levels must be in 2..=16 and prefix_len must fit u32",
                ));
            }
            VersionSet::create_db_with_cache(
                &path,
                options.num_levels,
                options.prefix_len,
                Some(table_cache.clone()),
            )
            .ctx()?
        } else {
            return Err(Error::invalid_argument(format!(
                "DB does not exist: {}",
                path.display()
            )));
        };
        (options.num_levels, options.prefix_len) = versions.geometry();
        let mut max_sequence = versions.last_sequence();

        // The zero log number belongs to a fresh MANIFEST before the first
        // WAL is installed. Every later floor names a dir-synced WAL.
        let log_number = versions.log_number();
        let floor_path = path.join(StoreFileKind::Wal.file_name(log_number));
        if log_number != 0
            && !floor_path
                .try_exists()
                .with_ctx(|| format!("checking WAL floor {}", floor_path.display()))?
        {
            return Err(Error::corruption(format!(
                "MANIFEST references missing WAL {log_number:06}.wal"
            )));
        }

        // Recover from any WAL files not yet flushed
        let mut active_memtable = Arc::new(MemTable::new());
        let mut wal_numbers: Vec<u64> = Vec::new();
        let mut max_disk_file_number = 0u64;
        for entry in fs::read_dir(&path).ctx()? {
            let entry = entry.ctx()?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            // Track the highest file number present on disk across
            // WAL/SST/MANIFEST files. Only canonical spellings count: a
            // lookalike such as `2.wal` is not a store file this engine will
            // ever open, so it must not reserve a file number or be replayed
            // as `000002.wal`.
            let Some((kind, num)) = parse_store_file_name(&name) else {
                continue;
            };
            // A `CURRENT.tmp.<n>` name is a transient per-attempt MANIFEST
            // publication artifact, never a store file recovery opens or a
            // number that must be reserved:
            // - It is always deleted by `remove_orphan_files` below, so the
            //   number does not survive this open.
            // - Its number belongs to the MANIFEST publication that wrote it.
            //   A published MANIFEST number is already in the floor through
            //   `manifest_number`/`next_file_number`; an unpublished one left
            //   only an orphan MANIFEST-<n> (also swept), so reusing `<n>` for
            //   a new WAL cannot collide with a live file.
            // - If rotation later allocates `<n>` again, `write_current_file_tmp`
            //   truncates that stale temp file before writing and renaming it.
            // Counting these suffixes would instead let one stale temp file
            // push the allocator to its limit and fail the next writable open
            // with "database file numbers exhausted".
            if kind == StoreFileKind::CurrentTmp {
                continue;
            }
            max_disk_file_number = max_disk_file_number.max(num);
            if kind == StoreFileKind::Wal && num >= log_number {
                // Only recover WAL files newer than what's recorded in MANIFEST.
                wal_numbers.push(num);
            }
        }
        wal_numbers.sort();
        wal_numbers.dedup();
        if log_number != 0 && wal_numbers.first().copied() != Some(log_number) {
            return Err(Error::corruption(format!(
                "MANIFEST references missing WAL {log_number:06}.wal"
            )));
        }

        // Never hand out a file number that already exists on disk. A crash
        // during flush can create a WAL whose number was not yet persisted in
        // the MANIFEST; if recovery reused that number for the fresh WAL and
        // then deleted the old WALs, it would unlink the live active WAL and
        // lose subsequently-acknowledged writes.
        versions
            .file_numbers
            .advance_to(max_disk_file_number.saturating_add(1));

        // Selecting the recoverable tail must not guess. A failed stat on a
        // higher-numbered WAL cannot prove that WAL is empty; treating it as
        // non-empty would misclassify an earlier torn tail as mid-log
        // corruption and attribute the failure to the wrong file. Preserve
        // the original I/O error and path instead. A directory is also not a
        // WAL tail: leave the earlier regular WAL recoverable and let the
        // replay open report the directory's own EISDIR error. Other
        // non-regular entries (FIFO, socket, device, or a symlink resolving to
        // one) are rejected here, before any open: an immediate EOF from
        // `/dev/null` or a FIFO must never be accepted as an empty WAL or
        // removed by the writable open's post-recovery cleanup.
        let mut recoverable_tail_wal_num = None;
        for wal_num in wal_numbers.iter().rev().copied() {
            let wal_path = path.join(StoreFileKind::Wal.file_name(wal_num));
            let meta = fs::metadata(&wal_path)
                .with_ctx(|| format!("checking WAL {}", wal_path.display()))?;
            if !meta.is_file() && !meta.is_dir() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "canonical WAL path {} is not a regular file",
                        wal_path.display()
                    ),
                ))
                .with_ctx(|| format!("checking WAL {}", wal_path.display()));
            }
            if recoverable_tail_wal_num.is_none() && meta.is_file() && meta.len() != 0 {
                recoverable_tail_wal_num = Some(wal_num);
            }
        }
        // Stage bounded recovery outputs until every relevant WAL has been
        // validated. A crash before the single install replays the original WALs.
        let mut recovery_outputs = Vec::new();
        let file_numbers = versions.file_numbers.clone();
        let recovery_path = path.clone();
        let staged = PendingSsts::new(&recovery_path, &file_numbers);
        let mut spill = |mem: &mut Arc<MemTable>| -> Result<()> {
            let outputs = Self::write_memtable_ssts(
                mem,
                &path,
                &|| l0_build_opts(&options),
                &file_numbers,
                &[],
            )?;
            staged.track(outputs.iter().map(|(n, _)| *n));
            recovery_outputs.extend(outputs.into_iter().map(flush::file_metadata));
            *mem = Arc::new(MemTable::new());
            Ok(())
        };
        let mut last_wal_seq = 0u64;
        for wal_num in &wal_numbers {
            let wal_path = path.join(StoreFileKind::Wal.file_name(*wal_num));
            let mut reader = WalReader::new(&wal_path)
                .with_ctx(|| format!("opening WAL {}", wal_path.display()))?;
            loop {
                match reader.read_record() {
                    Ok(Some(data)) => {
                        Self::replay_wal_record(
                            &data,
                            &active_memtable,
                            &mut last_wal_seq,
                            &mut max_sequence,
                        )
                        .with_ctx(|| format!("replaying WAL {}", wal_path.display()))?;
                        if !read_only
                            && active_memtable.approximate_size() >= options.write_buffer_size
                        {
                            spill(&mut active_memtable)?;
                        }
                    }
                    Ok(None) => break,
                    // A torn tail (crash mid-append) can surface as a corrupt
                    // record followed only by zero padding / a zero-extended
                    // file tail. Tolerate exactly that case for the highest
                    // non-empty recovered WAL: it was the active append target at
                    // crash. Empty higher WALs can be recovery-created orphans
                    // from a crash before the new log_number reached MANIFEST.
                    //
                    // Corruption in any earlier WAL, or corruption followed by
                    // non-zero data, is NOT a torn active tail. Silently
                    // recovering the prefix would drop committed records while
                    // still replaying newer WALs (a causal hole), and the
                    // post-recovery cleanup would then delete the WAL. Fail the
                    // open loudly instead and preserve the file for inspection.
                    Err(e) => {
                        // Only structural short-reads (partial header/payload/
                        // trailer / zero-extended tip) may be a torn active
                        // tail. Checksum, type, and other semantic failures fail
                        // closed: an untrusted length can already have skipped
                        // later valid records, so zero bytes past the advanced
                        // position are not proof of a safe prefix.
                        if Some(*wal_num) == recoverable_tail_wal_num
                            && reader.last_error_is_truncation()
                            && reader
                                .rest_is_zero_padding()
                                .with_ctx(|| format!("checking WAL tail {}", wal_path.display()))?
                        {
                            tracing::warn!(
                                "WAL {} has corrupt tail, stopping replay: {}",
                                wal_num,
                                e
                            );
                            break;
                        }
                        return Err(e).with_ctx(|| format!("replaying WAL {}", wal_path.display()));
                    }
                }
            }
            // Admission bounds apply to each original memtable independently.
            // Do not merge a same-key run across generations during replay.
            if !read_only && !active_memtable.is_empty() {
                spill(&mut active_memtable)?;
            }
        }

        let (wal_writer, wal_number) = if read_only {
            // Preserve the recovered WAL boundary as descriptive state. The
            // replayed memtable remains live and is published below.
            (None, versions.log_number())
        } else {
            // WAL replay has validated the store; open and truncate any
            // deferred torn MANIFEST tail before allocating or creating the
            // fresh active WAL so an unwritable MANIFEST fails without leaking
            // an empty WAL file on disk.
            versions.ensure_writable_manifest().ctx()?;

            // Create the fresh WAL up front so its number can be recorded in the
            // SAME MANIFEST edit that installs the recovered SST. Otherwise a crash
            // between installing the SST and advancing `log_number` would replay the
            // same WALs again and create a duplicate L0 file with identical keys.
            struct PendingWal {
                path: PathBuf,
                writer: Option<WalWriter>,
            }
            impl PendingWal {
                fn keep(mut self) -> WalWriter {
                    self.writer.take().expect("active pending WAL")
                }
            }
            impl Drop for PendingWal {
                fn drop(&mut self) {
                    if let Some(writer) = self.writer.take() {
                        drop(writer);
                        let _ = fs::remove_file(&self.path);
                    }
                }
            }
            let (wal_number, wal_writer) =
                WalWriter::create_numbered(&path, &versions.file_numbers).ctx()?;
            let pending_wal = PendingWal {
                path: path.join(StoreFileKind::Wal.file_name(wal_number)),
                writer: Some(wal_writer),
            };

            let mut edit = VersionEdit::new();
            edit.set_log_number(wal_number);
            edit.set_last_sequence(max_sequence);
            edit.set_next_file_number(versions.next_file_number());
            if recovery_outputs.is_empty() {
                versions.apply_metadata(edit).ctx()?;
            } else {
                let synced =
                    sync_new_sst_parent_dir(&versions.dir_sync_handle(), &versions.poison_flag())?;
                for meta in recovery_outputs {
                    edit.add_file(0, meta);
                }
                versions.log_and_apply_synced(edit, synced).ctx()?;
                staged.keep();
            }
            let wal_writer = pending_wal.keep();
            versions.sync_manifest().ctx()?;

            // Safe to clean up obsolete files now — the new log_number is durable
            // (so old WALs will never be replayed even if we crash here) and the
            // recovered version set defines the complete live SST set.
            Self::remove_orphan_files(&path, &versions);
            (Some(wal_writer), wal_number)
        };

        let next_sequence = max_sequence.checked_add(1).ok_or_else(|| {
            Error::invalid_argument("sequence number space exhausted".to_string())
        })?;
        let sequence_start = Arc::new(AtomicU64::new(next_sequence));
        let committed_sequence = Arc::new(AtomicU64::new(max_sequence));

        let has_bg_error = versions.has_bg_error.clone();
        let manifest_poisoned = versions.poison_flag();
        let dir_sync = versions.dir_sync_handle();

        let inner = Arc::new(Mutex::new(DBInner {
            active_memtable,
            immutable_memtables: VecDeque::new(),
            ingest_ceiling: Arc::new(AtomicU64::new(MAX_SEQUENCE_NUMBER)),
            l0_install_epoch: 0,
            wal_writer,
            wal_number,
            versions,
            closed_properties: None,
        }));

        // Spawn background compaction threads
        let compaction_shutdown = Arc::new(AtomicBool::new(false));
        let compaction_notify = Arc::new((Mutex::new(false), Condvar::new()));
        #[cfg(test)]
        LAST_COMPACTION_SHUTDOWN_FLAG
            .with(|sink| *sink.borrow_mut() = Some(compaction_shutdown.clone()));
        let bg_error: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let compacting_files = Arc::new(CompactionClaims::new());

        // Wrap the user's compaction filter with lazy-delete support.
        let dead_keys = Arc::new(RwLock::new(HashSet::new()));
        let filtered_dead_keys = Arc::new(Mutex::new(HashSet::new()));
        {
            let lazy_filter = LazyDeleteFilter {
                dead_keys: dead_keys.clone(),
                filtered_keys: filtered_dead_keys.clone(),
                user_filter: options.compaction_filter.take(),
            };
            options.compaction_filter = Some(Arc::new(lazy_filter));
        }
        let dead_key_sweep = Arc::new(DeadKeySweepScheduler::new());

        let (l0_file_count, super_version) = {
            let g = inner.lock();
            let version = g.versions.current();
            let files = version.l0_file_count();
            let l0 = Arc::new(AtomicUsize::new(files));
            #[cfg(feature = "bench-metrics")]
            {
                stats.l0_profile.lock().peak_installed_l0_files = files as u64;
            }
            let sv = Arc::new(ArcSwap::from_pointee(SuperVersion {
                active_memtable: g.active_memtable.clone(),
                immutable_memtables: g.immutable_memtables.iter().cloned().collect(),
                version,
                ingest_ceiling: g.ingest_ceiling.clone(),
            }));
            (l0, sv)
        };
        let read_compaction_hints = Arc::new(Mutex::new(Vec::<CompactionHint>::new()));
        let read = Arc::new(ReadState {
            read_only,
            committed_sequence,
            lifecycle: AtomicU8::new(read::OPEN),
            builds: builds.clone(),
            db_id: NEXT_DB_ID
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
                .expect("database ID space exhausted"),
            has_bg_error: has_bg_error.clone(),
            bg_error: bg_error.clone(),
            manifest_poisoned: manifest_poisoned.clone(),
            stats: stats.clone(),
            compaction_notify: compaction_notify.clone(),
            super_version: super_version.clone(),
            read_compaction_hints: read_compaction_hints.clone(),
        });
        let write_queue = Arc::new(Mutex::new(WriteQueueState {
            waiting_barriers: 0,
            queue: VecDeque::new(),
            leader_active: false,
        }));
        let write_cv = Arc::new(Condvar::new());
        let snapshot_list = Arc::new(SnapshotList::new());
        let flush_queue = Arc::new(FlushQueue::default());
        let worker_lifecycle = Arc::new(WorkerLifecycle::default());
        for i in 0..num_compaction_threads {
            let bg_flush_queue = flush_queue.clone();
            let bg_read = Arc::clone(&read);
            let bg_write_queue = Arc::clone(&write_queue);
            let bg_write_cv = Arc::clone(&write_cv);
            let bg_inner = Arc::clone(&inner);
            let bg_path = path.clone();
            let bg_options = options.clone();
            let bg_table_cache = table_cache.clone();
            let bg_block_cache = block_cache.clone();
            let bg_builds = builds.clone();
            let bg_rate_limiter = rate_limiter.clone();
            let bg_stats = stats.clone();
            let bg_l0_count = l0_file_count.clone();
            let bg_sv = super_version.clone();
            let shutdown = compaction_shutdown.clone();
            let notify = compaction_notify.clone();
            let bg_hints = read_compaction_hints.clone();
            let bg_snapshot_list = snapshot_list.clone();
            let bg_has_error = has_bg_error.clone();
            let bg_error_msg = bg_error.clone();
            let bg_compacting_files = compacting_files.clone();
            let bg_dead_keys = dead_keys.clone();
            let bg_filtered_dead_keys = filtered_dead_keys.clone();
            let bg_dead_key_sweep = dead_key_sweep.clone();
            let bg_manifest_poisoned = manifest_poisoned.clone();
            let bg_dir_sync = dir_sync.clone();
            let worker_exit = WorkerLifecycle::enter(&worker_lifecycle);

            let handle = thread::Builder::new()
                .name(format!("mmdb-compaction-{}", i))
                .spawn(move || {
                    worker_exit.run(move || {
                        // Helper: set background error and log it.
                        let set_error = |msg: String| {
                            tracing::error!("{}", msg);
                            bg_error_msg.lock().get_or_insert(msg.clone());
                            bg_has_error.store(true, Ordering::Release);
                            bg_flush_queue.fail(Error::background(msg));
                        };
                        let latch_error = |msg: String| {
                            let _inner = bg_inner.lock();
                            if !bg_has_error.load(Ordering::Acquire) {
                                set_error(msg);
                            }
                        };
                        // Publish fail-stop while a panic unwinds without
                        // logging: the outer `catch_unwind` arm extracts the
                        // payload, logs it once, and upgrades this placeholder
                        // when no earlier root cause is latched.
                        let publish_panic = |msg: String| {
                            bg_error_msg.lock().get_or_insert(msg.clone());
                            bg_has_error.store(true, Ordering::Release);
                            bg_flush_queue.fail(Error::background(msg));
                        };

                        // Declaring a `PublishFailStopOnPanic` after a
                        // `CompactionClaim` makes a panic in a user filter or
                        // collector publish fail-stop before the claim releases
                        // its inputs and wakes claim waiters. The outer
                        // `catch_unwind` arm then observes an already latched
                        // error instead of racing a woken drain.

                        let should_stop = || {
                            shutdown.load(Ordering::Acquire)
                                || bg_has_error.load(Ordering::Acquire)
                                || bg_manifest_poisoned.load(Ordering::Acquire)
                        };
                        let drain_and_prune_filtered = || {
                            if should_stop() {
                                return;
                            }
                            let candidates: Vec<Vec<u8>> =
                                mem::take(&mut *bg_filtered_dead_keys.lock())
                                    .into_iter()
                                    .collect();
                            DeadKeyPruneCtx {
                                read: &bg_read,
                                write_queue: &bg_write_queue,
                                write_cv: &bg_write_cv,
                                dead_keys: &bg_dead_keys,
                                filtered_dead_keys: &bg_filtered_dead_keys,
                                dead_key_sweep: &bg_dead_key_sweep,
                            }
                            .prune_candidates(candidates, should_stop);
                        };
                        let mut retry_l0 = false;
                        loop {
                            // Wait for notification
                            {
                                let (lock, cvar) = &*notify;
                                let mut has_work = lock.lock();
                                while !*has_work && !should_stop() {
                                    cvar.wait(&mut has_work);
                                }
                                *has_work = false; // consumed
                            }
                            if should_stop() {
                                break;
                            }

                            // Wrap compaction work in catch_unwind to prevent
                            // thread death from panics in corrupt data paths.
                            let result = catch_unwind(AssertUnwindSafe(
                                || -> std::result::Result<(), String> {
                                    // Run pending organic compactions first (L0 and byte-budget
                                    // levels take strict precedence over optional read hints),
                                    // and re-check organic budgets whenever a hint or dead-key
                                    // sweep installs an edit that pushes a level over budget.
                                    let mut hold_deferred_sweep = false;
                                    loop {
                                        loop {
                                            loop {
                                            // Phase 1: pick and claim (short lock)
                                            let pick = {
                                                let inner = bg_inner.lock();
                                                let version = inner.versions.current();
                                                let mut claimed = bg_compacting_files.lock();
                                                if should_stop() {
                                                    return Ok(());
                                                }
                                                match LeveledCompaction::pick_compaction(
                                                    &version,
                                                    &bg_options,
                                                    &claimed,
                                                ) {
                                                    Some(task) => {
                                                        let l0_inputs: Vec<u64> = if task.level == 0
                                                        {
                                                            task.input_files_level
                                                                .iter()
                                                                .map(|f| f.meta.number)
                                                                .collect()
                                                        } else {
                                                            Vec::new()
                                                        };
                                                        let file_numbers =
                                                            inner.versions.file_numbers.clone();
                                                        let all_inputs: Vec<_> = task
                                                            .input_files_level
                                                            .iter()
                                                            .chain(task.input_files_next.iter())
                                                            .cloned()
                                                            .collect();
                                                        let is_bottom =
                                                            LeveledCompaction::is_bottommost_level(
                                                                &version,
                                                                task.level,
                                                                bg_options.num_levels,
                                                                &all_inputs,
                                                            );
                                                        let claimed_numbers: Vec<u64> = all_inputs
                                                            .iter()
                                                            .map(|f| f.meta.number)
                                                            .collect();
                                                        claimed.extend(
                                                            claimed_numbers.iter().copied(),
                                                        );
                                                        let active_snaps =
                                                            bg_snapshot_list.as_sorted_vec();
                                                        Some((
                                                            task,
                                                            file_numbers,
                                                            l0_inputs,
                                                            is_bottom,
                                                            active_snaps,
                                                            claimed_numbers,
                                                        ))
                                                    }
                                                    None => None,
                                                }
                                            };

                                            let Some((
                                                task,
                                                file_numbers,
                                                l0_inputs,
                                                is_bottom,
                                                active_snaps,
                                                claimed_numbers,
                                            )) = pick
                                            else {
                                                break;
                                            };
                                            let installed = {
                                                let _claim = CompactionClaim {
                                                    claims: Arc::clone(&bg_compacting_files),
                                                    numbers: claimed_numbers,
                                                };
                                                let _publish_panic =
                                                    PublishFailStopOnPanic(Some(&publish_panic));

                                                // Phase 2: I/O (no lock held)
                                                let ctx = CompactionContext {
                                                    db_path: &bg_path,
                                                    table_cache: Some(&bg_table_cache),
                                                    dir_sync: &bg_dir_sync,
                                                    manifest_poisoned: &bg_manifest_poisoned,
                                                    options: &bg_options,
                                                    builds: &bg_builds,
                                                    rate_limiter: Some(&bg_rate_limiter),
                                                    stats: Some(&bg_stats),
                                                    active_snapshots: &active_snaps,
                                                };
                                                let output =
                                                    LeveledCompaction::execute_compaction_io(
                                                        &ctx,
                                                        &task,
                                                        &file_numbers,
                                                        is_bottom,
                                                    )
                                                    .map_err(|e| {
                                                        let msg = format!("compaction error: {e}");
                                                        latch_error(msg.clone());
                                                        msg
                                                    })?;

                                                // Phase 3: validate and install the directory-synced outputs.
                                                let (cleanup, manifest_handle) = {
                                                    let mut inner = bg_inner.lock();
                                                    let cleanup =
                                                        match LeveledCompaction::install_compaction(
                                                            output,
                                                            &mut inner.versions,
                                                            Some(&bg_table_cache),
                                                            Some(&bg_block_cache),
                                                            &bg_path,
                                                            Some(&bg_stats),
                                                            !bg_snapshot_list.is_empty(),
                                                        ) {
                                                            Ok(cleanup) => cleanup,
                                                            Err(e) => {
                                                                let msg = format!(
                                                                    "compaction install error: {e}"
                                                                );
                                                                if !bg_has_error
                                                                    .load(Ordering::Acquire)
                                                                {
                                                                    set_error(msg.clone());
                                                                }
                                                                return Err(msg);
                                                            }
                                                        };
                                                    let manifest_handle =
                                                        publish_installed_compaction(
                                                            &cleanup,
                                                            &inner,
                                                            &bg_block_cache,
                                                            l0_inputs.iter().copied(),
                                                            &bg_l0_count,
                                                            &bg_sv,
                                                            Some(&bg_dead_key_sweep),
                                                        );
                                                    (cleanup, manifest_handle)
                                                };
                                                // Phase 4: sync manifest + delete old SSTs (no lock)
                                                if let Some(manifest_handle) = manifest_handle {
                                                    if let Err(e) = confirm_manifest_durable(
                                                        &manifest_handle,
                                                        &bg_manifest_poisoned,
                                                    ) {
                                                        let msg =
                                                            format!("manifest sync error: {e}");
                                                        latch_error(msg.clone());
                                                        return Err(msg);
                                                    }
                                                    LeveledCompaction::run_post_compaction_cleanup(
                                                        &cleanup, &bg_path,
                                                    );
                                                    true
                                                } else {
                                                    false
                                                }
                                            };
                                            // Release `CompactionClaim` before pruning: `prune_candidates`
                                            // acquires `write_queue`, while an L0 stop-trigger write stall
                                            // holds `write_queue` across `CompactionClaims::wait_until_empty`.
                                            if installed {
                                                drain_and_prune_filtered();
                                            }
                                        }

                                        // Drain read-compaction hints only after organic backlog clears.
                                        let mut hint_installed = false;
                                        let hints: Vec<CompactionHint> =
                                            mem::take(&mut *bg_hints.lock());
                                        if !hints.is_empty() {
                                            for hint in &hints {
                                                if should_stop() {
                                                    return Ok(());
                                                }
                                                // Evaluate user filter `is_noop()` outside `DB::inner`,
                                                // covered by the SST callback re-entrancy guard.
                                                let allow_trivial_move = {
                                                    let _build = bg_builds.enter();
                                                    bg_options
                                                        .compaction_filter
                                                        .as_ref()
                                                        .is_none_or(|f| f.is_noop())
                                                };
                                                let pick = {
                                                    let inner = bg_inner.lock();
                                                    let version = inner.versions.current();
                                                    let mut claimed = bg_compacting_files.lock();
                                                    if should_stop() {
                                                        return Ok(());
                                                    }
                                                    LeveledCompaction::pick_compaction_for_hint(
                                                        &version,
                                                        &bg_options,
                                                        hint,
                                                        &claimed,
                                                        allow_trivial_move,
                                                    )
                                                    .map(|task| {
                                                        let file_numbers =
                                                            inner.versions.file_numbers.clone();
                                                        let all_inputs: Vec<_> = task
                                                            .input_files_level
                                                            .iter()
                                                            .chain(task.input_files_next.iter())
                                                            .cloned()
                                                            .collect();
                                                        let is_bottom =
                                                            LeveledCompaction::is_bottommost_level(
                                                                &version,
                                                                task.level,
                                                                bg_options.num_levels,
                                                                &all_inputs,
                                                            );
                                                        let claimed_numbers: Vec<u64> = all_inputs
                                                            .iter()
                                                            .map(|f| f.meta.number)
                                                            .collect();
                                                        claimed.extend(
                                                            claimed_numbers.iter().copied(),
                                                        );
                                                        let active_snaps =
                                                            bg_snapshot_list.as_sorted_vec();
                                                        (
                                                            task,
                                                            file_numbers,
                                                            is_bottom,
                                                            active_snaps,
                                                            claimed_numbers,
                                                        )
                                                    })
                                                };

                                                if let Some((
                                                    task,
                                                    file_numbers,
                                                    is_bottom,
                                                    active_snaps,
                                                    claimed_numbers,
                                                )) = pick
                                                {
                                                    let installed = {
                                                        let _claim = CompactionClaim {
                                                            claims: Arc::clone(
                                                                &bg_compacting_files,
                                                            ),
                                                            numbers: claimed_numbers,
                                                        };
                                                        let _publish_panic =
                                                            PublishFailStopOnPanic(Some(
                                                                &publish_panic,
                                                            ));
                                                        let ctx = CompactionContext {
                                                            db_path: &bg_path,
                                                            table_cache: Some(&bg_table_cache),
                                                            dir_sync: &bg_dir_sync,
                                                            manifest_poisoned:
                                                                &bg_manifest_poisoned,
                                                            options: &bg_options,
                                                            builds: &bg_builds,
                                                            rate_limiter: Some(&bg_rate_limiter),
                                                            stats: Some(&bg_stats),
                                                            active_snapshots: &active_snaps,
                                                        };
                                                        let output =
                                                            LeveledCompaction::execute_compaction_io(
                                                                &ctx,
                                                                &task,
                                                                &file_numbers,
                                                                is_bottom,
                                                            )
                                                            .map_err(|e| {
                                                                let msg = format!(
                                                                    "hint compaction error: {e}"
                                                                );
                                                                latch_error(msg.clone());
                                                                msg
                                                            })?;

                                                        let (cleanup, manifest_handle) = {
                                                            let mut inner = bg_inner.lock();
                                                            let cleanup = match LeveledCompaction::install_compaction(
                                                                output,
                                                                &mut inner.versions,
                                                                Some(&bg_table_cache),
                                                                Some(&bg_block_cache),
                                                                &bg_path,
                                                                Some(&bg_stats),
                                                                !bg_snapshot_list.is_empty(),
                                                            ) {
                                                                Ok(cleanup) => cleanup,
                                                                Err(e) => {
                                                                    let msg = format!(
                                                                        "hint compaction install error: {e}"
                                                                    );
                                                                    if !bg_has_error
                                                                        .load(Ordering::Acquire)
                                                                    {
                                                                        set_error(msg.clone());
                                                                    }
                                                                    return Err(msg);
                                                                }
                                                            };
                                                            let manifest_handle =
                                                                publish_installed_compaction(
                                                                    &cleanup,
                                                                    &inner,
                                                                    &bg_block_cache,
                                                                    std::iter::empty(),
                                                                    &bg_l0_count,
                                                                    &bg_sv,
                                                                    Some(&bg_dead_key_sweep),
                                                                );
                                                            (cleanup, manifest_handle)
                                                        };
                                                        if let Some(manifest_handle) =
                                                            manifest_handle
                                                        {
                                                            if let Err(e) =
                                                                confirm_manifest_durable(
                                                                    &manifest_handle,
                                                                    &bg_manifest_poisoned,
                                                                )
                                                            {
                                                                let msg = format!(
                                                                    "manifest sync error: {e}"
                                                                );
                                                                latch_error(msg.clone());
                                                                return Err(msg);
                                                            }
                                                            LeveledCompaction::run_post_compaction_cleanup(
                                                                &cleanup, &bg_path,
                                                            );
                                                            true
                                                        } else {
                                                            false
                                                        }
                                                    };
                                                    if installed {
                                                        hint_installed = true;
                                                        drain_and_prune_filtered();
                                                    }
                                                }
                                            }
                                        }
                                        if !hint_installed {
                                            break;
                                        }
                                    }

                                    // A pending sweep stays queued while snapshots
                                    // are active. Once runnable, process deeper
                                    // levels first so removing older copies can make
                                    // shallower copies eligible in the same pass.
                                    while !hold_deferred_sweep {
                                        if should_stop()
                                            || !bg_dead_key_sweep.is_pending()
                                            || !bg_snapshot_list.is_empty()
                                            || !bg_dead_key_sweep.try_start()
                                        {
                                            break;
                                        }

                                        let mut blocked_by_snapshot = false;
                                        let mut deferred_l0 = false;
                                        let mut waited_for_claim = false;
                                        for level in (0..bg_options.num_levels).rev() {
                                            if should_stop() {
                                                bg_dead_key_sweep.finish(true);
                                                return Ok(());
                                            }
                                            blocked_by_snapshot |= !bg_snapshot_list.is_empty();
                                            let ctx = CompactionContext {
                                                db_path: &bg_path,
                                                table_cache: Some(&bg_table_cache),
                                                dir_sync: &bg_dir_sync,
                                                manifest_poisoned: &bg_manifest_poisoned,
                                                options: &bg_options,
                                                builds: &bg_builds,
                                                rate_limiter: Some(&bg_rate_limiter),
                                                stats: Some(&bg_stats),
                                                active_snapshots: &[],
                                            };
                                            let on_sweep_error = |e: &Error| {
                                                latch_error(format!(
                                                    "dead-key sweep error at L{level}: {e}"
                                                ));
                                            };
                                            let rewrite = LevelRewrite {
                                                inner: &bg_inner,
                                                snapshots: &bg_snapshot_list,
                                                claims: &bg_compacting_files,
                                                table_cache: &bg_table_cache,
                                                block_cache: &bg_block_cache,
                                                super_version: &bg_sv,
                                                l0_count: &bg_l0_count,
                                                mode: RewriteMode::Background {
                                                    shutdown: &shutdown,
                                                    has_bg_error: &bg_has_error,
                                                    manifest_poisoned: &bg_manifest_poisoned,
                                                    on_error: &on_sweep_error,
                                                    on_panic: &publish_panic,
                                                },
                                            };
                                            let outcome = rewrite
                                                .run(level, &ctx, level == 0 && retry_l0)
                                                .map_err(|e| {
                                                    format!("dead-key sweep error at L{level}: {e}")
                                                })?;
                                            blocked_by_snapshot |= outcome.blocked_by_snapshot;
                                            waited_for_claim |= outcome.waited_for_claim;
                                            if level == 0 {
                                                deferred_l0 = !outcome.swept;
                                                retry_l0 = !outcome.swept && !retry_l0;
                                            }
                                            blocked_by_snapshot |= !bg_snapshot_list.is_empty();
                                        }
                                        // Prune keys removed by this pass while the sweep is still
                                        // `Running` / `RunningPending` (and all compaction claims
                                        // are released) so settled registrations clear `owed`
                                        // before `finish` and before another worker can start.
                                        drain_and_prune_filtered();
                                        #[cfg(test)]
                                        if deferred_l0 {
                                            let hook = bg_dead_key_sweep
                                                .before_deferred_finish
                                                .lock()
                                                .take();
                                            if let Some(hook) = hook {
                                                hook();
                                            }
                                        }
                                        // A claim holder may have installed output in a
                                        // deeper level already visited by this pass.
                                        // Revisit all levels after waiting for it.
                                        bg_dead_key_sweep
                                            .finish(blocked_by_snapshot || deferred_l0 || waited_for_claim);
                                        // Publish Pending before checking whether the
                                        // flush is still in flight. Another worker may
                                        // have consumed its notification while this
                                        // sweep was Running. If it already installed,
                                        // retry here; otherwise its install follows
                                        // this locked check and sends a new wake.
                                        if deferred_l0
                                            && !bg_inner.lock().immutable_memtables.is_empty()
                                        {
                                            hold_deferred_sweep = true;
                                            break;
                                        }
                                    }
                                    let more_organic_work =
                                        !should_stop() && {
                                            let inner = bg_inner.lock();
                                            let version = inner.versions.current();
                                            let claimed = bg_compacting_files.lock();
                                            LeveledCompaction::pick_compaction(
                                                &version,
                                                &bg_options,
                                                &claimed,
                                            )
                                            .is_some()
                                        };
                                    if !more_organic_work {
                                        break;
                                    }
                                    }
                                    Ok(())
                                },
                            ));

                            match result {
                                Ok(Ok(())) => {
                                    #[cfg(test)]
                                    bg_dead_key_sweep
                                        .completed_passes
                                        .fetch_add(1, Ordering::Release);
                                }
                                Ok(Err(msg)) => {
                                    if !bg_has_error.load(Ordering::Acquire) {
                                        set_error(msg);
                                    }
                                    break;
                                }
                                Err(panic_payload) => {
                                    let msg = if let Some(s) =
                                        panic_payload.downcast_ref::<String>()
                                    {
                                        format!("{PANIC_FAIL_STOP_PLACEHOLDER}: {s}")
                                    } else if let Some(s) = panic_payload.downcast_ref::<&str>() {
                                        format!("{PANIC_FAIL_STOP_PLACEHOLDER}: {s}")
                                    } else {
                                        format!(
                                            "{PANIC_FAIL_STOP_PLACEHOLDER} with unknown payload"
                                        )
                                    };
                                    // The unwinding guard already latched a
                                    // payload-less placeholder before the
                                    // claim released. Log the panic exactly
                                    // once, then upgrade only that placeholder:
                                    // an earlier root-cause error stays first.
                                    tracing::error!("{}", msg);
                                    let upgraded = {
                                        let mut slot = bg_error_msg.lock();
                                        if slot.as_deref() == Some(PANIC_FAIL_STOP_PLACEHOLDER) {
                                            *slot = Some(msg.clone());
                                            true
                                        } else {
                                            false
                                        }
                                    };
                                    if upgraded {
                                        bg_flush_queue.upgrade_panic_error(
                                            PANIC_FAIL_STOP_PLACEHOLDER,
                                            Error::background(msg),
                                        );
                                    } else if !bg_has_error.load(Ordering::Acquire) {
                                        // The panic escaped outside any claimed
                                        // job, so no guard published it.
                                        bg_error_msg.lock().get_or_insert(msg.clone());
                                        bg_has_error.store(true, Ordering::Release);
                                        bg_flush_queue.fail(Error::background(msg));
                                    }
                                    break;
                                }
                            }
                        }
                    });
                });
            // Test-only: force this iteration to be reported as a failed
            // spawn. Any real handle just created above is dropped
            // (detached) rather than tracked — its thread still shares
            // `compaction_shutdown`/`compaction_notify` with every other
            // worker, so it exits once the `Err` branch below signals
            // shutdown, same as the genuinely-prior workers.
            #[cfg(test)]
            let handle = if FAIL_COMPACTION_SPAWN_AT.with(|f| f.get()) == Some(i) {
                Err(io::Error::other(
                    "test-injected compaction thread spawn failure",
                ))
            } else {
                handle
            };
            match handle {
                Ok(handle) => compaction_handles.push(handle),
                Err(e) => {
                    // Partial startup failure: workers 0..i already spawned
                    // are running and blocked on `compaction_notify`, each
                    // holding Arc clones of `inner`/`super_version`/etc.
                    // Returning here without unwinding them would leak both
                    // the threads and everything they keep alive for the
                    // rest of the process — signal and wake them, then join
                    // before propagating the spawn error.
                    {
                        let (lock, cvar) = &*compaction_notify;
                        let _guard = lock.lock();
                        compaction_shutdown.store(true, Ordering::Release);
                        cvar.notify_all();
                    }
                    rate_limiter.stop();
                    for h in compaction_handles.drain(..) {
                        let _ = h.join();
                    }
                    return Err(e).with_ctx(|| "failed to spawn compaction thread");
                }
            }
        }

        let db = Self {
            read,
            path: requested_path,
            storage_path: path,
            dir_sync,
            options,
            inner,
            sequence: sequence_start.clone(),
            write_queue,
            write_cv,
            next_write_group_id: AtomicU64::new(1),
            flush_queue: flush_queue.clone(),
            flush_worker: Mutex::new(None),
            synced_wal_seq: AtomicU64::new(max_sequence),
            maintenance: Mutex::new(MaintenanceState::default()),
            maintenance_cv: Condvar::new(),

            block_cache,
            table_cache,
            rate_limiter,
            compaction_shutdown,
            compaction_handles: Mutex::new(compaction_handles),
            worker_lifecycle: Arc::clone(&worker_lifecycle),
            compacting_files,
            l0_file_count,

            snapshot_list,
            lock_file: Mutex::new(lock_file),
            dead_keys,
            filtered_dead_keys,
            dead_key_sweep,
            dead_key_prune_cursor: AtomicUsize::new(0),
        };
        detach_on_err.0 = None;

        if !read_only {
            let ctx = db.flush_context();
            let worker_exit = WorkerLifecycle::enter(&worker_lifecycle);
            *db.flush_worker.lock() = Some(
                thread::Builder::new()
                    .name("mmdb-flush".into())
                    .spawn(move || worker_exit.run(move || flush_queue.run(&ctx)))
                    .ctx()?,
            );
        }

        // Kick the background compaction threads once at startup. A DB
        // opened with a pre-existing L0 backlog (e.g. WAL-recovery SSTs
        // accumulated across short-lived processes) would otherwise not
        // compact until the first memtable flush of THIS process signals
        // the background thread — while every write pays the L0-slowdown
        // penalty (and small workloads may never fill a memtable at all,
        // making the stall permanent). The thread re-checks
        // `pick_compaction` and goes back to sleep if there is nothing
        // to do, so an unconditional signal is free.
        if !read_only {
            db.read.signal_compaction();
        }

        Ok(db)
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.put_with_options(&WriteOptions::default(), key, value)
    }

    pub fn put_with_options(
        &self,
        write_options: &WriteOptions,
        key: &[u8],
        value: &[u8],
    ) -> Result<()> {
        self.check_writable().ctx()?;
        let mut batch = WriteBatch::new();
        batch.put(key, value);
        self.write_batch_inner(batch, write_options)
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.delete_with_options(&WriteOptions::default(), key)
    }

    pub fn delete_with_options(&self, write_options: &WriteOptions, key: &[u8]) -> Result<()> {
        self.check_writable().ctx()?;
        let mut batch = WriteBatch::new();
        batch.delete(key);
        self.write_batch_inner(batch, write_options)
    }

    /// Delete all keys in the range [begin, end).
    /// The combined endpoint length must not exceed [`crate::MAX_RANGE_DELETE_SIZE`].
    /// When 6,290,928 distinct snapshot sequences are live, every batch containing
    /// a nonempty range deletion returns [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument)
    /// before WAL append. This reserves room for the latest visible deletion and
    /// both maximum-length endpoints in a single range-deletion leaf.
    pub fn delete_range(&self, begin: &[u8], end: &[u8]) -> Result<()> {
        self.delete_range_with_options(&WriteOptions::default(), begin, end)
    }

    pub fn delete_range_with_options(
        &self,
        write_options: &WriteOptions,
        begin: &[u8],
        end: &[u8],
    ) -> Result<()> {
        self.check_writable().ctx()?;
        let mut batch = WriteBatch::new();
        batch.delete_range(begin, end);
        self.write_batch_inner(batch, write_options)
    }

    pub fn write(&self, batch: WriteBatch) -> Result<()> {
        self.write_with_options(&WriteOptions::default(), batch)
    }

    pub fn write_with_options(
        &self,
        write_options: &WriteOptions,
        batch: WriteBatch,
    ) -> Result<()> {
        self.check_writable().ctx()?;
        batch.check_valid().ctx()?;
        if batch.is_empty() {
            return Ok(());
        }
        self.write_batch_inner(batch, write_options)
    }

    /// Apply `batch` with `write_options` and return group-commit identity and timings.
    pub fn write_with_report(
        &self,
        write_options: &WriteOptions,
        batch: WriteBatch,
    ) -> Result<WriteReport> {
        self.check_writable().ctx()?;
        batch.check_valid().ctx()?;
        if batch.is_empty() {
            return Ok(WriteReport {
                sequence: self.read.current_sequence(),
                ..WriteReport::default()
            });
        }
        let (_, report) = self.write_batch_full(batch, write_options, false, true)?;
        Ok(report.expect("reported write populates WriteReport"))
    }

    /// Apply `batch` and atomically register an [`ArcSnapshot`] at the batch's
    /// committed sequence under the same write-lock acquisition (or at the
    /// current committed sequence when `batch` is empty).
    pub fn write_and_snapshot(
        &self,
        write_options: &WriteOptions,
        batch: WriteBatch,
    ) -> Result<ArcSnapshot> {
        self.check_writable().ctx()?;
        batch.check_valid().ctx()?;
        if batch.is_empty() {
            return Ok(self.arc_snapshot());
        }
        let (snapshot, _) = self.write_batch_full(batch, write_options, true, false)?;
        Ok(snapshot.expect("snapshot write populates ArcSnapshot"))
    }

    /// Apply `batch`, register an [`ArcSnapshot`] at its committed sequence,
    /// and return the group-commit report from one write-lock acquisition.
    pub fn write_and_snapshot_with_report(
        &self,
        write_options: &WriteOptions,
        batch: WriteBatch,
    ) -> Result<(ArcSnapshot, WriteReport)> {
        self.check_writable().ctx()?;
        batch.check_valid().ctx()?;
        if batch.is_empty() {
            let snapshot = self.arc_snapshot();
            let sequence = snapshot.sequence();
            return Ok((
                snapshot,
                WriteReport {
                    sequence,
                    ..WriteReport::default()
                },
            ));
        }
        let (snapshot, report) = self.write_batch_full(batch, write_options, true, true)?;
        Ok((
            snapshot.expect("snapshot write populates ArcSnapshot"),
            report.expect("reported write populates WriteReport"),
        ))
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.get_with_options(&ReadOptions::default(), key)
    }

    pub fn get_with_options(&self, options: &ReadOptions, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.read.point_lookup(options, key)
    }

    /// Borrow the visible value bytes for `key` inside `f` without copying uncached
    /// uncompressed SST blocks or retaining a [`PinnedSlice`] after `f` returns.
    pub fn with_value<R>(
        &self,
        options: &ReadOptions<'_>,
        key: &[u8],
        f: impl FnOnce(Option<&[u8]>) -> R,
    ) -> Result<R> {
        self.read.with_value(options, key, f)
    }

    /// Look up a visible value and retain its backing memory.
    pub fn get_pinned(&self, key: &[u8]) -> Result<Option<PinnedSlice>> {
        self.get_pinned_with_options(&ReadOptions::default(), key)
    }

    /// Check visibility at the current committed sequence without copying the value.
    pub fn contains_key(&self, key: &[u8]) -> Result<bool> {
        self.contains_key_with_options(&ReadOptions::default(), key)
    }

    /// Check existence using the supplied snapshot and cache policy.
    pub fn contains_key_with_options(&self, options: &ReadOptions<'_>, key: &[u8]) -> Result<bool> {
        Ok(self.read.point_lookup::<usize>(options, key)?.is_some())
    }

    /// Read using the supplied snapshot and cache policy. The returned pin owns its backing storage.
    pub fn get_pinned_with_options(
        &self,
        options: &ReadOptions<'_>,
        key: &[u8],
    ) -> Result<Option<PinnedSlice>> {
        self.read.point_lookup(options, key)
    }

    /// Read up to [`MAX_GROUPED_READ_KEYS`](crate::MAX_GROUPED_READ_KEYS) keys
    /// from one committed sequence. The result preserves input order,
    /// repeated keys and missing values. A lookup error fails the call.
    /// Each returned [`PinnedSlice`] may retain a whole block or memtable.
    ///
    /// ```
    /// # let dir = tempfile::tempdir()?;
    /// # let db = mmdb::DB::open(mmdb::DbOptions::default(), dir.path())?;
    /// db.put(b"user:alice", b"active")?;
    /// let slots = db.get_many_pinned(&[b"user:alice", b"user:bob", b"user:alice"])?;
    /// assert_eq!(slots[0].as_deref(), Some(b"active".as_slice()));
    /// assert!(slots[1].is_none());
    /// assert_eq!(slots[2].as_deref(), slots[0].as_deref());
    /// # Ok::<(), mmdb::Error>(())
    /// ```
    pub fn get_many_pinned(&self, keys: &[&[u8]]) -> Result<Vec<Option<PinnedSlice>>> {
        self.get_many_pinned_with_options(&ReadOptions::default(), keys)
    }

    /// Read a group using the supplied snapshot and cache policy. The
    /// snapshot, when present, must belong to this DB, including for an
    /// empty group. On a usable handle an oversized group returns
    /// [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument).
    /// As with [`Self::get_pinned_with_options`], scan bounds and scan-only
    /// predicates do not filter point reads.
    pub fn get_many_pinned_with_options(
        &self,
        options: &ReadOptions<'_>,
        keys: &[&[u8]],
    ) -> Result<Vec<Option<PinnedSlice>>> {
        self.read.grouped_point_lookup(options, keys)
    }

    /// Read up to [`MAX_GROUPED_READ_KEYS`](crate::MAX_GROUPED_READ_KEYS) keys
    /// at one sequence into caller-provided `out` slots without allocating a
    /// result vector. `out.len()` must equal `keys.len()`. On error, every
    /// slot in `out` is cleared to `None`.
    pub fn get_many_pinned_into(
        &self,
        options: &ReadOptions<'_>,
        keys: &[&[u8]],
        out: &mut [Option<PinnedSlice>],
    ) -> Result<()> {
        self.read.grouped_point_lookup_into(options, keys, out)
    }

    /// Create a forward iterator over the entire database.
    ///
    /// Scans all keys in order. No SST pruning is applied.
    /// Equivalent to `iter_with_options(&ReadOptions::default())`.
    ///
    /// Prefer `iter_with_prefix()` or `iter_with_range()` when only a subset of
    /// keys is needed — both can skip irrelevant SST files.
    pub fn iter(&self) -> Result<DBIterator> {
        self.iter_with_options(&ReadOptions::default())
    }

    /// Create a forward iterator over the entire database with options.
    ///
    /// Uses streaming `TableIterator`s for SST files (O(1 block) memory per SST).
    /// Use `ReadOptions::iterate_lower_bound` / `iterate_upper_bound` to restrict
    /// the scan and prune SST point sources outside those bounds. Range
    /// tombstones that can cover in-range keys are retained independently.
    pub fn iter_with_options(&self, options: &ReadOptions) -> Result<DBIterator> {
        self.iter_with_range(options, None, None)
    }

    /// Create a forward iterator for an arbitrary key range `[lower_bound, upper_bound)`.
    ///
    /// Each explicit bound is intersected with the bounds in [`ReadOptions`].
    /// `None` leaves that side open. The scan prunes point sources outside the
    /// resulting range and accounts separately for overlapping range tombstones.
    /// For keys that share a prefix, [`Self::iter_with_prefix`] can also use
    /// the SST's prefix Bloom filter.
    pub fn iter_with_range(
        &self,
        options: &ReadOptions,
        lower_bound: Option<&[u8]>,
        upper_bound: Option<&[u8]>,
    ) -> Result<DBIterator> {
        self.read
            .scan(options, lower_bound, upper_bound, None, None)
    }

    /// Create a prefix-bounded iterator with full options support.
    ///
    /// Iterates over all keys that start with `prefix` in order.
    ///
    /// The prefix interval is intersected with the bounds in [`ReadOptions`].
    /// When an SST has a prefix Bloom filter and `prefix.len() >= prefix_len`,
    /// a negative probe skips that file's point entries. The scan still checks
    /// range deletions that can cover keys in the prefix.
    pub fn iter_with_prefix(&self, prefix: &[u8], options: &ReadOptions) -> Result<DBIterator> {
        let upper = types::prefix_successor(prefix);
        self.read
            .scan(options, Some(prefix), upper.as_deref(), Some(prefix), None)
    }

    /// Create a forward iterator that merges uncommitted batch writes with the
    /// current DB state. The iterator is a snapshot read at the committed
    /// sequence captured here. Batch entries use higher sequence numbers
    /// in operation order. Later commits in the active memtable stay hidden,
    /// including commits with the same sequence as an overlay entry.
    pub fn iter_with_batch(&self, batch: &WriteBatchWithIndex) -> Result<DBIterator> {
        self.read
            .scan(&ReadOptions::default(), None, None, None, Some(batch))
    }

    pub(crate) fn snapshot_seq(&self) -> SequenceNumber {
        // Register the snapshot under the DB lock so that its sequence number and
        // its registration are atomic with respect to compaction, which captures
        // the snapshot list *after* picking its input files under the same lock.
        // This guarantees a compaction either observes this snapshot, or picks
        // inputs whose maximum sequence is <= this snapshot's sequence (so the
        // snapshot can never need a version the compaction might garbage-collect).
        let _inner = self.inner.lock();
        let seq = self.read.current_sequence();
        self.snapshot_list.acquire(seq)
    }

    /// Acquire a snapshot with RAII guard. The snapshot is automatically released
    /// when the `Snapshot` is dropped — no manual `release_snapshot()` needed.
    pub fn snapshot(&self) -> Snapshot<'_> {
        Snapshot::register(self)
    }

    /// Register a snapshot whose clones can travel between threads and outlive this handle.
    /// Supply its read options to this database for reads at the registered sequence.
    pub fn arc_snapshot(&self) -> ArcSnapshot {
        ArcSnapshot::register(self)
    }

    /// Release a previously acquired snapshot so compaction can reclaim its data.
    /// Called by `Snapshot::drop`.
    pub(crate) fn release_snapshot(&self, seq: SequenceNumber) {
        self.snapshot_list.release(seq);
        if self.dead_key_sweep.retry_after_snapshot_release() {
            self.read.signal_compaction();
        }
    }

    /// The path supplied by the caller at open.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Per-DB L0 metrics for the opt-in benchmark build.
    #[cfg(feature = "bench-metrics")]
    #[doc(hidden)]
    pub fn l0_compaction_profile(&self) -> crate::L0CompactionProfile {
        *self.read.stats.l0_profile.lock()
    }

    /// Get a database property.
    ///
    /// Supported properties:
    /// - `"num-files-at-level{N}"` — number of SST files at level N
    /// - `"total-sst-size"` — total size of all SST files in bytes
    /// - `"block-cache-usage"` — approximate block cache entry count.
    ///   While this handle's cache member is attached to a shared
    ///   [`BlockCachePool`](crate::BlockCachePool), the count is the total
    ///   across both pool stores for all members plus this DB's own pins.
    ///   A closed (detached) member reports zero.
    /// - `"compaction-pending"` — "1" if compaction is needed, "0" otherwise
    /// - `"stats.bytes_written"` — total user bytes written
    /// - `"stats.bytes_read"` — key and value bytes returned by point
    ///   lookups that find a visible value, including existence checks
    /// - `"stats.compactions_completed"` — number of compactions completed
    /// - `"stats.compaction_bytes_written"` — total bytes written during compaction
    /// - `"stats.flushes_completed"` — number of memtable flushes
    /// - `"stats.block_cache_hits"` — block cache hit count
    /// - `"stats.block_cache_misses"` — block cache miss count
    /// - `"stats.cache_hit_rate"` — block cache hit rate (0.0 to 1.0)
    pub fn get_property(&self, name: &str) -> Option<String> {
        let inner = self.inner.lock();

        if let Some(level_str) = name.strip_prefix("num-files-at-level") {
            if let Ok(level) = level_str.parse::<usize>() {
                if let Some(ref props) = inner.closed_properties {
                    return props.files_per_level.get(level).map(usize::to_string);
                }
                let version = inner.versions.current();
                if level < version.num_levels {
                    return Some(version.level_files(level).len().to_string());
                }
            }
            return None;
        }

        match name {
            "total-sst-size" => {
                let total = inner.closed_properties.as_ref().map_or_else(
                    || inner.versions.current().total_sst_size(),
                    |props| props.total_sst_size,
                );
                Some(total.to_string())
            }
            "block-cache-usage" => Some(self.block_cache.entry_count().to_string()),
            "compaction-pending" => {
                let needed = inner.closed_properties.as_ref().map_or_else(
                    || LeveledCompaction::is_pending(&inner.versions.current(), &self.options),
                    |props| props.compaction_pending,
                );
                Some(if needed { "1" } else { "0" }.to_string())
            }
            "stats.bytes_written" => Some(
                self.read
                    .stats
                    .bytes_written
                    .load(Ordering::Relaxed)
                    .to_string(),
            ),
            "stats.bytes_read" => Some(self.read.stats.bytes_read().to_string()),
            "stats.compactions_completed" => Some(
                self.read
                    .stats
                    .compactions_completed
                    .load(Ordering::Relaxed)
                    .to_string(),
            ),
            "stats.compaction_bytes_written" => Some(
                self.read
                    .stats
                    .compaction_bytes_written
                    .load(Ordering::Relaxed)
                    .to_string(),
            ),
            "stats.flushes_completed" => Some(
                self.read
                    .stats
                    .flushes_completed
                    .load(Ordering::Relaxed)
                    .to_string(),
            ),
            "stats.block_cache_hits" => Some(self.read.stats.block_cache_hits().to_string()),
            "stats.block_cache_misses" => Some(self.read.stats.block_cache_misses().to_string()),
            "stats.cache_hit_rate" => {
                let hits = self.read.stats.block_cache_hits() as f64;
                let misses = self.read.stats.block_cache_misses() as f64;
                let total = hits + misses;
                if total > 0.0 {
                    Some(format!("{:.4}", hits / total))
                } else {
                    Some("0.0000".to_string())
                }
            }
            _ => None,
        }
    }

    /// Force flush the active MemTable to SST.
    ///
    /// Durability is achieved once the memtable's SSTs are installed and the
    /// old WAL is retired. The post-flush L0 drain that may follow is
    /// best-effort backpressure relief: if it fails without leaving the
    /// engine in a fail-stop state (no background error, MANIFEST not
    /// poisoned), the failure is logged and `Ok` is returned — nothing from
    /// the rejected compaction was persisted or applied, and the next flush
    /// tick / background compaction retries it from a fresh pick. Persistent
    /// compaction trouble still surfaces loudly through the write path's
    /// L0 stop trigger and the background thread's fail-stop policy.
    pub fn flush(&self) -> Result<()> {
        self.check_writable().ctx()?;
        let _maintenance = self.begin_maintenance()?;
        self.flush_generation().ctx()?;
        if self.l0_file_count.load(Ordering::Relaxed) >= self.options.l0_compaction_trigger
            && let Err(e) = self.drain_l0(L0Drain::Opportunistic)
        {
            if let Some(fatal) = self.read.fail_stop_error() {
                return Err(fatal);
            }
            self.signal_compaction_if_pending();
            tracing::warn!("post-flush L0 drain failed (will retry): {}", e);
        }
        // Off the writer-serializing lock: harvest dead-key registrations
        // that compactions since the previous flush have fully applied.
        self.prune_settled_dead_keys(Some(DEAD_KEY_PRUNE_PER_FLUSH), None, None);
        Ok(())
    }

    /// Run a full compaction: drains L0, then rewrites every populated level
    /// (L1..Ln) in place, merging each level's files into as few files as
    /// possible. When no live snapshot is active, the pass applies the
    /// compaction filter; it drops bottommost tombstones and releases
    /// snapshot-expired versions. Waits for any in-flight background
    /// compaction to settle first, so entries it filtered before this call
    /// are still rewritten by this pass. Unlike
    /// [`compact_range(None, None)`](Self::compact_range), which selects
    /// cross-level merges, this pass rewrites each level where its files
    /// already live. For light, incremental L0 relief only (e.g. from
    /// application code reacting to write throttling), prefer relying on
    /// background compaction instead of calling this directly.
    pub fn compact(&self) -> Result<()> {
        self.check_writable().ctx()?;
        let _maintenance = self.begin_maintenance()?;
        self.flush_queue.wait(self.flush_queue.target())?;
        self.force_compact_all().ctx()?;
        // Full pass done — every settled registration is now prunable.
        self.prune_settled_dead_keys(None, None, None);
        Ok(())
    }

    /// Compact all keys in the given range across all levels.
    /// If `begin` is None, starts from the beginning. If `end` is None, goes to the end.
    ///
    /// After the writable-handle check, an empty interval — including
    /// `(None, Some(b""))`, because no byte key sorts before the empty key —
    /// returns `Ok(())` without flushing the active memtable or selecting any file.
    ///
    /// An unbounded end selects every file overlapping that side, so
    /// `compact_range(None, None)` compacts the whole store with the same
    /// cross-level passes as `compact_range(Some(b""), None)`, ending with one
    /// bottommost rewrite pass for bottommost files not already rewritten by
    /// this call.
    pub fn compact_range(&self, begin: Option<&[u8]>, end: Option<&[u8]>) -> Result<()> {
        self.check_writable().ctx()?;
        if range_is_empty(begin, end) {
            return Ok(());
        }

        let _maintenance = self.begin_maintenance()?;
        self.flush_generation().ctx()?;

        // Range-filtered compaction: compact files overlapping [begin, end),
        // including one bottommost rewrite pass at `num_levels - 1` for files
        // not already rewritten into that level during this call. Unbounded
        // ends select every file, so `(None, None)` runs the same cross-level
        // passes as `(Some(b""), None)`.
        let mut settled_bottom: HashSet<u64> = HashSet::new();
        loop {
            let pick = {
                let inner = self.inner.lock();
                if let Some(fatal) = self.read.fail_stop_error() {
                    return Err(fatal);
                }
                let version = inner.versions.current();
                match LeveledCompaction::pick_compaction_for_range(
                    &version,
                    begin,
                    end,
                    &settled_bottom,
                ) {
                    Some(task) => {
                        let l0_inputs: Vec<u64> = if task.level == 0 {
                            task.input_files_level
                                .iter()
                                .map(|f| f.meta.number)
                                .collect()
                        } else {
                            Vec::new()
                        };
                        let file_numbers = inner.versions.file_numbers.clone();
                        let all_inputs: Vec<_> = task
                            .input_files_level
                            .iter()
                            .chain(task.input_files_next.iter())
                            .cloned()
                            .collect();
                        let is_bottom = LeveledCompaction::is_bottommost_level(
                            &version,
                            task.level,
                            self.options.num_levels,
                            &all_inputs,
                        );
                        // Capture the snapshot list under the DB lock, consistent
                        // with the inputs just picked, so no concurrently-acquired
                        // snapshot can be missed.
                        let active_snaps = self.snapshot_list.as_sorted_vec();
                        // The flush worker also holds new L0 files claimed until its
                        // immutable generation retires. Never compact a file that is
                        // still shadowed by that memtable.
                        let claimed_inputs: Vec<_> =
                            all_inputs.iter().map(|tf| tf.meta.number).collect();
                        let mut claimed = self.compacting_files.lock();
                        // Re-check under the claim lock: a worker that
                        // published fail-stop without `inner` releases its
                        // claim before waking us, so this acquisition
                        // observes the store failure before any input is
                        // re-claimed or rewritten.
                        if let Some(fatal) = self.read.fail_stop_error() {
                            return Err(fatal);
                        }
                        if claimed_inputs.iter().any(|n| claimed.contains(n)) {
                            drop(claimed);
                            drop(inner);
                            self.compacting_files.wait_until_empty();
                            continue;
                        }
                        claimed.extend(claimed_inputs.iter().copied());
                        Some((
                            task,
                            file_numbers,
                            l0_inputs,
                            is_bottom,
                            active_snaps,
                            claimed_inputs,
                        ))
                    }
                    None => None,
                }
            };

            let Some((task, file_numbers, l0_inputs, is_bottom, active_snaps, claimed)) = pick
            else {
                break;
            };
            let _claim = CompactionClaim {
                claims: Arc::clone(&self.compacting_files),
                numbers: claimed,
            };

            let ctx = CompactionContext {
                db_path: &self.storage_path,
                table_cache: Some(&self.table_cache),
                dir_sync: &self.dir_sync,
                manifest_poisoned: &self.read.manifest_poisoned,
                options: &self.options,
                builds: &self.read.builds,
                rate_limiter: Some(&self.rate_limiter),
                stats: Some(&self.read.stats),
                active_snapshots: &active_snaps,
            };
            let output = match LeveledCompaction::execute_compaction_io(
                &ctx,
                &task,
                &file_numbers,
                is_bottom,
            ) {
                Ok(output) => output,
                Err(e) => {
                    self.fail_stop_if_manifest_poisoned("compact_range", &e);
                    // Release the claim before waking a worker, or the woken
                    // pick sees the files in flight and goes back to sleep.
                    drop(_claim);
                    self.signal_compaction_unless_fail_stopped();
                    return Err(e).ctx();
                }
            };

            let rewritten_bottom_outputs: Vec<u64> = if is_bottom
                && task.target_level == self.options.num_levels - 1
                && !output.input_file_numbers.is_empty()
            {
                output
                    .edit
                    .new_files
                    .iter()
                    .map(|(_, meta)| meta.number)
                    .collect()
            } else {
                Vec::new()
            };

            let (cleanup, manifest_handle) = {
                let mut inner = self.inner.lock();
                let cleanup = match LeveledCompaction::install_compaction(
                    output,
                    &mut inner.versions,
                    Some(&self.table_cache),
                    Some(&self.block_cache),
                    &self.storage_path,
                    Some(&self.read.stats),
                    !self.snapshot_list.is_empty(),
                ) {
                    Ok(cleanup) => cleanup,
                    Err(e) => {
                        drop(inner);
                        self.fail_stop_if_manifest_poisoned("compact_range", &e);
                        drop(_claim);
                        self.signal_compaction_unless_fail_stopped();
                        return Err(e).ctx();
                    }
                };
                if cleanup.installed {
                    settled_bottom.extend(rewritten_bottom_outputs);
                }
                // Publish the new SuperVersion after every installed iteration
                // (not just once after the whole range-compaction cascade) so
                // this iteration's already-unlinked input files' Arc<TableReader>
                // references — and their disk space — are released promptly,
                // mirroring drain_l0's per-iteration refresh.
                let manifest_handle = publish_installed_compaction(
                    &cleanup,
                    &inner,
                    &self.block_cache,
                    l0_inputs.iter().copied(),
                    &self.l0_file_count,
                    &self.read.super_version,
                    Some(&self.dead_key_sweep),
                );
                (cleanup, manifest_handle)
            };
            // Sync manifest + delete old SSTs outside the main lock
            if let Some(manifest_handle) = manifest_handle {
                if let Err(e) =
                    confirm_manifest_durable(&manifest_handle, &self.read.manifest_poisoned)
                {
                    // The edit is applied in memory but its durability could
                    // not be confirmed — the same fail-stop condition as
                    // drain_l0 and the background threads. Poison (if not already)
                    // is enforced inside confirm_manifest_durable; record the
                    // background error so every entry point sees a fatal engine
                    // state, not a retryable hiccup.
                    self.set_bg_error(format!("compact_range manifest sync failed: {}", e));
                    return Err(e).ctx();
                }
                LeveledCompaction::run_post_compaction_cleanup(&cleanup, &self.storage_path);
            }
        }

        self.signal_compaction_if_pending();
        // A range-scoped pass can only newly settle registrations inside
        // [begin, end): only those are probed. Out-of-range settled keys are
        // harvested by later capped flush passes or a full compact().
        self.prune_settled_dead_keys(None, begin, end);
        Ok(())
    }

    /// Register a key for lazy deletion. The key will be silently dropped
    /// during the next compaction that encounters it, without writing a
    /// tombstone. This avoids write amplification for bulk cleanup.
    ///
    /// Once the number of accumulated dead keys reaches
    /// `lazy_delete_compaction_threshold` (default: `0`, i.e. disabled —
    /// this is an opt-in feature), every newly registered unique key queues
    /// a background sweep: every populated level is force-rewritten through
    /// the compaction filter (same behavior as
    /// [`lazy_delete_batch`](Self::lazy_delete_batch)), so the keys are
    /// physically removed even when the store has no organic compaction
    /// debt. Removal is subject to the usual bottommost-safety rule: a
    /// version shadowing an older version at a deeper level is kept until
    /// later compactions reach that data, exactly as with
    /// [`compact`](Self::compact).
    ///
    /// While a threshold-triggered sweep is still owed, a flush or sorted
    /// ingestion that publishes an SST covering an owed key re-arms it,
    /// because a pass that ran before publication could not inspect that file.
    /// Registrations that never reached the threshold and unrelated
    /// publications do not arm a sweep.
    ///
    /// Each level's sweep claims its input files, releases the DB mutex
    /// during SST construction, then verifies the inputs before install.
    /// Snapshots taken during a filter rewrite retain their original values.
    ///
    /// **Note:** The key remains readable via `get()` until compaction
    /// physically removes it. Use regular `delete()` if immediate
    /// invisibility is required.
    ///
    /// **Warning:** Dead keys are held in memory only and are **not**
    /// persisted to WAL or SST. If the process crashes or restarts
    /// before compaction removes them, the registrations are lost and
    /// the keys will remain in the database permanently unless
    /// re-registered.
    ///
    /// A registration is pruned automatically once no visible version of
    /// the key remains (checked when background compactions or sweeps remove a
    /// filtered key, after flushes, after
    /// [`ingest_sorted`](Self::ingest_sorted), after explicit
    /// [`compact`](Self::compact), and for registrations inside `[begin, end)`
    /// after [`compact_range`](Self::compact_range)), so a fully applied lazy
    /// deletion stops consuming memory. A key written *after* its registration
    /// was pruned is a normal live key; a key re-written *while* its
    /// registration is still active is removed by a later compaction like any
    /// other registered key — do not reuse a key until its lazy deletion has
    /// completed or [`clear_dead_keys`](Self::clear_dead_keys) has been called.
    ///
    /// This method is a no-op when the DB was opened read-only, is closing, or
    /// has already been closed: a registration published from such a handle
    /// could otherwise outlive the workers that enforce it.
    pub fn lazy_delete(&self, key: &[u8]) {
        let Some(_admission) = self.begin_lazy_delete() else {
            return;
        };
        self.register_dead_key(key.to_vec());
    }

    /// Publish one registration. The caller holds a [`Self::begin_lazy_delete`]
    /// guard so the insert and any queued sweep are serialized with shutdown.
    fn register_dead_key(&self, key: Vec<u8>) {
        let threshold = self.options.lazy_delete_compaction_threshold;
        let mut set = self.dead_keys.write();
        let before = set.len();
        // Only the "already above threshold" branch needs the key after it is
        // moved into the registry; the crossing branch re-marks the whole set.
        let key_copy = (threshold > 0 && before >= threshold).then(|| key.clone());
        let inserted = set.insert(key);
        let len = set.len();
        let arm = threshold > 0 && len >= threshold && inserted;
        if arm {
            if before < threshold {
                // The insert crossed the threshold: every live registration is
                // part of the cohort this request covers.
                self.dead_key_sweep.mark_cohort(&set);
            } else if let Some(key) = key_copy {
                // Already above the threshold, so every earlier registration is
                // owed; only the new key joins the cohort.
                self.dead_key_sweep.mark_owed(&key);
            }
            self.dead_key_sweep.queue();
        }
        drop(set);
        if arm {
            self.read.signal_compaction();
        }
    }

    /// Batch version of [`lazy_delete`](Self::lazy_delete). The input iterator
    /// is consumed before the batch is registered, so it can query this DB.
    ///
    /// Dead keys are **not** persisted — see [`lazy_delete`](Self::lazy_delete)
    /// for durability caveats.
    ///
    /// At or above `lazy_delete_compaction_threshold` (default: `0`, i.e.
    /// disabled — opt-in only), a batch containing any newly registered key
    /// queues a background sweep — see [`lazy_delete`](Self::lazy_delete) for
    /// the scheduling and snapshot semantics.
    /// This method is a no-op when the DB was opened read-only, is closing, or
    /// has already been closed; a registration is dropped instead of being
    /// published after shutdown has begun. For a handle that is open and
    /// writable at entry the caller's iterator is consumed before admission,
    /// so it may itself close or read this handle; a read-only or non-open
    /// handle returns before consuming it.
    pub fn lazy_delete_batch(&self, keys: impl IntoIterator<Item = impl AsRef<[u8]>>) {
        if self.read.read_only || self.read.lifecycle.load(Ordering::Acquire) != read::OPEN {
            return;
        }
        let mut keys = keys.into_iter();
        let Some(first) = keys.next().map(|key| key.as_ref().to_vec()) else {
            return;
        };
        let Some(second) = keys.next() else {
            // Run the iterator's destructor (which may close the DB) before
            // admitting the singleton publication.
            drop(keys);
            let Some(_admission) = self.begin_lazy_delete() else {
                return;
            };
            self.register_dead_key(first);
            return;
        };

        // Reuse an empty registry's allocation. Otherwise stage short batches
        // contiguously and deduplicate excess input to bound duplicate storage.
        let mut budget = 32 * 1024usize;
        let mut distinct = {
            let mut set = self.dead_keys.write();
            if set.is_empty() {
                budget = 0;
                mem::take(&mut *set)
            } else {
                HashSet::new()
            }
        };
        let mut bytes = Vec::new();
        let mut ends = Vec::new();
        let mut stage = |key: &[u8]| {
            let cost = key.len() + size_of::<usize>();
            if cost <= budget {
                budget -= cost;
                bytes.extend_from_slice(key);
                ends.push(bytes.len());
            } else {
                distinct.insert(key.to_vec());
            }
        };
        stage(&first);
        for item in std::iter::once(second).chain(keys) {
            stage(item.as_ref());
        }

        // Publish once, after every caller-controlled callback and destructor.
        // The iterator above may have closed the handle; admission now refuses
        // the publication and serializes it with shutdown when it succeeds.
        let Some(_admission) = self.begin_lazy_delete() else {
            return;
        };
        let threshold = self.options.lazy_delete_compaction_threshold;
        let mut set = self.dead_keys.write();
        let before = set.len();
        // At or above the threshold every live registration is already owed,
        // so only this batch's keys can be new. Mark those directly instead of
        // rescanning the whole registry, which would make repeated small
        // batches quadratic in the registry size. A below-threshold registry
        // has no such guarantee; its crossing still re-marks the whole set.
        let above_threshold = threshold > 0 && before >= threshold;
        if above_threshold {
            self.dead_key_sweep
                .mark_owed_many(distinct.iter().map(|key| key.as_slice()));
        }
        if distinct.len() > before {
            mem::swap(&mut *set, &mut distinct);
        }
        for key in distinct {
            set.insert(key);
        }
        let mut changed = set.len() > before;
        if above_threshold {
            let mut start = 0;
            self.dead_key_sweep.mark_owed_many(ends.iter().map(|&end| {
                let key = &bytes[start..end];
                start = end;
                key
            }));
        }
        let mut start = 0;
        for end in ends {
            let key = &bytes[start..end];
            // Existing batches need no key copies. After the first addition,
            // insert directly so new keys need only one hash probe each.
            if changed || !set.contains(key) {
                set.insert(key.to_vec());
                changed = true;
            }
            start = end;
        }
        let len = set.len();
        let arm = threshold > 0 && len >= threshold && changed;
        if arm && !above_threshold {
            // The insert crossed the threshold: every live registration joins
            // the cohort this request covers.
            self.dead_key_sweep.mark_cohort(&set);
        }
        if arm {
            self.dead_key_sweep.queue();
        }
        drop(set);
        if arm {
            self.read.signal_compaction();
        }
    }

    /// Remove dead-key registrations that have been fully applied.
    ///
    /// Once no visible version of a registered key remains, compaction can
    /// never encounter that key again: keeping the registration only wastes
    /// memory and keeps the internal lazy-delete filter non-noop, which
    /// permanently disables the trivial-move optimization. A key that is
    /// merely shadowed by a newer point/range tombstone is also settled —
    /// the tombstone itself guarantees the remnants are dropped by normal
    /// compaction GC.
    ///
    /// `max_checks` bounds how many registrations are probed (flush-driven
    /// passes are capped so no caller stalls on an unbounded scan); `None`
    /// probes every candidate. A rotating cursor makes successive capped
    /// passes cover the whole set. `lower`/`upper` restrict the candidates
    /// to the half-open window `[lower, upper)` — a range-scoped compaction
    /// can only newly settle keys inside its own range, so probing the rest
    /// would be wasted reads. Lookup errors (e.g. fail-stop) conservatively
    /// keep the registration.
    ///
    /// The bulk absence probe runs unlocked so a large candidate set never
    /// stalls writers, then the settled subset is re-verified and removed
    /// under `write_queue` so a concurrent write cannot land in the gap
    /// between "observed absent" and "registration removed". That locked
    /// phase is chunked (`DEAD_KEY_RECONFIRM_CHUNK`) because only each key's
    /// own check-and-remove pair must be atomic — see `write_queue`'s use
    /// below.
    fn prune_settled_dead_keys(
        &self,
        max_checks: Option<usize>,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) {
        let in_window = |key: &Vec<u8>| {
            lower.is_none_or(|lo| key.as_slice() >= lo)
                && upper.is_none_or(|hi| key.as_slice() < hi)
        };
        let candidates: Vec<Vec<u8>> = {
            let set = self.dead_keys.read();
            if set.is_empty() {
                return;
            }
            match max_checks {
                Some(limit) if limit < set.len() => {
                    let start = self
                        .dead_key_prune_cursor
                        .fetch_add(limit, Ordering::Relaxed)
                        % set.len();
                    // `take(set.len())` bounds the rotation to one full lap:
                    // without it, a window matching no key would make
                    // `cycle` + `filter` spin forever.
                    set.iter()
                        .cycle()
                        .skip(start)
                        .take(set.len())
                        .filter(|key| in_window(key))
                        .take(limit)
                        .cloned()
                        .collect()
                }
                _ => set.iter().filter(|key| in_window(key)).cloned().collect(),
            }
        };
        self.prune_settled_candidates(candidates);
    }

    fn prune_settled_candidates(&self, candidates: Vec<Vec<u8>>) {
        DeadKeyPruneCtx {
            read: &self.read,
            write_queue: &self.write_queue,
            write_cv: &self.write_cv,
            dead_keys: &self.dead_keys,
            filtered_dead_keys: &self.filtered_dead_keys,
            dead_key_sweep: &self.dead_key_sweep,
        }
        .prune_candidates(candidates, || false);
    }

    /// Returns the current number of keys registered for lazy deletion.
    pub fn dead_key_count(&self) -> usize {
        self.dead_keys.read().len()
    }

    /// Clear all dead keys to reclaim memory used by the dead-keys set.
    ///
    /// Fully applied registrations are already pruned automatically (see
    /// [`lazy_delete`](Self::lazy_delete)); this exists to abandon
    /// registrations that are still pending.
    ///
    /// **Caution:** Only call this after a full compaction
    /// ([`compact_range(None, None)`](Self::compact_range)) has
    /// finished. Any dead keys that have not yet been visited by
    /// compaction will be silently abandoned — those keys will remain
    /// in the database and will not be removed unless re-registered.
    pub fn clear_dead_keys(&self) {
        {
            let mut set = self.dead_keys.write();
            set.clear();
            self.dead_key_sweep.clear_request();
        }
        self.filtered_dead_keys.lock().clear();
    }

    /// Close the database.
    ///
    /// Resources are released even when this returns a flush, sync, or
    /// previously recorded fail-stop error. A compaction filter or block
    /// property collector closing its own store receives `InvalidArgument`
    /// because shutdown must wait for the callback to return. Those
    /// callbacks can still read the store while close waits for them.
    pub fn close(&self) -> Result<()> {
        if self.read.builds.contains_current_thread() {
            return Err(Error::invalid_argument(
                "cannot close a store from its own SST build callback",
            ));
        }
        // All close callers wait for worker shutdown and the directory unlock.
        // Workers never acquire this guard, including during their final install.
        let mut directory_lock = self.lock_file.lock();
        if self
            .read
            .lifecycle
            .compare_exchange(
                read::OPEN,
                read::CLOSING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return self.read.fail_stop_error().map_or(Ok(()), Err);
        }
        // Wake in-flight compaction rate-limit sleeps before draining
        // maintenance operations (compact, compact_range, post-flush L0
        // drain) and the write barrier (write-stall L0 drain) so shutdown
        // does not stall behind multi-minute RateLimiter waits.
        self.rate_limiter.stop();
        {
            let mut maintenance = self.maintenance.lock();
            maintenance.closing = true;
            while maintenance.active != 0 {
                self.maintenance_cv.wait(&mut maintenance);
            }
        }
        drop(self.acquire_write_barrier());
        let mut first_error = self.read.fail_stop_error();
        if first_error.is_none() && !self.read.read_only {
            let result = self
                .submit_active()
                .and_then(|target| self.flush_queue.wait(target));
            first_error = result.err();
        }
        self.stop_background_and_detach_cache();
        // No admitted registration or sweep worker can add to this cohort
        // after shutdown. Keep the public registry intact, but release its
        // scheduler-only copies even if the closed DB handle stays alive.
        {
            let _registry = self.dead_keys.write();
            self.dead_key_sweep.clear_request();
        }
        self.filtered_dead_keys.lock().clear();
        self.read.lifecycle.store(read::CLOSED, Ordering::Release);
        self.flush_queue.cleanup_standby_wal(&self.storage_path);
        let mut inner = self.inner.lock();
        let version = inner.versions.current();
        inner.closed_properties = Some(ClosedProperties {
            files_per_level: version.files.iter().map(|level| level.len()).collect(),
            total_sst_size: version.total_sst_size(),
            compaction_pending: LeveledCompaction::is_pending(&version, &self.options),
        });
        drop(version);
        inner.wal_writer.take();
        inner.versions.release_files();
        inner.active_memtable = Arc::new(MemTable::new());
        inner.immutable_memtables.clear();
        self.install_super_version(&inner);
        drop(inner);
        self.table_cache.close();
        directory_lock.take();

        if first_error.is_none() {
            first_error = self.read.fail_stop_error();
        }

        match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    // -- Internal --

    /// Acquire `write_queue` and wait until no group-commit leader is active.
    pub(super) fn acquire_write_barrier(&self) -> WriteBarrier<'_> {
        acquire_write_barrier_on(&self.write_queue, &self.write_cv)
    }

    /// Notify `wq.queue.front()` that it may claim leadership once awake, while
    /// leaving `leader_active` false so an already-running writer can drain the
    /// queue immediately without waiting for an OS scheduler wakeup.
    fn wake_queue_head(wq: &WriteQueueState) -> Option<thread::Thread> {
        let &head = wq.queue.front()?;
        // SAFETY: `head` is still in `wq.queue` (`STATE_IN_GROUP` and `STATE_DONE`
        // are unset while `wq` is held), so its stack frame is live and `waiter`
        // is immutable. Projecting fields avoids forming `&WriteRequest`.
        unsafe {
            let waiter = (*head).waiter.clone();
            let prev = (*head).state.fetch_or(STATE_WAKE, Ordering::AcqRel);
            if (prev & STATE_PARKED) != 0 {
                waiter
            } else {
                None
            }
        }
    }

    /// Release `leader_active` and wake waiting barriers or notify the head queued writer.
    pub(super) fn release_write_leadership(&self) {
        let wake = {
            let mut wq = self.write_queue.lock();
            wq.leader_active = false;
            if wq.waiting_barriers != 0 {
                self.write_cv.notify_all();
                None
            } else {
                Self::wake_queue_head(&wq)
            }
        };
        if let Some(t) = wake {
            t.unpark();
        }
    }

    /// Whether the current thread is one of this DB's background workers or
    /// is running inside one of its SST build callbacks. Such a thread must
    /// not join itself; teardown is deferred to the last worker exit instead.
    fn on_worker_or_callback_thread(&self) -> bool {
        let current_id = thread::current().id();
        self.read.builds.contains_current_thread()
            || self
                .flush_worker
                .lock()
                .as_ref()
                .is_some_and(|h| h.thread().id() == current_id)
            || self
                .compaction_handles
                .lock()
                .iter()
                .any(|h| h.thread().id() == current_id)
    }

    fn stop_background_and_detach_cache(&self) {
        self.flush_queue.stop();
        if let Some(worker) = self.flush_worker.lock().take() {
            let _ = worker.join();
        }
        {
            let (lock, cvar) = &*self.read.compaction_notify;
            let _guard = lock.lock();
            self.compaction_shutdown.store(true, Ordering::Release);
            cvar.notify_all();
        }
        self.rate_limiter.stop();
        for handle in self.compaction_handles.lock().drain(..) {
            let _ = handle.join();
        }
        self.block_cache.detach();
    }

    /// Refresh the SuperVersion from current inner state.
    /// Called after memtable freeze, flush, or compaction.
    fn install_super_version(&self, inner: &DBInner) {
        refresh_super_version(&self.read.super_version, inner);
    }

    /// Record a background error, setting the fast-path flag and preserving the
    /// first root-cause message. All subsequent `check_usable()` calls return it.
    fn set_bg_error(&self, msg: String) {
        self.read.bg_error.lock().get_or_insert(msg.clone());
        self.read.has_bg_error.store(true, Ordering::Release);
        self.flush_queue.fail(Error::background(msg));
    }

    pub(super) fn fail_stop_if_manifest_poisoned(&self, op: &str, err: &Error) {
        if self.read.manifest_poisoned.load(Ordering::Acquire) {
            self.set_bg_error(format!("{op} failed: {err}"));
        }
    }

    fn check_writable(&self) -> Result<()> {
        if self.read.builds.contains_current_thread() {
            return Err(Error::invalid_argument(
                "cannot mutate a store from its own SST build callback",
            ));
        }
        self.read.check_usable()?;
        if self.read.read_only {
            return Err(Error::read_only());
        }
        Ok(())
    }

    /// Apply write backpressure based on L0 file count.
    fn maybe_throttle_writes(&self) -> Result<()> {
        // Fast path: check cached L0 count without locking inner.
        let l0_count = self.l0_file_count.load(Ordering::Relaxed);

        if l0_count >= self.options.l0_stop_trigger {
            crate::profile::time_scope!(l0_stop_ns, l0_stops);
            // Hold write_queue across the entire stop-trigger drain so close
            // cannot take the barrier, release LOCK/caches, and let this path
            // install SST/MANIFEST afterwards. Keep the slowdown sleep outside
            // the mutex: it does not mutate durable state.
            let _barrier = self.acquire_write_barrier();
            self.check_writable().ctx()?;
            let still_over = {
                let inner = self.inner.lock();
                inner.versions.current().l0_file_count() >= self.options.l0_stop_trigger
            };
            if still_over {
                #[cfg(feature = "bench-metrics")]
                crate::profile::record(|p| p.l0_drains += 1);
                // Slow path: drain L0, not the whole database, and do not hold
                // db_mutex across the merge I/O. write_queue stays held for
                // close serialization. An opportunistic drain returns Ok while another
                // compaction holds the L0 claim; admitting the write then lets
                // later flushes add L0 files for as long as that claim is live.
                // Wait until L0 is actually drained. If compaction fails,
                // admitting the write would silently disable the stall —
                // fail-stop instead, matching the background thread.
                self.drain_l0(L0Drain::WriteStall)?;
            }
            self.l0_file_count.store(
                self.inner.lock().versions.current().l0_file_count(),
                Ordering::Relaxed,
            );
            drop(_barrier);
        } else if l0_count >= self.options.l0_slowdown_trigger {
            // Ensure the backlog is actually being worked on. The slowdown
            // state can be entered without any prior signal (e.g. an L0
            // backlog inherited from a previous process at open, before the
            // startup kick has drained it), and signalling is idempotent.
            self.read.signal_compaction();
            // Progressive delay: more L0 files → longer sleep
            let delay_us = (l0_count - self.options.l0_slowdown_trigger + 1) as u64 * 1000;
            crate::profile::timed!(
                l0_slowdown_ns,
                l0_slowdowns,
                thread::sleep(Duration::from_micros(delay_us))
            );
            // Refresh the cached count so a compaction finishing while we
            // slept lifts the slowdown for the next writes immediately —
            // without this, small workloads that never flush would keep
            // paying the full penalty long after L0 has been drained.
            self.l0_file_count.store(
                self.inner.lock().versions.current().l0_file_count(),
                Ordering::Relaxed,
            );
        }
        Ok(())
    }

    fn check_no_slowdown_l0(&self, count: usize) -> Result<()> {
        if count < self.options.l0_slowdown_trigger {
            return Ok(());
        }
        // An earlier wake may have found an overlapping maintenance claim.
        if count >= self.options.l0_compaction_trigger {
            self.read.signal_compaction();
        }
        Err(Error::busy(
            "L0 file count reached the write slowdown threshold",
        ))
    }

    fn write_batch_inner(&self, batch: WriteBatch, write_options: &WriteOptions) -> Result<()> {
        self.write_batch_full(batch, write_options, false, false)
            .map(|_| ())
    }

    fn write_batch_full(
        &self,
        batch: WriteBatch,
        write_options: &WriteOptions,
        wants_snapshot: bool,
        wants_report: bool,
    ) -> Result<(Option<ArcSnapshot>, Option<WriteReport>)> {
        batch.check_valid().ctx()?;
        if batch.is_empty() {
            let snapshot = wants_snapshot.then(|| self.arc_snapshot());
            let report = wants_report.then(|| WriteReport {
                sequence: snapshot
                    .as_ref()
                    .map_or_else(|| self.read.current_sequence(), ArcSnapshot::sequence),
                ..WriteReport::default()
            });
            return Ok((snapshot, report));
        }

        self.flush_queue.check_capacity(
            self.options.max_immutable_memtables,
            write_options.no_slowdown,
        )?;
        if write_options.no_slowdown {
            self.check_no_slowdown_l0(self.l0_file_count.load(Ordering::Relaxed))?;
        } else {
            self.maybe_throttle_writes().ctx()?;
        }

        self.enqueue_write(WriteRequest {
            batch,
            kind: WriteRequestKind::Batch,
            no_slowdown: write_options.no_slowdown,
            durability: write_options.durability,
            wants_snapshot,
            wants_report,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        })
    }

    /// Make earlier WAL-enabled writes durable without adding a record or advancing MVCC.
    pub fn sync_wal(&self) -> Result<()> {
        self.check_writable()?;
        let target_seq = self.read.current_sequence();
        if self.synced_wal_seq.load(Ordering::Acquire) >= target_seq {
            return Ok(());
        }
        self.enqueue_write(WriteRequest {
            kind: WriteRequestKind::WalFence { target_seq },
            no_slowdown: false,
            batch: WriteBatch::new(),
            durability: DurabilityMode::DisableWal,
            wants_snapshot: false,
            wants_report: false,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        })
        .map(|_| ())
    }

    fn complete_write_group(
        batch_group: &[*mut WriteRequest],
        self_ptr: *mut WriteRequest,
        default_result: &Result<()>,
    ) {
        for &rp in batch_group {
            // SAFETY: all request pointers were drained exclusively by this
            // leader and stay live on their owners' stacks until `STATE_DONE`
            // is published via `swap`. Raw field projections avoid forming
            // `&WriteRequest` / `&mut WriteRequest`, and `rp` is never touched
            // again after swapping `STATE_DONE`.
            unsafe {
                if (*rp).result.is_none() {
                    (*rp).result = Some(default_result.clone());
                }
                let waiter = if rp == self_ptr {
                    None
                } else {
                    (*rp).waiter.take()
                };
                let prev = (*rp).state.swap(STATE_DONE, Ordering::AcqRel);
                if (prev & STATE_PARKED) != 0
                    && let Some(t) = waiter
                {
                    t.unpark();
                }
            }
        }
    }

    fn enqueue_write(
        &self,
        mut req: WriteRequest,
    ) -> Result<(Option<ArcSnapshot>, Option<WriteReport>)> {
        let spin_limit: u32 = if req.durability == DurabilityMode::WalSync
            || matches!(req.kind, WriteRequestKind::WalFence { .. })
        {
            0
        } else {
            384
        };
        let wants_report = req.wants_report;
        let payload_len = req.batch.payload.len();
        let req_ptr = &raw mut req;

        // Fast path: become leader and drain immediately in one lock acquisition
        // when no leader or barrier is active and `drain_group` will admit `req_ptr`
        // (either the queue is empty so `req_ptr` is index 0, or the entire pending
        // queue plus `req_ptr` fits within the group byte cap). Otherwise register
        // our `Thread` handle, enqueue, and wait without re-locking on completion.
        let mut wake_head: Option<thread::Thread> = None;
        let mut wait_start: Option<Instant> = None;
        let initial_group = {
            let mut wq = self.write_queue.lock();
            if !wq.leader_active
                && wq.waiting_barriers == 0
                && wq.can_drain_with(payload_len, self.options.write_buffer_size)
            {
                wq.leader_active = true;
                wq.queue.push_back(req_ptr);
                Some(wq.drain_group(self.options.write_buffer_size))
            } else {
                if wants_report {
                    wait_start = Some(Instant::now());
                }
                // SAFETY: `req` has not been shared yet; we hold `wq` before pushing `req_ptr`.
                unsafe {
                    (*req_ptr).waiter = Some(thread::current());
                }
                wq.queue.push_back(req_ptr);
                if !wq.leader_active && wq.waiting_barriers == 0 {
                    wake_head = Self::wake_queue_head(&wq);
                }
                None
            }
        };
        if let Some(t) = wake_head {
            t.unpark();
        }

        let mut queue_wait = Duration::ZERO;
        let batch_group = match initial_group {
            Some(group) => group,
            None => {
                #[cfg(feature = "bench-metrics")]
                crate::profile::record(|p| p.queue_waits += 1);
                let mut completed = false;
                let mut promoted_group: Option<WriteGroup> = None;
                let mut spins = 0u32;
                loop {
                    // SAFETY: `req_ptr` points to our own stack `req`;
                    // projecting `state` avoids forming `&req` while queued.
                    let s = unsafe { (*req_ptr).state.load(Ordering::Acquire) };
                    if (s & STATE_DONE) != 0 {
                        completed = true;
                        break;
                    }
                    if (s & STATE_WAKE) != 0 && (s & STATE_IN_GROUP) == 0 {
                        let mut wq = self.write_queue.lock();
                        // SAFETY: `req_ptr` points to our own stack `req`;
                        // projecting `state` avoids forming `&req` while queued.
                        let s_locked = unsafe { (*req_ptr).state.load(Ordering::Acquire) };
                        if (s_locked & STATE_DONE) != 0 {
                            completed = true;
                            break;
                        }
                        if (s_locked & STATE_IN_GROUP) == 0 {
                            if !wq.leader_active
                                && wq.waiting_barriers == 0
                                && wq.queue.front() == Some(&req_ptr)
                            {
                                wq.leader_active = true;
                                promoted_group =
                                    Some(wq.drain_group(self.options.write_buffer_size));
                                break;
                            }
                            // SAFETY: `req_ptr` points to our own stack `req`,
                            // and `state` is updated atomically via raw projection.
                            unsafe {
                                (*req_ptr)
                                    .state
                                    .fetch_and(!(STATE_WAKE | STATE_PARKED), Ordering::AcqRel);
                            }
                        }
                        drop(wq);
                    }
                    if spins < spin_limit {
                        spins += 1;
                        std::hint::spin_loop();
                    } else {
                        // SAFETY: `req_ptr` points to our own stack `req`, and
                        // `state` is updated atomically via raw projection.
                        let prev =
                            unsafe { (*req_ptr).state.fetch_or(STATE_PARKED, Ordering::AcqRel) };
                        if (prev & STATE_DONE) != 0 {
                            completed = true;
                            break;
                        }
                        if (prev & STATE_WAKE) != 0 && (prev & STATE_IN_GROUP) == 0 {
                            continue;
                        }
                        crate::profile::timed!(queue_wait_ns, queue_wakeups, thread::park());
                    }
                }
                if let Some(start) = wait_start {
                    queue_wait = start.elapsed();
                }
                if completed {
                    req.result.take().unwrap_or(Ok(()))?;
                    let mut report = req.report.take();
                    if let Some(ref mut r) = report {
                        r.queue_wait = queue_wait;
                    }
                    return Ok((req.snapshot.take(), report));
                }
                promoted_group.expect("woken non-completed follower must hold promoted group")
            }
        };
        debug_assert!(batch_group.contains(&req_ptr));

        let mut followers_completed = false;
        let result = self.write_batch_group(&batch_group, req_ptr, &mut followers_completed);
        let group_flushed = matches!(result, Ok(true));

        if !followers_completed {
            let default_res = result.as_ref().map(|_| ()).map_err(Clone::clone);
            Self::complete_write_group(&batch_group, req_ptr, &default_res);
        }

        self.release_write_leadership();

        // Leadership released and every waiter woken: harvest dead-key
        // registrations settled by compactions since the previous flush.
        // Runs on the leader's own time so queued writers never pay for it.
        if group_flushed {
            self.prune_settled_dead_keys(Some(DEAD_KEY_PRUNE_PER_FLUSH), None, None);
        }

        req.result.take().unwrap_or(Ok(()))?;
        let mut report = req.report.take();
        if let Some(ref mut r) = report {
            r.queue_wait = queue_wait;
        }
        Ok((req.snapshot.take(), report))
    }

    // Snapshot registration and group publication both hold inner. At the last
    // range write covering any elementary interval, one sequence can be needed
    // per distinct snapshot plus the group's newest visible sequence. Snapshots
    // taken later all see that same latest range unless another write covers it,
    // including snapshots acquired via `wants_snapshot` earlier in this group.
    // Evaluate range-stripe and same-key partition-index admission in one FIFO
    // pass so a request rejected by either rule never consumes peer same-key
    // metadata budget or registers a simulated intra-group snapshot sequence.
    fn admit_group_budgets(&self, memtable: &MemTable, requests: &mut WriteGroup) {
        #[cfg(not(test))]
        let limit = MAX_RANGE_STRIPES;
        #[cfg(test)]
        let limit = self
            .snapshot_list
            .range_stripe_limit
            .load(Ordering::Relaxed);
        let group_snapshots = requests
            .iter()
            .filter(|&&ptr| {
                // SAFETY: `wants_snapshot` is immutable while the owner waits.
                unsafe { (*ptr).wants_snapshot }
            })
            .count();
        let need_range_check = self
            .snapshot_list
            .count
            .load(Ordering::Relaxed)
            .saturating_add(group_snapshots)
            >= limit;

        let group_bound = requests.iter().fold(0usize, |sum, &ptr| {
            // SAFETY: queued batches are immutable until completion.
            let batch = unsafe { &(*ptr).batch };
            sum.saturating_add(batch.payload.len())
                .saturating_add(batch.len().saturating_mul(40))
        });
        let need_same_key_check =
            memtable.max_metadata_charge().saturating_add(group_bound) > META_BLOCK_SPLIT_THRESHOLD;

        if !need_range_check && !need_same_key_check {
            return;
        }

        let mut sim_next_seq = self.sequence.load(Ordering::Acquire);
        let current_seq = sim_next_seq.saturating_sub(1);
        let mut distinct: Option<Vec<u64>> = None;
        let mut charges = std::collections::HashMap::<&[u8], usize>::new();

        requests.retain(|&mut ptr| {
            // SAFETY: the leader has exclusive access to `result`, and `batch`
            // and `wants_snapshot` are immutable on the owner's stack until completion.
            let (batch, wants_snapshot) = unsafe { (&(*ptr).batch, (*ptr).wants_snapshot) };
            let batch_len = batch.len() as u64;
            // Refuse a request that cannot fit the remaining sequence space
            // before it charges same-key budget or registers a simulated
            // intra-group snapshot. Charging a refused request would let it
            // reject a later request that fits both limits.
            if batch_len != 0
                && !sim_next_seq
                    .checked_add(batch_len - 1)
                    .is_some_and(|last| last <= MAX_SEQUENCE_NUMBER)
            {
                let remaining = (MAX_SEQUENCE_NUMBER + 1).saturating_sub(sim_next_seq);
                // SAFETY: only the active leader writes `result` before `STATE_DONE`.
                unsafe {
                    (*ptr).result = Some(Err(Error::invalid_argument(format!(
                        "sequence number space exhausted: request needs {batch_len} sequence(s), {remaining} remaining"
                    ))));
                }
                return false;
            }
            if need_range_check
                && batch
                    .entries()
                    .any(|entry| entry.value_type == ValueType::RangeDeletion)
            {
                let snaps = distinct.get_or_insert_with(|| self.snapshot_list.as_sorted_vec());
                if snaps.len() >= limit {
                    // SAFETY: only the active leader writes `result` before `STATE_DONE`.
                    unsafe {
                        (*ptr).result = Some(Err(Error::invalid_argument(
                            "too many distinct live snapshot sequences for a range-deletion SST leaf",
                        )))
                    };
                    return false;
                }
            }
            if need_same_key_check {
                let suspect = |entry: &types::BatchEntry<'_>| {
                    memtable
                        .metadata_charge_bound(entry.key)
                        .saturating_add(group_bound)
                        > META_BLOCK_SPLIT_THRESHOLD
                };
                for (index, entry) in batch.entries().filter(suspect).enumerate() {
                    let total = charges
                        .entry(entry.key)
                        .or_insert_with(|| memtable.same_key_metadata(entry.key));
                    if total.saturating_add(entry.metadata_charge()) > META_BLOCK_SPLIT_THRESHOLD {
                        for applied in batch.entries().filter(suspect).take(index) {
                            *charges.get_mut(applied.key).unwrap() -= applied.metadata_charge();
                        }
                        // SAFETY: only the active leader writes `result` before `STATE_DONE`.
                        unsafe {
                            (*ptr).result = Some(Err(Error::invalid_argument(
                                "same-key metadata exceeds SST partition index budget",
                            )))
                        };
                        return false;
                    }
                    *total += entry.metadata_charge();
                }
            }
            if need_range_check {
                let req_seq = if batch_len == 0 {
                    current_seq
                } else {
                    sim_next_seq + batch_len - 1
                };
                if wants_snapshot {
                    let snaps = distinct.get_or_insert_with(|| self.snapshot_list.as_sorted_vec());
                    if let Err(pos) = snaps.binary_search(&req_seq) {
                        snaps.insert(pos, req_seq);
                    }
                }
            }
            // Advance only for retained requests, so a refused request leaves
            // the simulated sequence unchanged for the rest of the FIFO pass.
            sim_next_seq += batch_len;
            true
        });
    }

    /// Process a batch group: assign sequences, write+flush WAL, then publish to MemTable.
    /// Returns `true` when the group's writes triggered a memtable flush, so
    /// the leader can harvest settled dead-key registrations after it has
    /// woken the group's waiters.
    fn write_batch_group(
        &self,
        orig_batch_group: &[*mut WriteRequest],
        self_ptr: *mut WriteRequest,
        followers_completed: &mut bool,
    ) -> Result<bool> {
        self.check_writable()?;
        let mut group = WriteGroup::with_capacity(orig_batch_group.len());
        let mut has_no_slowdown = false;
        for &ptr in orig_batch_group {
            // SAFETY: the leader exclusively processes the queued request's fields.
            let no_slowdown =
                unsafe { matches!((*ptr).kind, WriteRequestKind::Batch) && (*ptr).no_slowdown };
            if no_slowdown
                && let Err(e) = self
                    .flush_queue
                    .check_capacity(self.options.max_immutable_memtables, true)
            {
                // SAFETY: only the active leader writes this field until completion.
                unsafe { (*ptr).result = Some(Err(e)) };
            } else {
                has_no_slowdown |= no_slowdown;
                group.push(ptr);
            }
        }
        // SAFETY: kind is immutable while its owner waits for completion.
        if group
            .iter()
            .any(|&ptr| matches!(unsafe { (*ptr).kind }, WriteRequestKind::Batch))
        {
            self.flush_queue
                .check_capacity(self.options.max_immutable_memtables, false)?;
        }
        let mut need_sync = group.iter().any(|&ptr| {
            // SAFETY: the queued request remains live and kind is immutable.
            matches!(unsafe { (*ptr).kind }, WriteRequestKind::WalFence { target_seq } if target_seq > self.synced_wal_seq.load(Ordering::Acquire))
        });
        let mut inner = self.inner.lock();

        // A flush can install L0 files while a request waits for the leader or
        // for immutable capacity. The install and sequence reservation share inner.
        if has_no_slowdown
            && let Err(error) = self.check_no_slowdown_l0(inner.versions.current().l0_file_count())
        {
            group.retain(|&mut ptr| {
                // SAFETY: the leader owns result until it publishes completion.
                unsafe {
                    if (*ptr).no_slowdown {
                        (*ptr).result = Some(Err(error.clone()));
                        return false;
                    }
                }
                true
            });
        }
        self.admit_group_budgets(&inner.active_memtable, &mut group);
        let batch_group = group.as_slice();

        // Reserve sequences per admitted request in FIFO order. A
        // zero-operation fence needs no sequence and stays eligible even when
        // the space is exhausted; only a request whose own entries exceed the
        // remaining capacity is refused.
        let first_group_seq = self.sequence.load(Ordering::Acquire);
        let mut reserved =
            smallvec::SmallVec::<[(*mut WriteRequest, u64); 16]>::with_capacity(batch_group.len());
        let mut next_seq = first_group_seq;
        for &req_ptr in batch_group {
            // SAFETY: request pointers remain valid until the leader marks them
            // done; callers wait on the write queue for that signal.
            let batch_len = unsafe { (*req_ptr).batch.len() as u64 };
            if batch_len != 0
                && !next_seq
                    .checked_add(batch_len - 1)
                    .is_some_and(|last| last <= MAX_SEQUENCE_NUMBER)
            {
                let remaining = (MAX_SEQUENCE_NUMBER + 1).saturating_sub(next_seq);
                // SAFETY: only the active leader writes `result` before
                // `STATE_DONE`.
                unsafe {
                    (*req_ptr).result = Some(Err(Error::invalid_argument(format!(
                        "sequence number space exhausted: request needs {batch_len} sequence(s), {remaining} remaining"
                    ))));
                }
                continue;
            }
            reserved.push((req_ptr, next_seq));
            next_seq += batch_len;
        }
        if next_seq == first_group_seq {
            // No admitted operation needs a sequence. A zero-operation fence
            // can still sync; refused puts leave the WAL length and committed
            // sequence unchanged.
            if need_sync {
                if let Err(e) = crate::profile::timed!(
                    wal_sync_ns,
                    wal_syncs,
                    inner.wal_writer.as_mut().expect("writable WAL").sync_data()
                ) {
                    self.set_bg_error(format!("WAL fence failed: {e}"));
                    return Err(e);
                }
                self.synced_wal_seq
                    .store(self.read.current_sequence(), Ordering::Release);
            }
            return Ok(false);
        }
        self.sequence.store(next_seq, Ordering::Release);

        let track_report = reserved.iter().any(|&(ptr, _)| {
            // SAFETY: request pointers remain valid and `wants_report` is immutable.
            unsafe { (*ptr).wants_report }
        });
        let mut wal_append_dur = Duration::ZERO;
        let mut wal_sync_dur = Duration::ZERO;
        // Requests append in FIFO order, so the successfully written prefix of
        // `reserved` is exactly the set that reached the WAL. Slicing that
        // prefix avoids a second per-group allocation.
        let mut appended = 0usize;
        let mut append_error: Option<Error> = None;
        let append_start = track_report.then(Instant::now);

        for &(req_ptr, first_seq) in &reserved {
            // SAFETY: request pointers are owned by waiting writer stack frames
            // and these fields are immutable while queued.
            let (batch, durability) = unsafe { (&(*req_ptr).batch, (*req_ptr).durability) };

            if durability != DurabilityMode::DisableWal {
                let header = batch.wal_header(first_seq);
                if let Some(ref mut wal) = inner.wal_writer
                    && let Err(e) = crate::profile::timed!(
                        wal_append_ns,
                        wal_appends,
                        wal.add_record_parts(&[&header, &batch.payload])
                    )
                {
                    append_error = Some(e.context("WAL write failed"));
                    break;
                }
            }
            appended += 1;
            need_sync |= durability == DurabilityMode::WalSync;
        }
        if let Some(start) = append_start {
            wal_append_dur += start.elapsed();
        }
        let assigned = &reserved[..appended];

        // Single fsync for all batches
        let any_wal = assigned.iter().any(|&(p, _)| {
            // SAFETY: request pointers are still owned by this leader.
            unsafe { (*p).durability != DurabilityMode::DisableWal }
        });
        let wal_sync_err = if any_wal || need_sync {
            match inner.wal_writer {
                Some(ref mut wal) => {
                    let r = if need_sync {
                        let sync_start = track_report.then(Instant::now);
                        let res = crate::profile::timed!(wal_sync_ns, wal_syncs, wal.sync_data());
                        if let Some(start) = sync_start {
                            wal_sync_dur += start.elapsed();
                        }
                        res
                    } else {
                        let flush_start = track_report.then(Instant::now);
                        let res = crate::profile::timed!(wal_flush_ns, wal_flushes, wal.flush())
                            .inspect(|_| wal.writeback_hint(self.options.wal_bytes_per_sync));
                        if let Some(start) = flush_start {
                            wal_append_dur += start.elapsed();
                        }
                        res
                    };
                    r.err()
                }
                None => None,
            }
        } else {
            None
        };
        if let Some(e) = wal_sync_err {
            self.set_bg_error(format!("WAL sync failed: {}", e));
            // Only requests admitted into `reserved` reached the WAL. A request
            // refused for sequence capacity keeps its own `InvalidArgument`
            // result instead of inheriting this unrelated I/O error.
            for &(rp, _) in &reserved {
                // SAFETY: the owner is blocked until `STATE_DONE`.
                unsafe { (*rp).result = Some(Err(e.clone())) };
            }
            return Err(e);
        }

        let mut memtable_apply_dur = Duration::ZERO;
        {
            crate::profile::time_scope!(apply_ns);
            let apply_start = track_report.then(Instant::now);
            let mut applied_last_seq = None;
            let mut group_bytes = 0u64;
            for &(req_ptr, first_seq) in assigned {
                // SAFETY: request pointers are still owned by this leader.
                let batch = unsafe { &(*req_ptr).batch };
                if !batch.is_empty() {
                    group_bytes += inner.active_memtable.put_batch(batch, first_seq);
                    applied_last_seq = Some(first_seq + batch.len() as u64 - 1);
                }
            }
            if let Some(start) = apply_start {
                memtable_apply_dur = start.elapsed();
            }
            if group_bytes != 0 {
                self.read.stats.record_write(group_bytes);
            }
            if let Some(last_seq) = applied_last_seq {
                self.read
                    .committed_sequence
                    .store(last_seq, Ordering::Release);
                if need_sync {
                    self.synced_wal_seq.store(last_seq, Ordering::Release);
                }
            }
        }

        let group_size = assigned
            .iter()
            .filter(|&&(p, _)| {
                // SAFETY: request pointers remain owned by this leader until `STATE_DONE`.
                matches!(unsafe { (*p).kind }, WriteRequestKind::Batch)
            })
            .count();
        let self_is_admitted_batch = assigned.iter().any(|&(p, _)| {
            // SAFETY: as above.
            p == self_ptr && matches!(unsafe { (*p).kind }, WriteRequestKind::Batch)
        });
        let report_leader_ptr = if self_is_admitted_batch {
            self_ptr
        } else {
            assigned
                .iter()
                .map(|&(p, _)| p)
                .find(|&p| {
                    // SAFETY: as above.
                    matches!(unsafe { (*p).kind }, WriteRequestKind::Batch)
                })
                .unwrap_or(self_ptr)
        };
        let group_id = if track_report && group_size > 0 {
            self.next_write_group_id.fetch_add(1, Ordering::Relaxed)
        } else {
            0
        };
        for &(req_ptr, first_seq) in assigned {
            // SAFETY: request pointers remain owned by this leader until `STATE_DONE`.
            unsafe {
                let batch_len = (*req_ptr).batch.len() as u64;
                let req_seq = if batch_len == 0 {
                    self.read.current_sequence()
                } else {
                    first_seq + batch_len - 1
                };
                if (*req_ptr).wants_snapshot {
                    self.snapshot_list.acquire(req_seq);
                    (*req_ptr).snapshot = Some(ArcSnapshot::from_registered_seq(self, req_seq));
                }
                if (*req_ptr).wants_report {
                    (*req_ptr).report = Some(WriteReport {
                        group_id,
                        group_size,
                        is_leader: req_ptr == report_leader_ptr,
                        sequence: req_seq,
                        queue_wait: Duration::ZERO,
                        wal_append: wal_append_dur,
                        wal_sync: wal_sync_dur,
                        memtable_apply: memtable_apply_dur,
                    });
                }
            }
        }

        if let Some(e) = append_error {
            self.set_bg_error(e.to_string());
            // Only requests admitted into `reserved` reached the WAL. A request
            // refused for sequence capacity keeps its own `InvalidArgument`
            // result instead of being overwritten with this append error.
            for (index, &(rp, _)) in reserved.iter().enumerate() {
                if index < appended {
                    // SAFETY: the owner is blocked until `STATE_DONE`.
                    unsafe { (*rp).result = Some(Ok(())) };
                } else {
                    // SAFETY: as above.
                    unsafe { (*rp).result = Some(Err(e.clone())) };
                }
            }
            return Ok(false);
        }

        let approx_size = inner.active_memtable.approximate_size();
        let freeze = approx_size >= self.options.write_buffer_size;
        let arm_standby = !freeze
            && approx_size >= self.options.write_buffer_size / 2
            && !self.flush_queue.standby_armed.load(Ordering::Relaxed)
            && !self.flush_queue.standby_armed.swap(true, Ordering::AcqRel);
        drop(inner);
        if arm_standby {
            self.flush_queue.request_standby();
        }
        if freeze {
            // Every batch in this group is already in WAL_old and visible in
            // active_memtable via committed_sequence. Complete and wake group
            // followers BEFORE running `old_wal.sync_data()` inside
            // `submit_active()`, while keeping `leader_active` held across the
            // rotation. Any rotation/queue failure latches fail-stop bg_error.
            Self::complete_write_group(orig_batch_group, self_ptr, &Ok(()));
            *followers_completed = true;
            return Ok(self.submit_active().is_ok());
        }
        Ok(false)
    }

    fn begin_maintenance(&self) -> Result<MaintenanceGuard<'_>> {
        let mut state = self.maintenance.lock();
        if state.closing {
            return Err(Error::db_closed());
        }
        self.check_writable()?;
        state.active += 1;
        Ok(MaintenanceGuard(self))
    }

    /// Admission for an infallible lazy-delete publication.
    ///
    /// `lazy_delete` and `lazy_delete_batch` cannot return an error, so a
    /// closed or closing handle silently drops the registration. Reading the
    /// lifecycle under the maintenance guard gives one linearization point
    /// against [`DB::close`]: close first stores `CLOSING`, then waits here
    /// for outstanding guards. A caller that observes `OPEN` is therefore
    /// ordered before close began, and close cannot finish shutting workers
    /// down between admission and the registry/scheduler publication.
    fn begin_lazy_delete(&self) -> Option<MaintenanceGuard<'_>> {
        if self.read.read_only || self.read.lifecycle.load(Ordering::Acquire) != read::OPEN {
            return None;
        }
        let mut state = self.maintenance.lock();
        if state.closing || self.read.lifecycle.load(Ordering::Acquire) != read::OPEN {
            return None;
        }
        state.active += 1;
        Some(MaintenanceGuard(self))
    }

    fn flush_generation(&self) -> Result<()> {
        let mut barrier = self.acquire_write_barrier();
        self.check_writable()?;
        barrier.claim_leadership();
        drop(barrier);
        let target = self.submit_active();
        self.release_write_leadership();
        self.flush_queue.wait(target?)
    }

    fn submit_active(&self) -> Result<u64> {
        if self.inner.lock().active_memtable.is_empty() {
            return Ok(self.flush_queue.target());
        }
        self.flush_queue
            .check_capacity(self.options.max_immutable_memtables, false)?;
        match self.freeze_memtable() {
            Ok(frozen) => Ok(self.flush_queue.submit(frozen)),
            Err(e) => {
                self.set_bg_error(format!("WAL seal or creation failed: {e}"));
                Err(e)
            }
        }
    }

    // The caller owns write leadership or is closing the database. Other threads
    // may install SSTs and take snapshots while these file operations run.
    fn freeze_memtable(&self) -> Result<FrozenMemtable> {
        crate::profile::time_scope!(freeze_ns, freezes);
        let mut standby = self.flush_queue.take_standby_wal();
        let (file_numbers, mut old_wal) = {
            let mut inner = self.inner.lock();
            if let Some((num, _)) = &standby
                && *num <= inner.wal_number
                && let Some((stale_num, stale_writer)) = standby.take()
            {
                drop(stale_writer);
                let _ = fs::remove_file(
                    self.storage_path
                        .join(StoreFileKind::Wal.file_name(stale_num)),
                );
            }
            (
                inner.versions.file_numbers.clone(),
                inner.wal_writer.take().expect("writable WAL"),
            )
        };
        let new_wal = match old_wal.sync_data() {
            Ok(()) => match standby.take() {
                Some((num, ready)) => Ok((num, ready)),
                None => WalWriter::create_numbered(&self.storage_path, &file_numbers),
            },
            Err(e) => {
                if let Some((num, ready)) = standby.take() {
                    self.flush_queue.restore_standby_wal(num, ready);
                }
                Err(e)
            }
        };
        let mut inner = self.inner.lock();
        let (new_wal_number, new_wal) = match new_wal {
            Ok(w) => w,
            Err(e) => {
                inner.wal_writer = Some(old_wal);
                return Err(e);
            }
        };
        let old_mem = mem::replace(&mut inner.active_memtable, Arc::new(MemTable::new()));
        old_mem.mark_immutable();
        let old_wal_number = mem::replace(&mut inner.wal_number, new_wal_number);
        inner.wal_writer = Some(new_wal);
        inner.immutable_memtables.push_front(old_mem.clone());
        inner.l0_install_epoch += 1;
        let last_sequence = self.read.current_sequence();
        self.synced_wal_seq.store(last_sequence, Ordering::Release);
        self.install_super_version(&inner);
        Ok(FrozenMemtable {
            old_mem,
            old_wal_number,
            new_wal_number,
            last_sequence,
            file_numbers: inner.versions.file_numbers.clone(),
            snapshots: self.snapshot_list.as_sorted_vec(),
        })
    }

    fn flush_context(&self) -> FlushContext {
        FlushContext {
            inner: self.inner.clone(),
            storage_path: self.storage_path.clone(),
            dir_sync: self.dir_sync.clone(),
            options: self.options.clone(),
            builds: self.read.builds.clone(),
            stats: self.read.stats.clone(),
            table_cache: self.table_cache.clone(),
            claims: self.compacting_files.clone(),
            super_version: self.read.super_version.clone(),
            l0_file_count: self.l0_file_count.clone(),
            compaction_notify: self.read.compaction_notify.clone(),
            manifest_poisoned: self.read.manifest_poisoned.clone(),
            has_bg_error: self.read.has_bg_error.clone(),
            bg_error: self.read.bg_error.clone(),
            dead_keys: self.dead_keys.clone(),
            dead_key_sweep: self.dead_key_sweep.clone(),
        }
    }

    /// Drain L0 down below its compaction trigger. Follows the same
    /// short-lock pick → unlocked I/O → short-lock install → unlocked sync
    /// pattern used by the background compaction thread pool
    /// (`docs/ai/patterns/concurrency.md` INV-CC4), so this does not
    /// stall other `db_mutex` consumers (writers, other compactions, admin
    /// calls) for the duration of the merge I/O — unlike the previous
    /// `do_compaction`, which held the lock for its entire run. Used by the
    /// inline write-throttle path and by `flush()`'s post-flush trigger,
    /// neither of which should pay for a full-database compaction, and by
    /// `force_compact_all`.
    ///
    /// Opportunistic flushes yield to a current claim. Explicit compaction
    /// and write stalls wait for it and pick again. A write stall also latches
    /// failure before releasing its claim, so no worker retries those inputs.
    fn drain_l0(&self, mode: L0Drain) -> Result<()> {
        let force_opts = DbOptions {
            l0_compaction_trigger: 1,
            ..self.options.clone()
        };
        let mut installed = false;
        loop {
            // Phase 1: pick and claim (short lock). Only L0 work: deeper
            // levels are left to the background workers.
            let (pick, l0_blocked) = {
                let inner = self.inner.lock();
                if let Some(fatal) = self.read.fail_stop_error() {
                    return Err(fatal);
                }
                let version = inner.versions.current();
                let mut claimed = self.compacting_files.lock();
                // The pre-check above can race an unlocked fail-stop store
                // followed by the failing job's claim release. Re-check under
                // the claim lock before picking those released inputs again.
                if let Some(fatal) = self.read.fail_stop_error() {
                    return Err(fatal);
                }
                match LeveledCompaction::pick_l0_compaction(&version, &claimed) {
                    Some(task) => {
                        let l0_inputs: Vec<u64> = task
                            .input_files_level
                            .iter()
                            .map(|f| f.meta.number)
                            .collect();
                        let file_numbers = inner.versions.file_numbers.clone();
                        let all_inputs: Vec<_> = task
                            .input_files_level
                            .iter()
                            .chain(task.input_files_next.iter())
                            .cloned()
                            .collect();
                        let is_bottom = LeveledCompaction::is_bottommost_level(
                            &version,
                            task.level,
                            force_opts.num_levels,
                            &all_inputs,
                        );
                        let claimed_numbers: Vec<u64> =
                            all_inputs.iter().map(|f| f.meta.number).collect();
                        claimed.extend(claimed_numbers.iter().copied());
                        // Capture the snapshot list under the DB lock,
                        // consistent with the inputs just picked.
                        let active_snaps = self.snapshot_list.as_sorted_vec();
                        (
                            Some((
                                task,
                                file_numbers,
                                l0_inputs,
                                is_bottom,
                                active_snaps,
                                claimed_numbers,
                            )),
                            false,
                        )
                    }
                    // A `None` pick while L0 is non-empty means an in-flight
                    // claim holds L0 files — not that L0 is drained.
                    None => (None, version.l0_file_count() > 0),
                }
            }; // lock released
            let Some((task, file_numbers, l0_inputs, is_bottom, active_snaps, claimed_numbers)) =
                pick
            else {
                if mode != L0Drain::Opportunistic && l0_blocked {
                    // Wait (without holding `inner`) for the in-flight
                    // compaction to install or discard, then re-pick.
                    // Breaking here instead would return with L0 undrained.
                    self.compacting_files.wait_until_empty();
                    continue;
                }
                break;
            };
            // Claim released on every exit (success or `?`) via Drop —
            // dropped before the next loop iteration re-picks.
            let _claim = CompactionClaim {
                claims: Arc::clone(&self.compacting_files),
                numbers: claimed_numbers,
            };
            // A write stall blocks writer admission on this job. A panicking
            // callback must publish fail-stop before the claim releases the
            // inputs, so no woken drain or worker re-picks and rewrites them.
            // Opportunistic and explicit foreground drains keep propagating
            // the panic without fail-stopping the handle.
            let publish_panic = |msg: String| self.set_bg_error(msg);
            let _publish_panic = (mode == L0Drain::WriteStall)
                .then_some(PublishFailStopOnPanic(Some(&publish_panic)));

            // Phase 2: I/O (no lock held)
            let ctx = CompactionContext {
                db_path: &self.storage_path,
                table_cache: Some(&self.table_cache),
                dir_sync: &self.dir_sync,
                manifest_poisoned: &self.read.manifest_poisoned,
                options: &force_opts,
                builds: &self.read.builds,
                rate_limiter: Some(&self.rate_limiter),
                stats: Some(&self.read.stats),
                active_snapshots: &active_snaps,
            };
            let output =
                LeveledCompaction::execute_compaction_io(&ctx, &task, &file_numbers, is_bottom)
                    .map_err(|e| self.l0_drain_error(mode, e))
                    .ctx()?;

            // Phase 3: install (short lock)
            let (cleanup, manifest_handle) = {
                let mut inner = self.inner.lock();
                let cleanup = match LeveledCompaction::install_compaction(
                    output,
                    &mut inner.versions,
                    Some(&self.table_cache),
                    Some(&self.block_cache),
                    &self.storage_path,
                    Some(&self.read.stats),
                    !self.snapshot_list.is_empty(),
                ) {
                    Ok(cleanup) => cleanup,
                    Err(e) => {
                        drop(inner);
                        return Err(self.l0_drain_error(mode, e)).ctx();
                    }
                };
                let manifest_handle = publish_installed_compaction(
                    &cleanup,
                    &inner,
                    &self.block_cache,
                    l0_inputs.iter().copied(),
                    &self.l0_file_count,
                    &self.read.super_version,
                    Some(&self.dead_key_sweep),
                );
                (cleanup, manifest_handle)
            };
            // Phase 4: sync manifest + delete old SSTs (no lock)
            if let Some(manifest_handle) = manifest_handle {
                if let Err(e) =
                    confirm_manifest_durable(&manifest_handle, &self.read.manifest_poisoned)
                {
                    // The edit is applied in memory but its durability could
                    // not be confirmed — the same condition the background
                    // thread treats as fail-stop. confirm_manifest_durable
                    // enforces poison; record it so `flush()` and `check_usable`
                    // see a fatal engine state, not a retryable hiccup.
                    return Err(self.l0_drain_error(mode, e)).ctx();
                }
                LeveledCompaction::run_post_compaction_cleanup(&cleanup, &self.storage_path);
                installed = true;
            }
        }
        // The drained L0 data may have pushed L1+ over budget.
        if installed {
            self.read.signal_compaction();
        }
        Ok(())
    }

    fn l0_drain_error(&self, mode: L0Drain, error: Error) -> Error {
        if mode == L0Drain::WriteStall {
            // Serialize the stop with competing installs while the failed
            // inputs are still claimed. The MANIFEST itself can be healthy.
            let _inner = self.inner.lock();
            let message = format!("inline L0 compaction failed: {error}");
            self.set_bg_error(message.clone());
            Error::background(message).with_source(error)
        } else {
            self.fail_stop_if_manifest_poisoned("drain_l0", &error);
            error
        }
    }

    fn level_rewrite(&self) -> LevelRewrite<'_> {
        LevelRewrite {
            inner: &self.inner,
            snapshots: &self.snapshot_list,
            claims: &self.compacting_files,
            table_cache: &self.table_cache,
            block_cache: &self.block_cache,
            super_version: &self.read.super_version,
            l0_count: &self.l0_file_count,
            mode: RewriteMode::Foreground(&self.read, &self.dead_key_sweep),
        }
    }

    /// Drain L0 then rewrite each populated level outside the DB mutex.
    fn force_compact_all(&self) -> Result<()> {
        // Settle in-flight background compactions first. Their merge streams
        // were filtered when they were picked, so decisions may predate
        // dead-key registrations (or other filter-state changes) made before
        // this call. Waiting lets them install — their outputs are then
        // rewritten by the passes below — or discard, instead of installing
        // stale-filtered data after this full pass has returned.
        self.compacting_files.wait_until_empty();
        if let Err(e) = self.drain_l0(L0Drain::WaitForClaims) {
            self.signal_compaction_unless_fail_stopped();
            return Err(e);
        }
        let ctx = CompactionContext {
            db_path: &self.storage_path,
            table_cache: Some(&self.table_cache),
            dir_sync: &self.dir_sync,
            manifest_poisoned: &self.read.manifest_poisoned,
            options: &self.options,
            builds: &self.read.builds,
            rate_limiter: Some(&self.rate_limiter),
            stats: Some(&self.read.stats),
            active_snapshots: &[],
        };
        for level in (1..self.options.num_levels).rev() {
            self.level_rewrite()
                .run(level, &ctx, false)
                .inspect_err(|e| {
                    self.fail_stop_if_manifest_poisoned("compact", e);
                    self.signal_compaction_unless_fail_stopped();
                })?;
        }
        self.signal_compaction_if_pending();
        Ok(())
    }

    fn signal_compaction_if_pending(&self) {
        let pending = {
            let inner = self.inner.lock();
            LeveledCompaction::is_pending(&inner.versions.current(), &self.options)
        };
        if pending {
            self.read.signal_compaction();
        }
    }

    /// Wake a sleeper after a compaction error that left the inputs live.
    /// A fail-stopped store must not start another job.
    fn signal_compaction_unless_fail_stopped(&self) {
        if self.read.fail_stop_error().is_none() {
            self.signal_compaction_if_pending();
        }
    }

    /// Remove files in the DB directory that recovery has proven dead:
    /// - `.wal` files numbered below the recovered `log_number` — already
    ///   replayed (or superseded) and never read again,
    /// - `.sst` files absent from the recovered version — crash orphans from
    ///   an interrupted flush/compaction, or compaction inputs whose deletion
    ///   edit was durable but whose unlink never ran,
    /// - `MANIFEST-*` files other than the current one, plus
    ///   numbered `CURRENT.tmp.<N>` files from interrupted MANIFEST publication.
    ///
    /// Only names in the canonical spelling this engine creates are owned
    /// files; a lookalike such as `1.wal`, `+1.sst`, or `CURRENT.tmp.+1` is
    /// left untouched.
    ///
    /// Called from `open()` after the recovered state (including the fresh
    /// `log_number`) is durable in the MANIFEST, while the directory LOCK is
    /// held and before any background thread starts. Deletion failures are
    /// logged and ignored — cleanup re-runs on the next open.
    fn remove_orphan_files(path: &Path, versions: &VersionSet) {
        let version = versions.current();
        let live_ssts: HashSet<u64> = (0..version.num_levels)
            .flat_map(|level| version.level_files(level))
            .map(|tf| tf.meta.number)
            .collect();

        let entries = match fs::read_dir(path) {
            Ok(entries) => entries,
            Err(e) => {
                tracing::warn!("orphan cleanup: cannot read DB dir: {}", e);
                return;
            }
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let obsolete = match parse_store_file_name(&name) {
                Some((StoreFileKind::Wal, num)) => num < versions.log_number(),
                Some((StoreFileKind::Sst, num)) => !live_ssts.contains(&num),
                Some((StoreFileKind::Manifest, num)) => num != versions.manifest_number(),
                Some((StoreFileKind::CurrentTmp, _)) => true,
                None => false,
            };
            if obsolete {
                let file_path = entry.path();
                match fs::remove_file(&file_path) {
                    Ok(()) => tracing::info!("removed orphan file {}", file_path.display()),
                    Err(e) => {
                        tracing::warn!(
                            "failed to remove orphan file {}: {}",
                            file_path.display(),
                            e
                        );
                    }
                }
            }
        }
    }

    fn replay_wal_record(
        data: &[u8],
        mem: &MemTable,
        last_wal_seq: &mut u64,
        max_sequence: &mut u64,
    ) -> Result<()> {
        if data.len() < 12 {
            return Err(Error::corruption(format!(
                "WAL record too short: {} bytes",
                data.len()
            )));
        }
        let seq = u64::from_le_bytes(data[0..8].try_into().unwrap());
        let count = u32::from_le_bytes(data[8..12].try_into().unwrap());
        if count == 0 {
            return Err(Error::corruption("WAL batch record has zero entries"));
        }
        if seq == 0 || seq <= *last_wal_seq {
            return Err(Error::corruption(format!(
                "WAL record sequence {seq} is not strictly greater than previous sequence {}",
                *last_wal_seq
            )));
        }
        let mut offset = 12;

        for i in 0..count {
            if offset >= data.len() {
                return Err(Error::corruption(format!(
                    "WAL record truncated at entry {}/{}",
                    i, count
                )));
            }
            let entry_seq = seq.checked_add(i as u64).ok_or_else(|| {
                Error::corruption("WAL record sequence number overflow".to_string())
            })?;
            if entry_seq > MAX_SEQUENCE_NUMBER {
                return Err(Error::corruption(format!(
                    "WAL record sequence {} exceeds max {}",
                    entry_seq, MAX_SEQUENCE_NUMBER
                )));
            }

            let vt = data[offset];
            offset += 1;
            let key_len_end = offset
                .checked_add(4)
                .filter(|&end| end <= data.len())
                .ok_or_else(|| {
                    Error::corruption(format!(
                        "WAL record truncated reading key length at entry {i}"
                    ))
                })?;
            let key_len =
                u32::from_le_bytes(data[offset..key_len_end].try_into().unwrap()) as usize;
            offset = key_len_end;
            let key_end = offset
                .checked_add(key_len)
                .filter(|&end| end <= data.len())
                .ok_or_else(|| {
                    Error::corruption(format!("WAL record truncated reading key at entry {i}"))
                })?;
            if key_len > MAX_USER_KEY_SIZE {
                return Err(Error::corruption(format!(
                    "WAL record key length {key_len} exceeds maximum {MAX_USER_KEY_SIZE}"
                )));
            }
            let key = &data[offset..key_end];
            offset = key_end;

            match ValueType::from_u8(vt) {
                Some(ValueType::Value) => {
                    let val_len_end = offset
                        .checked_add(4)
                        .filter(|&end| end <= data.len())
                        .ok_or_else(|| {
                            Error::corruption(format!(
                                "WAL record truncated reading value length at entry {i}"
                            ))
                        })?;
                    let val_len =
                        u32::from_le_bytes(data[offset..val_len_end].try_into().unwrap()) as usize;
                    offset = val_len_end;
                    let val_end = offset
                        .checked_add(val_len)
                        .filter(|&end| end <= data.len())
                        .ok_or_else(|| {
                            Error::corruption(format!(
                                "WAL record truncated reading value at entry {i}"
                            ))
                        })?;
                    if key_len.saturating_add(val_len) > MAX_WRITE_ENTRY_SIZE {
                        return Err(Error::corruption(format!(
                            "WAL record entry size exceeds maximum {MAX_WRITE_ENTRY_SIZE}"
                        )));
                    }
                    let value = &data[offset..val_end];
                    offset = val_end;
                    mem.put(key, value, entry_seq, ValueType::Value);
                }
                Some(ValueType::Deletion) => {
                    mem.put(key, &[], entry_seq, ValueType::Deletion);
                }
                Some(ValueType::RangeDeletion) => {
                    // RangeDeletion: value is the end key
                    let val_len_end = offset
                        .checked_add(4)
                        .filter(|&end| end <= data.len())
                        .ok_or_else(|| {
                            Error::corruption(format!(
                                "WAL record truncated reading range-del end key length at entry {i}"
                            ))
                        })?;
                    let val_len =
                        u32::from_le_bytes(data[offset..val_len_end].try_into().unwrap()) as usize;
                    offset = val_len_end;
                    let val_end = offset
                        .checked_add(val_len)
                        .filter(|&end| end <= data.len())
                        .ok_or_else(|| {
                            Error::corruption(format!(
                                "WAL record truncated reading range-del end key at entry {i}"
                            ))
                        })?;
                    if val_len > MAX_USER_KEY_SIZE
                        || key_len.saturating_add(val_len) > MAX_RANGE_DELETE_SIZE
                    {
                        return Err(Error::corruption(format!(
                            "WAL range deletion size exceeds maximum {MAX_RANGE_DELETE_SIZE}"
                        )));
                    }
                    let value = &data[offset..val_end];
                    if key >= value {
                        return Err(Error::corruption(
                            "WAL range deletion has empty or inverted bounds",
                        ));
                    }
                    offset = val_end;
                    mem.put(key, value, entry_seq, ValueType::RangeDeletion);
                }
                None => {
                    return Err(Error::corruption(format!(
                        "WAL record contains unknown value type {} at entry {}",
                        vt, i
                    )));
                }
            }
            *last_wal_seq = entry_seq;
            *max_sequence = (*max_sequence).max(entry_seq);
        }
        if offset != data.len() {
            return Err(Error::corruption(format!(
                "WAL batch contains {} trailing bytes after {count} entries",
                data.len() - offset
            )));
        }
        Ok(())
    }

    /// Build options for flush outputs (always L0).
    /// Write a memtable to one or more SST files, splitting at user-key
    /// boundaries whenever projected single-block metadata reaches
    /// `META_BLOCK_SPLIT_THRESHOLD` (the SST reader rejects
    /// any block above 64 MiB, so a single huge output for key-heavy data
    /// would be unreadable on read-back). Outputs cover disjoint user-key
    /// ranges, so all versions of one user key stay in a single file — this
    /// is required for correct newest-file-first L0 point lookups.
    ///
    /// On error, all already-written output files are removed.
    fn write_memtable_ssts(
        mem: &MemTable,
        db_path: &Path,
        make_opts: &dyn Fn() -> TableBuildOptions,
        file_numbers: &FileNumbers,
        snapshots: &[u64],
    ) -> Result<Vec<(u64, TableBuildResult)>> {
        let pending = PendingSsts::new(db_path, file_numbers);
        let mut results: Vec<(u64, TableBuildResult)> = Vec::new();
        let mut builder: Option<(u64, TableBuilder)> = None;
        let mut carry = Vec::new();
        let mut pending_cut = false;
        let mut last_uk: Vec<u8> = Vec::new();
        let mut has_last_uk = false;
        let mut last_point_uk: Vec<u8> = Vec::new();
        let mut has_last_point_uk = false;
        let mut last_written_point_seq = 0u64;
        let mut snapshot_idx = 0usize;

        for (key, value) in mem.iter_ref() {
            let (uk, entry_seq, vt) = types::decode_internal_key(key).ctx()?;
            if vt != ValueType::RangeDeletion {
                if has_last_point_uk && last_point_uk.as_slice() == uk {
                    while snapshot_idx > 0 && snapshots[snapshot_idx - 1] >= last_written_point_seq
                    {
                        snapshot_idx -= 1;
                    }
                    if snapshot_idx > 0 && snapshots[snapshot_idx - 1] >= entry_seq {
                        last_written_point_seq = entry_seq;
                    } else {
                        // Completely shadowed by `last_written_point_seq` with no
                        // intervening live snapshot.
                        continue;
                    }
                } else {
                    last_point_uk.clear();
                    last_point_uk.extend_from_slice(uk);
                    has_last_point_uk = true;
                    last_written_point_seq = entry_seq;
                    snapshot_idx = snapshots.len();
                }
            }

            let uk_changed = !has_last_uk || uk != last_uk.as_slice();
            if uk_changed {
                last_uk.clear();
                last_uk.extend_from_slice(uk);
                has_last_uk = true;
            }
            if pending_cut
                && uk_changed
                && let Some((num, mut b)) = builder.take()
            {
                carry = b.clip_at(uk);
                results.push((num, b.finish().ctx()?));
                pending_cut = false;
            }
            if builder.is_none() {
                let (num, file) = pending.create_file().ctx()?;
                let mut output = TableBuilder::from_file(file, make_opts());
                output.start_output(snapshots, mem::take(&mut carry));
                builder = Some((num, output));
            }
            let (_, b) = builder.as_mut().unwrap();
            b.add(key, value).ctx()?;
            if b.projected_meta_size() >= META_BLOCK_SPLIT_THRESHOLD {
                pending_cut = true;
            }
        }
        if let Some((num, b)) = builder.take() {
            results.push((num, b.finish().ctx()?));
        }
        pending.keep();
        Ok(results)
    }
}

/// Test utilities gated behind the `test-utils` feature.
#[cfg(any(test, feature = "test-utils"))]
impl DB {
    /// Simulate a crash: shut down background threads without flushing memtable.
    /// Useful for testing WAL recovery without lingering background compaction threads.
    ///
    /// An ordinary caller returns only after every worker has exited and the
    /// buffered tails have been discarded. When called from one of this DB's
    /// workers or from inside an SST build callback it cannot join itself, so
    /// it stops and detaches its peers and returns; the last worker exit then
    /// runs the deferred teardown that releases `LOCK`, the caches, and the
    /// file handles. The WAL becomes recoverable in either case because the
    /// buffered tails are discarded before the handle is consumed.
    pub fn simulate_crash(self) {
        // Publish crash mode before `stop()` publishes shutdown, so a flush
        // worker preparing a standby WAL observes both together.
        self.flush_queue.mark_crash_teardown();
        self.read.lifecycle.store(read::CLOSED, Ordering::Release);
        if self.on_worker_or_callback_thread() {
            // Do not join the current thread. Leaving the join handles and the
            // flush-worker handle in place lets `DB::drop` recognize this
            // still-live worker and defer resource teardown to the last exit.
            self.flush_queue.stop();
            {
                let (lock, cvar) = &*self.read.compaction_notify;
                let _guard = lock.lock();
                self.compaction_shutdown.store(true, Ordering::Release);
                cvar.notify_all();
            }
            self.rate_limiter.stop();
        } else {
            self.stop_background_and_detach_cache();
        }
        self.flush_queue.abandon_standby_wal_for_crash();
        let mut inner = self.inner.lock();
        if let Some(wal) = inner.wal_writer.take() {
            wal.discard_buffer();
        }
        if let Some(manifest) = inner.versions.manifest_sync_handle().lock().take() {
            manifest.discard_buffer();
        }
        self.dir_sync.lock().take();
    }
}

impl Drop for DB {
    fn drop(&mut self) {
        {
            let _registry = self.dead_keys.write();
            self.dead_key_sweep.clear_request();
        }
        self.filtered_dead_keys.lock().clear();
        if self.read.lifecycle.swap(read::CLOSED, Ordering::AcqRel) == read::OPEN
            && let Some(ref mut wal) = self.inner.lock().wal_writer
        {
            // Note: WAL sync errors in Drop cannot be propagated to the caller.
            // Users should call db.close() explicitly to detect and handle sync errors.
            let _ = wal.sync();
        }
        if self.on_worker_or_callback_thread() {
            self.flush_queue.stop();
            {
                let (lock, cvar) = &*self.read.compaction_notify;
                let _guard = lock.lock();
                self.compaction_shutdown.store(true, Ordering::Release);
                cvar.notify_all();
            }
            self.rate_limiter.stop();
            drop(self.flush_worker.lock().take());
            drop(mem::take(&mut *self.compaction_handles.lock()));
            self.worker_lifecycle.defer_teardown(DeferredTeardown {
                flush_queue: Arc::clone(&self.flush_queue),
                storage_path: self.storage_path.clone(),
                block_cache: Arc::clone(&self.block_cache),
                table_cache: Arc::clone(&self.table_cache),
                inner: Arc::clone(&self.inner),
                super_version: Arc::clone(&self.read.super_version),
                dir_sync: Arc::clone(&self.dir_sync),
                lock_file: self.lock_file.lock().take(),
                crash: self.flush_queue.is_crash_teardown(),
            });
            return;
        }
        self.stop_background_and_detach_cache();
        self.worker_lifecycle.wait_until_stopped();
        DeferredTeardown {
            flush_queue: Arc::clone(&self.flush_queue),
            storage_path: self.storage_path.clone(),
            block_cache: Arc::clone(&self.block_cache),
            table_cache: Arc::clone(&self.table_cache),
            inner: Arc::clone(&self.inner),
            super_version: Arc::clone(&self.read.super_version),
            dir_sync: Arc::clone(&self.dir_sync),
            lock_file: self.lock_file.lock().take(),
            crash: self.flush_queue.is_crash_teardown(),
        }
        .run();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorKind;
    use std::{ptr::from_mut, time::Instant};

    fn canonical_child(path: &Path) -> PathBuf {
        let parent = path.parent().expect("store entry must have a parent");
        let name = path.file_name().expect("store entry must have a file name");
        fs::canonicalize(parent).unwrap().join(name)
    }

    fn check_tail_read_error(err: &Error) {
        use std::error::Error as _;

        assert_eq!(err.kind(), ErrorKind::Io);
        let source = err
            .source()
            .and_then(|source| source.downcast_ref::<io::Error>())
            .expect("the failed suffix read must retain its I/O source");
        assert_eq!(source.kind(), io::ErrorKind::Other);
        assert!(source.to_string().contains("injected tail read failure"));
    }

    #[test]
    fn wal_torn_tail_verification_preserves_io_error() {
        use crate::wal::reader::FAIL_NEXT_TAIL_READ;

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.put(b"durable", b"value").unwrap();
        db.sync_wal().unwrap();
        let wal = dir
            .path()
            .join(format!("{:06}.wal", db.inner.lock().wal_number));
        let canonical_wal = canonical_child(&wal);
        db.simulate_crash();
        let mut bytes = fs::read(&wal).unwrap();
        bytes.extend_from_slice(&[0; 7]);
        fs::write(&wal, &bytes).unwrap();

        for read_only in [true, false] {
            FAIL_NEXT_TAIL_READ.set(true);
            let result = if read_only {
                DB::open_read_only(dir.path())
            } else {
                DB::open(DbOptions::default(), dir.path())
            };
            let error = result.err().expect("an unchecked WAL tail must abort open");
            check_tail_read_error(&error);
            assert!(
                error
                    .to_string()
                    .contains(&format!("checking WAL tail {}", canonical_wal.display())),
                "{error}"
            );
            assert_eq!(fs::read(&wal).unwrap(), bytes);
        }
        let reopened = DB::open_read_only(dir.path()).unwrap();
        assert_eq!(
            reopened.get(b"durable").unwrap().as_deref(),
            Some(&b"value"[..])
        );
        reopened.close().unwrap();
        let reopened = DB::open(DbOptions::default(), dir.path()).unwrap();
        assert_eq!(
            reopened.get(b"durable").unwrap().as_deref(),
            Some(&b"value"[..])
        );
        reopened.close().unwrap();
    }

    #[test]
    fn manifest_torn_tail_verification_preserves_io_error() {
        use crate::wal::reader::FAIL_NEXT_TAIL_READ;

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.put(b"durable", b"value").unwrap();
        db.sync_wal().unwrap();
        db.simulate_crash();
        let manifest = dir.path().join("MANIFEST-000001");
        let canonical_manifest = canonical_child(&manifest);
        let mut bytes = fs::read(&manifest).unwrap();
        bytes.extend_from_slice(&[0; 7]);
        fs::write(&manifest, &bytes).unwrap();

        for read_only in [true, false] {
            FAIL_NEXT_TAIL_READ.set(true);
            let result = if read_only {
                DB::open_read_only(dir.path())
            } else {
                DB::open(DbOptions::default(), dir.path())
            };
            let error = result
                .err()
                .expect("an unchecked MANIFEST tail must abort open");
            check_tail_read_error(&error);
            assert!(
                error.to_string().contains(&format!(
                    "checking MANIFEST tail {}",
                    canonical_manifest.display()
                )),
                "{error}"
            );
            assert_eq!(fs::read(&manifest).unwrap(), bytes);
        }
        let reopened = DB::open_read_only(dir.path()).unwrap();
        assert_eq!(
            reopened.get(b"durable").unwrap().as_deref(),
            Some(&b"value"[..])
        );
        reopened.close().unwrap();
        let reopened = DB::open(DbOptions::default(), dir.path()).unwrap();
        assert_eq!(
            reopened.get(b"durable").unwrap().as_deref(),
            Some(&b"value"[..])
        );
        reopened.close().unwrap();
    }

    #[test]
    fn active_wal_replay_error_context_identifies_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.put(b"durable", b"value").unwrap();
        db.sync_wal().unwrap();
        let wal = dir
            .path()
            .join(format!("{:06}.wal", db.inner.lock().wal_number));
        let canonical_wal = canonical_child(&wal);
        db.simulate_crash();
        let mut bytes = fs::read(&wal).unwrap();
        assert!(bytes.len() >= 7);
        bytes[6] = u8::MAX;
        fs::write(&wal, &bytes).unwrap();

        let mut open_paths = vec![dir.path().to_path_buf()];
        #[cfg(unix)]
        let _alias_dir = {
            use std::os::unix::fs::symlink;

            let alias_dir = tempfile::tempdir().unwrap();
            let alias = alias_dir.path().join("store_alias");
            symlink(dir.path(), &alias).unwrap();
            open_paths.push(alias);
            alias_dir
        };

        for open_path in &open_paths {
            for read_only in [true, false] {
                let result = if read_only {
                    DB::open_read_only(open_path)
                } else {
                    DB::open(DbOptions::default(), open_path)
                };
                let error = result.err().expect("a corrupt WAL must abort open");
                assert_eq!(error.kind(), ErrorKind::Corruption);
                let detail = error.to_string();
                assert!(detail.contains("unknown WAL record type: 255"), "{detail}");
                assert!(
                    detail.contains(&format!("replaying WAL {}", canonical_wal.display())),
                    "{detail}"
                );
                assert!(
                    !detail.contains("before the recoverable active tail"),
                    "{detail}"
                );
                assert_eq!(fs::read(&wal).unwrap(), bytes);
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn wal_replay_io_error_context_does_not_claim_corruption() {
        use std::error::Error as _;

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.put(b"durable", b"value").unwrap();
        db.sync_wal().unwrap();
        let wal = dir
            .path()
            .join(format!("{:06}.wal", db.inner.lock().wal_number));
        let canonical_wal = canonical_child(&wal);
        db.simulate_crash();
        fs::remove_file(&wal).unwrap();
        fs::create_dir(&wal).unwrap();

        for read_only in [true, false] {
            let result = if read_only {
                DB::open_read_only(dir.path())
            } else {
                DB::open(DbOptions::default(), dir.path())
            };
            let error = result.err().expect("an unreadable WAL must abort open");
            assert_eq!(error.kind(), ErrorKind::Io);
            let source = error
                .source()
                .and_then(|source| source.downcast_ref::<io::Error>())
                .expect("the failed WAL read must retain its I/O source");
            assert_eq!(source.raw_os_error(), Some(libc::EISDIR));
            let detail = error.to_string();
            assert!(
                detail.contains(&format!("replaying WAL {}", canonical_wal.display())),
                "{detail}"
            );
            assert!(!detail.contains("is corrupt"), "{detail}");
            assert!(wal.is_dir());
        }
    }

    #[test]
    fn lazy_delete_batch_sizes_the_registry_by_distinct_keys() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.lazy_delete_batch(std::iter::repeat_n(b"k", 4096));
        db.lazy_delete_batch(std::iter::repeat_n(b"k", 32 * 1024));
        let keys = db.dead_keys.read();
        assert_eq!(keys.len(), 1);
        assert!(
            keys.capacity() < 128,
            "duplicate input reserved {} slots",
            keys.capacity()
        );
    }

    #[test]
    fn lazy_delete_singleton_registers_after_the_input_iterator_drops() {
        struct ClearOnDrop<'a>(&'a DB);
        impl Drop for ClearOnDrop<'_> {
            fn drop(&mut self) {
                self.0.clear_dead_keys();
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.lazy_delete(b"old");
        let clear = ClearOnDrop(&db);
        let mut one = Some(b"new");
        db.lazy_delete_batch(std::iter::from_fn(move || {
            let _keep_until_drop = &clear;
            one.take()
        }));
        assert!(db.dead_keys.read().contains(b"new".as_slice()));
        assert_eq!(db.dead_key_count(), 1);
    }

    #[test]
    fn lazy_delete_batch_publishes_mixed_size_keys_after_reentrant_clear() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.lazy_delete(b"prior");
        let large = vec![7; 64 * 1024];
        let keys = [b"".as_slice(), b"ab", &large, b"ab", b"tail"];
        db.lazy_delete_batch(keys.into_iter().enumerate().map(|(i, key)| {
            if i == 3 {
                assert_eq!(db.dead_key_count(), 1);
                db.clear_dead_keys();
                db.lazy_delete(b"callback");
            }
            key
        }));
        let registered = db.dead_keys.read();
        assert_eq!(registered.len(), 5);
        for key in keys.into_iter().chain([b"callback".as_slice()]) {
            assert!(registered.contains(key));
        }
    }

    /// A closed handle must not publish a lazy-delete registration or arm the
    /// sweep scheduler after shutdown has stopped the workers that enforce it.
    #[test]
    fn lazy_delete_after_close_is_a_noop() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions::default().with_lazy_delete_compaction_threshold(1),
            dir.path(),
        )
        .unwrap();
        db.close().unwrap();
        let scheduler_before = db.dead_key_sweep.state.load(Ordering::Acquire);
        assert_eq!(scheduler_before, DeadKeySweepState::Idle as u8);

        db.lazy_delete(b"single");
        db.lazy_delete_batch([b"a".as_slice(), b"b"]);
        db.lazy_delete_batch(std::iter::once(b"singleton".as_slice()));

        assert_eq!(db.dead_key_count(), 0);
        assert_eq!(
            db.dead_key_sweep.state.load(Ordering::Acquire),
            scheduler_before,
            "a closed handle must not arm the sweep scheduler"
        );
    }

    /// The batch iterator runs outside the registry and admission locks, so it
    /// may close the handle. The pending publication must then be refused.
    #[test]
    fn lazy_delete_batch_refuses_publication_when_iterator_closes_db() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions::default().with_lazy_delete_compaction_threshold(1),
            dir.path(),
        )
        .unwrap();
        let db_ref = &db;
        let mut seen = 0usize;
        db.lazy_delete_batch([b"a".as_slice(), b"b", b"c"].into_iter().inspect(move |_| {
            seen += 1;
            if seen == 2 {
                db_ref.close().unwrap();
            }
        }));

        assert_eq!(db.read.lifecycle.load(Ordering::Acquire), read::CLOSED);
        assert_eq!(db.dead_key_count(), 0);
        assert_eq!(
            db.dead_key_sweep.state.load(Ordering::Acquire),
            DeadKeySweepState::Idle as u8
        );
    }

    /// The singleton batch shortcut drops the caller's iterator before it
    /// registers, so a destructor that closes the handle must also refuse the
    /// publication.
    #[test]
    fn lazy_delete_batch_singleton_refuses_when_iterator_drop_closes_db() {
        struct CloseOnDrop {
            item: Option<Vec<u8>>,
            db: Arc<DB>,
        }
        impl Iterator for CloseOnDrop {
            type Item = Vec<u8>;
            fn next(&mut self) -> Option<Vec<u8>> {
                self.item.take()
            }
        }
        impl Drop for CloseOnDrop {
            fn drop(&mut self) {
                self.db.close().unwrap();
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            DB::open(
                DbOptions::default().with_lazy_delete_compaction_threshold(1),
                dir.path(),
            )
            .unwrap(),
        );
        db.lazy_delete_batch(CloseOnDrop {
            item: Some(b"only".to_vec()),
            db: Arc::clone(&db),
        });

        assert_eq!(db.read.lifecycle.load(Ordering::Acquire), read::CLOSED);
        assert_eq!(db.dead_key_count(), 0);
        assert_eq!(
            db.dead_key_sweep.state.load(Ordering::Acquire),
            DeadKeySweepState::Idle as u8
        );
    }

    /// Control: an open handle still admits registrations and an iterator may
    /// read the same handle while it is being consumed.
    #[test]
    fn lazy_delete_batch_control_admits_reentrant_open_handle() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions::default().with_lazy_delete_compaction_threshold(1),
            dir.path(),
        )
        .unwrap();
        db.put(b"live", b"value").unwrap();
        let db_ref = &db;
        db.lazy_delete_batch([b"a".as_slice(), b"b"].into_iter().inspect(move |key| {
            assert_eq!(db_ref.get(key).unwrap(), None);
        }));
        assert_eq!(db.read.lifecycle.load(Ordering::Acquire), read::OPEN);
        assert_eq!(db.dead_key_count(), 2);
    }

    #[test]
    fn batch_iterator_hides_future_commits_at_the_overlay_sequence() {
        for with_range in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let db = open_test_db(dir.path());
            let mut overlay = WriteBatchWithIndex::new();
            if with_range {
                overlay.delete_range(b"a", b"b");
            }
            overlay.put(b"x", b"overlay");
            db.sequence.store(
                MAX_SEQUENCE_NUMBER - overlay.operation_count(),
                Ordering::Release,
            );
            db.put(b"base", b"visible").unwrap();
            let forward = db.iter_with_batch(&overlay).unwrap();
            let mut reverse = db.iter_with_batch(&overlay).unwrap();
            // The first future commit has exactly the lowest overlay sequence.
            db.put(b"z", b"future").unwrap();
            let keys: Vec<_> = forward.map(|(key, _)| key).collect();
            assert_eq!(keys, [b"base".to_vec(), b"x".to_vec()]);
            reverse.seek_to_last();
            assert_eq!(reverse.key(), Some(b"x".as_slice()));
            reverse.prev();
            assert_eq!(reverse.key(), Some(b"base".as_slice()));
            if with_range {
                db.put(b"zz", b"last").unwrap();
            }
            assert_eq!(db.read.current_sequence(), MAX_SEQUENCE_NUMBER);
            assert_eq!(
                db.iter_with_batch(&WriteBatchWithIndex::new())
                    .unwrap()
                    .count(),
                db.iter().unwrap().count()
            );
        }
    }

    #[test]
    fn options_upper_bound_prunes_unrelated_l0_prefetch() {
        use crate::sst::table_reader::WILLNEED_HINTS;

        let dir = tempfile::tempdir().unwrap();
        let options = DbOptions {
            pin_l0_first_block_and_warm_index: false,
            l0_compaction_trigger: usize::MAX,
            l0_slowdown_trigger: usize::MAX,
            l0_stop_trigger: usize::MAX,
            ..Default::default()
        };
        let db = DB::open(options, dir.path()).unwrap();
        for key in [b"a", b"p", b"z"] {
            db.put(key, b"v").unwrap();
            db.flush().unwrap();
        }
        let options = ReadOptions {
            iterate_upper_bound: Some(b"p".as_slice().into()),
            ..Default::default()
        };
        WILLNEED_HINTS.with(|count| count.set(0));
        let keys: Vec<_> = db
            .iter_with_options(&options)
            .unwrap()
            .map(|(key, _)| key)
            .collect();
        assert_eq!(keys, vec![b"a".to_vec()]);
        assert_eq!(WILLNEED_HINTS.with(|count| count.get()), 1);
    }

    #[test]
    fn effective_bounds_preserve_cross_file_tombstones_and_empty_seeks() {
        let dir = tempfile::tempdir().unwrap();
        let options = DbOptions {
            pin_l0_first_block_and_warm_index: false,
            l0_compaction_trigger: usize::MAX,
            l0_slowdown_trigger: usize::MAX,
            l0_stop_trigger: usize::MAX,
            ..Default::default()
        };
        let db = DB::open(options, dir.path()).unwrap();
        for key in [b"p:1", b"p:2", b"p:3", b"p:4"] {
            db.put(key, b"v").unwrap();
        }
        db.flush().unwrap();
        let snapshot = db.snapshot();
        // This file's only key is 'a'; pruning its point source must still
        // retain the deletion reaching into the p: range in the older file.
        db.delete_range(b"a", b"p:3").unwrap();
        db.flush().unwrap();
        let options = ReadOptions {
            iterate_lower_bound: Some(b"p:2".as_slice().into()),
            iterate_upper_bound: Some(b"p:4".as_slice().into()),
            ..Default::default()
        };
        let collect = |iter: DBIterator| iter.map(|(key, _)| key).collect::<Vec<_>>();
        assert_eq!(
            collect(db.iter_with_options(&options).unwrap()),
            vec![b"p:3".to_vec()]
        );
        assert_eq!(
            collect(db.iter_with_prefix(b"p:", &options).unwrap()),
            vec![b"p:3".to_vec()]
        );
        assert_eq!(
            collect(
                db.iter_with_range(&options, Some(b"p:1"), Some(b"p:3"))
                    .unwrap()
            ),
            Vec::<Vec<u8>>::new()
        );
        let old_options = ReadOptions {
            snapshot: Some((&snapshot).into()),
            ..options.clone()
        };
        assert_eq!(
            collect(db.iter_with_prefix(b"p:", &old_options).unwrap()),
            vec![b"p:2".to_vec(), b"p:3".to_vec()]
        );
        assert_eq!(db.get(b"p:2").unwrap(), None);

        let misses = db.read.stats.block_cache_misses();
        for (prefix, lower, upper) in [
            (b"p:".as_slice(), b"z".as_slice(), b"zz".as_slice()),
            (b"p:", b"", b"a"),
            (b"p:", b"p:2", b"p:2"),
            (b"", b"z", b"a"),
            (b"\xff", b"", b"\xff"),
        ] {
            let options = ReadOptions {
                iterate_lower_bound: Some(lower.into()),
                iterate_upper_bound: Some(upper.into()),
                ..Default::default()
            };
            let mut iter = db.iter_with_prefix(prefix, &options).unwrap();
            assert!(iter.next().is_none());
            iter.seek_to_first();
            assert!(!iter.valid());
            iter.seek_to_last();
            assert!(!iter.valid());
            iter.seek(b"p:2");
            assert!(!iter.valid());
            iter.seek_for_prev(b"p:4");
            assert!(!iter.valid());
            assert!(iter.error().is_none());
        }
        assert_eq!(db.read.stats.block_cache_misses(), misses);
    }

    #[test]
    fn range_write_admission_reserves_latest_stripe_and_rejects_only_its_request() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.snapshot_list
            .range_stripe_limit
            .store(3, Ordering::Relaxed);

        db.delete_range(b"a", b"z").unwrap();
        let duplicates: Vec<_> = (0..9).map(|_| db.snapshot()).collect();
        db.delete_range(b"a", b"z").unwrap();
        let _second = db.arc_snapshot();
        db.delete_range(b"a", b"z").unwrap();
        let _third = db.snapshot();
        let seq = db.read.current_sequence();
        let wal = dir
            .path()
            .join(format!("{:06}.wal", db.inner.lock().wal_number));
        let before = fs::read(&wal).unwrap();
        assert_eq!(
            db.delete_range(b"a", b"z").unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(db.read.current_sequence(), seq);
        assert_eq!(fs::read(&wal).unwrap(), before);

        let mut mixed = WriteBatch::new();
        mixed.put(b"rejected", b"value");
        mixed.delete_range(b"a", b"z");
        let mut point = WriteBatch::new();
        point.put(b"admitted", b"value");
        let mut requests = [mixed, point].map(|batch| WriteRequest {
            batch,
            kind: WriteRequestKind::Batch,
            no_slowdown: false,
            durability: DurabilityMode::WalAsync,
            wants_snapshot: false,
            wants_report: false,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        });
        let mut completed = false;
        db.write_batch_group(
            &requests.each_mut().map(from_mut),
            std::ptr::null_mut(),
            &mut completed,
        )
        .unwrap();
        assert_eq!(
            requests[0].result.take().unwrap().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(db.read.current_sequence(), seq + 1);
        assert!(db.get(b"rejected").unwrap().is_none());
        assert_eq!(
            db.get(b"admitted").unwrap().as_deref(),
            Some(b"value".as_slice())
        );

        // A fourth snapshot created after the final range delete can only
        // observe the same latest covering sequence as the third snapshot.
        let late = db.snapshot();
        db.flush().unwrap();
        let version = db.inner.lock().versions.current();
        let ranges = version.level_files(0)[0]
            .reader
            .get_range_tombstones()
            .unwrap();
        let mut seqs: Vec<_> = ranges.into_iter().map(|(_, _, s)| s).collect();
        seqs.sort_unstable();
        assert_eq!(seqs, vec![1, 2, 3]);
        drop(late);
        drop(duplicates);
        db.delete_range(b"a", b"z").unwrap();
    }

    #[test]
    fn oversized_range_delete_rejects_batch_before_wal_and_sequence() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.put(b"existing", b"value").unwrap();
        let sequence = db.sequence.load(Ordering::Acquire);
        let wal_path = dir
            .path()
            .join(format!("{:06}.wal", db.inner.lock().wal_number));
        let wal_before = fs::read(&wal_path).unwrap();
        let mut batch = WriteBatch::new();
        batch.put(b"new", b"value");
        batch.delete_range(b"a", &vec![b'z'; types::MAX_RANGE_DELETE_SIZE]);
        assert_eq!(
            db.write(batch).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(db.sequence.load(Ordering::Acquire), sequence);
        assert_eq!(fs::read(wal_path).unwrap(), wal_before);
        assert_eq!(db.get(b"new").unwrap(), None);
        assert_eq!(
            db.get(b"existing").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
        db.put(b"after", b"accepted").unwrap();
    }

    #[test]
    fn group_byte_limit_preserves_fifo_and_admits_an_oversized_head() {
        let mut requests = [3, 3, 1, 20].map(|length| {
            let mut batch = WriteBatch::new();
            batch.delete(&vec![0; length]);
            WriteRequest {
                batch,
                kind: WriteRequestKind::Batch,
                no_slowdown: false,
                durability: DurabilityMode::WalAsync,
                wants_snapshot: false,
                wants_report: false,
                waiter: None,
                result: None,
                snapshot: None,
                report: None,
                state: AtomicU8::new(REQ_QUEUED),
            }
        });
        let ptrs = requests.each_mut().map(from_mut);
        let mut wq = WriteQueueState {
            waiting_barriers: 0,
            queue: ptrs.into(),
            leader_active: true,
        };
        // Encoded sizes are 8, 8, 6, and 25 bytes. The group limit is 16.
        assert_eq!(wq.drain_group(32).as_slice(), &ptrs[..2]);
        assert_eq!(wq.drain_group(32).as_slice(), &ptrs[2..3]);
        assert_eq!(wq.drain_group(32).as_slice(), &ptrs[3..]);
        assert!(wq.queue.is_empty());
    }

    #[test]
    fn oversized_same_key_run_rejected_before_wal_then_flush_recovers() {
        let temp = tempfile::tempdir().unwrap();
        let options = DbOptions {
            write_buffer_size: 128 << 20,
            ..Default::default()
        };
        let db = DB::open(options.clone(), temp.path()).unwrap();
        let key = vec![1; types::MAX_USER_KEY_SIZE];
        let mut batch = WriteBatch::new();
        for _ in 0..3 {
            batch.put(&key, b"value");
        }
        db.write(batch).unwrap();
        let seq = db.read.current_sequence();
        let path = temp
            .path()
            .join(format!("{:06}.wal", db.inner.lock().wal_number));
        let wal_bytes = fs::metadata(&path).unwrap().len();
        let mut batch = WriteBatch::new();
        batch.put(b"peer", b"new");
        batch.delete(&key);
        assert_eq!(
            db.write(batch).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(db.read.current_sequence(), seq);
        assert_eq!(fs::metadata(path).unwrap().len(), wal_bytes);
        assert!(db.get(b"peer").unwrap().is_none());
        db.flush().unwrap();
        db.delete(&key).unwrap();
        db.close().unwrap();
        let reopened = DB::open(options, temp.path()).unwrap();
        assert!(reopened.get(&key).unwrap().is_none());
    }

    #[test]
    fn recovery_keeps_long_same_key_runs_in_separate_wal_generations() {
        let temp = tempfile::tempdir().unwrap();
        let options = DbOptions {
            write_buffer_size: 256 << 20,
            l0_compaction_trigger: usize::MAX,
            ..Default::default()
        };
        let db = DB::open(options.clone(), temp.path()).unwrap();
        let first_wal = db.inner.lock().wal_number;
        db.simulate_crash();
        let key = vec![b'k'; types::MAX_USER_KEY_SIZE];
        // Each generation is within the admission budget. Their union
        // exceeds it, while remaining below the recovery buffer threshold.
        for generation in 0..2 {
            let mut batch = WriteBatch::new();
            for _ in 0..3 {
                batch.put(&key, &[generation as u8]);
            }
            let path = temp
                .path()
                .join(format!("{:06}.wal", first_wal + generation));
            let mut wal = WalWriter::new(&path).unwrap();
            wal.add_record_parts(&[&batch.wal_header(generation * 3 + 1), &batch.payload])
                .unwrap();
            wal.sync_data().unwrap();
        }
        let db = DB::open(options, temp.path()).unwrap();
        assert_eq!(db.read.current_sequence(), 6);
        assert_eq!(db.get(&key).unwrap().as_deref(), Some(&[1][..]));
        assert_eq!(db.inner.lock().versions.current().l0_file_count(), 2);
    }

    #[test]
    fn boundary_range_delete_flushes_with_existing_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let options = DbOptions {
            write_buffer_size: 512 * 1024 * 1024,
            block_cache_capacity: 0,
            pin_l0_first_block_and_warm_index: false,
            l0_compaction_trigger: usize::MAX,
            ..Default::default()
        };
        let db = DB::open(options.clone(), dir.path()).unwrap();
        for key in [b"a1", b"b1", b"c1", b"z1"] {
            db.put(key, b"value").unwrap();
        }
        let snapshot = db.snapshot();
        // Each endpoint can be as large as MAX_USER_KEY_SIZE. Multiple
        // such tombstones force rollover of the range metadata leaves.
        for begin in *b"abc" {
            let mut end = vec![begin; types::MAX_USER_KEY_SIZE];
            end[1] = u8::MAX;
            db.delete_range(&[begin], &end).unwrap();
        }
        db.flush().unwrap();
        for key in [b"a1", b"b1", b"c1"] {
            assert_eq!(db.get(key).unwrap(), None);
            assert_eq!(
                db.get_with_options(&snapshot.read_options(), key)
                    .unwrap()
                    .as_deref(),
                Some(b"value".as_slice())
            );
        }
        db.compact().unwrap();
        assert_eq!(db.get(b"z1").unwrap().as_deref(), Some(b"value".as_slice()));
        drop(snapshot);
        db.simulate_crash();
        let recovered = DB::open(options, dir.path()).unwrap();
        assert_eq!(recovered.get(b"c1").unwrap(), None);
        assert_eq!(
            recovered.get(b"z1").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
    }

    #[test]
    fn read_view_precedes_sequence_during_compaction() {
        for constructor in 0..4 {
            let dir = tempfile::tempdir().unwrap();
            let db = Arc::new(
                DB::open(
                    DbOptions {
                        l0_compaction_trigger: usize::MAX,
                        l0_slowdown_trigger: usize::MAX,
                        l0_stop_trigger: usize::MAX,
                        ..Default::default()
                    },
                    dir.path(),
                )
                .unwrap(),
            );
            // Keep the race deterministic: this test drives compaction itself.
            {
                let (lock, cv) = &*db.read.compaction_notify;
                let _guard = lock.lock();
                db.compaction_shutdown.store(true, Ordering::Release);
                cv.notify_all();
            }
            for handle in db.compaction_handles.lock().drain(..) {
                handle.join().unwrap();
            }
            db.put(b"a", b"lower").unwrap();
            db.put(b"z", b"lower").unwrap();
            db.flush().unwrap();
            // A lower-level extent forces the later m compaction to retain
            // sequence numbers without containing an older value of m itself.
            {
                let mut inner = db.inner.lock();
                let file = inner.versions.current().level_files(0)[0].meta.clone();
                let mut edit = VersionEdit::new();
                edit.delete_file(0, file.number);
                edit.add_file(2, file);
                inner.versions.log_and_apply(edit).unwrap();
                inner.versions.sync_manifest().unwrap();
                db.install_super_version(&inner);
            }
            db.put(b"m", b"old").unwrap();
            db.flush().unwrap();
            let old_seq = db.read.current_sequence();
            let writer = db.clone();
            BEFORE_READ_VIEW.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    writer.put(b"m", b"new").unwrap();
                    writer.flush().unwrap();
                    writer.drain_l0(L0Drain::WaitForClaims).unwrap();
                    let version = writer.inner.lock().versions.current();
                    assert!(version.level_files(0).is_empty());
                    assert!(version.level_files(1).iter().all(|file| {
                        file.reader
                            .get_internal_with_seq(b"m", old_seq, false)
                            .unwrap()
                            .is_none()
                    }));
                }));
            });
            let options = ReadOptions::default();
            let value = match constructor {
                0 => db.get_with_options(&options, b"m").unwrap(),
                _ => {
                    let mut iter = match constructor {
                        1 => db
                            .iter_with_range(&options, Some(b"m"), Some(b"n"))
                            .unwrap(),
                        2 => db.iter_with_prefix(b"m", &options).unwrap(),
                        _ => db.iter_with_batch(&WriteBatchWithIndex::new()).unwrap(),
                    };
                    let value = iter.find(|(key, _)| key == b"m").map(|(_, value)| value);
                    assert!(iter.error().is_none());
                    value
                }
            };
            assert_eq!(
                value.as_deref(),
                Some(b"new".as_slice()),
                "constructor {constructor}"
            );
        }
    }

    #[test]
    fn dead_key_sweep_scheduler_preserves_requests_queued_while_running() {
        let scheduler = DeadKeySweepScheduler::new();
        scheduler.mark_owed(b"key");

        assert!(!scheduler.try_start());
        scheduler.queue();
        assert!(scheduler.is_pending());
        assert!(scheduler.try_start());

        scheduler.queue();
        scheduler.finish(false);
        assert!(scheduler.try_start());

        scheduler.finish(false);
        assert!(!scheduler.is_pending());
        assert!(!scheduler.try_start());
    }

    #[test]
    fn dead_key_sweep_scheduler_retries_after_snapshot_release() {
        let scheduler = DeadKeySweepScheduler::new();
        scheduler.mark_owed(b"key");

        assert!(!scheduler.retry_after_snapshot_release());
        scheduler.queue();
        assert!(scheduler.retry_after_snapshot_release());
        assert!(scheduler.try_start());

        assert!(scheduler.retry_after_snapshot_release());
        scheduler.finish(false);
        assert!(scheduler.try_start());

        scheduler.finish(true);
        assert!(scheduler.try_start());
        scheduler.finish(false);
    }

    #[test]
    fn dead_key_sweep_cancels_unowed_retries() {
        let scheduler = DeadKeySweepScheduler::new();
        scheduler.mark_owed(b"key");
        scheduler.queue();
        assert!(scheduler.try_start());
        scheduler.queue();
        scheduler.clear_request();
        assert_eq!(
            scheduler.state.load(Ordering::Acquire),
            DeadKeySweepState::Running as u8
        );
        scheduler.finish(true);
        assert!(!scheduler.try_start());
        assert_eq!(
            scheduler.state.load(Ordering::Acquire),
            DeadKeySweepState::Idle as u8
        );
    }

    fn wait_for_sweep_idle(db: &DB, baseline: usize) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !(db.dead_key_sweep.completed_passes.load(Ordering::Acquire) > baseline
            && db.dead_key_sweep.state.load(Ordering::Acquire) == DeadKeySweepState::Idle as u8)
        {
            assert!(
                Instant::now() < deadline,
                "the dead-key sweep did not return to Idle"
            );
            thread::sleep(Duration::from_millis(2));
        }
    }

    fn wait_for_key_absent(db: &DB, key: &[u8]) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while db.get(key).unwrap().is_some() {
            assert!(
                Instant::now() < deadline,
                "flush publication did not re-arm the dead-key sweep"
            );
            thread::sleep(Duration::from_millis(2));
        }
    }

    fn lazy_delete_sweep_options() -> DbOptions {
        DbOptions::default()
            .with_lazy_delete_compaction_threshold(1)
            .with_write_buffer_size(1 << 20)
            .with_l0_compaction_trigger(usize::MAX)
            .with_l0_slowdown_trigger(usize::MAX)
            .with_l0_stop_trigger(usize::MAX)
    }

    #[test]
    fn ingest_publication_rearms_owed_dead_key_sweep() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(lazy_delete_sweep_options(), dir.path()).unwrap();
        let baseline = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db.lazy_delete(b"ingested");
        wait_for_sweep_idle(&db, baseline);
        assert!(db.dead_key_sweep.is_owed());
        db.ingest_sorted([(b"ingested", b"value")]).unwrap();
        wait_for_sweep_idle(&db, baseline + 1);
        assert_eq!(db.get(b"ingested").unwrap(), None);
    }

    /// Regression: once a background sweep removes a registered key, `ingest_sorted`
    /// must prune settled registrations before checking whether to re-arm;
    /// otherwise every subsequent unrelated ingest triggers another full-level
    /// rewrite forever in ingest-only workloads.
    #[test]
    fn ingest_sorted_prunes_settled_dead_keys_before_rearming() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(lazy_delete_sweep_options(), dir.path()).unwrap();
        db.ingest_sorted([(b"a", b"1"), (b"b", b"2")]).unwrap();

        let baseline = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db.lazy_delete(b"a");
        wait_for_sweep_idle(&db, baseline);
        assert_eq!(db.get(b"a").unwrap(), None);

        let passes_after_sweep = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        let compactions_after_sweep = db.read.stats.compactions_completed.load(Ordering::Acquire);
        let compaction_bytes_after_sweep = db
            .read
            .stats
            .compaction_bytes_written
            .load(Ordering::Acquire);

        for (k, v) in [(b"c", b"3"), (b"d", b"4"), (b"e", b"5")] {
            db.ingest_sorted([(k, v)]).unwrap();
        }
        thread::sleep(Duration::from_millis(50));

        assert_eq!(db.dead_key_count(), 0);
        assert!(!db.dead_key_sweep.is_owed());
        assert_eq!(
            db.dead_key_sweep.state.load(Ordering::Acquire),
            DeadKeySweepState::Idle as u8
        );
        assert_eq!(
            db.dead_key_sweep.completed_passes.load(Ordering::Acquire),
            passes_after_sweep
        );
        assert_eq!(
            db.read.stats.compactions_completed.load(Ordering::Acquire),
            compactions_after_sweep
        );
        assert_eq!(
            db.read
                .stats
                .compaction_bytes_written
                .load(Ordering::Acquire),
            compaction_bytes_after_sweep
        );
    }

    /// Regression: once a background sweep removes the keys that crossed
    /// `lazy_delete_compaction_threshold`, it must prune those settled
    /// registrations immediately so the registry drops below the threshold and
    /// a later single registration does not trigger an immediate full-store
    /// rewrite.
    #[test]
    fn background_sweep_prunes_filtered_keys_so_below_threshold_registration_waits() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            lazy_delete_sweep_options().with_lazy_delete_compaction_threshold(3),
            dir.path(),
        )
        .unwrap();
        db.ingest_sorted([
            (b"a".as_slice(), b"1".as_slice()),
            (b"b", b"2"),
            (b"c", b"3"),
            (b"survivor", b"keep"),
        ])
        .unwrap();

        let baseline = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db.lazy_delete_batch([b"a", b"b", b"c"]);
        wait_for_sweep_idle(&db, baseline);

        assert_eq!(db.get(b"a").unwrap(), None);
        assert_eq!(db.get(b"b").unwrap(), None);
        assert_eq!(db.get(b"c").unwrap(), None);
        assert_eq!(
            db.dead_key_count(),
            0,
            "background sweep must prune filtered keys once no visible version remains"
        );
        assert!(!db.dead_key_sweep.is_owed());

        let starts_after_sweep = db.dead_key_sweep.started_sweeps.load(Ordering::Acquire);
        let compactions_after_sweep = db.read.stats.compactions_completed.load(Ordering::Acquire);
        // One registration is strictly below threshold 3 and must not arm a sweep.
        db.lazy_delete(b"survivor");
        thread::sleep(Duration::from_millis(50));

        assert_eq!(db.dead_key_count(), 1);
        assert!(!db.dead_key_sweep.is_owed());
        assert_eq!(
            db.dead_key_sweep.started_sweeps.load(Ordering::Acquire),
            starts_after_sweep
        );
        assert_eq!(
            db.read.stats.compactions_completed.load(Ordering::Acquire),
            compactions_after_sweep
        );
        assert_eq!(
            db.get(b"survivor").unwrap().as_deref(),
            Some(b"keep".as_slice())
        );
    }

    /// Regression: unrelated `flush()` and `ingest_sorted()` calls after a
    /// sweep (and even with > `DEAD_KEY_PRUNE_PER_FLUSH` absent registrations)
    /// must not re-arm full-store rewrites when the published SST contains no
    /// owed key.
    #[test]
    fn flush_prunes_settled_dead_keys_and_skips_unrelated_sweep_rearm() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(lazy_delete_sweep_options(), dir.path()).unwrap();
        db.ingest_sorted([(b"a", b"1"), (b"b", b"2")]).unwrap();

        let baseline = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db.lazy_delete(b"a");
        wait_for_sweep_idle(&db, baseline);
        assert_eq!(db.get(b"a").unwrap(), None);
        assert_eq!(db.dead_key_count(), 0);
        assert!(!db.dead_key_sweep.is_owed());

        let starts_after_sweep = db.dead_key_sweep.started_sweeps.load(Ordering::Acquire);
        let compactions_after_sweep = db.read.stats.compactions_completed.load(Ordering::Acquire);
        let compaction_bytes_after_sweep = db
            .read
            .stats
            .compaction_bytes_written
            .load(Ordering::Acquire);
        for (k, v) in [(b"c", b"3"), (b"d", b"4"), (b"e", b"5")] {
            db.put(k, v).unwrap();
            db.flush().unwrap();
        }
        thread::sleep(Duration::from_millis(50));
        assert_eq!(
            db.dead_key_sweep.started_sweeps.load(Ordering::Acquire),
            starts_after_sweep
        );
        assert_eq!(
            db.read.stats.compactions_completed.load(Ordering::Acquire),
            compactions_after_sweep
        );
        assert_eq!(
            db.read
                .stats
                .compaction_bytes_written
                .load(Ordering::Acquire),
            compaction_bytes_after_sweep
        );

        // Register > DEAD_KEY_PRUNE_PER_FLUSH absent ghost keys so capped
        // pruning leaves unpruned owed entries; unrelated flushes and ingests
        // still must not re-arm a full-store sweep.
        let ghosts: Vec<Vec<u8>> = (0..(DEAD_KEY_PRUNE_PER_FLUSH + 256))
            .map(|i| format!("ghost_{i:05}").into_bytes())
            .collect();
        let before_ghost_sweep = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db.lazy_delete_batch(&ghosts);
        wait_for_sweep_idle(&db, before_ghost_sweep);

        let starts_after_ghost = db.dead_key_sweep.started_sweeps.load(Ordering::Acquire);
        let compactions_after_ghost = db.read.stats.compactions_completed.load(Ordering::Acquire);
        db.put(b"u_flush", b"1").unwrap();
        db.flush().unwrap();
        db.ingest_sorted([(b"u_ingest_a", b"1"), (b"u_ingest_z", b"2")])
            .unwrap();
        thread::sleep(Duration::from_millis(50));
        assert_eq!(
            db.dead_key_sweep.started_sweeps.load(Ordering::Acquire),
            starts_after_ghost,
            "unrelated flush or ingest must not re-arm a sweep for out-of-table owed ghosts"
        );
        assert_eq!(
            db.read.stats.compactions_completed.load(Ordering::Acquire),
            compactions_after_ghost
        );
    }

    /// Regression: when a memtable-resident lazy-delete key is rotated out by
    /// a filler write and removed by the re-armed sweep, the sweep prunes that
    /// filtered registration immediately so the next unrelated flush triggers
    /// no extra sweep.
    #[test]
    fn write_rotation_sweep_prunes_filtered_keys_without_follow_up_rearm() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            lazy_delete_sweep_options()
                .with_write_buffer_size(4096)
                .with_max_immutable_memtables(2),
            dir.path(),
        )
        .unwrap();
        db.put(b"rotated", b"value").unwrap();
        let baseline = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db.lazy_delete(b"rotated");
        wait_for_sweep_idle(&db, baseline);

        db.put(b"filler", &[0x77u8; 8192]).unwrap();
        wait_for_key_absent(&db, b"rotated");
        wait_for_sweep_idle(&db, baseline + 1);
        assert_eq!(db.dead_key_count(), 0);
        assert!(!db.dead_key_sweep.is_owed());

        let starts = db.dead_key_sweep.started_sweeps.load(Ordering::Acquire);
        let compactions = db.read.stats.compactions_completed.load(Ordering::Acquire);
        db.put(b"unrelated_after_rotation", b"1").unwrap();
        db.flush().unwrap();
        thread::sleep(Duration::from_millis(50));

        assert_eq!(
            db.dead_key_sweep.started_sweeps.load(Ordering::Acquire),
            starts
        );
        assert_eq!(
            db.read.stats.compactions_completed.load(Ordering::Acquire),
            compactions
        );
    }

    /// Regression: a concurrent compaction that picked pre-registration data in a
    /// shallower level may install into a deeper level the running sweep already
    /// visited without colliding on claims. Installing while the sweep is running
    /// must re-arm the pass so the stale output does not survive an Idle sweep.
    #[test]
    fn concurrent_compaction_install_during_sweep_rearms_idle_race() {
        use crate::BlockPropertyCollector;
        use std::sync::mpsc;

        type ProbeGate = Arc<Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>>;

        struct ProbeCollector {
            arm_a: Arc<AtomicBool>,
            arm_z: Arc<AtomicBool>,
            gate_a: ProbeGate,
            gate_z: ProbeGate,
            saw_a: bool,
            saw_z: bool,
        }

        impl BlockPropertyCollector for ProbeCollector {
            fn name(&self) -> &str {
                "sweep_install_race_probe"
            }

            fn add(&mut self, key: &[u8]) {
                if key.starts_with(b"a") && self.arm_a.load(Ordering::Acquire) {
                    self.saw_a = true;
                }
                if key.starts_with(b"z") && self.arm_z.load(Ordering::Acquire) {
                    self.saw_z = true;
                }
            }

            fn finish_block(&mut self) -> Vec<u8> {
                if self.saw_a
                    && let Some((tx, rx)) = self.gate_a.lock().take()
                {
                    tx.send(()).unwrap();
                    rx.recv_timeout(Duration::from_secs(10)).unwrap();
                }
                if self.saw_z
                    && let Some((tx, rx)) = self.gate_z.lock().take()
                {
                    tx.send(()).unwrap();
                    rx.recv_timeout(Duration::from_secs(10)).unwrap();
                }
                Vec::new()
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let arm_a = Arc::new(AtomicBool::new(false));
        let arm_z = Arc::new(AtomicBool::new(false));
        let (a_ready_tx, a_ready_rx) = mpsc::channel();
        let (a_release_tx, a_release_rx) = mpsc::channel();
        let (z_ready_tx, z_ready_rx) = mpsc::channel();
        let (z_release_tx, z_release_rx) = mpsc::channel();
        let gate_a = Arc::new(Mutex::new(Some((a_ready_tx, a_release_rx))));
        let gate_z = Arc::new(Mutex::new(Some((z_ready_tx, z_release_rx))));

        let arm_a_cb = Arc::clone(&arm_a);
        let arm_z_cb = Arc::clone(&arm_z);
        let gate_a_cb = Arc::clone(&gate_a);
        let gate_z_cb = Arc::clone(&gate_z);
        let options = DbOptions {
            block_property_collectors: vec![Arc::new(move || {
                Box::new(ProbeCollector {
                    arm_a: Arc::clone(&arm_a_cb),
                    arm_z: Arc::clone(&arm_z_cb),
                    gate_a: Arc::clone(&gate_a_cb),
                    gate_z: Arc::clone(&gate_z_cb),
                    saw_a: false,
                    saw_z: false,
                })
            })],
            ..DbOptions::default()
        }
        .with_num_levels(3)
        .with_lazy_delete_compaction_threshold(1)
        .with_l0_compaction_trigger(1)
        .with_l0_slowdown_trigger(usize::MAX)
        .with_l0_stop_trigger(usize::MAX);

        let db = DB::open(options, dir.path()).unwrap();
        // Put `z` directly at L2 (num_levels - 1) and move two disjoint files
        // (`a` and `b`) into L1 so `compact_range([a, c))` merges `input_files_level.len() == 2`
        // (avoiding a trivial move) and does not claim anything in L2.
        db.ingest_sorted([(b"z", b"keep_z")]).unwrap();
        for (k, v) in [
            (b"a", b"stale-pre-registration-output".as_slice()),
            (b"b", b"keep_b".as_slice()),
        ] {
            db.put(k, v).unwrap();
            db.flush().unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            while db.get_property("num-files-at-level0").as_deref() != Some("0") {
                assert!(Instant::now() < deadline, "L0->L1 move did not finish");
                thread::sleep(Duration::from_millis(2));
            }
        }
        assert_eq!(db.get_property("num-files-at-level1").as_deref(), Some("2"));
        assert_eq!(db.get_property("num-files-at-level2").as_deref(), Some("1"));

        arm_a.store(true, Ordering::Release);
        thread::scope(|scope| {
            let compact = scope.spawn(|| db.compact_range(Some(b"a"), Some(b"c")));
            a_ready_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("concurrent compaction did not reach pause before install");

            let baseline = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
            let starts_before = db.dead_key_sweep.started_sweeps.load(Ordering::Acquire);
            arm_z.store(true, Ordering::Release);
            db.lazy_delete(b"a");
            z_ready_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("dead-key sweep did not enter L2 rewrite of z");

            // Install `a` (and `b`) into L2 and finish `compact_range` while L2
            // is still running, before the sweep advances to L1.
            a_release_tx.send(()).unwrap();
            compact.join().unwrap().unwrap();
            assert_eq!(db.get_property("num-files-at-level1").as_deref(), Some("0"));
            assert_eq!(db.get_property("num-files-at-level2").as_deref(), Some("2"));

            z_release_tx.send(()).unwrap();
            wait_for_sweep_idle(&db, baseline);
            let starts = db.dead_key_sweep.started_sweeps.load(Ordering::Acquire);
            assert!(
                starts >= starts_before + 2,
                "expected sweep to re-arm after concurrent L2 install (starts={starts}, starts_before={starts_before})"
            );
            assert_eq!(db.get(b"a").unwrap(), None);
            assert_eq!(db.get(b"b").unwrap().as_deref(), Some(b"keep_b".as_slice()));
            assert_eq!(db.get(b"z").unwrap().as_deref(), Some(b"keep_z".as_slice()));
            assert_eq!(
                db.dead_key_sweep.state.load(Ordering::Acquire),
                DeadKeySweepState::Idle as u8
            );
        });
    }

    /// Regression: a threshold-triggered sweep that finishes while the key is
    /// still in the active memtable cannot remove it. The next flush has to
    /// make the sweep eligible again once it publishes the L0 file; otherwise
    /// the registration is stranded until an unrelated registration or a
    /// manual compaction.
    #[test]
    fn flush_publication_rearms_dead_key_sweep_for_single_registration() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(lazy_delete_sweep_options(), dir.path()).unwrap();
        db.put(b"sweep_single", b"value").unwrap();
        let baseline = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db.lazy_delete(b"sweep_single");
        wait_for_sweep_idle(&db, baseline);
        assert_eq!(
            db.get(b"sweep_single").unwrap().as_deref(),
            Some(b"value".as_slice()),
            "a memtable-only key cannot be swept before it is published"
        );

        db.flush().unwrap();
        wait_for_key_absent(&db, b"sweep_single");
        assert_eq!(db.get(b"sweep_single").unwrap(), None);
    }

    /// Same re-arm for a batch registration.
    #[test]
    fn flush_publication_rearms_dead_key_sweep_for_batch_registration() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(lazy_delete_sweep_options(), dir.path()).unwrap();
        db.put(b"batch_a", b"a").unwrap();
        db.put(b"batch_b", b"b").unwrap();
        let baseline = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db.lazy_delete_batch([b"batch_a".as_slice(), b"batch_b"]);
        wait_for_sweep_idle(&db, baseline);
        assert!(db.get(b"batch_a").unwrap().is_some());

        db.flush().unwrap();
        wait_for_key_absent(&db, b"batch_a");
        wait_for_key_absent(&db, b"batch_b");
    }

    /// A write that rotates the active memtable must re-arm the sweep through
    /// the resulting flush publication, not through a new registration.
    #[test]
    fn write_triggered_rotation_rearms_dead_key_sweep() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            lazy_delete_sweep_options()
                .with_write_buffer_size(4096)
                .with_max_immutable_memtables(2),
            dir.path(),
        )
        .unwrap();
        db.put(b"rotated", b"value").unwrap();
        let baseline = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db.lazy_delete(b"rotated");
        wait_for_sweep_idle(&db, baseline);

        // Cross the write buffer with an unregistered filler so the write path
        // freezes and flushes the memtable that holds the registered key.
        db.put(b"filler", &[0x77u8; 8192]).unwrap();
        wait_for_key_absent(&db, b"rotated");
        assert!(db.get(b"filler").unwrap().is_some());
    }

    /// Control: with the feature disabled (threshold zero), a flush must not
    /// arm the sweep; the key stays until an explicit compaction.
    #[test]
    fn flush_publication_does_not_rearm_sweep_at_threshold_zero() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            lazy_delete_sweep_options().with_lazy_delete_compaction_threshold(0),
            dir.path(),
        )
        .unwrap();
        db.put(b"threshold_zero", b"value").unwrap();
        db.lazy_delete(b"threshold_zero");
        assert_eq!(
            db.dead_key_sweep.state.load(Ordering::Acquire),
            DeadKeySweepState::Idle as u8
        );

        db.flush().unwrap();
        // Give a mis-armed sweep a chance to run before asserting it did not.
        thread::sleep(Duration::from_millis(50));
        assert_eq!(
            db.dead_key_sweep.state.load(Ordering::Acquire),
            DeadKeySweepState::Idle as u8,
            "threshold zero must never arm the sweep"
        );
        assert_eq!(
            db.get(b"threshold_zero").unwrap().as_deref(),
            Some(b"value".as_slice())
        );

        db.compact().unwrap();
        assert_eq!(db.get(b"threshold_zero").unwrap(), None);
    }

    /// Control: a positive threshold that the registry has not reached must
    /// not let a flush start the first full-store sweep. Only a threshold
    /// that was reached is re-armed after publication.
    #[test]
    fn flush_publication_does_not_arm_sweep_below_threshold() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            lazy_delete_sweep_options().with_lazy_delete_compaction_threshold(5),
            dir.path(),
        )
        .unwrap();
        db.put(b"below_threshold", b"value").unwrap();
        db.lazy_delete(b"below_threshold");
        assert_eq!(
            db.dead_key_sweep.state.load(Ordering::Acquire),
            DeadKeySweepState::Idle as u8
        );

        db.flush().unwrap();
        // Give a mis-armed sweep a chance to run before asserting it did not.
        thread::sleep(Duration::from_millis(50));
        assert_eq!(
            db.dead_key_sweep.state.load(Ordering::Acquire),
            DeadKeySweepState::Idle as u8,
            "a flush must not arm the first sweep below the threshold"
        );
        assert_eq!(
            db.get(b"below_threshold").unwrap().as_deref(),
            Some(b"value".as_slice()),
            "a below-threshold registration stays pending until the threshold is reached"
        );

        // The registration is still live: once the threshold is reached the
        // normal threshold-triggered sweep applies it.
        db.lazy_delete_batch([b"a".as_slice(), b"b", b"c", b"d"]);
        wait_for_key_absent(&db, b"below_threshold");
    }

    /// Regression: a threshold-triggered request belongs to the registrations
    /// that crossed the threshold. If those are pruned without emptying the
    /// registry, the request must not transfer to a registration added later
    /// below the threshold, or a flush of an unrelated key would run a
    /// full-store rewrite that removes a key whose own registration never
    /// reached the threshold.
    ///
    /// Organic compaction is disabled, so only an erroneously re-armed sweep
    /// can remove the on-disk survivor.
    #[test]
    fn partially_pruned_threshold_request_does_not_transfer_to_a_later_registration() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            lazy_delete_sweep_options().with_lazy_delete_compaction_threshold(3),
            dir.path(),
        )
        .unwrap();
        // Only the survivor exists on disk; it is not registered yet.
        db.put(b"survivor", b"value").unwrap();
        db.flush().unwrap();

        // Three absent registrations cross the threshold and queue a sweep.
        let baseline = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db.lazy_delete(b"a");
        db.lazy_delete(b"b");
        db.lazy_delete(b"c");
        wait_for_sweep_idle(&db, baseline);

        // Prune the first two without emptying the registry: only `c` remains
        // and `b"c"` still carries the cohort's request.
        db.compact_range(Some(b"a"), Some(b"c")).unwrap();
        assert_eq!(db.dead_key_count(), 1);

        // Register the survivor below the threshold; it must not inherit the
        // earlier crossing's request.
        db.lazy_delete(b"survivor");
        assert_eq!(db.dead_key_count(), 2);

        // Pruning `c` leaves only the below-threshold survivor registration.
        db.compact_range(Some(b"c"), Some(b"d")).unwrap();
        assert_eq!(db.dead_key_count(), 1);

        // A flush that publishes an unrelated key must not re-arm the spent
        // request. Give a mis-armed sweep time to run before asserting.
        db.put(b"unrelated", b"z").unwrap();
        db.flush().unwrap();
        thread::sleep(Duration::from_millis(50));
        assert_eq!(
            db.get(b"survivor").unwrap().as_deref(),
            Some(b"value".as_slice()),
            "a threshold request paid by pruned registrations must not remove the survivor"
        );
        assert_eq!(
            db.dead_key_sweep.state.load(Ordering::Acquire),
            DeadKeySweepState::Idle as u8
        );
    }

    #[test]
    fn snapshot_deferred_sweep_is_cancelled_when_owed_cohort_is_pruned() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            lazy_delete_sweep_options().with_lazy_delete_compaction_threshold(3),
            dir.path(),
        )
        .unwrap();
        db.put(b"d", b"value").unwrap();
        db.flush().unwrap();
        let baseline = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db.lazy_delete_batch([b"a", b"b", b"c"]);
        wait_for_sweep_idle(&db, baseline);
        db.compact_range(Some(b"a"), Some(b"c")).unwrap();
        db.lazy_delete(b"d");
        let snapshot = db.arc_snapshot();
        db.put(b"z", b"value").unwrap();
        db.flush().unwrap();
        assert_eq!(db.dead_key_count(), 1);
        assert!(!db.dead_key_sweep.is_owed());
        assert_eq!(
            db.dead_key_sweep.state.load(Ordering::Acquire),
            DeadKeySweepState::Idle as u8
        );
        let starts = db.dead_key_sweep.started_sweeps.load(Ordering::Acquire);
        drop(snapshot);
        thread::sleep(Duration::from_millis(100));
        assert_eq!(
            db.dead_key_sweep.started_sweeps.load(Ordering::Acquire),
            starts
        );
        assert_eq!(
            db.dead_key_sweep.state.load(Ordering::Acquire),
            DeadKeySweepState::Idle as u8
        );
        assert_eq!(db.get(b"d").unwrap().as_deref(), Some(b"value".as_slice()));
    }

    #[test]
    fn surviving_arc_snapshot_does_not_retain_dead_key_cohort() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            lazy_delete_sweep_options().with_lazy_delete_compaction_threshold(1),
            dir.path(),
        )
        .unwrap();
        let snapshot = db.arc_snapshot();
        let scheduler = Arc::downgrade(&db.dead_key_sweep);
        let keys: Vec<Vec<u8>> = (0u32..1024)
            .map(|i| {
                let mut key = vec![0u8; 1024];
                key[..4].copy_from_slice(&i.to_le_bytes());
                key
            })
            .collect();
        db.lazy_delete_batch(&keys);
        assert_eq!(db.dead_key_sweep.owed.lock().len(), keys.len());
        drop(db);
        assert!(
            scheduler.upgrade().is_none(),
            "snapshot retained the scheduler"
        );
        drop(snapshot);
    }

    #[test]
    fn close_releases_scheduler_cohort_but_preserves_registration_count() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            lazy_delete_sweep_options().with_lazy_delete_compaction_threshold(1),
            dir.path(),
        )
        .unwrap();
        let snapshot = db.arc_snapshot();
        let keys: Vec<Vec<u8>> = (0u32..1024)
            .map(|i| {
                let mut key = vec![0u8; 1024];
                key[..4].copy_from_slice(&i.to_le_bytes());
                key
            })
            .collect();
        db.lazy_delete_batch(&keys);
        assert_eq!(db.dead_key_sweep.owed.lock().len(), keys.len());
        db.close().unwrap();
        assert!(db.dead_key_sweep.owed.lock().is_empty());
        assert_eq!(db.dead_key_count(), keys.len());
        drop(snapshot);
    }

    /// Regression: a batch registered while the registry is already above the
    /// threshold must not clone the whole live registry into the owed cohort
    /// on every call. The cohort already contains every live registration, so
    /// re-adding them is pure allocation churn; only the batch's new keys join
    /// the cohort.
    #[test]
    fn batch_registration_above_threshold_does_not_reclone_the_cohort() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(lazy_delete_sweep_options(), dir.path()).unwrap();
        // Keep the background sweep from pruning the registrations while the
        // cohort is being measured.
        stop_background_workers(&db);
        let keys: Vec<Vec<u8>> = (0..1024)
            .map(|i| {
                let mut key = format!("key{i:05}").into_bytes();
                key.resize(256, b'x');
                key
            })
            .collect();
        db.lazy_delete_batch(keys.iter());
        assert_eq!(db.dead_key_count(), 1024);
        let ((), allocations) = crate::test_alloc::count_allocated(|| {
            db.lazy_delete_batch([b"probe_a".as_slice(), b"probe_b".as_slice()]);
        });
        assert!(
            allocations < 32 * 1024,
            "a two-key batch above the threshold allocated {allocations} bytes; \
             the whole registry was cloned into the owed cohort"
        );
        assert_eq!(db.dead_key_count(), 1026);
    }

    /// Regression: a two-key batch registered while a large registry is
    /// already at the threshold must visit only its own keys while marking the
    /// owed cohort. Rescanning every registration under the registry write
    /// lock makes repeated small batches quadratic in the registry size.
    #[test]
    fn batch_registration_above_threshold_does_not_rescan_the_registry() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(lazy_delete_sweep_options(), dir.path()).unwrap();
        stop_background_workers(&db);
        let keys: Vec<Vec<u8>> = (0..1024)
            .map(|i| {
                let mut key = format!("key{i:05}").into_bytes();
                key.resize(256, b'x');
                key
            })
            .collect();
        db.lazy_delete_batch(keys.iter());
        assert_eq!(db.dead_key_count(), 1024);
        let examined = db.dead_key_sweep.cohort_examined.load(Ordering::Relaxed);
        db.lazy_delete_batch([b"probe_a".as_slice(), b"probe_b".as_slice()]);
        let rescanned = db.dead_key_sweep.cohort_examined.load(Ordering::Relaxed) - examined;
        assert!(
            rescanned <= 8,
            "a two-key batch above the threshold examined {rescanned} cohort keys; \
             only its own keys should be marked"
        );
        assert_eq!(db.dead_key_count(), 1026);
    }

    /// Regression: the flush re-arm decision must read the owed cohort while
    /// holding the registry read lock. The test holds the cohort mutex, so a
    /// decision that reads the cohort before acquiring the registry lock
    /// blocks without holding that lock, while a decision that takes the
    /// registry lock first blocks inside it. `try_write` observes the
    /// difference: it fails only while the decision holds the read guard.
    #[test]
    fn flush_rearm_reads_registry_and_request_under_one_lock() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            lazy_delete_sweep_options().with_lazy_delete_compaction_threshold(5),
            dir.path(),
        )
        .unwrap();
        stop_background_workers(&db);
        {
            // Simulate an owed cohort left by an earlier threshold crossing.
            // The registry and the cohort are mutated under one write guard,
            // as production registration does.
            let mut set = db.dead_keys.write();
            set.insert(b"owed".to_vec());
            db.dead_key_sweep.mark_owed(b"owed");
        }

        let owed = db.dead_key_sweep.owed.lock();
        let decision_dead_keys = Arc::clone(&db.dead_keys);
        let decision_scheduler = Arc::clone(&db.dead_key_sweep);
        let decision = thread::spawn(move || {
            super::flush::rearm_dead_key_sweep(&decision_dead_keys, &decision_scheduler)
        });

        // Wait until the decision holds the registry read lock while blocked
        // on the cohort mutex we hold. A decision that reads the cohort first
        // never blocks here holding the registry lock, so `try_write` keeps
        // succeeding until the deadline.
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if db.dead_keys.try_write().is_none() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "rearm read the owed cohort before acquiring the registry lock"
            );
            thread::yield_now();
        }
        drop(owed);
        assert!(
            decision.join().unwrap(),
            "an owed registration that is still live must re-arm"
        );
        assert_eq!(
            db.dead_key_sweep.state.load(Ordering::Acquire),
            DeadKeySweepState::Pending as u8
        );
    }

    /// Regression: a threshold request cleared together with the registry must
    /// not pair with a fresh below-threshold registration. The decision thread
    /// is paused at the very top of `rearm_dead_key_sweep` (a test-only
    /// rendezvous before any read). The mutator then clears the registry and
    /// the cohort and installs the fresh key, and *finishes* before the
    /// decision is released. A decision that cached the owed state before this
    /// point therefore re-arms from the stale value; reading the registry and
    /// the cohort together under the lock observes the clear.
    #[test]
    fn flush_rearm_ignores_a_completed_clear_and_below_threshold_registration() {
        use std::sync::mpsc;

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            lazy_delete_sweep_options().with_lazy_delete_compaction_threshold(5),
            dir.path(),
        )
        .unwrap();
        // Simulate an owed cohort left by an earlier threshold crossing.
        {
            let mut set = db.dead_keys.write();
            set.insert(b"owed".to_vec());
            db.dead_key_sweep.mark_owed(b"owed");
        }

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *db.dead_key_sweep.before_rearm_decision.lock() = Some(Box::new(move || {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        }));

        let dead_keys = Arc::clone(&db.dead_keys);
        let scheduler = Arc::clone(&db.dead_key_sweep);
        let (go_tx, go_rx) = mpsc::channel();
        let (cleared_tx, cleared_rx) = mpsc::channel();
        let mutator = thread::spawn(move || {
            go_rx.recv().unwrap();
            let mut set = dead_keys.write();
            set.clear();
            scheduler.clear_request();
            set.insert(b"fresh".to_vec());
            drop(set);
            cleared_tx.send(()).unwrap();
        });

        let decision_dead_keys = Arc::clone(&db.dead_keys);
        let decision_scheduler = Arc::clone(&db.dead_key_sweep);
        let (decision_tx, decision_rx) = mpsc::channel();
        let decision = thread::spawn(move || {
            decision_tx
                .send(super::flush::rearm_dead_key_sweep(
                    &decision_dead_keys,
                    &decision_scheduler,
                ))
                .unwrap();
        });
        // The decision has entered the decision path: a read placed above the
        // rendezvous would see the stale cohort.
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        // Let the mutator win the state entirely before the decision reads it.
        go_tx.send(()).unwrap();
        cleared_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        release_tx.send(()).unwrap();

        assert!(
            !decision_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            "a cleared request followed by a below-threshold registration must not re-arm"
        );
        mutator.join().unwrap();
        decision.join().unwrap();
        assert_eq!(db.dead_key_count(), 1);
    }

    /// Control: a live snapshot defers the flush re-arm until it is released.
    #[test]
    fn live_snapshot_defers_flush_rearm_until_release() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(lazy_delete_sweep_options(), dir.path()).unwrap();
        db.put(b"snap_key", b"value").unwrap();
        let baseline = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db.lazy_delete(b"snap_key");
        // The pass that ran before publication cannot see the active memtable,
        // so it finishes Idle with the registration still owed. Open the
        // snapshot only after that pass settles: the flush alone must then
        // arm the deferred sweep.
        wait_for_sweep_idle(&db, baseline);
        assert_eq!(
            db.dead_key_sweep.state.load(Ordering::Acquire),
            DeadKeySweepState::Idle as u8,
            "an unpublished key must leave the sweep idle"
        );
        let snapshot = db.snapshot();

        db.flush().unwrap();
        assert_eq!(
            db.dead_key_sweep.state.load(Ordering::Acquire),
            DeadKeySweepState::Pending as u8,
            "a live snapshot must leave the flush re-arm pending"
        );
        assert_eq!(
            db.get(b"snap_key").unwrap().as_deref(),
            Some(b"value".as_slice()),
            "the sweep must not rewrite while the snapshot is live"
        );
        drop(snapshot);
        wait_for_key_absent(&db, b"snap_key");
    }

    /// `sync: true` must fsync the WAL before acknowledging, so a failed
    /// fsync reaches the writer; `sync: false` only flushes the WAL buffer.
    /// A crash test cannot observe this: the page cache survives it.
    #[test]
    fn sync_write_fsyncs_the_wal_and_async_write_does_not() {
        use crate::wal::writer::FAIL_NEXT_SYNC;

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        FAIL_NEXT_SYNC.with(|fail| fail.set(true));
        let unsynced = db.put(b"a", b"1");
        let synced = db.put_with_options(
            &WriteOptions {
                durability: DurabilityMode::WalSync,
                ..Default::default()
            },
            b"b",
            b"2",
        );
        FAIL_NEXT_SYNC.with(|fail| fail.set(false));
        assert!(unsynced.is_ok(), "an async write must not fsync");
        assert!(synced.is_err(), "a sync write must fsync the WAL");
    }

    fn wait_for_compaction_worker(predicate: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !predicate() {
            assert!(
                Instant::now() < deadline,
                "compaction worker did not settle"
            );
            thread::yield_now();
        }
    }

    /// Join the compaction workers so a test drives compaction itself.
    fn stop_background_workers(db: &DB) {
        {
            let (lock, cv) = &*db.read.compaction_notify;
            let _guard = lock.lock();
            db.compaction_shutdown.store(true, Ordering::Release);
            cv.notify_all();
        }
        for handle in db.compaction_handles.lock().drain(..) {
            handle.join().unwrap();
        }
    }

    #[test]
    fn busy_l0_retry_requeues_eligible_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let options = DbOptions::default()
            .with_l0_compaction_trigger(1)
            .with_l0_slowdown_trigger(1)
            .with_l0_stop_trigger(2);
        let db = DB::open(options, dir.path()).unwrap();
        stop_background_workers(&db);
        db.put(b"seed", b"initial").unwrap();
        db.flush_generation().unwrap();
        // Model a picker that consumed the flush wake while its L1 input
        // was claimed. The backlog is real and no other writer makes a wake.
        *db.read.compaction_notify.0.lock() = false;
        let no_wait = WriteOptions::default().with_no_slowdown(true);
        let err = db
            .put_with_options(&no_wait, b"retry", b"value")
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Busy);
        assert!(*db.read.compaction_notify.0.lock());
        db.drain_l0(L0Drain::WaitForClaims).unwrap();
        db.put_with_options(&no_wait, b"retry", b"value").unwrap();
    }

    #[test]
    fn write_stall_failure_keeps_claim_until_fail_stop_and_preserves_l0() {
        use crate::BlockPropertyCollector;
        use std::cell::Cell;

        thread_local! { static REJECT_OUTPUT: Cell<bool> = const { Cell::new(false) }; }
        struct Property;
        impl BlockPropertyCollector for Property {
            fn name(&self) -> &str {
                "test"
            }
            fn add(&mut self, _: &[u8]) {}
            fn finish_block(&mut self) -> Vec<u8> {
                if REJECT_OUTPUT.replace(false) {
                    vec![0; usize::from(u16::MAX) + 1]
                } else {
                    Vec::new()
                }
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let options = DbOptions {
            block_property_collectors: vec![Arc::new(|| Box::new(Property))],
            ..DbOptions::default()
        }
        .with_num_levels(2)
        .with_l0_compaction_trigger(1)
        .with_l0_slowdown_trigger(1)
        .with_l0_stop_trigger(1);
        let db = DB::open(options, dir.path()).unwrap();
        let passes = &db.dead_key_sweep.completed_passes;
        wait_for_compaction_worker(|| passes.load(Ordering::Acquire) > 0);
        db.ingest_sorted([(b"k", b"old")]).unwrap();
        let l1 = db.inner.lock().versions.current().level_files(1)[0]
            .meta
            .number;
        let prior = passes.load(Ordering::Acquire);
        db.compacting_files.lock().insert(l1);
        db.put(b"k", b"new").unwrap();
        db.flush_generation().unwrap();
        wait_for_compaction_worker(|| passes.load(Ordering::Acquire) > prior);
        let l0 = db.inner.lock().versions.current().level_files(0)[0]
            .meta
            .number;
        db.compacting_files.release(&[l1]);

        let claimed_at_failure = Arc::new(AtomicBool::new(false));
        let observed = claimed_at_failure.clone();
        let claims = db.compacting_files.clone();
        db.flush_queue
            .on_next_fail(move || observed.store(claims.lock().contains(&l0), Ordering::Release));
        REJECT_OUTPUT.set(true);
        assert_eq!(
            db.put(b"other", b"value").unwrap_err().kind(),
            ErrorKind::Background
        );
        // Even a separate notification sent after the error must leave the
        // original inputs available for reopen.
        let prior = passes.load(Ordering::Acquire);
        db.read.signal_compaction();
        wait_for_compaction_worker(|| {
            db.compaction_handles
                .lock()
                .iter()
                .all(JoinHandle::is_finished)
                || passes.load(Ordering::Acquire) > prior
        });
        stop_background_workers(&db);
        assert!(claimed_at_failure.load(Ordering::Acquire));
        assert_eq!(
            db.inner.lock().versions.current().level_files(0)[0]
                .meta
                .number,
            l0
        );
        assert!(dir.path().join(format!("{l0:06}.sst")).exists());
        assert_eq!(db.close().unwrap_err().kind(), ErrorKind::Background);
        let reopened = DB::open_read_only(dir.path()).unwrap();
        assert_eq!(
            reopened.get(b"k").unwrap().as_deref(),
            Some(b"new".as_slice())
        );
        assert!(reopened.get(b"other").unwrap().is_none());
    }

    #[test]
    fn background_compaction_failure_keeps_claim_until_fail_stop_and_aborts_waiting_stall() {
        use crate::BlockPropertyCollector;
        use std::sync::mpsc;

        type GateStep = (mpsc::Sender<()>, mpsc::Receiver<()>);

        struct GatedFailingProperty {
            armed: Arc<AtomicBool>,
            builds_started: Arc<AtomicUsize>,
            gate: Arc<Mutex<Option<GateStep>>>,
        }
        impl BlockPropertyCollector for GatedFailingProperty {
            fn name(&self) -> &str {
                "gated_fail"
            }
            fn add(&mut self, _: &[u8]) {}
            fn finish_block(&mut self) -> Vec<u8> {
                if !self.armed.load(Ordering::Acquire) {
                    return Vec::new();
                }
                self.builds_started.fetch_add(1, Ordering::AcqRel);
                if let Some((entered_tx, release_rx)) = self.gate.lock().take() {
                    entered_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    vec![0; usize::from(u16::MAX) + 1]
                } else {
                    Vec::new()
                }
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let armed = Arc::new(AtomicBool::new(false));
        let builds_started = Arc::new(AtomicUsize::new(0));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let gate = Arc::new(Mutex::new(Some((entered_tx, release_rx))));
        let armed_for_factory = Arc::clone(&armed);
        let builds_for_factory = Arc::clone(&builds_started);
        let gate_for_factory = Arc::clone(&gate);
        let options = DbOptions {
            block_property_collectors: vec![Arc::new(move || {
                Box::new(GatedFailingProperty {
                    armed: Arc::clone(&armed_for_factory),
                    builds_started: Arc::clone(&builds_for_factory),
                    gate: Arc::clone(&gate_for_factory),
                })
            })],
            ..DbOptions::default()
        }
        .with_num_levels(2)
        .with_l0_compaction_trigger(1)
        .with_l0_slowdown_trigger(1)
        .with_l0_stop_trigger(1);

        let db = Arc::new(DB::open(options, dir.path()).unwrap());
        let passes = &db.dead_key_sweep.completed_passes;
        wait_for_compaction_worker(|| passes.load(Ordering::Acquire) > 0);
        db.ingest_sorted([(b"k", b"old")]).unwrap();
        let l1 = db.inner.lock().versions.current().level_files(1)[0]
            .meta
            .number;
        let prior = passes.load(Ordering::Acquire);
        db.compacting_files.lock().insert(l1);
        db.put(b"k", b"new").unwrap();
        db.flush_generation().unwrap();
        wait_for_compaction_worker(|| passes.load(Ordering::Acquire) > prior);
        let l0 = db.inner.lock().versions.current().level_files(0)[0]
            .meta
            .number;

        let claimed_at_failure = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&claimed_at_failure);
        let claims = Arc::clone(&db.compacting_files);
        db.flush_queue
            .on_next_fail(move || observed.store(claims.lock().contains(&l0), Ordering::Release));

        armed.store(true, Ordering::Release);
        db.compacting_files.release(&[l1]);
        db.read.signal_compaction();
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("background worker never entered compaction build");

        let writer_db = Arc::clone(&db);
        let writer = thread::spawn(move || writer_db.put(b"other", b"value"));
        wait_for_compaction_worker(|| db.compacting_files.waiters.load(Ordering::Acquire) == 1);

        release_tx.send(()).unwrap();
        let err = writer.join().unwrap().unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Background);
        assert!(
            err.to_string().contains("compaction error:"),
            "expected original background worker error, got: {err}"
        );
        assert!(
            claimed_at_failure.load(Ordering::Acquire),
            "background worker must publish fail-stop before releasing CompactionClaim"
        );
        assert_eq!(
            builds_started.load(Ordering::Acquire),
            1,
            "waiting write-stall drain must abort on fail-stop without starting another build"
        );
        stop_background_workers(&db);
        assert!(dir.path().join(format!("{l0:06}.sst")).exists());
        assert_eq!(db.close().unwrap_err().kind(), ErrorKind::Background);
        let reopened = DB::open_read_only(dir.path()).unwrap();
        assert_eq!(
            reopened.get(b"k").unwrap().as_deref(),
            Some(b"new".as_slice())
        );
        assert!(reopened.get(b"other").unwrap().is_none());
    }

    /// A compaction I/O error that does not fail-stop the store still leaves
    /// the claimed inputs live. The background worker must be woken after the
    /// claim drops, or it stays asleep until some later flush.
    #[test]
    fn compaction_io_error_signals_pending_work() {
        use crate::compaction::leveled::FAIL_SUB_COMPACTION_SPAWN_AT;

        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions::default()
            .with_num_levels(3)
            .with_max_subcompactions(2)
            .with_max_bytes_for_level_base(128)
            .with_l0_compaction_trigger(usize::MAX);
        let db = DB::open(opts, dir.path()).unwrap();
        let passes = &db.dead_key_sweep.completed_passes;
        wait_for_compaction_worker(|| passes.load(Ordering::Acquire) > 0);
        assert_eq!(db.ingest_sorted([(b"a0", b"1"), (b"m0", b"2")]).unwrap(), 2);
        assert_eq!(db.ingest_sorted([(b"n0", b"3"), (b"z0", b"4")]).unwrap(), 2);
        db.put(b"b0", &[b'x'; 256]).unwrap();
        db.put(b"y0", &[b'y'; 256]).unwrap();
        let prior = passes.load(Ordering::Acquire);
        db.flush().unwrap();
        wait_for_compaction_worker(|| passes.load(Ordering::Acquire) > prior);
        let prior = passes.load(Ordering::Acquire);

        FAIL_SUB_COMPACTION_SPAWN_AT.with(|fail| fail.set(Some(1)));
        let err = db.compact_range(Some(b"a"), None).unwrap_err();
        FAIL_SUB_COMPACTION_SPAWN_AT.with(|fail| fail.set(None));

        assert_eq!(err.kind(), ErrorKind::Io);
        assert!(
            db.read.fail_stop_error().is_none(),
            "a thread-spawn failure must not fail-stop the store"
        );
        wait_for_compaction_worker(|| passes.load(Ordering::Acquire) > prior);
        assert!(db.inner.lock().versions.current().level_files(1).is_empty());
        assert_eq!(db.get(b"b0").unwrap().as_deref(), Some(&[b'x'; 256][..]));
    }

    #[test]
    fn repeated_reads_coalesce_pending_compaction_hints_by_level() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        stop_background_workers(&db);
        for (key, level) in [(b"a", 2), (b"m", 3)] {
            db.put(key, b"value").unwrap();
            db.flush().unwrap();
            let mut inner = db.inner.lock();
            let file = inner.versions.current().level_files(0)[0].meta.clone();
            let mut edit = VersionEdit::new();
            edit.delete_file(0, file.number);
            edit.add_file(level, file);
            inner.versions.log_and_apply(edit).unwrap();
            db.install_super_version(&inner);
        }
        // While a worker is occupied, repeated samples of the same levels
        // must retain only the work still needed, regardless of read volume.
        for _ in 0..64 {
            for key in [b"a", b"m"] {
                for _ in 0..1024 {
                    assert_eq!(db.get(key).unwrap().as_deref(), Some(b"value".as_slice()));
                }
            }
        }
        // Publish the samples after the last periodic poll before draining.
        db.read.check_read_compaction();
        let pending = mem::take(&mut *db.read.read_compaction_hints.lock());
        assert_eq!(
            pending.len(),
            2,
            "duplicate hints retained for the same levels"
        );
        assert!(pending.iter().any(|hint| hint.level == 2));
        assert!(pending.iter().any(|hint| hint.level == 3));
        for _ in 0..1024 {
            db.get(b"a").unwrap();
        }
        let pending = db.read.read_compaction_hints.lock();
        assert_eq!(pending.len(), 1, "new samples must requeue a drained level");
        assert_eq!(pending[0].level, 2);
    }

    /// `max_background_compactions: 0` is documented to mean one thread; two
    /// tests once relied on it to keep background compaction away.
    #[test]
    fn zero_background_compactions_still_starts_one_worker() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions {
                max_background_compactions: 0,
                ..Default::default()
            },
            dir.path(),
        )
        .unwrap();
        assert_eq!(db.compaction_handles.lock().len(), 1);
    }

    /// Regression: a `bloom_bits_per_key` too large for even one key was
    /// accepted at open; writes were acknowledged and the first flush failed,
    /// fail-stopping the DB (and a reopen failed in the recovery flush).
    #[test]
    fn open_rejects_bloom_bits_no_flush_can_satisfy() {
        let dir = tempfile::tempdir().unwrap();
        let err = DB::open(
            DbOptions {
                bloom_bits_per_key: (crate::sst::META_BLOCK_HARD_LIMIT as u32) * 8 + 1,
                ..Default::default()
            },
            dir.path(),
        )
        .err()
        .expect("open must reject the filter size");
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
    }

    /// Regression: the open-time recovery flush built its own table options
    /// with `options.compression`, ignoring `compression_per_level[0]`.
    #[test]
    fn recovery_flush_uses_l0_compression() {
        use crate::sst::format::CompressionType;

        let dir = tempfile::tempdir().unwrap();
        let options = DbOptions {
            compression: CompressionType::Lz4,
            compression_per_level: vec![CompressionType::None; 7],
            ..Default::default()
        };
        let db = DB::open(options.clone(), dir.path()).unwrap();
        for i in 0..100 {
            db.put(format!("k{i:03}").as_bytes(), &[b'v'; 256]).unwrap();
        }
        db.simulate_crash();

        let db = DB::open(options, dir.path()).unwrap();
        let version = db.read.get_super_version().version.clone();
        let file = &version.level_files(0)[0];
        let first_block = file.reader.cached_index_entries().unwrap()[0].handle;
        let mut trailer_type = [0u8; 1];
        {
            use std::io::{Read, Seek, SeekFrom};
            let mut f =
                fs::File::open(dir.path().join(format!("{:06}.sst", file.meta.number))).unwrap();
            f.seek(SeekFrom::Start(first_block.offset + first_block.size))
                .unwrap();
            f.read_exact(&mut trailer_type).unwrap();
        }
        assert_eq!(trailer_type[0], CompressionType::None as u8);
    }

    /// Regression: a WAL append failure reached group members as a string
    /// wrapped in `io::Error::other`, dropping the original `io::ErrorKind`
    /// (for example `StorageFull`) that `Error` exists to carry.
    #[test]
    fn wal_append_failure_keeps_the_io_error() {
        use std::error::Error as _;

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        crate::wal::writer::FAIL_NEXT_APPEND
            .with(|fail| fail.set(Some(io::ErrorKind::StorageFull)));
        let err = db.put(b"k", b"v").unwrap_err();
        let io_kind = err
            .source()
            .and_then(|source| source.downcast_ref::<io::Error>())
            .map(io::Error::kind);
        assert_eq!(io_kind, Some(io::ErrorKind::StorageFull), "{err}");
    }

    /// `DB::compact()` / `compact_range(None, None)` must rewrite a single
    /// bottommost level file even when the compaction filter is a no-op. The
    /// L0->L1 pass installs a lone L0 file by trivial move, so point and range
    /// tombstones reach the bottommost level without ever being rewritten.
    /// Skipping the in-place rewrite left the deleted rows on disk and made
    /// `ingest_sorted` reject the logically empty key range.
    #[test]
    fn foreground_full_compaction_rewrites_single_bottommost_file() {
        for num_levels in [2, DbOptions::default().num_levels] {
            for via_range in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let db = DB::open(
                    DbOptions {
                        create_if_missing: true,
                        num_levels,
                        ..Default::default()
                    },
                    dir.path(),
                )
                .unwrap();
                let mut batch = WriteBatch::new();
                batch.put(b"a", b"va");
                batch.put(b"m", b"vm");
                batch.delete(b"m");
                batch.delete_range(b"a", b"c");
                db.write(batch).unwrap();
                db.flush().unwrap();
                assert_eq!(db.get_property("num-files-at-level0").as_deref(), Some("1"));
                assert_eq!(db.get_property("num-files-at-level1").as_deref(), Some("0"));

                if via_range {
                    db.compact_range(None, None).unwrap();
                } else {
                    db.compact().unwrap();
                }

                assert_eq!(
                    db.get_property("num-files-at-level1").as_deref(),
                    Some("0"),
                    "num_levels={num_levels} compact_range={via_range}: bottommost single-file level kept tombstoned rows"
                );
                assert_eq!(
                    db.get_property("total-sst-size").as_deref(),
                    Some("0"),
                    "num_levels={num_levels} compact_range={via_range}: reclaimed SST bytes"
                );
                assert_eq!(db.get(b"a").unwrap(), None);
                assert_eq!(db.get(b"m").unwrap(), None);
                assert_eq!(db.ingest_sorted([(b"a", b"ingested")]).unwrap(), 1);
                assert_eq!(
                    db.get(b"a").unwrap().as_deref(),
                    Some(b"ingested".as_slice())
                );
                db.close().unwrap();
            }
        }
    }

    /// After the last snapshot is released, a foreground full compaction must
    /// reclaim a shadowed value and its point tombstone that the
    /// snapshot-protected L0->L1 merge left in a single bottommost file.
    #[test]
    fn foreground_full_compaction_reclaims_snapshot_expired_single_bottommost_file() {
        for via_range in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let db = DB::open(
                DbOptions {
                    create_if_missing: true,
                    num_levels: 2,
                    ..Default::default()
                },
                dir.path(),
            )
            .unwrap();
            db.put(b"k", &[b'v'; 4096]).unwrap();
            db.flush().unwrap();
            let snapshot = db.snapshot();
            db.delete(b"k").unwrap();
            db.flush().unwrap();

            db.compact().unwrap();
            assert_eq!(
                db.get_property("num-files-at-level1").as_deref(),
                Some("1"),
                "snapshot-protected merge should keep one L1 file"
            );
            let retained = db
                .get_property("total-sst-size")
                .unwrap()
                .parse::<u64>()
                .unwrap();
            assert!(retained > 0);

            drop(snapshot);
            if via_range {
                db.compact_range(None, None).unwrap();
            } else {
                db.compact().unwrap();
            }
            assert_eq!(
                db.get_property("num-files-at-level1").as_deref(),
                Some("0"),
                "compact_range={via_range}: dead version and tombstone survived"
            );
            assert_eq!(db.get_property("total-sst-size").as_deref(), Some("0"));
            assert_eq!(db.get(b"k").unwrap(), None);
            assert_eq!(db.ingest_sorted([(b"k", b"reused")]).unwrap(), 1);
            db.close().unwrap();
        }
    }

    /// Regression: every DB iterator cloned each L1+ `TableFile` (a reader
    /// `Arc` bump plus two key copies) although the pinned `Version` already
    /// holds them for the iterator's lifetime.
    #[test]
    fn iterators_share_the_pinned_version_file_list() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        for i in 0..100 {
            db.put(format!("k{i:03}").as_bytes(), b"v").unwrap();
        }
        db.flush().unwrap();
        db.compact().unwrap();
        let version = db.read.get_super_version().version.clone();
        let reader = &version
            .level_files(1)
            .first()
            .expect("compact() must leave data in L1")
            .reader;
        let before = Arc::strong_count(reader);
        let iter = db.iter().unwrap();
        assert_eq!(
            Arc::strong_count(reader),
            before,
            "creating an iterator copied the L1 file list"
        );
        drop(iter);
    }

    /// Regression: flush cloned every memtable entry into a `Vec` before
    /// writing the first SST, holding a memtable-sized copy while both the
    /// frozen and the active memtable were resident.
    #[test]
    fn memtable_flush_streams_entries() {
        let dir = tempfile::tempdir().unwrap();
        let mem = MemTable::new();
        for i in 0..4096u64 {
            mem.put(
                format!("key{i:06}").as_bytes(),
                &[b'v'; 4096],
                i + 1,
                ValueType::Value,
            );
        }
        let make_opts = || TableBuildOptions::default();
        let (outputs, allocations) = crate::test_alloc::measure(|| {
            DB::write_memtable_ssts(&mem, dir.path(), &make_opts, &FileNumbers::new(1), &[])
                .unwrap()
        });
        assert!(!outputs.is_empty());
        assert!(
            allocations.peak_live < 4 << 20,
            "flushing 16 MiB held {} bytes at once",
            allocations.peak_live
        );
    }

    #[test]
    fn flush_splits_small_memtable_for_large_bloom_filters() {
        let dir = tempfile::tempdir().unwrap();
        let options = DbOptions {
            bloom_bits_per_key: ((META_BLOCK_SPLIT_THRESHOLD - 1) * 8) as u32,
            l0_compaction_trigger: usize::MAX,
            ..Default::default()
        };
        let db = DB::open(options, dir.path()).unwrap();
        for key in [b"a", b"b", b"c"] {
            db.put(key, key).unwrap();
        }
        db.flush().unwrap();
        assert_eq!(db.get_property("num-files-at-level0").as_deref(), Some("3"));
        db.close().unwrap();
        let reader = DB::open_read_only(dir.path()).unwrap();
        for key in [b"a", b"b", b"c"] {
            assert_eq!(reader.get(key).unwrap().as_deref(), Some(key.as_slice()));
        }
    }

    #[test]
    fn bloom_budget_below_split_threshold_splits_across_flush_recovery_ingest_and_compact() {
        // 1 key -> 33,553,408 bytes (< META_BLOCK_SPLIT_THRESHOLD = 33,554,432),
        // 2 keys -> 67,106,816 bytes (> META_BLOCK_HARD_LIMIT = 67,104,768).
        let bits_per_key = 268_427_264u32;
        assert!(
            BloomFilter::projected_size(1, bits_per_key) < META_BLOCK_SPLIT_THRESHOLD
                && BloomFilter::projected_size(2, bits_per_key) > crate::sst::META_BLOCK_HARD_LIMIT
        );

        let dir = tempfile::tempdir().unwrap();
        let options = DbOptions {
            num_levels: 3,
            prefix_len: 1,
            bloom_bits_per_key: bits_per_key,
            optimize_filters_for_hits: true,
            l0_compaction_trigger: usize::MAX,
            ..Default::default()
        };

        let db = DB::open(options.clone(), dir.path()).unwrap();
        // Exercise bottommost prefix-only filter split (`bloom_bits_for_level(2) == 0`,
        // `prefix_bloom_bits == bits_per_key`).
        assert_eq!(db.ingest_sorted([(b"x", b"vx"), (b"y", b"vy")]).unwrap(), 2);
        db.put(b"a", b"va").unwrap();
        db.put(b"b", b"vb").unwrap();
        db.flush().unwrap();
        assert_eq!(db.get_property("num-files-at-level0").as_deref(), Some("2"));
        db.compact().unwrap();

        let sync = WriteOptions::default().with_durability(DurabilityMode::WalSync);
        db.put_with_options(&sync, b"c", b"vc").unwrap();
        db.put_with_options(&sync, b"d", b"vd").unwrap();
        db.simulate_crash();

        let reopened = DB::open(options, dir.path()).unwrap();
        for (k, v) in [
            (b"a", b"va"),
            (b"b", b"vb"),
            (b"c", b"vc"),
            (b"d", b"vd"),
            (b"x", b"vx"),
            (b"y", b"vy"),
        ] {
            assert_eq!(reopened.get(k).unwrap().as_deref(), Some(v.as_slice()));
        }
        reopened.close().unwrap();
    }

    #[test]
    fn flush_installs_prepared_readers_without_reopening_evicted_tables() {
        use crate::sst::table_reader::{AFTER_BLOCK_READ, PREPARE_FIRST_BLOCK_PIN_HOOK};

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default().with_max_open_files(0), dir.path()).unwrap();
        let pin_read = Arc::new(AtomicBool::new(false));
        let seen = pin_read.clone();
        db.flush_queue.on_next_build(move || {
            PREPARE_FIRST_BLOCK_PIN_HOOK.set(Some(Box::new(move || {
                AFTER_BLOCK_READ.set(Some(Box::new(move || {
                    seen.store(true, Ordering::Release);
                    AFTER_BLOCK_READ
                        .set(Some(Box::new(|| panic!("SST read after pin preparation"))));
                })));
            })));
        });
        db.put(b"key", b"value").unwrap();
        db.flush().unwrap();
        assert!(pin_read.load(Ordering::Acquire));
        assert_eq!(
            db.get(b"key").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
    }

    #[test]
    fn disabled_cache_skips_first_block_pin_io() {
        use crate::sst::table_reader::PREPARE_FIRST_BLOCK_PIN_HOOK;
        let probe_flush_pin_io = |options: DbOptions| -> bool {
            let dir = tempfile::tempdir().unwrap();
            let db = DB::open(options, dir.path()).unwrap();
            db.put(b"key", b"value").unwrap();
            let armed_on_worker = Arc::new(AtomicBool::new(false));
            let pin_io_ran = Arc::new(AtomicBool::new(false));
            let armed_clone = Arc::clone(&armed_on_worker);
            let pin_io_clone = Arc::clone(&pin_io_ran);
            db.flush_queue.on_next_build(move || {
                armed_clone.store(true, Ordering::SeqCst);
                PREPARE_FIRST_BLOCK_PIN_HOOK.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        pin_io_clone.store(true, Ordering::SeqCst);
                    }));
                });
            });
            db.flush().unwrap();
            assert!(
                armed_on_worker.load(Ordering::SeqCst),
                "flush hook must run on mmdb-flush worker"
            );
            pin_io_ran.load(Ordering::SeqCst)
        };

        assert!(
            probe_flush_pin_io(DbOptions::default()),
            "enabled cache control must exercise PREPARE_FIRST_BLOCK_PIN_HOOK on mmdb-flush"
        );
        for pool in [None, Some(Arc::new(crate::BlockCachePool::new(0)))] {
            assert!(
                !probe_flush_pin_io(DbOptions {
                    block_cache_capacity: 0,
                    block_cache: pool,
                    ..Default::default()
                }),
                "disabled cache read a block for pinning"
            );
        }
    }

    /// Regression: `drain_l0` looped on the full `pick_compaction`, so once L0
    /// was empty it ran level-size compactions inline — in the stop-trigger
    /// path while holding `write_queue`, stalling every writer.
    #[test]
    fn drain_l0_leaves_deeper_levels_to_background_workers() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions {
                l0_compaction_trigger: usize::MAX,
                l0_slowdown_trigger: usize::MAX,
                l0_stop_trigger: usize::MAX,
                max_bytes_for_level_base: 1,
                ..Default::default()
            },
            dir.path(),
        )
        .unwrap();
        {
            let (lock, cv) = &*db.read.compaction_notify;
            let _guard = lock.lock();
            db.compaction_shutdown.store(true, Ordering::Release);
            cv.notify_all();
        }
        for handle in db.compaction_handles.lock().drain(..) {
            handle.join().unwrap();
        }
        db.put(b"k", b"v").unwrap();
        db.flush().unwrap();

        db.drain_l0(L0Drain::Opportunistic).unwrap();
        let files_at = |level: usize| db.get_property(&format!("num-files-at-level{level}"));
        assert_eq!(files_at(0).as_deref(), Some("0"));
        assert_eq!(files_at(1).as_deref(), Some("1"));
        assert_eq!(
            files_at(2).as_deref(),
            Some("0"),
            "drain_l0 must not compact below L1"
        );
    }

    #[test]
    fn create_only_open_checks_current_under_directory_lock() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.put(b"key", b"value").unwrap();
        db.close().unwrap();
        let current = dir.path().join("CURRENT");
        let saved = dir.path().join("saved");
        fs::rename(&current, &saved).unwrap();
        // Model another opener finishing creation after our preflight.
        AFTER_DIRECTORY_LOCK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |_| fs::rename(saved, current).unwrap()));
        });
        let result = DB::open(
            DbOptions {
                error_if_exists: true,
                ..Default::default()
            },
            dir.path(),
        );
        assert_eq!(result.err().unwrap().kind(), ErrorKind::InvalidArgument);
        assert_eq!(
            DB::open_read_only(dir.path()).unwrap().get(b"key").unwrap(),
            Some(b"value".to_vec())
        );
    }

    /// Guard: the post-lock CURRENT check inspects the canonical directory
    /// selected at open even if a symlink in the caller's path retargets
    /// between preflight and lock acquisition.
    #[cfg(unix)]
    #[test]
    fn post_lock_current_check_uses_the_canonical_directory() {
        use std::os::unix::fs::symlink;

        let store = tempfile::tempdir().unwrap();
        let selected = tempfile::tempdir().unwrap();
        {
            let db = DB::open(DbOptions::default(), store.path()).unwrap();
            db.put(b"source", b"value").unwrap();
            db.close().unwrap();
        }
        let link_dir = tempfile::tempdir().unwrap();
        let link = link_dir.path().join("db");
        symlink(selected.path(), &link).unwrap();

        let store_path = store.path().to_path_buf();
        let hook_link = link.clone();
        AFTER_DIRECTORY_LOCK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |_| {
                fs::remove_file(&hook_link).unwrap();
                symlink(&store_path, &hook_link).unwrap();
            }));
        });

        let db = DB::open(DbOptions::default(), &link)
            .expect("the post-lock check must use the already-selected directory");
        db.put(b"selected", b"value").unwrap();
        db.close().unwrap();

        assert!(selected.path().join("CURRENT").is_file());
        let selected_db = DB::open_read_only(selected.path()).unwrap();
        assert_eq!(
            selected_db.get(b"selected").unwrap().as_deref(),
            Some(&b"value"[..])
        );
        selected_db.close().unwrap();
        let store_db = DB::open_read_only(store.path()).unwrap();
        assert_eq!(
            store_db.get(b"source").unwrap().as_deref(),
            Some(&b"value"[..])
        );
        assert_eq!(store_db.get(b"selected").unwrap(), None);
        store_db.close().unwrap();
        assert!(
            fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    /// Regression: open error paths closed the lock file without `LOCK_UN`.
    /// flock belongs to the open file description, so while another
    /// reference to it outlived the close, the failed open kept the lock and
    /// a same-process retry could not open the store.
    #[cfg(all(
        unix,
        any(
            target_vendor = "apple",
            target_os = "aix",
            target_os = "android",
            target_os = "cygwin",
            target_os = "dragonfly",
            target_os = "emscripten",
            target_os = "freebsd",
            target_os = "fuchsia",
            target_os = "haiku",
            target_os = "hurd",
            target_os = "illumos",
            target_os = "l4re",
            target_os = "linux",
            target_os = "netbsd",
            target_os = "nto",
            target_os = "openbsd",
            target_os = "qnx",
            target_os = "redox",
        )
    ))]
    #[test]
    fn failed_open_releases_the_directory_lock() {
        use std::cell::RefCell;
        use std::rc::Rc;

        let dir = tempfile::tempdir().unwrap();
        DB::open(DbOptions::default(), dir.path())
            .unwrap()
            .close()
            .unwrap();

        // A second reference to the lock's open file description, standing in
        // for a deferred final `fput` or a descriptor shared with a child.
        let shared: Rc<RefCell<Option<fs::File>>> = Rc::default();
        let slot = Rc::clone(&shared);
        AFTER_DIRECTORY_LOCK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |file: &fs::File| {
                *slot.borrow_mut() = Some(file.try_clone().unwrap());
            }));
        });
        FAIL_COMPACTION_SPAWN_AT.with(|f| f.set(Some(0)));
        let result = DB::open(DbOptions::default(), dir.path());
        FAIL_COMPACTION_SPAWN_AT.with(|f| f.set(None));
        assert!(result.is_err(), "the injected spawn failure must fail open");
        let shared_fd = shared.borrow_mut().take().expect("lock hook ran");

        let reopened = DB::open_read_only(dir.path());
        assert!(reopened.is_ok(), "{:?}", reopened.err());
        drop(shared_fd);
    }

    /// Regression: the background loops never re-checked `compaction_shutdown`,
    /// so `close()` joined workers only after every pending compaction ran.
    #[test]
    fn close_stops_background_compaction_after_the_current_job() {
        use std::sync::mpsc;

        use crate::options::{CompactionFilter, CompactionFilterDecision};

        struct BlockFirstCall {
            armed: AtomicBool,
            entered: Mutex<Option<mpsc::Sender<()>>>,
            release: Mutex<Option<mpsc::Receiver<Arc<DB>>>>,
            close_result: mpsc::Sender<ErrorKind>,
        }
        impl CompactionFilter for BlockFirstCall {
            fn filter(
                &self,
                _level: usize,
                _key: &[u8],
                _value: &[u8],
            ) -> CompactionFilterDecision {
                if self.armed.swap(false, Ordering::SeqCst) {
                    self.entered.lock().take().unwrap().send(()).unwrap();
                    let db = self.release.lock().take().unwrap().recv().unwrap();
                    self.close_result
                        .send(db.close().unwrap_err().kind())
                        .unwrap();
                }
                CompactionFilterDecision::Keep
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let stalled = DbOptions {
            l0_compaction_trigger: usize::MAX,
            l0_slowdown_trigger: usize::MAX,
            l0_stop_trigger: usize::MAX,
            ..Default::default()
        };
        {
            let db = DB::open(stalled.clone(), dir.path()).unwrap();
            for file in 0..3 {
                for i in 0..50 {
                    db.put(format!("k{file}_{i:03}").as_bytes(), &[b'v'; 100])
                        .unwrap();
                }
                db.flush().unwrap();
            }
            db.close().unwrap();
        }

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (close_result, callback_done) = mpsc::channel();
        let filter = Arc::new(BlockFirstCall {
            armed: AtomicBool::new(true),
            entered: Mutex::new(Some(entered_tx)),
            release: Mutex::new(Some(release_rx)),
            close_result,
        });
        // The inherited L0 backlog starts one job; the tiny level budget
        // leaves more jobs queued behind it.
        let db = Arc::new(
            DB::open(
                DbOptions {
                    l0_compaction_trigger: 1,
                    max_bytes_for_level_base: 1,
                    target_file_size_base: 1024,
                    compaction_filter: Some(filter),
                    ..stalled
                },
                dir.path(),
            )
            .unwrap(),
        );
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("first compaction job never reached the filter");
        let completed_before = db.read.stats.compactions_completed.load(Ordering::Relaxed);

        let closer = {
            let db = Arc::clone(&db);
            thread::spawn(move || db.close())
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while !db.compaction_shutdown.load(Ordering::Acquire) {
            assert!(Instant::now() < deadline, "close never requested shutdown");
            thread::sleep(Duration::from_millis(1));
        }
        let holds_close_guard = db.lock_file.try_lock().is_none();
        let second = {
            let db = db.clone();
            thread::spawn(move || db.close())
        };
        release_tx.send(db.clone()).unwrap();
        assert_eq!(
            callback_done.recv_timeout(Duration::from_secs(10)).unwrap(),
            ErrorKind::InvalidArgument
        );
        second.join().unwrap().unwrap();
        let reopened = DB::open_read_only(dir.path()).unwrap();
        closer.join().unwrap().unwrap();
        assert!(
            holds_close_guard,
            "a concurrent close could return before LOCK was released"
        );
        drop(reopened);

        assert_eq!(
            db.read.stats.compactions_completed.load(Ordering::Relaxed),
            completed_before + 1,
            "close must stop after the in-flight job"
        );
    }

    /// Regression: range iterators applied the lower bound entry by entry
    /// instead of seeking to it, so the first `next()` walked every memtable
    /// and L0 entry below the bound. Reading below the bound is observable
    /// here: the only block below it is unreadable.
    #[test]
    fn range_iterator_seeks_to_lower_bound() {
        use std::io::{Read, Seek, SeekFrom, Write};

        let dir = tempfile::tempdir().unwrap();
        let options = DbOptions {
            block_size: 256,
            pin_l0_first_block_and_warm_index: false,
            l0_compaction_trigger: usize::MAX,
            l0_slowdown_trigger: usize::MAX,
            l0_stop_trigger: usize::MAX,
            ..Default::default()
        };
        let sst = {
            let db = DB::open(options.clone(), dir.path()).unwrap();
            for i in 0..100 {
                db.put(format!("a{i:03}").as_bytes(), &[b'v'; 64]).unwrap();
            }
            db.flush().unwrap();
            let number = db.inner.lock().versions.current().level_files(0)[0]
                .meta
                .number;
            db.close().unwrap();
            dir.path().join(format!("{number:06}.sst"))
        };
        let first_block = {
            let reader = crate::sst::table_reader::TableReader::open(&sst).unwrap();
            let index = reader.cached_index_entries().unwrap();
            assert!(index.len() > 2, "expected several data blocks");
            index[0].handle
        };
        let crc_byte_offset = first_block.offset + first_block.size + 1;
        let mut f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&sst)
            .unwrap();
        f.seek(SeekFrom::Start(crc_byte_offset)).unwrap();
        let mut byte = [0u8; 1];
        f.read_exact(&mut byte).unwrap();
        f.seek(SeekFrom::Start(crc_byte_offset)).unwrap();
        f.write_all(&[byte[0].wrapping_add(1)]).unwrap();
        drop(f);

        let db = DB::open(options, dir.path()).unwrap();
        let mut iter = db
            .iter_with_range(&ReadOptions::default(), Some(b"a050"), None)
            .unwrap();
        assert_eq!(iter.next().map(|(k, _)| k), Some(b"a050".to_vec()));
        assert!(iter.error().is_none(), "{:?}", iter.error());
    }

    /// Regression: `Path::exists()` maps every stat error to `false`, so an
    /// unreadable `CURRENT` made open create a fresh store and delete every
    /// SST of the existing one as orphans.
    #[cfg(unix)]
    #[test]
    fn open_fails_when_current_cannot_be_inspected() {
        let dir = tempfile::tempdir().unwrap();
        {
            let db = DB::open(DbOptions::default(), dir.path()).unwrap();
            db.put(b"k", b"v").unwrap();
            db.flush().unwrap();
            db.close().unwrap();
        }
        let count_ssts = || {
            fs::read_dir(dir.path())
                .unwrap()
                .filter(|e| {
                    e.as_ref()
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .ends_with(".sst")
                })
                .count()
        };
        let ssts = count_ssts();
        assert!(ssts > 0);
        let current = dir.path().join("CURRENT");
        let saved = fs::read(&current).unwrap();
        fs::remove_file(&current).unwrap();
        // A self-referential symlink makes stat fail with ELOOP.
        std::os::unix::fs::symlink("CURRENT", &current).unwrap();

        let check_errors = || {
            for result in [
                DB::open(DbOptions::default(), dir.path()),
                DB::open(
                    DbOptions {
                        create_if_missing: false,
                        ..Default::default()
                    },
                    dir.path(),
                ),
                DB::open_read_only(dir.path()),
            ] {
                assert_eq!(result.err().unwrap().kind(), ErrorKind::Io);
            }
        };
        check_errors();
        fs::remove_file(&current).unwrap();
        fs::create_dir(&current).unwrap();
        check_errors();
        fs::remove_dir(&current).unwrap();
        assert_eq!(count_ssts(), ssts, "a failed open must not delete SSTs");

        fs::write(&current, saved).unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        assert_eq!(db.get(b"k").unwrap().as_deref(), Some(&b"v"[..]));
    }

    /// Regression: block-property collectors are user code running inside the
    /// unlocked flush. A panic there skipped every fail-stop arm, so a later
    /// flush advanced `log_number` past the frozen memtable's WAL and its
    /// acknowledged writes were lost after reopen.
    #[test]
    fn collector_panic_during_flush_fail_stops() {
        use crate::options::BlockPropertyCollector;

        struct PanicOnBoom;
        impl BlockPropertyCollector for PanicOnBoom {
            fn add(&mut self, key: &[u8]) {
                if key == b"boom" {
                    panic!("collector rejected boom");
                }
            }
            fn finish_block(&mut self) -> Vec<u8> {
                Vec::new()
            }
            fn name(&self) -> &str {
                "panic-on-boom"
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let options = DbOptions {
            block_property_collectors: vec![Arc::new(|| {
                Box::new(PanicOnBoom) as Box<dyn BlockPropertyCollector>
            })],
            ..Default::default()
        };
        {
            let db = DB::open(options, dir.path()).unwrap();
            db.put(b"a", b"1").unwrap();
            db.put(b"boom", b"2").unwrap();
            let flushed = catch_unwind(AssertUnwindSafe(|| db.flush()));
            let flush_error = match flushed {
                Ok(Err(error)) => error,
                Ok(Ok(())) => panic!("a collector panic must surface as a flush error"),
                Err(payload) => {
                    // `Box<dyn Any>` renders as `Any { .. }`, hiding the text
                    // this regression is about; downcast like the worker does.
                    let msg = if let Some(s) = payload.downcast_ref::<String>() {
                        s.clone()
                    } else if let Some(s) = payload.downcast_ref::<&str>() {
                        (*s).to_string()
                    } else {
                        "unknown panic payload".to_string()
                    };
                    panic!("flush escaped as a panic: {msg}");
                }
            };
            assert!(
                flush_error.message().contains("collector rejected boom"),
                "flush error must preserve the panic payload: {flush_error}"
            );
            assert!(db.put(b"c", b"3").is_err(), "engine must fail-stop");
            let fail_stop = db
                .read
                .fail_stop_error()
                .expect("a collector panic must latch a fail-stop error");
            assert!(
                fail_stop.message().contains("collector rejected boom"),
                "latched fail-stop must preserve the panic payload: {fail_stop}"
            );
        }
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        assert_eq!(db.get(b"a").unwrap().as_deref(), Some(&b"1"[..]));
        assert_eq!(db.get(b"boom").unwrap().as_deref(), Some(&b"2"[..]));
    }

    /// Regression: a flush can allocate its L0 file numbers and install
    /// them after an unlocked write. A sweep that rewrote L0 in between gave
    /// older data higher file numbers, so after reopen (L0 sorted by number)
    /// a point read returned the overwritten value.
    #[test]
    fn dead_key_sweep_defers_l0_while_flush_in_flight() {
        let dir = tempfile::tempdir().unwrap();
        let options = DbOptions {
            l0_compaction_trigger: usize::MAX,
            l0_slowdown_trigger: usize::MAX,
            l0_stop_trigger: usize::MAX,
            ..Default::default()
        };
        {
            let db = DB::open(options.clone(), dir.path()).unwrap();
            // This test drives the sweep step itself.
            {
                let (lock, cv) = &*db.read.compaction_notify;
                let _guard = lock.lock();
                db.compaction_shutdown.store(true, Ordering::Release);
                cv.notify_all();
            }
            for handle in db.compaction_handles.lock().drain(..) {
                handle.join().unwrap();
            }
            db.put(b"k", b"v1").unwrap();
            db.flush().unwrap();
            db.put(b"x", b"x").unwrap();
            db.flush().unwrap();
            db.put(b"k", b"v2").unwrap();

            let frozen = db.freeze_memtable().unwrap();
            let snapshots = Vec::new();
            let ctx = CompactionContext {
                db_path: &db.storage_path,
                table_cache: Some(&db.table_cache),
                dir_sync: &db.dir_sync,
                manifest_poisoned: &db.read.manifest_poisoned,
                options: &db.options,
                builds: &db.read.builds,
                rate_limiter: Some(&db.rate_limiter),
                stats: Some(&db.read.stats),
                active_snapshots: &snapshots,
            };
            {
                let outcome = db.level_rewrite().run(0, &ctx, false).unwrap();
                assert!(!outcome.swept, "L0 sweep must wait for the in-flight flush");
            }
            db.flush_context().flush(&frozen).unwrap();
            assert_eq!(db.get(b"k").unwrap().as_deref(), Some(&b"v2"[..]));
            db.close().unwrap();
        }
        let db = DB::open(options, dir.path()).unwrap();
        assert_eq!(db.get(b"k").unwrap().as_deref(), Some(&b"v2"[..]));
    }

    /// Regression: the explicit flush only woke a sweep already marked
    /// Pending. A pass that deferred L0 for this flush but had not yet called
    /// `finish` was still Running, so no wake was sent and the sweep then
    /// stayed Pending with nothing left to trigger it.
    #[test]
    fn flush_install_wakes_a_sweep_still_deferring_l0() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        stop_background_workers(&db);
        db.put(b"k", b"v").unwrap();
        let frozen = db.freeze_memtable().unwrap();
        // The pass has seen the in-flight flush and skipped L0.
        {
            let mut keys = db.dead_keys.write();
            keys.insert(b"k".to_vec());
            db.dead_key_sweep.mark_owed(b"k");
        }
        db.dead_key_sweep.queue();
        assert!(db.dead_key_sweep.try_start());
        *db.read.compaction_notify.0.lock() = false;

        db.flush_context().flush(&frozen).unwrap();
        db.dead_key_sweep.finish(true);

        assert!(db.dead_key_sweep.is_pending());
        assert!(
            *db.read.compaction_notify.0.lock(),
            "the deferred sweep must have a queued wake"
        );
    }

    /// A second worker can consume the flush notification while the sweep
    /// owner is still Running. The owner must retry after publishing Pending
    /// if the flush completed, or wait for the flush if it is still in flight.
    #[test]
    fn deferred_sweep_rechecks_flush_after_another_worker_consumes_its_wakeup() {
        use std::sync::mpsc;

        for flush_before_finish in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let db = DB::open(
                DbOptions {
                    max_background_compactions: 2,
                    l0_compaction_trigger: usize::MAX,
                    l0_slowdown_trigger: usize::MAX,
                    l0_stop_trigger: usize::MAX,
                    lazy_delete_compaction_threshold: 1,
                    ..Default::default()
                },
                dir.path(),
            )
            .unwrap();
            db.put(b"k", b"v").unwrap();
            let frozen = db.freeze_memtable().unwrap();
            let complete_flush = || {
                db.flush_context().flush(&frozen).unwrap();
            };
            let wait_for_passes = |count| {
                let deadline = Instant::now() + Duration::from_secs(10);
                while db.dead_key_sweep.completed_passes.load(Ordering::Acquire) < count {
                    if Instant::now() >= deadline {
                        return false;
                    }
                    thread::sleep(Duration::from_millis(1));
                }
                true
            };
            // Open unconditionally schedules a startup pass. Let it finish
            // before counting the two passes used by this interleaving.
            assert!(wait_for_passes(1), "startup compaction pass did not finish");

            let (entered_tx, entered_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            *db.dead_key_sweep.before_deferred_finish.lock() = Some(Box::new(move || {
                entered_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            }));
            db.lazy_delete(b"k");
            entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();

            if flush_before_finish {
                complete_flush();
                // Worker A is parked before finish; only worker B can complete
                // this pass, consuming the notification without starting a sweep.
                let consumed = wait_for_passes(2);
                let wake_queued = *db.read.compaction_notify.0.lock();
                release_tx.send(()).unwrap();
                assert!(consumed, "second worker did not consume the notification");
                assert!(!wake_queued, "notification was not consumed before finish");
            } else {
                release_tx.send(()).unwrap();
                assert!(wait_for_passes(2), "sweep did not defer the pending flush");
                assert!(db.dead_key_sweep.is_pending());
                assert_eq!(db.get(b"k").unwrap().as_deref(), Some(&b"v"[..]));
                complete_flush();
            }

            assert!(wait_for_passes(3), "deferred sweep did not complete");
            assert_eq!(
                db.get(b"k").unwrap(),
                None,
                "cleanup lost its wakeup (flush_before_finish={flush_before_finish})"
            );
            db.close().unwrap();
        }
    }

    /// Regression: `prune_settled_dead_keys`'s absence probe is an unlocked
    /// scan, so a concurrent write can commit a new version of a key
    /// between "observed absent" and "registration removed". Deterministically
    /// land a write to a registered dead key inside exactly that window (via
    /// `PRUNE_SETTLED_RACE_HOOK`, which fires once the probe has already
    /// decided the key is settled) and confirm the registration survives —
    /// so a later compaction still enforces the documented "reused while
    /// still registered" contract instead of the race silently exempting
    /// the rewrite from ever being checked again.
    #[test]
    fn prune_settled_dead_keys_reverifies_under_write_queue_before_removing() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());

        // Registered while genuinely absent (never written), so the probe's
        // very first pass finds it settled.
        db.lazy_delete(b"race_key");
        assert_eq!(db.dead_key_count(), 1);

        let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
        let (written_tx, written_rx) = std::sync::mpsc::channel::<()>();

        // Arm the hook: it fires once, exactly between the probe (which will
        // have already decided "race_key" is settled) and the
        // re-verify-and-remove step. It wakes the writer below and then
        // blocks until that write has fully committed, deterministically
        // placing the concurrent rewrite inside the race window under test.
        PRUNE_SETTLED_RACE_HOOK.with(|h| {
            *h.borrow_mut() = Some(Box::new(move || {
                started_tx.send(()).unwrap();
                written_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            }));
        });

        thread::scope(|scope| {
            let writer_db = &db;
            scope.spawn(move || {
                started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                writer_db
                    .put(b"race_key", b"rewritten-while-active")
                    .unwrap();
                written_tx.send(()).unwrap();
            });

            db.prune_settled_dead_keys(None, None, None);
        });

        assert_eq!(
            db.dead_key_count(),
            1,
            "a write racing the absence probe must keep the registration active"
        );
        assert_eq!(
            db.get(b"race_key").unwrap(),
            Some(b"rewritten-while-active".to_vec()),
            "the concurrent write itself must not be lost"
        );

        // Per the documented contract, a value written while its
        // registration was still active is removed by a later compaction.
        // `compact()` only rewrites SST files, so flush the memtable first.
        db.flush().unwrap();
        db.compact().unwrap();
        assert_eq!(
            db.get(b"race_key").unwrap(),
            None,
            "a later compaction must still remove a value written while lazy \
             deletion was active"
        );
        assert_eq!(db.dead_key_count(), 0);
    }

    /// Regression: the re-verify phase must not hold `write_queue` across
    /// every settled key. Each re-verify is a real lookup (memtables + every
    /// L0 file + one file per lower level), so a single critical section over
    /// an uncapped settled list — which explicit `compact`/`compact_range`
    /// produce — blocks every writer for that whole scan. Assert the locked
    /// phase is chunked, and that chunking did not weaken the removal
    /// contract for keys that stayed absent.
    #[test]
    fn prune_settled_dead_keys_chunks_the_write_queue_barrier() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());

        // Enough settled keys to require several chunks.
        let count = DEAD_KEY_RECONFIRM_CHUNK * 4 + 7;
        for i in 0..count {
            db.lazy_delete(format!("gone{i:06}").as_bytes());
        }
        assert_eq!(db.dead_key_count(), count);

        PRUNE_SETTLED_LOCK_COUNT.with(|c| c.set(0));
        db.prune_settled_dead_keys(None, None, None);
        let locks = PRUNE_SETTLED_LOCK_COUNT.with(|c| c.get());

        let expected = count.div_ceil(DEAD_KEY_RECONFIRM_CHUNK);
        assert_eq!(
            locks, expected,
            "re-verify must take write_queue once per chunk of \
             {DEAD_KEY_RECONFIRM_CHUNK}, not once for all {count} keys"
        );
        assert!(
            locks > 1,
            "a single acquisition would hold the writer barrier across every key"
        );
        assert_eq!(
            db.dead_key_count(),
            0,
            "every still-absent registration must still be pruned"
        );
    }

    /// Regression: the settled-key absence probe must not materialize the
    /// value it is only checking for existence. The `Vec<u8>` projection used
    /// to copy each visible value into a fresh allocation, so a single wide
    /// registration made every flush/compaction-driven prune allocate its
    /// full size. `contains_key_with_options` projects `usize` instead.
    #[test]
    fn prune_settled_dead_keys_checks_existence_without_copying_values() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        let wide = vec![0xabu8; 1 << 20];
        // A visible wide value that must be retained, and a matched wide
        // value that is present but never registered: the probe must not copy
        // either one into a fresh allocation.
        db.put(b"wide_visible", &wide).unwrap();
        db.put(b"wide_control", &wide).unwrap();
        db.lazy_delete(b"settled_gone");
        // Prime the read path before measuring the probe itself.
        assert!(db.contains_key(b"wide_visible").unwrap());
        assert!(db.contains_key(b"wide_control").unwrap());

        // Matched unregistered control: the same prune scans one absent
        // registration (`settled_gone`) while the wide, unregistered
        // `wide_control` value sits in the store untouched.
        let ((), control_alloc) =
            crate::test_alloc::count_allocated(|| db.prune_settled_dead_keys(None, None, None));
        assert_eq!(db.dead_key_count(), 0);
        assert!(db.contains_key(b"wide_control").unwrap());

        // Register the visible key alongside the absent one so the measured
        // probe has two candidates: a wrong-key removal would leave the same
        // count of one and only the membership assertions below distinguish it.
        db.lazy_delete(b"wide_visible");
        db.lazy_delete(b"settled_gone");
        let ((), probe_alloc) =
            crate::test_alloc::count_allocated(|| db.prune_settled_dead_keys(None, None, None));
        assert!(
            control_alloc < 64 * 1024,
            "control allocated {control_alloc} bytes"
        );
        assert!(
            probe_alloc < 64 * 1024,
            "probe allocated {probe_alloc} bytes"
        );
        assert!(
            probe_alloc < control_alloc + 64 * 1024,
            "existence probe allocated {probe_alloc} bytes against a \
             {control_alloc}-byte matched control; a visible value was copied"
        );
        // Registry membership, not just the count: the visible key's
        // registration must survive and the settled one must be gone.
        let registry = db.dead_keys.read();
        assert!(registry.contains(b"wide_visible".as_slice()));
        assert!(!registry.contains(b"settled_gone".as_slice()));
        drop(registry);
        assert_eq!(
            db.dead_key_count(),
            1,
            "the visible registration must be retained and the settled one removed"
        );
        assert!(db.contains_key(b"wide_visible").unwrap());
        assert!(!db.contains_key(b"settled_gone").unwrap());
    }

    /// Regression: the chunked write-barrier re-confirmation must also only
    /// test existence. Land a wide rewrite in the probe/re-confirm window via
    /// `PRUNE_SETTLED_RACE_HOOK` and assert the registration survives without
    /// a value-sized allocation.
    #[test]
    fn prune_settled_dead_keys_reconfirms_without_copying_rewritten_value() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        let wide = vec![0xcdu8; 1 << 20];
        db.lazy_delete(b"race_wide");
        assert_eq!(db.dead_key_count(), 1);

        let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
        let (written_tx, written_rx) = std::sync::mpsc::channel::<()>();
        PRUNE_SETTLED_RACE_HOOK.with(|h| {
            *h.borrow_mut() = Some(Box::new(move || {
                started_tx.send(()).unwrap();
                written_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            }));
        });

        // Spawn the writer before counting so thread creation is not measured;
        // the wide value lives in the active memtable, so the only value-sized
        // work left is the existence projection itself.
        let rewritten = wide.clone();
        thread::scope(|scope| {
            let writer_db = &db;
            let writer = scope.spawn(move || {
                started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                writer_db.put(b"race_wide", &rewritten).unwrap();
                written_tx.send(()).unwrap();
            });
            let ((), reconfirm_alloc) =
                crate::test_alloc::count_allocated(|| db.prune_settled_dead_keys(None, None, None));
            assert!(
                reconfirm_alloc < 64 * 1024,
                "re-confirmation allocated {reconfirm_alloc} bytes; the rewritten value was copied"
            );
            writer.join().unwrap();
        });

        assert_eq!(
            db.dead_key_count(),
            1,
            "a value rewritten inside the probe window must keep its registration"
        );
        assert_eq!(
            db.get(b"race_wide").unwrap().as_deref(),
            Some(wide.as_slice())
        );
        // A later compaction still applies the active registration.
        db.flush().unwrap();
        db.compact().unwrap();
        assert_eq!(db.get(b"race_wide").unwrap(), None);
        assert_eq!(db.dead_key_count(), 0);
    }

    #[test]
    fn impossible_worker_count_fails_before_database_creation() {
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions {
            max_background_compactions: usize::MAX,
            ..Default::default()
        };
        let result = DB::open(opts.clone(), dir.path());
        assert_eq!(result.err().unwrap().kind(), ErrorKind::InvalidArgument);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
        open_test_db(dir.path()).close().unwrap();
        DB::open_read_only_with_options(opts, dir.path()).unwrap();
    }

    /// Regression: if a later worker's spawn fails during `DB::open`, the
    /// workers spawned before it must not be left running forever. Force
    /// worker 2 (of 5) to fail via `FAIL_COMPACTION_SPAWN_AT` and confirm
    /// every worker — including workers 0 and 1, which `DB::open` must
    /// signal and join before returning the error — actually exits, via
    /// `Arc::strong_count` on the shared shutdown flag dropping back to
    /// just this test's own reference.
    #[test]
    fn db_open_partial_compaction_spawn_failure_joins_prior_workers() {
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions {
            create_if_missing: true,
            max_background_compactions: 5,
            ..Default::default()
        };

        FAIL_COMPACTION_SPAWN_AT.with(|f| f.set(Some(2)));
        let result = DB::open(opts, dir.path());
        FAIL_COMPACTION_SPAWN_AT.with(|f| f.set(None));

        assert!(
            result.is_err(),
            "the injected spawn failure must propagate from DB::open"
        );

        let shutdown_flag = LAST_COMPACTION_SHUTDOWN_FLAG
            .with(|sink| sink.borrow_mut().take())
            .expect("DB::open must deposit its compaction_shutdown flag");

        // Workers 0 and 1 must already be joined by the time `DB::open`
        // returns; worker 2's real (detached) thread only needs to notice
        // the same shutdown signal and exit, which the poll below allows a
        // short bounded time for.
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let count = Arc::strong_count(&shutdown_flag);
            if count == 1 {
                break;
            }
            assert!(
                Instant::now() <= deadline,
                "compaction workers spawned before the injected failure were \
                 not joined/exited (Arc::strong_count = {count})"
            );
            thread::sleep(Duration::from_millis(5));
        }
    }

    /// L0 first-block reads run outside the DB mutex in the flush worker.
    #[test]
    fn flush_first_block_pin_read_does_not_hold_inner_lock() {
        use crate::sst::table_reader::PREPARE_FIRST_BLOCK_PIN_HOOK;

        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.put(b"k1", &[b'x'; 4096]).unwrap();

        thread::scope(|scope| {
            let db_ref = &db;
            let (reached_tx, reached_rx) = std::sync::mpsc::channel::<()>();
            let (checked_tx, checked_rx) = std::sync::mpsc::channel::<bool>();

            // Arm the worker's thread-local reader hook before it begins the build.
            db.flush_queue.on_next_build(move || {
                PREPARE_FIRST_BLOCK_PIN_HOOK.with(|h| {
                    *h.borrow_mut() = Some(Box::new(move || {
                        reached_tx.send(()).unwrap();
                        let acquired = checked_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                        assert!(
                            acquired,
                            "a direct try_lock on `inner` failed while the first-block \
                         pin read was in flight — the lock must not be held during \
                         that I/O"
                        );
                    }));
                })
            });

            scope.spawn(move || {
                reached_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                // A direct try_lock on `inner` — bypassing the
                // write-queue/group-commit protocol entirely (so it is not
                // confounded by group-commit's own, unrelated, "queued
                // writers wait for the current leader" serialization) —
                // must succeed immediately: nothing, including this
                // flush, may be holding `inner` while the first-block pin
                // read is in flight.
                let acquired = db_ref.inner.try_lock().is_some();
                let _ = checked_tx.send(acquired);
            });

            db.flush().unwrap();
        });
    }

    fn open_test_db(dir: &Path) -> DB {
        let opts = DbOptions {
            create_if_missing: true,
            ..Default::default()
        };
        DB::open(opts, dir).unwrap()
    }

    fn open_test_db_small_memtable(dir: &Path) -> DB {
        let opts = DbOptions {
            create_if_missing: true,
            write_buffer_size: 1024,
            ..Default::default()
        };
        DB::open(opts, dir).unwrap()
    }

    #[test]
    fn test_open_create() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        assert!(db.path().exists());
        assert!(dir.path().join("CURRENT").exists());
    }

    #[test]
    fn test_open_create_if_missing_false_rejects_empty_dir() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        assert!(path.exists());
        assert!(!path.join("CURRENT").exists());

        let err = match DB::open(
            DbOptions {
                create_if_missing: false,
                ..Default::default()
            },
            path,
        ) {
            Ok(_) => panic!("empty dir must not create a DB when create_if_missing is false"),
            Err(e) => e,
        };
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
        assert!(
            !path.join("CURRENT").exists(),
            "must not create CURRENT when create_if_missing is false"
        );
        assert!(
            !path.join("LOCK").exists(),
            "must not create LOCK when open fails before initialization"
        );
        assert!(
            std::fs::read_dir(path).unwrap().next().is_none(),
            "empty dir must stay without DB files"
        );
    }

    #[test]
    fn test_put_get() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.put(b"hello", b"world").unwrap();
        assert_eq!(db.get(b"hello").unwrap(), Some(b"world".to_vec()));
        assert_eq!(db.get(b"nonexistent").unwrap(), None);
    }

    #[test]
    fn test_delete() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.put(b"key", b"value").unwrap();
        assert_eq!(db.get(b"key").unwrap(), Some(b"value".to_vec()));
        db.delete(b"key").unwrap();
        assert_eq!(db.get(b"key").unwrap(), None);
    }

    #[test]
    fn test_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.put(b"key", b"v1").unwrap();
        db.put(b"key", b"v2").unwrap();
        assert_eq!(db.get(b"key").unwrap(), Some(b"v2".to_vec()));
    }

    #[test]
    fn test_write_batch() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        let mut batch = WriteBatch::new();
        batch.put(b"k1", b"v1");
        batch.put(b"k2", b"v2");
        batch.delete(b"k3");
        db.write(batch).unwrap();
        assert_eq!(db.get(b"k1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(db.get(b"k2").unwrap(), Some(b"v2".to_vec()));
    }

    #[test]
    fn test_snapshot_read() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.put(b"key", b"v1").unwrap();
        let snap = db.snapshot();
        db.put(b"key", b"v2").unwrap();
        assert_eq!(db.get(b"key").unwrap(), Some(b"v2".to_vec()));
        let opts = ReadOptions {
            snapshot: Some((&snap).into()),
            ..Default::default()
        };
        assert_eq!(
            db.get_with_options(&opts, b"key").unwrap(),
            Some(b"v1".to_vec())
        );
    }

    #[test]
    fn test_close() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.put(b"key", b"val").unwrap();
        db.close().unwrap();
        assert!(db.put(b"key2", b"val2").is_err());
    }

    #[test]
    fn test_close_releases_resources_before_drop() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.put(b"key", b"val").unwrap();
        db.close().unwrap();

        assert!(db.compaction_shutdown.load(Ordering::Acquire));
        assert!(db.compaction_handles.lock().is_empty());
        assert!(db.lock_file.lock().is_none());

        let reopened = open_test_db(dir.path());
        assert_eq!(reopened.get(b"key").unwrap(), Some(b"val".to_vec()));
    }

    #[test]
    fn close_releases_file_handles_and_preserves_properties_and_iterators() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.put(b"key", b"value").unwrap();
        db.flush().unwrap();
        let reader = Arc::downgrade(&db.inner.lock().versions.current().level_files(0)[0].reader);
        let names = [
            "total-sst-size",
            "num-files-at-level0",
            "compaction-pending",
        ];
        let properties = names.map(|name| db.get_property(name));
        let mut iter = db.iter().unwrap();
        db.close().unwrap();
        assert_eq!(names.map(|name| db.get_property(name)), properties);
        assert!(db.inner.lock().wal_writer.is_none());
        assert!(
            db.inner
                .lock()
                .versions
                .manifest_sync_handle()
                .lock()
                .is_none()
        );
        assert_eq!(iter.next(), Some((b"key".to_vec(), b"value".to_vec())));
        drop(iter);
        assert!(reader.upgrade().is_none());
    }

    #[test]
    fn test_close_reports_existing_background_error() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.set_bg_error("simulated auto-flush failure".to_string());

        let err = db.close().unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Background);
        assert_eq!(err.message(), "simulated auto-flush failure");
        assert!(db.compaction_handles.lock().is_empty());
        assert!(db.lock_file.lock().is_none());
    }

    #[test]
    fn test_close_waits_out_concurrent_auto_flush() {
        // Proves close cannot release LOCK while a group-commit leader is still
        // mid auto-flush: after close returns, a reopen must succeed without
        // "already locked", and previously acknowledged keys must survive.
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(open_test_db_small_memtable(dir.path()));
        let stop = Arc::new(AtomicBool::new(false));
        let mut writers = Vec::new();
        for t in 0..4u8 {
            let db = Arc::clone(&db);
            let stop = Arc::clone(&stop);
            writers.push(thread::spawn(move || {
                let mut i = 0u32;
                while !stop.load(Ordering::Relaxed) {
                    let key = format!("t{t}-{:06}", i);
                    let val = vec![b'v'; 64];
                    if db.put(key.as_bytes(), &val).is_err() {
                        break;
                    }
                    i = i.wrapping_add(1);
                }
            }));
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while db.get_property("stats.flushes_completed").as_deref() == Some("0") {
            assert!(
                Instant::now() < deadline,
                "writers never triggered an auto-flush before close"
            );
            thread::sleep(Duration::from_millis(2));
        }
        db.close().expect("close during auto-flush");
        stop.store(true, Ordering::Relaxed);
        for h in writers {
            h.join().unwrap();
        }
        assert!(db.lock_file.lock().is_none());
        let reopened = open_test_db(dir.path());
        // At least some writer progress must have been durable through the
        // close barrier (empty DB would mean writers never landed, which makes
        // the race test uninteresting).
        let mut it = reopened.iter().unwrap();
        assert!(
            it.next().is_some(),
            "expected durable keys after concurrent close"
        );
    }

    /// A parked auto-flush lets the writer return while close waits for durability.
    #[test]
    fn close_waits_for_flush_after_the_writer_returns() {
        use crate::options::BlockPropertyCollector;

        struct FlushGate {
            entered: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
            release: Arc<Mutex<Option<std::sync::mpsc::Receiver<()>>>>,
        }
        impl BlockPropertyCollector for FlushGate {
            fn add(&mut self, key: &[u8]) {
                if key != b"gate" {
                    return;
                }
                let Some(release) = self.release.lock().take() else {
                    return;
                };
                if let Some(entered) = self.entered.lock().take() {
                    let _ = entered.send(());
                }
                let _ = release.recv_timeout(Duration::from_secs(10));
            }
            fn finish_block(&mut self) -> Vec<u8> {
                Vec::new()
            }
            fn name(&self) -> &str {
                "close-flush-gate"
            }
        }

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let entered = Arc::new(Mutex::new(Some(entered_tx)));
        let release = Arc::new(Mutex::new(Some(release_rx)));
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            DB::open(
                DbOptions {
                    create_if_missing: true,
                    write_buffer_size: 1024,
                    block_property_collectors: vec![Arc::new({
                        let entered = Arc::clone(&entered);
                        let release = Arc::clone(&release);
                        move || {
                            Box::new(FlushGate {
                                entered: Arc::clone(&entered),
                                release: Arc::clone(&release),
                            }) as Box<dyn BlockPropertyCollector>
                        }
                    })],
                    ..Default::default()
                },
                dir.path(),
            )
            .unwrap(),
        );
        stop_background_workers(&db);

        let writer = Arc::clone(&db);
        let (put_tx, put_rx) = std::sync::mpsc::channel();
        let put = thread::spawn(move || {
            writer.put(b"gate", &[b'v'; 2048]).unwrap();
            put_tx.send(()).unwrap();
        });
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("flush worker did not enter collector");
        put_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("WAL writer stalled behind SST build");
        let close_done = Arc::new(AtomicBool::new(false));
        let close_flag = Arc::clone(&close_done);
        let closing = Arc::clone(&db);
        let close = thread::spawn(move || {
            closing.close().unwrap();
            close_flag.store(true, Ordering::Release);
        });
        thread::sleep(Duration::from_millis(200));
        assert!(
            !close_done.load(Ordering::Acquire),
            "close returned while auto-flush still held the group-commit leader"
        );

        release_tx.send(()).unwrap();
        put.join().unwrap();
        close.join().unwrap();
        assert!(close_done.load(Ordering::Acquire));
        assert!(db.lock_file.lock().is_none());

        let reopened = open_test_db(dir.path());
        assert_eq!(
            reopened.get(b"gate").unwrap().as_deref(),
            Some([b'v'; 2048].as_slice())
        );
    }

    #[test]
    fn test_close_serializes_with_compact_range() {
        // compact_range holds a maintenance guard for its whole call. Inside
        // flush_generation's freeze/submit handoff it acquires `write_queue`
        // briefly to claim write leadership, drops that guard before
        // submit_active, and releases write leadership before flush_queue.wait
        // and the range install. It reacquires `write_queue` per chunk in the
        // final settled-dead-key pruning pass, never across the range install.
        // close() serializes through `maintenance.closing`: it waits for this
        // guard to drop before detaching LOCK. A later compact_range is
        // rejected at entry by check_writable (lifecycle is no longer OPEN)
        // before it even reaches begin_maintenance. The run must never detach
        // LOCK while an install is still in flight.
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions {
            create_if_missing: true,
            write_buffer_size: 256,
            ..Default::default()
        };
        let db = Arc::new(DB::open(opts, dir.path()).unwrap());
        // Keep background out of the way so the range job does the install.
        stop_background_workers(&db);
        for i in 0..40u32 {
            let k = format!("cr{:04}", i);
            db.put(k.as_bytes(), &[b'v'; 32]).unwrap();
            if i % 5 == 4 {
                db.flush().unwrap();
            }
        }
        let stop = Arc::new(AtomicBool::new(false));
        let progressed = Arc::new(AtomicBool::new(false));
        let mut workers = Vec::new();
        for t in 0..3u8 {
            let db = Arc::clone(&db);
            let stop = Arc::clone(&stop);
            let progressed = Arc::clone(&progressed);
            workers.push(thread::spawn(move || {
                let mut i = 0u32;
                while !stop.load(Ordering::Relaxed) {
                    let begin = format!("cr{:04}", (i * 3) % 40);
                    let end = format!("cr{:04}", ((i * 3) + 8).min(40));
                    let _ = db.compact_range(Some(begin.as_bytes()), Some(end.as_bytes()));
                    let key = format!("w{t}-{:05}", i);
                    let _ = db.put(key.as_bytes(), b"x");
                    progressed.store(true, Ordering::Release);
                    i = i.wrapping_add(1);
                }
            }));
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while !progressed.load(Ordering::Acquire) {
            assert!(
                Instant::now() < deadline,
                "workers never completed a compact_range iteration before close"
            );
            thread::sleep(Duration::from_millis(2));
        }
        db.close().expect("close during compact_range");
        stop.store(true, Ordering::Relaxed);
        for h in workers {
            h.join().unwrap();
        }
        assert!(db.lock_file.lock().is_none());
        // Reopen must not hit "already locked" from a post-close installer.
        let reopened = DB::open(
            DbOptions {
                create_if_missing: false,
                ..Default::default()
            },
            dir.path(),
        )
        .expect("reopen after concurrent compact_range close");
        assert_eq!(
            reopened.get(b"cr0000").unwrap(),
            Some(vec![b'v'; 32]),
            "pre-close data must remain readable"
        );
    }

    struct GateFilter {
        entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
        release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl CompactionFilter for GateFilter {
        fn filter(&self, _level: usize, _key: &[u8], _value: &[u8]) -> CompactionFilterDecision {
            // Park only the first invocation: report entry, then wait for release.
            if let Some(release) = self.release.lock().take() {
                if let Some(entered) = self.entered.lock().take() {
                    let _ = entered.send(());
                }
                let _ = release.recv_timeout(Duration::from_secs(10));
            }
            CompactionFilterDecision::Keep
        }

        fn is_noop(&self) -> bool {
            false
        }
    }

    #[test]
    fn sweep_revisits_deeper_levels_after_waiting_for_l0_claim() {
        use std::sync::mpsc;

        let dir = tempfile::tempdir().unwrap();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let options = lazy_delete_sweep_options()
            .with_num_levels(2)
            .with_compaction_filter(Some(Arc::new(GateFilter {
                entered: Mutex::new(Some(entered_tx)),
                release: Mutex::new(Some(release_rx)),
            })));
        let db = Arc::new(DB::open(options, dir.path()).unwrap());
        db.put(b"key", b"value").unwrap();
        db.flush_generation().unwrap();
        let worker_db = Arc::clone(&db);
        let worker = thread::spawn(move || worker_db.drain_l0(L0Drain::WaitForClaims).unwrap());
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let baseline = db.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db.lazy_delete(b"key");
        wait_for_compaction_worker(|| db.compacting_files.waiters.load(Ordering::Acquire) > 0);
        release_tx.send(()).unwrap();
        worker.join().unwrap();
        wait_for_sweep_idle(&db, baseline);
        assert_eq!(db.get(b"key").unwrap(), None);
    }

    #[test]
    fn compact_waits_for_inflight_compaction_and_removes_dead_keys() {
        use std::sync::mpsc;

        let dir = tempfile::tempdir().unwrap();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let options = DbOptions::default()
            .with_num_levels(2)
            .with_l0_compaction_trigger(2)
            .with_compaction_filter(Some(Arc::new(GateFilter {
                entered: Mutex::new(Some(entered_tx)),
                release: Mutex::new(Some(release_rx)),
            })));
        let db = Arc::new(DB::open(options, dir.path()).unwrap());

        // Install two L0 generations without running an opportunistic
        // foreground drain. The background merge parks on its first row.
        for start in [0u32, 10] {
            for i in start..start + 10 {
                db.put(&i.to_be_bytes(), &[i as u8; 64]).unwrap();
            }
            db.flush_generation().unwrap();
        }
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("background compaction never reached the filter");

        // The merge already passed the registration check for key 0.
        // Explicit compaction must wait and then rewrite the result.
        db.lazy_delete(&0u32.to_be_bytes());
        let (done_tx, done_rx) = mpsc::channel();
        let compacting_db = Arc::clone(&db);
        let compact = thread::spawn(move || {
            done_tx
                .send(compacting_db.compact_range(None, None))
                .unwrap();
        });
        wait_for_compaction_worker(|| db.compacting_files.waiters.load(Ordering::Acquire) == 1);
        release_tx.send(()).unwrap();
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        compact.join().unwrap();

        assert_eq!(db.get(&0u32.to_be_bytes()).unwrap(), None);
        for i in 1u32..20 {
            assert_eq!(db.get(&i.to_be_bytes()).unwrap(), Some(vec![i as u8; 64]));
        }
    }

    #[test]
    fn l0_stop_trigger_waits_while_compaction_holds_l0_claim() {
        // A compaction filter parks the in-flight L0 merge. The stop trigger
        // must not admit another write until that claim drops; otherwise
        // flushes keep adding L0 files for the whole compaction.
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            DB::open(
                DbOptions {
                    create_if_missing: true,
                    write_buffer_size: 256,
                    l0_compaction_trigger: 1,
                    l0_slowdown_trigger: 1,
                    l0_stop_trigger: 1,
                    compaction_filter: Some(Arc::new(GateFilter {
                        entered: Mutex::new(Some(entered_tx)),
                        release: Mutex::new(Some(release_rx)),
                    })),
                    ..Default::default()
                },
                dir.path(),
            )
            .unwrap(),
        );

        // no_slowdown fails fast once L0 hits the trigger, so setup cannot
        // block inside the stop-trigger drain while the filter is parked.
        let setup = WriteOptions {
            no_slowdown: true,
            ..Default::default()
        };
        for i in 0u32..16 {
            let _ = db.put_with_options(&setup, &i.to_be_bytes(), &[b'x'; 64]);
        }
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("background compaction never reached the filter");
        assert!(
            db.l0_file_count.load(Ordering::Relaxed) >= 1,
            "stop trigger must observe the claimed L0 file"
        );

        let writer = Arc::clone(&db);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let handle = thread::spawn(move || {
            done_tx.send(writer.put(b"stop-key", b"v")).unwrap();
        });
        wait_for_compaction_worker(|| db.compacting_files.waiters.load(Ordering::Acquire) == 1);
        release_tx.send(()).unwrap();
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        handle.join().unwrap();
        assert_eq!(
            db.get(b"stop-key").unwrap().as_deref(),
            Some(b"v".as_slice())
        );
    }

    #[test]
    fn snapshot_during_compaction_filter_keeps_removed_value() {
        // The filter parks, a snapshot is registered, then the filter removes
        // the key. Install must discard that output so the snapshot still
        // sees the pre-filter value.
        struct RemoveAfterGate {
            target: Vec<u8>,
            entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
            release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
        }
        impl CompactionFilter for RemoveAfterGate {
            fn filter(&self, _: usize, key: &[u8], _: &[u8]) -> CompactionFilterDecision {
                if key != self.target.as_slice() {
                    return CompactionFilterDecision::Keep;
                }
                if let Some(release) = self.release.lock().take() {
                    if let Some(entered) = self.entered.lock().take() {
                        let _ = entered.send(());
                    }
                    let _ = release.recv_timeout(Duration::from_secs(10));
                }
                CompactionFilterDecision::Remove
            }
            fn is_noop(&self) -> bool {
                false
            }
        }

        let target = 0u32.to_be_bytes();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            DB::open(
                DbOptions {
                    create_if_missing: true,
                    write_buffer_size: 256,
                    l0_compaction_trigger: 1,
                    compaction_filter: Some(Arc::new(RemoveAfterGate {
                        target: target.to_vec(),
                        entered: Mutex::new(Some(entered_tx)),
                        release: Mutex::new(Some(release_rx)),
                    })),
                    ..Default::default()
                },
                dir.path(),
            )
            .unwrap(),
        );

        db.put(&target, b"visible").unwrap();
        for i in 1u32..8 {
            db.put(&i.to_be_bytes(), &[b'x'; 64]).unwrap();
        }
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("background compaction never reached the filter");

        let snap = db.snapshot();
        assert_eq!(
            db.get_with_options(&snap.read_options(), &target)
                .unwrap()
                .as_deref(),
            Some(b"visible".as_slice())
        );

        let compacting = Arc::clone(&db);
        let compact = thread::spawn(move || compacting.compact());
        thread::sleep(Duration::from_millis(50));
        release_tx.send(()).unwrap();
        compact.join().unwrap().unwrap();

        assert_eq!(
            db.get_with_options(&snap.read_options(), &target)
                .unwrap()
                .as_deref(),
            Some(b"visible".as_slice()),
            "snapshot taken during compaction must still see the pre-filter value"
        );
    }

    #[test]
    fn test_close_serializes_with_l0_stop_drain() {
        // Stop-trigger drain ran before becoming group leader and was outside
        // the close barrier. Race writers intoL0 stop while closing.
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions {
            create_if_missing: true,
            write_buffer_size: 128,
            l0_compaction_trigger: 2,
            l0_slowdown_trigger: 2,
            l0_stop_trigger: 3,
            ..Default::default()
        };
        let db = Arc::new(DB::open(opts, dir.path()).unwrap());
        // Only the writers' inline stop-trigger drains may relieve L0.
        stop_background_workers(&db);
        let stop = Arc::new(AtomicBool::new(false));
        let mut writers = Vec::new();
        for t in 0..4u8 {
            let db = Arc::clone(&db);
            let stop = Arc::clone(&stop);
            writers.push(thread::spawn(move || {
                let mut i = 0u32;
                while !stop.load(Ordering::Relaxed) {
                    let key = format!("st{t}-{:06}", i);
                    if db.put(key.as_bytes(), &[b'x'; 64]).is_err() {
                        break;
                    }
                    i = i.wrapping_add(1);
                }
            }));
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while db.get_property("stats.compactions_completed").as_deref() == Some("0")
            && db.l0_file_count.load(Ordering::Relaxed) < 3
        {
            assert!(
                Instant::now() < deadline,
                "writers never reached L0 stop-trigger drain before close"
            );
            thread::sleep(Duration::from_millis(2));
        }
        db.close().expect("close during L0 stop drain");
        stop.store(true, Ordering::Relaxed);
        for h in writers {
            h.join().unwrap();
        }
        assert!(db.lock_file.lock().is_none());
        let _reopened = DB::open(
            DbOptions {
                create_if_missing: false,
                ..Default::default()
            },
            dir.path(),
        )
        .expect("reopen after concurrent stop-drain close");
    }

    #[test]
    fn test_flush_serializes_with_auto_flush_leader_without_wal() {
        // disable_wal: a flush that returns while an auto-flush install is still
        // in flight would acknowledge durability of data that exists only in the
        // immutable memtable. Concurrent puts + repeated flush exercise the
        // leader barrier; after writers stop, one final flush + crash must keep
        // every acknowledged key.
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions {
            create_if_missing: true,
            write_buffer_size: 512,
            ..Default::default()
        };
        let db = Arc::new(DB::open(opts, dir.path()).unwrap());
        let wo = WriteOptions {
            durability: DurabilityMode::DisableWal,
            ..Default::default()
        };
        let stop = Arc::new(AtomicBool::new(false));
        let written = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
        let mut writers = Vec::new();
        for t in 0..3u8 {
            let db = Arc::clone(&db);
            let stop = Arc::clone(&stop);
            let written = Arc::clone(&written);
            let wo = wo.clone();
            writers.push(thread::spawn(move || {
                let mut i = 0u32;
                while !stop.load(Ordering::Relaxed) && i < 300 {
                    let key = format!("nw{t}-{:05}", i).into_bytes();
                    if db.put_with_options(&wo, &key, b"x").is_err() {
                        break;
                    }
                    written.lock().push(key);
                    i = i.wrapping_add(1);
                }
            }));
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while written.lock().is_empty() {
            assert!(
                Instant::now() < deadline,
                "disable_wal writers never landed a key before flush loop"
            );
            thread::sleep(Duration::from_millis(2));
        }
        for _ in 0..8 {
            db.flush()
                .expect("flush during concurrent disable_wal auto-flush");
            thread::sleep(Duration::from_millis(2));
        }
        stop.store(true, Ordering::Relaxed);
        for h in writers {
            h.join().unwrap();
        }
        let keys = written.lock().clone();
        assert!(!keys.is_empty());
        db.flush().expect("final flush after writers stop");
        let db = Arc::try_unwrap(db).unwrap_or_else(|_| panic!("writers still hold db"));
        db.simulate_crash();
        let reopened = DB::open(
            DbOptions {
                create_if_missing: false,
                ..Default::default()
            },
            dir.path(),
        )
        .unwrap();
        for k in &keys {
            assert_eq!(
                reopened.get(k).unwrap(),
                Some(b"x".to_vec()),
                "key {} lost after flush+crash without WAL",
                String::from_utf8_lossy(k)
            );
        }
    }

    #[test]
    fn test_close_reports_poisoned_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.read.manifest_poisoned.store(true, Ordering::Release);

        let err = db.close().unwrap_err();
        // A failed MANIFEST write fail-stops a recoverable store; it is not
        // on-disk corruption (callers quarantine on `Corruption`).
        assert_eq!(err.kind(), ErrorKind::Background);
        assert!(err.message().contains("MANIFEST writer poisoned"));
        assert!(db.compaction_handles.lock().is_empty());
        assert!(db.lock_file.lock().is_none());
    }

    #[cfg(all(
        unix,
        any(
            target_vendor = "apple",
            target_os = "aix",
            target_os = "android",
            target_os = "cygwin",
            target_os = "dragonfly",
            target_os = "emscripten",
            target_os = "freebsd",
            target_os = "fuchsia",
            target_os = "haiku",
            target_os = "hurd",
            target_os = "illumos",
            target_os = "l4re",
            target_os = "linux",
            target_os = "netbsd",
            target_os = "nto",
            target_os = "openbsd",
            target_os = "qnx",
            target_os = "redox",
        )
    ))]
    #[test]
    fn test_directory_lock_prevents_double_open() {
        let dir = tempfile::tempdir().unwrap();
        let _db = open_test_db(dir.path());
        // Attempting to open the same directory again should fail
        let result = DB::open(
            DbOptions {
                create_if_missing: true,
                ..Default::default()
            },
            dir.path(),
        );
        assert!(result.is_err(), "double-open should fail with lock error");
    }

    #[test]
    fn test_many_keys() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        for i in 0u32..1000 {
            let key = format!("key_{:06}", i);
            let val = format!("value_{}", i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }
        for i in 0u32..1000 {
            let key = format!("key_{:06}", i);
            let val = format!("value_{}", i);
            assert_eq!(db.get(key.as_bytes()).unwrap(), Some(val.into_bytes()));
        }
    }

    #[test]
    fn test_concurrent_reads_writes() {
        use std::sync::Arc;
        use std::thread;

        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(open_test_db(dir.path()));
        for i in 0..100 {
            db.put(
                format!("key_{}", i).as_bytes(),
                format!("val_{}", i).as_bytes(),
            )
            .unwrap();
        }

        let mut handles = vec![];
        for t in 0..4 {
            let db = db.clone();
            handles.push(thread::spawn(move || {
                for i in 0..100 {
                    let key = format!("thread_{}_key_{}", t, i);
                    let val = format!("thread_{}_val_{}", t, i);
                    db.put(key.as_bytes(), val.as_bytes()).unwrap();
                }
            }));
        }
        for _ in 0..4 {
            let db = db.clone();
            handles.push(thread::spawn(move || {
                for i in 0..100 {
                    let _ = db.get(format!("key_{}", i).as_bytes());
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        for t in 0..4 {
            for i in 0..100 {
                let key = format!("thread_{}_key_{}", t, i);
                let val = format!("thread_{}_val_{}", t, i);
                assert_eq!(db.get(key.as_bytes()).unwrap(), Some(val.into_bytes()));
            }
        }
    }

    #[test]
    fn test_flush_and_read_from_sst() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());

        for i in 0..50 {
            let key = format!("key_{:04}", i);
            let val = format!("value_{}", i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }
        db.flush().unwrap();

        for i in 0..50 {
            let key = format!("key_{:04}", i);
            let val = format!("value_{}", i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "failed reading key {} after flush",
                i
            );
        }

        db.put(b"new_key", b"new_val").unwrap();
        assert_eq!(db.get(b"new_key").unwrap(), Some(b"new_val".to_vec()));
    }

    #[test]
    fn initial_manifest_without_a_wal_can_be_opened() {
        let dir = tempfile::tempdir().unwrap();
        // Simulate interruption between publishing the first CURRENT and
        // installing the first WAL number. Zero is the bootstrap sentinel.
        drop(VersionSet::create(dir.path(), DbOptions::default().num_levels).unwrap());
        let reader = DB::open_read_only(dir.path()).unwrap();
        assert!(reader.get(b"k").unwrap().is_none());
        reader.close().unwrap();
        let writer = DB::open(DbOptions::default(), dir.path()).unwrap();
        writer.put(b"k", b"v").unwrap();
        writer.sync_wal().unwrap();
        writer.simulate_crash();
        let reader = DB::open_read_only(dir.path()).unwrap();
        assert_eq!(reader.get(b"k").unwrap().as_deref(), Some(b"v".as_slice()));
    }

    #[test]
    fn test_wal_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_path_buf();

        {
            let db = open_test_db(&dir_path);
            db.put(b"survive_key", b"survive_val").unwrap();
            db.put(b"another_key", b"another_val").unwrap();
            if let Some(ref mut wal) = db.inner.lock().wal_writer {
                wal.sync().unwrap();
            }
            db.read.lifecycle.store(read::CLOSED, Ordering::Release);
        }

        {
            let db = open_test_db(&dir_path);
            assert_eq!(
                db.get(b"survive_key").unwrap(),
                Some(b"survive_val".to_vec())
            );
            assert_eq!(
                db.get(b"another_key").unwrap(),
                Some(b"another_val".to_vec())
            );
        }
    }

    #[test]
    fn simulated_crash_releases_readers_and_discards_pending_wal_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.put(b"key", b"value").unwrap();
        let state = Arc::downgrade(&db.inner);
        let wal_path = dir
            .path()
            .join(format!("{:06}.wal", db.inner.lock().wal_number));
        let committed = fs::read(&wal_path).unwrap();
        db.inner
            .lock()
            .wal_writer
            .as_mut()
            .unwrap()
            .add_record(b"pending")
            .unwrap();
        db.simulate_crash();
        assert!(state.upgrade().is_none());
        assert_eq!(fs::read(wal_path).unwrap(), committed);
        assert_eq!(
            open_test_db(dir.path()).get(b"key").unwrap(),
            Some(b"value".to_vec())
        );
    }

    #[test]
    fn recovery_preserves_a_wal_with_trailing_batch_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        let mut batch = WriteBatch::new();
        batch.put(b"key", b"value");
        let mut record = [batch.wal_header(1).as_slice(), &batch.payload].concat();
        record.push(0);
        let wal_path = {
            let mut inner = db.inner.lock();
            let wal = inner.wal_writer.as_mut().unwrap();
            wal.add_record(&record).unwrap();
            wal.sync().unwrap();
            dir.path().join(format!("{:06}.wal", inner.wal_number))
        };
        db.simulate_crash();
        let before = fs::read(&wal_path).unwrap();
        for result in [
            DB::open_read_only(dir.path()),
            DB::open(DbOptions::default(), dir.path()),
        ] {
            assert_eq!(result.err().unwrap().kind(), ErrorKind::Corruption);
            assert_eq!(fs::read(&wal_path).unwrap(), before);
        }
    }

    #[test]
    fn test_recovery_after_flush() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_path_buf();

        {
            let db = open_test_db(&dir_path);
            for i in 0..20 {
                let key = format!("flushed_{:04}", i);
                let val = format!("value_{}", i);
                db.put(key.as_bytes(), val.as_bytes()).unwrap();
            }
            db.flush().unwrap();

            for i in 20..30 {
                let key = format!("flushed_{:04}", i);
                let val = format!("value_{}", i);
                db.put(key.as_bytes(), val.as_bytes()).unwrap();
            }
            if let Some(ref mut wal) = db.inner.lock().wal_writer {
                wal.sync().unwrap();
            }
            db.read.lifecycle.store(read::CLOSED, Ordering::Release);
        }

        {
            let db = open_test_db(&dir_path);
            for i in 0..30 {
                let key = format!("flushed_{:04}", i);
                let val = format!("value_{}", i);
                assert_eq!(
                    db.get(key.as_bytes()).unwrap(),
                    Some(val.into_bytes()),
                    "failed at key {} after recovery",
                    i
                );
            }
        }
    }

    #[test]
    fn test_small_memtable_auto_flush() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db_small_memtable(dir.path());

        for i in 0..100 {
            let key = format!("key_{:06}", i);
            let val = format!("value_{:060}", i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }

        let sst_count = fs::read_dir(dir.path())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".sst")
            })
            .count();
        assert!(sst_count > 0, "should have flushed to SST");

        for i in 0..100 {
            let key = format!("key_{:06}", i);
            let val = format!("value_{:060}", i);
            assert_eq!(db.get(key.as_bytes()).unwrap(), Some(val.into_bytes()));
        }
    }

    #[test]
    fn test_db_iterator() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());

        db.put(b"c", b"3").unwrap();
        db.put(b"a", b"1").unwrap();
        db.put(b"b", b"2").unwrap();

        let entries: Vec<_> = db.iter().unwrap().collect();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0], (b"a".to_vec(), b"1".to_vec()));
        assert_eq!(entries[1], (b"b".to_vec(), b"2".to_vec()));
        assert_eq!(entries[2], (b"c".to_vec(), b"3".to_vec()));
    }

    #[test]
    fn test_db_iterator_with_deletes() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());

        db.put(b"a", b"1").unwrap();
        db.put(b"b", b"2").unwrap();
        db.put(b"c", b"3").unwrap();
        db.delete(b"b").unwrap();

        let entries: Vec<_> = db.iter().unwrap().collect();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0], (b"a".to_vec(), b"1".to_vec()));
        assert_eq!(entries[1], (b"c".to_vec(), b"3".to_vec()));
    }

    #[test]
    fn test_db_iterator_across_flush() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());

        db.put(b"a", b"1").unwrap();
        db.put(b"b", b"2").unwrap();
        db.flush().unwrap();
        db.put(b"c", b"3").unwrap();
        db.put(b"a", b"updated").unwrap();

        let entries: Vec<_> = db.iter().unwrap().collect();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0], (b"a".to_vec(), b"updated".to_vec()));
        assert_eq!(entries[1], (b"b".to_vec(), b"2".to_vec()));
        assert_eq!(entries[2], (b"c".to_vec(), b"3".to_vec()));
    }

    #[test]
    fn test_db_iterator_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());

        db.put(b"a", b"v1").unwrap();
        let snap = db.snapshot();
        db.put(b"a", b"v2").unwrap();
        db.put(b"b", b"new").unwrap();

        // Iterator at snapshot should see old value and no "b"
        let opts = ReadOptions {
            snapshot: Some((&snap).into()),
            ..Default::default()
        };
        let entries: Vec<_> = db.iter_with_options(&opts).unwrap().collect();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0], (b"a".to_vec(), b"v1".to_vec()));
    }

    #[test]
    fn test_db_iterator_seek() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());

        for i in 0..10 {
            let key = format!("key_{:02}", i);
            let val = format!("val_{}", i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }

        let mut iter = db.iter().unwrap();
        iter.seek(b"key_05");
        assert!(iter.valid());
        assert_eq!(iter.key().unwrap(), b"key_05");

        let remaining: Vec<_> = iter.collect();
        assert_eq!(remaining.len(), 5); // key_05 through key_09
    }

    #[test]
    fn test_lz4_compression() {
        use crate::sst::format::CompressionType;

        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions {
            create_if_missing: true,
            compression: CompressionType::Lz4,
            write_buffer_size: 512,
            ..Default::default()
        };
        let db = DB::open(opts, dir.path()).unwrap();

        for i in 0..100 {
            let key = format!("key_{:06}", i);
            let val = format!("value_{:060}", i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }

        // Verify all data is readable (after auto-flush with LZ4)
        for i in 0..100 {
            let key = format!("key_{:06}", i);
            let val = format!("value_{:060}", i);
            assert_eq!(db.get(key.as_bytes()).unwrap(), Some(val.into_bytes()));
        }
    }

    #[test]
    fn test_preset_profiles() {
        let dir1 = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::write_heavy(), dir1.path()).unwrap();
        db.put(b"test", b"value").unwrap();
        assert_eq!(db.get(b"test").unwrap(), Some(b"value".to_vec()));

        let dir2 = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::read_heavy(), dir2.path()).unwrap();
        db.put(b"test", b"value").unwrap();
        assert_eq!(db.get(b"test").unwrap(), Some(b"value".to_vec()));
    }

    #[test]
    fn monkey_level_bloom_budgets_and_optimize_filters_for_hits() {
        // 1. Monkey per-level schedule (`num_levels = 3`, `b = 12`, `R = 10`):
        //    L0 -> 22 bpk, L1 -> 17 bpk, L2 (bottom) -> 11 bpk.
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions::default()
            .with_num_levels(3)
            .with_bloom_bits_per_key(12)
            .with_l0_compaction_trigger(usize::MAX);
        assert_eq!(opts.bloom_bits_for_level(0), 22);
        assert_eq!(opts.bloom_bits_for_level(1), 17);
        assert_eq!(opts.bloom_bits_for_level(2), 11);

        let db = DB::open(opts, dir.path()).unwrap();
        for i in 0..1000u32 {
            db.put(format!("p1_{i:04}").as_bytes(), b"v1").unwrap();
        }
        db.flush().unwrap();
        {
            let v = db.inner.lock().versions.current();
            assert_eq!(v.level_files(0).len(), 1);
            assert_eq!(
                v.level_files(0)[0].reader.bloom_filter_byte_len(),
                Some(BloomFilter::projected_size(1000, 22))
            );
        }

        for i in 0..1000u32 {
            db.put(format!("p2_{i:04}").as_bytes(), b"v2").unwrap();
        }
        db.flush().unwrap();
        db.drain_l0(L0Drain::WaitForClaims).unwrap();
        {
            let v = db.inner.lock().versions.current();
            assert_eq!(v.level_files(0).len(), 0);
            assert_eq!(v.level_files(1).len(), 1);
            assert_eq!(
                v.level_files(1)[0].reader.bloom_filter_byte_len(),
                Some(BloomFilter::projected_size(2000, 17))
            );
        }

        db.compact_range(Some(b""), None).unwrap();
        {
            let v = db.inner.lock().versions.current();
            assert_eq!(v.level_files(2).len(), 1);
            assert_eq!(
                v.level_files(2)[0].reader.bloom_filter_byte_len(),
                Some(BloomFilter::projected_size(2000, 11))
            );
        }

        // 2. `optimize_filters_for_hits(true)` omits `filter.bloom` on bottommost
        //    SSTs while still building `filter.prefix` when `prefix_len > 0`.
        let dir2 = tempfile::tempdir().unwrap();
        let hit_opts = DbOptions::default()
            .with_num_levels(2)
            .with_bloom_bits_per_key(12)
            .with_prefix_len(3)
            .with_optimize_filters_for_hits(true)
            .with_l0_compaction_trigger(usize::MAX);
        assert_eq!(hit_opts.bloom_bits_for_level(0), 17);
        assert_eq!(hit_opts.bloom_bits_for_level(1), 0);

        let db2 = DB::open(hit_opts, dir2.path()).unwrap();
        for i in 0..200u32 {
            db2.put(format!("aa_{i:04}").as_bytes(), b"va").unwrap();
        }
        db2.flush().unwrap();
        for i in 0..200u32 {
            db2.put(format!("bb_{i:04}").as_bytes(), b"vb").unwrap();
        }
        db2.flush().unwrap();
        {
            let v = db2.inner.lock().versions.current();
            assert_eq!(v.level_files(0).len(), 2);
            assert!(v.level_files(0)[0].reader.bloom_filter_byte_len().is_some());
        }

        db2.compact_range(None, None).unwrap();
        {
            let v = db2.inner.lock().versions.current();
            assert_eq!(v.level_files(1).len(), 1);
            let bottom_reader = &v.level_files(1)[0].reader;
            assert_eq!(
                bottom_reader.bloom_filter_byte_len(),
                None,
                "bottommost SST must omit point filter.bloom when optimize_filters_for_hits=true"
            );
            assert!(bottom_reader.prefix_may_match(b"aa_"));
            assert!(
                !bottom_reader.prefix_may_match(b"zz_"),
                "bottommost SST must still retain prefix Bloom filter"
            );
        }

        assert_eq!(
            db2.get(b"aa_0042").unwrap().as_deref(),
            Some(b"va".as_slice())
        );
        assert_eq!(db2.get(b"missing_key").unwrap(), None);
        assert!(db2.contains_key(b"bb_0199").unwrap());
        assert!(!db2.contains_key(b"missing_key").unwrap());
        let aa_count = db2
            .iter_with_prefix(b"aa_", &ReadOptions::default())
            .unwrap()
            .count();
        assert_eq!(aa_count, 200);
    }

    #[test]
    fn recovery_rejects_malformed_wal_batch_headers_and_entries() {
        // 1. Valid post-ingest_sorted active WAL (where MANIFEST last_sequence > first WAL seq)
        //    must still recover cleanly.
        {
            let dir = tempfile::tempdir().unwrap();
            let db = open_test_db(dir.path());
            db.put_with_options(
                &WriteOptions::default().with_durability(DurabilityMode::WalSync),
                b"m",
                b"1",
            )
            .unwrap();
            assert_eq!(db.ingest_sorted([(b"z", b"2")]).unwrap(), 1);
            db.put_with_options(
                &WriteOptions::default().with_durability(DurabilityMode::WalSync),
                b"n",
                b"3",
            )
            .unwrap();
            db.simulate_crash();

            let reopened = open_test_db(dir.path());
            assert_eq!(reopened.get(b"m").unwrap(), Some(b"1".to_vec()));
            assert_eq!(reopened.get(b"z").unwrap(), Some(b"2".to_vec()));
            assert_eq!(reopened.get(b"n").unwrap(), Some(b"3".to_vec()));
        }

        // 2. Malformed WAL batch records fail closed with ErrorKind::Corruption
        //    in both open_read_only and writable open while preserving WAL bytes.
        let mut dup_b1 = WriteBatch::new();
        dup_b1.put(b"k", b"v1");
        let mut dup_b2 = WriteBatch::new();
        dup_b2.put(b"k", b"v2");
        let dup_records = vec![
            [dup_b1.wal_header(1).as_slice(), &dup_b1.payload].concat(),
            [dup_b2.wal_header(1).as_slice(), &dup_b2.payload].concat(),
        ];

        let mut zero_count = Vec::new();
        zero_count.extend_from_slice(&1u64.to_le_bytes());
        zero_count.extend_from_slice(&0u32.to_le_bytes());

        let mut zero_seq = Vec::new();
        zero_seq.extend_from_slice(&0u64.to_le_bytes());
        zero_seq.extend_from_slice(&1u32.to_le_bytes());
        zero_seq.push(ValueType::Deletion as u8);
        zero_seq.extend_from_slice(&1u32.to_le_bytes());
        zero_seq.push(b'k');

        let mut inverted_range = Vec::new();
        inverted_range.extend_from_slice(&1u64.to_le_bytes());
        inverted_range.extend_from_slice(&1u32.to_le_bytes());
        inverted_range.push(ValueType::RangeDeletion as u8);
        inverted_range.extend_from_slice(&1u32.to_le_bytes());
        inverted_range.push(b'z');
        inverted_range.extend_from_slice(&1u32.to_le_bytes());
        inverted_range.push(b'a');

        let big_key_len = (MAX_USER_KEY_SIZE + 1) as u32;
        let mut oversized_key = Vec::with_capacity(17 + MAX_USER_KEY_SIZE + 1);
        oversized_key.extend_from_slice(&1u64.to_le_bytes());
        oversized_key.extend_from_slice(&1u32.to_le_bytes());
        oversized_key.push(ValueType::Deletion as u8);
        oversized_key.extend_from_slice(&big_key_len.to_le_bytes());
        oversized_key.resize(oversized_key.len() + big_key_len as usize, b'x');

        for records in [
            dup_records,
            vec![zero_count],
            vec![zero_seq],
            vec![inverted_range],
            vec![oversized_key],
        ] {
            let dir = tempfile::tempdir().unwrap();
            let db = open_test_db(dir.path());
            let wal_path = {
                let mut inner = db.inner.lock();
                let wal = inner.wal_writer.as_mut().unwrap();
                for rec in &records {
                    wal.add_record(rec).unwrap();
                }
                wal.sync().unwrap();
                dir.path().join(format!("{:06}.wal", inner.wal_number))
            };
            db.simulate_crash();
            let before = fs::read(&wal_path).unwrap();
            for result in [
                DB::open_read_only(dir.path()),
                DB::open(DbOptions::default(), dir.path()),
            ] {
                assert_eq!(result.err().unwrap().kind(), ErrorKind::Corruption);
                assert_eq!(fs::read(&wal_path).unwrap(), before);
            }
        }
    }

    #[test]
    fn flush_deduplicates_overwrites_while_preserving_snapshot_and_rangedel_visibility() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions::default()
                .with_write_buffer_size(64 << 20)
                .with_l0_compaction_trigger(usize::MAX),
            dir.path(),
        )
        .unwrap();

        // 1. Without snapshots, repeated overwrites coalesce in the flushed L0 SST.
        for round in 0..16u8 {
            for k in 0..64u32 {
                db.put(&format!("hot_{k:04}").into_bytes(), &[round; 256])
                    .unwrap();
            }
        }
        // Snapshot boundaries + interleaved range deletion must remain exact after flush.
        db.put(b"snap_k", b"v1").unwrap();
        db.put(b"ranged_k", b"rv1").unwrap();
        let s1 = db.snapshot();

        db.put(b"snap_k", b"v2").unwrap();
        db.delete_range(b"ranged_a", b"ranged_z").unwrap();
        let s2 = db.snapshot();

        // Multiple overwrites inside the same `(s2, latest]` stripe still deduplicate
        // to `v4`, while `s1` and `s2` keep `v1` and `v2`.
        db.put(b"snap_k", b"v3").unwrap();
        db.put(b"snap_k", b"v4").unwrap();
        db.put(b"ranged_k", b"rv2").unwrap();

        db.flush().unwrap();

        let sst_bytes: u64 = db.get_property("total-sst-size").unwrap().parse().unwrap();
        // 64 keys * 256B = ~16 KiB deduplicated vs > 260 KiB un-deduplicated.
        assert!(
            sst_bytes < 64 * 1024,
            "unexpected flushed L0 size: {sst_bytes}"
        );

        for k in 0..64u32 {
            assert_eq!(
                db.get(&format!("hot_{k:04}").into_bytes())
                    .unwrap()
                    .as_deref(),
                Some([15u8; 256].as_slice())
            );
        }
        assert_eq!(
            s1.get(b"snap_k").unwrap().as_deref(),
            Some(b"v1".as_slice())
        );
        assert_eq!(
            s2.get(b"snap_k").unwrap().as_deref(),
            Some(b"v2".as_slice())
        );
        assert_eq!(
            db.get(b"snap_k").unwrap().as_deref(),
            Some(b"v4".as_slice())
        );

        assert_eq!(
            s1.get(b"ranged_k").unwrap().as_deref(),
            Some(b"rv1".as_slice())
        );
        assert_eq!(s2.get(b"ranged_k").unwrap(), None);
        assert_eq!(
            db.get(b"ranged_k").unwrap().as_deref(),
            Some(b"rv2".as_slice())
        );
    }

    #[test]
    fn hinted_trivial_move_drains_newly_over_budget_target_level_and_respects_filters() {
        struct RewriteCountingFilter(Arc<AtomicUsize>);
        impl CompactionFilter for RewriteCountingFilter {
            fn filter(&self, _lvl: usize, _k: &[u8], _v: &[u8]) -> CompactionFilterDecision {
                self.0.fetch_add(1, Ordering::Relaxed);
                CompactionFilterDecision::Keep
            }
        }

        // 1. Five-level layout: two under-budget L2 files + L3 just below budget.
        //    A single read hint on L2 moves one file to L3, pushing L3 over budget;
        //    the worker must automatically drain L3 -> L4 without another wakeup!
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions::default()
                .with_num_levels(5)
                .with_compression(crate::CompressionType::None)
                .with_max_bytes_for_level_base(20_000)
                .with_max_bytes_for_level_multiplier(1.0), // L1=20KB, L2=20KB, L3=20KB
            dir.path(),
        )
        .unwrap();

        let build_sst = |path: &Path, num: u64, lo: &[u8], hi: &[u8], val_len: usize| {
            let sst = path.join(format!("{num:06}.sst"));
            let mut b = TableBuilder::new(
                &sst,
                TableBuildOptions {
                    compression: crate::CompressionType::None,
                    bloom_bits_per_key: 0,
                    ..Default::default()
                },
            )
            .unwrap();
            let v = vec![b'p'; val_len];
            b.add(
                types::InternalKey::new(lo, 10, ValueType::Value).as_bytes(),
                &v,
            )
            .unwrap();
            b.add(
                types::InternalKey::new(hi, 10, ValueType::Value).as_bytes(),
                &v,
            )
            .unwrap();
            flush::file_metadata((num, b.finish().unwrap()))
        };

        {
            let synced = sync_new_sst_parent_dir(&db.dir_sync, &db.read.manifest_poisoned).unwrap();
            let mut inner = db.inner.lock();
            let f1 = inner.versions.file_numbers.allocate().unwrap();
            let f2 = inner.versions.file_numbers.allocate().unwrap();
            let f3 = inner.versions.file_numbers.allocate().unwrap();
            let mut edit = VersionEdit::new();
            // L2 total = ~13 KB (< 20 KB budget), 2 disjoint files (~6.5 KB each)
            edit.add_file(2, build_sst(&db.storage_path, f1, b"a0", b"a9", 3_000));
            edit.add_file(2, build_sst(&db.storage_path, f2, b"c0", b"c9", 3_000));
            // L3 total = ~17 KB (< 20 KB budget); moving 1 L2 file pushes L3 > 20 KB!
            edit.add_file(3, build_sst(&db.storage_path, f3, b"m0", b"m9", 8_000));
            edit.set_next_file_number(inner.versions.next_file_number());
            inner.versions.log_and_apply_synced(edit, synced).unwrap();
            inner.versions.sync_manifest().unwrap();
            db.install_super_version(&inner);
        }
        assert_eq!(db.get_property("compaction-pending").as_deref(), Some("0"));

        // Push one L2 hint and signal the worker ONCE.
        db.read
            .read_compaction_hints
            .lock()
            .push(CompactionHint { level: 2 });
        db.read.signal_compaction();

        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if db.get_property("compaction-pending").as_deref() == Some("0")
                && db.get_property("num-files-at-level4").as_deref() != Some("0")
            {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(db.get_property("compaction-pending").as_deref(), Some("0"));
        assert_eq!(db.get_property("num-files-at-level2").as_deref(), Some("1"));
        assert!(
            db.get_property("num-files-at-level4")
                .unwrap()
                .parse::<usize>()
                .unwrap()
                >= 1
        );

        // 2. Under-budget L2 with an active `CompactionFilter` must NOT rewrite SSTs on hint.
        let dir2 = tempfile::tempdir().unwrap();
        let filter_calls = Arc::new(AtomicUsize::new(0));
        let db2 = DB::open(
            DbOptions::default()
                .with_num_levels(4)
                .with_compression(crate::CompressionType::None)
                .with_max_bytes_for_level_base(50_000)
                .with_max_bytes_for_level_multiplier(1.0)
                .with_compaction_filter(Some(Arc::new(RewriteCountingFilter(Arc::clone(
                    &filter_calls,
                ))))),
            dir2.path(),
        )
        .unwrap();
        let startup2 = Instant::now() + Duration::from_secs(5);
        while db2.dead_key_sweep.completed_passes.load(Ordering::Acquire) < 1 {
            assert!(Instant::now() < startup2);
            thread::sleep(Duration::from_millis(2));
        }
        {
            let synced =
                sync_new_sst_parent_dir(&db2.dir_sync, &db2.read.manifest_poisoned).unwrap();
            let mut inner = db2.inner.lock();
            let f1 = inner.versions.file_numbers.allocate().unwrap();
            let f2 = inner.versions.file_numbers.allocate().unwrap();
            let mut edit = VersionEdit::new();
            edit.add_file(2, build_sst(&db2.storage_path, f1, b"a0", b"a9", 2_000));
            edit.add_file(2, build_sst(&db2.storage_path, f2, b"c0", b"c9", 2_000));
            edit.set_next_file_number(inner.versions.next_file_number());
            inner.versions.log_and_apply_synced(edit, synced).unwrap();
            inner.versions.sync_manifest().unwrap();
            db2.install_super_version(&inner);
        }
        let passes_before2 = db2.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db2.read
            .read_compaction_hints
            .lock()
            .push(CompactionHint { level: 2 });
        db2.read.signal_compaction();
        let hint_deadline2 = Instant::now() + Duration::from_secs(5);
        while db2.dead_key_sweep.completed_passes.load(Ordering::Acquire) <= passes_before2 {
            assert!(
                Instant::now() < hint_deadline2,
                "compaction worker never processed db2 read hint"
            );
            thread::sleep(Duration::from_millis(2));
        }
        assert!(db2.read.read_compaction_hints.lock().is_empty());
        assert_eq!(filter_calls.load(Ordering::Relaxed), 0);
        assert_eq!(
            db2.get_property("stats.compaction_bytes_written")
                .as_deref(),
            Some("0")
        );
        assert_eq!(
            db2.get_property("num-files-at-level2").as_deref(),
            Some("2")
        );

        // 3. Under-budget L2 where a range tombstone pulls multiple source files
        //    (`input_files_level.len() > 1`) is NOT a trivial move and must also skip rewrite.
        let dir3 = tempfile::tempdir().unwrap();
        let db3 = DB::open(
            DbOptions::default()
                .with_num_levels(4)
                .with_compression(crate::CompressionType::None)
                .with_max_bytes_for_level_base(50_000)
                .with_max_bytes_for_level_multiplier(1.0),
            dir3.path(),
        )
        .unwrap();
        let startup3 = Instant::now() + Duration::from_secs(5);
        while db3.dead_key_sweep.completed_passes.load(Ordering::Acquire) < 1 {
            assert!(Instant::now() < startup3);
            thread::sleep(Duration::from_millis(2));
        }
        {
            let synced =
                sync_new_sst_parent_dir(&db3.dir_sync, &db3.read.manifest_poisoned).unwrap();
            let mut inner = db3.inner.lock();
            let f1 = inner.versions.file_numbers.allocate().unwrap();
            let f2 = inner.versions.file_numbers.allocate().unwrap();
            let sst1 = db3.storage_path.join(format!("{f1:06}.sst"));
            let mut b1 = TableBuilder::new(
                &sst1,
                TableBuildOptions {
                    compression: crate::CompressionType::None,
                    bloom_bits_per_key: 0,
                    ..Default::default()
                },
            )
            .unwrap();
            b1.add(
                types::InternalKey::new(b"a0", 11, ValueType::RangeDeletion).as_bytes(),
                b"z9",
            )
            .unwrap();
            b1.add(
                types::InternalKey::new(b"a0", 10, ValueType::Value).as_bytes(),
                &[b'p'; 1_000],
            )
            .unwrap();
            let m1 = flush::file_metadata((f1, b1.finish().unwrap()));
            let m2 = build_sst(&db3.storage_path, f2, b"c0", b"c9", 1_000);
            let mut edit = VersionEdit::new();
            edit.add_file(2, m1);
            edit.add_file(2, m2);
            edit.set_next_file_number(inner.versions.next_file_number());
            inner.versions.log_and_apply_synced(edit, synced).unwrap();
            inner.versions.sync_manifest().unwrap();
            db3.install_super_version(&inner);
        }
        let passes_before3 = db3.dead_key_sweep.completed_passes.load(Ordering::Acquire);
        db3.read
            .read_compaction_hints
            .lock()
            .push(CompactionHint { level: 2 });
        db3.read.signal_compaction();
        let hint_deadline3 = Instant::now() + Duration::from_secs(5);
        while db3.dead_key_sweep.completed_passes.load(Ordering::Acquire) <= passes_before3 {
            assert!(
                Instant::now() < hint_deadline3,
                "compaction worker never processed db3 read hint"
            );
            thread::sleep(Duration::from_millis(2));
        }
        assert!(db3.read.read_compaction_hints.lock().is_empty());
        assert_eq!(
            db3.get_property("stats.compaction_bytes_written")
                .as_deref(),
            Some("0")
        );
        assert_eq!(
            db3.get_property("num-files-at-level2").as_deref(),
            Some("2")
        );
    }

    #[cfg(feature = "bench-metrics")]
    #[test]
    fn write_profile_counts_actual_parks_not_spin_completions() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(open_test_db(dir.path()));

        // 1. Spin-only completion: hold `write_queue` with `leader_active = true` briefly,
        //    let follower enqueue and spin, then complete its request immediately before 384 spins.
        let db_spin = Arc::clone(&db);
        let (enq_tx, enq_rx) = std::sync::mpsc::channel();
        let follower = thread::spawn(move || {
            let _ = crate::take_thread_write_profile();
            enq_tx.send(()).unwrap();
            db_spin.put(b"spin_k", b"v").unwrap();
            crate::take_thread_write_profile()
        });
        enq_rx.recv().unwrap();
        // Wait until follower pushes into queue while we simulate an active leader:
        // easier & race-free: acquire `write_barrier`, `claim_leadership`, drop `barrier`,
        // then once `wq.queue` is non-empty, drain and complete!
        let _ = follower.join().unwrap(); // warm call

        let mut barrier = db.acquire_write_barrier();
        barrier.claim_leadership();
        drop(barrier);
        let db_spin2 = Arc::clone(&db);
        let spin_handle = thread::spawn(move || {
            let _ = crate::take_thread_write_profile();
            db_spin2.put(b"spin_k2", b"v2").unwrap();
            crate::take_thread_write_profile()
        });
        let spin_deadline = Instant::now() + Duration::from_secs(5);
        while db.write_queue.lock().queue.is_empty() {
            assert!(
                Instant::now() < spin_deadline,
                "timed out waiting for spin follower to enqueue"
            );
            std::hint::spin_loop();
        }
        // Complete immediately while follower is still in its spin window (or check WalSync repeated park)
        let group = db
            .write_queue
            .lock()
            .drain_group(db.options.write_buffer_size);
        let mut dummy = false;
        let res = db.write_batch_group(&group, std::ptr::null_mut(), &mut dummy);
        let ok = res.map(|_| ());
        DB::complete_write_group(&group, std::ptr::null_mut(), &ok);
        db.release_write_leadership();
        let spin_prof = spin_handle.join().unwrap();
        assert_eq!(spin_prof.queue_waits, 1);
        if spin_prof.queue_wakeups == 0 {
            assert_eq!(spin_prof.queue_wait_ns, 0);
        }

        // 2. Repeated park (`WalSync` has `spin_limit = 0`, so follower parks immediately):
        //    wake the head with `STATE_WAKE` while `leader_active` stays true and wait
        //    until it clears `STATE_WAKE` and re-sets `STATE_PARKED` before completing.
        let mut barrier = db.acquire_write_barrier();
        barrier.claim_leadership();
        drop(barrier);
        let db_park = Arc::clone(&db);
        let park_handle = thread::spawn(move || {
            let _ = crate::take_thread_write_profile();
            db_park
                .put_with_options(
                    &WriteOptions::default().with_durability(DurabilityMode::WalSync),
                    b"park_k",
                    b"v",
                )
                .unwrap();
            crate::take_thread_write_profile()
        });
        let park_deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let wq = db.write_queue.lock();
            if let Some(&rp) = wq.queue.front() {
                // SAFETY: `wq` is held while `leader_active` prevents draining or
                // completing `rp`, so the parked follower's stack `WriteRequest` is live.
                let s = unsafe { (*rp).state.load(Ordering::Acquire) };
                if (s & STATE_PARKED) != 0 {
                    break;
                }
            }
            drop(wq);
            assert!(
                Instant::now() < park_deadline,
                "timed out waiting for follower initial park"
            );
            thread::yield_now();
        }
        // Ensure non-zero elapsed wait time across coarse timers, then issue a
        // leader-blocked `STATE_WAKE` handoff so the follower wakes from park #1,
        // clears `STATE_WAKE | STATE_PARKED` under `write_queue`, and parks a second time.
        thread::sleep(Duration::from_millis(1));
        let wake_thread = {
            let wq = db.write_queue.lock();
            DB::wake_queue_head(&wq)
        };
        wake_thread.expect("parked head waiter").unpark();
        let repark_deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let wq = db.write_queue.lock();
            if let Some(&rp) = wq.queue.front() {
                // SAFETY: `wq` is held while `leader_active` prevents draining or
                // completing `rp`, so the follower's stack `WriteRequest` stays live.
                let s = unsafe { (*rp).state.load(Ordering::Acquire) };
                if (s & (STATE_WAKE | STATE_PARKED)) == STATE_PARKED {
                    break;
                }
            }
            drop(wq);
            assert!(
                Instant::now() < repark_deadline,
                "timed out waiting for follower second park"
            );
            thread::yield_now();
        }
        let group = db
            .write_queue
            .lock()
            .drain_group(db.options.write_buffer_size);
        let mut dummy = false;
        let res = db.write_batch_group(&group, std::ptr::null_mut(), &mut dummy);
        let ok = res.map(|_| ());
        DB::complete_write_group(&group, std::ptr::null_mut(), &ok);
        db.release_write_leadership();
        let park_prof = park_handle.join().unwrap();
        assert_eq!(park_prof.queue_waits, 1);
        assert!(
            park_prof.queue_wakeups >= 2,
            "expected >= 2 park returns, got {}",
            park_prof.queue_wakeups
        );
        assert!(park_prof.queue_wait_ns > 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn hint_wal_writeback_skips_out_of_range_i64_bounds() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("writeback.wal");
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.write_all(&[0x5A; 64]).unwrap();
        file.flush().unwrap();

        super::hint_wal_writeback(&file, 0, 64);
        super::hint_wal_writeback(&file, (i64::MAX as u64) + 1, 64);
        super::hint_wal_writeback(&file, 0, (i64::MAX as u64) + 1);
        super::hint_wal_writeback(&file, u64::MAX, u64::MAX);
    }

    #[test]
    fn read_hint_filter_is_noop_runs_under_callback_guard() {
        use std::sync::{Weak, mpsc};

        struct HintProbeFilter {
            store: Arc<Mutex<Weak<DB>>>,
            checked: Mutex<Option<mpsc::Sender<()>>>,
        }
        impl CompactionFilter for HintProbeFilter {
            fn filter(&self, _: usize, _: &[u8], _: &[u8]) -> CompactionFilterDecision {
                CompactionFilterDecision::Keep
            }
            fn is_noop(&self) -> bool {
                if let Some(tx) = self.checked.lock().take() {
                    let db = self.store.lock().upgrade().expect("live DB handle");
                    assert_eq!(db.get(b"k").unwrap().as_deref(), Some(b"v".as_slice()));
                    for attempt in [
                        db.put(b"recursive", b"bad"),
                        db.flush(),
                        db.sync_wal(),
                        db.compact_range(None, None),
                        db.compact(),
                        db.close(),
                    ] {
                        assert_eq!(attempt.unwrap_err().kind(), ErrorKind::InvalidArgument);
                    }
                    tx.send(()).unwrap();
                }
                true
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Mutex::new(Weak::new()));
        let (tx, rx) = mpsc::channel();
        let db = Arc::new(
            DB::open(
                DbOptions::default()
                    .with_num_levels(3)
                    .with_compaction_filter(Some(Arc::new(HintProbeFilter {
                        store: Arc::clone(&store),
                        checked: Mutex::new(Some(tx)),
                    }))),
                dir.path(),
            )
            .unwrap(),
        );
        *store.lock() = Arc::downgrade(&db);

        assert_eq!(db.ingest_sorted([(b"k", b"v")]).unwrap(), 1);
        assert_eq!(db.get(b"k").unwrap().as_deref(), Some(b"v".as_slice()));
        rx.recv_timeout(Duration::from_secs(5))
            .expect("read-hint worker never invoked CompactionFilter::is_noop");
        assert_eq!(db.get(b"recursive").unwrap(), None);
        db.close().unwrap();
    }

    #[test]
    fn parallel_subcompaction_callback_releasing_final_db_handle_avoids_deadlock() {
        use std::sync::{Weak, mpsc};

        struct SubcompactionDropFilter {
            store: Arc<Mutex<Weak<DB>>>,
            upgraded_tx: Mutex<Option<mpsc::Sender<()>>>,
            release_rx: Mutex<Option<mpsc::Receiver<()>>>,
            lock_held_during_work: Arc<AtomicBool>,
            storage_path: PathBuf,
            crash: bool,
        }
        impl CompactionFilter for SubcompactionDropFilter {
            fn filter(
                &self,
                target_level: usize,
                key: &[u8],
                _: &[u8],
            ) -> CompactionFilterDecision {
                if target_level == 2
                    && let Some(rx) = self.release_rx.lock().take()
                {
                    let db = self.store.lock().upgrade().expect("live DB handle");
                    assert!(db.get(key).unwrap().is_some());
                    self.upgraded_tx.lock().take().unwrap().send(()).unwrap();
                    rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    // Consuming the final DB handle here tears down on a scoped
                    // subcompaction worker while the parent compaction worker
                    // waits in `thread::scope`. Ordinary `DB::drop` and crash
                    // teardown must both defer resource release instead of
                    // joining themselves.
                    if self.crash {
                        let db = Arc::try_unwrap(db)
                            .unwrap_or_else(|_| panic!("callback must hold the final DB handle"));
                        db.simulate_crash();
                    } else {
                        drop(db);
                    }
                    // Even after teardown started on the subcompaction worker,
                    // `LOCK` must stay held while workers are still live.
                    #[cfg(all(
                        unix,
                        any(
                            target_vendor = "apple",
                            target_os = "aix",
                            target_os = "android",
                            target_os = "cygwin",
                            target_os = "dragonfly",
                            target_os = "emscripten",
                            target_os = "freebsd",
                            target_os = "fuchsia",
                            target_os = "haiku",
                            target_os = "hurd",
                            target_os = "illumos",
                            target_os = "l4re",
                            target_os = "linux",
                            target_os = "netbsd",
                            target_os = "nto",
                            target_os = "openbsd",
                            target_os = "qnx",
                            target_os = "redox",
                        )
                    ))]
                    {
                        let probe = DB::open(
                            DbOptions::default()
                                .with_num_levels(3)
                                .with_max_subcompactions(2)
                                .with_max_bytes_for_level_base(128),
                            &self.storage_path,
                        );
                        self.lock_held_during_work
                            .store(probe.is_err(), Ordering::Release);
                    }
                    #[cfg(not(all(
                        unix,
                        any(
                            target_vendor = "apple",
                            target_os = "aix",
                            target_os = "android",
                            target_os = "cygwin",
                            target_os = "dragonfly",
                            target_os = "emscripten",
                            target_os = "freebsd",
                            target_os = "fuchsia",
                            target_os = "haiku",
                            target_os = "hurd",
                            target_os = "illumos",
                            target_os = "l4re",
                            target_os = "linux",
                            target_os = "netbsd",
                            target_os = "nto",
                            target_os = "openbsd",
                            target_os = "qnx",
                            target_os = "redox",
                        )
                    )))]
                    {
                        // The path is only probed on flock targets; read it in
                        // the fallback so the fixture field stays used.
                        let _ = &self.storage_path;
                        self.lock_held_during_work.store(true, Ordering::Release);
                    }
                }
                CompactionFilterDecision::Keep
            }
            fn is_noop(&self) -> bool {
                false
            }
        }

        fn run(crash: bool) {
            let dir = tempfile::tempdir().unwrap();
            let store = Arc::new(Mutex::new(Weak::new()));
            let (upgraded_tx, upgraded_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let lock_held = Arc::new(AtomicBool::new(false));
            let opts = DbOptions::default()
                .with_num_levels(3)
                .with_l0_compaction_trigger(1)
                .with_max_subcompactions(2)
                .with_max_bytes_for_level_base(128)
                .with_compaction_filter(Some(Arc::new(SubcompactionDropFilter {
                    store: Arc::clone(&store),
                    upgraded_tx: Mutex::new(Some(upgraded_tx)),
                    release_rx: Mutex::new(Some(release_rx)),
                    lock_held_during_work: Arc::clone(&lock_held),
                    storage_path: dir.path().to_path_buf(),
                    crash,
                })));
            let db = Arc::new(DB::open(opts, dir.path()).unwrap());
            *store.lock() = Arc::downgrade(&db);
            let lifecycle = Arc::clone(&db.worker_lifecycle);

            // Two disjoint L2 files give `compute_split_points` an interior split,
            // forcing `execute_compaction_io` onto the `thread::scope` parallel path
            // once an overlapping L1 file pushes L1 over its 128-byte budget.
            assert_eq!(db.ingest_sorted([(b"a0", b"1"), (b"m0", b"2")]).unwrap(), 2);
            let reopen_opts = DbOptions::default()
                .with_num_levels(3)
                .with_max_subcompactions(2)
                .with_max_bytes_for_level_base(128);
            assert_eq!(db.ingest_sorted([(b"n0", b"3"), (b"z0", b"4")]).unwrap(), 2);
            db.put(b"b0", &[b'x'; 256]).unwrap();
            db.put(b"y0", &[b'y'; 256]).unwrap();
            db.flush().unwrap();

            upgraded_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("parallel subcompaction never entered filter callback");
            drop(db);
            release_tx.send(()).unwrap();

            let (done_tx, done_rx) = mpsc::channel();
            let waiter = thread::spawn(move || {
                lifecycle.wait_until_stopped();
                done_tx.send(()).unwrap();
            });
            done_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("workers deadlocked after subcompaction callback dropped final Arc<DB>");
            waiter.join().unwrap();
            assert!(
                lock_held.load(Ordering::Acquire),
                "LOCK must remain held until worker teardown completes"
            );

            let reopened = DB::open(reopen_opts, dir.path()).unwrap();
            assert_eq!(
                reopened.get(b"b0").unwrap().as_deref(),
                Some(&[b'x'; 256][..])
            );
            assert_eq!(
                reopened.get(b"y0").unwrap().as_deref(),
                Some(&[b'y'; 256][..])
            );
            reopened.close().unwrap();
        }

        // Ordinary `DB::drop` and crash teardown from the same starting state.
        run(false);
        run(true);
    }

    /// Regression: a callback-initiated crash can begin while the flush worker
    /// is between a shutdown check and standby publication. The unused
    /// 0-byte standby WAL must survive on disk for recovery; neither the
    /// resuming worker nor the deferred crash teardown may unlink it.
    fn crash_teardown_keeps_the_standby_wal(late: bool) {
        use std::sync::mpsc;

        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            DB::open(
                DbOptions::default().with_write_buffer_size(8 << 10),
                dir.path(),
            )
            .unwrap(),
        );
        let active_wal = db.inner.lock().wal_number;
        let lifecycle = Arc::clone(&db.worker_lifecycle);
        let builds = Arc::clone(&db.read.builds);

        let (paused_tx, paused_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let pause = move || {
            paused_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        };
        if late {
            // After the final shutdown/crash re-check: the worker still
            // publishes, so the deferred crash teardown must abandon the slot
            // instead of unlinking it.
            db.flush_queue.on_before_publish_standby_slot(pause);
        } else {
            db.flush_queue.on_before_publish_standby(pause);
        }

        // Cross half of the write buffer without filling it: the flush worker
        // creates a 0-byte standby WAL and pauses before publishing the slot.
        db.put_with_options(
            &WriteOptions::default().with_durability(DurabilityMode::WalSync),
            b"durable",
            &[b'x'; 4500],
        )
        .unwrap();
        paused_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("flush worker never reached standby publication");

        let standby_path = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .find(|path| {
                path.extension().and_then(|ext| ext.to_str()) == Some("wal")
                    && path
                        .file_stem()
                        .and_then(|stem| stem.to_str())
                        .and_then(|stem| stem.parse::<u64>().ok())
                        .is_some_and(|number| number > active_wal)
            })
            .expect("the standby WAL was not created");
        assert_eq!(fs::metadata(&standby_path).unwrap().len(), 0);

        // Consume the final DB handle on a thread registered as an SST build
        // callback, so `simulate_crash` defers teardown to the last worker
        // exit instead of joining itself.
        let (crashed_tx, crashed_rx) = mpsc::channel();
        let crash = thread::spawn(move || {
            let _build = builds.enter();
            let db = Arc::try_unwrap(db)
                .unwrap_or_else(|_| panic!("the callback must hold the final DB handle"));
            db.simulate_crash();
            crashed_tx.send(()).unwrap();
        });
        crashed_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("simulate_crash did not return");
        release_tx.send(()).unwrap();

        let (done_tx, done_rx) = mpsc::channel();
        let waiter = thread::spawn(move || {
            lifecycle.wait_until_stopped();
            done_tx.send(()).unwrap();
        });
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("crash teardown did not complete");
        waiter.join().unwrap();
        crash.join().unwrap();

        assert!(
            standby_path.is_file(),
            "a crash must leave the unused standby WAL on disk for recovery"
        );
        assert_eq!(fs::metadata(&standby_path).unwrap().len(), 0);

        // Recovery observes the durable write and unlinks the 0-byte orphan.
        let reopened = DB::open(
            DbOptions::default().with_write_buffer_size(8 << 10),
            dir.path(),
        )
        .unwrap();
        assert_eq!(
            reopened.get(b"durable").unwrap().as_deref(),
            Some(&[b'x'; 4500][..])
        );
        assert!(
            !standby_path.exists(),
            "writable recovery must unlink the unused 0-byte standby WAL"
        );
        reopened.close().unwrap();
    }

    #[test]
    fn crash_teardown_from_callback_keeps_the_standby_wal_for_recovery() {
        crash_teardown_keeps_the_standby_wal(false);
    }

    /// The crash begins after the worker's final shutdown/crash re-check, so
    /// the worker still publishes the slot. Only the deferred crash teardown
    /// can keep that published standby WAL on disk.
    #[test]
    fn crash_teardown_after_the_standby_recheck_keeps_the_standby_wal() {
        crash_teardown_keeps_the_standby_wal(true);
    }

    /// Regression: the crash can also begin after the final re-check when the
    /// resuming worker discards the standby instead of publishing it (a
    /// concurrent rotation already advanced the WAL number past the standby).
    /// The discard branch must re-read crash mode rather than trust the cached
    /// value, or it unlinks the 0-byte file recovery expects.
    #[test]
    fn crash_teardown_discarding_a_stale_standby_keeps_the_standby_wal() {
        use std::sync::mpsc;

        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            DB::open(
                DbOptions::default().with_write_buffer_size(8 << 10),
                dir.path(),
            )
            .unwrap(),
        );
        let active_wal = db.inner.lock().wal_number;
        let lifecycle = Arc::clone(&db.worker_lifecycle);
        let builds = Arc::clone(&db.read.builds);
        let inner = Arc::clone(&db.inner);

        let (paused_tx, paused_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        // Make the new standby stale after the final re-check, then pause at
        // the actual discard boundary, after entering the discard branch.
        db.flush_queue.on_before_publish_standby_slot(move || {
            inner.lock().wal_number = u64::MAX;
        });
        db.flush_queue.on_before_discard_standby(move || {
            paused_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        });

        db.put_with_options(
            &WriteOptions::default().with_durability(DurabilityMode::WalSync),
            b"durable",
            &[b'x'; 4500],
        )
        .unwrap();
        paused_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("flush worker never reached standby publication");

        let standby_path = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .find(|path| {
                path.extension().and_then(|ext| ext.to_str()) == Some("wal")
                    && path
                        .file_stem()
                        .and_then(|stem| stem.to_str())
                        .and_then(|stem| stem.parse::<u64>().ok())
                        .is_some_and(|number| number > active_wal)
            })
            .expect("the standby WAL was not created");
        assert_eq!(fs::metadata(&standby_path).unwrap().len(), 0);

        let (crashed_tx, crashed_rx) = mpsc::channel();
        let crash = thread::spawn(move || {
            let _build = builds.enter();
            let db = Arc::try_unwrap(db)
                .unwrap_or_else(|_| panic!("the callback must hold the final DB handle"));
            db.simulate_crash();
            crashed_tx.send(()).unwrap();
        });
        crashed_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("simulate_crash did not return");
        release_tx.send(()).unwrap();

        let (done_tx, done_rx) = mpsc::channel();
        let waiter = thread::spawn(move || {
            lifecycle.wait_until_stopped();
            done_tx.send(()).unwrap();
        });
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("crash teardown did not complete");
        waiter.join().unwrap();
        crash.join().unwrap();

        assert!(
            standby_path.is_file(),
            "a crash must leave the discarded standby WAL on disk for recovery"
        );
        assert_eq!(fs::metadata(&standby_path).unwrap().len(), 0);

        // Recovery still sees the durable write and cleans up the orphan.
        let reopened = DB::open(
            DbOptions::default().with_write_buffer_size(8 << 10),
            dir.path(),
        )
        .unwrap();
        assert_eq!(
            reopened.get(b"durable").unwrap().as_deref(),
            Some(&[b'x'; 4500][..])
        );
        reopened.close().unwrap();
    }

    #[test]
    fn zero_log_number_with_live_sst_rejects_recovery_before_wal_replay_or_tail_repair() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();

        let sst_path = path.join("000004.sst");
        let sst_meta = {
            let mut b = TableBuilder::new(&sst_path, TableBuildOptions::default()).unwrap();
            let ik = types::InternalKey::new(b"k", 2, ValueType::Value);
            b.add(ik.as_bytes(), b"new").unwrap();
            let res = b.finish().unwrap();
            flush::file_metadata((4, res))
        };

        let wal_path = path.join("000002.wal");
        {
            let mut batch = WriteBatch::new();
            batch.put(b"k", b"old");
            let mut wal = WalWriter::new(&wal_path).unwrap();
            wal.add_record_parts(&[&batch.wal_header(1), &batch.payload])
                .unwrap();
            wal.sync().unwrap();
        }

        let mut vs = VersionSet::create(path, DbOptions::default().num_levels).unwrap();
        let mut edit = VersionEdit::new();
        edit.add_file(0, sst_meta);
        edit.set_last_sequence(2);
        edit.set_next_file_number(5);
        vs.log_and_apply(edit).unwrap();
        let manifest_path = path.join(format!("MANIFEST-{:06}", vs.manifest_number()));
        drop(vs);

        // Append a zero-padded torn fragment header so any premature writable
        // MANIFEST tail truncation would shrink the file.
        let mut manifest_bytes = fs::read(&manifest_path).unwrap();
        manifest_bytes.extend([0u8, 0u8]);
        fs::write(&manifest_path, &manifest_bytes).unwrap();
        let sst_bytes = fs::read(&sst_path).unwrap();
        let wal_bytes = fs::read(&wal_path).unwrap();

        for res in [
            DB::open_read_only(path),
            DB::open(DbOptions::default(), path),
        ] {
            assert_eq!(res.err().unwrap().kind(), ErrorKind::Corruption);
            assert_eq!(fs::read(&manifest_path).unwrap(), manifest_bytes);
            assert_eq!(fs::read(&sst_path).unwrap(), sst_bytes);
            assert_eq!(fs::read(&wal_path).unwrap(), wal_bytes);
        }
    }

    #[test]
    fn close_interrupts_rate_limited_background_compaction_sleep() {
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions::default()
            .with_compression(crate::CompressionType::None)
            .with_l0_compaction_trigger(2)
            .with_rate_limiter_bytes_per_sec(100);
        let db = DB::open(opts, dir.path()).unwrap();
        // Leave the rate-limited L0 drain to the background worker.
        db.put(b"k", &[b'a'; 32 * 1024]).unwrap();
        db.flush_generation().unwrap();
        db.put(b"k", &[b'b'; 32 * 1024]).unwrap();
        db.flush_generation().unwrap();

        let enter_deadline = Instant::now() + Duration::from_secs(5);
        while !db.rate_limiter.has_inflight_debt() {
            assert!(
                Instant::now() < enter_deadline,
                "background compaction never entered rate-limiter sleep"
            );
            thread::sleep(Duration::from_millis(5));
        }

        let (close_tx, close_rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            db.close().unwrap();
            let _ = close_tx.send(());
        });
        close_rx
            .recv_timeout(Duration::from_millis(800))
            .expect("DB::close stalled behind uninterruptible RateLimiter sleep");
    }

    #[test]
    fn close_interrupts_rate_limited_compact_sleep() {
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions::default()
            .with_compression(crate::CompressionType::None)
            .with_l0_compaction_trigger(usize::MAX)
            .with_rate_limiter_bytes_per_sec(100);
        let db = Arc::new(DB::open(opts, dir.path()).unwrap());
        db.put(b"k", &[b'a'; 32 * 1024]).unwrap();
        db.flush_generation().unwrap();
        db.put(b"k", &[b'b'; 32 * 1024]).unwrap();
        db.flush_generation().unwrap();

        let (compact_tx, compact_rx) = std::sync::mpsc::channel();
        let db_compact = Arc::clone(&db);
        let compact_handle = thread::spawn(move || {
            let res = db_compact.compact();
            let _ = compact_tx.send(res);
        });

        let enter_deadline = Instant::now() + Duration::from_secs(5);
        while !db.rate_limiter.has_inflight_debt() {
            assert!(
                Instant::now() < enter_deadline,
                "compact() never entered rate-limiter sleep"
            );
            thread::sleep(Duration::from_millis(5));
        }

        let (close_tx, close_rx) = std::sync::mpsc::channel();
        let db_close = Arc::clone(&db);
        let close_handle = thread::spawn(move || {
            let res = db_close.close();
            let _ = close_tx.send(res);
        });

        let close_res = match close_rx.recv_timeout(Duration::from_millis(800)) {
            Ok(res) => res,
            Err(_) => {
                db.rate_limiter.stop();
                panic!("DB::close stalled waiting on rate-limited compact()");
            }
        };
        close_res.unwrap();
        compact_rx
            .recv_timeout(Duration::from_millis(800))
            .expect("compact() did not finish promptly after DB::close")
            .unwrap();
        close_handle.join().unwrap();
        compact_handle.join().unwrap();
    }

    #[test]
    fn close_interrupts_rate_limited_compact_range_sleep() {
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions::default()
            .with_compression(crate::CompressionType::None)
            .with_l0_compaction_trigger(usize::MAX)
            .with_rate_limiter_bytes_per_sec(100);
        let db = Arc::new(DB::open(opts, dir.path()).unwrap());
        db.put(b"k", &[b'a'; 32 * 1024]).unwrap();
        db.flush_generation().unwrap();
        db.put(b"k", &[b'b'; 32 * 1024]).unwrap();
        db.flush_generation().unwrap();

        let (compact_tx, compact_rx) = std::sync::mpsc::channel();
        let db_compact = Arc::clone(&db);
        let compact_handle = thread::spawn(move || {
            let res = db_compact.compact_range(Some(b"a"), Some(b"z"));
            let _ = compact_tx.send(res);
        });

        let enter_deadline = Instant::now() + Duration::from_secs(5);
        while !db.rate_limiter.has_inflight_debt() {
            assert!(
                Instant::now() < enter_deadline,
                "compact_range() never entered rate-limiter sleep"
            );
            thread::sleep(Duration::from_millis(5));
        }

        let (close_tx, close_rx) = std::sync::mpsc::channel();
        let db_close = Arc::clone(&db);
        let close_handle = thread::spawn(move || {
            let res = db_close.close();
            let _ = close_tx.send(res);
        });

        let close_res = match close_rx.recv_timeout(Duration::from_millis(800)) {
            Ok(res) => res,
            Err(_) => {
                db.rate_limiter.stop();
                panic!("DB::close stalled waiting on rate-limited compact_range()");
            }
        };
        close_res.unwrap();
        compact_rx
            .recv_timeout(Duration::from_millis(800))
            .expect("compact_range() did not finish promptly after DB::close")
            .unwrap();
        close_handle.join().unwrap();
        compact_handle.join().unwrap();
    }

    #[test]
    fn close_interrupts_rate_limited_write_stall_sleep() {
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions::default()
            .with_compression(crate::CompressionType::None)
            .with_l0_compaction_trigger(usize::MAX)
            .with_l0_slowdown_trigger(2)
            .with_l0_stop_trigger(2)
            .with_rate_limiter_bytes_per_sec(100);
        let db = Arc::new(DB::open(opts, dir.path()).unwrap());
        db.put(b"k", &[b'a'; 32 * 1024]).unwrap();
        db.flush_generation().unwrap();
        db.put(b"k", &[b'b'; 32 * 1024]).unwrap();
        db.flush_generation().unwrap();

        let (write_tx, write_rx) = std::sync::mpsc::channel();
        let db_write = Arc::clone(&db);
        let write_handle = thread::spawn(move || {
            let res = db_write.put(b"k2", b"v2");
            let _ = write_tx.send(res);
        });

        let enter_deadline = Instant::now() + Duration::from_secs(5);
        while !db.rate_limiter.has_inflight_debt() {
            assert!(
                Instant::now() < enter_deadline,
                "write-stall drain_l0 never entered rate-limiter sleep"
            );
            thread::sleep(Duration::from_millis(5));
        }

        let (close_tx, close_rx) = std::sync::mpsc::channel();
        let db_close = Arc::clone(&db);
        let close_handle = thread::spawn(move || {
            let res = db_close.close();
            let _ = close_tx.send(res);
        });

        let close_res = match close_rx.recv_timeout(Duration::from_millis(800)) {
            Ok(res) => res,
            Err(_) => {
                db.rate_limiter.stop();
                panic!("DB::close stalled waiting on rate-limited write-stall L0 drain");
            }
        };
        close_res.unwrap();
        let write_err = write_rx
            .recv_timeout(Duration::from_millis(800))
            .expect("stalled writer did not finish promptly after DB::close")
            .unwrap_err();
        assert_eq!(write_err.kind(), ErrorKind::DbClosed);
        close_handle.join().unwrap();
        write_handle.join().unwrap();
    }

    #[test]
    fn close_interrupts_compact_waiting_on_rate_limited_background_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions::default()
            .with_compression(crate::CompressionType::None)
            .with_l0_compaction_trigger(2)
            .with_rate_limiter_bytes_per_sec(100);
        let db = Arc::new(DB::open(opts, dir.path()).unwrap());
        db.put(b"k", &[b'a'; 32 * 1024]).unwrap();
        db.flush_generation().unwrap();
        db.put(b"k", &[b'b'; 32 * 1024]).unwrap();
        db.flush_generation().unwrap();

        let enter_deadline = Instant::now() + Duration::from_secs(5);
        while !db.rate_limiter.has_inflight_debt() {
            assert!(
                Instant::now() < enter_deadline,
                "background compaction never entered rate-limiter sleep"
            );
            thread::sleep(Duration::from_millis(5));
        }

        let (compact_tx, compact_rx) = std::sync::mpsc::channel();
        let db_compact = Arc::clone(&db);
        let compact_handle = thread::spawn(move || {
            let res = db_compact.compact();
            let _ = compact_tx.send(res);
        });

        let enter_maint = Instant::now() + Duration::from_secs(5);
        while db.maintenance.lock().active == 0 {
            assert!(
                Instant::now() < enter_maint,
                "compact() never entered maintenance"
            );
            thread::sleep(Duration::from_millis(5));
        }

        let (close_tx, close_rx) = std::sync::mpsc::channel();
        let db_close = Arc::clone(&db);
        let close_handle = thread::spawn(move || {
            let res = db_close.close();
            let _ = close_tx.send(res);
        });

        let close_res = match close_rx.recv_timeout(Duration::from_millis(800)) {
            Ok(res) => res,
            Err(_) => {
                db.rate_limiter.stop();
                panic!("DB::close stalled while compact() waited on rate-limited background job");
            }
        };
        close_res.unwrap();
        compact_rx
            .recv_timeout(Duration::from_millis(800))
            .expect("compact() did not finish promptly after DB::close")
            .unwrap();
        close_handle.join().unwrap();
        compact_handle.join().unwrap();
    }

    #[test]
    fn snapshot_around_level_rewrite_retains_pending_dead_key_sweep() {
        use crate::options::BlockPropertyCollector;
        use std::sync::mpsc;

        type GateStep = (mpsc::Sender<()>, mpsc::Receiver<()>);

        struct TwoStepCollector {
            steps: Arc<Mutex<VecDeque<GateStep>>>,
        }
        impl BlockPropertyCollector for TwoStepCollector {
            fn add(&mut self, key: &[u8]) {
                if key == b"z_gate"
                    && let Some((entered_tx, release_rx)) = self.steps.lock().pop_front()
                {
                    let _ = entered_tx.send(());
                    release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                }
            }
            fn finish_block(&mut self) -> Vec<u8> {
                Vec::new()
            }
            fn name(&self) -> &str {
                "two-step-sweep-gate"
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let steps: Arc<Mutex<VecDeque<GateStep>>> = Arc::new(Mutex::new(VecDeque::new()));
        let steps_factory = Arc::clone(&steps);
        let opts = DbOptions {
            num_levels: 2,
            max_background_compactions: 1,
            l0_compaction_trigger: usize::MAX,
            l0_slowdown_trigger: usize::MAX,
            l0_stop_trigger: usize::MAX,
            lazy_delete_compaction_threshold: 1,
            block_property_collectors: vec![Arc::new(move || {
                Box::new(TwoStepCollector {
                    steps: Arc::clone(&steps_factory),
                })
            })],
            ..Default::default()
        };
        let db = DB::open(opts, dir.path()).unwrap();
        assert_eq!(db.ingest_sorted([(b"a_dead", b"v")]).unwrap(), 1);
        assert_eq!(db.ingest_sorted([(b"z_gate", b"g")]).unwrap(), 1);

        let startup_deadline = Instant::now() + Duration::from_secs(5);
        while db.dead_key_sweep.completed_passes.load(Ordering::Acquire) < 1 {
            assert!(
                Instant::now() < startup_deadline,
                "startup compaction pass did not complete"
            );
            thread::sleep(Duration::from_millis(2));
        }

        let (iter1_tx, iter1_rx) = mpsc::channel();
        let (go1_tx, go1_rx) = mpsc::channel();
        let (iter2_tx, iter2_rx) = mpsc::channel();
        let (go2_tx, go2_rx) = mpsc::channel();
        {
            let mut q = steps.lock();
            q.push_back((iter1_tx, go1_rx));
            q.push_back((iter2_tx, go2_rx));
        }

        db.lazy_delete(b"a_dead");
        iter1_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("sweep pass never entered first L1 rewrite");

        // Snapshot arrives after `blocked_by_snapshot` was sampled before L1
        // started; iteration 1 discards its filtered output and retries L1.
        let snap = db.snapshot();
        go1_tx.send(()).unwrap();

        iter2_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("sweep pass never retried L1 under active snapshot");

        // Reader releases `snapshot_list` before L1's post-check, then is
        // preempted before calling `retry_after_snapshot_release()`.
        let seq = snap.sequence();
        mem::forget(snap);
        db.snapshot_list.release(seq);
        go2_tx.send(()).unwrap();

        let pass_deadline = Instant::now() + Duration::from_secs(5);
        while db.dead_key_sweep.completed_passes.load(Ordering::Acquire) < 2 {
            assert!(Instant::now() < pass_deadline, "sweep pass did not finish");
            thread::sleep(Duration::from_millis(2));
        }
        if db.dead_key_sweep.retry_after_snapshot_release() {
            db.read.signal_compaction();
        }

        let sweep_deadline = Instant::now() + Duration::from_millis(500);
        while db.get(b"a_dead").unwrap().is_some() {
            assert!(
                Instant::now() < sweep_deadline,
                "dead key remained in L1 after snapshot release because sweep state dropped to Idle"
            );
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(db.get(b"z_gate").unwrap().as_deref(), Some(b"g".as_slice()));
        db.close().unwrap();
    }

    #[test]
    fn compact_and_sweep_signal_pending_organic_compaction_on_over_budget_levels() {
        let wait_until_settled = |db: &DB, label: &str| {
            let deadline = Instant::now() + Duration::from_millis(400);
            while db.get_property("compaction-pending").as_deref() != Some("0") {
                assert!(
                    Instant::now() < deadline,
                    "{label}: over-budget level left compaction-pending=1 with idle workers"
                );
                thread::sleep(Duration::from_millis(5));
            }
        };

        // 1. `compact_range` splitting an L0 SST leaves an out-of-range output
        //    in L1 that exceeds `max_bytes_for_level_base`.
        {
            let dir = tempfile::tempdir().unwrap();
            let db = DB::open(
                DbOptions::default()
                    .with_num_levels(3)
                    .with_block_size(256)
                    .with_l0_compaction_trigger(8)
                    .with_target_file_size_base(512)
                    .with_max_bytes_for_level_base(512)
                    .with_compression(crate::CompressionType::None),
                dir.path(),
            )
            .unwrap();
            let startup_deadline = Instant::now() + Duration::from_secs(5);
            while db.dead_key_sweep.completed_passes.load(Ordering::Acquire) < 1 {
                assert!(Instant::now() < startup_deadline);
                thread::sleep(Duration::from_millis(2));
            }
            db.put(b"a", &[b'1'; 1024]).unwrap();
            db.put(b"z", &[b'2'; 1024]).unwrap();
            db.flush().unwrap();
            db.put(b"a", &[b'3'; 1024]).unwrap();
            db.flush().unwrap();
            assert_eq!(db.get_property("compaction-pending").as_deref(), Some("0"));

            db.compact_range(Some(b"a"), Some(b"b")).unwrap();
            wait_until_settled(&db, "compact_range");
            db.close().unwrap();
        }

        // 2. `compact()` (`force_compact_all`) draining L0 into L1 leaves L1
        //    above `max_bytes_for_level_base`.
        {
            let dir = tempfile::tempdir().unwrap();
            let db = DB::open(
                DbOptions::default()
                    .with_num_levels(3)
                    .with_block_size(256)
                    .with_l0_compaction_trigger(8)
                    .with_target_file_size_base(512)
                    .with_max_bytes_for_level_base(512)
                    .with_compression(crate::CompressionType::None),
                dir.path(),
            )
            .unwrap();
            let startup_deadline = Instant::now() + Duration::from_secs(5);
            while db.dead_key_sweep.completed_passes.load(Ordering::Acquire) < 1 {
                assert!(Instant::now() < startup_deadline);
                thread::sleep(Duration::from_millis(2));
            }
            db.put(b"a", &[b'1'; 1024]).unwrap();
            db.flush().unwrap();
            db.put(b"z", &[b'2'; 1024]).unwrap();
            db.flush().unwrap();
            assert_eq!(db.get_property("compaction-pending").as_deref(), Some("0"));

            db.compact().unwrap();
            wait_until_settled(&db, "compact");
            db.close().unwrap();
        }

        // 3. Background dead-key sweep falling back to `move_l0` pushes L1 over
        //    `max_bytes_for_level_base` without an organic wakeup.
        {
            let dir = tempfile::tempdir().unwrap();
            let db = DB::open(
                DbOptions {
                    num_levels: 3,
                    max_background_compactions: 1,
                    l0_compaction_trigger: 8,
                    target_file_size_base: 512,
                    max_bytes_for_level_base: 512,
                    compression: crate::CompressionType::None,
                    lazy_delete_compaction_threshold: 1,
                    ..Default::default()
                },
                dir.path(),
            )
            .unwrap();
            let startup_deadline = Instant::now() + Duration::from_secs(5);
            while db.dead_key_sweep.completed_passes.load(Ordering::Acquire) < 1 {
                assert!(Instant::now() < startup_deadline);
                thread::sleep(Duration::from_millis(2));
            }
            db.put(b"d_dead", &[b'd'; 256]).unwrap();
            db.flush().unwrap();
            db.put(b"k_keep", &[b'k'; 1024]).unwrap();
            db.flush().unwrap();
            db.put(b"inflight", b"v").unwrap();
            let frozen = db.freeze_memtable().unwrap();

            db.lazy_delete(b"d_dead");
            let defer_deadline = Instant::now() + Duration::from_secs(5);
            while db.dead_key_sweep.completed_passes.load(Ordering::Acquire) < 2 {
                assert!(Instant::now() < defer_deadline);
                thread::sleep(Duration::from_millis(2));
            }
            db.flush_context().flush(&frozen).unwrap();

            let finish_deadline = Instant::now() + Duration::from_secs(5);
            while db.get(b"d_dead").unwrap().is_some() {
                assert!(Instant::now() < finish_deadline);
                thread::sleep(Duration::from_millis(2));
            }
            wait_until_settled(&db, "dead_key_sweep move_l0");
            db.close().unwrap();
        }
    }

    #[test]
    fn write_and_snapshot_intra_group_registrations_respect_range_stripe_limit() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.snapshot_list
            .range_stripe_limit
            .store(3, Ordering::Relaxed);

        let mut requests = [0, 1, 2, 3].map(|_| {
            let mut batch = WriteBatch::new();
            batch.delete_range(b"a", b"z");
            WriteRequest {
                batch,
                kind: WriteRequestKind::Batch,
                no_slowdown: false,
                durability: DurabilityMode::WalAsync,
                wants_snapshot: true,
                wants_report: false,
                waiter: None,
                result: None,
                snapshot: None,
                report: None,
                state: AtomicU8::new(REQ_QUEUED),
            }
        });
        let mut completed = false;
        db.write_batch_group(
            &requests.each_mut().map(from_mut),
            std::ptr::null_mut(),
            &mut completed,
        )
        .unwrap();

        let mut kept_snapshots = Vec::new();
        for req in &mut requests[..3] {
            assert!(req.result.is_none());
            kept_snapshots.push(req.snapshot.take().expect("admitted snapshot"));
        }
        assert_eq!(
            requests[3].result.take().unwrap().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert!(requests[3].snapshot.is_none());
        assert_eq!(db.read.current_sequence(), 3);

        db.flush().unwrap();
        let version = db.inner.lock().versions.current();
        let ranges = version.level_files(0)[0]
            .reader
            .get_range_tombstones()
            .unwrap();
        let mut seqs: Vec<_> = ranges.into_iter().map(|(_, _, s)| s).collect();
        seqs.sort_unstable();
        assert_eq!(seqs, vec![1, 2, 3]);
        drop(kept_snapshots);
    }

    #[test]
    fn write_report_excludes_wal_fence_from_group_size_and_leader_flag() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.write_with_options(
            &WriteOptions::default().with_durability(DurabilityMode::WalAsync),
            {
                let mut b = WriteBatch::new();
                b.put(b"seed", b"0");
                b
            },
        )
        .unwrap();
        let target_seq = db.read.current_sequence();
        assert!(db.synced_wal_seq.load(Ordering::Acquire) < target_seq);

        let mut fence = WriteRequest {
            kind: WriteRequestKind::WalFence { target_seq },
            no_slowdown: false,
            batch: WriteBatch::new(),
            durability: DurabilityMode::DisableWal,
            wants_snapshot: false,
            wants_report: false,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        };
        let mut batch_req = {
            let mut b = WriteBatch::new();
            b.put(b"k1", b"v1");
            WriteRequest {
                kind: WriteRequestKind::Batch,
                no_slowdown: false,
                batch: b,
                durability: DurabilityMode::WalSync,
                wants_snapshot: false,
                wants_report: true,
                waiter: None,
                result: None,
                snapshot: None,
                report: None,
                state: AtomicU8::new(REQ_QUEUED),
            }
        };
        let fence_ptr = from_mut(&mut fence);
        let batch_ptr = from_mut(&mut batch_req);
        let mut completed = false;
        db.write_batch_group(&[fence_ptr, batch_ptr], fence_ptr, &mut completed)
            .unwrap();

        let report = batch_req.report.take().expect("batch report");
        assert_eq!(report.group_size, 1);
        assert!(report.is_leader);
        assert_eq!(report.sequence, target_seq + 1);
    }

    /// At sequence exhaustion a put needs a sequence it cannot reserve and is
    /// refused, but the grouped zero-operation fence still syncs and advances
    /// the durable watermark without touching the WAL or committed sequence.
    #[test]
    fn grouped_fence_succeeds_when_sequence_space_is_exhausted() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.sequence
            .store(MAX_SEQUENCE_NUMBER + 1, Ordering::Release);
        db.read
            .committed_sequence
            .store(MAX_SEQUENCE_NUMBER, Ordering::Release);
        db.synced_wal_seq
            .store(MAX_SEQUENCE_NUMBER - 1, Ordering::Release);
        let wal_path = dir
            .path()
            .join(format!("{:06}.wal", db.inner.lock().wal_number));
        let wal_before = fs::metadata(&wal_path).unwrap().len();

        let mut put = {
            let mut batch = WriteBatch::new();
            batch.put(b"refused", b"value");
            WriteRequest {
                kind: WriteRequestKind::Batch,
                no_slowdown: false,
                batch,
                durability: DurabilityMode::WalAsync,
                wants_snapshot: false,
                wants_report: false,
                waiter: None,
                result: None,
                snapshot: None,
                report: None,
                state: AtomicU8::new(REQ_QUEUED),
            }
        };
        let mut fence = WriteRequest {
            kind: WriteRequestKind::WalFence {
                target_seq: MAX_SEQUENCE_NUMBER,
            },
            no_slowdown: false,
            batch: WriteBatch::new(),
            durability: DurabilityMode::DisableWal,
            wants_snapshot: false,
            wants_report: false,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        };
        let put_ptr = from_mut(&mut put);
        let fence_ptr = from_mut(&mut fence);
        let mut completed = false;
        db.write_batch_group(&[put_ptr, fence_ptr], fence_ptr, &mut completed)
            .unwrap();

        assert_eq!(
            put.result.take().unwrap().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert!(fence.result.is_none(), "the fence is still admitted");
        assert_eq!(db.read.current_sequence(), MAX_SEQUENCE_NUMBER);
        assert_eq!(
            db.synced_wal_seq.load(Ordering::Acquire),
            MAX_SEQUENCE_NUMBER
        );
        assert_eq!(
            fs::metadata(&wal_path).unwrap().len(),
            wal_before,
            "a refused group must not append WAL records"
        );
        assert!(db.get(b"refused").unwrap().is_none());
    }

    /// With one sequence left, the earlier FIFO put reserves it and is written
    /// to the WAL; only the later request that needs a second sequence is
    /// refused, and a grouped fence still syncs.
    #[test]
    fn partial_fit_group_admits_earlier_put_and_rejects_only_the_overflow() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.sequence.store(MAX_SEQUENCE_NUMBER, Ordering::Release);
        db.read
            .committed_sequence
            .store(MAX_SEQUENCE_NUMBER - 1, Ordering::Release);
        db.synced_wal_seq
            .store(MAX_SEQUENCE_NUMBER - 2, Ordering::Release);
        let wal_path = dir
            .path()
            .join(format!("{:06}.wal", db.inner.lock().wal_number));
        let wal_before = fs::metadata(&wal_path).unwrap().len();

        let request = |key: &[u8], value: &[u8]| {
            let mut batch = WriteBatch::new();
            batch.put(key, value);
            WriteRequest {
                kind: WriteRequestKind::Batch,
                no_slowdown: false,
                batch,
                durability: DurabilityMode::WalAsync,
                wants_snapshot: false,
                wants_report: false,
                waiter: None,
                result: None,
                snapshot: None,
                report: None,
                state: AtomicU8::new(REQ_QUEUED),
            }
        };
        let mut fitted = request(b"fitted", b"value");
        let mut overflow = request(b"overflow", b"value");
        let mut fence = WriteRequest {
            kind: WriteRequestKind::WalFence {
                target_seq: MAX_SEQUENCE_NUMBER - 1,
            },
            no_slowdown: false,
            batch: WriteBatch::new(),
            durability: DurabilityMode::DisableWal,
            wants_snapshot: false,
            wants_report: false,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        };
        let fitted_ptr = from_mut(&mut fitted);
        let overflow_ptr = from_mut(&mut overflow);
        let fence_ptr = from_mut(&mut fence);
        let mut completed = false;
        db.write_batch_group(
            &[fitted_ptr, overflow_ptr, fence_ptr],
            fence_ptr,
            &mut completed,
        )
        .unwrap();

        assert!(fitted.result.is_none(), "the earlier put is admitted");
        assert_eq!(
            overflow.result.take().unwrap().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert!(fence.result.is_none());
        assert_eq!(db.read.current_sequence(), MAX_SEQUENCE_NUMBER);
        assert_eq!(db.sequence.load(Ordering::Acquire), MAX_SEQUENCE_NUMBER + 1);
        assert_eq!(
            db.synced_wal_seq.load(Ordering::Acquire),
            MAX_SEQUENCE_NUMBER
        );
        assert!(
            fs::metadata(&wal_path).unwrap().len() > wal_before,
            "the admitted put must append its WAL record"
        );
        assert_eq!(
            db.get(b"fitted").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
        assert!(db.get(b"overflow").unwrap().is_none());
    }

    #[test]
    fn range_rejected_request_does_not_exhaust_same_key_budget_for_peer_and_driver_is_leader() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.snapshot_list
            .range_stripe_limit
            .store(2, Ordering::Relaxed);

        let hot_key = vec![b'k'; 1024 * 1024];
        let mut snaps = Vec::new();
        // Preload 30 versions of `hot_key` (~30 MiB metadata charge, below 32 MiB limit)
        // and retain 2 distinct snapshots so the next range deletion hits `range_stripe_limit = 2`.
        for i in 0..30u8 {
            db.put(&hot_key, &[i]).unwrap();
            if i < 2 {
                snaps.push(db.snapshot());
            }
        }

        // Request A: `put(hot_key)` + `delete_range("r0", "r1")` -> rejected by range stripes.
        let mut batch_a = WriteBatch::new();
        batch_a.put(&hot_key, b"from_a");
        batch_a.delete_range(b"r0", b"r1");
        let mut req_a = WriteRequest {
            kind: WriteRequestKind::Batch,
            no_slowdown: false,
            batch: batch_a,
            durability: DurabilityMode::WalSync,
            wants_snapshot: false,
            wants_report: false,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        };

        // Request B (the group driver): `put(hot_key)` (version 31 <= 31 max, valid!)
        let mut batch_b = WriteBatch::new();
        batch_b.put(&hot_key, b"from_b");
        let mut req_b = WriteRequest {
            kind: WriteRequestKind::Batch,
            no_slowdown: false,
            batch: batch_b,
            durability: DurabilityMode::WalSync,
            wants_snapshot: false,
            wants_report: true,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        };

        // Also test `[admitted_unreported, driver_reported]` so `self_ptr` gets `is_leader == true`.
        let mut batch_c = WriteBatch::new();
        batch_c.put(b"other", b"ok");
        let mut req_c = WriteRequest {
            kind: WriteRequestKind::Batch,
            no_slowdown: false,
            batch: batch_c,
            durability: DurabilityMode::WalSync,
            wants_snapshot: false,
            wants_report: false,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        };

        let ptr_a = from_mut(&mut req_a);
        let ptr_c = from_mut(&mut req_c);
        let ptr_b = from_mut(&mut req_b);
        let mut completed = false;
        db.write_batch_group(&[ptr_a, ptr_c, ptr_b], ptr_b, &mut completed)
            .unwrap();

        assert_eq!(
            req_a.result.take().unwrap().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert!(req_c.result.is_none(), "req_c succeeded via default_result");
        assert!(req_b.result.is_none(), "req_b succeeded via default_result");
        let rep_b = req_b.report.take().expect("driver report");
        assert_eq!(rep_b.group_size, 2);
        assert!(
            rep_b.is_leader,
            "driving batch caller must be marked is_leader even when queued behind an earlier batch"
        );
        assert_eq!(
            db.get(&hot_key).unwrap().as_deref(),
            Some(b"from_b".as_slice())
        );
        drop(snaps);
    }

    /// A request refused for sequence capacity must not charge peer same-key
    /// metadata budget, or a later request that fits both limits is rejected.
    #[test]
    fn sequence_refused_request_does_not_exhaust_same_key_budget_for_peer() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        let hot_key = vec![b'k'; 1024 * 1024];
        // 30 versions leave room for exactly one more version of `hot_key`
        // under `META_BLOCK_SPLIT_THRESHOLD`.
        for i in 0..30u8 {
            db.put(&hot_key, &[i]).unwrap();
        }

        // One sequence remains (`MAX_SEQUENCE_NUMBER`); `committed_sequence` is
        // one behind it.
        db.sequence.store(MAX_SEQUENCE_NUMBER, Ordering::Release);
        db.read
            .committed_sequence
            .store(MAX_SEQUENCE_NUMBER - 1, Ordering::Release);

        // A needs two sequences (one put on the hot key plus one elsewhere),
        // so it overflows the remaining capacity.
        let mut batch_a = WriteBatch::new();
        batch_a.put(&hot_key, b"a1");
        batch_a.put(b"other", b"a2");
        let mut refused = WriteRequest {
            kind: WriteRequestKind::Batch,
            no_slowdown: false,
            batch: batch_a,
            durability: DurabilityMode::WalAsync,
            wants_snapshot: false,
            wants_report: false,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        };
        // B needs one sequence and fits the remaining same-key budget without
        // A's charges.
        let mut batch_b = WriteBatch::new();
        batch_b.put(&hot_key, b"b1");
        let mut fitted = WriteRequest {
            kind: WriteRequestKind::Batch,
            no_slowdown: false,
            batch: batch_b,
            durability: DurabilityMode::WalAsync,
            wants_snapshot: false,
            wants_report: false,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        };

        let refused_ptr = from_mut(&mut refused);
        let fitted_ptr = from_mut(&mut fitted);
        let mut completed = false;
        db.write_batch_group(&[refused_ptr, fitted_ptr], fitted_ptr, &mut completed)
            .unwrap();

        assert_eq!(
            refused.result.take().unwrap().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert!(
            fitted.result.is_none(),
            "the fitted put must be admitted when the refused peer leaves no charges"
        );
        assert_eq!(db.get(&hot_key).unwrap().as_deref(), Some(b"b1".as_slice()));
        assert_eq!(db.read.current_sequence(), MAX_SEQUENCE_NUMBER);
        assert_eq!(db.sequence.load(Ordering::Acquire), MAX_SEQUENCE_NUMBER + 1);
    }

    /// A request refused for sequence capacity must not register the simulated
    /// intra-group snapshot that a later range deletion needs to fit.
    #[test]
    fn sequence_refused_snapshot_does_not_consume_peer_range_stripe() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.snapshot_list
            .range_stripe_limit
            .store(2, Ordering::Relaxed);
        db.read
            .committed_sequence
            .store(MAX_SEQUENCE_NUMBER - 1, Ordering::Release);
        db.sequence.store(MAX_SEQUENCE_NUMBER, Ordering::Release);
        // One live snapshot plus A's requested snapshot reaches the limit of
        // two, but A overflows the remaining sequence capacity.
        let live = db.snapshot();

        let mut batch_a = WriteBatch::new();
        batch_a.put(b"a", b"1");
        batch_a.put(b"b", b"2");
        let mut refused = WriteRequest {
            kind: WriteRequestKind::Batch,
            no_slowdown: false,
            batch: batch_a,
            durability: DurabilityMode::WalAsync,
            wants_snapshot: true,
            wants_report: false,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        };
        // B is a one-operation range deletion that fits the remaining sequence.
        let mut batch_b = WriteBatch::new();
        batch_b.delete_range(b"a", b"z");
        let mut fitted = WriteRequest {
            kind: WriteRequestKind::Batch,
            no_slowdown: false,
            batch: batch_b,
            durability: DurabilityMode::WalAsync,
            wants_snapshot: false,
            wants_report: false,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        };

        let refused_ptr = from_mut(&mut refused);
        let fitted_ptr = from_mut(&mut fitted);
        let mut completed = false;
        db.write_batch_group(&[refused_ptr, fitted_ptr], fitted_ptr, &mut completed)
            .unwrap();

        assert_eq!(
            refused.result.take().unwrap().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert!(
            fitted.result.is_none(),
            "the range deletion must be admitted when the refused snapshot is not simulated"
        );
        assert_eq!(db.read.current_sequence(), MAX_SEQUENCE_NUMBER);
        assert_eq!(db.sequence.load(Ordering::Acquire), MAX_SEQUENCE_NUMBER + 1);
        drop(live);
    }

    /// A WAL sync failure must not overwrite a peer request's
    /// sequence-capacity refusal in the same partial-fit group.
    #[test]
    fn wal_sync_failure_preserves_sequence_refusal_results() {
        use crate::wal::writer::FAIL_NEXT_SYNC;

        let dir = tempfile::tempdir().unwrap();
        let db = open_test_db(dir.path());
        db.sequence.store(MAX_SEQUENCE_NUMBER, Ordering::Release);
        db.read
            .committed_sequence
            .store(MAX_SEQUENCE_NUMBER - 1, Ordering::Release);
        db.synced_wal_seq
            .store(MAX_SEQUENCE_NUMBER - 2, Ordering::Release);

        let mut batch_fit = WriteBatch::new();
        batch_fit.put(b"fitted", b"value");
        let mut fitted = WriteRequest {
            kind: WriteRequestKind::Batch,
            no_slowdown: false,
            batch: batch_fit,
            durability: DurabilityMode::WalSync,
            wants_snapshot: false,
            wants_report: false,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        };
        let mut batch_over = WriteBatch::new();
        batch_over.put(b"overflow", b"value");
        let mut refused = WriteRequest {
            kind: WriteRequestKind::Batch,
            no_slowdown: false,
            batch: batch_over,
            durability: DurabilityMode::WalAsync,
            wants_snapshot: false,
            wants_report: false,
            waiter: None,
            result: None,
            snapshot: None,
            report: None,
            state: AtomicU8::new(REQ_QUEUED),
        };

        let fitted_ptr = from_mut(&mut fitted);
        let refused_ptr = from_mut(&mut refused);
        let mut completed = false;
        FAIL_NEXT_SYNC.with(|fail| fail.set(true));
        let result = db.write_batch_group(&[fitted_ptr, refused_ptr], fitted_ptr, &mut completed);
        FAIL_NEXT_SYNC.with(|fail| fail.set(false));

        assert!(result.is_err(), "the injected sync failure must surface");
        assert_eq!(
            fitted.result.take().unwrap().unwrap_err().kind(),
            ErrorKind::Io,
            "the admitted synced write receives the WAL error"
        );
        assert_eq!(
            refused.result.take().unwrap().unwrap_err().kind(),
            ErrorKind::InvalidArgument,
            "the refused request keeps its own sequence-capacity error"
        );
    }

    #[test]
    fn l0_pin_survives_discarded_install_and_releases_on_trivial_move() {
        struct MutateOnce;
        impl CompactionFilter for MutateOnce {
            fn filter(
                &self,
                _level: usize,
                _key: &[u8],
                _value: &[u8],
            ) -> CompactionFilterDecision {
                CompactionFilterDecision::ChangeValue(b"filtered".to_vec())
            }
        }

        // 1. Discarded L0 install: snapshot registers after filter mutated output,
        //    so install discards; the L0 SST and its first-block cache pin stay intact.
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions::default()
                .with_num_levels(2)
                .with_l0_compaction_trigger(usize::MAX)
                .with_compaction_filter(Some(Arc::new(MutateOnce))),
            dir.path(),
        )
        .unwrap();
        db.put(b"m", b"orig").unwrap();
        db.flush().unwrap();
        let pinned_before = db.memory_usage().l0_pin_bytes;
        assert!(pinned_before > 0, "flushed L0 SST must pin its first block");

        let (task, file_numbers, l0_num) = {
            let inner = db.inner.lock();
            let version = inner.versions.current();
            let task = LeveledCompaction::pick_l0_compaction(&version, &HashSet::new()).unwrap();
            let l0_num = task.input_files_level[0].meta.number;
            (task, inner.versions.file_numbers.clone(), l0_num)
        };
        let ctx = CompactionContext {
            db_path: &db.storage_path,
            table_cache: Some(&db.table_cache),
            dir_sync: &db.dir_sync,
            manifest_poisoned: &db.read.manifest_poisoned,
            options: &db.options,
            builds: &db.read.builds,
            rate_limiter: Some(&db.rate_limiter),
            stats: Some(&db.read.stats),
            active_snapshots: &[],
        };
        let output =
            LeveledCompaction::execute_compaction_io(&ctx, &task, &file_numbers, true).unwrap();

        let snap = db.snapshot();
        let sv_before = db.read.get_super_version();
        {
            let mut inner = db.inner.lock();
            let cleanup = LeveledCompaction::install_compaction(
                output,
                &mut inner.versions,
                Some(&db.table_cache),
                Some(&db.block_cache),
                &db.storage_path,
                Some(&db.read.stats),
                !db.snapshot_list.is_empty(),
            )
            .unwrap();
            assert!(!cleanup.installed);
            assert!(
                publish_installed_compaction(
                    &cleanup,
                    &inner,
                    &db.block_cache,
                    [l0_num],
                    &db.l0_file_count,
                    &db.read.super_version,
                    None,
                )
                .is_none()
            );
            unpin_departed_l0_inputs(&inner.versions.current(), &db.block_cache, [l0_num]);
        }
        assert!(
            Arc::ptr_eq(&sv_before, &db.read.get_super_version()),
            "discarded compaction must not replace SuperVersion"
        );
        assert_eq!(
            db.memory_usage().l0_pin_bytes,
            pinned_before,
            "discarded L0 install must retain first-block cache pin"
        );
        assert_eq!(snap.get(b"m").unwrap().as_deref(), Some(b"orig".as_slice()));
        drop(snap);
        db.close().unwrap();

        // 2. Trivial move L0 -> L1: physical SST file survives at L1, while its
        //    L0 first-block cache pin is released.
        let dir2 = tempfile::tempdir().unwrap();
        let db2 = DB::open(
            DbOptions::default()
                .with_num_levels(3)
                .with_l0_compaction_trigger(usize::MAX),
            dir2.path(),
        )
        .unwrap();
        db2.put(b"m", b"val").unwrap();
        db2.flush().unwrap();
        let l0_num2 = db2.inner.lock().versions.current().level_files(0)[0]
            .meta
            .number;
        assert!(db2.memory_usage().l0_pin_bytes > 0);

        db2.drain_l0(L0Drain::Opportunistic).unwrap();
        assert_eq!(
            db2.memory_usage().l0_pin_bytes,
            0,
            "trivial move out of L0 must release first-block cache pin"
        );
        let v2 = db2.inner.lock().versions.current();
        assert!(v2.level_files(0).is_empty());
        assert_eq!(v2.level_files(1)[0].meta.number, l0_num2);
        assert!(dir2.path().join(format!("{l0_num2:06}.sst")).exists());
        assert_eq!(db2.get(b"m").unwrap().as_deref(), Some(b"val".as_slice()));
    }

    #[test]
    fn background_compaction_panic_publishes_fail_stop_before_releasing_claims() {
        use crate::options::{CompactionFilter, CompactionFilterDecision};
        use std::sync::mpsc;

        type Gate = (mpsc::Sender<()>, mpsc::Receiver<()>);

        struct GatedPanicFilter {
            gate: Mutex<Option<Gate>>,
        }
        impl CompactionFilter for GatedPanicFilter {
            fn filter(&self, _: usize, _: &[u8], _: &[u8]) -> CompactionFilterDecision {
                if let Some((entered, release)) = self.gate.lock().take() {
                    entered.send(()).unwrap();
                    release
                        .recv_timeout(Duration::from_secs(10))
                        .expect("test never allowed the callback to panic");
                    panic!("filter panic");
                }
                CompactionFilterDecision::Keep
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let stalled = DbOptions {
            l0_compaction_trigger: usize::MAX,
            l0_slowdown_trigger: usize::MAX,
            l0_stop_trigger: usize::MAX,
            ..Default::default()
        };
        {
            let db = DB::open(stalled.clone(), dir.path()).unwrap();
            for generation in 0..3 {
                for i in 0..32u8 {
                    db.put(&[b'a' + i], &[generation; 64]).unwrap();
                }
                db.flush().unwrap();
            }
            db.close().unwrap();
        }

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let filter = Arc::new(GatedPanicFilter {
            gate: Mutex::new(Some((entered_tx, release_rx))),
        });
        let db = Arc::new(
            DB::open(
                DbOptions {
                    l0_compaction_trigger: 1,
                    compaction_filter: Some(filter as Arc<dyn CompactionFilter>),
                    ..stalled
                },
                dir.path(),
            )
            .unwrap(),
        );
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("compaction never reached the filter");

        let claimed_at_failure = Arc::new(AtomicBool::new(false));
        let fail_hook_ran = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&claimed_at_failure);
        let hook_ran = Arc::clone(&fail_hook_ran);
        let claims = Arc::clone(&db.compacting_files);
        db.flush_queue.on_next_fail(move || {
            observed.store(!claims.lock().is_empty(), Ordering::Release);
            hook_ran.store(true, Ordering::Release);
        });

        release_tx.send(()).unwrap();
        wait_for_compaction_worker(|| {
            db.compaction_handles
                .lock()
                .iter()
                .all(|handle| handle.is_finished())
        });
        assert!(
            fail_hook_ran.load(Ordering::Acquire),
            "panic path must publish fail-stop"
        );
        let error = db.read.fail_stop_error().unwrap();
        assert_eq!(
            error.message(),
            "compaction thread panicked: filter panic",
            "fail-stop must preserve the extracted panic payload"
        );
        assert_eq!(
            db.flush_queue
                .latched_error()
                .expect("flush queue must latch the fail-stop")
                .message(),
            "compaction thread panicked: filter panic",
            "flush waiters must observe the extracted panic payload"
        );
        assert!(
            claimed_at_failure.load(Ordering::Acquire),
            "panic path must publish fail-stop before releasing CompactionClaim"
        );
        stop_background_workers(&db);
        assert_eq!(db.close().unwrap_err().kind(), ErrorKind::Background);
    }

    #[test]
    fn background_dead_key_sweep_panic_publishes_fail_stop_before_releasing_claims() {
        use crate::options::{CompactionFilter, CompactionFilterDecision};
        use std::sync::mpsc;

        type Gate = (mpsc::Sender<()>, mpsc::Receiver<()>);

        struct GatedPanicFilter {
            gate: Mutex<Option<Gate>>,
        }
        impl CompactionFilter for GatedPanicFilter {
            fn filter(&self, _: usize, _: &[u8], _: &[u8]) -> CompactionFilterDecision {
                if let Some((entered, release)) = self.gate.lock().take() {
                    entered.send(()).unwrap();
                    release
                        .recv_timeout(Duration::from_secs(10))
                        .expect("test never allowed the callback to panic");
                    panic!("sweep filter panic");
                }
                CompactionFilterDecision::Keep
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let filter = Arc::new(GatedPanicFilter {
            gate: Mutex::new(Some((entered_tx, release_rx))),
        });
        let db = Arc::new(
            DB::open(
                DbOptions {
                    num_levels: 2,
                    lazy_delete_compaction_threshold: 1,
                    l0_compaction_trigger: usize::MAX,
                    l0_slowdown_trigger: usize::MAX,
                    l0_stop_trigger: usize::MAX,
                    compaction_filter: Some(filter as Arc<dyn CompactionFilter>),
                    ..Default::default()
                },
                dir.path(),
            )
            .unwrap(),
        );
        db.ingest_sorted([(b"a", b"v"), (b"b", b"v")]).unwrap();

        let claimed_at_failure = Arc::new(AtomicBool::new(false));
        let fail_hook_ran = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&claimed_at_failure);
        let hook_ran = Arc::clone(&fail_hook_ran);
        let claims = Arc::clone(&db.compacting_files);
        db.flush_queue.on_next_fail(move || {
            observed.store(!claims.lock().is_empty(), Ordering::Release);
            hook_ran.store(true, Ordering::Release);
        });

        db.lazy_delete(b"missing");
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("dead-key sweep never reached the filter");

        release_tx.send(()).unwrap();
        wait_for_compaction_worker(|| {
            db.compaction_handles
                .lock()
                .iter()
                .all(|handle| handle.is_finished())
        });
        assert!(
            fail_hook_ran.load(Ordering::Acquire),
            "sweep panic must publish fail-stop"
        );
        let error = db.read.fail_stop_error().unwrap();
        assert_eq!(
            error.message(),
            "compaction thread panicked: sweep filter panic",
            "sweep fail-stop must preserve the extracted panic payload"
        );
        assert_eq!(
            db.flush_queue
                .latched_error()
                .expect("flush queue must latch the fail-stop")
                .message(),
            "compaction thread panicked: sweep filter panic"
        );
        assert!(
            claimed_at_failure.load(Ordering::Acquire),
            "sweep panic must publish fail-stop before releasing CompactionClaim"
        );
        stop_background_workers(&db);
        assert_eq!(db.close().unwrap_err().kind(), ErrorKind::Background);
    }

    #[test]
    fn background_compaction_panic_does_not_overwrite_earlier_root_cause() {
        use crate::options::{CompactionFilter, CompactionFilterDecision};
        use std::sync::mpsc;

        type Gate = (mpsc::Sender<()>, mpsc::Receiver<()>);

        struct GatedPanicFilter {
            gate: Mutex<Option<Gate>>,
        }
        impl CompactionFilter for GatedPanicFilter {
            fn filter(&self, _: usize, _: &[u8], _: &[u8]) -> CompactionFilterDecision {
                if let Some((entered, release)) = self.gate.lock().take() {
                    entered.send(()).unwrap();
                    release
                        .recv_timeout(Duration::from_secs(10))
                        .expect("test never allowed the callback to panic");
                    panic!("late filter panic");
                }
                CompactionFilterDecision::Keep
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let stalled = DbOptions {
            l0_compaction_trigger: usize::MAX,
            l0_slowdown_trigger: usize::MAX,
            l0_stop_trigger: usize::MAX,
            ..Default::default()
        };
        {
            let db = DB::open(stalled.clone(), dir.path()).unwrap();
            for generation in 0..3 {
                for i in 0..32u8 {
                    db.put(&[b'a' + i], &[generation; 64]).unwrap();
                }
                db.flush().unwrap();
            }
            db.close().unwrap();
        }

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let filter = Arc::new(GatedPanicFilter {
            gate: Mutex::new(Some((entered_tx, release_rx))),
        });
        let db = Arc::new(
            DB::open(
                DbOptions {
                    l0_compaction_trigger: 1,
                    compaction_filter: Some(filter as Arc<dyn CompactionFilter>),
                    ..stalled
                },
                dir.path(),
            )
            .unwrap(),
        );
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("compaction never reached the filter");

        db.set_bg_error("root cause error".to_string());
        release_tx.send(()).unwrap();
        wait_for_compaction_worker(|| {
            db.compaction_handles
                .lock()
                .iter()
                .all(|handle| handle.is_finished())
        });
        assert_eq!(
            db.read.fail_stop_error().unwrap().message(),
            "root cause error",
            "a later panic must not overwrite the first root cause"
        );
        assert_eq!(
            db.flush_queue
                .latched_error()
                .expect("root cause must stay latched")
                .message(),
            "root cause error"
        );
        stop_background_workers(&db);
        assert_eq!(db.close().unwrap_err().kind(), ErrorKind::Background);
    }

    fn publish_fail_stop_on_next_claim_lock(db: &DB) {
        let read = Arc::clone(&db.read);
        let queue = Arc::clone(&db.flush_queue);
        db.compacting_files.on_next_lock(move || {
            read.bg_error
                .lock()
                .get_or_insert("injected fail-stop".to_string());
            read.has_bg_error.store(true, Ordering::Release);
            queue.fail(Error::background("injected fail-stop"));
        });
    }

    fn open_picker_test_db(dir: &Path) -> DB {
        struct KeepFilter;
        impl CompactionFilter for KeepFilter {
            fn filter(&self, _: usize, _: &[u8], _: &[u8]) -> CompactionFilterDecision {
                CompactionFilterDecision::Keep
            }
        }

        let db = DB::open(
            DbOptions {
                num_levels: 2,
                l0_compaction_trigger: usize::MAX,
                l0_slowdown_trigger: usize::MAX,
                l0_stop_trigger: usize::MAX,
                compaction_filter: Some(Arc::new(KeepFilter)),
                ..Default::default()
            },
            dir,
        )
        .unwrap();
        stop_background_workers(&db);
        db
    }

    #[test]
    fn drain_l0_rechecks_fail_stop_after_taking_the_claim_lock() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_picker_test_db(dir.path());
        publish_fail_stop_on_next_claim_lock(&db);
        let err = db.drain_l0(L0Drain::WaitForClaims).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Background);
        assert!(err.message().contains("injected fail-stop"));
        assert_eq!(db.close().unwrap_err().kind(), ErrorKind::Background);
    }

    #[test]
    fn compact_range_rechecks_fail_stop_after_taking_the_claim_lock() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_picker_test_db(dir.path());
        db.put(b"a", b"v").unwrap();
        db.flush_generation().unwrap();
        publish_fail_stop_on_next_claim_lock(&db);
        let err = db.compact_range(Some(b"a"), Some(b"z")).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Background);
        assert_eq!(
            db.read
                .stats
                .compaction_bytes_written
                .load(Ordering::Relaxed),
            0,
            "compact_range ran I/O after observing the fail-stop"
        );
        assert_eq!(db.close().unwrap_err().kind(), ErrorKind::Background);
    }

    #[test]
    fn level_rewrite_rechecks_fail_stop_after_taking_the_claim_lock() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_picker_test_db(dir.path());
        publish_fail_stop_on_next_claim_lock(&db);
        let ctx = CompactionContext {
            db_path: &db.storage_path,
            table_cache: Some(&db.table_cache),
            dir_sync: &db.dir_sync,
            manifest_poisoned: &db.read.manifest_poisoned,
            options: &db.options,
            builds: &db.read.builds,
            rate_limiter: Some(&db.rate_limiter),
            stats: Some(&db.read.stats),
            active_snapshots: &[],
        };
        let err = db.level_rewrite().run(1, &ctx, false).err().unwrap();
        assert_eq!(err.kind(), ErrorKind::Background);
        assert_eq!(db.close().unwrap_err().kind(), ErrorKind::Background);
    }

    #[test]
    fn write_stall_panic_publishes_fail_stop_before_releasing_claims() {
        use crate::options::{CompactionFilter, CompactionFilterDecision};

        struct PanicFilter;
        impl CompactionFilter for PanicFilter {
            fn filter(&self, _: usize, _: &[u8], _: &[u8]) -> CompactionFilterDecision {
                panic!("write-stall filter panic");
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions {
                num_levels: 2,
                l0_compaction_trigger: usize::MAX,
                l0_slowdown_trigger: usize::MAX,
                l0_stop_trigger: usize::MAX,
                compaction_filter: Some(Arc::new(PanicFilter)),
                ..Default::default()
            },
            dir.path(),
        )
        .unwrap();
        stop_background_workers(&db);
        db.put(b"k", b"v").unwrap();
        db.flush_generation().unwrap();

        let claimed_at_failure = Arc::new(AtomicBool::new(false));
        let fail_hook_ran = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&claimed_at_failure);
        let hook_ran = Arc::clone(&fail_hook_ran);
        let claims = Arc::clone(&db.compacting_files);
        db.flush_queue.on_next_fail(move || {
            observed.store(!claims.lock().is_empty(), Ordering::Release);
            hook_ran.store(true, Ordering::Release);
        });

        let result = catch_unwind(AssertUnwindSafe(|| db.drain_l0(L0Drain::WriteStall)));
        assert!(
            result.is_err(),
            "the write-stall panic must still propagate"
        );
        assert!(
            fail_hook_ran.load(Ordering::Acquire),
            "write-stall panic must publish fail-stop"
        );
        assert!(
            claimed_at_failure.load(Ordering::Acquire),
            "write-stall panic must publish before releasing CompactionClaim"
        );
        assert_eq!(
            db.read.fail_stop_error().unwrap().message(),
            PANIC_FAIL_STOP_PLACEHOLDER,
            "the write path has no catch_unwind boundary to extract the payload"
        );
        assert_eq!(db.close().unwrap_err().kind(), ErrorKind::Background);
    }

    #[test]
    fn foreground_drain_panic_does_not_publish_fail_stop() {
        use crate::options::{CompactionFilter, CompactionFilterDecision};

        struct PanicFilter;
        impl CompactionFilter for PanicFilter {
            fn filter(&self, _: usize, _: &[u8], _: &[u8]) -> CompactionFilterDecision {
                panic!("foreground filter panic");
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions {
                num_levels: 2,
                l0_compaction_trigger: usize::MAX,
                l0_slowdown_trigger: usize::MAX,
                l0_stop_trigger: usize::MAX,
                compaction_filter: Some(Arc::new(PanicFilter)),
                ..Default::default()
            },
            dir.path(),
        )
        .unwrap();
        stop_background_workers(&db);
        db.put(b"k", b"v").unwrap();
        db.flush_generation().unwrap();

        let result = catch_unwind(AssertUnwindSafe(|| db.drain_l0(L0Drain::WaitForClaims)));
        assert!(result.is_err(), "foreground drain panic must propagate");
        assert!(
            db.read.fail_stop_error().is_none(),
            "a foreground drain panic must not latch fail-stop"
        );
        db.close().unwrap();
    }

    /// `compact_range(None, None)` must select cross-level work like an empty
    /// lower bound instead of falling back to same-level rewrites. A deletion
    /// written to L1 has to merge into the overlapping bottommost file so the
    /// bottommost pass can reclaim both.
    #[test]
    fn compact_range_unbounded_compacts_across_levels() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions::default()
                .with_num_levels(3)
                .with_l0_compaction_trigger(usize::MAX),
            dir.path(),
        )
        .unwrap();
        // An empty store is a no-op, not an error.
        db.compact_range(None, None).unwrap();
        assert_eq!(db.get_property("total-sst-size").as_deref(), Some("0"));
        let value = [b'x'; 65536];
        assert_eq!(db.ingest_sorted([(b"k", &value[..])]).unwrap(), 1);
        assert_eq!(db.get_property("num-files-at-level2").as_deref(), Some("1"));
        db.delete(b"k").unwrap();

        db.compact_range(None, None).unwrap();

        assert_eq!(db.get(b"k").unwrap(), None);
        assert_eq!(db.get_property("num-files-at-level1").as_deref(), Some("0"));
        assert_eq!(db.get_property("num-files-at-level2").as_deref(), Some("0"));
        assert_eq!(db.get_property("total-sst-size").as_deref(), Some("0"));
        db.close().unwrap();
        assert_eq!(
            db.compact_range(None, None).unwrap_err().kind(),
            ErrorKind::DbClosed
        );

        // An explicit empty lower bound selects the same cross-level work.
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions::default()
                .with_num_levels(3)
                .with_l0_compaction_trigger(usize::MAX),
            dir.path(),
        )
        .unwrap();
        assert_eq!(db.ingest_sorted([(b"k", &value[..])]).unwrap(), 1);
        db.delete(b"k").unwrap();
        db.compact_range(Some(b""), None).unwrap();
        assert_eq!(db.get(b"k").unwrap(), None);
        assert_eq!(db.get_property("total-sst-size").as_deref(), Some("0"));
        db.close().unwrap();
    }

    /// A bottommost file already rewritten into `num_levels - 1` during a
    /// `compact_range` call must not be pulled into the trailing bottommost
    /// pass alongside unsettled siblings — even when it sits between two
    /// unsettled bottommost files whose aggregate `[min, max]` key span covers
    /// it.
    #[test]
    fn compact_range_does_not_refilter_settled_bottommost_files() {
        use crate::options::{CompactionFilter, CompactionFilterDecision};

        struct AppendBangFilter;
        impl CompactionFilter for AppendBangFilter {
            fn filter(&self, _level: usize, _key: &[u8], value: &[u8]) -> CompactionFilterDecision {
                let mut out = value.to_vec();
                out.push(b'!');
                CompactionFilterDecision::ChangeValue(out)
            }
        }

        for begin in [None, Some(b"".as_slice())] {
            let dir = tempfile::tempdir().unwrap();
            let db = DB::open(
                DbOptions::default()
                    .with_num_levels(2)
                    .with_l0_compaction_trigger(usize::MAX)
                    .with_compaction_filter(Some(Arc::new(AppendBangFilter))),
                dir.path(),
            )
            .unwrap();
            // Place two disjoint unsettled files directly in L1 (bottommost).
            assert_eq!(db.ingest_sorted([(b"a", b"left")]).unwrap(), 1);
            assert_eq!(db.ingest_sorted([(b"z", b"right")]).unwrap(), 1);
            assert_eq!(db.get_property("num-files-at-level1").as_deref(), Some("2"));

            // Put a disjoint middle key in L0 so the L0->L1 pass rewrites it
            // into L1 between `a` and `z` and marks it settled.
            db.put(b"m", b"mid").unwrap();
            db.flush().unwrap();
            assert_eq!(db.get_property("num-files-at-level0").as_deref(), Some("1"));

            db.compact_range(begin, None).unwrap();

            assert_eq!(db.get_property("num-files-at-level0").as_deref(), Some("0"));
            assert_eq!(
                db.get(b"a").unwrap().as_deref(),
                Some(b"left!".as_slice()),
                "begin={begin:?}: left bottommost file must be filtered once"
            );
            assert_eq!(
                db.get(b"m").unwrap().as_deref(),
                Some(b"mid!".as_slice()),
                "begin={begin:?}: settled middle file must not be re-filtered"
            );
            assert_eq!(
                db.get(b"z").unwrap().as_deref(),
                Some(b"right!".as_slice()),
                "begin={begin:?}: right bottommost file must be filtered once"
            );
            db.close().unwrap();
        }
    }

    /// Regression: organic background compaction must drop `CompactionClaim`
    /// before `drain_and_prune_filtered()` acquires `write_queue`. Otherwise an
    /// L0 stop-trigger write stall holding `write_queue` across
    /// `CompactionClaims::wait_until_empty()` deadlocks with the compaction
    /// worker.
    #[test]
    fn background_compaction_pruning_releases_claims_before_write_barrier() {
        use crate::options::{CompactionFilter, CompactionFilterDecision};
        use std::sync::mpsc;

        type Gate = (mpsc::Sender<()>, mpsc::Receiver<()>);

        struct GatedKeepFilter {
            gate: Mutex<Option<Gate>>,
        }
        impl CompactionFilter for GatedKeepFilter {
            fn filter(&self, _: usize, key: &[u8], _: &[u8]) -> CompactionFilterDecision {
                if key == b"keep"
                    && let Some((entered, release)) = self.gate.lock().take()
                {
                    entered.send(()).unwrap();
                    release
                        .recv_timeout(Duration::from_secs(10))
                        .expect("test never released gated compaction filter");
                }
                CompactionFilterDecision::Keep
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let filter = Arc::new(GatedKeepFilter {
            gate: Mutex::new(Some((entered_tx, release_rx))),
        });
        let db = Arc::new(
            DB::open(
                DbOptions {
                    num_levels: 2,
                    l0_compaction_trigger: 2,
                    l0_slowdown_trigger: 2,
                    l0_stop_trigger: 2,
                    compaction_filter: Some(filter as Arc<dyn CompactionFilter>),
                    ..Default::default()
                },
                dir.path(),
            )
            .unwrap(),
        );

        // Flush SST #1 (`l0_file_count == 1 < l0_compaction_trigger`).
        db.put(b"dead", b"1").unwrap();
        db.put(b"keep", b"2").unwrap();
        db.flush_generation().unwrap();

        db.lazy_delete(b"dead");
        assert_eq!(db.dead_key_count(), 1);

        // Flush SST #2 (`l0_file_count == 2 >= l0_compaction_trigger` and
        // `>= l0_stop_trigger`); `mmdb-flush` wakes `mmdb-compaction`.
        db.put(b"other", b"3").unwrap();
        db.flush_generation().unwrap();

        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("background compaction never reached gated filter");

        let (done_tx, done_rx) = mpsc::channel();
        let writer_db = Arc::clone(&db);
        let writer = thread::spawn(move || {
            writer_db.put(b"stalled_writer", b"4").unwrap();
            done_tx.send(()).unwrap();
        });

        wait_for_compaction_worker(|| db.compacting_files.waiters.load(Ordering::Acquire) == 1);
        release_tx.send(()).unwrap();

        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("L0 write stall deadlocked with post-compaction dead-key pruning");
        writer.join().unwrap();

        wait_for_compaction_worker(|| db.dead_key_count() == 0);
        assert_eq!(db.get(b"dead").unwrap(), None);
        assert_eq!(db.get(b"keep").unwrap().as_deref(), Some(b"2".as_slice()));
        assert_eq!(db.get(b"other").unwrap().as_deref(), Some(b"3".as_slice()));
        assert_eq!(
            db.get(b"stalled_writer").unwrap().as_deref(),
            Some(b"4".as_slice())
        );
        db.close().unwrap();
    }

    /// Regression: read-hint background compaction must drop `CompactionClaim`
    /// before `drain_and_prune_filtered()` acquires `write_queue`. Otherwise an
    /// L0 stop-trigger write stall blocked on the overlapping claimed L1 file
    /// deadlocks with the compaction worker.
    #[test]
    fn hint_compaction_pruning_releases_claims_before_write_barrier() {
        use crate::options::{CompactionFilter, CompactionFilterDecision};
        use std::sync::mpsc;

        type Gate = (mpsc::Sender<()>, mpsc::Receiver<()>);
        type DeadKeyRegistry = Arc<RwLock<HashSet<Vec<u8>>>>;

        struct GatedNoopHintFilter {
            gate: Mutex<Option<Gate>>,
            dead_keys: Mutex<Option<DeadKeyRegistry>>,
            allow_once: AtomicBool,
        }
        impl CompactionFilter for GatedNoopHintFilter {
            fn filter(&self, _: usize, key: &[u8], _: &[u8]) -> CompactionFilterDecision {
                if key == b"keep"
                    && let Some((entered, release)) = self.gate.lock().take()
                {
                    entered.send(()).unwrap();
                    release
                        .recv_timeout(Duration::from_secs(10))
                        .expect("test never released gated hint compaction filter");
                }
                CompactionFilterDecision::Keep
            }

            fn is_noop(&self) -> bool {
                // First call (`allow_trivial_move` in the hint loop) returns
                // `true` so the hint picker selects the L1 file. Second call
                // (`execute_compaction_io`) registers `b"dead"` and returns
                // `false` so the compaction rewrites the SST through
                // `LazyDeleteFilter` instead of trivial-moving it.
                if self.allow_once.swap(false, Ordering::AcqRel) {
                    return true;
                }
                if let Some(dead_keys) = self.dead_keys.lock().take() {
                    dead_keys.write().insert(b"dead".to_vec());
                }
                false
            }
        }

        let dir = tempfile::tempdir().unwrap();
        {
            let db = DB::open(
                DbOptions {
                    num_levels: 3,
                    compression: crate::CompressionType::None,
                    l0_compaction_trigger: usize::MAX,
                    l0_slowdown_trigger: usize::MAX,
                    l0_stop_trigger: usize::MAX,
                    ..Default::default()
                },
                dir.path(),
            )
            .unwrap();
            // Create two disjoint L1 files (larger `[dead..keep]` first so
            // `pick_level_compaction` selects it) plus one overlapping L0 file.
            db.put(b"dead", &[b'1'; 512]).unwrap();
            db.put(b"keep", &[b'2'; 512]).unwrap();
            db.flush_generation().unwrap();
            db.drain_l0(L0Drain::WaitForClaims).unwrap();

            db.put(b"z_other", b"3").unwrap();
            db.flush_generation().unwrap();
            db.drain_l0(L0Drain::WaitForClaims).unwrap();

            db.put(b"e_overlap", b"l0").unwrap();
            db.flush_generation().unwrap();
            db.close().unwrap();
        }

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let filter = Arc::new(GatedNoopHintFilter {
            gate: Mutex::new(Some((entered_tx, release_rx))),
            dead_keys: Mutex::new(None),
            allow_once: AtomicBool::new(true),
        });
        let db = Arc::new(
            DB::open(
                DbOptions {
                    num_levels: 3,
                    compression: crate::CompressionType::None,
                    l0_compaction_trigger: usize::MAX,
                    l0_slowdown_trigger: 1,
                    l0_stop_trigger: 1,
                    compaction_filter: Some(Arc::clone(&filter) as Arc<dyn CompactionFilter>),
                    ..Default::default()
                },
                dir.path(),
            )
            .unwrap(),
        );
        wait_for_compaction_worker(|| {
            db.dead_key_sweep.completed_passes.load(Ordering::Acquire) >= 1
        });
        *filter.dead_keys.lock() = Some(Arc::clone(&db.dead_keys));

        db.read
            .read_compaction_hints
            .lock()
            .push(CompactionHint { level: 1 });
        db.read.signal_compaction();

        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("hint compaction never reached gated filter");

        let (done_tx, done_rx) = mpsc::channel();
        let writer_db = Arc::clone(&db);
        let writer = thread::spawn(move || {
            writer_db.put(b"stalled_writer", b"4").unwrap();
            done_tx.send(()).unwrap();
        });

        wait_for_compaction_worker(|| db.compacting_files.waiters.load(Ordering::Acquire) == 1);
        release_tx.send(()).unwrap();

        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("L0 write stall deadlocked with post-hint-compaction dead-key pruning");
        writer.join().unwrap();

        wait_for_compaction_worker(|| db.dead_key_count() == 0);
        assert_eq!(db.get(b"dead").unwrap(), None);
        assert_eq!(
            db.get(b"keep").unwrap().as_deref(),
            Some([b'2'; 512].as_slice())
        );
        assert_eq!(
            db.get(b"e_overlap").unwrap().as_deref(),
            Some(b"l0".as_slice())
        );
        assert_eq!(
            db.get(b"z_other").unwrap().as_deref(),
            Some(b"3".as_slice())
        );
        assert_eq!(
            db.get(b"stalled_writer").unwrap().as_deref(),
            Some(b"4".as_slice())
        );
        db.close().unwrap();
    }

    #[test]
    fn failed_fresh_wal_parent_sync_and_pre_install_dir_sync_leave_no_empty_wals() {
        use crate::manifest::version_set::FAIL_NEXT_SST_DIR_SYNC;
        use crate::wal::writer::FAIL_NEXT_PARENT_SYNC;

        fn list_wals(dir: &Path) -> Vec<String> {
            let mut names: Vec<String> = fs::read_dir(dir)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                .filter(|name| name.ends_with(".wal"))
                .collect();
            names.sort();
            names
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        {
            let db = DB::open(DbOptions::default(), path).unwrap();
            db.put_with_options(
                &WriteOptions::default().with_durability(DurabilityMode::WalSync),
                b"orig",
                b"row",
            )
            .unwrap();
            db.simulate_crash();
        }
        let wals_before = list_wals(path);
        assert_eq!(wals_before.len(), 1);

        // Attempt 1: fail syncing the parent directory of the freshly created WAL.
        FAIL_NEXT_PARENT_SYNC.with(|flag| flag.set(true));
        let err1 = DB::open(DbOptions::default(), path)
            .err()
            .expect("injected WAL parent sync error must fail open");
        assert_eq!(err1.kind(), ErrorKind::Io);
        assert_eq!(
            list_wals(path),
            wals_before,
            "failed WAL parent sync must not leak an empty WAL file"
        );

        // Attempt 2: fresh WAL creation succeeds, then pre-install SST dir sync fails.
        FAIL_NEXT_SST_DIR_SYNC.with(|flag| flag.set(true));
        let err2 = DB::open(DbOptions::default(), path)
            .err()
            .expect("injected pre-install SST dir sync error must fail open");
        assert_eq!(err2.kind(), ErrorKind::Io);
        assert_eq!(
            list_wals(path),
            wals_before,
            "pre-install open failure must unlink the uncommitted fresh WAL"
        );

        // Attempt 3: healthy retry recovers the original synced row cleanly.
        let db = DB::open(DbOptions::default(), path).unwrap();
        assert_eq!(db.get(b"orig").unwrap().as_deref(), Some(b"row".as_slice()));
        db.close().unwrap();
    }

    #[cfg(all(
        unix,
        any(
            target_vendor = "apple",
            target_os = "aix",
            target_os = "android",
            target_os = "cygwin",
            target_os = "dragonfly",
            target_os = "emscripten",
            target_os = "freebsd",
            target_os = "fuchsia",
            target_os = "haiku",
            target_os = "hurd",
            target_os = "illumos",
            target_os = "l4re",
            target_os = "linux",
            target_os = "netbsd",
            target_os = "nto",
            target_os = "openbsd",
            target_os = "qnx",
            target_os = "redox",
        )
    ))]
    #[test]
    fn unix_flock_distinguishes_contention_from_os_lock_failures() {
        use std::error::Error as StdError;

        let dir = tempfile::tempdir().unwrap();
        let path = fs::canonicalize(dir.path()).unwrap();
        let lock_path = path.join("LOCK");
        let writer = DB::open(DbOptions::default(), &path).unwrap();

        // Real WouldBlock contention reports InvalidArgument in both open modes.
        let err_rw = DB::open(DbOptions::default(), &path)
            .err()
            .expect("competing writable open must fail");
        assert_eq!(err_rw.kind(), ErrorKind::InvalidArgument);
        let err_ro = DB::open_read_only(&path)
            .err()
            .expect("competing read-only open must fail");
        assert_eq!(err_ro.kind(), ErrorKind::InvalidArgument);
        writer.close().unwrap();

        // Non-WouldBlock OS lock failures (e.g. ENOLCK) report ErrorKind::Io
        // with the original io::Error source and the LOCK pathname.
        for read_only in [false, true] {
            FAIL_NEXT_FLOCK_ERRNO.with(|cell| cell.set(Some(libc::ENOLCK)));
            let err = if read_only {
                DB::open_read_only(&path)
            } else {
                DB::open(DbOptions::default(), &path)
            }
            .err()
            .expect("ENOLCK must fail open");
            assert_eq!(err.kind(), ErrorKind::Io);
            let io_src = StdError::source(&err)
                .and_then(|source| source.downcast_ref::<io::Error>())
                .expect("flock I/O failure must preserve io::Error source");
            assert_eq!(io_src.raw_os_error(), Some(libc::ENOLCK));
            assert!(
                err.to_string().contains(&lock_path.display().to_string()),
                "flock I/O failure must name LOCK path: {err}"
            );
        }
    }
}
