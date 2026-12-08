# Storage-Engine Review Findings

> Maintained by `$x-review`, `$x-fix`, `$x-commit` and `$x-overhaul`. Forms and severities: `docs/ai/review-core.md`.
>
> Severities: CRITICAL, HIGH, MEDIUM, LOW.
>
> **Won't Fix** records confirmed defects accepted under the [disposition rules](ai/workflow-policy.md#5-finding-dispositions). When updating the registry, record defects confined to unsupported architectures here with the affected target and evidence. Re-check entries when their code or assumptions change and during full audits.
>
> **Rejected** is a disproven claim, not a deferred defect. Re-check it only when its cited code or invariant changes.
>
> Do not reclassify an entry just to empty Open. No dates.

## Open

### [CRITICAL] WAL: a filename alias on a case-insensitive volume can make recovery skip a synced write

- **Where**: `src/manifest/version_set.rs:60–79`, `src/wal/writer.rs:73–84`, `src/db.rs:1859–1869,1875–1921,1972–1976,2049–2077`.
- **What**: On a case-insensitive, case-preserving filesystem, a new store can open its first WAL through an existing `000002.WAL` directory entry. The fresh writer truncates the unrelated file and can acknowledge a `WalSync` put. After interruption before flush, read-only or writable reopen can succeed with that row missing.
- **Why**: Allocation and replay enumerate only exact canonical spellings, but `open("000002.wal")` and the MANIFEST floor's `try_exists()` use filesystem name resolution. The floor check can pass while the replay list omits that same file. Writable open then installs a new floor. The filesystem aliasing was verified on the review host; the data-loss path was traced.
- **Fix**: Create freshly numbered files exclusively and handle occupied names without truncating or unlinking their contents. Require a nonzero WAL floor to be in the actual replay set before any repair or floor advance. Cover creation and reopen on a case-insensitive volume.

### [HIGH] Recovery: v6 rejects intact v5 SSTs with overlapping range deletions

- **Where**: `src/sst/table_reader/mod.rs:1684–1719,1740–1776`, `src/manifest/version_set.rs:395–398,885–904`; v5.0.1 `e0e490d:src/sst/table_builder.rs:549–583,820–861`.
- **What**: A native v5.0.1 store containing flushed deletions `[a,c)` and `[b,d)` reopened successfully in v5.0.1. On the same files, both v6.0.10 open modes returned `Corruption: MANIFEST file bounds disagree with SST directories`, contrary to the in-place upgrade contract.
- **Why**: v5 recorded the largest input tombstone start (`b`) before fragmenting; the last stored interval starts at `c`. v6 compares the emitted fragment's internal key to the MANIFEST bound before its legacy sequence scan. The existing v5 fixture has its deletion in the WAL, so it does not exercise this difference.
- **Fix**: Validate legacy range-bearing SSTs using bounds compatible with the v5 writer while preserving point bounds, range-leaf integrity checks and strict validation for current tables. Add a native v5 fixture with the deletions in an SST and check both open modes and a subsequent writable reopen.

### [HIGH] Windows: writable open uses ordinary file handles for directory durability

- **Where**: `src/db/directory.rs:54–72`, `src/wal/writer.rs:73–84,237–242`, `src/manifest/version_set.rs:589–593,980–985`.
- **What**: On 64-bit Windows, creating a writable store or reopening a healthy one requires `File::open` on a directory. That operation fails even when the caller has permission to create ordinary files there. Creating a new WAL or MANIFEST can already have created the regular file when its parent-directory open fails.
- **Why**: Rust's Windows `File::open` uses `CreateFileW` without `FILE_FLAG_BACKUP_SEMANTICS`, which is required to open a directory. The fallback for a search-only ancestor does not protect the required parent opens in creation, WAL sync or writable MANIFEST recovery. This is a static Win32 path check; neither architecture's Linux CI job exercises it.
- **Fix**: Route directory publication through a Windows-supported durability implementation, including WAL creation and MANIFEST replacement. Verify create, sync, close and writable reopen on a native Windows filesystem.

### [MEDIUM] WAL: group sequence exhaustion rejects a fence that needs no sequence

- **Where**: `src/db.rs:4237–4257,4424–4427,4596–4600,4620–4655`.
- **What**: If the last available sequence was used by a `WalAsync` put and `sync_wal()` groups with another put, both callers receive `InvalidArgument`. The same outstanding fence alone successfully syncs the WAL.
- **Why**: The leader recognizes the fence target but validates the *total* operation count before syncing. One member that does not fit causes an early group-wide error, even for a zero-operation fence or an earlier batch that would fit. The existing mixed-fence test runs below the sequence limit.
- **Fix**: Admit sequence-consuming requests individually in FIFO order, leaving zero-operation fences eligible. At the last sequence verify the put's refusal, the fence's success and watermark, and unchanged WAL length and sequence.

### [MEDIUM] Recovery: failing the fresh WAL's parent sync leaves an empty file per writable-open retry

- **Where**: `src/wal/writer.rs:73–84,237–242`, `src/db.rs:1914–1921,2043–2077`.
- **What**: If fresh WAL creation succeeds but opening or syncing its parent fails, writable reopen returns `Io` and leaves the new empty WAL in the directory. Retrying the same failure grows the file count without advancing the MANIFEST floor.
- **Why**: The descriptor is dropped on error, but the new directory entry has no cleanup owner. The next opener reserves a higher number, and orphan removal runs only after successful MANIFEST installation and sync.
- **Fix**: Track ownership of a newly created WAL through pre-install errors and unlink it when no MANIFEST can reference it. Check the WAL set after two failed attempts and recovery of the original row after a healthy retry.

### [MEDIUM] Locking: Unix lock-system failures are reported as a competing opener

- **Where**: `src/db.rs:1576–1581,1718–1732,1757–1769`.
- **What**: If `flock` cannot allocate a lock record (`ENOLCK`), either open mode returns `InvalidArgument` without an `io::Error` source, even with no competing handle. The API distinguishes contention from filesystem failures.
- **Why**: Both branches convert every unsuccessful nonblocking `flock` to the conflict error and format the OS error into its message. The shared/exclusive lock test checks only that contention is an error.
- **Fix**: Preserve the conflict result for `WouldBlock`; propagate other failures as `Io` with the original source and `LOCK` path. Check both acquisition modes.

### [MEDIUM] Cache: a second invalidation can return before the first removes the block

- **Where**: `src/cache/block_cache.rs:407–420,708–720,888–932`.
- **What**: With one evictable block and no concurrent insertion, a second `invalidate_file` returned and `get` still returned the block. The same member's second `detach` can return before its pin and pool charges have been swept.
- **Why**: The first invalidation removes the file's offset set before deleting its shard entries. A caller arriving in between finds no offsets and returns. A disposable check at `AFTER_TAKE_FILE` observed the stale hit until the first caller resumed. Detach similarly publishes its flag before sweeping. The documented exception for racing admissions does not apply.
- **Fix**: Serialize the member's invalidation and detach sweeps through completion without reversing the shard/index lock order. Check that a lookup after the second invalidation misses and that a sibling member keeps its bytes.

### [MEDIUM] Memtable: point-presence checks mistake a range-deletion start for a point

- **Where**: `src/memtable/mod.rs:528–535,698–717`, `src/memtable/skiplist.rs:67–74`, `src/db/read.rs:325–341`, `src/db/flush.rs:421–434,620–625`.
- **What**: With an 8 MiB value at `z` and only a range deletion in `[b,c)`, an empty `[b,c)` iterator kept the 8,393,066-byte memtable alive through flush and close; dropping the iterator released it. The flush predicate also returned true for an owed lazy deletion of `b`, making an unrelated full-store sweep eligible.
- **Why**: Both lower-bound probes test the user key but omit the entry type. The table-wide `has_points` guard passes because of `z`. The scan already copied the needed tombstone, and the alternate flush path for large owed sets explicitly excludes `RangeDeletion`. Both false positives were observed on one mixed table with default features and a 32 MiB write buffer.
- **Fix**: Require an in-range `Value` or point `Deletion` in both probes. Continue past range starts, including when an older point version of the same key follows. Check pin release and sweep eligibility separately.

### [MEDIUM] Iterator: seeking to the exclusive upper bound can read an unrelated data block

- **Where**: `src/iterator/db_iter.rs:305–325,752–775`, `src/iterator/merge.rs:419–459,478–505`, `src/sst/table_reader/iterator.rs:414–426`.
- **What**: In an SST with `a,b,c,e` in separate blocks and upper bound `d`, a fresh `seek(d)` required zero cache misses. After `seek(a); step_next()`, the identical end seek incurred one miss with caching disabled. A read error on the intervening block is then latched instead of reporting clean exhaustion.
- **Why**: A direct table seek checks the upper bound before I/O; the incremental forward-seek path advances from buffered `b` toward `d` first. `next_prefix` uses the same optimization. The I/O difference was measured on an intact table; error propagation was traced.
- **Fix**: After honoring any already-latched error, handle a target at or above the effective upper bound before incremental advancement. Preserve the ability to seek back into the range.

### [MEDIUM] Iterator: bounded snapshot scans traverse the entire newer memtable suffix

- **Where**: `src/iterator/db_iter.rs:390–406,547–567`, `src/memtable/skiplist.rs:280–300`.
- **What**: Put `a`, take a snapshot, then insert 4,096 distinct 1,024-byte keys starting with `z` in the same memtable. A snapshot scan of `[a,b)` returned only `a`, but the cursor copied 4,227,081 internal-key bytes. The same count was measured with and without a scan predicate in separate default-feature scans.
- **Why**: Both forward paths skip entries newer than the snapshot before checking their user keys against the exclusive upper bound. The memtable is a required source because it contains `a`, but key order proves exhaustion as soon as the first `z` is seen.
- **Fix**: Check the upper bound on the decoded user key before skipping by sequence in both forward paths. Verify that enlarging the invisible suffix does not increase cursor visits for the same bounded scan.

### [LOW] SST test: the range-leaf probe limit counts misses but ignores hits

- **Where**: `src/sst/table_reader/mod.rs:516–529,2653–2699`.
- **What**: `crossing_ranges_probe_one_leaf_and_keep_only_snapshot_stripes` can pass when a point lookup visits several warm range leaves, although it is meant to enforce a one-leaf limit.
- **Why**: Opening the test SST reads all range leaves with cache admission enabled. The assertion samples only `block_cache_misses`; extra hits cost zero in that assertion.
- **Fix**: Count hits plus misses, or count range-leaf probes directly around each lookup, and assert the appropriate zero- or one-leaf bound.

### [LOW] SST test: the raw index-leaf test fails before checking the separator

- **Where**: `src/sst/table_reader/mod.rs:624–675,3596–3617`, `src/sst/format.rs:188–201`.
- **What**: The cache-upgrade test still gets `Corruption` if the partition-separator check is removed.
- **Why**: Its fabricated index value writes a varint where the decoder expects a four-byte little-endian key length, omits the property count, and uses the leaf's handle as the data handle. The first framing failure satisfies the assertion before the separator is compared.
- **Fix**: Reuse an otherwise valid index value and change only the separator. Assert the partition-bounds error and that the cache entry was not upgraded.

### [LOW] Grouped-read test: file changes mask missing partition changes

- **Where**: `tests/grouped_reads.rs:165–178`, `src/sst/table_reader/mod.rs:1429–1449`.
- **What**: `grouped_data_slots_are_scoped_to_their_file_and_partition` checks a file switch but would still pass if a switch between two index leaves of the same SST failed to reset the cached data slot.
- **Why**: Each generated SST has only one leaf. A data-slot index can repeat in the next leaf without the file number changing; the test never reaches that case.
- **Fix**: Include two different leaves in one SST with distinct values at the same leaf-local data-slot index and query both in one group.

### [LOW] Iterator property test: matching rows can hide a terminal read error

- **Where**: `tests/proptest_db.rs:117–144`, `src/iterator/db_iter.rs:602–608,636–644`.
- **What**: `test_iterator_consistency` accepts a scan that yields every expected row but also latches an error on final lookahead.
- **Why**: The owned iterator may yield its last resolved row before exposing an error. `collect()` consumes the cursor, and the test compares only row count and contents, losing the terminal status.
- **Fix**: Collect through `by_ref()` and assert `error().is_none()`, or collect with the fallible lending API.

### [LOW] Benchmarks: the small-cache point-read case is mostly cache hits

- **Where**: `benches/benchmarks.rs:9–14,258–280`.
- **What**: The benchmark describes `readrandom/small_cache/sst_2k` as measuring block-cache misses and decoding. Running its setup and 500 scalar lookups produced 943 hits and 57 misses across the DB's data- and index-block probes.
- **Why**: The default-feature workload reads 2,000 rows with 100-byte values using a 256 KiB cache and a stride of seven. Neighboring probes reuse blocks. The counts describe MMDB's cache, not device reads.
- **Fix**: Label this as a mixed-hit workload, or change the trace and verify the miss ratio before using it to measure miss cost.

---

## Won't Fix

### [MEDIUM] compaction: a 4 GiB SST size target truncates to zero on 32-bit targets

- **Where**: `src/compaction/leveled.rs` (`execute_sub_compaction_io`, the `target_file_size_base as usize` split check).
- **What**: Compaction casts the configured `u64` target to `usize`. On a 32-bit target, `target_file_size_base = 1 << 32` becomes zero, so a rewrite requests an SST split at every distinct user-key boundary.
- **Reason**: At `src/compaction/leveled.rs:896–903`, the narrowed target makes the size predicate true even below the metadata split threshold; the distinct-user-key guard still defers the cut. The supported 64-bit ABIs preserve this value. The project accepts the 32-bit behavior under its [architecture policy](../README.md#supported-architectures).

### [LOW] sst: some 32-bit Linux targets cannot compile `advise_willneed`'s `i64` `posix_fadvise` arguments

- **Where**: `src/sst/table_reader/mod.rs` (`TableReader::advise_willneed`, the `i64::try_from` conversions passed to `libc::posix_fadvise`).
- **What**: `advise_willneed` converts `offset` and `len` with `i64::try_from` and passes them directly to `libc::posix_fadvise`. On 32-bit GNU configurations that do not select `riscv32`, `gnu_time_bits64`, or `gnu_file_offset_bits64`, and on 32-bit uClibc configurations with a 32-bit `c_long`, `libc::off_t` is `i32`, so compilation fails with `E0308` mismatched types. The `target_os = "linux"` cfg excludes Android.
- **Reason**: The Linux call at `src/sst/table_reader/mod.rs:2488–2505` still passes `i64`. In `libc-0.2.191`, `linux/gnu/b32/mod.rs:17–60` selects `i32` outside the named exceptions; `linux/uclibc/arm/mod.rs` uses `c_long` and `linux/uclibc/mips/mips32/mod.rs` uses `i32`. Both supported 64-bit ABIs use `i64`. Affected 32-bit targets are outside the [supported architecture guarantee](../README.md#supported-architectures).

---

## Rejected

### iterator: backward-to-forward switching skips remaining keys after a saved overshoot
- **Where**: `src/iterator/bidi_iter.rs` (`lazy`, first backward call and forward resumption), `src/iterator/db_iter.rs` (`prev`, `next_lazy`)
- **Claim**: With keys `a,b,c,d,e`, passing an iterator positioned by `seek_to_last(); prev()` to `BidiIterator::lazy`, consuming `e,d` through `next_back()`, then calling `next()` should return `c,b,a` rather than `None`.
- **Reason**: `lazy` preserves the input iterator's remaining forward entries. After this positioning, the current key is `d` and direct forward collection returns `d,e`. Consuming both from the back exhausts that range; `c,b,a` are outside it. For an unpositioned iterator, consuming `e,d` from the back leaves `a,b,c` in forward order. Public integration tests `test_bidi_reverse_primed_preserves_remaining_entries` and `test_bidi_backward_then_forward_reads_remaining_in_order` cover both cases; the reverse-primed case checks every two-read direction combination against the directly collected sequence in memtable and flushed/compacted storage.

---

### SST: an index separator that is a range-deletion key makes point lookups miss a visible entry
- **Where**: `src/sst/table_builder.rs` (`shorten_separator`), `src/sst/table_reader/mod.rs` (`point_value_with_probe`, `partition_point_index_leaf`)
- **Claim**: An index separator encoded with `ValueType::RangeDeletion` can exceed a visible data key in its block or skip a block that holds the target.
- **Reason**: `RangeDeletion` entries route directly to `add_range_fragment` without touching `data_block`, and `shorten_separator` emits `InternalKey::new(&prefix, MAX_SEQUENCE_NUMBER, ValueType::RangeDeletion)` only when `lo < prefix < hi` strictly as user keys (equal-user-key boundaries retain the full unshortened `last_key`). Thus `last_key < separator < next_first_key` holds in internal-key order without crossing any data key's user key, and `ReadState::point_lookup` folds covering range tombstones independently via `covering_sequence`.

---

### write path: `close`/`compact_range`/stop-drain holding `write_queue` across install can deadlock a group-commit leader
- **Where**: `src/db.rs` (`acquire_write_barrier`, `release_write_leadership`, `maybe_throttle_writes`, `prune_settled_dead_keys`)
- **Claim**: A barrier waiting for a leader holds `write_queue` across that wait, preventing the leader from finishing, or re-enters the mutex during pruning.
- **Reason**: The barrier releases the mutex in `write_cv.wait`. The leader clears `leader_active` under the mutex and notifies waiting barriers. Throttling runs before enqueue, and the flush, compaction and group-completion paths release their write guards before pruning.

---

### WAL: `WalWriter` needs a `Drop` impl to avoid losing buffered records
- **Where**: `src/wal/writer.rs`
- **Claim**: `BufWriter` discards its buffer on drop, so a `WalWriter` dropped without an explicit flush silently loses up to one buffer of records.
- **Reason**: `std::io::BufWriter` attempts to flush its buffer on drop and ignores errors. For WAL-enabled batches processed by a write group, the explicit flush or sync establishes the acknowledgement boundary. Increasing the buffer capacity preserves this behavior.

---

### memtable: range tombstones evade `approximate_size` accounting
- **Where**: `src/memtable/mod.rs`, `src/types.rs`
- **Claim**: valid `delete_range(begin, end)` entries with `begin < end` are nearly free in `approximate_size()`, so their volume never triggers a flush.
- **Reason**: Valid range deletions charge arena slabs, the raw range vector, endpoint bytes, and tombstone-index heap (`tombstone_index_bytes`) across `MemTable::put`, `put_batch`, and frozen fragmentation. Those charges accumulate toward rotation.

---

### write path: group-commit queue depth is unbounded
- **Where**: `src/db.rs` (`WriteQueueState`)
- **Claim**: the `VecDeque<*mut WriteRequest>` grows without limit, allowing unbounded memory growth under write pressure.
- **Reason**: A waiting follower has one outstanding request and spins or parks inside its synchronous write call. Queueing more live requests requires more caller threads. The arrival path checks `can_drain_with` before taking leadership, and a promoted follower must be the queue head.
