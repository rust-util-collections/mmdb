# Storage-Engine Review Findings

> Maintained by `$x-review-record` and `$x-fix` (and `$x-overhaul` through them). Forms and severities: `docs/ai/review-core.md`.
>
> Severities: CRITICAL, HIGH, MEDIUM, LOW.
>
> **Won't Fix** records confirmed defects accepted under the [disposition rules](ai/workflow-policy.md#5-finding-dispositions). When updating the registry, record defects confined to unsupported architectures here with the affected target and evidence. Re-check entries when their code or assumptions change and during full audits.
>
> **Rejected** is a disproven claim, not a deferred defect. Re-check it only when its cited code or invariant changes.
>
> Do not reclassify an entry just to empty Open. No dates.

## Open

### [HIGH] Windows: writable open uses ordinary file handles for directory durability

- **Where**: `src/db/directory.rs:53–93`, `src/wal/writer.rs:75–96,265–278`, `src/manifest/version_set.rs:632–643,672–677,1037,1542–1551`.
- **What**: On 64-bit Windows, creating a writable store or reopening a healthy one requires `File::open` on a directory, which fails even when the caller may create ordinary files there. Passing an existing empty directory to `DB::open` passes `directory::create_durable` because `src/db/directory.rs:72–80` swallows `PermissionDenied` (`ERROR_ACCESS_DENIED`) as a search-only ancestor, creates the MANIFEST at `version_set.rs:632–641`, then reaches `WalWriter::from_created_file` (`writer.rs:88–89`) and `sync_parent_dir`, whose directory open at `writer.rs:273–277` fails before `version_set.rs:643`. Passing a non-existent child fails first when `directory::create_durable` opens its parent at `directory.rs:83–85`.
- **Why**: Rust's ordinary Windows `File::open` does not request `FILE_FLAG_BACKUP_SEMANTICS`, required for opening a directory; WAL creation and MANIFEST publication require these opens. Separately, writable `LOCK` acquisition uses `flock` only on the Unix targets whose `libc 0.2.191` bindings provide it (the shared directory-lock `cfg` predicate in `src/db.rs`), matching `docs/usage.md:42–46`, and `test_directory_lock_prevents_double_open` (`src/db.rs:9880–9896`) now uses that same predicate. The Win32 behavior was traced statically; no native Windows test ran.
- **Fix**: Use a Windows-supported directory durability implementation for `create_durable`, WAL creation, and MANIFEST publication, and verify create, sync, close, and reopen on native Windows. The directory lock test now shares the Unix `flock` platform predicate, so it is not part of this Windows durability fix.

---

## Won't Fix

### [MEDIUM] compaction: a 4 GiB SST size target truncates to zero on 32-bit targets

- **Where**: `src/compaction/leveled.rs` (`execute_sub_compaction_io`, the `target_file_size_base as usize` split check).
- **What**: Compaction casts the configured `u64` target to `usize`. On a 32-bit target, `target_file_size_base = 1 << 32` becomes zero, so a rewrite requests an SST split at every distinct user-key boundary.
- **Reason**: At `src/compaction/leveled.rs:911–919`, the narrowed target makes the size predicate true even below the metadata split threshold; the distinct-user-key guard still defers the cut. The supported 64-bit ABIs preserve this value. The project accepts the 32-bit behavior under its [architecture policy](../README.md#supported-architectures).

### [LOW] sst: some 32-bit Linux targets cannot compile `advise_willneed`'s `i64` `posix_fadvise` arguments

- **Where**: `src/sst/table_reader/mod.rs:2489–2514` (`TableReader::advise_willneed`), especially the `libc::posix_fadvise` call at `2507–2512`.
- **What**: `advise_willneed` converts `offset` and `len` with `i64::try_from` and passes them directly to `libc::posix_fadvise`. Some 32-bit GNU and uClibc Linux configurations define `off_t` as `i32` (or `c_long`), so the call is predicted to fail type checking with `E0308`. The `target_os = "linux"` cfg excludes Android.
- **Reason**: In `libc-0.2.191`, `linux/gnu/b32/mod.rs:17–60` defines `off_t` as `i32` outside `riscv32`, `gnu_time_bits64`, and `gnu_file_offset_bits64`; in uClibc, `linux/uclibc/arm/mod.rs` uses `c_long` and `linux/uclibc/mips/mips32/mod.rs` uses `i32`. `x86_64-unknown-linux-gnux32` selects libc's `b64` definition and uses `i64`. Checked conversion to `libc::off_t` (skipping unrepresentable ranges) would fix compilation, but both supported 64-bit ABIs use `i64`, and affected 32-bit targets are outside the [supported architecture guarantee](../README.md#supported-architectures). This is based on inspected declarations; no 32-bit build was executed.

### [LOW] compaction: `compute_split_points` overflows 32-bit `usize` multiplication at high file and subcompaction counts

- **Where**: `src/compaction/leveled.rs:474–509` (`compute_split_points`), `build_sub_tasks` at `512–558`.
- **What**: With `65,538` target-level files having distinct largest user keys (`boundaries.len() = 65,537`) and `max_subcompactions = 65,537` (`desired_splits = 65,536`), `i = 65,536` evaluates `i * boundaries.len() = 65,536 * 65,537 = 4,295,032,832`. On a 32-bit target, debug builds panic on `usize` overflow and release builds wrap to `idx = 0`. The selected indices are therefore `1, 2, …, 65,535, 0`: index `0` appears once, and the final split boundary goes backwards, violating the strictly increasing split-boundary invariant (`504–507`).
- **Reason**: `desired_splits < boundaries.len()` (`497–500`), so `i * boundaries.len() < boundaries.len()^2`. On supported 64-bit `x86_64` and `aarch64` ABIs, reaching the first overflowing scale (`2^32 + 1` boundaries) would make the 24-byte `Vec` headers alone occupy about `96 GiB`, with key allocations and file metadata adding to that, whereas on 32-bit ABIs the overflow triggers at `65,538` files. Confirmed 32-bit-only defects are recorded under `Won't Fix` per the [supported architecture policy](../README.md#supported-architectures). Static trace; `target_inputs_keep_level_order_for_split_points` (`3318–3412`) uses 3 target files.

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
