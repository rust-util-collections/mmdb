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

### [HIGH] Windows: writable open uses ordinary file handles for directory durability

- **Where**: `src/db/directory.rs:52–92`, `src/wal/writer.rs:75–95,289–302`, `src/manifest/version_set.rs:637–645,674–679,1044,1587–1595`.
- **What**: On 64-bit Windows, creating a writable store or reopening a healthy one requires `File::open` on a directory, which fails even when the caller may create ordinary files there. Passing an existing empty directory to `DB::open` passes `directory::create_durable` because `src/db/directory.rs:71–79` swallows `PermissionDenied` (`ERROR_ACCESS_DENIED`) as a search-only ancestor, creates the MANIFEST at `version_set.rs:637–642`, then reaches `WalWriter::from_created_file` (`writer.rs:87–88`) and `sync_parent_dir`, whose directory open at `writer.rs:297–301` fails before `version_set.rs:645`. Passing a non-existent child fails first when `directory::create_durable` opens its parent at `directory.rs:82–84`.
- **Why**: Rust's ordinary Windows `File::open` does not request `FILE_FLAG_BACKUP_SEMANTICS`, required for opening a directory; WAL creation and MANIFEST publication require these opens. Separately, writable `LOCK` acquisition uses `flock` only under `#[cfg(unix)]` (`src/db.rs:1384–1387,1795–1796`), matching `docs/usage.md:42–45`, whereas `test_directory_lock_prevents_double_open` (`src/db.rs:10045–10057`) asserts double-open exclusion without `#[cfg(unix)]`. The Win32 behavior was traced statically; no native Windows test ran.
- **Fix**: Use a Windows-supported directory durability implementation for `create_durable`, WAL creation, and MANIFEST publication, and verify create, sync, close, and reopen on native Windows. Either gate `test_directory_lock_prevents_double_open` on `cfg(unix)` to match `docs/usage.md:42–45` or implement an explicit Windows exclusive-open contract.

### [MEDIUM] WAL: group sequence exhaustion rejects a fence that needs no sequence

- **Where**: `src/db.rs:4312–4340,4473–4479,4626–4708` (`DB::complete_write_group`, `DB::enqueue_write`, `DB::write_batch_group`).
- **What**: If the last available sequence was used by a `WalAsync` put and `sync_wal()` groups with another put, both callers receive `InvalidArgument`. The same outstanding fence alone successfully syncs the WAL. An earlier admitted batch that would fit is also rejected with the group error.
- **Why**: In `DB::write_batch_group`, the leader filters individual capacity refusals (`4626–4639,4656–4669`) and sums admitted operations (`4672–4679`). A fence contributes zero, so a fence-only group takes the sync path at `4680–4694`; a group containing a put reaches the exhaustion check at `4696–4708`, which returns `Err(InvalidArgument)` early before the append loop (`4722–4747`) or syncing the fence. `DB::enqueue_write` (`4473–4479`) distributes that result through `DB::complete_write_group` (`4312–4340`), which fills only unset results and preserves any earlier `Busy`. `docs/usage.md:85` requires the fence to add no record or sequence. The mixed-fence test at `src/db.rs:12129` does not reach the limit. This outcome is statically traced.
- **Fix**: Reserve sequences per admitted request in FIFO order while leaving zero-operation fences eligible. At the sequence limit, verify the put's refusal, the fence's success and watermark, partial-fit group admission at `MAX - 1`, and unchanged WAL length and committed sequence.

### [LOW] build: the Unix directory flock does not compile on `x86_64-pc-solaris`, `*-wrs-vxworks`, or `aarch64-unknown-nuttx`

- **Where**: `src/db.rs:1072–1084` (`DirLock::drop`), `1550–1597` (`acquire_dir_flock`), called at `1771,1796` (`DB::open_impl`).
- **What**: The `#[cfg(unix)]` lock path references `libc::flock` and `LOCK_SH`/`LOCK_EX`/`LOCK_NB`/`LOCK_UN` bindings absent on `libc`-supported 64-bit `cfg(unix)` targets including `x86_64-pc-solaris`, `x86_64-wrs-vxworks`, `aarch64-wrs-vxworks`, and `aarch64-unknown-nuttx`.
- **Why**: Inspected `libc-0.2.191` declarations exclude `flock` on Solaris (`src/unix/mod.rs:2271`, with `LOCK_*` only in `solarish/illumos.rs:154–157`) and omit the required `flock`/`LOCK_*` bindings in VxWorks (`src/lib.rs:270–275`) and NuttX (`src/unix/mod.rs:2559–2561`). `rustc --print cfg` identifies these as 64-bit `cfg(unix)` x86_64 or aarch64 targets within the [architecture guarantee](../README.md#supported-architectures), whereas non-`flock` platforms are documented to open unlocked (`src/db.rs:1384–1387`, `docs/usage.md:42–45`). Static declaration trace; no cross-target build ran.
- **Fix**: Restrict the `flock` calls in `DirLock::drop` and `acquire_dir_flock` to Unix targets whose `libc` module provides `flock` and `LOCK_*` (falling back to the documented unlocked behavior on non-`flock` targets unless an alternative lock primitive is added and contracted).

### [LOW] build: the packaged crate's default library-test target fails to compile

- **Where**: `src/db/read.rs:878`, `src/pinned.rs:125–127`, `Cargo.toml:29–30`.
- **What**: The repository's path-only self dev-dependency enables `test-utils`, but the packaged manifest drops it. In an unpacked `mmdb-6.0.11.crate`, `cargo test --lib --no-run` exits 101 with `E0599` for `sst_backing_charge`; adding `--features test-utils` succeeds.
- **Why**: The library test references a helper gated only on `feature = "test-utils"`. The failure and feature-enabled control were executed against a freshly packaged crate; the shipped library build is unaffected.
- **Fix**: Gate the helper on `cfg(any(test, feature = "test-utils"))`, or gate the referencing test, so the crate's own test target compiles without its repository-only self dev-dependency.

### [LOW] flush: flush worker panic discards the collector panic payload

- **Where**: `src/db/flush.rs:335–343` (`FlushQueue::run`), `src/db.rs:8696–8735` (`collector_panic_during_flush_fail_stops`), `src/options.rs:458–466`; compare `src/db.rs:2818–2829`.
- **What**: A panic inside `ctx.flush(&frozen)` (for example from a user `BlockPropertyCollector::add` or `finish_block`) is caught in `FlushQueue::run` and converted into `Err(Error::background("flush worker panicked"))`, discarding the panic message.
- **Why**: `src/db/flush.rs:336–337` uses `.unwrap_or_else(|_| Err(Error::background("flush worker panicked")))` without downcasting or logging the payload, unlike the serial compaction worker (`src/db.rs:2818–2829,2835`). `collector_panic_during_flush_fail_stops` (`src/db.rs:8725–8729`) only checks `matches!(flushed, Ok(Err(_)))` and therefore does not verify that `"collector rejected boom"` survives into the flush error or latched fail-stop.
- **Fix**: Extract `String` and `&str` panic payloads at `src/db/flush.rs:336–337` (matching `src/db.rs:2818–2829`), log once, and assert in `collector_panic_during_flush_fail_stops` that the flush and subsequent fail-stop errors contain `"collector rejected boom"`.

### [LOW] compaction: parallel sub-compaction panics lose the filter payload in the fail-stop reason

- **Where**: `src/compaction/leveled.rs:1504–1508` (`LeveledCompaction::execute_compaction_io`), caller latch/return paths at `src/db.rs:994–995,2424–2434,2600–2612,2812–2816,3557–3571`; compare `src/db.rs:2818–2829`.
- **What**: A scoped sub-compaction panic becomes `Err(Error::background("sub-compaction thread panicked"))`, so the background worker takes `Ok(Err(msg))` at `src/db.rs:2812–2816` and latches `"compaction error: Background error: sub-compaction thread panicked"` (via `2430–2434`, and `compact_range` returns the payload-less error at `3557–3571`), discarding a user compaction filter's panic text instead of latching `"compaction thread panicked: <payload>"`.
- **Why**: The join arm at `leveled.rs:1505–1508` matches `Err(_)`. The serial compaction and dead-key-sweep worker paths extract `String` and `&str` panic payloads (`src/db.rs:2818–2829`, verified by compaction/sweep tests at `12407–12508,12511–12601`). Parallel execution requires a level ≥1 compaction with at least two actual sub-compactions. The inline write-stall placeholder is a separate intentional path. This is a static trace.
- **Fix**: Extract the joined panic payload in `LeveledCompaction::execute_compaction_io` into the returned error and test a filter panic through a parallel background compaction with an eligible live, unmasked value.

### [LOW] tests: crash-recovery CWD test treats any inherited `MMDB_TEST_CHANGE_CWD` value as the child mode

- **Where**: `tests/crash_recovery.rs:14–17,63–109` (`relative_store_survives_working_directory_change`).
- **What**: Any inherited value (including `0`) selects child mode before temporary-directory setup. Without `other/`, the test opens `store/` in the caller's directory, writes `key=value` (`make_opts()` uses `error_if_exists = false`), and panics at line `77`; if an empty `other/` exists, `return` at line `83` exits `0` as a false pass, bypassing the `other/store` and reopened-value assertions at lines `86–108`.
- **Why**: Line `68` checks only `env::var_os("MMDB_TEST_CHANGE_CWD").is_some()` rather than a child-scoped path/token. This creates a test-isolation hazard and false pass when `MMDB_TEST_CHANGE_CWD` is set externally.
- **Fix**: Pass a parent-created private path in `MMDB_TEST_CHANGE_CWD` and verify it matches the child's working directory before opening the store.

### [LOW] tests: read-only syscall trace parser splits quoted arguments on every quote

- **Where**: `tests/read_only.rs:213–236,238–269,389–398` (`args_touch_store`, `open_has_write_intent`, `store_mutating_syscall`, `store_read_only_open`).
- **What**: An escaped `"` or `) =` inside a store pathname causes `store_mutating_syscall` to miss real write-intent syscalls silently at `389–392` (false negative) and causes `store_read_only_open` to miss traced read-only opens and fail `observed_store_open` spuriously at `395–398`.
- **Why**: `args_touch_store` (`213–228`) splits on every `"` without unescaping, and `store_mutating_syscall` (`243`) and `store_read_only_open` (`267`) split on the first literal `) =` even inside a quoted pathname, which truncates `args` before the open flags so `open_has_write_intent` (`230–236`) inspects the filename prefix instead of the flags. Both helpers are pure Rust string functions directly reproducible via unit tests like `read_only_trace_rejects_descriptor_write_intent` (`271–333`) without `strace`; the live `strace` probe was skipped locally because `strace` was absent and `CI` unset.
- **Fix**: Parse quoted syscall arguments with escape awareness and locate the `) =` result delimiter outside quoted strings; reuse that parser across `args_touch_store`, `open_has_write_intent`, `store_mutating_syscall`, and `store_read_only_open`.

---

## Won't Fix

### [MEDIUM] compaction: a 4 GiB SST size target truncates to zero on 32-bit targets

- **Where**: `src/compaction/leveled.rs` (`execute_sub_compaction_io`, the `target_file_size_base as usize` split check).
- **What**: Compaction casts the configured `u64` target to `usize`. On a 32-bit target, `target_file_size_base = 1 << 32` becomes zero, so a rewrite requests an SST split at every distinct user-key boundary.
- **Reason**: At `src/compaction/leveled.rs:896–903`, the narrowed target makes the size predicate true even below the metadata split threshold; the distinct-user-key guard still defers the cut. The supported 64-bit ABIs preserve this value. The project accepts the 32-bit behavior under its [architecture policy](../README.md#supported-architectures).

### [LOW] sst: some 32-bit Linux targets cannot compile `advise_willneed`'s `i64` `posix_fadvise` arguments

- **Where**: `src/sst/table_reader/mod.rs:2550–2575` (`TableReader::advise_willneed`), especially the `libc::posix_fadvise` call at `2568–2573`.
- **What**: `advise_willneed` converts `offset` and `len` with `i64::try_from` and passes them directly to `libc::posix_fadvise`. Some 32-bit GNU and uClibc Linux configurations define `off_t` as `i32` (or `c_long`), so the call is predicted to fail type checking with `E0308`. The `target_os = "linux"` cfg excludes Android.
- **Reason**: In `libc-0.2.191`, `linux/gnu/b32/mod.rs:17–60` defines `off_t` as `i32` outside `riscv32`, `gnu_time_bits64`, and `gnu_file_offset_bits64`; in uClibc, `linux/uclibc/arm/mod.rs` uses `c_long` and `linux/uclibc/mips/mips32/mod.rs` uses `i32`. `x86_64-unknown-linux-gnux32` selects libc's `b64` definition and uses `i64`. Checked conversion to `libc::off_t` (skipping unrepresentable ranges) would fix compilation, but both supported 64-bit ABIs use `i64`, and affected 32-bit targets are outside the [supported architecture guarantee](../README.md#supported-architectures). This is based on inspected declarations; no 32-bit build was executed.

### [LOW] compaction: `compute_split_points` overflows 32-bit `usize` multiplication at high file and subcompaction counts

- **Where**: `src/compaction/leveled.rs:477–500` (`compute_split_points`), `build_sub_tasks` at `504–520`.
- **What**: With `65,538` target-level files having distinct largest user keys (`boundaries.len() = 65,537`) and `max_subcompactions = 65,537` (`desired_splits = 65,536`), `i = 65,536` evaluates `i * boundaries.len() = 65,536 * 65,537 = 4,295,032,832`. On a 32-bit target, debug builds panic on `usize` overflow and release builds wrap to `idx = 0`, repeating `boundaries[0]` and breaking the strictly increasing split-boundary invariant (`481`).
- **Reason**: `desired_splits < boundaries.len()` (`489–492`), so `i * boundaries.len() < boundaries.len()^2`. On supported 64-bit `x86_64` and `aarch64` ABIs, overflowing `u64` requires more than `2^32` target SSTs in one compaction (`>100 GiB` of `boundaries` metadata alone), whereas on 32-bit ABIs the overflow triggers at `65,538` files. Confirmed 32-bit-only defects are recorded under `Won't Fix` per the [supported architecture policy](../README.md#supported-architectures). Static trace; `target_inputs_keep_level_order_for_split_points` (`3240–3334`) uses 3 target files.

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
