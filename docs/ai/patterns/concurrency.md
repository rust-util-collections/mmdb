# Concurrency Review Patterns

## Model

Start with the [read view and worker lifecycle](../../architecture.md) and
the [write and flush stages](../../architecture/writes.md).

## Lock & Synchronization Hierarchy

Derive edges from live code (`src/db.rs`, `src/db/flush.rs`, `src/db/ingest.rs`, `src/db/read.rs`, `src/db/snapshot.rs`, `src/manifest/version_set.rs`):

`lock_file` → `maintenance` / `write_queue` → `inner` → `compacting_files` → `{snapshot_list, manifest_writer, dir_sync → manifest_writer, flush_queue.progress, flush_queue.standby_wal, table_cache, block_cache, dead_keys → dead_key_sweep.owed, read_compaction_hints}` → `{compaction_notify, bg_error, builds}`.

`dead_keys` nests `dead_key_sweep.owed`: registration, pruning and
`clear_dead_keys` mutate the owed threshold cohort only while holding the
registry write lock, and the flush/ingest re-arm reads the registry and the
cohort together under the registry read lock.

`filtered_dead_keys` is a standalone leaf lock: `LazyDeleteFilter::filter`
releases `dead_keys` before recording a matched key, and `clear_dead_keys`,
`close`, `Drop`, and post-compaction/sweep pruning acquire it only when no
other lock is held.

`flush_queue.crash_discard` is a leaf lock in production: crash-mode publication
and discarding a locally prepared standby WAL hold it across the mode check and
unlink. The discard path releases `progress`, `inner`, `standby_wal`, and the
writer before taking it; production code acquires no other lock while it is
held. Test builds additionally acquire the `after_discard_check` and
`before_crash_store` hook mutexes under `crash_discard`.

`manifest_writer` and `dir_sync` are siblings because most paths take one or
the other. Under `DB::inner`, `VersionSet::maybe_compact_manifest` also nests
them as `dir_sync` → `manifest_writer`. That nesting happens only after the
`CURRENT` temp file is written and renamed and the new writer is installed
(no parent-directory guard is held for those steps): while holding `dir_sync`
for the post-rename parent-directory `sync_all`, it takes `manifest_writer`
to poison the writer on a sync failure and to re-check the poison under both
guards before unlinking the fallback `MANIFEST`. The reverse order is never
taken. Independent locks — including `compaction_notify`, `bg_error` and
`builds` — keep their listed order.

`parking_lot` locks are non-reentrant. Group commit holds `inner` while
appending and flushing or syncing the WAL and applying the group to memory.
WAL sealing and fallback creation run outside `inner`. A stale standby file
can be unlinked under `inner`. Flush and compaction build SSTs and confirm
MANIFEST durability outside `inner`. Installing the edit, including a
possible MANIFEST rotation, runs under `inner`.

## Invariants

**CC1 View-before-sequence read barrier** — `ReadState::point_lookup`,
`grouped_point_lookup` and `scan` pin the `SuperVersion` before resolving
visibility. A latest read takes the minimum of `committed_sequence` and
that view's `ingest_ceiling`, loading both with `Acquire`. An
explicit snapshot supplies its checked sequence. The grouped lookup uses
one view and sequence for every slot, including duplicates. Writers publish
the sequence with `Release` after all memtable inserts. The pinned view
keeps the reader's sources alive through concurrent compaction. Check a
reader paused after pinning the old view through sorted ingestion and a
subsequent write. It must still see the pre-ingest state. Latest-state
mutations revalidate their inputs under `DB::inner`.
[Read path](../../../src/db/read.rs) · [Ingestion race tests](../../../src/db/ingest.rs)

**CC2 Group commit & post-commit boundary** — cap batch groups by `(write_buffer_size / 2).min(MAX_WRITE_BATCH_GROUP_BYTES)` (always admitting entry 0), reserve contiguous sequences, append vectored WAL records in group order (`DisableWal` skipped; a fence with an outstanding target requires `sync_data()` even with 0 ops), `sync_data()` / `flush()`, insert into `active_memtable` in the same order, publish `committed_sequence` (`Release`), and advance `synced_wal_seq` on sync. Once `committed_sequence` is published, any post-commit failure (`append_error` on later batches or `submit_active()` auto-freeze error) must still return `Ok(())` to already-committed callers while latching fail-stop for subsequent calls.

**CC3 Unlocked WAL rotation & FIFO `FlushQueue`** — only the active `write_queue` leader (or `close()` after draining writers and `maintenance`) enters `freeze_memtable`, so taking `wal_writer = None` across unlocked seal/create cannot race another writer; on seal/create error, restore `old_wal` and fail-stop. `immutable_memtables` pushes newest-first (`push_front`), `SuperVersion` reads front-to-back, and `mmdb-flush` pops oldest (`pop_back`) only *after* `confirm_manifest_durable` succeeds. A valid nonempty `no_slowdown` batch receives `ErrorKind::Busy` from a full
immutable queue or when L0 reaches its slowdown threshold (including stop
pressure). Validate the batch before checking pressure. The group leader
rechecks immutable capacity for each queued nonblocking member and checks the
installed L0 count under `DB::inner` before range-stripe and same-key admission. Reject before assigning that request a sequence or appending its
WAL record. On L0 refusal, signal compaction when the observed count also
meets `l0_compaction_trigger`, so an earlier overlapping claim cannot strand
eligible work. A group can still publish an admitted neighbor. Waiters release
their stack-backed requests only after leader completion.

**CC4 Unlocked compaction, claims, & `l0_install_epoch`** — release `CompactionClaim` *before* signaling `compaction_notify` so woken workers never see newly flushed L0 SSTs still in `in_flight` and go back to sleep. Release `CompactionClaim` before post-compaction dead-key pruning acquires `write_queue`, because L0 stop-trigger drains wait on `CompactionClaims` under `write_queue`. Full-level `LevelRewrite` records `l0_install_epoch` (incremented on every freeze and flush completion); if `0 -> 0` races a freeze/flush, discard created outputs and switch to `L0 -> L1`. `SstBuilds` tracks threads inside flush, compaction, and `ingest_sorted` SST builds. Check the same-DB operations that would wait for the callback itself against the [callback guard contract](../../architecture.md#lock-acquisition-order).

**CC5 Fail-stop publication order** — publish `*bg_error.lock() = Some(msg)` and `has_bg_error.store(true, Ordering::Release)` *before* waking `FlushQueue` waiters (`flush_queue.fail(...)`), and serialize directory/MANIFEST `fsync` failures with `VersionSet::poisoned` (`Release`) so woken or queued threads fail with `ErrorKind::Background`. `ReadState::check_readable()` checks lifecycle state before `fail_stop_error()`. A registered SST build callback can read while explicit close drains it. `DB::close()` surfaces any fail-stop error to callers.

**CC6 `SnapshotLease` & `MaintenanceState` lifecycle** — A borrowed `Snapshot` holds `&DB`. Clones of an `ArcSnapshot` share one
`SnapshotLease` with a `Weak<ReadState>`, allowing the DB to close and
release its readers and directory lock. Both snapshot kinds are DB-bound.
A cross-DB read returns `InvalidArgument` while the originating handle is
open. Check dead-key sweep retries after snapshot release. `DB::close()`
drains maintenance operations (flush, compact, compact range, sorted
ingestion, and the infallible lazy-delete publications), then waits for write
leadership before stopping workers.

## Checklist

- [ ] Acyclic lock order, including group WAL I/O under `inner` and unlocked WAL seal and SST builds
- [ ] `SuperVersion` pinned before `committed_sequence` (`Acquire`); `committed_sequence` (`Release`) stored after MemTable inserts
- [ ] Post-commit rotation/queue errors never return `Err` for already-committed writes
- [ ] `CompactionClaim` dropped before notifying `compaction_notify`; condvar waits loop-recheck predicates
- [ ] `bg_error` + `has_bg_error` (`Release`) stored before `flush_queue.fail(...)`
- [ ] `SstBuilds` guards all SST-building paths against callback re-entrancy
- [ ] `MaintenanceState`, `write_queue`, `mmdb-flush`, and `mmdb-compaction-{i}` drain cleanly in `close()` and `Drop`
