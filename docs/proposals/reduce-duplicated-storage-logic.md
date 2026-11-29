# Consolidating duplicated storage logic in MMDB

**Implemented.** Compaction input bounds, SST entry-header decoding, per-level point-read selection, index-leaf cache probing and admission, post-compaction L0 unpinning and view publication, WAL test path lookup, and sequential scan benchmark registration now each keep one shared rule per module while preserving caller-specific lifetime, locking, claim-release, and durability boundaries.

The baseline inspection covered 78 tracked Rust files at `852357d9edcd`: 51 under `src/`, 12 integration test files, nine benchmark files, two examples, and four programs accompanying the documentation. Matching fragments were checked against live callers, boundary invariants, feature-gated builds (`bench-metrics` and library-only builds without `test-utils`), and deterministic counter tests on Linux x86-64.

## Phase 1. Refactor within individual modules

### 1. Compute compaction input bounds once

Three code paths calculated the smallest and largest user keys across input files: one in `overlapping_files_for_inputs` and two in `overlapping_files_in_disjoint_level`. All three skip a file if either metadata bound is missing. The aggregate interval must include gaps between inputs: if the inputs cover `[a,c]` and `[x,z]`, a target file covering `[m,n]` must join the compaction because the merged output can span that gap. [Aggregate user-key bounds](../../src/compaction/leveled.rs#L228) · [General picker](../../src/compaction/leveled.rs#L247) · [Disjoint-level fast path and extent expansion](../../src/compaction/leveled.rs#L300)

`input_user_key_bounds(inputs: &[TableFile]) -> Option<(&[u8], &[u8])>` now computes those borrowed endpoints once, copying them only when pushing an owned `UserKeyRange::File`. `build_sub_tasks` reuses `file_metadata_overlaps_bounds` for both target files and `L1+` source files while keeping all source files in every L0 subtask. [Existing overlap predicate](../../src/compaction/leveled.rs#L143) · [Split points](../../src/compaction/leveled.rs#L465) · [Subtask construction](../../src/compaction/leveled.rs#L503)

**Verification.** Selected target files retain level order, range tombstones reaching into sibling files expand selection, a subtask covering `[m,t)` includes a file ending at `m` and excludes one starting at `t`, and the tombstone-free disjoint picker preserves its binary-search visit bound. [Target file order](../../src/compaction/leveled.rs#L3231) · [Split boundary](../../src/compaction/leveled.rs#L2597) · [Picker file visits](../../src/compaction/leveled.rs#L3814) · [Gap and subtask bounds](../../src/compaction/leveled.rs#L3936)

### 2. Share the SST entry-header parser and reuse `BlockIterator`'s key buffer

`decode_entry_at` previously duplicated the three-varint decode and key/value bound checks in `decode_entry_header_slow`. Inspection of live callers also showed that `BlockIterator::next` was the sole non-test caller of `decode_entry_at` and allocated two `Vec<u8>` key buffers per entry (`decode_entry_at` plus `self.key = key.clone()`).

`BlockIterator::next` now delegates directly to `decode_entry_reuse`, updating `self.key` in place and dropping two write-only value-offset fields, while test-only `decode_entry_at` delegates header parsing and bound checks to `decode_entry_header`. [Owned test decoder](../../src/sst/block.rs#L722) · [Header parser](../../src/sst/block.rs#L790) · [Buffer-reusing decoder](../../src/sst/block.rs#L861) · [BlockIterator](../../src/sst/block.rs#L1060)

**Verification.** Valid 1-, 2-, and 3-byte varint headers yield identical keys, values, and next offsets across decoders; steady-state `BlockIterator` steps allocate only the yielded key and value; and truncated payloads, oversized shared prefixes, and segment-straddling entries still report `ErrorKind::Corruption` via `BlockIterator::error()`. [Malformed entries](../../src/sst/block.rs#L1386) · [Restart-segment boundaries](../../src/sst/block.rs#L1467) · [Decoder parity and allocation check](../../src/sst/block.rs#L1811)

## Phase 2. Consolidate read paths and check their costs

### 3. Share per-level SST selection for point reads

Both `with_value` and `point_lookup_in_view` walk SST levels from L0 down, fold covering range-deletion sequences before pruning by point metadata bounds, probe L0 newest-first and `L1+` via binary search, and sample hits at L2 or deeper. Per-key bottommost compaction checks in `leveled.rs` used the same `L1+` binary search. [Borrowed callback path](../../src/db/read.rs#L69) · [Grouped read caller](../../src/db/read.rs#L156) · [Shared point lookup](../../src/db/read.rs#L222)

`LevelFiles` now exposes `disjoint_candidate_slice` and `disjoint_point_candidate` for `L1+` lookups, and `read.rs` shares `update_level_covering_tombstone_seq`, `level_point_candidates` (slice-backed, zero heap allocation), and `ReadState::maybe_sample_l2_read`. Each caller retains control over result delivery so `with_value` invokes its `FnOnce` callback once after read-byte and L2 sampling while borrowing memtable or `COLD_BLOCK_SCRATCH` slices, and grouped reads publish total returned bytes across duplicate slots only after all slots succeed. [LevelFiles helpers](../../src/manifest/version.rs#L78) · [Tombstone and candidate helpers](../../src/db/read.rs#L524) · [L2 read sampling](../../src/db/read.rs#L269)

**Verification.** Owned, pinned, callback, existence, and grouped reads agree at the same snapshot across hits, misses, cross-file range deletions extending past `largest_key`, and keys equal to an exclusive tombstone end, while preserving range-directory visit counts, reentrant `with_value` reads, and zero-allocation warm/cold borrows. [Directory visits](../../src/db/read.rs#L587) · [Callback reentrancy and allocations](../../src/db/read.rs#L924) · [Cross-API snapshot parity](../../src/db/read.rs#L1113) · [Grouped reads across file boundaries](../../tests/grouped_reads.rs#L15)

### 4. Unify index-leaf cache probing, validation, and cold loading

`with_index_leaf` previously took a `Cow<'_, Block>` visitor and probed the cache via `get_cached_entry` (cloning `Arc<CachedBlock>`), even though `index_leaf_block` had become its sole caller (`|leaf| Ok(leaf.into_owned())`) after point lookups moved to `lookup_point_index_entry`.

`with_index_leaf` is now folded into `index_leaf_block` on top of `BlockCache::with_cached_arc` (cloning only `Block` on a warm hit), and both `index_leaf_block` and `lookup_point_index_entry` share `probe_cached_index_leaf`, `validate_and_cache_index_leaf`, and `load_cold_index_leaf`. [Validation and cold loader](../../src/sst/table_reader/mod.rs#L670) · [Shared cache probe](../../src/sst/table_reader/mod.rs#L710) · [General index-leaf reader](../../src/sst/table_reader/mod.rs#L771) · [Point index lookup](../../src/sst/table_reader/mod.rs#L1009)

**Verification.** Scalar SST lookups probe each index-leaf and data-block cache key once, cold reads with index admission disabled leave the cache empty, corrupt raw cached leaves report `ErrorKind::Corruption` without upgrading to `ValidatedKind::Index`, and hit/miss counters match across raw upgrades and warm hits. [Cache probe counts](../../src/cache/block_cache.rs#L965) · [Index partition bounds](../../src/sst/table_reader/mod.rs#L2904) · [Admission and raw-upgrade checks](../../src/sst/table_reader/mod.rs#L3540)

## Phase 3. Consolidate L0 unpinning and post-install publication

Four compaction paths unpin departed L0 inputs: regular background compaction, `compact_range`, `drain_l0`, and `LevelRewrite::run`. In addition, when a compaction output was discarded (`!cleanup.installed`), four of the five installation sites previously still refreshed `SuperVersion`, re-locked `DB::inner` to clone `manifest_sync_handle()`, and issued an unnecessary MANIFEST `fdatasync`.

`unpin_departed_l0_inputs` now handles all four L0-unpin paths, and `publish_installed_compaction` runs at the tail of the `DB::inner` critical section across all five installation sites: when `cleanup.installed` is true it unpins departed L0 inputs, updates `l0_file_count`, publishes `SuperVersion`, and returns `Some(manifest_sync_handle)` from the same lock acquisition; when discarded it returns `None` so callers skip `SuperVersion` publication, relocking, `confirm_manifest_durable`, and file unlinking. Caller-specific `l0_install_epoch` retries, `CompactionClaim` drop ordering before signaling workers, and foreground vs fail-stop error latching remain explicit at each call site. [L0 unpin and publish helpers](../../src/db.rs#L440) · [Level rewrite](../../src/db.rs#L687) · [Background compaction](../../src/db.rs#L1876) · [Hint compaction](../../src/db.rs#L2032) · [Manual range compaction](../../src/db.rs#L2965) · [L0 drain](../../src/db.rs#L4454)

**Verification.** Trivial moves release L0 first-block pins while keeping the physical SST at L1, snapshot-raced discarded installs retain both the L0 file and its cache pin without replacing `SuperVersion`, background failures hold claims until fail-stop publication, and crash recovery after compaction preserves state on reopen. [File survival after a discarded install](../../src/compaction/leveled.rs#L1988) · [Claims during background failure](../../src/db.rs#L5701) · [Pin and SuperVersion behavior across discard and trivial move](../../src/db.rs#L9408) · [Recovery after compaction](../../tests/crash_recovery.rs#L1170)

## Duplication in tests and benchmarks

| Area | Extraction | Details kept at the call site |
| --- | --- | --- |
| WAL recovery tests | Added `sorted_wal_paths` in `tests/crash_recovery.rs` and reused it across all seven sorted `.wal` lookups. | Each test still states whether it targets the first WAL, the newest active WAL, or a single-WAL assertion, along with its exact byte offset and reopen check. [Helper](../../tests/crash_recovery.rs#L20) · [Payload corruption](../../tests/crash_recovery.rs#L508) · [Zeroed fragment](../../tests/crash_recovery.rs#L656) · [Enlarged record length](../../tests/crash_recovery.rs#L709) |
| Sequential scan benchmarks | Extracted `register_seq_scan_group` in `benches/benchmarks.rs` for `bench_readseq` and `bench_scan_large`. | Preserves Criterion group names, scan counts, warm-cache priming scan, small-cache compaction, and `iter_with_setup` teardown outside timing. [Shared helper](../../benches/benchmarks.rs#L288) · [readseq](../../benches/benchmarks.rs#L355) · [scan_large](../../benches/benchmarks.rs#L607) |

## Validation

Run the targeted checks below from the repository root, plus standalone `--lib` and `--features bench-metrics` lint/test gates so feature-gated counters and non-`test-utils` builds stay warning-free.

| Area | Validation commands |
| --- | --- |
| Compaction bounds and SST entries | `cargo +stable test --lib compaction::leveled::`, `cargo +stable test --lib --features bench-metrics compaction::leveled::`, and `cargo +stable test --lib sst::block::` |
| Point reads and index cache | `cargo +stable test --lib db::read::`, `cargo +stable test --lib sst::table_reader::`, `cargo +stable test --lib scalar_sst_read_probes_each_cache_key_once`, and `cargo +stable test --test grouped_reads` |
| Compaction installation, pins, and recovery | `cargo +stable clippy --lib -- -D warnings`, `cargo +stable clippy --all-targets --features bench-metrics -- -D warnings`, `sh tools/with-test-fds.sh cargo +stable test --lib`, `cargo +stable test --test integration`, and `cargo +stable test --test crash_recovery` |
| Scan benchmarks | `cargo +stable bench --bench benchmarks -- --test readseq` and `cargo +stable bench --bench benchmarks -- --test scan_large` |
