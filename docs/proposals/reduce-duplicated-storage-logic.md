# Proposal to reduce duplicated storage logic in MMDB

**Draft for review.** Start with compaction key bounds and SST entry-header decoding. Each change puts one rule in one module and has a clear correctness check. Next, consolidate file selection for point reads and cache handling for index leaves. Review compaction installation last because its callers have different locking, file-claim, and durability requirements.

The review covered 78 tracked Rust files at `852357d9edcd`: 51 under `src/`, 12 integration test files, nine benchmark files, two examples, and four programs accompanying the documentation. We identified matching code fragments after stripping whitespace and line comments, then checked their callers, boundary conditions, and existing tests. The order below reflects how many places maintain the same rule and how directly its behavior can be verified. The findings come from static inspection. Implementation and performance measurements are pending.

## Phase 1. Refactor within individual modules

### 1. Compute compaction input bounds once

Three code paths calculate the smallest and largest user keys across input files. One is in `overlapping_files_for_inputs`, and two are in `overlapping_files_in_disjoint_level`. All three skip a file if either metadata bound is missing. The aggregate interval must include gaps between inputs. For example, if the inputs cover `[a,c]` and `[x,z]`, a target file covering `[m,n]` must join the compaction because the merged output can span that gap. [General picker](../../src/compaction/leveled.rs#L228) · [Disjoint-level fast path and extent expansion](../../src/compaction/leveled.rs#L298)

Extract a private `input_user_key_bounds(inputs: &[TableFile]) -> Option<(&[u8], &[u8])>` function. Binary search can use the borrowed endpoints directly. Copy them only when adding an owned interval to the queue. In `build_sub_tasks`, reuse the existing `file_metadata_overlaps_bounds` predicate for both source and target files. The split points are already sorted and deduplicated. Each L0 subtask still takes all source files. [Existing overlap predicate](../../src/compaction/leveled.rs#L143) · [Split points and subtask construction](../../src/compaction/leveled.rs#L502)

**Verification.** Check that selected target files retain key order and that a range tombstone extending into another file expands the selection. For a subtask covering `[m,t)`, include a file whose largest key is `m` and exclude one whose smallest key is `t`. Use the existing file-visit counter to check that the tombstone-free path retains its binary-search behavior. [Target file order](../../src/compaction/leveled.rs#L3292) · [Split boundary](../../src/compaction/leveled.rs#L2658) · [Picker file visits](../../src/compaction/leveled.rs#L3875)

### 2. Share the SST entry-header parser

Both `decode_entry_at` and `decode_entry_header_slow` read three variable-length integers for the shared key prefix, key suffix, and value lengths. Both then check the end offsets of the key and value. The buffer-reusing decoder, `decode_entry_reuse`, already delegates this work to `decode_entry_header`. Have `decode_entry_at` call the same parser, then check the prefix against the previous key and construct its owned key and value. [Owned entry decoder](../../src/sst/block.rs#L723) · [Header parser](../../src/sst/block.rs#L820) · [Buffer-reusing decoder](../../src/sst/block.rs#L891)

**Verification.** Compare the key, value, and next offset for valid entries. Truncated entries, prefixes longer than the previous key, and entries that cross a restart-segment boundary must still report corruption. Check that `BlockIterator::error()` distinguishes corruption from clean exhaustion. Retain the short-header fast path and pass the caller's segment boundary to the parser. [Iterator error propagation](../../src/sst/block.rs#L1110) · [Malformed entries](../../src/sst/block.rs#L1417) · [Restart-segment boundaries](../../src/sst/block.rs#L1498)

## Phase 2. Consolidate read paths and check their costs

### 3. Share per-level SST selection for point reads

Both `with_value` and `point_lookup_in_view` walk the levels. At each level they first find range tombstones covering the key and update the highest deletion sequence visible to the snapshot. They then probe candidate point files, visiting L0 newest first and using binary search to select at most one file at each higher level. The owned, pinned, and grouped read paths already use `point_lookup_in_view`. [Borrowed callback path](../../src/db/read.rs#L102) · [Shared point lookup](../../src/db/read.rs#L272) · [Grouped read caller](../../src/db/read.rs#L216)

Extract two private operations. One updates the covering sequence from the level's range-deletion directory. The other returns an iterator over candidate files, borrowing the existing slice to avoid allocating a collection per lookup. Carry the covering sequence across levels and treat a tombstone's end key as exclusive. A file can contain a covering tombstone even when its point-key bounds exclude the lookup key. Each caller controls how it delivers the result. The borrowed path must invoke the callback exactly once and keep read accounting and hit sampling before that invocation. [Level files and range-deletion readers](../../src/manifest/version.rs#L16) · [Sampling and callback order](../../src/db/read.rs#L140)

**Verification.** Compare owned, pinned, callback, and grouped reads at the same snapshot for a hit, a miss, a cross-file deletion, and a key equal to a tombstone's end. Check directory visits, callback reentrancy, allocations on warm reads, and the order of grouped results. [Directory visits](../../src/db/read.rs#L584) · [Callback reentrancy and allocations](../../src/db/read.rs#L921) · [Grouped reads across file boundaries](../../tests/grouped_reads.rs#L15)

### 4. Share index-leaf loading and cache admission after validation

On a cache miss, `with_index_leaf` and `lookup_point_index_entry` both read from disk, construct a `Block`, validate it against the partition bounds, and optionally insert it into the cache. Both can also upgrade raw cached bytes to a validated index block. Their warm paths serve different ownership needs. The general reader lets its caller take ownership of the block. The point reader extracts the index entry while borrowing the cached block, avoiding an `Arc` clone. [General index-leaf reader](../../src/sst/table_reader/mod.rs#L674) · [Point lookup](../../src/sst/table_reader/mod.rs#L956)

Share the work after the initial cache probe. A private function can take a constructed `Block`, validate it, and admit it when `fill_cache` is set. Both miss paths can also share the disk read and block construction. Keep the existing hit and miss accounting for raw cached entries and disk reads. Reusing the cold loader should require only the original cache probe.

**Verification.** A scalar lookup probes each index-leaf and data-block cache key once. A cold read succeeds with index admission disabled. If a leaf disagrees with its partition bounds, the reader reports corruption and skips admission of that leaf as a validated block. Check hit and miss counts over repeated reads. [Cache probe counts](../../src/cache/block_cache.rs#L965) · [Index partition bounds](../../src/sst/table_reader/mod.rs#L2916)

## Phase 3. Consolidate L0 unpinning after compaction

Regular background compactions and read-triggered compactions both claim input files, perform SST I/O, install a version, sync the MANIFEST, and clean up old files. A smaller rule appears in regular background compaction, `compact_range`, and `drain_l0`. While holding the `inner` lock, all three inspect the post-install version and unpin only the inputs that actually left L0. Extract that check first. A successful trivial move to another level releases the pin even though the physical file survives. A stale install that leaves the input in L0 must retain its pin. [Background compaction](../../src/db.rs#L1831) · [Manual range compaction](../../src/db.rs#L2932) · [L0 drain](../../src/db.rs#L4441)

Review the rest of the installation sequence separately. Background workers latch failures. Read-triggered compaction uses `cleanup.installed` to decide whether to check the backlog again. On some errors, manual compaction releases its file claims before waking a worker. Keep the ordering visible at the call sites. Install and publish the read view under the lock, confirm MANIFEST durability outside the lock, then clean up old files. [Read-triggered installation](../../src/db.rs#L1975) · [Manual compaction error handling](../../src/db.rs#L2881) · [Durability and cleanup order](../../src/db.rs#L4459)

**Verification.** Cover a trivial move, a stale install discarded after a race, a background failure while inputs are claimed, and reopening after an interruption following compaction. Where an existing test only checks that the file survives, also check the cache pin after both successful and discarded installs. [File survival after a discarded install](../../src/compaction/leveled.rs#L2049) · [Claims during background failure](../../src/db.rs#L5694) · [Recovery after compaction](../../tests/crash_recovery.rs#L1210)

## Duplication in tests and benchmarks

| Area | Proposed extraction | Details to keep at the call site |
| --- | --- | --- |
| WAL recovery tests | Three tests list the directory's `.wal` files, sort them, and take the first. Add a local `first_wal_path` helper. | Keep the physical record, byte offset, and expected reopen result in each test. Tests that need the newest or a nonempty WAL retain their own selection rules. [Payload corruption](../../tests/crash_recovery.rs#L529) · [Zeroed fragment](../../tests/crash_recovery.rs#L693) · [Enlarged record length](../../tests/crash_recovery.rs#L758) |
| Sequential scan benchmarks | Share Criterion scan registration between `bench_readseq` and `bench_scan_large`, with each caller supplying the dataset size and value length. | Preserve the benchmark group names, scan counts, warm-cache priming scan, small-cache compaction, and `iter_with_setup` timing boundaries so results remain comparable with earlier runs. [readseq](../../benches/benchmarks.rs#L288) · [scan_large](../../benches/benchmarks.rs#L599) |

## Implementation and validation

Each change can be reviewed and reverted independently. Start with compaction bounds, then entry decoding. Submit the two read-path changes separately so changes in cache probes, directory visits, or allocations can be attributed to a specific refactor. Limit the first compaction-installation change to L0 unpinning. The test and benchmark cleanup can proceed independently.

Run the relevant checks below from the repository root. Add a focused test where an existing assertion misses a boundary case. Use the existing deterministic counters to verify read-path costs. Any throughput claim also needs a before-and-after run of the same workload.

| Change | Validation commands |
| --- | --- |
| Compaction bounds and SST entries | `cargo +stable test --lib compaction::leveled::` and `cargo +stable test --lib sst::block::` |
| Point reads and index cache | `cargo +stable test --lib db::read::`, `cargo +stable test --lib sst::table_reader::`, `cargo +stable test --lib scalar_sst_read_probes_each_cache_key_once`, and `cargo +stable test --test grouped_reads` |
| Compaction installation and recovery | `sh tools/with-test-fds.sh cargo +stable test --lib`, `cargo +stable test --test integration`, and `cargo +stable test --test crash_recovery` |
| Scan benchmarks | `cargo +stable bench --bench benchmarks -- --test readseq` and `cargo +stable bench --bench benchmarks -- --test scan_large` |
