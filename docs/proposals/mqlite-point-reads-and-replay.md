# Native read, replay and compaction costs in mqlite

The control is MMDB PR #4 at `e31658c`. mqlite reads pinned rows from native
snapshots, generates compaction inputs as its tables change, and replays
logs when opening a store. [mqlite storage adapter](https://github.com/rust-util-collections/mqlite/blob/3c7efecfa640e4679fd98e587f968b7cfd3fddbe/src/storage/mmdb_store.rs)

The full-repository review traced SST and cache reads, memtable and iterator
visibility, write and compaction installation, WAL/MANIFEST recovery and
open options. The inventory includes 266 tracked files at the control
revision, including 145 historical benchmark files. The correctness suite
ran on Linux x86-64. Historical trials were inventoried as archives.

| Operation on Linux x86-64 | PR #4 control | With this change |
|---|---:|---:|
| Scalar hit in one SST, index leaf and data block both missing from the native cache | 3 native cache probes | 2 probes |
| Scalar pin of one uncompressed 1 MiB value with native cache admission disabled | 2,098,412 bytes allocated on the reader thread | 1,049,876 bytes |
| Replay 1,027 complete logical records followed by a short final fragment | 1,028 file-position queries | 1 query while inspecting the tail |

## Read each index leaf once

On a scalar lookup the reader checked the cache for a validated index leaf.
A miss sent it to the general leaf loader, which queried the same key again.
One lookup now serves point reads, grouped reads and iterators. A point read
borrows the validated leaf on a hit. A miss validates the leaf and follows
the caller's index admission setting. The regression covers successive reads
with admission disabled, the first admitting read, and a warm hit.
[Cache probe test](../../src/cache/block_cache.rs) · [SST reader](../../src/sst/table_reader/mod.rs)

## Reuse the allocation for a wide scalar result

A read with data admission disabled used to copy the matched bytes even when
the result occupied almost the entire temporary block. After checksum,
ordering, snapshot and deletion checks, a value over 64 KiB can take that
buffer if its allocated capacity exceeds the value length by at most 64 KiB.
A pin uses the value's original byte range. An owned result moves the range
to the start of the same buffer. Other values keep only their own bytes.
The allocation test also covers LZ4 and Zstd, pin survival after close and a
block shared by two 1 MiB values. [Read tests](../../src/db/read.rs) · [Value ownership](../../src/pinned.rs)

The original mqlite PR #1 used native cache admission for scalar row misses.
The 1 MiB fixture exercises MMDB's non-admitting path. Callers with their
own admission policy can reach it when they decline a row.

## Reuse the pre-lock existence check

Store open checked `CURRENT` twice before the directory lock, and a third
time for create-only opens. One pre-lock check now handles geometry,
directory creation and create-only errors. Writable open still checks
`CURRENT` again under the lock, covering a competing creator that finished
during preflight. [Open and create-only race regression](../../src/db.rs)

## Track the validated replay position

WAL and MANIFEST share a framed record reader. It now tracks bytes consumed
in validated physical fragments and block padding. It publishes the append
boundary only on completing a logical record. The regression compares all
1,027 boundaries with offsets from the writer and checks the last good
offset after a truncated tail. The syscall count above counts only
`lseek(SEEK_CUR)` on the fixture file. [Reader and boundary regression](../../src/wal/reader.rs)

## Install a multi-file compaction

While holding the database mutex, installation used to search the current
level from the beginning for each input. For all 256 inputs in one level,
the loop required 1 + … + 256 = 32,896 metadata comparisons. The new
membership check visits 256 files. The same test visits just one file for
the first input alone and 160 when selecting inputs 129 through 160.
It checks both the level and the complete file metadata.

Removing 256 entries from the front of the level vector one at a time
also shifted 32,640 surviving slots. A batched edit now visits each slot
once and preserves the order of surviving files and range-deletion readers.
When the edit replaces every live file in a target level, install can skip
overlap checks against those deleted files for successive outputs.
Partial replacements still check survivors for overlapping extents.

An eight-SST regression checks both levels on reopen, the previous pinned
version and failure atomicity for duplicate, missing and wrong-level
deletions. The before counts above follow from the original loops. The
new input visit counts come from the regression. [Install checks](../../src/compaction/leveled.rs) · [Version edit tests](../../src/manifest/version_set.rs)

## Sharded Clock block cache, zero-copy point borrows and fused commit snapshots

For SQL workloads that layer a row cache over MMDB, the native engine also adds:

- **Sharded Clock `BlockCachePool` and in-place point borrows:** replaces `moka`
  background maintenance with cache-line-padded Clock shards, skips unpinned
  probe work via a 64-bit file mask, caches `(part, idx)` ordered-block bound
  verification, and borrows warm index leaves and `DataOrdered` blocks in place.
- **Bounded scan pruning and zero-allocation reverse stepping:** skips empty or
  range-disjoint memtables and L1+ levels, infers shared prefixes from
  `[lower, upper)` bounds when no explicit prefix is supplied, and reuses
  backward scratch buffers across `DBIterator::step_prev`.
- **Zero-allocation point/group reads and fused commit snapshots:** `DB::with_value`
  borrows visible bytes directly from memtables, warm cached blocks or
  `COLD_BLOCK_SCRATCH` without allocating result vectors; `DB::get_many_pinned_into`
  populates caller-provided slots; and `DB::write_and_snapshot` / `WriteReport`
  register the post-commit `ArcSnapshot` and optional group-commit timings in a
  single write-lock acquisition.

The figures measure operations and allocations on these paths. Native cache
hits, SQL row-cache hits and competing engines have different work profiles.
SQL throughput and scheduled end-to-end p99 require a separate comparison.
