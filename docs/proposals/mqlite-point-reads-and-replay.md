# Scalar SST reads and recovery replay for mqlite

This proposal covers mqlite's native point reads, store open and log replay. The control is MMDB PR #4 at `e31658c`. mqlite requests
pinned bytes for rows missing from its SQL cache. It also reopens stores
whose WALs and MANIFEST may contain many small records. [mqlite storage adapter](https://github.com/rust-util-collections/mqlite/blob/3c7efecfa640e4679fd98e587f968b7cfd3fddbe/src/storage/mmdb_store.rs)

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

The figures measure operations and allocations on these paths. Native cache
hits, SQL row-cache hits and competing engines have different work profiles.
SQL throughput and scheduled end-to-end p99 require a separate comparison.
