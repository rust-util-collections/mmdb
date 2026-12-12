# Database files and recovery

On reopen, MMDB reconstructs the live SST set from the MANIFEST, then
replays valid batches from eligible WALs. Writable open installs recovered
rows on disk. Read-only open retains them in memory.
[Opening a store](../usage.md#open-and-configure-a-store) · [Architecture overview](../architecture.md)

## Files in a database directory

| Name | Role and format |
|---|---|
| `LOCK` | On Unix targets where MMDB enables `flock`-based locking (whose `libc` provides `flock` and the `LOCK_*` flags), a writable opener takes an exclusive nonblocking `flock`. Read-only openers share a lock if the file exists. Lock contention (`WouldBlock`) returns `InvalidArgument`; other OS `flock` failures return `Io` naming `LOCK`. With no `LOCK`, or where MMDB uses the unlocked fallback, a read-only caller must keep the directory stable. |
| `CURRENT` | Names the active `MANIFEST-{number}`. On creation and rotation, MMDB syncs the new MANIFEST, writes and syncs a temporary `CURRENT` file, renames it to `CURRENT`, and syncs the directory. |
| `MANIFEST-*` | WAL-framed metadata. The first logical record is the 16-byte `DBHeader` containing `MMDB` followed by three little-endian `u32` fields for format version (5), level count (2–16), and prefix length. Further `VersionEdit` records describe file additions and deletions, WAL and file numbers, and sequence state. |
| `*.wal` | A log of encoded write batches. Its 32 KiB blocks contain `Full`, `First`, `Middle`, or `Last` fragments. Each seven-byte header holds CRC32 of the type and payload, a little-endian 16-bit payload length, and the type byte. A batch starts with its little-endian first sequence (8 bytes) and operation count (4 bytes). |
| `*.sst` | An immutable sorted string table in SST v2 format. It contains point entries, range-deletion intervals, or both. Its 48-byte footer locates the metaindex and index directory. [SST layout](sst-and-cache.md#sst-v2-physical-layout) |

Before opening `CURRENT`, a MANIFEST, a live SST, or an eligible WAL, recovery
checks the path with `fs::metadata` and rejects any entry that is neither a
regular file nor a directory (a FIFO, socket, device, or a symlink resolving to
one) with `ErrorKind::Io` naming that path. This prevents a FIFO from blocking
the open and a device's immediate EOF from being mistaken for store state.
Directories pass through to each path's own operation: reading `CURRENT`, a
MANIFEST, or an eligible WAL reports `EISDIR`; a live SST size check reports
`Corruption: SST file too small` or its later read reports `EISDIR`; opening a
writable `LOCK` reports `EISDIR`; and a read-only `LOCK` opens the directory
and never reads bytes from it, taking a shared `flock` on targets where MMDB
enables `flock`-based locking (the unlocked fallback retains the opened handle
without locking). Missing paths keep their
`NotFound` behavior, and an existing `LOCK` is checked the same way before
either opener touches it.

The crate major version, MANIFEST format version, and SST format version
are independent. MMDB v6 uses MANIFEST format 5 and SST v2, which is why
it can reopen a v5 store in place. [Upgrade procedure](../migration.md)

## Create a store

`DB::open` uses `CURRENT` as the existence marker. When creating missing
directories it opens and syncs each new entry's parent before descending
further. It resolves the directory path so later operations use that
location even if a symlink in the supplied path changes.

Under the directory lock the opener checks again for an existing store.
Without `CURRENT`, a canonical store file yields `Corruption`. Canonical
SST, WAL, and MANIFEST names zero-pad their decimal number to at least six
digits, so `1000000.sst`, `1000000.wal`, and `MANIFEST-1000000` are
canonical as well. Any canonical SST or WAL blocks creation, as does any
canonical MANIFEST other than an uncommitted initial `MANIFEST-000001`.
Canonical `CURRENT.tmp.<n>` names are unpadded, and every `n != 1` blocks
creation, including `CURRENT.tmp.0`. Names outside
these spellings were not written by this engine and do not block creation.
Creation can retry an interrupted initial publication when all that remains
is compatible with an uncommitted empty store, that is, an uncommitted
regular `MANIFEST-000001`, a regular `CURRENT.tmp.1`, or both. A symlink,
FIFO, socket, directory, or device at either retryable path is rejected
instead of being followed or truncated by `File::create`. It writes and
syncs the header and initial edit before publishing `CURRENT`.
[Directory creation](../../src/db/directory.rs) · [Initial MANIFEST](../../src/manifest/version_set.rs)

## Validate the MANIFEST and live SSTs

1. Read `CURRENT`, open the named MANIFEST, and decode its header. A missing
   referenced MANIFEST or an unsupported header yields `Corruption`. A
   writable opener checks the requested level count and prefix length by
   default, reporting `InvalidArgument` on mismatch. Read-only opens and
   writable opens with `adopt_manifest_geometry` adopt both stored values.
2. Replay the edits to determine the surviving files, then open those SSTs.
   Validate sizes, file-key bounds, range-deletion metadata, and disjoint
   file-key bounds within every level below L0. Current tables (with
   `table.max_sequence`), point-only tables, and every table's
   `smallest_key` must match the SST directories byte-for-byte; legacy v5
   range-deletion tables without `table.max_sequence` also accept a
   `largest_key` recorded from an unfragmented input tombstone start in the
   final contiguous range-interval suffix, while narrowed bounds that hide
   disjoint trailing intervals or points fail with `Corruption`.
3. Verify that MANIFEST `last_sequence` covers the sequence evidence for
   every live SST. Newly built tables include an eight-byte little-endian
   `table.max_sequence` in the checksummed metaindex. For older tables
   without it, **both** open modes scan index keys, readable point blocks,
   and range-deletion stripes on each open until those tables are rewritten.
   A corrupt point block can surface when a read visits it.
4. A structurally torn MANIFEST tail followed only by EOF or zero padding
   can be ignored after the valid prefix. Writable open records that valid
   offset and defers truncating the tail until after the WAL floor and every
   replayable WAL validate, materializing the MANIFEST writer before creating
   the fresh active WAL. Read-only open leaves the bytes intact. Any
   pre-repair failure therefore leaves every MANIFEST byte intact and leaks no
   new WAL file.

[MANIFEST recovery and validation](../../src/manifest/version_set.rs) ·
[SST bounds and maximum sequence](../../src/sst/table_reader/mod.rs)

## Replay eligible WALs

A nonzero MANIFEST `log_number` identifies a required WAL under its exact
canonical filename. A missing required WAL (including a case-insensitive
non-canonical alias omitted from `read_dir`) yields `Corruption` in either
mode; a path that exists under the canonical name but cannot be read as a WAL
(for example a directory) surfaces its underlying `ErrorKind::Io`. Neither
case repairs the MANIFEST. MMDB enumerates canonical WALs with numbers at or
above that floor and replays them in increasing order, checking fragment
framing and batch contents. Writable recovery allocates fresh file numbers
beyond every canonical WAL, SST, and MANIFEST number already on disk;
transient `CURRENT.tmp.<n>` publication names are deleted as orphans and
reserve no number. Fresh numbered WALs, SSTs, rotated MANIFESTs, and
`CURRENT.tmp.<n>` files open exclusively with `create_new`, advancing past
non-canonical `AlreadyExists` aliases while failing on an exact canonical
collision (or deferring MANIFEST rotation).

Only the **highest nonempty regular eligible WAL** can have a recoverable torn
tail. A higher-numbered empty standby file does not move this boundary. A
directory at a canonical WAL path is not a tail candidate: it is left for the
replay open to report its own `EISDIR` instead of blaming an earlier
zero-extended tail. Every other non-regular canonical WAL at or above the
MANIFEST WAL floor (a FIFO, socket, device, or symlink resolving to one) is
rejected from metadata before it is opened, with `ErrorKind::Io` naming that
path, so immediate EOF from such an entry is never accepted as an empty WAL
and the aborted open never reaches cleanup. Writable post-recovery cleanup
attempts to unlink obsolete canonical WAL entries below that floor without
replaying them and logs removal errors without failing reopen (so an
unremovable entry such as a directory can remain on disk).
The reader must classify the failed fragment as a truncation candidate and
confirm that only zero padding or EOF follows. A malformed complete batch or
truncation in an earlier WAL fails the open. If checking a potential WAL tail
encounters an I/O error, or a WAL cannot be opened or logically replayed, open
returns the original error kind and source with the failing WAL path named; a
MANIFEST suffix-read I/O error names the failing MANIFEST path instead. Neither
is reclassified as corruption or repaired.
[WAL reader](../../src/wal/reader.rs) ·
[Interrupted-write recovery tests](../../tests/crash_recovery.rs)

| Open mode | Result after successful replay |
|---|---|
| `DB::open` | While validating the WALs, stage recovered L0 SSTs when replay reaches the write-buffer threshold and at WAL boundaries. Once all eligible WALs validate, create a fresh WAL and install one MANIFEST edit with its number, the recovered files, and the last sequence. Sync the MANIFEST before removing obsolete WALs and orphan SSTs. |
| `DB::open_read_only` | Retain replayed entries in the active memtable. Start no flush or compaction workers. A large WAL can exceed the configured write buffer because recovery keeps the rows in memory. |

If a later WAL fails validation, or if syncing the new WAL's parent directory
or another pre-append step fails before the recovery edit is appended to the
MANIFEST, the writable opener unlinks any uncommitted fresh WAL and discards
staged recovery SSTs. Once appended to the MANIFEST, the fresh WAL is
retained. On any pre-append failure the source WALs remain available because
the combined recovery edit has not been installed. [Open and replay paths](../../src/db.rs) ·
[Read-only acceptance tests](../../tests/read_only.rs)
