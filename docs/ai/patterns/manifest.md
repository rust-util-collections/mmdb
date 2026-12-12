# MANIFEST / VersionSet Review Patterns

**Files:** `version_set.rs`, `version_edit.rs`, `version.rs`, `file_numbers.rs`, `mod.rs`; tests: `crash_recovery.rs`, `integration.rs`, `read_only.rs`.

See [database files and recovery](../../architecture/recovery.md) for the
MANIFEST header, WAL floor, and reopen sequence.

`Version` (`files: Vec<Arc<LevelFiles>>`, with a separate list of range-deletion readers per level) shares unchanged levels across versions via `Arc::make_mut`. `FileNumbers` provides one checked `AtomicU64` sequence across WAL, MANIFEST, and SST files. `PendingSsts` owns one job's uncommitted SST numbers and unlinks only its own files on drop until `.keep()` transfers responsibility to the install path.

## Invariants

**MAN1 Reject = not applied** — `log_and_apply_synced` validates level range, exact-level deletions, duplicate/live file numbers (against `live_file_numbers`, mutated only after MANIFEST append succeeds), `open_table` (actual file size, `has_range_deletions`, valid 8+-byte `InternalKey` bounds, `smallest_key <= largest_key`, and `validate_manifest_bounds` — exact directory bound agreement on current/`table.max_sequence` tables, point-only tables, and `smallest_key`, with legacy unfragmented final-suffix `largest_key` permitted only on range-bearing tables lacking `table.max_sequence`), and L1+ insertion-neighbor disjointness (preserving `recover_with_cache`'s full-level `validate_level_disjointness` with no empty-key skips) *before* appending to MANIFEST or mutating `self.current`.

**MAN2 `DirSynced` & new-SST durability order** — SST `finish()` (`sync_all`) → `sync_new_sst_parent_dir` (`DirSynced`) → `log_and_apply_synced` → `confirm_manifest_durable` *before* acknowledging flush durability, retiring `immutable_memtables`, or unlinking superseded WAL/SST inputs.

**MAN3 Serialized fail-stop (`VersionSet::poisoned`)** — failed MANIFEST append, `confirm_manifest_durable`, `sync_new_sst_parent_dir`, or post-`CURRENT` directory sync latches shared `Arc<AtomicBool>` `poisoned` (`Release`) until reopen. Both `confirm_manifest_durable` and directory syncs must serialize `(check_poison, sync, store_poison)` on retained descriptors so no concurrent caller can observe a clean second `fsync` and unlink inputs before `poisoned` is published.

**MAN4 Recovery ≡ live apply & atomic multi-WAL spill** — `DBHeader::read` (`levels` in `2..=16`, version `5`) and the default writable geometry check (`levels`, `prefix_len` → `ErrorKind::InvalidArgument` on mismatch; `ErrorKind::Corruption` on an invalid or unsupported header) run *before* `VersionEdit` replay, `WalWriter::open_append_truncated`, or writable WAL recovery. Before any `CURRENT`, referenced MANIFEST, live SST, eligible WAL, or existing `LOCK` is opened, `db::directory::verify_openable_store_path` rejects a path that resolves to neither a regular file nor a directory (FIFO, socket, device, or symlink to one) with `ErrorKind::Io` naming it; an interrupted-create `MANIFEST-000001` or `CURRENT.tmp.1` is checked with `symlink_metadata` before any rewrite or `File::create`, so a symlink to a regular file is rejected too. Directories pass through to each path's own open/read behavior (`EISDIR` on `CURRENT`/MANIFEST/WAL reads and writable `LOCK`, a size or read failure on a live SST, and on `flock`-enabled targets a shared `flock` on a read-only `LOCK` directory), missing paths keep `NotFound`, and a writable opener may still create a missing `LOCK`. A writable opener that must discard a torn MANIFEST tail records the valid offset, requires a nonzero `log_number` to appear under its exact canonical directory entry name before repair or replay, defers `open_append_truncated` until after WAL replay validates the store, and materializes the writer before creating the fresh active WAL. `PendingWal` unlinks the fresh active WAL on pre-append open failures and retains it once the recovery `VersionEdit` is appended. The writable opener can create `LOCK` before validating the header. With `adopt_manifest_geometry`, a writable reopen accepts and uses the validated header geometry. Read-only open adopts `versions.geometry()`, opens the MANIFEST and eligible WALs for reading, and leaves their bytes intact. Writable multi-WAL recovery stages spilled SSTs via `PendingSsts` and commits one atomic `VersionEdit` (`new_files` in ascending number order, `log_number = new_wal`, `last_sequence = max_seq`) + `sync_manifest()` *before* `remove_orphan_files`.

**MAN5 Monotonic IDs** — `FileNumbers` (`checked_add(1)` → `ErrorKind::Background` on `u64::MAX` exhaustion) and `last_sequence` never reuse or regress; recovery advances `FileNumbers` past every canonical WAL, SST, and MANIFEST number already on disk before creating new files. Transient `CURRENT.tmp.<n>` publication names are deleted by the orphan sweep and reserve no number. Numbered WAL, SST, rotated MANIFEST, and `CURRENT.tmp.<n>` creations open with `create_new(true)`, advancing `FileNumbers` past `AlreadyExists` only when no exact canonical entry occupies the slot and failing (or deferring MANIFEST rotation) on an exact canonical collision.

**MAN6 `CURRENT` creation & rotation** — before first publication, `db/directory.rs` syncs the links for newly created store directories. `create_with_cache` writes `DBHeader` + initial `VersionEdit` and `sync_manifest()`s *before* publishing `CURRENT`. `maybe_compact_manifest` writes `DBHeader` + snapshot `VersionEdit` to `MANIFEST-{new}`, syncs both new and old MANIFESTs, writes+syncs `CURRENT.tmp.{new}`, renames `CURRENT`, installs the writer, and syncs `db_path` (keeping the old MANIFEST and latching `poisoned` if post-rename directory sync fails).

**MAN7 Sorted ingestion** — Verify strict input order. Under `DB::inner`,
recheck the full user-key span against active and immutable memtables, SST
point bounds and range-tombstone extents. All rows in one nonempty ingest share
a single fresh sequence. Before the MANIFEST install, failure
discards only this job's staged SSTs. If durability confirmation fails after
install, retain the referenced SSTs and fail-stop. On success, cap old views
before publishing the new view and sequence. [Ingestion and race tests](../../../src/db/ingest.rs)

## Checklist

- [ ] `DBHeader` validated before MANIFEST tail repair or WAL recovery; preserved on every MANIFEST rotation
- [ ] `CURRENT`, referenced MANIFEST, live SST, eligible WAL, and existing `LOCK` reject non-regular paths from metadata before open; interrupted-create `MANIFEST-000001` and `CURRENT.tmp.1` reject symlinks and other non-regular directory entries before `File::create`; directories keep each path's own open/read behavior and missing files keep `NotFound`
- [ ] Default writable reopen rejects a `(num_levels, prefix_len)` mismatch with `InvalidArgument`. Read-only and opt-in writable opens adopt stored geometry.
- [ ] `open_table` validates `decode_internal_key` + `smallest_key <= largest_key` + `has_range_deletions`; `validate_level_disjointness` never skips empty bounds
- [ ] `DirSynced` + `confirm_manifest_durable` precede WAL/SST unlinks; `PendingSsts` cleans failed builds without touching sibling jobs
- [ ] `confirm_manifest_durable` and `sync_new_sst_parent_dir` serialize `fsync` failure with `poisoned` publication
- [ ] Multi-WAL recovery stages spills and appends its recovery edit only after all eligible WALs validate
- [ ] `CURRENT` tmp/sync/rename/dir-sync order keeps fallback MANIFEST on post-rename dir-sync failure
