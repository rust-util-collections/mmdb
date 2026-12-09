//! Crash recovery and durability tests.
//!
//! Simulates crash scenarios by abruptly closing the DB
//! and verifying data integrity on reopen.

use std::{
    env, fs,
    io::Read,
    path::{Path, PathBuf},
    process::{Command, Output},
};

use mmdb::CompressionType;
use mmdb::{DB, DbOptions, WriteBatch, WriteOptions};

fn make_opts() -> DbOptions {
    DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(64 * 1024)
}

fn sorted_wal_paths(dir: &Path) -> Vec<PathBuf> {
    let mut wal_files: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "wal"))
        .collect();
    wal_files.sort();
    wal_files
}

fn canonical_child(path: &Path) -> PathBuf {
    let parent = path.parent().expect("store entry must have a parent");
    let name = path.file_name().expect("store entry must have a file name");
    fs::canonicalize(parent).unwrap().join(name)
}

/// Marker the parent writes into the private directory it hands to the child
/// through `MMDB_TEST_CHANGE_CWD`. Comparing the path alone cannot tell an
/// inherited value that merely equals the caller's working directory from the
/// real parent-created child directory.
const CHANGE_CWD_CHILD_MARKER: &str = ".mmdb-change-cwd-child";

/// Contents the parent writes into the marker file and the child requires.
/// The marker name alone cannot tell an inherited caller directory that
/// happens to contain an empty file of the same name from the real
/// parent-created child directory.
const CHANGE_CWD_CHILD_MARKER_CONTENTS: &[u8] = b"parent-created\n";

/// `MMDB_TEST_CHANGE_CWD` selects CWD child mode only when it names the
/// parent-created private directory this process is already running in and
/// that directory's marker file holds the parent's contents. An unrelated
/// inherited value (for example `0` or the caller's own `$PWD`) must not enter
/// child mode.
fn change_cwd_child_dir() -> Option<PathBuf> {
    let expected = PathBuf::from(env::var_os("MMDB_TEST_CHANGE_CWD")?);
    // The parent canonicalizes the private directory it passes. Canonicalize
    // the child's working directory too: on Windows `fs::canonicalize` yields
    // a `\\?\` verbatim path while `current_dir()` does not, and comparing the
    // two forms directly would reject the real child and recurse forever.
    let current = fs::canonicalize(env::current_dir().ok()?).ok()?;
    if current != expected {
        return None;
    }
    // A missing or unreadable marker, or one with different contents, is not
    // the parent's handshake and must run the parent path. Reject entries that
    // are not regular files before opening them: opening a FIFO without a
    // writer would block this test instead of falling back to the parent path.
    let marker = expected.join(CHANGE_CWD_CHILD_MARKER);
    if !fs::metadata(&marker).ok()?.is_file() {
        return None;
    }
    // Read one byte past the expected contents so trailing data still fails
    // the exact-match check without buffering an arbitrarily large file.
    let mut contents = Vec::with_capacity(CHANGE_CWD_CHILD_MARKER_CONTENTS.len() + 1);
    fs::File::open(&marker)
        .ok()?
        .take(CHANGE_CWD_CHILD_MARKER_CONTENTS.len() as u64 + 1)
        .read_to_end(&mut contents)
        .ok()?;
    (contents == CHANGE_CWD_CHILD_MARKER_CONTENTS).then_some(expected)
}

/// Run `relative_store_survives_working_directory_change` in a child process
/// whose working directory is `cwd`. The child inherits `TMPDIR`, so replace a
/// relative inherited value with `cwd`, which the caller canonicalized. A
/// relative `TMPDIR` would otherwise resolve inside the child's new working
/// directory and fail when the child creates its own temporary directory.
fn run_relative_store_child(cwd: &Path, change_cwd_value: &Path) -> Output {
    Command::new(env::current_exe().unwrap())
        .args([
            "--exact",
            "relative_store_survives_working_directory_change",
        ])
        .env("MMDB_TEST_CHANGE_CWD", change_cwd_value)
        .env("TMPDIR", cwd)
        .current_dir(cwd)
        .output()
        .unwrap()
}

/// Require the child libtest run to have executed exactly one test. A renamed
/// or mistyped `--exact` filter exits 0 after running zero tests, which would
/// otherwise turn these isolation checks into silent no-ops.
fn assert_one_child_test(output: &Output) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "child failed:\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(
        stdout.contains("test result: ok. 1 passed"),
        "child must run exactly one test:\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
}

/// Frame one complete single-entry Put batch as a `Full` WAL physical record.
/// Tests use this to give a successor WAL a sequence distinct from the tail
/// they intentionally damage.
fn encode_full_wal_record(seq: u64, key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&seq.to_le_bytes());
    payload.extend_from_slice(&1u32.to_le_bytes());
    payload.push(1); // ValueType::Value
    payload.extend_from_slice(&u32::try_from(key.len()).unwrap().to_le_bytes());
    payload.extend_from_slice(key);
    payload.extend_from_slice(&u32::try_from(value.len()).unwrap().to_le_bytes());
    payload.extend_from_slice(value);

    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&[1]); // RecordType::Full
    hasher.update(&payload);
    let checksum = hasher.finalize();
    let mut record = Vec::with_capacity(7 + payload.len());
    record.extend_from_slice(&checksum.to_le_bytes());
    record.extend_from_slice(&u16::try_from(payload.len()).unwrap().to_le_bytes());
    record.push(1); // RecordType::Full
    record.extend_from_slice(&payload);
    record
}

#[test]
fn relative_store_survives_working_directory_change() {
    // A child process can change its working directory without affecting
    // other tests running concurrently. Only the parent-created private
    // directory counts as child mode; any other inherited value runs the
    // parent path and never touches the caller's working directory.
    if change_cwd_child_dir().is_some() {
        assert_eq!(
            DB::open(make_opts(), "").err().unwrap().kind(),
            mmdb::ErrorKind::InvalidArgument
        );
        assert!(!Path::new("CURRENT").exists());
        let db = DB::open(make_opts(), "store").unwrap();
        assert_eq!(db.path(), Path::new("store"));
        db.put(b"key", b"value").unwrap();
        env::set_current_dir("other").unwrap();
        db.flush().unwrap();
        db.close().unwrap();
        env::set_current_dir("../store").unwrap();
        assert!(DB::open_read_only("").is_err());
        DB::open_read_only(".").unwrap();
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(dir.path()).unwrap();
    fs::create_dir_all(root.join("other/store")).unwrap();
    fs::write(
        root.join(CHANGE_CWD_CHILD_MARKER),
        CHANGE_CWD_CHILD_MARKER_CONTENTS,
    )
    .unwrap();
    let child = run_relative_store_child(&root, &root);
    assert_one_child_test(&child);
    assert_eq!(fs::read_dir(root.join("other/store")).unwrap().count(), 0);
    let reopened = DB::open_read_only(root.join("store")).unwrap();
    assert_eq!(
        reopened.get(b"key").unwrap().as_deref(),
        Some(&b"value"[..])
    );
}

/// An inherited `MMDB_TEST_CHANGE_CWD` that does not name this process's
/// working directory must not select child mode, must not create store files
/// in the caller's CWD, and must not report a false pass.
#[test]
fn unrelated_inherited_change_cwd_value_is_not_child_mode() {
    let cwd = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(cwd.path()).unwrap();
    let child = run_relative_store_child(&root, Path::new("0"));
    assert_one_child_test(&child);
    assert!(
        !root.join("store").exists(),
        "child mode must not open a relative store in the caller's CWD"
    );
    assert!(
        !root.join("CURRENT").exists(),
        "child mode must not create DB files in the caller's CWD"
    );
}

/// An inherited `MMDB_TEST_CHANGE_CWD` that happens to equal the caller's
/// working directory still must not select child mode: without the
/// parent-created marker it is not the private child directory. Selecting
/// child mode there would create store files in the caller's CWD and skip the
/// parent's reopen assertion.
#[test]
fn inherited_working_directory_path_is_not_child_mode() {
    let cwd = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(cwd.path()).unwrap();
    // Pre-create `other` so the pre-fix child path could complete, turning the
    // skipped parent assertion into a spurious pass that leaves store files.
    fs::create_dir(root.join("other")).unwrap();
    let child = run_relative_store_child(&root, &root);
    assert_one_child_test(&child);
    assert!(
        !root.join("store").exists(),
        "an inherited working-directory path must not select child mode"
    );
    assert!(
        !root.join("CURRENT").exists(),
        "child mode must not create DB files in the caller's CWD"
    );
}

/// An empty marker file with the expected name in the caller's own directory
/// must not select child mode: the parent's marker contents are part of the
/// handshake. Treating an empty file as a match would run the child path in
/// the caller's CWD, leave store files there, and skip the parent's reopen
/// assertion.
#[test]
fn empty_marker_in_caller_directory_is_not_child_mode() {
    let cwd = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(cwd.path()).unwrap();
    // Pre-create `other` so the pre-fix child path could complete, turning the
    // skipped parent assertion into a spurious pass that leaves store files.
    fs::create_dir(root.join("other")).unwrap();
    fs::write(root.join(CHANGE_CWD_CHILD_MARKER), b"").unwrap();
    let child = run_relative_store_child(&root, &root);
    assert_one_child_test(&child);
    assert!(
        !root.join("store").exists(),
        "an empty marker file must not select child mode"
    );
    assert!(
        !root.join("CURRENT").exists(),
        "child mode must not create DB files in the caller's CWD"
    );
}

#[test]
fn test_crash_after_single_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    // Write and "crash"
    {
        let db = DB::open(make_opts(), &path).unwrap();
        db.put(b"key1", b"value1").unwrap();
        // Ensure WAL is flushed
        db.put_with_options(
            &mmdb::WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            b"key2",
            b"value2",
        )
        .unwrap();
        assert_eq!(
            db.get_property("stats.flushes_completed").as_deref(),
            Some("0")
        );
        // Simulate crash: don't call close()
        db.simulate_crash();
    }

    // Recover
    {
        let db = DB::open(make_opts(), &path).unwrap();
        assert_eq!(db.get(b"key1").unwrap(), Some(b"value1".to_vec()));
        assert_eq!(db.get(b"key2").unwrap(), Some(b"value2".to_vec()));
    }
}

#[test]
fn test_crash_after_flush() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    {
        let db = DB::open(make_opts(), &path).unwrap();
        // Write enough to trigger flush
        for i in 0..50 {
            let key = format!("key_{:04}", i);
            let val = format!("val_{:040}", i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }
        db.flush().unwrap();

        // Write more after flush
        for i in 50..75 {
            let key = format!("key_{:04}", i);
            let val = format!("val_{:040}", i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }
        assert_eq!(
            db.get_property("stats.flushes_completed").as_deref(),
            Some("1")
        );
        // Crash without close
        db.simulate_crash();
    }

    // Recover
    {
        let db = DB::open(make_opts(), &path).unwrap();
        // SST data should survive
        for i in 0..50 {
            let key = format!("key_{:04}", i);
            let val = format!("val_{:040}", i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "SST data lost for key {}",
                i
            );
        }
        // WAL data after flush should survive
        for i in 50..75 {
            let key = format!("key_{:04}", i);
            let val = format!("val_{:040}", i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "WAL data lost for key {}",
                i
            );
        }
    }
}

#[test]
fn test_crash_after_multiple_flushes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    {
        let db = DB::open(make_opts(), &path).unwrap();

        for round in 0..5 {
            for i in 0..20 {
                let key = format!("r{}_k{:04}", round, i);
                let val = format!("value_{}", round * 20 + i);
                db.put(key.as_bytes(), val.as_bytes()).unwrap();
            }
            db.flush().unwrap();
        }

        db.simulate_crash();
    }

    {
        let db = DB::open(make_opts(), &path).unwrap();
        for round in 0..5 {
            for i in 0..20 {
                let key = format!("r{}_k{:04}", round, i);
                let val = format!("value_{}", round * 20 + i);
                assert_eq!(db.get(key.as_bytes()).unwrap(), Some(val.into_bytes()),);
            }
        }
    }
}

#[test]
fn test_crash_with_batch_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    {
        let db = DB::open(make_opts(), &path).unwrap();

        let mut batch = WriteBatch::new();
        for i in 0..20 {
            let key = format!("batch_key_{:04}", i);
            let val = format!("batch_val_{}", i);
            batch.put(key.as_bytes(), val.as_bytes());
        }
        db.write(batch).unwrap();

        // Sync WAL explicitly
        db.put_with_options(
            &mmdb::WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            b"sync_marker",
            b"ok",
        )
        .unwrap();
        assert_eq!(
            db.get_property("stats.flushes_completed").as_deref(),
            Some("0")
        );

        db.simulate_crash();
    }

    {
        let db = DB::open(make_opts(), &path).unwrap();
        for i in 0..20 {
            let key = format!("batch_key_{:04}", i);
            let val = format!("batch_val_{}", i);
            assert_eq!(db.get(key.as_bytes()).unwrap(), Some(val.into_bytes()));
        }
        assert_eq!(db.get(b"sync_marker").unwrap(), Some(b"ok".to_vec()));
    }
}

#[test]
fn two_prefix_wipe_and_replacements_are_visible_together_after_wal_replay() {
    let dir = tempfile::tempdir().unwrap();
    let options = DbOptions::default().with_prefix_len(8);
    let db = DB::open(options.clone(), dir.path()).unwrap();
    let mut initial = WriteBatch::new();
    initial.put_prefixed(b"map-0001", b"/gone", b"stale");
    initial.put_prefixed(b"map-0001", b"/row", b"old");
    initial.put_prefixed(b"map-0002", b"/row", b"paired old");
    db.write(initial).unwrap();
    db.flush().unwrap();

    let before = db.snapshot();
    let mut update = WriteBatch::new();
    update.delete_range(b"map-0001", b"map-0002");
    update.put_prefixed(b"map-0001", b"/row", b"");
    update.put_prefixed(b"map-0002", b"/row", b"paired new");
    db.write_with_options(
        &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
        update,
    )
    .unwrap();

    let keys: [&[u8]; 4] = [
        b"map-0001/gone",
        b"map-0001/row",
        b"map-0002/row",
        b"map-0002/z-late",
    ];
    let previous = [
        Some(b"stale".as_slice()),
        Some(b"old".as_slice()),
        Some(b"paired old".as_slice()),
        None,
    ];
    let published = [
        None,
        Some(b"".as_slice()),
        Some(b"paired new".as_slice()),
        None,
    ];
    let check = |snapshot: &mmdb::Snapshot<'_>, expected: [Option<&[u8]>; 4]| {
        for (key, value) in keys.into_iter().zip(expected) {
            assert_eq!(snapshot.get(key).unwrap().as_deref(), value);
            assert_eq!(snapshot.get_pinned(key).unwrap().as_deref(), value);
            assert_eq!(snapshot.contains_key(key).unwrap(), value.is_some());
        }
        for prefix in [b"map-0001", b"map-0002"] {
            let mut iter = snapshot.iter_with_prefix(prefix).unwrap();
            let rows: Vec<_> = keys
                .into_iter()
                .zip(expected)
                .filter(|(k, _)| k.starts_with(prefix))
                .filter_map(|(k, v)| Some((k.to_vec(), v?.to_vec())))
                .collect();
            assert_eq!(iter.by_ref().collect::<Vec<_>>(), rows);
            assert!(iter.error().is_none());
        }
    };
    check(&before, previous);
    let after = db.snapshot();
    assert_eq!(after.sequence(), before.sequence() + 3);
    check(&after, published);
    drop(after);
    drop(before);
    // Capture the acknowledged record boundary before adding an unfenced suffix.
    let wals: Vec<_> = dir
        .path()
        .read_dir()
        .unwrap()
        .map(Result::unwrap)
        .filter(|e| {
            e.path().extension().is_some_and(|ext| ext == "wal") && e.metadata().unwrap().len() > 0
        })
        .collect();
    assert_eq!(wals.len(), 1);
    let active_name = wals[0].file_name();
    let synced_end = wals[0].metadata().unwrap().len();
    db.put(b"map-0002/z-late", b"unfenced").unwrap();
    db.simulate_crash();
    let tail_end = fs::metadata(dir.path().join(&active_name)).unwrap().len();
    assert!(tail_end > synced_end);

    // Distinct interrupted appends: before the mixed batch was acknowledged,
    // and during the later WalAsync record after that batch was acknowledged.
    let interrupted_batch = tempfile::tempdir().unwrap();
    let interrupted_suffix = tempfile::tempdir().unwrap();
    for (tmp, cutoff) in [
        (&interrupted_batch, synced_end - 1),
        (&interrupted_suffix, tail_end - 1),
    ] {
        for entry in dir.path().read_dir().unwrap() {
            let entry = entry.unwrap();
            fs::copy(entry.path(), tmp.path().join(entry.file_name())).unwrap();
        }
        fs::OpenOptions::new()
            .write(true)
            .open(tmp.path().join(&active_name))
            .unwrap()
            .set_len(cutoff)
            .unwrap();
    }
    let mut complete = published;
    complete[3] = Some(b"unfenced");
    for (path, state) in [
        (interrupted_batch.path(), previous),
        (interrupted_suffix.path(), published),
        (dir.path(), complete),
    ] {
        let read_only = DB::open_read_only(path).unwrap();
        check(&read_only.snapshot(), state);
        read_only.close().unwrap();
        let writable = DB::open(options.clone(), path).unwrap();
        check(&writable.snapshot(), state);
    }
}

#[test]
fn test_multiple_reopen_cycles() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    for cycle in 0..5 {
        let db = DB::open(make_opts(), &path).unwrap();
        let key = format!("cycle_{}", cycle);
        let val = format!("value_{}", cycle);
        db.put(key.as_bytes(), val.as_bytes()).unwrap();
        db.close().unwrap();
    }

    // Final verify
    let db = DB::open(make_opts(), &path).unwrap();
    for cycle in 0..5 {
        let key = format!("cycle_{}", cycle);
        let val = format!("value_{}", cycle);
        assert_eq!(db.get(key.as_bytes()).unwrap(), Some(val.into_bytes()));
    }
}

#[test]
fn test_recovery_with_lz4_compression() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(1024)
        .with_compression(CompressionType::Lz4);

    {
        let db = DB::open(opts.clone(), &path).unwrap();
        for i in 0..100 {
            let key = format!("lz4_key_{:06}", i);
            let val = format!("lz4_value_{:060}", i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }
        db.close().unwrap();
    }

    {
        let db = DB::open(opts, &path).unwrap();
        for i in 0..100 {
            let key = format!("lz4_key_{:06}", i);
            let val = format!("lz4_value_{:060}", i);
            assert_eq!(db.get(key.as_bytes()).unwrap(), Some(val.into_bytes()));
        }
    }
}

#[test]
fn test_crash_partial_wal_record() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    // Phase 1: write two synced records, then crash
    {
        // Keep the physical records inspected below together in the active WAL.
        let db = DB::open(make_opts().with_write_buffer_size(64 << 20), &path).unwrap();
        db.put_with_options(
            &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            b"good1",
            b"value1",
        )
        .unwrap();
        db.put_with_options(
            &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            b"good2",
            b"value2",
        )
        .unwrap();
        db.simulate_crash();
    }

    // Truncate the WAL file mid-record: find the WAL, chop off some bytes
    {
        let wal_files = sorted_wal_paths(&path);
        assert!(!wal_files.is_empty(), "expected at least one WAL file");
        let wal_path = wal_files.last().unwrap();
        let len = fs::metadata(wal_path).unwrap().len();
        // Truncate off the last 4 bytes to corrupt the tail record
        assert!(len > 4, "WAL too small to truncate");
        let file = fs::OpenOptions::new().write(true).open(wal_path).unwrap();
        file.set_len(len - 4).unwrap();
    }

    // Phase 2: recover — should get at least the first complete record
    {
        let db = DB::open(make_opts(), &path).unwrap();
        assert_eq!(
            db.get(b"good1").unwrap(),
            Some(b"value1".to_vec()),
            "first complete record should survive truncation"
        );
        // The second record may or may not survive depending on exactly where
        // the truncation landed. The key invariant is that recovery does not
        // fail and complete records are returned.
    }
}

#[test]
fn test_torn_wal_tail_ignores_empty_higher_recovery_orphan() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    {
        // Keep the physical records inspected below together in the active WAL.
        let db = DB::open(make_opts().with_write_buffer_size(64 << 20), &path).unwrap();
        db.put_with_options(
            &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            b"good1",
            b"value1",
        )
        .unwrap();
        db.put_with_options(
            &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            b"good2",
            b"value2",
        )
        .unwrap();
        db.simulate_crash();
    }

    let active_wal = sorted_wal_paths(&path).pop().unwrap();
    let active_num = active_wal
        .file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap();

    let len = fs::metadata(&active_wal).unwrap().len();
    assert!(len > 4, "WAL too small to truncate");
    let file = fs::OpenOptions::new()
        .write(true)
        .open(&active_wal)
        .unwrap();
    file.set_len(len - 4).unwrap();

    let empty_orphan = path.join(format!("{:06}.wal", active_num + 1));
    fs::File::create(&empty_orphan).unwrap();

    let db = DB::open(make_opts(), &path).unwrap();
    assert_eq!(db.get(b"good1").unwrap(), Some(b"value1".to_vec()));
}

#[test]
fn test_crash_midlog_wal_corruption_fails_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    // Phase 1: write three synced records, then crash
    {
        // Keep the physical records inspected below together in the active WAL.
        let db = DB::open(make_opts().with_write_buffer_size(64 << 20), &path).unwrap();
        for i in 0..3 {
            db.put_with_options(
                &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                format!("mid_key{}", i).as_bytes(),
                format!("mid_value{}", i).as_bytes(),
            )
            .unwrap();
        }
        db.simulate_crash();
    }

    // Corrupt the FIRST record's payload in place (header/length intact, so
    // the records for mid_key1/mid_key2 still follow it — this is mid-log
    // corruption, not a torn tail).
    let wal_path = sorted_wal_paths(&path).into_iter().next().unwrap();
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut file = fs::OpenOptions::new().write(true).open(&wal_path).unwrap();
        // 7-byte WAL header, then payload: seq(8) + count(4) + entry...
        file.seek(SeekFrom::Start(7 + 12)).unwrap();
        file.write_all(b"XXXX").unwrap();
    }

    // Phase 2: open MUST fail loudly — silently recovering the prefix would
    // drop the two later committed records and then delete the WAL.
    let result = DB::open(make_opts(), &path);
    assert!(
        result.is_err(),
        "open should fail on mid-log WAL corruption instead of dropping later records"
    );
    // The corrupt WAL must be preserved for inspection, not deleted.
    assert!(
        wal_path.exists(),
        "corrupt WAL should not be deleted by a failed open"
    );
}

#[test]
fn changed_synced_fragment_header_preserves_wal_on_failed_recovery() {
    for value_len in [2, 40_000] {
        for (replacement, length_delta) in [
            (Some(1), 0),
            (Some(2), 0),
            (Some(3), 0),
            (Some(4), 0),
            (None, -1isize),
            (None, 1),
        ] {
            let original = if value_len == 2 { 1 } else { 4 };
            if replacement == Some(original) {
                continue;
            }
            let dir = tempfile::tempdir().unwrap();
            let opts = make_opts().with_write_buffer_size(64 << 20);
            let db = DB::open(opts.clone(), dir.path()).unwrap();
            db.put_with_options(
                &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                b"k",
                &vec![0; value_len],
            )
            .unwrap();
            db.simulate_crash();
            let wal_path = fs::read_dir(dir.path())
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|p| p.extension().is_some_and(|ext| ext == "wal"))
                .unwrap();
            let mut bytes = fs::read(&wal_path).unwrap();
            let offset = if value_len == 2 { 0 } else { 32 * 1024 };
            assert_eq!(bytes[offset + 6], original);
            if let Some(replacement) = replacement {
                bytes[offset + 6] = replacement;
            } else {
                let length = u16::from_le_bytes([bytes[offset + 4], bytes[offset + 5]]) as usize;
                let changed = length.checked_add_signed(length_delta).unwrap() as u16;
                bytes[offset + 4..offset + 6].copy_from_slice(&changed.to_le_bytes());
            }
            fs::write(&wal_path, &bytes).unwrap();
            let current = fs::read(dir.path().join("CURRENT")).unwrap();
            let manifest_path = dir
                .path()
                .join(std::str::from_utf8(&current).unwrap().trim());
            let manifest = fs::read(&manifest_path).unwrap();
            for read_only in [true, false] {
                let result = if read_only {
                    DB::open_read_only(dir.path())
                } else {
                    DB::open(opts.clone(), dir.path())
                };
                let err = result
                    .err()
                    .expect("a changed complete fragment header must fail recovery");
                assert_eq!(err.kind(), mmdb::ErrorKind::Corruption);
                assert_eq!(fs::read(&wal_path).unwrap(), bytes);
                assert_eq!(fs::read(&manifest_path).unwrap(), manifest);
            }
        }
    }
}

/// Regression: a synced record whose last fragment carries only zero bytes
/// was dropped when that fragment's type byte changed to 0. Recovery took it
/// for a torn header, opened without the key, and deleted the WAL.
#[test]
fn test_zero_type_on_synced_zero_fragment_fails_open() {
    const WAL_BLOCK_SIZE: usize = 32 * 1024;
    const WAL_HEADER_SIZE: usize = 7;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let opts = make_opts().with_write_buffer_size(64 << 20);
    {
        let db = DB::open(opts.clone(), &path).unwrap();
        db.put_with_options(
            &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            b"k",
            &[0u8; 40_000],
        )
        .unwrap();
        db.simulate_crash();
    }

    let wal_path = sorted_wal_paths(&path).pop().unwrap();
    let mut bytes = fs::read(&wal_path).unwrap();
    let last = WAL_BLOCK_SIZE;
    assert_eq!(bytes[last + 6], 4, "expected the record's Last fragment");
    assert!(
        bytes[last + WAL_HEADER_SIZE..].iter().all(|&b| b == 0),
        "the Last fragment must carry only zero value bytes"
    );
    bytes[last + 6] = 0;
    fs::write(&wal_path, &bytes).unwrap();

    assert!(
        DB::open(opts, &path).is_err(),
        "open must not drop a synced record whose fragment type changed"
    );
    assert!(wal_path.exists(), "a failed open must keep the WAL");
}

#[test]
fn test_crash_zeroed_midlog_wal_fragment_fails_open() {
    const WAL_HEADER_SIZE: usize = 7;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    {
        // Keep the physical records inspected below together in the active WAL.
        let db = DB::open(make_opts().with_write_buffer_size(64 << 20), &path).unwrap();
        for i in 0..3 {
            db.put_with_options(
                &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                format!("zero_gap_key{i}").as_bytes(),
                format!("zero_gap_value{i}").as_bytes(),
            )
            .unwrap();
        }
        db.simulate_crash();
    }

    let wal_path = sorted_wal_paths(&path).into_iter().next().unwrap();

    let mut bytes = fs::read(&wal_path).unwrap();
    let physical_record_len = |offset: usize| {
        WAL_HEADER_SIZE + u16::from_le_bytes([bytes[offset + 4], bytes[offset + 5]]) as usize
    };
    let second_offset = physical_record_len(0);
    let second_len = physical_record_len(second_offset);
    let third_offset = second_offset + second_len;
    assert!(
        third_offset + WAL_HEADER_SIZE <= bytes.len(),
        "expected a valid record after the fragment being zeroed"
    );
    assert_ne!(
        &bytes[third_offset..third_offset + WAL_HEADER_SIZE],
        &[0u8; WAL_HEADER_SIZE],
        "the later record must remain non-zero"
    );
    bytes[second_offset..third_offset].fill(0);
    fs::write(&wal_path, bytes).unwrap();

    let result = DB::open(make_opts(), &path);
    assert!(
        result.is_err(),
        "open should reject a zeroed middle WAL fragment instead of skipping it"
    );
    assert!(
        wal_path.exists(),
        "the corrupt WAL must be preserved after failed recovery"
    );
}

#[test]
fn test_enlarged_middle_wal_length_fails_open() {
    // Three synced same-block records whose middle physical length is enlarged
    // through the third. Without classification, recovery would treat the
    // post-read EOF as a torn active tail and drop the third committed record.
    const WAL_HEADER_SIZE: usize = 7;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    {
        // Keep the physical records inspected below together in the active WAL.
        let db = DB::open(make_opts().with_write_buffer_size(64 << 20), &path).unwrap();
        for i in 0..3 {
            db.put_with_options(
                &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                format!("len_key{i}").as_bytes(),
                format!("len_value{i}").as_bytes(),
            )
            .unwrap();
        }
        db.simulate_crash();
    }

    let wal_path = sorted_wal_paths(&path).into_iter().next().unwrap();

    let mut bytes = fs::read(&wal_path).unwrap();
    let physical_len = |offset: usize| {
        WAL_HEADER_SIZE + u16::from_le_bytes([bytes[offset + 4], bytes[offset + 5]]) as usize
    };
    let first_len = physical_len(0);
    let second_offset = first_len;
    let second_len = physical_len(second_offset);
    let third_offset = second_offset + second_len;
    let third_len = physical_len(third_offset);
    assert!(
        third_offset + third_len <= bytes.len(),
        "expected three complete same-block WAL records"
    );
    let enlarged = (third_offset + third_len - second_offset - WAL_HEADER_SIZE) as u16;
    bytes[second_offset + 4..second_offset + 6].copy_from_slice(&enlarged.to_le_bytes());
    fs::write(&wal_path, bytes).unwrap();

    let result = DB::open(make_opts(), &path);
    assert!(
        result.is_err(),
        "open must fail closed when a corrupt length swallows a later valid record"
    );
    assert!(
        wal_path.exists(),
        "corrupt WAL must be preserved after failed recovery"
    );
}

#[test]
fn test_earlier_wal_corrupt_tail_fails_open_when_newer_wal_exists() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    {
        // Keep the physical records inspected below together in the active WAL.
        let db = DB::open(make_opts().with_write_buffer_size(64 << 20), &path).unwrap();
        db.flush().unwrap();
        db.put_with_options(
            &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            b"newer_wal_key",
            b"newer_wal_value",
        )
        .unwrap();
        db.simulate_crash();
    }

    let wal_files = sorted_wal_paths(&path);
    assert_eq!(wal_files.len(), 1, "test setup should leave one active WAL");
    let earlier_wal = wal_files[0].clone();
    let earlier_num = earlier_wal
        .file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap();
    let newer_wal = path.join(format!("{:06}.wal", earlier_num + 1));
    fs::copy(&earlier_wal, &newer_wal).unwrap();

    // A structural short read (a torn final append) rather than a checksum
    // failure: only the highest non-empty WAL may tolerate a torn tail, so
    // this must fail only because a newer WAL exists.
    {
        let file = fs::OpenOptions::new()
            .write(true)
            .open(&earlier_wal)
            .unwrap();
        let len = file.metadata().unwrap().len();
        file.set_len(len - 4).unwrap();
    }

    let result = DB::open(make_opts(), &path);
    assert!(
        result.is_err(),
        "open should fail when an earlier WAL has a torn tail"
    );
    assert!(
        earlier_wal.exists(),
        "corrupt earlier WAL should not be deleted by failed recovery"
    );
}

#[test]
fn test_recovery_removes_orphan_sst() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    // Phase 1: create a DB with one flushed SST, then close cleanly.
    {
        let db = DB::open(make_opts(), &path).unwrap();
        for i in 0..20 {
            let key = format!("orph_key_{:04}", i);
            let val = format!("orph_val_{:040}", i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }
        db.flush().unwrap();
        db.close().unwrap();
    }

    // Simulate a crash that left an output SST behind without a MANIFEST
    // reference (e.g. kill -9 between SST write and MANIFEST install).
    let orphan = path.join("999999.sst");
    fs::write(&orphan, b"not a real sst, never referenced").unwrap();

    // Phase 2: reopen — recovery must delete the orphan and keep live data.
    {
        let db = DB::open(make_opts(), &path).unwrap();
        assert!(
            !orphan.exists(),
            "unreferenced SST should be removed during recovery"
        );
        for i in 0..20 {
            let key = format!("orph_key_{:04}", i);
            let val = format!("orph_val_{:040}", i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "live key {} must survive orphan cleanup",
                i
            );
        }
        db.close().unwrap();
    }
}

#[test]
fn test_missing_referenced_sst_fails_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    // Phase 1: persist data in an SST and crash. The completed flush installs
    // the file in the MANIFEST before the crash.
    {
        let db = DB::open(make_opts(), &path).unwrap();
        for i in 0..50 {
            let key = format!("flush_key_{:04}", i);
            let val = format!("flush_val_{:040}", i);
            db.put_with_options(
                &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                key.as_bytes(),
                val.as_bytes(),
            )
            .unwrap();
        }
        // Explicit flush so the MANIFEST references an SST.
        db.flush().unwrap();
        db.simulate_crash();
    }

    // Delete every live SST to construct the missing-referenced-file state.
    let sst_files: Vec<_> = fs::read_dir(&path)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().is_some_and(|ext| ext == "sst"))
        .map(|e| e.path())
        .collect();
    assert!(
        !sst_files.is_empty(),
        "explicit flush must install at least one SST"
    );
    for sst in &sst_files {
        fs::remove_file(sst).unwrap();
    }

    // Phase 2: reopen — with SST files deleted but MANIFEST referencing them,
    // recovery MUST detect the corruption and return an error. Silently
    // losing data is worse than failing loudly.
    for read_only in [true, false] {
        let result = if read_only {
            DB::open_read_only(&path)
        } else {
            DB::open(make_opts(), &path)
        };
        let err = result
            .err()
            .expect("recovery must fail when MANIFEST references missing SST files");
        assert_eq!(err.kind(), mmdb::ErrorKind::Corruption);
        assert!(
            err.to_string().contains("failed to open referenced SST"),
            "{err}"
        );
    }
}

#[test]
fn test_large_data_crash_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(64 * 1024);

    // Phase 1: write 500 keys with sync, then crash
    {
        let db = DB::open(opts.clone(), &path).unwrap();
        for i in 0..500 {
            let key = format!("bigkey_{:06}", i);
            let val = format!("bigval_{:06}", i);
            db.put_with_options(
                &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                key.as_bytes(),
                val.as_bytes(),
            )
            .unwrap();
        }
        db.simulate_crash();
    }

    // Phase 2: recover all 500 keys
    {
        let db = DB::open(opts, &path).unwrap();
        for i in 0..500 {
            let key = format!("bigkey_{:06}", i);
            let val = format!("bigval_{:06}", i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "missing key {} after crash recovery",
                i
            );
        }
    }
}

#[test]
fn test_multiple_crash_recover_cycles() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    // Cycle 1: write → crash
    {
        let db = DB::open(make_opts(), &path).unwrap();
        for i in 0..10 {
            let key = format!("cycle1_key_{:04}", i);
            let val = format!("cycle1_val_{:04}", i);
            db.put_with_options(
                &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                key.as_bytes(),
                val.as_bytes(),
            )
            .unwrap();
        }
        db.simulate_crash();
    }

    // Cycle 2: recover → write more → crash
    {
        let db = DB::open(make_opts(), &path).unwrap();
        // Verify cycle 1 data survived
        for i in 0..10 {
            let key = format!("cycle1_key_{:04}", i);
            let val = format!("cycle1_val_{:04}", i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "cycle1 key {} lost after first crash",
                i
            );
        }
        // Write cycle 2 data
        for i in 0..10 {
            let key = format!("cycle2_key_{:04}", i);
            let val = format!("cycle2_val_{:04}", i);
            db.put_with_options(
                &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                key.as_bytes(),
                val.as_bytes(),
            )
            .unwrap();
        }
        db.simulate_crash();
    }

    // Cycle 3: recover → write more → crash
    {
        let db = DB::open(make_opts(), &path).unwrap();
        // Verify cycle 1 + cycle 2 data survived
        for i in 0..10 {
            let key = format!("cycle1_key_{:04}", i);
            let val = format!("cycle1_val_{:04}", i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "cycle1 key {} lost after second crash",
                i
            );
        }
        for i in 0..10 {
            let key = format!("cycle2_key_{:04}", i);
            let val = format!("cycle2_val_{:04}", i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "cycle2 key {} lost after second crash",
                i
            );
        }
        // Write cycle 3 data
        for i in 0..10 {
            let key = format!("cycle3_key_{:04}", i);
            let val = format!("cycle3_val_{:04}", i);
            db.put_with_options(
                &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                key.as_bytes(),
                val.as_bytes(),
            )
            .unwrap();
        }
        db.simulate_crash();
    }

    // Final recovery: all 30 keys from all 3 cycles must be present
    {
        let db = DB::open(make_opts(), &path).unwrap();
        for cycle in 1..=3 {
            for i in 0..10 {
                let key = format!("cycle{}_key_{:04}", cycle, i);
                let val = format!("cycle{}_val_{:04}", cycle, i);
                assert_eq!(
                    db.get(key.as_bytes()).unwrap(),
                    Some(val.into_bytes()),
                    "cycle{} key {} lost after final recovery",
                    cycle,
                    i
                );
            }
        }
    }
}

#[test]
fn test_sync_guarantees() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    // Write data with sync=true, then crash
    {
        let db = DB::open(make_opts(), &path).unwrap();
        for i in 0..20 {
            let key = format!("sync_key_{:04}", i);
            let val = format!("sync_val_{:04}", i);
            db.put_with_options(
                &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                key.as_bytes(),
                val.as_bytes(),
            )
            .unwrap();
        }
        // Simulate crash immediately after synced writes
        assert_eq!(
            db.get_property("stats.flushes_completed").as_deref(),
            Some("0")
        );
        db.simulate_crash();
    }

    // Recover — all synced data must survive
    {
        let db = DB::open(make_opts(), &path).unwrap();
        for i in 0..20 {
            let key = format!("sync_key_{:04}", i);
            let val = format!("sync_val_{:04}", i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "synced key {} was lost — sync guarantee violated",
                i
            );
        }
    }
}

#[test]
fn test_disable_wal_data_loss() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    // A large buffer rules out an auto-flush persisting the no-WAL writes.
    let opts = || {
        DbOptions::default()
            .with_create_if_missing(true)
            .with_write_buffer_size(64 << 20)
    };

    // Write some durable data first, then write with disable_wal, then crash
    {
        let db = DB::open(opts(), &path).unwrap();

        // Durable write
        db.put_with_options(
            &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            b"durable_key",
            b"durable_val",
        )
        .unwrap();

        // Writes with WAL disabled — these may be lost on crash
        for i in 0..20 {
            let key = format!("nowal_key_{:04}", i);
            let val = format!("nowal_val_{:04}", i);
            db.put_with_options(
                &WriteOptions::default().with_durability(mmdb::DurabilityMode::DisableWal),
                key.as_bytes(),
                val.as_bytes(),
            )
            .unwrap();
        }

        // Simulate crash
        db.simulate_crash();
    }

    // Recover — the durable key survives; the no-WAL keys were never logged
    {
        let db = DB::open(opts(), &path).unwrap();

        // The durable write must be present
        assert_eq!(
            db.get(b"durable_key").unwrap(),
            Some(b"durable_val".to_vec()),
            "durable synced write was lost"
        );

        // Count how many no-WAL keys survived (expected: 0 or very few)
        let mut survived = 0;
        for i in 0..20 {
            let key = format!("nowal_key_{:04}", i);
            if db.get(key.as_bytes()).unwrap().is_some() {
                survived += 1;
            }
        }
        // Nothing flushed them, so a crash loses every no-WAL write; any
        // survivor means `disable_wal` still appended to the WAL.
        assert_eq!(survived, 0, "no-WAL writes were recovered from the WAL");
    }
}

#[test]
fn test_crash_after_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    // Phase 1: write → flush → compact → write more → crash
    {
        let db = DB::open(make_opts(), &path).unwrap();

        // Write and flush multiple rounds to create SSTs eligible for compaction
        for round in 0..3 {
            for i in 0..30 {
                let key = format!("ckey_{:04}", round * 30 + i);
                let val = format!("cval_{:04}", round * 30 + i);
                db.put(key.as_bytes(), val.as_bytes()).unwrap();
            }
            db.flush().unwrap();
        }

        // Compact
        db.compact().unwrap();
        let flushes_before = db.get_property("stats.flushes_completed").unwrap();

        // Write additional data after compaction (lives in WAL/memtable)
        for i in 0..10 {
            let key = format!("post_compact_key_{:04}", i);
            let val = format!("post_compact_val_{:04}", i);
            db.put_with_options(
                &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                key.as_bytes(),
                val.as_bytes(),
            )
            .unwrap();
        }
        assert_eq!(
            db.get_property("stats.flushes_completed").as_deref(),
            Some(flushes_before.as_str())
        );

        // Crash
        db.simulate_crash();
    }

    // Phase 2: recover — all pre-compaction and post-compaction data must be present
    {
        let db = DB::open(make_opts(), &path).unwrap();

        // Pre-compaction data (now in compacted SSTs)
        for i in 0..90 {
            let key = format!("ckey_{:04}", i);
            let val = format!("cval_{:04}", i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "pre-compaction key {} lost after crash",
                i
            );
        }

        // Post-compaction data (recovered from WAL)
        for i in 0..10 {
            let key = format!("post_compact_key_{:04}", i);
            let val = format!("post_compact_val_{:04}", i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "post-compaction key {} lost after crash",
                i
            );
        }
    }
}

/// Regression test for orphan cleanup of MANIFEST-rotation temp files:
/// the CURRENT publish step writes per-attempt `CURRENT.tmp.<N>` files
/// and a crash between
/// the temp write and the atomic rename leaves one behind. Reopen must
/// sweep the canonical numeric temp file without touching unrelated files.
#[test]
fn test_reopen_removes_stale_current_tmp_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    // Create a DB and close it cleanly.
    {
        let db = DB::open(make_opts(), &path).unwrap();
        db.put(b"key", b"value").unwrap();
        db.flush().unwrap();
    }

    // Only numbered staging files are owned by MANIFEST rotation.
    fs::write(path.join("CURRENT.tmp.12345"), b"MANIFEST-000042\n").unwrap();
    fs::write(path.join("CURRENT.tmp.notes"), b"keep").unwrap();
    fs::write(path.join("unrelated.txt"), b"keep me").unwrap();

    // Reopen: recovery's orphan sweep runs before backgrounds start.
    {
        let db = DB::open(make_opts(), &path).unwrap();
        assert_eq!(db.get(b"key").unwrap(), Some(b"value".to_vec()));
    }

    assert!(
        !path.join("CURRENT.tmp.12345").exists(),
        "stale per-attempt CURRENT.tmp.<N> must be removed on reopen"
    );
    assert!(
        path.join("CURRENT.tmp.notes").exists(),
        "unrelated temporary files must survive"
    );
    assert!(
        path.join("unrelated.txt").exists(),
        "orphan sweep must not delete unrelated files"
    );
    assert!(path.join("CURRENT").exists(), "CURRENT itself must survive");
}

/// A stale per-attempt `CURRENT.tmp.<n>` is not a store file: recovery
/// removes it as an orphan and must not reserve its number. Counting it in
/// the allocator floor would let one stale temp file with a near-maximum
/// number push the allocator to `u64::MAX`, so the following writable reopen
/// fails with "database file numbers exhausted" even though no live file owns
/// that number.
#[test]
fn stale_current_tmp_number_does_not_exhaust_reopened_allocator() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    {
        let db = DB::open(make_opts(), &path).unwrap();
        db.put_with_options(
            &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            b"durable",
            b"value",
        )
        .unwrap();
        db.close().unwrap();
    }

    let stale = path.join("CURRENT.tmp.18446744073709551613");
    fs::write(&stale, b"MANIFEST-000001\n").unwrap();

    {
        let db = DB::open(make_opts(), &path)
            .expect("a stale CURRENT.tmp must not reserve its file number");
        assert_eq!(db.get(b"durable").unwrap(), Some(b"value".to_vec()));
        db.close().unwrap();
    }
    assert!(
        !stale.exists(),
        "the orphan sweep must still remove the stale CURRENT.tmp"
    );

    let db = DB::open(make_opts(), &path)
        .expect("the next writable open must not observe an exhausted allocator");
    assert_eq!(db.get(b"durable").unwrap(), Some(b"value".to_vec()));
    db.close().unwrap();
}

/// Crash after one durable write and return the live (non-empty) canonical
/// WAL number and bytes.
fn crashed_store_with_durable_wal(path: &Path) -> (u64, Vec<u8>) {
    {
        let db = DB::open(make_opts(), path).unwrap();
        db.put_with_options(
            &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            b"durable",
            b"value",
        )
        .unwrap();
        db.simulate_crash();
    }

    let live_wal = sorted_wal_paths(path)
        .into_iter()
        .find(|p| fs::metadata(p).unwrap().len() > 0)
        .expect("durable WAL");
    let number = live_wal
        .file_stem()
        .unwrap()
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        number < 1_000_000,
        "the unpadded lookalike must differ from the canonical name"
    );
    (number, fs::read(&live_wal).unwrap())
}

/// Recovery must recognize only the exact canonical spelling this engine
/// creates. `str::parse::<u64>` also accepts a leading `+` and any digit
/// width, so an alias such as `2.wal` or `+000002.wal` beside the live
/// `000002.wal` was replayed as the same WAL a second time, failing the open
/// with a duplicate-sequence `Corruption` error.
#[test]
fn noncanonical_wal_aliases_do_not_duplicate_replay_on_writable_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let (number, bytes) = crashed_store_with_durable_wal(&path);
    fs::write(path.join(format!("{number}.wal")), &bytes).unwrap();
    fs::write(path.join(format!("+{number:06}.wal")), &bytes).unwrap();

    let db = DB::open(make_opts(), &path)
        .expect("a writable open must not replay an alias of the live WAL twice");
    assert_eq!(db.get(b"durable").unwrap(), Some(b"value".to_vec()));
    db.close().unwrap();
}

/// Read-only twin of the alias case: a lookalike spelling must not be
/// replayed as the canonical WAL number.
#[test]
fn noncanonical_wal_aliases_do_not_duplicate_replay_on_read_only_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let (number, bytes) = crashed_store_with_durable_wal(&path);
    fs::write(path.join(format!("{number}.wal")), &bytes).unwrap();
    fs::write(path.join(format!("+{number:06}.wal")), &bytes).unwrap();

    let db = DB::open_read_only(&path)
        .expect("a read-only open must not replay an alias of the live WAL twice");
    assert_eq!(db.get(b"durable").unwrap(), Some(b"value".to_vec()));
    db.close().unwrap();
}

/// A non-canonical `999.wal` names no store file this engine created. It must
/// not be replayed as `000999.wal`, which does not exist; doing so failed the
/// open with `NotFound` instead of recovering the durable canonical WAL.
#[test]
fn missing_canonical_wal_lookalike_does_not_block_writable_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    crashed_store_with_durable_wal(&path);
    fs::write(path.join("999.wal"), b"not a wal record").unwrap();

    let db = DB::open(make_opts(), &path)
        .expect("a writable open must ignore 999.wal (no 000999.wal exists)");
    assert_eq!(db.get(b"durable").unwrap(), Some(b"value".to_vec()));
    db.close().unwrap();
}

/// Read-only twin of the missing-canonical-WAL case.
#[test]
fn missing_canonical_wal_lookalike_does_not_block_read_only_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    crashed_store_with_durable_wal(&path);
    fs::write(path.join("999.wal"), b"not a wal record").unwrap();

    let db = DB::open_read_only(&path)
        .expect("a read-only open must ignore 999.wal (no 000999.wal exists)");
    assert_eq!(db.get(b"durable").unwrap(), Some(b"value".to_vec()));
    db.close().unwrap();
}

/// Create a closed store with one flushed key so subsequent orphan cleanup
/// has a live SST set to compare against.
fn make_flushed_store(path: &Path) {
    let db = DB::open(make_opts(), path).unwrap();
    db.put(b"key", b"value").unwrap();
    db.flush().unwrap();
    db.close().unwrap();
}

/// Reopen the store, let the orphan sweep run, and return whether `name`
/// survived.
fn lookalike_survives_reopen(path: &Path, name: &str) -> bool {
    fs::write(path.join(name), b"foreign file").unwrap();
    {
        let db = DB::open(make_opts(), path).unwrap();
        assert_eq!(db.get(b"key").unwrap(), Some(b"value".to_vec()));
    }
    path.join(name).exists()
}

/// Orphan cleanup owns only files named in this engine's canonical creation
/// format. `1.wal` parses as an in-range number under `str::parse::<u64>`,
/// but deleting it would destroy a file this engine never created.
#[test]
fn unpadded_wal_lookalike_survives_orphan_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    make_flushed_store(&path);
    assert!(
        lookalike_survives_reopen(&path, "1.wal"),
        "orphan cleanup must not delete non-canonical 1.wal"
    );
}

/// A leading `+` is accepted by `str::parse::<u64>` but is not a spelling
/// this engine creates for SST files.
#[test]
fn signed_sst_lookalike_survives_orphan_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    make_flushed_store(&path);
    assert!(
        lookalike_survives_reopen(&path, "+1.sst"),
        "orphan cleanup must not delete non-canonical +1.sst"
    );
}

/// A leading `+` is accepted by `str::parse::<u64>` but is not a spelling
/// this engine creates for MANIFEST files.
#[test]
fn signed_manifest_lookalike_survives_orphan_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    make_flushed_store(&path);
    assert!(
        lookalike_survives_reopen(&path, "MANIFEST-+99"),
        "orphan cleanup must not delete non-canonical MANIFEST-+99"
    );
}

/// A leading `+` is accepted by `str::parse::<u64>` but is not a spelling
/// this engine creates for per-attempt CURRENT temp files.
#[test]
fn signed_current_tmp_lookalike_survives_orphan_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    make_flushed_store(&path);
    assert!(
        lookalike_survives_reopen(&path, "CURRENT.tmp.+1"),
        "orphan cleanup must not delete non-canonical CURRENT.tmp.+1"
    );
}

/// Canonical orphans must still be swept: an unreferenced SST and a stale
/// canonical CURRENT.tmp, while an unrelated temp-name lookalike survives.
#[test]
fn canonical_orphans_are_swept_while_unrelated_files_survive() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    make_flushed_store(&path);

    fs::write(path.join("999999.sst"), b"not a real sst").unwrap();
    fs::write(path.join("CURRENT.tmp.999999"), b"MANIFEST-000001\n").unwrap();
    fs::write(path.join("CURRENT.tmp.notes"), b"keep").unwrap();

    {
        let db = DB::open(make_opts(), &path).unwrap();
        assert_eq!(db.get(b"key").unwrap(), Some(b"value".to_vec()));
    }

    assert!(
        !path.join("999999.sst").exists(),
        "canonical unreferenced SST must still be removed"
    );
    assert!(
        !path.join("CURRENT.tmp.999999").exists(),
        "canonical stale CURRENT.tmp.<N> must still be removed"
    );
    assert!(
        path.join("CURRENT.tmp.notes").exists(),
        "a non-numeric temp suffix is not an owned file"
    );
}

/// Store-directory guards recognize only canonical spellings. A foreign name
/// was never written by this engine, so it does not indicate an existing
/// store and must not block a fresh creation. Each caller uses its own
/// isolated directory so one accepted spelling cannot mask another.
fn create_beside_noncanonical_name_succeeds(name: &str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    fs::write(path.join(name), b"foreign file").unwrap();

    let db = DB::open(make_opts(), &path).unwrap_or_else(|e| {
        panic!("non-canonical {name} must not block creating a fresh store: {e}")
    });
    db.put(b"key", b"value").unwrap();
    assert_eq!(db.get(b"key").unwrap(), Some(b"value".to_vec()));
    db.close().unwrap();

    assert!(
        path.join(name).exists(),
        "creation must leave foreign {name} untouched"
    );
}

/// An unpadded WAL number is not a spelling this engine creates.
#[test]
fn create_beside_unpadded_wal_succeeds() {
    create_beside_noncanonical_name_succeeds("999.wal");
}

/// A leading `+` is accepted by `str::parse::<u64>` but is not a spelling
/// this engine creates for SST files.
#[test]
fn create_beside_signed_sst_succeeds() {
    create_beside_noncanonical_name_succeeds("+1.sst");
}

/// A leading `+` is accepted by `str::parse::<u64>` but is not a spelling
/// this engine creates for MANIFEST files.
#[test]
fn create_beside_signed_manifest_succeeds() {
    create_beside_noncanonical_name_succeeds("MANIFEST-+99");
}

/// A leading `+` is accepted by `str::parse::<u64>` but is not a spelling
/// this engine creates for per-attempt CURRENT temp files.
#[test]
fn create_beside_signed_current_tmp_succeeds() {
    create_beside_noncanonical_name_succeeds("CURRENT.tmp.+2");
}

/// An interrupted creation can leave `CURRENT.tmp.1` behind; retrying the
/// creation rewrites MANIFEST-000001 and must not be blocked by that temp.
#[test]
fn create_beside_retryable_initial_current_tmp_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    fs::write(path.join("CURRENT.tmp.1"), b"MANIFEST-000001\n").unwrap();

    let db = DB::open(make_opts(), &path)
        .expect("CURRENT.tmp.1 from an interrupted creation is retryable");
    db.put(b"key", b"value").unwrap();
    db.close().unwrap();
}

/// Canonical store files do indicate persisted state: without CURRENT the
/// store cannot be judged complete, so creation must stay fail-closed. The
/// documented rules must cover every canonical spelling, including numbers
/// above six digits (`{:06}` is a minimum width) and `CURRENT.tmp.0`, which
/// is canonical but not the retryable `CURRENT.tmp.1`.
#[test]
fn create_beside_canonical_store_files_fails_closed() {
    for name in [
        "000999.wal",
        "000999.sst",
        "1000000.wal",
        "1000000.sst",
        "MANIFEST-000002",
        "MANIFEST-1000000",
        "CURRENT.tmp.0",
        "CURRENT.tmp.2",
    ] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join(name), b"persisted store state").unwrap();
        let result = DB::open(make_opts(), dir.path());
        let err = match result {
            Ok(db) => {
                db.close().unwrap();
                panic!("canonical {name} must block creating a fresh store");
            }
            Err(err) => err,
        };
        assert_eq!(
            err.kind(),
            mmdb::ErrorKind::Corruption,
            "canonical {name} must fail closed"
        );
    }
}

/// Build a valid store whose CURRENT MANIFEST still has `log_number == 0`:
/// the state `VersionSet::create_with_cache` publishes before the first WAL
/// is installed. A normally opened store appends a `log_number` edit, so the
/// fixture creates one and truncates its MANIFEST back to the initial header
/// and snapshot records.
fn create_log_number_zero_store(path: &Path) {
    const WAL_BLOCK_SIZE: usize = 32 * 1024;
    {
        let db = DB::open(make_opts(), path).unwrap();
        db.close().unwrap();
    }

    let manifest = path.join("MANIFEST-000001");
    let bytes = fs::read(&manifest).unwrap();
    let mut offset = 0usize;
    let mut records = 0usize;
    while records < 2 {
        let in_block = offset % WAL_BLOCK_SIZE;
        if WAL_BLOCK_SIZE - in_block < 7 {
            offset += WAL_BLOCK_SIZE - in_block;
            continue;
        }
        assert!(
            offset + 7 <= bytes.len(),
            "MANIFEST ends before the initial snapshot record"
        );
        let length = u16::from_le_bytes([bytes[offset + 4], bytes[offset + 5]]) as usize;
        let record_type = bytes[offset + 6];
        assert!(
            matches!(record_type, 1..=4),
            "unexpected MANIFEST record type {record_type}"
        );
        if matches!(record_type, 1 | 4) {
            records += 1;
        }
        offset += 7 + length;
    }
    fs::OpenOptions::new()
        .write(true)
        .open(&manifest)
        .unwrap()
        .set_len(offset as u64)
        .unwrap();
}

/// The zero-log recovery guard protects a valid initial MANIFEST from
/// persisted DB state it does not describe. A foreign `999.wal` is not store
/// state: a read-only reopen must ignore it instead of returning Corruption.
#[test]
fn zero_log_store_ignores_noncanonical_wal_on_read_only_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    create_log_number_zero_store(&path);
    fs::write(path.join("999.wal"), b"not a wal record").unwrap();

    let db =
        DB::open_read_only(&path).expect("non-canonical 999.wal must not block read-only recovery");
    assert_eq!(db.get(b"absent").unwrap(), None);
    db.close().unwrap();
}

/// Writable twin: `+1.sst` is not canonical store state, so the zero-log
/// guard must not reject a valid initial MANIFEST because of it.
#[test]
fn zero_log_store_ignores_noncanonical_sst_on_writable_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    create_log_number_zero_store(&path);
    fs::write(path.join("+1.sst"), b"foreign sst").unwrap();

    let db = DB::open(make_opts(), &path)
        .expect("non-canonical +1.sst must not block writable recovery");
    db.put(b"key", b"value").unwrap();
    assert_eq!(db.get(b"key").unwrap(), Some(b"value".to_vec()));
    db.close().unwrap();
    assert!(path.join("+1.sst").exists());
}

/// Genuine canonical store files still fail the zero-log guard: they can only
/// come from persisted state the initial MANIFEST does not account for.
#[test]
fn zero_log_store_rejects_canonical_store_files() {
    for (name, read_only) in [
        ("000007.wal", true),
        ("000007.sst", true),
        ("000007.wal", false),
        ("000007.sst", false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        create_log_number_zero_store(&path);
        fs::write(path.join(name), b"persisted store state").unwrap();

        let result = if read_only {
            DB::open_read_only(&path)
        } else {
            DB::open(make_opts(), &path)
        };
        let err = match result {
            Ok(db) => {
                db.close().unwrap();
                panic!("canonical {name} (read_only={read_only}) must fail closed");
            }
            Err(err) => err,
        };
        assert_eq!(
            err.kind(),
            mmdb::ErrorKind::Corruption,
            "canonical {name} (read_only={read_only})"
        );
        assert!(
            err.to_string().contains("zero log_number"),
            "the zero-log guard must be the rejecting path, got: {err}"
        );
    }
}

#[test]
fn enlarged_payload_preserves_later_wal_writes() {
    for adjustment in [-1isize, 0, 17] {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        for key in [b"a", b"b", b"c"] {
            db.put_with_options(
                &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                key,
                b"value\0\0",
            )
            .unwrap();
        }
        db.simulate_crash();
        let path = fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|e| e == "wal"))
            .unwrap();
        let mut bytes = fs::read(&path).unwrap();
        let middle = 7 + u16::from_le_bytes([bytes[4], bytes[5]]) as usize;
        let enlarged = (bytes.len() - middle - 7)
            .checked_add_signed(adjustment)
            .unwrap();
        bytes[middle + 4..middle + 6].copy_from_slice(&(enlarged as u16).to_le_bytes());
        fs::write(&path, &bytes).unwrap();
        assert!(DB::open_read_only(dir.path()).is_err());
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert!(DB::open(DbOptions::default(), dir.path()).is_err());
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
}

#[test]
fn earlier_wal_truncated_after_block_trailer_fails_closed_while_tail_wal_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(DbOptions::default(), dir.path()).unwrap();
    // Choose value length so the first WAL record ends at BLOCK_SIZE - 4 (32764),
    // leaving a 4-byte block trailer [32764..32768] before the second record at 32768.
    // encode_wal_record overhead for 1 Put entry with 1-byte key "a":
    // 8 (seq) + 4 (count) + 1 (type) + 4 (key_len) + 1 ("a") + 4 (val_len) = 22 bytes.
    // Physical record = 7 (WAL header) + 22 + val_len = 32764 => val_len = 32735.
    let val_a = vec![b'x'; 32768 - 4 - 7 - 22];
    let sync = WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync);
    db.put_with_options(&sync, b"a", &val_a).unwrap();
    db.put_with_options(&sync, b"b", b"in_block_1").unwrap();
    db.simulate_crash();

    let wal1 = sorted_wal_paths(dir.path()).pop().unwrap();
    let canonical_wal1 = canonical_child(&wal1);
    let full_wal1 = fs::read(&wal1).unwrap();
    assert!(
        full_wal1.len() > 32768,
        "second record must land in block 1"
    );
    assert_eq!(&full_wal1[32764..32768], &[0, 0, 0, 0]);

    // A newer WAL must carry a strictly increasing sequence. Reusing the
    // earlier bytes would let duplicate-sequence rejection satisfy the
    // Corruption assertion even if the earlier trailer were accepted.
    let wal2 = dir.path().join("000099.wal");
    fs::write(&wal2, encode_full_wal_record(3, b"c", b"from_newer_wal")).unwrap();

    // Clean two-WAL control: both WALs replay, including the successor record.
    let clean = DB::open_read_only(dir.path()).unwrap();
    assert_eq!(clean.get(b"a").unwrap().as_deref(), Some(val_a.as_slice()));
    assert_eq!(
        clean.get(b"b").unwrap().as_deref(),
        Some(&b"in_block_1"[..])
    );
    assert_eq!(
        clean.get(b"c").unwrap().as_deref(),
        Some(&b"from_newer_wal"[..])
    );
    clean.close().unwrap();

    // Tear the earlier WAL at byte 32768, immediately after its complete
    // 4-byte block trailer. Because a non-empty successor makes it a non-tail
    // WAL, recovery must reject that WAL for the trailer that promises a
    // following record instead of attributing a duplicate or wrong-file
    // sequence.
    fs::write(&wal1, &full_wal1[..32768]).unwrap();
    let torn = fs::read(&wal1).unwrap();
    for read_only in [true, false] {
        let result = if read_only {
            DB::open_read_only(dir.path())
        } else {
            DB::open(DbOptions::default(), dir.path())
        };
        let error = result.err().expect("a torn earlier WAL must fail the open");
        assert_eq!(error.kind(), mmdb::ErrorKind::Corruption);
        let detail = error.to_string();
        assert!(
            detail.contains(&format!("replaying WAL {}", canonical_wal1.display())),
            "{detail}"
        );
        assert!(
            detail.contains("WAL block trailer without following record"),
            "{detail}"
        );
        assert!(!detail.contains("not strictly greater"), "{detail}");
        assert_eq!(fs::read(&wal1).unwrap(), torn);
    }
    assert!(wal1.exists(), "corrupt earlier WAL must be preserved");

    // When the truncated block-aligned WAL is itself the active tail WAL, recovery
    // tolerates the interrupted append and preserves "a".
    fs::remove_file(&wal2).unwrap();
    let reopened = DB::open(DbOptions::default(), dir.path()).unwrap();
    assert_eq!(
        reopened.get(b"a").unwrap().as_deref(),
        Some(val_a.as_slice())
    );
    assert_eq!(reopened.get(b"b").unwrap(), None);
}

#[test]
fn missing_manifest_wal_rejects_partial_recovery_in_both_modes() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(DbOptions::default(), dir.path()).unwrap();
    let sync = WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync);
    db.put_with_options(&sync, b"latest", b"durable").unwrap();
    db.simulate_crash();

    // A higher WAL in an incomplete copy cannot stand in for the floor.
    let wal = fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|p| p.extension().is_some_and(|ext| ext == "wal"))
        .unwrap();
    let backup = tempfile::tempdir().unwrap();
    let saved = backup.path().join("saved-wal");
    fs::rename(&wal, &saved).unwrap();
    let standby = dir.path().join("000099.wal");
    fs::write(&standby, []).unwrap();
    let current = fs::read_to_string(dir.path().join("CURRENT")).unwrap();
    let manifest = dir.path().join(current.trim());
    let before = fs::read(&manifest).unwrap();
    for result in [
        DB::open_read_only(dir.path()),
        DB::open(DbOptions::default(), dir.path()),
    ] {
        assert_eq!(result.err().unwrap().kind(), mmdb::ErrorKind::Corruption);
        assert_eq!(fs::read(&manifest).unwrap(), before);
        assert!(standby.exists());
    }
    fs::rename(saved, wal).unwrap();
    let db = DB::open_read_only(dir.path()).unwrap();
    assert_eq!(db.get(b"latest").unwrap().as_deref(), Some(&b"durable"[..]));
}

#[test]
fn missing_current_preserves_existing_store_files_until_restored() {
    // Case 1: Flushed store missing CURRENT must reject default writable open
    // with Corruption before truncating MANIFEST-000001 or unlinking SSTs/WALs.
    {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.put(b"flushed", b"v1").unwrap();
        db.flush().unwrap();
        let sync = WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync);
        db.put_with_options(&sync, b"wal_only", b"v2").unwrap();
        db.simulate_crash();

        let saved_current = fs::read(dir.path().join("CURRENT")).unwrap();
        fs::remove_file(dir.path().join("CURRENT")).unwrap();

        let snapshot_before: std::collections::BTreeMap<String, Vec<u8>> = fs::read_dir(dir.path())
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                (
                    e.file_name().to_string_lossy().into_owned(),
                    fs::read(e.path()).unwrap(),
                )
            })
            .collect();
        assert!(snapshot_before.keys().any(|k| k.ends_with(".sst")));
        assert!(snapshot_before.keys().any(|k| k.ends_with(".wal")));

        let err = match DB::open(DbOptions::default(), dir.path()) {
            Ok(_) => panic!("writable open must not overwrite store missing CURRENT"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), mmdb::ErrorKind::Corruption);
        assert!(!dir.path().join("CURRENT").exists());

        for (name, bytes) in &snapshot_before {
            if name != "LOCK" {
                assert_eq!(&fs::read(dir.path().join(name)).unwrap(), bytes, "{name}");
            }
        }

        fs::write(dir.path().join("CURRENT"), &saved_current).unwrap();
        let reopened = DB::open(DbOptions::default(), dir.path()).unwrap();
        assert_eq!(
            reopened.get(b"flushed").unwrap().as_deref(),
            Some(&b"v1"[..])
        );
        assert_eq!(
            reopened.get(b"wal_only").unwrap().as_deref(),
            Some(&b"v2"[..])
        );
        reopened.close().unwrap();
    }

    // Case 2: WAL-only store (zero SSTs) missing CURRENT is likewise preserved.
    {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        let sync = WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync);
        db.put_with_options(&sync, b"only_wal", b"keep").unwrap();
        db.simulate_crash();

        let saved_current = fs::read(dir.path().join("CURRENT")).unwrap();
        let manifest_before = fs::read(dir.path().join("MANIFEST-000001")).unwrap();
        fs::remove_file(dir.path().join("CURRENT")).unwrap();

        let err = match DB::open(DbOptions::default(), dir.path()) {
            Ok(_) => panic!("writable open must reject WAL-backed store missing CURRENT"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), mmdb::ErrorKind::Corruption);
        assert_eq!(
            fs::read(dir.path().join("MANIFEST-000001")).unwrap(),
            manifest_before
        );

        fs::write(dir.path().join("CURRENT"), &saved_current).unwrap();
        let reopened = DB::open(DbOptions::default(), dir.path()).unwrap();
        assert_eq!(
            reopened.get(b"only_wal").unwrap().as_deref(),
            Some(&b"keep"[..])
        );
        reopened.close().unwrap();
    }
}

#[test]
fn missing_floor_wal_does_not_truncate_a_torn_manifest_tail() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(DbOptions::default(), dir.path()).unwrap();
    let sync = WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync);
    db.put_with_options(&sync, b"latest", b"durable").unwrap();
    db.simulate_crash();

    // Remove the MANIFEST's floor WAL and leave a zero-padded torn record tail
    // that writable recovery would otherwise truncate and sync.
    let wal = sorted_wal_paths(dir.path()).pop().unwrap();
    fs::remove_file(&wal).unwrap();
    let current = fs::read_to_string(dir.path().join("CURRENT")).unwrap();
    let manifest = dir.path().join(current.trim());
    let mut manifest_bytes = fs::read(&manifest).unwrap();
    manifest_bytes.extend([0u8, 0u8]);
    fs::write(&manifest, &manifest_bytes).unwrap();

    for result in [
        DB::open_read_only(dir.path()),
        DB::open(DbOptions::default(), dir.path()),
    ] {
        assert_eq!(result.err().unwrap().kind(), mmdb::ErrorKind::Corruption);
        assert_eq!(
            fs::read(&manifest).unwrap(),
            manifest_bytes,
            "a rejected open must not repair the MANIFEST"
        );
    }
}

/// A directory at the canonical floor path is not a usable WAL. Writable
/// recovery must report its real I/O error before any MANIFEST tail repair,
/// leaving every byte available for a later open after the path is fixed.
#[cfg(unix)]
#[test]
fn directory_floor_wal_does_not_truncate_a_torn_manifest_tail() {
    use std::error::Error as _;
    use std::io;

    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(DbOptions::default(), dir.path()).unwrap();
    let sync = WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync);
    db.put_with_options(&sync, b"latest", b"durable").unwrap();
    db.simulate_crash();

    let wal = sorted_wal_paths(dir.path()).pop().unwrap();
    let canonical_wal = canonical_child(&wal);
    let wal_bytes = fs::read(&wal).unwrap();
    fs::remove_file(&wal).unwrap();
    fs::create_dir(&wal).unwrap();
    let current = fs::read_to_string(dir.path().join("CURRENT")).unwrap();
    let manifest = dir.path().join(current.trim());
    let valid_manifest = fs::read(&manifest).unwrap();
    let mut torn_manifest = valid_manifest.clone();
    torn_manifest.extend([0u8, 0u8]);
    fs::write(&manifest, &torn_manifest).unwrap();

    for read_only in [true, false] {
        let result = if read_only {
            DB::open_read_only(dir.path())
        } else {
            DB::open(DbOptions::default(), dir.path())
        };
        let error = result.err().expect("a directory floor must abort the open");
        assert_eq!(error.kind(), mmdb::ErrorKind::Io);
        let source = error
            .source()
            .and_then(|source| source.downcast_ref::<io::Error>())
            .expect("the unreadable floor must retain its I/O source");
        assert_eq!(source.raw_os_error(), Some(libc::EISDIR));
        let detail = error.to_string();
        assert!(
            detail.contains(&format!("replaying WAL {}", canonical_wal.display())),
            "{detail}"
        );
        assert_eq!(
            fs::read(&manifest).unwrap(),
            torn_manifest,
            "a rejected open must not repair the MANIFEST"
        );
        assert!(wal.is_dir());
    }

    // Restoring a readable, valid floor lets writable recovery proceed and
    // discard the torn tail before appending its recovery edit.
    fs::remove_dir(&wal).unwrap();
    fs::write(&wal, &wal_bytes).unwrap();
    let reopened = DB::open(DbOptions::default(), dir.path()).unwrap();
    assert_eq!(
        reopened.get(b"latest").unwrap().as_deref(),
        Some(&b"durable"[..])
    );
    reopened.close().unwrap();
}

/// Deferring torn MANIFEST repair past WAL replay must still materialize the
/// MANIFEST writer before creating a fresh active WAL. Otherwise repeated
/// failed writable opens against a read-only (`0o444`) torn MANIFEST leak a
/// new empty `.wal` file on every attempt.
#[cfg(unix)]
#[test]
fn readonly_torn_manifest_open_failure_does_not_leak_empty_wal() {
    use std::error::Error as _;
    use std::io;
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(DbOptions::default(), dir.path()).unwrap();
    let sync = WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync);
    db.put_with_options(&sync, b"latest", b"durable").unwrap();
    db.simulate_crash();

    let current = fs::read_to_string(dir.path().join("CURRENT")).unwrap();
    let manifest = dir.path().join(current.trim());
    let mut torn_manifest = fs::read(&manifest).unwrap();
    torn_manifest.extend([0u8, 0u8]);
    fs::write(&manifest, &torn_manifest).unwrap();

    let original_perms = fs::metadata(&manifest).unwrap().permissions();
    fs::set_permissions(&manifest, fs::Permissions::from_mode(0o444)).unwrap();
    if fs::OpenOptions::new().write(true).open(&manifest).is_ok() {
        // Privileged processes bypass mode-0444 checks; skip when unwritable
        // mode cannot be enforced.
        fs::set_permissions(&manifest, original_perms).unwrap();
        return;
    }

    let initial_wals = sorted_wal_paths(dir.path());
    assert_eq!(initial_wals.len(), 1);

    for _ in 0..2 {
        let error = DB::open(DbOptions::default(), dir.path())
            .err()
            .expect("a read-only torn MANIFEST must abort writable open");
        assert_eq!(error.kind(), mmdb::ErrorKind::Io);
        let source = error
            .source()
            .and_then(|source| source.downcast_ref::<io::Error>())
            .expect("failed MANIFEST open must retain its I/O source");
        assert_eq!(source.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(
            sorted_wal_paths(dir.path()),
            initial_wals,
            "a failed writable open must not leak a fresh empty WAL"
        );
        assert_eq!(fs::read(&manifest).unwrap(), torn_manifest);
    }

    fs::set_permissions(&manifest, original_perms).unwrap();
    let reopened = DB::open(DbOptions::default(), dir.path()).unwrap();
    assert_eq!(
        reopened.get(b"latest").unwrap().as_deref(),
        Some(&b"durable"[..])
    );
    reopened.close().unwrap();
}

/// A WAL-floor path whose metadata lookup fails must name the floor path in
/// both open modes and preserve the I/O source, rather than surfacing a bare
/// ELOOP from the path existence check.
#[cfg(unix)]
#[test]
fn wal_floor_symlink_loop_names_the_floor_in_both_open_modes() {
    use std::error::Error as _;
    use std::io;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let (wal_number, wal_bytes) = crashed_store_with_durable_wal(&path);
    let wal = path.join(format!("{wal_number:06}.wal"));
    let canonical_wal = canonical_child(&wal);
    fs::remove_file(&wal).unwrap();
    std::os::unix::fs::symlink(format!("{wal_number:06}.wal"), &wal).unwrap();
    let current = fs::read_to_string(path.join("CURRENT")).unwrap();
    let manifest = path.join(current.trim());
    let manifest_bytes = fs::read(&manifest).unwrap();

    for read_only in [true, false] {
        let result = if read_only {
            DB::open_read_only(&path)
        } else {
            DB::open(make_opts(), &path)
        };
        let error = result
            .err()
            .expect("a WAL-floor symlink loop must abort the open");
        assert_eq!(error.kind(), mmdb::ErrorKind::Io);
        let source = error
            .source()
            .and_then(|source| source.downcast_ref::<io::Error>())
            .expect("the floor metadata failure must retain its I/O source");
        assert_eq!(source.raw_os_error(), Some(libc::ELOOP));
        assert!(
            error
                .to_string()
                .contains(&canonical_wal.display().to_string()),
            "the failing floor path must be named: {error}"
        );
        assert_eq!(fs::read(&manifest).unwrap(), manifest_bytes);
        assert!(
            fs::symlink_metadata(&wal).unwrap().file_type().is_symlink(),
            "a rejected open must leave the floor entry intact"
        );
    }

    fs::remove_file(&wal).unwrap();
    fs::write(&wal, &wal_bytes).unwrap();
    let reopened = DB::open(make_opts(), &path).unwrap();
    assert_eq!(
        reopened.get(b"durable").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    reopened.close().unwrap();
}

/// A metadata failure while choosing the recoverable tail must surface its
/// original I/O error and path, not turn an earlier recoverable tail into
/// source-less corruption attributed to that earlier WAL.
#[cfg(unix)]
#[test]
fn recoverable_tail_selection_propagates_metadata_errors() {
    use std::error::Error as _;
    use std::io;

    let dir = tempfile::tempdir().unwrap();
    let (_, wal_bytes) = crashed_store_with_durable_wal(dir.path());
    let wal = sorted_wal_paths(dir.path()).pop().unwrap();
    let mut torn = wal_bytes.clone();
    torn.extend_from_slice(&[0; 7]);
    fs::write(&wal, &torn).unwrap();
    let current = fs::read_to_string(dir.path().join("CURRENT")).unwrap();
    let manifest = dir.path().join(current.trim());
    let manifest_bytes = fs::read(&manifest).unwrap();

    // A canonical successor whose metadata lookup fails with ELOOP. Treating
    // that failure as "non-empty" would classify the earlier zero-extended
    // tail as mid-log corruption instead of tolerating it.
    let successor = dir.path().join("000099.wal");
    let canonical_successor = canonical_child(&successor);
    std::os::unix::fs::symlink("000099.wal", &successor).unwrap();
    for read_only in [true, false] {
        let result = if read_only {
            DB::open_read_only(dir.path())
        } else {
            DB::open(DbOptions::default(), dir.path())
        };
        let error = result.err().expect("the unstattable successor must abort");
        assert_eq!(error.kind(), mmdb::ErrorKind::Io);
        let source = error
            .source()
            .and_then(|source| source.downcast_ref::<io::Error>())
            .expect("the metadata failure must retain its I/O source");
        assert_eq!(source.raw_os_error(), Some(libc::ELOOP));
        let detail = error.to_string();
        assert!(
            detail.contains(&canonical_successor.display().to_string()),
            "{detail}"
        );
        assert_eq!(fs::read(&manifest).unwrap(), manifest_bytes);
    }

    // Removing the failing successor restores recovery of the earlier tail.
    fs::remove_file(&successor).unwrap();
    let reopened = DB::open_read_only(dir.path()).unwrap();
    assert_eq!(
        reopened.get(b"durable").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    reopened.close().unwrap();

    // An empty regular successor is not the recoverable tail and must not
    // hide the earlier zero-extended tail either.
    fs::write(&successor, []).unwrap();
    let reopened = DB::open_read_only(dir.path()).unwrap();
    assert_eq!(
        reopened.get(b"durable").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    reopened.close().unwrap();
    let reopened = DB::open(DbOptions::default(), dir.path()).unwrap();
    assert_eq!(
        reopened.get(b"durable").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    reopened.close().unwrap();
}

/// A directory at a higher canonical WAL path is not a WAL tail. Treating it
/// as one moves the recoverable-tail boundary past an earlier zero-extended
/// WAL, so that earlier file is blamed as mid-log corruption instead of the
/// successor reporting its own read I/O error.
#[cfg(unix)]
#[test]
fn directory_successor_wal_is_rejected_without_blaming_the_earlier_tail() {
    use std::error::Error as _;
    use std::io;

    let dir = tempfile::tempdir().unwrap();
    let (_, wal_bytes) = crashed_store_with_durable_wal(dir.path());
    let earlier = sorted_wal_paths(dir.path()).pop().unwrap();
    let canonical_earlier = canonical_child(&earlier);
    let mut torn_tail = wal_bytes;
    torn_tail.extend_from_slice(&[0; 7]);
    fs::write(&earlier, &torn_tail).unwrap();
    let current = fs::read_to_string(dir.path().join("CURRENT")).unwrap();
    let manifest = dir.path().join(current.trim());
    let mut manifest_bytes = fs::read(&manifest).unwrap();
    manifest_bytes.extend([0u8, 0u8]);
    fs::write(&manifest, &manifest_bytes).unwrap();

    let successor = dir.path().join("000099.wal");
    let canonical_successor = canonical_child(&successor);
    fs::create_dir(&successor).unwrap();
    fs::write(successor.join("nonempty"), b"not a WAL").unwrap();

    for read_only in [true, false] {
        let result = if read_only {
            DB::open_read_only(dir.path())
        } else {
            DB::open(DbOptions::default(), dir.path())
        };
        let error = result
            .err()
            .expect("a non-regular successor WAL must abort the open");
        assert_eq!(error.kind(), mmdb::ErrorKind::Io);
        let source = error
            .source()
            .and_then(|source| source.downcast_ref::<io::Error>())
            .expect("the directory read failure must retain its I/O source");
        assert_eq!(source.raw_os_error(), Some(libc::EISDIR));
        let detail = error.to_string();
        assert!(
            detail.contains(&canonical_successor.display().to_string()),
            "the failing successor must be named: {detail}"
        );
        assert!(
            !detail.contains(&canonical_earlier.display().to_string()),
            "the earlier recoverable tail must not be blamed: {detail}"
        );
        assert_eq!(
            fs::read(&manifest).unwrap(),
            manifest_bytes,
            "a rejected open must not repair the MANIFEST"
        );
    }

    fs::remove_file(successor.join("nonempty")).unwrap();
    fs::remove_dir(&successor).unwrap();
    let reopened = DB::open(DbOptions::default(), dir.path()).unwrap();
    assert_eq!(
        reopened.get(b"durable").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    reopened.close().unwrap();
}

/// A canonical WAL path that resolves to a character device, FIFO, socket, or
/// other non-regular entry must be rejected from metadata before it is
/// opened. `/dev/null` otherwise opens successfully and returns EOF, which
/// recovery would accept as an empty WAL; a FIFO would block the open.
#[cfg(target_os = "linux")]
#[test]
fn nonregular_wal_is_rejected_before_eof_or_cleanup() {
    use std::error::Error as _;
    use std::io;

    fn reject(error: mmdb::Error, expected: &Path) {
        assert_eq!(error.kind(), mmdb::ErrorKind::Io);
        let source = error
            .source()
            .and_then(|source| source.downcast_ref::<io::Error>())
            .expect("the metadata rejection must retain its I/O source");
        assert_eq!(source.kind(), io::ErrorKind::InvalidData);
        let canonical_expected = canonical_child(expected);
        let detail = error.to_string();
        assert!(
            detail.contains(&canonical_expected.display().to_string()),
            "the non-regular WAL must be named: {detail}"
        );
    }

    // A clean earlier WAL plus a higher-numbered /dev/null symlink.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let (wal_number, wal_bytes) = crashed_store_with_durable_wal(&path);
    let wal = path.join(format!("{wal_number:06}.wal"));
    let successor = path.join("000099.wal");
    std::os::unix::fs::symlink("/dev/null", &successor).unwrap();
    let current = fs::read_to_string(path.join("CURRENT")).unwrap();
    let manifest = path.join(current.trim());
    let manifest_bytes = fs::read(&manifest).unwrap();
    for read_only in [true, false] {
        let result = if read_only {
            DB::open_read_only(&path)
        } else {
            DB::open(make_opts(), &path)
        };
        reject(
            result
                .err()
                .expect("a non-regular successor WAL must abort"),
            &successor,
        );
        assert!(
            fs::symlink_metadata(&successor)
                .unwrap()
                .file_type()
                .is_symlink(),
            "a rejected open must leave the non-regular entry intact"
        );
        assert_eq!(
            fs::read(&manifest).unwrap(),
            manifest_bytes,
            "a rejected open must not repair the MANIFEST"
        );
        assert_eq!(fs::read(&wal).unwrap(), wal_bytes);
    }

    // The same successor beside a zero-extended earlier WAL and a torn
    // MANIFEST tail: the successor's own type must be the reported cause, not
    // a misclassification of the earlier recoverable tail.
    let mut zero_extended = wal_bytes.clone();
    zero_extended.extend_from_slice(&[0; 7]);
    fs::write(&wal, &zero_extended).unwrap();
    let mut torn_manifest = manifest_bytes.clone();
    torn_manifest.extend([0u8, 0u8]);
    fs::write(&manifest, &torn_manifest).unwrap();
    for read_only in [true, false] {
        let result = if read_only {
            DB::open_read_only(&path)
        } else {
            DB::open(make_opts(), &path)
        };
        reject(
            result
                .err()
                .expect("a non-regular successor WAL must abort"),
            &successor,
        );
        assert_eq!(fs::read(&wal).unwrap(), zero_extended);
        assert_eq!(
            fs::read(&manifest).unwrap(),
            torn_manifest,
            "a rejected open must not repair the torn MANIFEST"
        );
    }

    // Removing the non-regular entry restores replay of the earlier WAL.
    fs::remove_file(&successor).unwrap();
    let reopened = DB::open(make_opts(), &path).unwrap();
    assert_eq!(
        reopened.get(b"durable").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    reopened.close().unwrap();

    // A non-regular floor WAL (the MANIFEST log_number itself) takes the same
    // metadata path, so recovery must not open it or remove it.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let (wal_number, wal_bytes) = crashed_store_with_durable_wal(&path);
    let wal = path.join(format!("{wal_number:06}.wal"));
    fs::remove_file(&wal).unwrap();
    std::os::unix::fs::symlink("/dev/null", &wal).unwrap();
    for read_only in [true, false] {
        let result = if read_only {
            DB::open_read_only(&path)
        } else {
            DB::open(make_opts(), &path)
        };
        reject(
            result.err().expect("a non-regular floor WAL must abort"),
            &wal,
        );
        assert!(
            fs::symlink_metadata(&wal).unwrap().file_type().is_symlink(),
            "a rejected open must leave the floor entry intact"
        );
    }
    fs::remove_file(&wal).unwrap();
    fs::write(&wal, &wal_bytes).unwrap();
    let reopened = DB::open(make_opts(), &path).unwrap();
    assert_eq!(
        reopened.get(b"durable").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    reopened.close().unwrap();
}

/// A logical replay failure (duplicate sequence) must name the WAL that failed
/// rather than surfacing a bare frame from the record decoder.
#[test]
fn wal_replay_error_names_the_failing_wal() {
    let dir = tempfile::tempdir().unwrap();
    crashed_store_with_durable_wal(dir.path());
    let successor = dir.path().join("000099.wal");
    let canonical_successor = canonical_child(&successor);
    fs::write(&successor, encode_full_wal_record(1, b"dup", b"x")).unwrap();
    let current = fs::read_to_string(dir.path().join("CURRENT")).unwrap();
    let manifest = dir.path().join(current.trim());
    let manifest_bytes = fs::read(&manifest).unwrap();

    for read_only in [true, false] {
        let result = if read_only {
            DB::open_read_only(dir.path())
        } else {
            DB::open(DbOptions::default(), dir.path())
        };
        let error = result
            .err()
            .expect("a duplicate-sequence successor must abort the open");
        assert_eq!(error.kind(), mmdb::ErrorKind::Corruption);
        let detail = error.to_string();
        assert!(
            detail.contains(&format!("replaying WAL {}", canonical_successor.display())),
            "the failing WAL must be named: {detail}"
        );
        assert!(detail.contains("not strictly greater"), "{detail}");
        assert_eq!(fs::read(&manifest).unwrap(), manifest_bytes);
    }
}

/// A WAL that cannot be opened must report its path and preserve the original
/// I/O kind/source instead of a bare decoder frame.
#[cfg(unix)]
#[test]
fn wal_open_error_names_the_failing_wal() {
    use std::error::Error as _;
    use std::io;
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    crashed_store_with_durable_wal(dir.path());
    let wal = sorted_wal_paths(dir.path()).pop().unwrap();
    let canonical_wal = canonical_child(&wal);
    let original = fs::metadata(&wal).unwrap().permissions();
    let mut unreadable = original.clone();
    unreadable.set_mode(0o000);
    fs::set_permissions(&wal, unreadable).unwrap();
    if fs::File::open(&wal).is_ok() {
        // A privileged process can still read mode-000 files; no portable
        // permission failure can be forced here.
        fs::set_permissions(&wal, original).unwrap();
        return;
    }
    let current = fs::read_to_string(dir.path().join("CURRENT")).unwrap();
    let manifest = dir.path().join(current.trim());
    let manifest_bytes = fs::read(&manifest).unwrap();

    for read_only in [true, false] {
        let result = if read_only {
            DB::open_read_only(dir.path())
        } else {
            DB::open(DbOptions::default(), dir.path())
        };
        let error = result.err().expect("an unreadable WAL must abort the open");
        assert_eq!(error.kind(), mmdb::ErrorKind::Io);
        let source = error
            .source()
            .and_then(|source| source.downcast_ref::<io::Error>())
            .expect("the open failure must retain its I/O source");
        assert_eq!(source.kind(), io::ErrorKind::PermissionDenied);
        let detail = error.to_string();
        assert!(
            detail.contains(&canonical_wal.display().to_string()),
            "the failing WAL must be named: {detail}"
        );
        assert_eq!(fs::read(&manifest).unwrap(), manifest_bytes);
    }

    fs::set_permissions(&wal, original).unwrap();
    let reopened = DB::open_read_only(dir.path()).unwrap();
    assert_eq!(
        reopened.get(b"durable").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    reopened.close().unwrap();
}

/// Open a store from a helper thread and fail the test if recovery blocks.
#[cfg(target_os = "linux")]
fn open_with_deadline(path: &Path, read_only: bool) -> mmdb::Result<DB> {
    use std::sync::mpsc;
    use std::time::Duration;

    let path = path.to_path_buf();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let result = if read_only {
            DB::open_read_only(&path)
        } else {
            DB::open(make_opts(), &path)
        };
        let _ = tx.send(result);
    });
    rx.recv_timeout(Duration::from_secs(10))
        .expect("opening a store with a non-regular sibling must not block")
}

#[cfg(target_os = "linux")]
fn make_fifo(path: &Path) {
    let status = std::process::Command::new("mkfifo")
        .arg(path)
        .status()
        .expect("run mkfifo");
    assert!(status.success(), "mkfifo failed for {}", path.display());
}

#[cfg(target_os = "linux")]
fn assert_fifo(path: &Path) {
    use std::os::unix::fs::FileTypeExt;
    assert!(
        fs::symlink_metadata(path).unwrap().file_type().is_fifo(),
        "{} must remain a FIFO",
        path.display()
    );
}

#[cfg(target_os = "linux")]
fn expect_nonregular_rejection(path: &Path, sibling: &Path, read_only: bool) {
    let error = open_with_deadline(path, read_only)
        .err()
        .expect("a non-regular store file must abort the open");
    assert_eq!(error.kind(), mmdb::ErrorKind::Io);
    let canonical_sibling = canonical_child(sibling);
    let detail = error.to_string();
    assert!(
        detail.contains(&canonical_sibling.display().to_string()),
        "the failing path must be named: {detail}"
    );
}

/// A FIFO at `CURRENT` would block `fs::read` until a writer appears. The
/// opener must reject the non-regular marker from metadata in both modes,
/// keep every store byte intact, and recover after the regular file returns.
#[cfg(target_os = "linux")]
#[test]
fn nonregular_current_is_rejected_before_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    {
        let db = DB::open(make_opts(), &path).unwrap();
        db.put(b"intact", b"value").unwrap();
        db.close().unwrap();
    }
    let current = path.join("CURRENT");
    let manifest_name = fs::read_to_string(&current).unwrap();
    let manifest = path.join(manifest_name.trim());
    let manifest_bytes = fs::read(&manifest).unwrap();
    fs::remove_file(&current).unwrap();
    make_fifo(&current);

    for read_only in [true, false] {
        expect_nonregular_rejection(&path, &current, read_only);
        assert_fifo(&current);
        assert_eq!(
            fs::read(&manifest).unwrap(),
            manifest_bytes,
            "a rejected open must not repair the MANIFEST"
        );
    }

    fs::remove_file(&current).unwrap();
    fs::write(&current, manifest_name.as_bytes()).unwrap();
    let reopened = DB::open(make_opts(), &path).unwrap();
    assert_eq!(
        reopened.get(b"intact").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    reopened.close().unwrap();
}

/// A FIFO at the `CURRENT`-referenced MANIFEST path would block replay. Both
/// modes must reject it from metadata before `WalReader::new` opens it.
#[cfg(target_os = "linux")]
#[test]
fn nonregular_manifest_is_rejected_before_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    {
        let db = DB::open(make_opts(), &path).unwrap();
        db.put(b"intact", b"value").unwrap();
        db.close().unwrap();
    }
    let current = path.join("CURRENT");
    let current_bytes = fs::read(&current).unwrap();
    let manifest = path.join(
        std::str::from_utf8(&current_bytes)
            .unwrap()
            .trim_end_matches(['\r', '\n']),
    );
    let manifest_bytes = fs::read(&manifest).unwrap();
    fs::remove_file(&manifest).unwrap();
    make_fifo(&manifest);

    for read_only in [true, false] {
        expect_nonregular_rejection(&path, &manifest, read_only);
        assert_fifo(&manifest);
        assert_eq!(fs::read(&current).unwrap(), current_bytes);
    }

    fs::remove_file(&manifest).unwrap();
    fs::write(&manifest, &manifest_bytes).unwrap();
    let read_only = DB::open_read_only(&path).unwrap();
    assert_eq!(
        read_only.get(b"intact").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    read_only.close().unwrap();
    let reopened = DB::open(make_opts(), &path).unwrap();
    assert_eq!(
        reopened.get(b"intact").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    reopened.close().unwrap();
}

/// An interrupted create can leave `MANIFEST-000001` without `CURRENT`. A
/// FIFO there must not block the writable retry, and a read-only open must
/// still fail promptly on the missing marker without touching the FIFO.
#[cfg(target_os = "linux")]
#[test]
fn nonregular_uncommitted_manifest_is_rejected_before_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let manifest = path.join("MANIFEST-000001");
    make_fifo(&manifest);

    let error = open_with_deadline(&path, true)
        .err()
        .expect("a read-only open without CURRENT must abort");
    assert_eq!(error.kind(), mmdb::ErrorKind::InvalidArgument);
    assert!(error.to_string().contains("DB does not exist"));
    assert_fifo(&manifest);

    expect_nonregular_rejection(&path, &manifest, false);
    assert_fifo(&manifest);

    fs::remove_file(&manifest).unwrap();
    let reopened = DB::open(make_opts(), &path).unwrap();
    reopened.put(b"created", b"value").unwrap();
    reopened.close().unwrap();
    let read_only = DB::open_read_only(&path).unwrap();
    assert_eq!(
        read_only.get(b"created").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    read_only.close().unwrap();
}

/// A FIFO at a live SST path would block `TableReader::open_with_all` while
/// recovery validates the MANIFEST file set. Both modes must reject it.
#[cfg(target_os = "linux")]
#[test]
fn nonregular_live_sst_is_rejected_before_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    {
        let db = DB::open(make_opts(), &path).unwrap();
        db.put(b"intact", b"value").unwrap();
        db.flush().unwrap();
        db.close().unwrap();
    }
    let current = path.join("CURRENT");
    let current_bytes = fs::read(&current).unwrap();
    let manifest = path.join(
        std::str::from_utf8(&current_bytes)
            .unwrap()
            .trim_end_matches(['\r', '\n']),
    );
    let manifest_bytes = fs::read(&manifest).unwrap();
    let sst = fs::read_dir(&path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|candidate| candidate.extension().is_some_and(|ext| ext == "sst"))
        .expect("flush must install one live SST");
    let sst_bytes = fs::read(&sst).unwrap();
    fs::remove_file(&sst).unwrap();
    make_fifo(&sst);

    for read_only in [true, false] {
        expect_nonregular_rejection(&path, &sst, read_only);
        assert_fifo(&sst);
        assert_eq!(fs::read(&current).unwrap(), current_bytes);
        assert_eq!(fs::read(&manifest).unwrap(), manifest_bytes);
    }

    fs::remove_file(&sst).unwrap();
    fs::write(&sst, &sst_bytes).unwrap();
    let read_only = DB::open_read_only(&path).unwrap();
    assert_eq!(
        read_only.get(b"intact").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    read_only.close().unwrap();
    let reopened = DB::open(make_opts(), &path).unwrap();
    assert_eq!(
        reopened.get(b"intact").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    reopened.close().unwrap();
}

/// An interrupted initial publication can leave `CURRENT.tmp.1` behind. A
/// FIFO there must be rejected before `create_with_cache` rewrites
/// MANIFEST-000001, so a rejected open leaves no new MANIFEST and cannot
/// block in `File::create`. A stale regular temp stays retryable.
#[cfg(target_os = "linux")]
#[test]
fn nonregular_retryable_current_tmp_is_rejected_before_manifest_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let tmp = path.join("CURRENT.tmp.1");
    let manifest = path.join("MANIFEST-000001");

    make_fifo(&tmp);
    expect_nonregular_rejection(&path, &tmp, false);
    assert_fifo(&tmp);
    assert!(
        !manifest.exists(),
        "rejection must precede the MANIFEST rewrite"
    );

    fs::remove_file(&tmp).unwrap();
    fs::write(&tmp, b"MANIFEST-000001\n").unwrap();
    let db = DB::open(make_opts(), &path).expect("a stale regular CURRENT.tmp.1 remains retryable");
    db.put(b"created", b"value").unwrap();
    db.close().unwrap();
    assert!(!tmp.exists(), "publication renames the retryable temp");
    assert!(manifest.is_file());
}

/// A directory at the retryable initial temp path is also non-regular. It
/// must fail with `Io` before the MANIFEST is rewritten, not with a later
/// `EISDIR` from `File::create`.
#[cfg(target_os = "linux")]
#[test]
fn directory_retryable_current_tmp_is_rejected_before_manifest_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let tmp = path.join("CURRENT.tmp.1");
    fs::create_dir(&tmp).unwrap();

    expect_nonregular_rejection(&path, &tmp, false);
    assert!(tmp.is_dir());
    assert!(!path.join("MANIFEST-000001").exists());

    fs::remove_dir(&tmp).unwrap();
    let db = DB::open(make_opts(), &path).unwrap();
    db.close().unwrap();
}

/// A symlink at the retryable temp is not a regular directory entry:
/// `File::create` follows it and could truncate or create the link target.
/// Both a live and a dangling target must be rejected before the MANIFEST is
/// created, leaving the target untouched.
#[cfg(unix)]
#[test]
fn symlink_retryable_current_tmp_is_rejected_before_manifest_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let tmp = path.join("CURRENT.tmp.1");
    let canonical_tmp = canonical_child(&tmp);
    let target = path.join("target");
    let missing = path.join("missing-target");
    fs::write(&target, b"keep").unwrap();
    std::os::unix::fs::symlink("target", &tmp).unwrap();

    let error = DB::open(make_opts(), &path)
        .err()
        .expect("a symlink temp with a live target must abort the open");
    assert_eq!(error.kind(), mmdb::ErrorKind::Io);
    assert!(
        error
            .to_string()
            .contains(&canonical_tmp.display().to_string()),
        "the failing temp path must be named: {error}"
    );
    assert_eq!(fs::read(&target).unwrap(), b"keep");
    assert!(!path.join("MANIFEST-000001").exists());

    fs::remove_file(&tmp).unwrap();
    fs::remove_file(&target).unwrap();
    std::os::unix::fs::symlink("missing-target", &tmp).unwrap();
    let error = DB::open(make_opts(), &path)
        .err()
        .expect("a dangling symlink temp must not be treated as absent");
    assert_eq!(error.kind(), mmdb::ErrorKind::Io);
    assert!(
        error
            .to_string()
            .contains(&canonical_tmp.display().to_string()),
        "the failing temp path must be named: {error}"
    );
    assert!(
        !missing.exists(),
        "creating through the symlink must not create its target"
    );
    assert!(!path.join("MANIFEST-000001").exists());

    fs::remove_file(&tmp).unwrap();
    let db = DB::open(make_opts(), &path).unwrap();
    db.close().unwrap();
}

/// An interrupted initial publication can leave `MANIFEST-000001` behind.
/// `File::create` follows a symlink there, so a retry must reject the entry
/// itself before rewriting the MANIFEST. A live or dangling target must stay
/// untouched and `CURRENT` must remain unpublished.
#[cfg(unix)]
#[test]
fn symlink_uncommitted_manifest_is_rejected_before_manifest_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let manifest = path.join("MANIFEST-000001");
    let canonical_manifest = canonical_child(&manifest);
    let current = path.join("CURRENT");
    let target = path.join("target");
    let missing = path.join("missing-target");

    fs::write(&target, b"").unwrap();
    std::os::unix::fs::symlink("target", &manifest).unwrap();
    let error = DB::open(make_opts(), &path)
        .err()
        .expect("a manifest symlink with a live target must abort the open");
    assert_eq!(error.kind(), mmdb::ErrorKind::Io);
    assert!(
        error
            .to_string()
            .contains(&canonical_manifest.display().to_string()),
        "the failing manifest path must be named: {error}"
    );
    assert!(
        fs::read(&target).unwrap().is_empty(),
        "creating through the symlink must not write its target"
    );
    assert!(
        !current.exists(),
        "the rejected open must not publish CURRENT"
    );

    fs::remove_file(&manifest).unwrap();
    fs::remove_file(&target).unwrap();
    std::os::unix::fs::symlink("missing-target", &manifest).unwrap();
    let error = DB::open(make_opts(), &path)
        .err()
        .expect("a dangling manifest symlink must not be treated as absent");
    assert_eq!(error.kind(), mmdb::ErrorKind::Io);
    assert!(
        error
            .to_string()
            .contains(&canonical_manifest.display().to_string()),
        "the failing manifest path must be named: {error}"
    );
    assert!(
        !missing.exists(),
        "creating through the symlink must not create its target"
    );
    assert!(
        !current.exists(),
        "the rejected open must not publish CURRENT"
    );

    fs::remove_file(&manifest).unwrap();
    let db = DB::open(make_opts(), &path).unwrap();
    db.close().unwrap();
    assert!(current.is_file());
}

/// A canonical WAL symlinked to a FIFO is not a valid tail. The zero-log
/// guard must reject it from followed metadata with `Io` naming the WAL, not
/// report a pathless `Corruption` from the symlink length.
#[cfg(target_os = "linux")]
#[test]
fn zero_log_store_rejects_canonical_wal_symlink_to_fifo() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    create_log_number_zero_store(&path);
    let manifest = path.join("MANIFEST-000001");
    let manifest_bytes = fs::read(&manifest).unwrap();
    let fifo = path.join("fifo");
    make_fifo(&fifo);
    let wal = path.join("000099.wal");
    let canonical_wal = canonical_child(&wal);
    std::os::unix::fs::symlink("fifo", &wal).unwrap();

    for read_only in [true, false] {
        let error = open_with_deadline(&path, read_only)
            .err()
            .expect("a canonical WAL symlink to a FIFO must abort the open");
        assert_eq!(error.kind(), mmdb::ErrorKind::Io);
        assert!(
            error
                .to_string()
                .contains(&canonical_wal.display().to_string()),
            "the failing WAL path must be named: {error}"
        );
        assert_fifo(&fifo);
        assert!(
            fs::symlink_metadata(&wal).unwrap().file_type().is_symlink(),
            "the canonical WAL symlink must survive the rejected open"
        );
        assert_eq!(
            fs::read(&manifest).unwrap(),
            manifest_bytes,
            "the rejected open must not repair the MANIFEST"
        );
    }

    fs::remove_file(&wal).unwrap();
    fs::remove_file(&fifo).unwrap();
    let db = DB::open_read_only(&path).unwrap();
    assert_eq!(db.get(b"absent").unwrap(), None);
    db.close().unwrap();
}

/// Canonical WAL directories are not non-regular files: they are left for
/// replay, which reports `EISDIR` naming the WAL. Filesystem-dependent
/// directory sizes must not turn that into a "non-empty WAL" corruption.
#[test]
fn zero_log_store_reports_canonical_wal_directory_at_replay() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    create_log_number_zero_store(&path);
    let manifest = path.join("MANIFEST-000001");
    let manifest_bytes = fs::read(&manifest).unwrap();
    let wal = path.join("000007.wal");
    let canonical_wal = canonical_child(&wal);
    fs::create_dir(&wal).unwrap();

    for read_only in [true, false] {
        let error = if read_only {
            DB::open_read_only(&path)
        } else {
            DB::open(make_opts(), &path)
        }
        .err()
        .expect("a canonical WAL directory must fail closed");
        assert_eq!(
            error.kind(),
            mmdb::ErrorKind::Io,
            "directory must reach the replay open: {error}"
        );
        assert!(
            error
                .to_string()
                .contains(&canonical_wal.display().to_string()),
            "the failing WAL path must be named: {error}"
        );
        assert_eq!(fs::read(&manifest).unwrap(), manifest_bytes);
    }
}

/// A self-referential `CURRENT` symlink makes `try_exists` fail with ELOOP.
/// Both open modes must identify the `CURRENT` pathname instead of returning
/// a pathless error.
#[cfg(unix)]
#[test]
fn current_symlink_loop_names_current_in_both_open_modes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let current = path.join("CURRENT");
    std::os::unix::fs::symlink("CURRENT", &current).unwrap();

    for read_only in [true, false] {
        let error = if read_only {
            DB::open_read_only(&path)
        } else {
            DB::open(make_opts(), &path)
        }
        .err()
        .expect("a CURRENT symlink loop must abort the open");
        assert_eq!(error.kind(), mmdb::ErrorKind::Io);
        // The preflight CURRENT check runs before directory canonicalization,
        // so it reports the caller's path rather than a canonicalized child.
        assert!(
            error.to_string().contains(&current.display().to_string()),
            "the failing CURRENT path must be named: {error}"
        );
    }

    fs::remove_file(&current).unwrap();
    let db = DB::open(make_opts(), &path).unwrap();
    db.close().unwrap();
}

/// A FIFO at `LOCK` would block a read-only opener in `OpenOptions::open`
/// (and must not be mistaken for a writable lock either). Rejection must
/// leave the FIFO for the caller to repair and allow a later uncontended open.
#[cfg(target_os = "linux")]
#[test]
fn nonregular_lock_is_rejected_before_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    {
        let db = DB::open(make_opts(), &path).unwrap();
        db.put(b"intact", b"value").unwrap();
        db.close().unwrap();
    }
    let lock = path.join("LOCK");
    assert!(lock.is_file());
    fs::remove_file(&lock).unwrap();
    make_fifo(&lock);

    for read_only in [true, false] {
        expect_nonregular_rejection(&path, &lock, read_only);
        assert_fifo(&lock);
    }

    fs::remove_file(&lock).unwrap();
    let read_only = DB::open_read_only(&path).unwrap();
    assert_eq!(
        read_only.get(b"intact").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    read_only.close().unwrap();
    let reopened = DB::open(make_opts(), &path).unwrap();
    assert_eq!(
        reopened.get(b"intact").unwrap().as_deref(),
        Some(&b"value"[..])
    );
    reopened.close().unwrap();
}

fn dir_is_case_insensitive(dir: &Path) -> bool {
    let upper = dir.join(".CASE_PROBE_MMDB");
    fs::write(&upper, b"x").unwrap();
    let insensitive = dir.join(".case_probe_mmdb").exists();
    let _ = fs::remove_file(&upper);
    insensitive
}

/// On a case-insensitive, case-preserving filesystem, foreign upper-case
/// aliases such as `000002.WAL` or `000003.SST` must never be truncated or
/// unlinked by exclusive numbered-file creation, and a synced write must
/// survive interruption and reopen in both modes.
#[test]
fn case_insensitive_store_file_aliases_are_skipped_without_data_loss() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let foreign_wal = path.join("000002.WAL");
    let foreign_sst = path.join("000003.SST");
    fs::write(&foreign_wal, b"foreign-wal").unwrap();
    fs::write(&foreign_sst, b"foreign-sst").unwrap();

    {
        let db = DB::open(make_opts(), &path).unwrap();
        db.put_with_options(
            &WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            b"synced",
            b"row",
        )
        .unwrap();
        db.simulate_crash();
    }

    assert_eq!(
        fs::read(&foreign_wal).unwrap(),
        b"foreign-wal",
        "creating the first WAL must not truncate a case-aliased foreign file"
    );

    {
        let ro = DB::open_read_only(&path).unwrap();
        assert_eq!(ro.get(b"synced").unwrap().as_deref(), Some(&b"row"[..]));
        ro.close().unwrap();
    }

    {
        let db = DB::open(make_opts(), &path).unwrap();
        assert_eq!(db.get(b"synced").unwrap().as_deref(), Some(&b"row"[..]));
        db.flush().unwrap();
        db.compact().unwrap();
        db.close().unwrap();
    }

    assert_eq!(fs::read(&foreign_wal).unwrap(), b"foreign-wal");
    assert_eq!(
        fs::read(&foreign_sst).unwrap(),
        b"foreign-sst",
        "creating an SST must not truncate or unlink a case-aliased foreign file"
    );

    let reopened = DB::open(make_opts(), &path).unwrap();
    assert_eq!(
        reopened.get(b"synced").unwrap().as_deref(),
        Some(&b"row"[..])
    );
    reopened.close().unwrap();
}

/// If a store's MANIFEST floor WAL exists only under a non-canonical case
/// spelling (for example `000002.WAL`), recovery must fail closed with
/// `Corruption` instead of silently skipping replay, repairing a torn
/// MANIFEST tail, or advancing `log_number`.
#[test]
fn noncanonical_case_floor_wal_fails_closed_before_manifest_repair() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let (wal_num, _) = crashed_store_with_durable_wal(&path);
    let canonical = path.join(format!("{wal_num:06}.wal"));
    let uppercase = path.join(format!("{wal_num:06}.WAL"));
    let tmp = path.join("rename-wal.tmp");
    fs::rename(&canonical, &tmp).unwrap();
    fs::rename(&tmp, &uppercase).unwrap();

    // Append a zero-padded torn byte to MANIFEST-000001 so a mistaken repair
    // would observably truncate it.
    let manifest = path.join("MANIFEST-000001");
    let mut manifest_bytes = fs::read(&manifest).unwrap();
    manifest_bytes.push(0);
    fs::write(&manifest, &manifest_bytes).unwrap();

    for read_only in [true, false] {
        let err = if read_only {
            DB::open_read_only(&path)
        } else {
            DB::open(make_opts(), &path)
        }
        .err()
        .expect("missing canonical floor WAL must fail closed");
        assert_eq!(err.kind(), mmdb::ErrorKind::Corruption);
        assert!(
            err.to_string()
                .contains(&format!("MANIFEST references missing WAL {wal_num:06}.wal")),
            "unexpected error: {err}"
        );
        assert_eq!(
            fs::read(&manifest).unwrap(),
            manifest_bytes,
            "failing on a non-canonical floor WAL must not repair MANIFEST"
        );
    }

    // Confirm on case-insensitive volumes that `canonical.try_exists()` was
    // true via the alias yet recovery still rejected it.
    if dir_is_case_insensitive(&path) {
        assert!(canonical.try_exists().unwrap());
    }
}
