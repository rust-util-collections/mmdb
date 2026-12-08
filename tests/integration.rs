//! Integration tests exercising the full DB API.

use std::sync::Arc;
use std::thread;

use mmdb::{DB, DbOptions, ErrorKind, ReadOptions, WriteBatch, WriteOptions};

fn make_db(dir: &std::path::Path) -> DB {
    DB::open(DbOptions::default().with_create_if_missing(true), dir).unwrap()
}

#[test]
fn test_large_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    let large_value = vec![0xAB_u8; 1024 * 1024]; // 1 MB
    db.put(b"large_key", &large_value).unwrap();

    let retrieved = db.get(b"large_key").unwrap().unwrap();
    assert_eq!(retrieved.len(), large_value.len());
    assert_eq!(retrieved, large_value);
}

#[test]
fn test_empty_key_and_value() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    // Empty value with non-empty key, and non-empty value with empty key
    db.put(b"key", b"").unwrap();
    db.put(b"", b"empty_key_val").unwrap();
    assert_eq!(db.get(b"key").unwrap(), Some(vec![]));
    assert_eq!(db.get(b"").unwrap(), Some(b"empty_key_val".to_vec()));
}

#[test]
fn test_binary_keys_and_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    let binary_key = vec![0, 1, 2, 255, 254, 253];
    let binary_value = vec![128, 0, 0, 1, 128, 255];

    db.put(&binary_key, &binary_value).unwrap();
    assert_eq!(db.get(&binary_key).unwrap(), Some(binary_value));
}

#[test]
fn test_sequential_write_read_1000() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    // Write 1000 entries
    for i in 0..1000 {
        let key = format!("{:08}", i);
        let val = format!("value_{}", i);
        db.put(key.as_bytes(), val.as_bytes()).unwrap();
    }

    // Read all back
    for i in 0..1000 {
        let key = format!("{:08}", i);
        let val = format!("value_{}", i);
        assert_eq!(db.get(key.as_bytes()).unwrap(), Some(val.into_bytes()));
    }
}

#[test]
fn test_overwrite_pattern() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    // Write, overwrite, delete, re-write
    db.put(b"key", b"v1").unwrap();
    assert_eq!(db.get(b"key").unwrap(), Some(b"v1".to_vec()));

    db.put(b"key", b"v2").unwrap();
    assert_eq!(db.get(b"key").unwrap(), Some(b"v2".to_vec()));

    db.delete(b"key").unwrap();
    assert_eq!(db.get(b"key").unwrap(), None);

    db.put(b"key", b"v3").unwrap();
    assert_eq!(db.get(b"key").unwrap(), Some(b"v3".to_vec()));
}

#[test]
fn bounded_scans_skip_blocks_ending_at_a_shortened_separator() {
    for key_len in [3, 70_000] {
        let dir = tempfile::tempdir().unwrap();
        let options = DbOptions::default()
            .with_block_size(1)
            .with_bloom_bits_per_key(0)
            .with_block_cache_capacity(0);
        let db = DB::open(options, dir.path()).unwrap();
        let mut last_key = b"ca1".to_vec();
        // The longer key puts the second block in a separate index leaf.
        last_key.resize(key_len, b'x');
        db.ingest_sorted([(b"aa9".as_slice(), b"1"), (&last_key, b"2")])
            .unwrap();
        let misses = || {
            db.get_property("stats.block_cache_misses")
                .unwrap()
                .parse::<u64>()
                .unwrap()
        };
        // The first block ends strictly before its shortened separator "b".
        for lower in [last_key.as_slice(), b"b"] {
            for reverse in [false, true] {
                let before = misses();
                let mut scan = db
                    .iter_with_range(&ReadOptions::default(), Some(lower), None)
                    .unwrap();
                if reverse {
                    assert_eq!(
                        scan.step_prev().unwrap(),
                        Some((last_key.as_slice(), b"2".as_slice()))
                    );
                    assert!(scan.step_prev().unwrap().is_none());
                } else {
                    assert_eq!(
                        scan.step_next().unwrap(),
                        Some((last_key.as_slice(), b"2".as_slice()))
                    );
                    assert!(scan.step_next().unwrap().is_none());
                }
                assert_eq!(
                    misses() - before,
                    2,
                    "one index leaf and one data block, reverse={reverse}, key_len={key_len}"
                );
            }
        }
    }
}

#[test]
fn test_snapshot_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2").unwrap();

    let snap1 = db.snapshot();

    db.put(b"a", b"10").unwrap();
    db.delete(b"b").unwrap();
    db.put(b"c", b"3").unwrap();

    let snap2 = db.snapshot();

    db.put(b"a", b"100").unwrap();

    // snap1: a=1, b=2
    let r1 = ReadOptions::default().with_snapshot(&snap1);
    assert_eq!(db.get_with_options(&r1, b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(db.get_with_options(&r1, b"b").unwrap(), Some(b"2".to_vec()));
    assert_eq!(db.get_with_options(&r1, b"c").unwrap(), None);

    // snap2: a=10, b=deleted, c=3
    let r2 = ReadOptions::default().with_snapshot(&snap2);
    assert_eq!(
        db.get_with_options(&r2, b"a").unwrap(),
        Some(b"10".to_vec())
    );
    assert_eq!(db.get_with_options(&r2, b"b").unwrap(), None);
    assert_eq!(db.get_with_options(&r2, b"c").unwrap(), Some(b"3".to_vec()));

    // Current: a=100
    assert_eq!(db.get(b"a").unwrap(), Some(b"100".to_vec()));
}

#[test]
fn test_concurrent_stress() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(make_db(dir.path()));

    let num_threads = 4;
    let ops_per_thread = 50;

    let mut handles = vec![];

    for t in 0..num_threads {
        let db = db.clone();
        handles.push(thread::spawn(move || {
            for i in 0..ops_per_thread {
                let key = format!("t{}_{:06}", t, i);
                let val = format!("v{}_{}", t, i);
                db.put(key.as_bytes(), val.as_bytes()).unwrap();
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    // Verify
    for t in 0..num_threads {
        for i in 0..ops_per_thread {
            let key = format!("t{}_{:06}", t, i);
            let val = format!("v{}_{}", t, i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "missing key: {}",
                key
            );
        }
    }
}

#[test]
fn test_flush_compact_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();

    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(1024)
        .with_l0_compaction_trigger(3);

    // Write, flush, compact
    {
        let db = DB::open(opts.clone(), &path).unwrap();
        for i in 0..200 {
            let key = format!("key_{:06}", i);
            let val = format!("val_{:040}", i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }
        db.flush().unwrap();
        db.compact().unwrap();
        db.close().unwrap();
    }

    // Reopen and verify
    {
        let db = DB::open(opts, &path).unwrap();
        for i in 0..200 {
            let key = format!("key_{:06}", i);
            let val = format!("val_{:040}", i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "key {} missing after compact+reopen",
                i
            );
        }
    }
}

#[test]
fn test_iterator_with_flush_and_compact() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(1024);
    let db = DB::open(opts, dir.path()).unwrap();

    // Write data across multiple flushes
    for round in 0..3 {
        for i in 0..20 {
            let key = format!("key_{:04}", round * 20 + i);
            let val = format!("val_{}", round * 20 + i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }
        db.flush().unwrap();
    }

    db.compact().unwrap();

    // Iterator should see all entries in order
    let entries: Vec<_> = db.iter().unwrap().collect();
    assert_eq!(entries.len(), 60);

    // Verify order
    for i in 1..entries.len() {
        assert!(
            entries[i].0 > entries[i - 1].0,
            "iterator not sorted at position {}",
            i
        );
    }
}

#[test]
fn test_delete_then_compact() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(512)
        .with_num_levels(2);
    let db = DB::open(opts, dir.path()).unwrap();

    // Write
    for i in 0..30 {
        let key = format!("key_{:04}", i);
        db.put(key.as_bytes(), b"alive").unwrap();
    }
    db.flush().unwrap();

    // Delete half
    for i in 0..15 {
        let key = format!("key_{:04}", i);
        db.delete(key.as_bytes()).unwrap();
    }
    db.flush().unwrap();

    // Compact should garbage collect
    db.compact().unwrap();

    // Verify
    for i in 0..15 {
        let key = format!("key_{:04}", i);
        assert_eq!(
            db.get(key.as_bytes()).unwrap(),
            None,
            "key {} should be deleted",
            i
        );
    }
    for i in 15..30 {
        let key = format!("key_{:04}", i);
        assert_eq!(
            db.get(key.as_bytes()).unwrap(),
            Some(b"alive".to_vec()),
            "key {} should exist",
            i
        );
    }

    // Iterator should only show surviving keys
    let entries: Vec<_> = db.iter().unwrap().collect();
    assert_eq!(entries.len(), 15);
}

// ---------------------------------------------------------------------------
// New integration tests
// ---------------------------------------------------------------------------

#[test]
fn test_large_scale_write_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(64 * 1024)
        // 64 KB — forces many flushes
        .with_l0_compaction_trigger(4);

    // Phase 1: write 5K keys, then close
    {
        let db = DB::open(opts.clone(), &path).unwrap();
        for i in 0..5_000u64 {
            let key = format!("k{:08}", i);
            let val = format!("v{:08}", i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }
        db.close().unwrap();
    }

    // Phase 2: reopen and verify every key
    {
        let db = DB::open(opts, &path).unwrap();
        for i in 0..5_000u64 {
            let key = format!("k{:08}", i);
            let val = format!("v{:08}", i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "key {} missing after reopen",
                key
            );
        }
    }
}

#[test]
fn test_mixed_put_delete_range() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    // Write keys key_0000 .. key_0099
    for i in 0..100 {
        let key = format!("key_{:04}", i);
        let val = format!("val_{:04}", i);
        db.put(key.as_bytes(), val.as_bytes()).unwrap();
    }
    db.flush().unwrap();

    // Delete range [key_0020, key_0050) — removes keys 20..49
    db.delete_range(b"key_0020", b"key_0050").unwrap();
    db.flush().unwrap();

    // Range tombstones are applied through the iterator path in this engine.
    // Verify via iterator that keys in the deleted range are gone.
    let entries: Vec<(Vec<u8>, Vec<u8>)> = db.iter().unwrap().collect();
    let keys: Vec<String> = entries
        .iter()
        .map(|(k, _)| String::from_utf8(k.clone()).unwrap())
        .collect();

    // Keys 20..49 should not appear in the iterator
    for i in 20..50 {
        let key = format!("key_{:04}", i);
        assert!(
            !keys.contains(&key),
            "key {} should have been range-deleted (iterator)",
            key
        );
    }

    // Keys outside the range should survive
    for i in (0..20).chain(50..100) {
        let key = format!("key_{:04}", i);
        assert!(
            keys.contains(&key),
            "key {} should still exist in iterator",
            key
        );
    }

    // Total count: 100 original - 30 deleted = 70
    assert_eq!(entries.len(), 70, "expected 70 surviving keys in iterator");
}

#[test]
fn test_snapshot_across_flush() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(64 * 1024);
    let db = DB::open(opts, dir.path()).unwrap();

    // Write initial data
    db.put(b"alpha", b"1").unwrap();
    db.put(b"beta", b"2").unwrap();

    // Take snapshot before flush
    let snap = db.snapshot();
    assert_eq!(
        db.get_property("stats.flushes_completed").as_deref(),
        Some("0")
    );

    // Flush to SST
    db.flush().unwrap();

    // Write more data (after flush)
    db.put(b"alpha", b"10").unwrap();
    db.put(b"gamma", b"3").unwrap();

    // Snapshot should still see pre-flush values
    let r = ReadOptions::default().with_snapshot(&snap);
    assert_eq!(
        db.get_with_options(&r, b"alpha").unwrap(),
        Some(b"1".to_vec())
    );
    assert_eq!(
        db.get_with_options(&r, b"beta").unwrap(),
        Some(b"2".to_vec())
    );
    assert_eq!(db.get_with_options(&r, b"gamma").unwrap(), None);

    // Current view should see new values
    assert_eq!(db.get(b"alpha").unwrap(), Some(b"10".to_vec()));
    assert_eq!(db.get(b"gamma").unwrap(), Some(b"3".to_vec()));
}

#[test]
fn test_multi_snapshot_coexistence() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    // Phase 1
    db.put(b"x", b"v1").unwrap();
    let snap1 = db.snapshot();

    // Phase 2
    db.put(b"x", b"v2").unwrap();
    db.put(b"y", b"v2").unwrap();
    let snap2 = db.snapshot();

    // Phase 3
    db.put(b"x", b"v3").unwrap();
    db.delete(b"y").unwrap();
    db.put(b"z", b"v3").unwrap();
    let snap3 = db.snapshot();

    // Phase 4 — final mutation
    db.put(b"x", b"v4").unwrap();

    let r1 = ReadOptions::default().with_snapshot(&snap1);
    let r2 = ReadOptions::default().with_snapshot(&snap2);
    let r3 = ReadOptions::default().with_snapshot(&snap3);

    // snap1: x=v1, y absent, z absent
    assert_eq!(
        db.get_with_options(&r1, b"x").unwrap(),
        Some(b"v1".to_vec())
    );
    assert_eq!(db.get_with_options(&r1, b"y").unwrap(), None);
    assert_eq!(db.get_with_options(&r1, b"z").unwrap(), None);

    // snap2: x=v2, y=v2, z absent
    assert_eq!(
        db.get_with_options(&r2, b"x").unwrap(),
        Some(b"v2".to_vec())
    );
    assert_eq!(
        db.get_with_options(&r2, b"y").unwrap(),
        Some(b"v2".to_vec())
    );
    assert_eq!(db.get_with_options(&r2, b"z").unwrap(), None);

    // snap3: x=v3, y deleted, z=v3
    assert_eq!(
        db.get_with_options(&r3, b"x").unwrap(),
        Some(b"v3".to_vec())
    );
    assert_eq!(db.get_with_options(&r3, b"y").unwrap(), None);
    assert_eq!(
        db.get_with_options(&r3, b"z").unwrap(),
        Some(b"v3".to_vec())
    );

    // Current: x=v4
    assert_eq!(db.get(b"x").unwrap(), Some(b"v4".to_vec()));
}

#[test]
fn test_snapshot_before_compaction_and_current_after() {
    // Verifies that:
    // 1. Snapshots work correctly before compaction
    // 2. Active snapshots retain their original values through compaction
    // 3. Current view shows latest values after compaction
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(512)
        .with_l0_compaction_trigger(2)
        .with_num_levels(3);
    let db = DB::open(opts, dir.path()).unwrap();

    // Write data and take snapshot
    for i in 0..50 {
        let key = format!("key_{:04}", i);
        db.put(key.as_bytes(), b"original").unwrap();
    }
    db.flush().unwrap();
    let snap = db.snapshot();

    // Verify snapshot works before compaction
    let r = ReadOptions::default().with_snapshot(&snap);
    for i in 0..50 {
        let key = format!("key_{:04}", i);
        assert_eq!(
            db.get_with_options(&r, key.as_bytes()).unwrap(),
            Some(b"original".to_vec()),
            "key {} should be 'original' in snapshot before compaction",
            key
        );
    }

    // Overwrite all keys
    for i in 0..50 {
        let key = format!("key_{:04}", i);
        db.put(key.as_bytes(), b"updated").unwrap();
    }
    db.flush().unwrap();

    // Compact
    db.compact().unwrap();

    // The active snapshot must retain the original values after compaction.
    for i in 0..50 {
        let key = format!("key_{:04}", i);
        assert_eq!(
            db.get_with_options(&r, key.as_bytes()).unwrap(),
            Some(b"original".to_vec()),
            "key {} should remain 'original' in the snapshot after compaction",
            key
        );
    }

    // Current view should see updated values after compaction
    for i in 0..50 {
        let key = format!("key_{:04}", i);
        assert_eq!(
            db.get(key.as_bytes()).unwrap(),
            Some(b"updated".to_vec()),
            "key {} should be 'updated' in current view after compaction",
            key
        );
    }

    // Iterator should also see updated values
    let entries: Vec<_> = db.iter().unwrap().collect();
    assert_eq!(entries.len(), 50, "expected 50 keys after compaction");
    for (k, v) in &entries {
        assert_eq!(v.as_slice(), b"updated", "key {:?} should be 'updated'", k);
    }
}

#[test]
fn test_concurrent_high_pressure() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(32 * 1024)
        .with_l0_compaction_trigger(4);
    let db = Arc::new(DB::open(opts, dir.path()).unwrap());

    let writer_threads = 4;
    let ops_per_writer = 500;
    let reader_threads = 2;

    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));

    // Spawn writers
    let mut handles = Vec::new();
    for t in 0..writer_threads {
        let db = db.clone();
        handles.push(thread::spawn(move || {
            for i in 0..ops_per_writer {
                let key = format!("w{}_{:06}", t, i);
                let val = format!("val{}_{}", t, i);
                db.put(key.as_bytes(), val.as_bytes()).unwrap();
            }
        }));
    }

    // Spawn readers that continuously read random keys
    for _ in 0..reader_threads {
        let db = db.clone();
        let done = done.clone();
        handles.push(thread::spawn(move || {
            let mut reads = 0u64;
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                // Read a few known-pattern keys — result may or may not exist yet
                let key = format!("w0_{:06}", reads % ops_per_writer as u64);
                db.get(key.as_bytes()).unwrap();
                reads += 1;
            }
        }));
    }

    // Wait for writers to finish
    for h in handles.drain(..writer_threads) {
        h.join().unwrap();
    }
    done.store(true, std::sync::atomic::Ordering::Relaxed);

    // Wait for readers
    for h in handles {
        h.join().unwrap();
    }

    // Verify all written data
    for t in 0..writer_threads {
        for i in 0..ops_per_writer {
            let key = format!("w{}_{:06}", t, i);
            let val = format!("val{}_{}", t, i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "missing key {} after concurrent stress",
                key
            );
        }
    }
}

#[test]
fn test_iterator_during_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(1024)
        .with_l0_compaction_trigger(2)
        .with_num_levels(3);
    let db = DB::open(opts, dir.path()).unwrap();

    // Write several rounds to generate L0 files
    for round in 0..5 {
        for i in 0..30 {
            let key = format!("iter_{:04}", round * 30 + i);
            let val = format!("v_{}", round * 30 + i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }
        db.flush().unwrap();
    }

    // Hold a live streaming iterator mid-scan across overwrites, flush, and
    // compaction (which unlinks superseded L0 SSTs on disk).
    let expected_snapshot: Vec<(Vec<u8>, Vec<u8>)> = db.iter().unwrap().collect();
    assert_eq!(expected_snapshot.len(), 150);

    let mut mid_scan = db.iter().unwrap();
    let mut observed: Vec<(Vec<u8>, Vec<u8>)> = mid_scan.by_ref().take(50).collect();
    assert_eq!(observed.len(), 50);

    // Overwrite keys, flush, and compact while `mid_scan` stays open.
    for i in 0..150 {
        let key = format!("iter_{:04}", i);
        let val = format!("v_new_{}", i);
        db.put(key.as_bytes(), val.as_bytes()).unwrap();
    }
    db.flush().unwrap();
    db.compact().unwrap();

    // Finish draining the pre-compaction iterator and verify snapshot isolation.
    observed.extend(mid_scan.by_ref());
    assert!(mid_scan.error().is_none());
    assert_eq!(observed, expected_snapshot);

    // Take an iterator after compaction and verify the updated values.
    let mut post_iter = db.iter().unwrap();
    let post_compact: Vec<(Vec<u8>, Vec<u8>)> = post_iter.by_ref().collect();
    assert!(post_iter.error().is_none());
    assert_eq!(post_compact.len(), expected_snapshot.len());
    for (idx, (k, v)) in post_compact.iter().enumerate() {
        assert_eq!(k, &expected_snapshot[idx].0);
        assert_eq!(v, format!("v_new_{}", idx).as_bytes());
    }

    // Verify sorted order
    for i in 1..post_compact.len() {
        assert!(
            post_compact[i].0 > post_compact[i - 1].0,
            "iterator not sorted at position {}",
            i
        );
    }
}

#[test]
fn test_compact_range() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(1024)
        .with_l0_compaction_trigger(8);
    let db = DB::open(opts, dir.path()).unwrap();

    for i in 0..100 {
        let key = format!("cr_{:04}", i);
        let val = format!("val_{}", i);
        db.put(key.as_bytes(), val.as_bytes()).unwrap();
    }
    db.flush().unwrap();

    // Compact a specific range
    db.compact_range(Some(b"cr_0020"), Some(b"cr_0060"))
        .unwrap();

    // All data should still be accessible
    for i in 0..100 {
        let key = format!("cr_{:04}", i);
        let val = format!("val_{}", i);
        assert_eq!(
            db.get(key.as_bytes()).unwrap(),
            Some(val.into_bytes()),
            "key {} missing after compact_range",
            key
        );
    }

    // Full-range compaction (None, None)
    db.compact_range(None, None).unwrap();

    for i in 0..100 {
        let key = format!("cr_{:04}", i);
        let val = format!("val_{}", i);
        assert_eq!(
            db.get(key.as_bytes()).unwrap(),
            Some(val.into_bytes()),
            "key {} missing after full compact_range",
            key
        );
    }
}

#[test]
fn test_write_options_disable_wal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let opts = DbOptions::default().with_create_if_missing(true);

    // Write with WAL disabled — data visible in current session
    {
        let db = DB::open(opts.clone(), &path).unwrap();
        let wo = WriteOptions::default().with_durability(mmdb::DurabilityMode::DisableWal);
        for i in 0..50 {
            let key = format!("nowal_{:04}", i);
            let val = format!("val_{}", i);
            db.put_with_options(&wo, key.as_bytes(), val.as_bytes())
                .unwrap();
        }

        // Data should be readable in the same session
        for i in 0..50 {
            let key = format!("nowal_{:04}", i);
            let val = format!("val_{}", i);
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(val.into_bytes()),
                "key {} should be readable with disable_wal in same session",
                key
            );
        }

        // Write with WAL enabled, then close cleanly
        db.put(b"wal_key", b"wal_val").unwrap();
        db.close().unwrap();
    }

    // Reopen — WAL-backed key should survive; disable_wal keys may not
    // (they might survive if the memtable was flushed, but the point is
    // the WAL key is guaranteed to survive)
    {
        let db = DB::open(opts, &path).unwrap();
        assert_eq!(
            db.get(b"wal_key").unwrap(),
            Some(b"wal_val".to_vec()),
            "WAL-backed key should survive reopen"
        );
    }
}

#[test]
fn test_write_options_no_slowdown() {
    use std::{collections::BTreeMap, fs};

    // Test both the slowdown window and its boundary with the stop trigger.
    for stop in [usize::MAX, 3] {
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions::default()
            .with_l0_compaction_trigger(usize::MAX)
            .with_l0_slowdown_trigger(3)
            .with_l0_stop_trigger(stop);
        let db = DB::open(opts.clone(), dir.path()).unwrap();
        let no_wait = WriteOptions::default().with_no_slowdown(true);
        for i in 0_u8..3 {
            db.put_with_options(&no_wait, &[i], b"initial").unwrap();
            db.flush().unwrap();
        }
        assert_eq!(db.get_property("num-files-at-level0").as_deref(), Some("3"));
        let wal_lengths = || {
            fs::read_dir(dir.path())
                .unwrap()
                .map(Result::unwrap)
                .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "wal"))
                .map(|entry| (entry.file_name(), entry.metadata().unwrap().len()))
                .collect::<BTreeMap<_, _>>()
        };
        let before_wals = wal_lengths();
        assert!(!before_wals.is_empty());

        let retry = || {
            let mut batch = WriteBatch::new();
            batch.put(b"retry-a", b"one");
            batch.put(b"retry-b", b"two");
            batch
        };
        let before = db.snapshot().sequence();
        let error = db.write_with_options(&no_wait, retry()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Busy);
        let bad_key = vec![0; mmdb::MAX_USER_KEY_SIZE + 1];
        assert_eq!(
            db.put_with_options(&no_wait, &bad_key, b"bad")
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(wal_lengths(), before_wals);
        assert_eq!(db.snapshot().sequence(), before);
        assert_eq!(db.get(b"retry-a").unwrap(), None);
        assert_eq!(db.get(b"retry-b").unwrap(), None);

        db.compact().unwrap();
        assert_eq!(db.get_property("num-files-at-level0").as_deref(), Some("0"));
        db.write_with_options(&no_wait, retry()).unwrap();
        assert_eq!(db.snapshot().sequence(), before + 2);

        db.close().unwrap();
        let reopened = DB::open(opts, dir.path()).unwrap();
        assert_eq!(reopened.snapshot().sequence(), before + 2);
        assert_eq!(
            reopened.get(b"retry-a").unwrap().as_deref(),
            Some(&b"one"[..])
        );
        assert_eq!(
            reopened.get(b"retry-b").unwrap().as_deref(),
            Some(&b"two"[..])
        );
    }
}

/// no_slowdown must also fail fast at the L0 stop trigger. A configuration
/// with l0_slowdown_trigger > l0_stop_trigger would make the slowdown
/// window unreachable (normal writes block at the stop trigger first), so
/// DB::open rejects it outright instead of silently reinterpreting the
/// thresholds at write time.
#[test]
fn test_open_rejects_slowdown_trigger_above_stop_trigger() {
    let dir = tempfile::tempdir().unwrap();
    let err = match DB::open(
        DbOptions::default()
            .with_create_if_missing(true)
            .with_l0_slowdown_trigger(20)
            .with_l0_stop_trigger(10),
        dir.path(),
    ) {
        Ok(_) => panic!("open must reject l0_slowdown_trigger > l0_stop_trigger"),
        Err(e) => e,
    };
    assert_eq!(err.kind(), ErrorKind::InvalidArgument);
    assert!(err.message().contains("l0_slowdown_trigger"));

    // The boundary case (equal triggers) is a valid configuration.
    let db = DB::open(
        DbOptions::default()
            .with_create_if_missing(true)
            .with_l0_slowdown_trigger(12)
            .with_l0_stop_trigger(12),
        dir.path(),
    )
    .unwrap();
    db.put(b"k", b"v").unwrap();
}

#[test]
fn test_open_rejects_zero_l0_throttle_triggers() {
    let dir = tempfile::tempdir().unwrap();
    for (slowdown, stop) in [(0, 12), (0, 0), (1, 0)] {
        let err = match DB::open(
            DbOptions::default()
                .with_create_if_missing(true)
                .with_l0_slowdown_trigger(slowdown)
                .with_l0_stop_trigger(stop),
            dir.path(),
        ) {
            Ok(_) => {
                panic!("open must reject l0_slowdown_trigger={slowdown}, l0_stop_trigger={stop}")
            }
            Err(e) => e,
        };
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
        assert!(err.message().contains("l0_slowdown_trigger"));
    }

    // Minimum positive triggers succeed and allow no_slowdown writes on an empty DB.
    let db = DB::open(
        DbOptions::default()
            .with_create_if_missing(true)
            .with_l0_slowdown_trigger(1)
            .with_l0_stop_trigger(1),
        dir.path(),
    )
    .unwrap();
    db.put_with_options(&WriteOptions::default().with_no_slowdown(true), b"k", b"v")
        .unwrap();
    db.close().unwrap();

    // Read-only open ignores writer-only L0 throttle triggers.
    let ro = DB::open_read_only_with_options(
        DbOptions::default()
            .with_l0_slowdown_trigger(0)
            .with_l0_stop_trigger(0),
        dir.path(),
    )
    .unwrap();
    assert_eq!(ro.get(b"k").unwrap().as_deref(), Some(b"v".as_slice()));
    ro.close().unwrap();
}

#[test]
fn test_db_reopen_cycle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(4096)
        .with_l0_compaction_trigger(3);

    let cycles = 5;
    let keys_per_cycle = 20;

    for cycle in 0..cycles {
        let db = DB::open(opts.clone(), &path).unwrap();

        // Write new keys for this cycle
        for i in 0..keys_per_cycle {
            let key = format!("c{}_k{:04}", cycle, i);
            let val = format!("c{}_v{}", cycle, i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }

        // Verify all previously written keys still exist
        for prev_cycle in 0..cycle {
            for i in 0..keys_per_cycle {
                let key = format!("c{}_k{:04}", prev_cycle, i);
                let val = format!("c{}_v{}", prev_cycle, i);
                assert_eq!(
                    db.get(key.as_bytes()).unwrap(),
                    Some(val.into_bytes()),
                    "key {} from cycle {} missing in cycle {}",
                    key,
                    prev_cycle,
                    cycle
                );
            }
        }

        db.close().unwrap();
    }

    // Final verification: reopen and check everything
    {
        let db = DB::open(opts, &path).unwrap();
        for cycle in 0..cycles {
            for i in 0..keys_per_cycle {
                let key = format!("c{}_k{:04}", cycle, i);
                let val = format!("c{}_v{}", cycle, i);
                assert_eq!(
                    db.get(key.as_bytes()).unwrap(),
                    Some(val.into_bytes()),
                    "key {} from cycle {} missing in final verify",
                    key,
                    cycle
                );
            }
        }
    }
}

#[test]
fn test_large_value() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(256 * 1024);
    let db = DB::open(opts, dir.path()).unwrap();

    // Write a 100KB value
    let large_val = vec![0x42u8; 100 * 1024];
    db.put(b"big", &large_val).unwrap();

    // Read back
    let got = db.get(b"big").unwrap().unwrap();
    assert_eq!(got.len(), 100 * 1024);
    assert_eq!(got, large_val);

    // Flush and read again from SST
    db.flush().unwrap();
    let got2 = db.get(b"big").unwrap().unwrap();
    assert_eq!(got2, large_val);

    // Compact and read again
    db.compact().unwrap();
    let got3 = db.get(b"big").unwrap().unwrap();
    assert_eq!(got3, large_val);
}

#[test]
fn test_empty_key_empty_value() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    // Empty key + empty value alongside a non-empty key
    db.put(b"", b"").unwrap();
    db.put(b"nonempty", b"").unwrap();
    assert_eq!(db.get(b"").unwrap(), Some(vec![]));
    assert_eq!(db.get(b"nonempty").unwrap(), Some(vec![]));

    // Verify through flush + compact + forward/backward iteration
    db.flush().unwrap();
    db.compact().unwrap();
    assert_eq!(db.get(b"").unwrap(), Some(vec![]));
    assert_eq!(db.get(b"nonempty").unwrap(), Some(vec![]));

    let fwd: Vec<_> = db.iter().unwrap().collect();
    assert_eq!(
        fwd,
        vec![(b"".to_vec(), vec![]), (b"nonempty".to_vec(), vec![])]
    );
    let mut rev_iter = db.iter().unwrap();
    rev_iter.seek_to_last();
    assert_eq!(rev_iter.key(), Some(&b"nonempty"[..]));
    rev_iter.prev();
    assert_eq!(rev_iter.key(), Some(&b""[..]));
    rev_iter.prev();
    assert!(!rev_iter.valid());

    // Delete both and verify
    db.delete(b"").unwrap();
    db.delete(b"nonempty").unwrap();
    assert_eq!(db.get(b"").unwrap(), None);
    assert_eq!(db.get(b"nonempty").unwrap(), None);
}

#[test]
fn test_get_property() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(1024)
        .with_l0_compaction_trigger(100)
        .with_l0_slowdown_trigger(100)
        .with_l0_stop_trigger(100);
    let db = DB::open(opts, dir.path()).unwrap();

    // Initially no SST files
    assert_eq!(
        db.get_property("num-files-at-level0"),
        Some("0".to_string())
    );

    // total-sst-size should be 0 initially
    assert_eq!(db.get_property("total-sst-size"), Some("0".to_string()));

    // compaction-pending
    let cp = db.get_property("compaction-pending");
    assert!(cp.is_some());
    // Initially should not need compaction
    assert_eq!(cp.unwrap(), "0");

    // block-cache-usage should return a number
    let bcu = db.get_property("block-cache-usage");
    assert!(bcu.is_some());
    let _: u64 = bcu
        .unwrap()
        .parse()
        .expect("block-cache-usage should be numeric");

    // Write data and flush to create L0 file
    for i in 0..30 {
        let key = format!("prop_{:04}", i);
        db.put(key.as_bytes(), b"data_data_data_data").unwrap();
    }
    db.flush().unwrap();

    // Now L0 should have at least 1 file
    let l0_count: usize = db
        .get_property("num-files-at-level0")
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        l0_count >= 1,
        "expected at least 1 L0 file, got {}",
        l0_count
    );

    // total-sst-size should be > 0
    let total_size: u64 = db.get_property("total-sst-size").unwrap().parse().unwrap();
    assert!(total_size > 0, "total-sst-size should be > 0 after flush");

    // Unknown property returns None
    assert_eq!(db.get_property("unknown-property"), None);

    // Invalid level returns None
    assert_eq!(db.get_property("num-files-at-level999"), None);
}

#[test]
fn test_delete_range_basic() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(64 * 1024);
    let db = DB::open(opts, dir.path()).unwrap();

    // Insert keys: a, b, c, d, e, f, g
    for ch in b'a'..=b'g' {
        db.put(&[ch], &[ch]).unwrap();
    }

    // Delete range [c, f) — should remove c, d, e
    db.delete_range(b"c", b"f").unwrap();

    // Range tombstones are applied through the iterator in this engine.
    // Verify via iterator: should show a, b, f, g only (c, d, e removed).
    let entries: Vec<_> = db.iter().unwrap().collect();
    let keys: Vec<Vec<u8>> = entries.iter().map(|(k, _)| k.clone()).collect();
    assert_eq!(
        keys,
        vec![vec![b'a'], vec![b'b'], vec![b'f'], vec![b'g']],
        "iterator should exclude range-deleted keys c, d, e"
    );
    assert_eq!(
        db.get_property("stats.flushes_completed").as_deref(),
        Some("0")
    );

    // Flush and verify iterator again (from SST)
    db.flush().unwrap();
    let entries2: Vec<_> = db.iter().unwrap().collect();
    let keys2: Vec<Vec<u8>> = entries2.iter().map(|(k, _)| k.clone()).collect();
    assert_eq!(
        keys2,
        vec![vec![b'a'], vec![b'b'], vec![b'f'], vec![b'g']],
        "iterator after flush should still exclude range-deleted keys"
    );

    // Can re-insert into the deleted range
    db.put(b"d", b"revived").unwrap();
    assert_eq!(db.get(b"d").unwrap(), Some(b"revived".to_vec()));

    // After re-insert, iterator should include the new key
    let entries3: Vec<_> = db.iter().unwrap().collect();
    let keys3: Vec<Vec<u8>> = entries3.iter().map(|(k, _)| k.clone()).collect();
    assert!(
        keys3.contains(&vec![b'd']),
        "re-inserted key 'd' should appear in iterator"
    );

    // WriteBatch with delete_range
    let mut batch = WriteBatch::new();
    batch.delete_range(b"a", b"c"); // removes a, b
    batch.put(b"h", b"new");
    db.write(batch).unwrap();

    // Verify batch via iterator
    let entries4: Vec<_> = db.iter().unwrap().collect();
    let keys4: Vec<Vec<u8>> = entries4.iter().map(|(k, _)| k.clone()).collect();
    assert!(
        !keys4.contains(&vec![b'a']),
        "key 'a' should be range-deleted by batch"
    );
    assert!(
        !keys4.contains(&vec![b'b']),
        "key 'b' should be range-deleted by batch"
    );
    assert_eq!(db.get(b"h").unwrap(), Some(b"new".to_vec()));
}

// ---------------------------------------------------------------------------
// Bidirectional / Range / Prefix iterator tests
// ---------------------------------------------------------------------------

#[test]
fn test_prefix_iterator() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    // Write keys with two different 3-byte prefixes
    for i in 0..10u8 {
        let mut key_a = b"AAA".to_vec();
        key_a.push(i);
        db.put(&key_a, &[i]).unwrap();

        let mut key_b = b"BBB".to_vec();
        key_b.push(i);
        db.put(&key_b, &[i + 100]).unwrap();
    }

    // Prefix iterator for "AAA" should only see AAA* keys
    let entries: Vec<_> = db
        .iter_with_prefix(b"AAA", &mmdb::ReadOptions::default())
        .unwrap()
        .collect();
    assert_eq!(entries.len(), 10, "expected 10 AAA-prefixed keys");
    for (k, v) in &entries {
        assert!(k.starts_with(b"AAA"), "key should start with AAA");
        assert!(v[0] < 10, "value should be 0..9");
    }

    // Prefix iterator for "BBB" should only see BBB* keys
    let entries: Vec<_> = db
        .iter_with_prefix(b"BBB", &mmdb::ReadOptions::default())
        .unwrap()
        .collect();
    assert_eq!(entries.len(), 10, "expected 10 BBB-prefixed keys");
    for (k, _) in &entries {
        assert!(k.starts_with(b"BBB"), "key should start with BBB");
    }

    // Non-existent prefix should yield empty iterator
    let entries: Vec<_> = db
        .iter_with_prefix(b"CCC", &mmdb::ReadOptions::default())
        .unwrap()
        .collect();
    assert_eq!(entries.len(), 0);
}

#[test]
fn test_range_iterator_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    for i in 0..20 {
        let key = format!("key_{:04}", i);
        let val = format!("val_{:04}", i);
        db.put(key.as_bytes(), val.as_bytes()).unwrap();
    }

    // [key_0005, key_0010) — seek + upper bound, same as RocksDB pattern
    {
        let mut iter = db
            .iter_with_range(
                &mmdb::ReadOptions::default(),
                Some(b"key_0005"),
                Some(b"key_0010"),
            )
            .unwrap();
        iter.seek(b"key_0005");
        let entries: Vec<_> = iter.collect();
        assert_eq!(entries.len(), 5, "range [5,10) should have 5 entries");
        assert_eq!(entries[0].0, b"key_0005");
        assert_eq!(entries[4].0, b"key_0009");
    }

    // [key_0005, key_0010] — inclusive upper: use successor of key_0010
    {
        let mut iter = db
            .iter_with_range(
                &mmdb::ReadOptions::default(),
                Some(b"key_0005"),
                Some(b"key_0011"),
            )
            .unwrap();
        iter.seek(b"key_0005");
        let entries: Vec<_> = iter.collect();
        assert_eq!(entries.len(), 6, "range [5,10] should have 6 entries");
    }

    // [.., key_0003)
    {
        let iter = db
            .iter_with_range(&mmdb::ReadOptions::default(), None, Some(b"key_0003"))
            .unwrap();
        let entries: Vec<_> = iter.collect();
        assert_eq!(entries.len(), 3, "range [..,3) should have 3 entries");
    }

    // [key_0018, ..]
    {
        let mut iter = db
            .iter_with_range(&mmdb::ReadOptions::default(), Some(b"key_0018"), None)
            .unwrap();
        iter.seek(b"key_0018");
        let entries: Vec<_> = iter.collect();
        assert_eq!(entries.len(), 2, "range [18,..] should have 2 entries");
    }

    // Full range
    {
        let entries: Vec<_> = db.iter().unwrap().collect();
        assert_eq!(entries.len(), 20, "full range should have 20 entries");
    }
}

#[test]
fn test_bidi_iterator_forward_reverse() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    for i in 0..10 {
        let key = format!("key_{:04}", i);
        let val = format!("val_{:04}", i);
        db.put(key.as_bytes(), val.as_bytes()).unwrap();
    }

    // Full forward traversal
    let forward: Vec<_> = mmdb::BidiIterator::lazy(db.iter().unwrap()).collect();
    assert_eq!(forward.len(), 10);
    assert_eq!(forward[0].0, b"key_0000");
    assert_eq!(forward[9].0, b"key_0009");

    // Full reverse traversal
    let reverse: Vec<_> = mmdb::BidiIterator::lazy(db.iter().unwrap()).rev().collect();
    assert_eq!(reverse.len(), 10);
    assert_eq!(reverse[0].0, b"key_0009");
    assert_eq!(reverse[9].0, b"key_0000");

    // Forward and reverse should be mirror images
    for (f, r) in forward.iter().zip(reverse.iter().rev()) {
        assert_eq!(f.0, r.0);
        assert_eq!(f.1, r.1);
    }
}

#[test]
fn test_bidi_iterator_interleaved() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    for ch in b'a'..=b'f' {
        db.put(&[ch], &[ch]).unwrap();
    }

    let mut it = mmdb::BidiIterator::lazy(db.iter().unwrap());
    assert_eq!(it.next().unwrap().0, vec![b'a']); // front
    assert_eq!(it.next_back().unwrap().0, vec![b'f']); // back
    assert_eq!(it.next().unwrap().0, vec![b'b']); // front
    assert_eq!(it.next_back().unwrap().0, vec![b'e']); // back
    assert_eq!(it.next().unwrap().0, vec![b'c']); // front
    assert_eq!(it.next_back().unwrap().0, vec![b'd']); // back
    // Cursors crossed — both directions exhausted
    assert!(it.next().is_none());
    assert!(it.next_back().is_none());
}

#[test]
fn test_bidi_reverse_primed_preserves_remaining_entries() {
    use std::collections::VecDeque;

    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());
    for key in [b"a", b"b", b"c", b"d", b"e"] {
        db.put(key, key).unwrap();
    }

    for flushed in [false, true] {
        if flushed {
            db.flush().unwrap();
            db.compact().unwrap();
        }
        let reverse_primed = || {
            let mut inner = db.iter().unwrap();
            inner.seek_to_last();
            inner.prev();
            inner
        };
        // A reverse seek positions the forward iterator at d; its remaining
        // entries are d,e, regardless of the backward resolver's overshoot.
        let mut direct = reverse_primed();
        assert_eq!(direct.key(), Some(b"d".as_slice()));
        let expected: VecDeque<_> = direct.collect();
        assert_eq!(
            expected,
            VecDeque::from([
                (b"d".to_vec(), b"d".to_vec()),
                (b"e".to_vec(), b"e".to_vec()),
            ])
        );

        for directions in [[true, true], [true, false], [false, true], [false, false]] {
            let mut remaining = expected.clone();
            let mut iter = mmdb::BidiIterator::lazy(reverse_primed());
            for backward in directions {
                let (actual, expected) = if backward {
                    (iter.next_back(), remaining.pop_back())
                } else {
                    (iter.next(), remaining.pop_front())
                };
                assert_eq!(
                    actual, expected,
                    "flushed={flushed}, directions={directions:?}"
                );
            }
            assert!(iter.next().is_none());
            assert!(iter.next_back().is_none());
            assert!(iter.error().is_none());
        }
    }
}

#[test]
fn test_bidi_backward_then_forward_reads_remaining_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());
    for key in [b"a", b"b", b"c", b"d", b"e"] {
        db.put(key, key).unwrap();
    }
    let mut iter = mmdb::BidiIterator::lazy(db.iter().unwrap());
    assert_eq!(iter.next_back().unwrap().0, b"e");
    assert_eq!(iter.next_back().unwrap().0, b"d");
    assert_eq!(iter.next().unwrap().0, b"a");
    assert_eq!(iter.next().unwrap().0, b"b");
    assert_eq!(iter.next().unwrap().0, b"c");
    assert!(iter.next().is_none());
    assert!(iter.next_back().is_none());
    assert!(iter.error().is_none());
}

#[test]
fn test_bidi_range_reverse() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    for i in 0..20 {
        let key = format!("r_{:04}", i);
        db.put(key.as_bytes(), b"v").unwrap();
    }

    // Range [r_0005, r_0015) — use iter_with_range + seek + upper bound
    let mut iter = db
        .iter_with_range(
            &mmdb::ReadOptions::default(),
            Some(b"r_0005"),
            Some(b"r_0015"),
        )
        .unwrap();
    iter.seek(b"r_0005");
    let entries: Vec<_> = iter.collect();
    assert_eq!(entries.len(), 10);

    // Reverse via BidiIterator
    let mut bidi = mmdb::BidiIterator::new(entries);
    let reverse: Vec<_> = std::iter::from_fn(|| bidi.next_back()).collect();
    assert_eq!(reverse.len(), 10);
    assert_eq!(reverse[0].0, b"r_0014");
    assert_eq!(reverse[9].0, b"r_0005");
}

#[test]
fn test_iter_rev_after_flush_compact() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(1024)
        .with_l0_compaction_trigger(3);
    let db = DB::open(opts, dir.path()).unwrap();

    // Write data across multiple flushes to spread across SST levels
    for round in 0..4 {
        for i in 0..15 {
            let key = format!("rev_{:04}", round * 15 + i);
            let val = format!("v_{}", round * 15 + i);
            db.put(key.as_bytes(), val.as_bytes()).unwrap();
        }
        db.flush().unwrap();
    }
    db.compact().unwrap();

    // Forward
    let forward: Vec<_> = mmdb::BidiIterator::lazy(db.iter().unwrap()).collect();
    assert_eq!(forward.len(), 60);

    // Reverse should be exact mirror
    let reverse: Vec<_> = mmdb::BidiIterator::lazy(db.iter().unwrap()).rev().collect();
    assert_eq!(reverse.len(), 60);
    assert_eq!(reverse[0].0, forward[59].0);
    assert_eq!(reverse[59].0, forward[0].0);

    // Verify sorted order of forward
    for i in 1..forward.len() {
        assert!(forward[i].0 > forward[i - 1].0, "not sorted at {}", i);
    }
}

// ── Multi-threaded compaction ───────────────────────────────────────────

#[test]
fn test_multi_thread_compaction() {
    const ROWS: usize = 500;
    const FLUSHES: usize = 25;
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(
        DbOptions::default()
            .with_create_if_missing(true)
            .with_l0_compaction_trigger(2)
            .with_max_background_compactions(4),
        dir.path(),
    )
    .unwrap();

    // Interleave keys so each flush overlaps earlier SSTs and forces rewrites.
    for run in 0..FLUSHES {
        for i in (run..ROWS).step_by(FLUSHES) {
            let key = format!("mt_{i:06}");
            db.put(key.as_bytes(), b"value").unwrap();
        }
        db.flush().unwrap();
    }
    let rewritten_bytes: u64 = db
        .get_property("stats.compaction_bytes_written")
        .unwrap()
        .parse()
        .unwrap();
    assert!(rewritten_bytes > 0);
    db.compact().unwrap();

    for i in 0..ROWS {
        let key = format!("mt_{i:06}");
        assert_eq!(
            db.get(key.as_bytes()).unwrap(),
            Some(b"value".to_vec()),
            "missing key {}",
            i
        );
    }
    assert_eq!(db.iter().unwrap().count(), ROWS);
}

// ── Deferred block read (first_key in index) ────────────────────────────

#[test]
fn test_deferred_block_read_correctness() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(
        DbOptions::default()
            .with_create_if_missing(true)
            .with_write_buffer_size(4 * 1024)
            // force SST creation
            .with_l0_compaction_trigger(100),
        dir.path(),
    )
    .unwrap();

    // Write enough to create SST files
    for i in 0..200u64 {
        let key = format!("df_{:06}", i);
        let val = format!("val_{:06}", i);
        db.put(key.as_bytes(), val.as_bytes()).unwrap();
    }
    db.flush().unwrap();

    // Seek to various positions — exercises deferred block read path.
    // Each seek uses a fresh iterator (re-seek on same iter is a separate concern).

    // Seek to beginning
    let mut iter = db.iter().unwrap();
    iter.seek(b"df_000000");
    let (k, v) = iter.next().unwrap();
    assert_eq!(k, b"df_000000");
    assert_eq!(v, b"val_000000");

    // Seek to middle
    let mut iter = db.iter().unwrap();
    iter.seek(b"df_000100");
    let (k, _) = iter.next().unwrap();
    assert_eq!(k, b"df_000100");

    // Seek to key between entries
    let mut iter = db.iter().unwrap();
    iter.seek(b"df_000100x");
    let (k, _) = iter.next().unwrap();
    assert_eq!(k, b"df_000101");

    // Seek past end
    let mut iter = db.iter().unwrap();
    iter.seek(b"zz");
    assert!(iter.next().is_none());

    // Full scan sees all entries
    assert_eq!(db.iter().unwrap().count(), 200);
}

// ── Prefix scan with SST across levels ──────────────────────────────────

#[test]
fn test_prefix_scan_across_levels() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(
        DbOptions::default()
            .with_create_if_missing(true)
            .with_write_buffer_size(4 * 1024)
            .with_l0_compaction_trigger(2)
            .with_prefix_len(4),
        dir.path(),
    )
    .unwrap();

    // Write keys with different 4-byte prefixes
    for prefix in &["aaa_", "bbb_", "ccc_"] {
        for i in 0..100u64 {
            let key = format!("{}{:06}", prefix, i);
            db.put(key.as_bytes(), b"v").unwrap();
        }
    }
    db.flush().unwrap();
    db.compact().unwrap();

    // Prefix scan should return exactly the matching prefix
    let aaa: Vec<_> = db
        .iter_with_prefix(b"aaa_", &mmdb::ReadOptions::default())
        .unwrap()
        .collect();
    assert_eq!(aaa.len(), 100, "aaa_ prefix should have 100 entries");
    assert!(aaa[0].0.starts_with(b"aaa_"));
    assert!(aaa[99].0.starts_with(b"aaa_"));

    let bbb: Vec<_> = db
        .iter_with_prefix(b"bbb_", &mmdb::ReadOptions::default())
        .unwrap()
        .collect();
    assert_eq!(bbb.len(), 100);

    // Non-existent prefix
    let zzz: Vec<_> = db
        .iter_with_prefix(b"zzz_", &mmdb::ReadOptions::default())
        .unwrap()
        .collect();
    assert_eq!(zzz.len(), 0);
}

// ── New options fields are respected ────────────────────────────────────

#[test]
fn test_compaction_with_large_subcompaction_limit() {
    let dir = tempfile::tempdir().unwrap();
    let options = DbOptions::default()
        .with_max_subcompactions(usize::MAX)
        .with_l0_compaction_trigger(100);
    let db = DB::open(options.clone(), dir.path()).unwrap();
    db.put(b"k", b"value").unwrap();
    db.flush().unwrap();
    db.compact().unwrap();
    assert_eq!(db.get(b"k").unwrap().as_deref(), Some(b"value".as_slice()));
    db.close().unwrap();
    drop(db);

    let reopened = DB::open(options, dir.path()).unwrap();
    assert_eq!(
        reopened.get(b"k").unwrap().as_deref(),
        Some(b"value".as_slice())
    );
}

#[test]
fn compaction_allocates_outputs_for_expanded_values() {
    struct Expand;
    impl mmdb::CompactionFilter for Expand {
        fn filter(&self, _: usize, _: &[u8], _: &[u8]) -> mmdb::CompactionFilterDecision {
            mmdb::CompactionFilterDecision::ChangeValue(vec![42; 1 << 20])
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(
        DbOptions::default()
            .with_compaction_filter(Some(std::sync::Arc::new(Expand)))
            .with_compression(mmdb::CompressionType::Lz4)
            .with_target_file_size_base(1 << 20)
            .with_l0_compaction_trigger(usize::MAX),
        dir.path(),
    )
    .unwrap();
    for key in 0..100 {
        db.put(&[key], b"v").unwrap();
    }
    db.flush().unwrap();
    db.compact_range(Some(&[0]), None).unwrap();
    db.close().unwrap();
    let reader = DB::open_read_only(dir.path()).unwrap();
    let expected = vec![42; 1 << 20];
    for key in 0..100 {
        assert_eq!(
            reader.get(&[key]).unwrap().as_deref(),
            Some(expected.as_slice())
        );
    }
}

#[test]
fn test_new_options_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(
        DbOptions::default()
            .with_create_if_missing(true)
            .with_max_background_compactions(4)
            .with_max_subcompactions(2)
            .with_pin_l0_first_block_and_warm_index(true),
        dir.path(),
    )
    .unwrap();

    // Basic operations should work with all options set
    db.put(b"k1", b"v1").unwrap();
    assert_eq!(db.get(b"k1").unwrap(), Some(b"v1".to_vec()));
    db.flush().unwrap();
    assert_eq!(db.get(b"k1").unwrap(), Some(b"v1".to_vec()));
}

// ── Range tombstone vs point entry sequence correctness ─────────────────

#[test]
fn test_range_delete_then_get_sequence_ordering() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    // S1: put then delete_range — tombstone has HIGHER seq, should win
    db.put(b"d", b"v1").unwrap(); // seq N
    db.delete_range(b"c", b"f").unwrap(); // seq N+1
    assert_eq!(
        db.get(b"d").unwrap(),
        None,
        "S1: put then delete_range — tombstone should win"
    );

    // S2: delete_range then put — put has HIGHER seq, should win
    db.delete_range(b"x", b"z").unwrap(); // seq N+2
    db.put(b"y", b"v2").unwrap(); // seq N+3
    assert_eq!(
        db.get(b"y").unwrap(),
        Some(b"v2".to_vec()),
        "S2: delete_range then put — put should win"
    );

    // Both visible via iterator
    let entries: Vec<_> = db.iter().unwrap().collect();
    assert!(
        !entries.iter().any(|(k, _)| k == b"d"),
        "d should not appear in iterator"
    );
    assert!(
        entries.iter().any(|(k, _)| k == b"y"),
        "y should appear in iterator"
    );
}

#[test]
fn test_range_delete_survives_flush() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(
        DbOptions::default()
            .with_create_if_missing(true)
            .with_write_buffer_size(4 * 1024)
            .with_l0_compaction_trigger(100),
        dir.path(),
    )
    .unwrap();

    // Write data, delete_range, flush, verify
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2").unwrap();
    db.put(b"c", b"3").unwrap();
    db.put(b"d", b"4").unwrap();
    db.put(b"e", b"5").unwrap();
    db.delete_range(b"b", b"e").unwrap();
    db.flush().unwrap();

    // After flush, range tombstone and data are in SST
    assert_eq!(
        db.get(b"a").unwrap(),
        Some(b"1".to_vec()),
        "a should survive"
    );
    assert_eq!(
        db.get(b"e").unwrap(),
        Some(b"5".to_vec()),
        "e should survive"
    );
    // b, c, d should be deleted by range tombstone (both point-get and iterator)
    assert_eq!(
        db.get(b"b").unwrap(),
        None,
        "b should be deleted by range tombstone"
    );
    assert_eq!(
        db.get(b"c").unwrap(),
        None,
        "c should be deleted by range tombstone"
    );
    assert_eq!(
        db.get(b"d").unwrap(),
        None,
        "d should be deleted by range tombstone"
    );
    let keys: Vec<_> = db.iter().unwrap().map(|(k, _)| k).collect();
    assert!(
        !keys.contains(&b"b".to_vec()),
        "b should be deleted in iter"
    );
    assert!(
        !keys.contains(&b"c".to_vec()),
        "c should be deleted in iter"
    );
    assert!(
        !keys.contains(&b"d".to_vec()),
        "d should be deleted in iter"
    );
}

// ---- Step 1: SST range tombstone visibility in point-get ----

#[test]
fn test_sst_range_tombstone_in_get_after_flush() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(64 * 1024 * 1024)
        // large to control flush manually
        .with_l0_compaction_trigger(100);
    let db = DB::open(opts, dir.path()).unwrap();

    // Put key d, then delete_range [c, f), then flush both to SST
    db.put(b"d", b"v1").unwrap();
    db.delete_range(b"c", b"f").unwrap();
    db.flush().unwrap();

    // After flush, get(d) must return None — the range tombstone in SST covers it
    assert_eq!(
        db.get(b"d").unwrap(),
        None,
        "d should be deleted by range tombstone in SST"
    );

    // Keys outside the range should not be affected
    db.put(b"a", b"alive").unwrap();
    db.put(b"z", b"alive").unwrap();
    db.flush().unwrap();
    assert_eq!(db.get(b"a").unwrap(), Some(b"alive".to_vec()));
    assert_eq!(db.get(b"z").unwrap(), Some(b"alive".to_vec()));
}

#[test]
fn test_sst_range_tombstone_in_get_after_compact() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(64 * 1024 * 1024)
        .with_l0_compaction_trigger(100);
    let db = DB::open(opts, dir.path()).unwrap();

    db.put(b"d", b"v1").unwrap();
    db.delete_range(b"c", b"f").unwrap();
    db.flush().unwrap();
    db.compact().unwrap();

    assert_eq!(
        db.get(b"d").unwrap(),
        None,
        "d should be deleted by range tombstone after compaction"
    );
}

#[test]
fn test_sst_range_tombstone_overridden_by_newer_put() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(64 * 1024 * 1024)
        .with_l0_compaction_trigger(100);
    let db = DB::open(opts, dir.path()).unwrap();

    // Put, delete_range, flush to SST
    db.put(b"d", b"v1").unwrap();
    db.delete_range(b"c", b"f").unwrap();
    db.flush().unwrap();

    // New put after flush should override the tombstone
    db.put(b"d", b"v2").unwrap();
    assert_eq!(
        db.get(b"d").unwrap(),
        Some(b"v2".to_vec()),
        "newer put should override range tombstone"
    );

    // Even after flush + compact, the newer put should survive
    db.flush().unwrap();
    db.compact().unwrap();
    assert_eq!(
        db.get(b"d").unwrap(),
        Some(b"v2".to_vec()),
        "newer put should survive compaction"
    );
}

#[test]
fn test_sst_range_tombstone_cross_l0_files() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(64 * 1024 * 1024)
        .with_l0_compaction_trigger(100);
    let db = DB::open(opts, dir.path()).unwrap();

    // Flush point entry to L0 file 1
    db.put(b"d", b"v1").unwrap();
    db.flush().unwrap();

    // Flush range tombstone to L0 file 2 (newer)
    db.delete_range(b"c", b"f").unwrap();
    db.flush().unwrap();

    // The range tombstone in the newer L0 file should shadow the point entry
    assert_eq!(
        db.get(b"d").unwrap(),
        None,
        "range tombstone in newer L0 file should shadow older point entry"
    );
}

/// Bounded iterators drop range tombstones that cannot overlap their bounds
/// at construction time. A tombstone that merely *straddles* a bound must
/// still be applied to the keys inside the bounds, from every source
/// (memtable and SST).
#[test]
fn test_bounded_iter_applies_tombstones_straddling_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(64 * 1024 * 1024)
        .with_l0_compaction_trigger(100);
    let db = DB::open(opts, dir.path()).unwrap();

    for k in [b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h"] {
        db.put(k, b"v").unwrap();
    }
    // Straddles the lower bound c: [a, d) hides a..c inside and outside.
    db.delete_range(b"a", b"d").unwrap();
    // Straddles the upper bound g: [f, i) hides f..h.
    db.delete_range(b"f", b"i").unwrap();
    db.flush().unwrap(); // exercise the SST tombstone collection path

    let collect = |db: &DB| -> Vec<Vec<u8>> {
        db.iter_with_range(&ReadOptions::default(), Some(b"c"), Some(b"g"))
            .unwrap()
            .map(|(k, _)| k)
            .collect()
    };
    assert_eq!(
        collect(&db),
        vec![b"d".to_vec(), b"e".to_vec()],
        "straddling tombstones must still hide c (lower straddle) and f (upper straddle)"
    );

    // Same shape through the memtable path: newer puts + memtable tombstones.
    for k in [b"c", b"f"] {
        db.put(k, b"v2").unwrap();
    }
    db.delete_range(b"a", b"d").unwrap();
    db.delete_range(b"f", b"i").unwrap();
    assert_eq!(
        collect(&db),
        vec![b"d".to_vec(), b"e".to_vec()],
        "memtable straddling tombstones must be applied within the bounds"
    );

    // A tombstone fully outside the bounds must not disturb in-bound keys.
    db.delete_range(b"x", b"z").unwrap();
    assert_eq!(collect(&db), vec![b"d".to_vec(), b"e".to_vec()]);
}

/// Prefix iterators must keep applying a range tombstone that starts before
/// the prefix but extends into it.
#[test]
fn test_prefix_iter_applies_tombstone_starting_before_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(64 * 1024 * 1024)
        .with_l0_compaction_trigger(100);
    let db = DB::open(opts, dir.path()).unwrap();

    db.put(b"p:1", b"v").unwrap();
    db.put(b"p:2", b"v").unwrap();
    db.put(b"p:3", b"v").unwrap();
    // Starts before the "p:" prefix range and covers p:1..p:3.
    db.delete_range(b"a", b"p:3").unwrap();
    db.flush().unwrap();

    let keys: Vec<Vec<u8>> = db
        .iter_with_prefix(b"p:", &ReadOptions::default())
        .unwrap()
        .map(|(k, _)| k)
        .collect();
    assert_eq!(
        keys,
        vec![b"p:3".to_vec()],
        "a tombstone starting before the prefix must still hide covered prefixed keys"
    );
}

// ---- Step 4: compact_range with range filtering ----

#[test]
fn test_compact_range_filters_files() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        // Large enough that each explicit flush makes exactly one L0 file.
        .with_write_buffer_size(64 << 20)
        .with_l0_compaction_trigger(100);
    let db = DB::open(opts, dir.path()).unwrap();

    // Write keys in different ranges and flush separately
    for i in 0..50 {
        let key = format!("a_{:04}", i);
        db.put(key.as_bytes(), b"val").unwrap();
    }
    db.flush().unwrap();

    for i in 0..50 {
        let key = format!("m_{:04}", i);
        db.put(key.as_bytes(), b"val").unwrap();
    }
    db.flush().unwrap();

    for i in 0..50 {
        let key = format!("z_{:04}", i);
        db.put(key.as_bytes(), b"val").unwrap();
    }
    db.flush().unwrap();

    assert_eq!(db.get_property("num-files-at-level0").as_deref(), Some("3"));

    // compact_range only the "m" range: the "a" and "z" files stay in L0.
    db.compact_range(Some(b"m_0000"), Some(b"m_9999")).unwrap();
    assert_eq!(
        db.get_property("num-files-at-level0").as_deref(),
        Some("2"),
        "compact_range rewrote files outside its range"
    );

    // All data should still be readable
    for i in 0..50 {
        let key = format!("a_{:04}", i);
        assert_eq!(db.get(key.as_bytes()).unwrap(), Some(b"val".to_vec()));
    }
    for i in 0..50 {
        let key = format!("m_{:04}", i);
        assert_eq!(db.get(key.as_bytes()).unwrap(), Some(b"val".to_vec()));
    }
    for i in 0..50 {
        let key = format!("z_{:04}", i);
        assert_eq!(db.get(key.as_bytes()).unwrap(), Some(b"val".to_vec()));
    }
}

#[test]
fn test_compact_range_none_does_full_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(512)
        .with_l0_compaction_trigger(100);
    let db = DB::open(opts, dir.path()).unwrap();

    for i in 0..100 {
        let key = format!("key_{:04}", i);
        db.put(key.as_bytes(), b"val").unwrap();
    }
    db.flush().unwrap();

    // None/None should compact everything
    db.compact_range(None, None).unwrap();

    for i in 0..100 {
        let key = format!("key_{:04}", i);
        assert_eq!(db.get(key.as_bytes()).unwrap(), Some(b"val".to_vec()));
    }
}

// ---- Steps 5-6: Stats integration ----

#[test]
fn test_stats_bytes_written_and_read() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    for i in 0..100 {
        let key = format!("key_{:06}", i);
        let val = format!("value_{:06}", i);
        db.put(key.as_bytes(), val.as_bytes()).unwrap();
    }

    let bytes_written: u64 = db
        .get_property("stats.bytes_written")
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        bytes_written > 0,
        "bytes_written should be > 0 after writes"
    );

    // Read some entries
    for i in 0..50 {
        let key = format!("key_{:06}", i);
        let _ = db.get(key.as_bytes()).unwrap();
    }

    let bytes_read: u64 = db
        .get_property("stats.bytes_read")
        .unwrap()
        .parse()
        .unwrap();
    assert!(bytes_read > 0, "bytes_read should be > 0 after reads");
}

#[test]
fn test_stats_flush_and_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(512)
        .with_l0_compaction_trigger(100);
    let db = DB::open(opts, dir.path()).unwrap();

    for i in 0..50 {
        let key = format!("key_{:04}", i);
        db.put(key.as_bytes(), b"val").unwrap();
    }
    db.flush().unwrap();

    let flushes: u64 = db
        .get_property("stats.flushes_completed")
        .unwrap()
        .parse()
        .unwrap();
    assert!(flushes >= 1, "should have at least 1 flush");

    db.compact().unwrap();

    let compactions: u64 = db
        .get_property("stats.compactions_completed")
        .unwrap()
        .parse()
        .unwrap();
    assert!(compactions >= 1, "should have at least 1 compaction");

    let compaction_bytes: u64 = db
        .get_property("stats.compaction_bytes_written")
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        compaction_bytes > 0,
        "compaction_bytes_written should be > 0"
    );
}

#[test]
fn test_stats_cache_hit_rate() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    for i in 0..100 {
        let key = format!("key_{:06}", i);
        db.put(key.as_bytes(), b"value").unwrap();
    }
    db.flush().unwrap();

    // Read same keys twice — second read should hit cache
    for i in 0..100 {
        let key = format!("key_{:06}", i);
        let _ = db.get(key.as_bytes()).unwrap();
    }
    for i in 0..100 {
        let key = format!("key_{:06}", i);
        let _ = db.get(key.as_bytes()).unwrap();
    }

    let hit_rate = db.get_property("stats.cache_hit_rate").unwrap();
    let rate: f64 = hit_rate.parse().unwrap();
    assert!(
        rate > 0.0,
        "cache hit rate should be > 0 after repeated reads"
    );
}

// ── vsdb-style seek_to_last + valid/key/prev pattern ─────────────────

#[test]
fn test_vsdb_seek_to_last_pattern() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    // Insert 20 keys
    for i in 0..20u64 {
        let key = format!("k_{:04}", i);
        db.put(key.as_bytes(), format!("v{}", i).as_bytes())
            .unwrap();
    }

    // Pattern 1: memtable only (no flush)
    {
        let mut iter = db
            .iter_with_range(&ReadOptions::default(), None, None)
            .unwrap();
        iter.seek_to_last();
        assert!(iter.valid(), "seek_to_last should be valid (memtable)");
        assert_eq!(iter.key().unwrap(), b"k_0019");
        // Walk backward
        iter.prev();
        assert!(iter.valid());
        assert_eq!(iter.key().unwrap(), b"k_0018");
    }

    // Pattern 2: after flush (SST)
    db.flush().unwrap();
    {
        let mut iter = db
            .iter_with_range(&ReadOptions::default(), None, None)
            .unwrap();
        iter.seek_to_last();
        assert!(iter.valid(), "seek_to_last should be valid (SST)");
        assert_eq!(iter.key().unwrap(), b"k_0019");
        iter.prev();
        assert!(iter.valid());
        assert_eq!(iter.key().unwrap(), b"k_0018");
    }

    // Pattern 3: with range hints (mimics vsdb prefix_successor)
    {
        let start = b"k_".as_slice();
        let end = b"k`".as_slice(); // 'k' + 1 = 'l', but '_' + 1 = '`'
        let mut iter = db
            .iter_with_range(&ReadOptions::default(), Some(start), Some(end))
            .unwrap();
        iter.seek_to_last();
        assert!(iter.valid(), "seek_to_last should be valid (range-bounded)");
        assert_eq!(iter.key().unwrap(), b"k_0019");
    }
}

// ====================================================================
// Tests from the audit report / backward iteration correctness plan
// ====================================================================

/// Range tombstone + backward iteration correctness: deleted keys must
/// not "resurrect" when iterating backward.
#[test]
fn test_range_tombstone_backward_no_resurrection() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    for c in b'a'..=b'f' {
        db.put(&[c], &[c]).unwrap();
    }
    db.delete_range(b"c", b"e").unwrap();

    let mut iter = db.iter().unwrap();
    let fwd: Vec<Vec<u8>> = std::iter::from_fn(|| iter.next().map(|(k, _)| k)).collect();
    assert_eq!(fwd, vec![b"a", b"b", b"e", b"f"]);

    let bidi = mmdb::BidiIterator::lazy(db.iter().unwrap());
    let rev: Vec<Vec<u8>> = bidi.rev().map(|(k, _)| k).collect();
    assert_eq!(
        rev,
        vec![b"f".to_vec(), b"e".to_vec(), b"b".to_vec(), b"a".to_vec()]
    );
}

/// Range tombstone backward after flush: tombstones survive to SST.
#[test]
fn test_range_tombstone_backward_after_flush() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    for c in b'a'..=b'f' {
        db.put(&[c], &[c]).unwrap();
    }
    db.delete_range(b"b", b"e").unwrap();
    db.flush().unwrap();

    let bidi = mmdb::BidiIterator::lazy(db.iter().unwrap());
    let rev: Vec<Vec<u8>> = bidi.rev().map(|(k, _)| k).collect();
    assert_eq!(rev, vec![b"f".to_vec(), b"e".to_vec(), b"a".to_vec()]);
}

/// BidiIterator streaming next_back: multiple calls should work without OOM.
#[test]
fn test_bidi_streaming_next_back() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    let count = 200;
    for i in 0..count {
        let key = format!("key_{:06}", i);
        let val = format!("val_{}", i);
        db.put(key.as_bytes(), val.as_bytes()).unwrap();
    }
    db.flush().unwrap();

    let bidi = mmdb::BidiIterator::lazy(db.iter().unwrap());
    let rev: Vec<Vec<u8>> = bidi.rev().map(|(k, _)| k).collect();
    assert_eq!(rev.len(), count);
    for (i, entry) in rev.iter().enumerate() {
        let expected = format!("key_{:06}", count - 1 - i);
        assert_eq!(entry, expected.as_bytes(), "mismatch at position {}", i);
    }
}

/// prev() with multiple versions and tombstones.
#[test]
fn test_prev_multi_version_tombstones() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    db.put(b"a", b"a1").unwrap();
    db.put(b"b", b"b1").unwrap();
    db.put(b"c", b"c1").unwrap();
    db.put(b"d", b"d1").unwrap();
    db.delete(b"b").unwrap();
    db.put(b"c", b"c2").unwrap();

    let mut iter = db.iter().unwrap();
    iter.seek(b"d");
    assert!(iter.valid());
    assert_eq!(iter.key().unwrap(), b"d");

    iter.prev();
    assert!(iter.valid());
    assert_eq!(iter.key().unwrap(), b"c");
    assert_eq!(iter.value().unwrap(), b"c2");

    iter.prev();
    assert!(iter.valid());
    assert_eq!(iter.key().unwrap(), b"a");

    iter.prev();
    assert!(!iter.valid());
}

/// seek_for_prev then advance then prev round-trip.
#[test]
fn test_seek_for_prev_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    for i in 0..10 {
        let key = format!("key_{:02}", i);
        let val = format!("val_{}", i);
        db.put(key.as_bytes(), val.as_bytes()).unwrap();
    }

    let mut iter = db.iter().unwrap();
    iter.seek_for_prev(b"key_04x");
    assert!(iter.valid());
    assert_eq!(iter.key().unwrap(), b"key_04");

    iter.advance();
    assert!(iter.valid());
    assert_eq!(iter.key().unwrap(), b"key_05");

    iter.prev();
    assert!(iter.valid());
    assert_eq!(iter.key().unwrap(), b"key_04");
}

/// compact_range followed by immediate iter() should see compacted state.
#[test]
fn test_compact_range_then_iter() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    for i in 0..50 {
        let key = format!("key_{:04}", i);
        db.put(key.as_bytes(), key.as_bytes()).unwrap();
    }
    db.flush().unwrap();
    db.compact_range(Some(b"key_0000"), Some(b"key_0050"))
        .unwrap();

    let mut iter = db.iter().unwrap();
    let entries: Vec<Vec<u8>> = std::iter::from_fn(|| iter.next().map(|(k, _)| k)).collect();
    assert_eq!(entries.len(), 50);
    for (i, entry) in entries.iter().enumerate() {
        let expected = format!("key_{:04}", i);
        assert_eq!(entry, expected.as_bytes());
    }
}

// ---- Regression tests for audit fixes ----

#[test]
fn test_empty_range_deletion_is_noop() {
    // An empty range deletion [k, k) covers no keys; it must not delete k.
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());

    db.put(b"k", b"v").unwrap();
    db.delete_range(b"k", b"k").unwrap();
    assert_eq!(db.get(b"k").unwrap(), Some(b"v".to_vec()));

    // An inverted range [z, a) also covers nothing.
    db.put(b"m", b"v2").unwrap();
    db.delete_range(b"z", b"a").unwrap();
    assert_eq!(db.get(b"m").unwrap(), Some(b"v2".to_vec()));

    // A proper non-empty range still deletes.
    db.put(b"p", b"v3").unwrap();
    db.delete_range(b"p", b"q").unwrap();
    assert_eq!(db.get(b"p").unwrap(), None);
}

#[test]
fn test_empty_range_deletion_does_not_grow_wal() {
    // No-op ranges must not be WAL-encoded; otherwise repeated empty deletes
    // never hit memtable size accounting and the active WAL grows without bound.
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default()
        .with_create_if_missing(true)
        .with_write_buffer_size(256);
    let db = DB::open(opts, dir.path()).unwrap();
    for _ in 0..5000 {
        db.delete_range(b"k", b"k").unwrap();
        db.delete_range(b"z", b"a").unwrap();
    }
    let mut wal_bytes = 0u64;
    let mut wal_files = 0u32;
    for e in std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
    {
        let path = e.path();
        if path.extension().is_some_and(|ext| ext == "wal") {
            wal_files += 1;
            wal_bytes += e.metadata().unwrap().len();
        }
    }
    assert!(wal_files >= 1);
    assert!(
        wal_bytes < 64 * 1024,
        "no-op range deletes must not accumulate in the WAL (got {wal_bytes} bytes, {wal_files} files)"
    );
}

#[test]
fn test_num_levels_validation() {
    let mut bad_values = vec![0usize, 1, 17, usize::MAX];
    #[cfg(target_pointer_width = "64")]
    bad_values.push(u32::MAX as usize + 2);

    for bad in bad_values {
        let empty = tempfile::tempdir().unwrap();
        let err = match DB::open(
            DbOptions::default()
                .with_create_if_missing(true)
                .with_num_levels(bad),
            empty.path(),
        ) {
            Ok(_) => panic!("num_levels={bad} should be rejected"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::InvalidArgument, "num_levels={bad}");
        assert!(
            std::fs::read_dir(empty.path()).unwrap().next().is_none(),
            "rejected num_levels={bad} must not create LOCK, CURRENT, or MANIFEST"
        );
    }

    let existing = tempfile::tempdir().unwrap();
    make_db(existing.path()).close().unwrap();
    DB::open_read_only_with_options(
        DbOptions::default().with_num_levels(usize::MAX),
        existing.path(),
    )
    .unwrap()
    .close()
    .unwrap();
}

#[test]
fn test_bidi_lazy_no_reyield_after_forward_exhausted() {
    // Regression: after forward iteration consumes every key, the first
    // next_back() must not re-yield the last forward key.
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2").unwrap();

    let mut it = mmdb::BidiIterator::lazy(db.iter().unwrap());
    assert_eq!(it.next().unwrap().0, b"a");
    assert_eq!(it.next().unwrap().0, b"b");
    assert!(it.next_back().is_none(), "must not re-yield a consumed key");
}

#[test]
fn test_prefix_seek_for_prev_beyond_range() {
    // Regression: seek_for_prev with a target beyond the prefix range must land
    // on the last key within the prefix, not stop on a larger non-prefix key.
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());
    db.put(b"a1", b"x").unwrap();
    db.put(b"a2", b"y").unwrap();
    db.put(b"z1", b"z").unwrap();

    let mut it = db
        .iter_with_prefix(b"a", &mmdb::ReadOptions::default())
        .unwrap();
    it.seek_for_prev(b"zz");
    assert!(
        it.valid(),
        "iterator should be positioned within the prefix"
    );
    assert_eq!(it.key(), Some(b"a2".as_ref()));
}

#[test]
fn test_startup_drains_inherited_l0_backlog() {
    // Regression: a DB opened with a pre-existing L0 backlog (e.g. flushed
    // SSTs accumulated across short-lived processes) must start draining it
    // via background compaction WITHOUT requiring any write/flush activity
    // in the new process. Previously the only routine compaction signal was
    // post-flush, so such a DB sat in the L0 write-slowdown band forever —
    // every write paid a multi-ms sleep and small workloads never recovered.
    let dir = tempfile::tempdir().unwrap();

    // Phase 1: manufacture an L0 backlog above the default slowdown
    // trigger (8) with compaction effectively disabled.
    {
        let db = DB::open(
            DbOptions::default()
                .with_create_if_missing(true)
                .with_l0_compaction_trigger(1000),
            dir.path(),
        )
        .unwrap();
        for i in 0..10u32 {
            db.put(format!("key{i:03}").as_bytes(), b"v").unwrap();
            db.flush().unwrap(); // one L0 SST per iteration
        }
        let l0: usize = db
            .get_property("num-files-at-level0")
            .unwrap()
            .parse()
            .unwrap();
        assert!(l0 >= 10, "expected a manufactured L0 backlog, got {l0}");
    }

    // Phase 2: reopen with normal triggers and perform NO writes. The
    // startup signal must let background compaction drain L0 below the
    // slowdown trigger on its own.
    let db = DB::open(
        DbOptions::default().with_create_if_missing(false),
        dir.path(),
    )
    .unwrap();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let l0: usize = db
            .get_property("num-files-at-level0")
            .unwrap()
            .parse()
            .unwrap();
        if l0 < 8 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "L0 backlog was not drained by startup compaction (still {l0} files)"
        );
        thread::sleep(std::time::Duration::from_millis(100));
    }

    // Data integrity: every key survives the compaction.
    for i in 0..10u32 {
        assert_eq!(
            db.get(format!("key{i:03}").as_bytes()).unwrap().as_deref(),
            Some(b"v".as_ref()),
            "key{i:03} missing after startup compaction"
        );
    }
}

#[test]
fn reverse_prefix_keeps_exhausted_level_out_of_heap() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());
    db.put(b"b", b"disk").unwrap();
    db.flush().unwrap();
    db.compact().unwrap();
    assert_eq!(db.get_property("num-files-at-level1").as_deref(), Some("1"));
    db.put(b"a\xff", b"mem").unwrap();
    let mut iter = db
        .iter_with_prefix(b"a\xff", &ReadOptions::default())
        .unwrap();
    iter.seek_to_last();
    assert_eq!(iter.key(), Some(b"a\xff".as_slice()));
    iter.prev();
    assert!(!iter.valid());
    assert!(iter.error().is_none());
    iter.seek_to_first();
    assert_eq!(iter.next(), Some((b"a\xff".to_vec(), b"mem".to_vec())));
    assert!(iter.next().is_none());
}

#[test]
fn lazy_bidi_preserves_the_remaining_frontier() {
    use mmdb::BidiIterator;

    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());
    for key in [b"a", b"b", b"c", b"d"] {
        db.put(key, key).unwrap();
    }
    for preparation in 0..5 {
        for alternate in [false, true] {
            let mut iter = db.iter().unwrap();
            if preparation == 4 {
                assert_eq!(iter.next().unwrap().0, b"a");
            } else {
                iter.seek(b"b");
                match preparation {
                    1 => assert!(iter.valid()),
                    2 => assert_eq!(iter.key(), Some(b"b".as_slice())),
                    3 => assert_eq!(iter.value(), Some(b"b".as_slice())),
                    _ => {}
                }
            }
            let mut bidi = BidiIterator::lazy(iter);
            assert_eq!(bidi.next_back().unwrap().0, b"d");
            if alternate {
                assert_eq!(bidi.next().unwrap().0, b"b");
                assert_eq!(bidi.next_back().unwrap().0, b"c");
            } else {
                assert_eq!(bidi.next_back().unwrap().0, b"c");
                assert_eq!(bidi.next_back().unwrap().0, b"b");
            }
            assert!(bidi.next_back().is_none());
            assert!(bidi.next().is_none());
            assert!(bidi.error().is_none());
        }
    }
    let mut only = db
        .iter_with_range(&ReadOptions::default(), Some(b"b"), Some(b"c"))
        .unwrap();
    assert!(only.valid());
    let mut bidi = BidiIterator::lazy(only);
    assert_eq!(bidi.next_back().unwrap().0, b"b");
    assert!(bidi.next_back().is_none());
    assert!(bidi.next().is_none());
}

#[test]
fn empty_and_inverted_compact_range_do_not_flush_or_rewrite_spanning_ssts() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());
    db.put(b"a", b"va").unwrap();
    db.put(b"z", b"vz").unwrap();
    db.flush().unwrap();

    // Unflushed key inside the spanning SST's [a, z] key space.
    db.put(b"m", b"vm").unwrap();

    assert_eq!(
        db.get_property("stats.flushes_completed").as_deref(),
        Some("1")
    );
    assert_eq!(
        db.get_property("stats.compactions_completed").as_deref(),
        Some("0")
    );

    db.compact_range(Some(b"m"), Some(b"m")).unwrap();
    db.compact_range(Some(b"r"), Some(b"c")).unwrap();

    assert_eq!(
        db.get_property("stats.flushes_completed").as_deref(),
        Some("1"),
        "empty or inverted [begin, end) must not flush the active memtable"
    );
    assert_eq!(
        db.get_property("stats.compactions_completed").as_deref(),
        Some("0"),
        "empty or inverted [begin, end) must not compact spanning SSTs"
    );
    assert_eq!(db.get_property("num-files-at-level0").as_deref(), Some("1"));
    assert_eq!(db.get(b"a").unwrap().as_deref(), Some(b"va".as_slice()));
    assert_eq!(db.get(b"m").unwrap().as_deref(), Some(b"vm".as_slice()));
    assert_eq!(db.get(b"z").unwrap().as_deref(), Some(b"vz".as_slice()));
}

/// No user key sorts below the empty key, so `[None, Some(b""))` is empty.
/// `compact_range` must return before flushing the active memtable or
/// selecting files, exactly like `(Some(b""), Some(b""))`.
#[test]
fn unbounded_lower_empty_compact_range_does_not_flush_or_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());
    db.put(b"", b"empty").unwrap();
    db.put(b"a", b"va").unwrap();

    assert_eq!(
        db.get_property("stats.flushes_completed").as_deref(),
        Some("0")
    );

    db.compact_range(None, Some(b"")).unwrap();

    assert_eq!(
        db.get_property("stats.flushes_completed").as_deref(),
        Some("0"),
        "empty [None, Some(b\"\")) must not flush the active memtable"
    );
    assert_eq!(
        db.get_property("stats.compactions_completed").as_deref(),
        Some("0"),
        "empty [None, Some(b\"\")) must not compact files"
    );
    assert_eq!(db.get(b"").unwrap().as_deref(), Some(b"empty".as_slice()));
    assert_eq!(db.get(b"a").unwrap().as_deref(), Some(b"va".as_slice()));

    // Repeat with an installed spanning SST and an unflushed key at its
    // lower edge: the call must neither flush nor rewrite the SST.
    db.flush().unwrap();
    db.put(b"", b"replacement").unwrap();
    assert_eq!(
        db.get_property("stats.flushes_completed").as_deref(),
        Some("1")
    );

    db.compact_range(None, Some(b"")).unwrap();

    assert_eq!(
        db.get_property("stats.flushes_completed").as_deref(),
        Some("1"),
        "empty [None, Some(b\"\")) must not flush the active memtable"
    );
    assert_eq!(
        db.get_property("stats.compactions_completed").as_deref(),
        Some("0"),
        "empty [None, Some(b\"\")) must not rewrite the spanning SST"
    );
    assert_eq!(db.get_property("num-files-at-level0").as_deref(), Some("1"));
    assert_eq!(
        db.get(b"").unwrap().as_deref(),
        Some(b"replacement".as_slice())
    );
    assert_eq!(db.get(b"a").unwrap().as_deref(), Some(b"va".as_slice()));
}

#[test]
fn manifest_geometry_precedes_repair_and_read_only_adopts_it() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DbOptions::default().with_num_levels(3).with_prefix_len(2);
    let db = DB::open(opts.clone(), dir.path()).unwrap();
    db.put(b"ab", b"value").unwrap();
    db.close().unwrap();
    let manifest = std::fs::read_to_string(dir.path().join("CURRENT")).unwrap();
    let path = dir.path().join(manifest.trim());
    let before = std::fs::read(&path).unwrap();
    let mut tail = before.clone();
    tail.extend([1, 2]);
    std::fs::write(&path, &tail).unwrap();
    for wrong in [opts.clone().with_num_levels(4), opts.with_prefix_len(3)] {
        assert_eq!(
            DB::open(wrong, dir.path()).err().unwrap().kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(std::fs::read(&path).unwrap(), tail);
    }
    let ro = DB::open_read_only(dir.path()).unwrap();
    assert_eq!(ro.get(b"ab").unwrap().unwrap(), b"value");
    assert_eq!(std::fs::read(path).unwrap(), tail);
}

#[test]
fn native_v5_store_recovers_and_accepts_new_writes() {
    use std::{fs, path::Path};

    fn check_rows(db: &DB, expected: &[(&[u8], &[u8])]) {
        let mut iter = db.iter().unwrap();
        for &(key, value) in expected {
            assert_eq!(db.get(key).unwrap().as_deref(), Some(value));
            assert_eq!(iter.step_next().unwrap(), Some((key, value)));
        }
        assert!(iter.step_next().unwrap().is_none());
        for deleted in [b"p:b", b"p:c"] {
            assert_eq!(db.get(deleted).unwrap(), None);
        }
    }

    // Generated by MMDB 5.0.1 at e0e490d. Version 5.0.0 at 828e47a produced identical files.
    // The producer flushed p:a through p:e with the same 160-byte value and LZ4 compression.
    // One WalSync batch overwrote p:a, deleted p:b and [p:c, p:e), restored p:d, and added p:w.
    // The producer exited without closing, leaving the batch in the active WAL.
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/v5.0.1");
    let dir = tempfile::tempdir().unwrap();
    for entry in fs::read_dir(fixture).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), dir.path().join(entry.file_name())).unwrap();
    }
    let mut rows: Vec<(&[u8], &[u8])> = vec![
        (b"p:a", b"overwritten"),
        (b"p:d", b"restored"),
        (b"p:e", &[b's'; 160]),
        (b"p:w", b"WAL only"),
    ];
    let reader = DB::open_read_only(dir.path()).unwrap();
    check_rows(&reader, &rows);
    reader.close().unwrap();

    let options = DbOptions::default()
        .with_create_if_missing(false)
        .with_num_levels(3)
        .with_prefix_len(2);
    let writer = DB::open(options.clone(), dir.path()).unwrap();
    check_rows(&writer, &rows);
    writer.put(b"p:x", b"new").unwrap();
    writer.flush().unwrap();
    writer.compact().unwrap();
    writer.close().unwrap();

    rows.push((b"p:x", b"new"));
    let reopened = DB::open(options, dir.path()).unwrap();
    check_rows(&reopened, &rows);
}

#[test]
fn native_v5_store_with_overlapping_sst_range_deletions_recovers_and_upgrades() {
    use std::{fs, path::Path};

    fn check_rows(db: &DB, expected: &[(&[u8], &[u8])]) {
        let mut iter = db.iter().unwrap();
        for &(key, value) in expected {
            assert_eq!(db.get(key).unwrap().as_deref(), Some(value));
            assert_eq!(iter.step_next().unwrap(), Some((key, value)));
        }
        assert!(iter.step_next().unwrap().is_none());
        for deleted in [b"p:a", b"p:b", b"p:c"] {
            assert_eq!(db.get(deleted).unwrap(), None);
        }
    }

    // Generated by MMDB 5.0.1 at e0e490d: p:a..p:e flushed to SST 000004,
    // followed by overlapping range deletions [p:a, p:c) and [p:b, p:d) flushed
    // to SST 000006 (whose v5 MANIFEST largest_key records p:b while the final
    // emitted range interval starts at p:c).
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/v5.0.1-rangedel");
    let dir = tempfile::tempdir().unwrap();
    for entry in fs::read_dir(fixture).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), dir.path().join(entry.file_name())).unwrap();
    }
    let mut rows: Vec<(&[u8], &[u8])> = vec![(b"p:d", b"val"), (b"p:e", b"val")];

    let reader = DB::open_read_only(dir.path()).unwrap();
    check_rows(&reader, &rows);
    reader.close().unwrap();

    let options = DbOptions::default()
        .with_create_if_missing(false)
        .with_num_levels(3)
        .with_prefix_len(2);
    let writer = DB::open(options.clone(), dir.path()).unwrap();
    check_rows(&writer, &rows);
    writer.put(b"p:x", b"new").unwrap();
    writer.flush().unwrap();
    writer.compact().unwrap();
    writer.close().unwrap();

    rows.push((b"p:x", b"new"));
    let reopened = DB::open(options, dir.path()).unwrap();
    check_rows(&reopened, &rows);
    reopened.close().unwrap();
}

#[test]
fn snapshot_and_pins_survive_rotation_compaction_and_close() {
    let dir = tempfile::tempdir().unwrap();
    let other_dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());
    let other = make_db(other_dir.path());
    db.put(b"k", b"old").unwrap();
    let shared = db.arc_snapshot();
    let cloned = shared.clone();
    let mem_pin = shared.read_options();
    let pin = db.get_pinned_with_options(&mem_pin, b"k").unwrap().unwrap();
    drop(shared);
    db.flush().unwrap();
    let uncached = cloned.read_options().with_fill_cache(false);
    let block_pin = db
        .get_pinned_with_options(&uncached, b"k")
        .unwrap()
        .unwrap();
    db.delete_range(b"a", b"z").unwrap();
    db.put(b"k", b"new").unwrap();
    db.compact().unwrap();
    assert_eq!(
        db.get_with_options(&uncached, b"k").unwrap().unwrap(),
        b"old"
    );
    assert!(db.contains_key_with_options(&uncached, b"k").unwrap());
    assert_eq!(
        other.get_with_options(&uncached, b"k").unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        other.iter_with_options(&uncached).err().unwrap().kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(cloned.get(b"k").unwrap().unwrap(), b"old");
    assert_eq!(cloned.get_pinned(b"k").unwrap().unwrap().as_ref(), b"old");
    assert!(cloned.contains_key(b"k").unwrap());
    assert_eq!(
        cloned
            .iter_with_prefix(b"k")
            .unwrap()
            .step_next()
            .unwrap()
            .unwrap()
            .1,
        b"old"
    );
    db.close().unwrap();
    assert_eq!(
        db.get_with_options(&uncached, b"k").unwrap_err().kind(),
        ErrorKind::DbClosed
    );
    drop(db);
    assert_eq!(cloned.get(b"k").unwrap_err().kind(), ErrorKind::DbClosed);
    let reopened = make_db(dir.path());
    assert_eq!(reopened.get(b"k").unwrap().unwrap(), b"new");
    std::thread::spawn(move || {
        assert_eq!(pin.as_ref(), b"old");
        assert_eq!(block_pin.into_vec(), b"old");
    })
    .join()
    .unwrap();
}

#[test]
fn block_property_filters_apply_after_mvcc_in_both_directions() {
    use mmdb::{BidiIterator, BlockPropertyCollector, BlockPropertyFilter};
    use std::sync::Arc;
    #[derive(Default)]
    struct PrefixA(bool);
    impl BlockPropertyCollector for PrefixA {
        fn add(&mut self, key: &[u8]) {
            self.0 |= key.starts_with(b"a");
        }
        fn finish_block(&mut self) -> Vec<u8> {
            vec![std::mem::take(&mut self.0) as u8]
        }
        fn name(&self) -> &str {
            "prefix-a"
        }
    }
    impl BlockPropertyFilter for PrefixA {
        fn should_skip(&self, props: &[u8]) -> bool {
            props == [0]
        }
        fn key_matches(&self, key: &[u8]) -> bool {
            key.starts_with(b"a")
        }
        fn name(&self) -> &str {
            "prefix-a"
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(
        DbOptions::default()
            .with_block_property_collectors(vec![Arc::new(|| Box::new(PrefixA::default()))]),
        dir.path(),
    )
    .unwrap();
    for k in [b"a0", b"a1", b"b0", b"b1"] {
        db.put(k, k).unwrap();
    }
    db.compact().unwrap();
    let snap = db.snapshot();
    db.put(b"b0", b"overwrite").unwrap();
    db.delete(b"b1").unwrap();
    db.flush().unwrap();
    db.delete(b"a0").unwrap();
    db.put(b"a1", b"new").unwrap();
    db.put(b"a2", b"mem").unwrap();
    let opts =
        ReadOptions::default().with_block_property_filters(vec![Arc::new(PrefixA::default())]);
    let now = db.iter_with_options(&opts).unwrap().collect::<Vec<_>>();
    assert_eq!(
        now,
        [
            (b"a1".to_vec(), b"new".to_vec()),
            (b"a2".to_vec(), b"mem".to_vec())
        ]
    );
    assert_eq!(
        db.get_with_options(&opts, b"b0").unwrap().unwrap(),
        b"overwrite"
    );
    let mut old = BidiIterator::lazy(db.iter_with_options(&opts.with_snapshot(&snap)).unwrap());
    assert_eq!(
        old.step_prev().unwrap(),
        Some((b"a1".as_slice(), b"a1".as_slice()))
    );
    assert_eq!(
        old.step_next().unwrap(),
        Some((b"a0".as_slice(), b"a0".as_slice()))
    );
    assert!(old.step_next().unwrap().is_none());
}

#[test]
fn lending_cursor_honors_bounds_and_explicit_seek_in_both_directions() {
    let dir = tempfile::tempdir().unwrap();
    let db = make_db(dir.path());
    for key in [b"a", b"b", b"c", b"d"] {
        db.put(key, key).unwrap();
    }
    for persisted in [false, true] {
        if persisted {
            db.flush().unwrap();
        }
        let opts = ReadOptions::default()
            .with_iterate_lower_bound(b"b")
            .with_iterate_upper_bound(b"d");
        let mut iter = db.iter_with_options(&opts).unwrap();
        assert_eq!(iter.step_prev().unwrap().unwrap().0, b"c");
        assert_eq!(iter.step_prev().unwrap().unwrap().0, b"b");
        assert!(iter.step_prev().unwrap().is_none());
        iter.seek_to_first();
        assert_eq!(iter.step_prev().unwrap().unwrap().0, b"b");
        assert_eq!(iter.step_next().unwrap().unwrap().0, b"c");
        iter.seek(b"b");
        assert_eq!(iter.step_next().unwrap().unwrap().0, b"b");
        assert_eq!(iter.step_next().unwrap().unwrap().0, b"c");
        assert_eq!(iter.step_prev().unwrap().unwrap().0, b"b");
    }
}
