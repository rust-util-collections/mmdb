//! Bottommost sorted bulk ingestion (`DB::ingest_sorted`).

use super::*;

#[cfg(test)]
thread_local! {
    static AFTER_INGEST_INSTALL: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

struct WriteLeaderGuard<'a>(&'a DB);

impl Drop for WriteLeaderGuard<'_> {
    fn drop(&mut self) {
        self.0.release_write_leadership();
    }
}

fn version_overlaps_user_range(
    version: &crate::manifest::version::Version,
    min_key: &[u8],
    max_key: &[u8],
) -> bool {
    for level in 0..version.num_levels {
        for tf in version.level_files(level) {
            let s = types::user_key(&tf.meta.smallest_key);
            let l = types::user_key(&tf.meta.largest_key);
            if s <= max_key && l >= min_key {
                return true;
            }
            if tf.meta.has_range_deletions
                && tf
                    .reader
                    .range_partition_extents()
                    .any(|(begin, end)| begin <= max_key && end > min_key)
            {
                return true;
            }
        }
    }
    false
}

fn inner_overlaps_user_range(inner: &DBInner, min_key: &[u8], max_key: &[u8]) -> bool {
    if inner
        .active_memtable
        .overlaps_user_key_range(min_key, max_key)
    {
        return true;
    }
    if inner
        .immutable_memtables
        .iter()
        .any(|m| m.overlaps_user_key_range(min_key, max_key))
    {
        return true;
    }
    version_overlaps_user_range(&inner.versions.current(), min_key, max_key)
}

fn validate_ingest_entry(key: &[u8], val: &[u8]) -> Result<()> {
    if key.len() > types::MAX_USER_KEY_SIZE {
        return Err(Error::invalid_argument(format!(
            "key size exceeds maximum {}",
            types::MAX_USER_KEY_SIZE
        )));
    }
    if key.len().saturating_add(val.len()) > types::MAX_WRITE_ENTRY_SIZE {
        return Err(Error::invalid_argument(
            "ingest_sorted entry exceeds maximum write entry size",
        ));
    }
    Ok(())
}

impl DB {
    fn ingest_build_opts(&self, target_level: usize) -> TableBuildOptions {
        let compression = if !self.options.compression_per_level.is_empty()
            && target_level < self.options.compression_per_level.len()
        {
            self.options.compression_per_level[target_level]
        } else {
            self.options.compression
        };
        TableBuildOptions {
            block_size: self.options.block_size,
            block_restart_interval: self.options.block_restart_interval,
            bloom_bits_per_key: self.options.bloom_bits_for_level(target_level),
            prefix_bloom_bits_per_key: Some(self.options.bloom_bits_per_key),
            compression,
            prefix_len: self.options.prefix_len,
            block_property_collectors: self
                .options
                .block_property_collectors
                .iter()
                .map(|f| f())
                .collect(),
        }
    }

    /// Stream strictly ascending `(key, value)` pairs directly into bottommost
    /// (`num_levels - 1`) SST files without writing to the WAL or MemTable.
    ///
    /// Returns the number of ingested entries. An empty iterator is a no-op
    /// returning `Ok(0)`.
    ///
    /// # Preconditions & Errors
    ///
    /// - Keys must be strictly ascending (`prev_key < key`); duplicate or
    ///   out-of-order keys return [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument).
    /// - Keys and values must obey [`MAX_USER_KEY_SIZE`](crate::types::MAX_USER_KEY_SIZE)
    ///   and [`MAX_WRITE_ENTRY_SIZE`](crate::types::MAX_WRITE_ENTRY_SIZE)
    ///   (`InvalidArgument`).
    /// - The entire `[min_key, max_key]` span must be disjoint from active
    ///   and immutable memtable entries and tombstones, and from every live
    ///   SST's key range and range-deletion partition extents (`InvalidArgument`).
    /// - A failure before MANIFEST installation discards the staged SSTs.
    ///   If confirming MANIFEST durability fails after installation, MMDB
    ///   retains the referenced files and latches a background error.
    /// - All rows share one fresh sequence. Snapshots with an earlier
    ///   sequence retain their previous view.
    /// - The input iterator and its items may read this DB. Calling a write,
    ///   flush, WAL fence, explicit compaction, or close on the same DB from
    ///   an input callback returns `InvalidArgument`.
    pub fn ingest_sorted<I, K, V>(&self, iter: I) -> Result<u64>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        self.check_writable().ctx()?;
        let _maintenance = self.begin_maintenance()?;
        let _leader = {
            let mut barrier = self.acquire_write_barrier();
            self.check_writable().ctx()?;
            barrier.claim_leadership();
            WriteLeaderGuard(self)
        };

        // Input conversion, iteration, AsRef and destructors can run caller code
        // while we own write leadership. Cover them all with the callback guard.
        let _build = self.read.builds.enter();
        let mut iter = iter.into_iter();
        let Some(first_item) = iter.next() else {
            return Ok(0);
        };

        let first_k = first_item.0.as_ref();
        validate_ingest_entry(first_k, first_item.1.as_ref())?;

        let (ingest_seq, file_numbers) = {
            let inner = self.inner.lock();
            if inner_overlaps_user_range(&inner, first_k, first_k) {
                return Err(Error::invalid_argument(
                    "ingest_sorted key range overlaps existing database state",
                ));
            }
            let seq = self.sequence.load(Ordering::Acquire);
            if seq > MAX_SEQUENCE_NUMBER {
                return Err(Error::invalid_argument("sequence number space exhausted"));
            }
            (seq, inner.versions.file_numbers.clone())
        };

        let target_level = self.options.num_levels - 1;
        let target_file_size = self.options.target_file_size_base.max(1);
        let pending = PendingSsts::new(&self.storage_path, &file_numbers);
        let trailer = (!types::pack_sequence_and_type(ingest_seq, ValueType::Value)).to_be_bytes();

        let mut min_key: Option<Vec<u8>> = None;
        let mut prev_key: Option<Vec<u8>> = None;
        let mut ikey_buf = Vec::new();
        let mut current_builder: Option<(u64, TableBuilder, u64)> = None;
        let mut outputs: Vec<FileMetaData> = Vec::new();
        let mut count = 0u64;
        let mut total_user_bytes = 0u64;

        for (k_item, v_item) in std::iter::once(first_item).chain(iter) {
            let k = k_item.as_ref();
            let v = v_item.as_ref();
            validate_ingest_entry(k, v)?;
            if let Some(ref prev) = prev_key
                && k <= prev.as_slice()
            {
                return Err(Error::invalid_argument(
                    "ingest_sorted keys must be strictly ascending",
                ));
            }

            if let Some((_, ref b, cur_bytes)) = current_builder
                && (cur_bytes >= target_file_size
                    || b.projected_meta_size() >= META_BLOCK_SPLIT_THRESHOLD)
            {
                let (num, b, _) = current_builder.take().unwrap();
                outputs.push(flush::file_metadata((num, b.finish().ctx()?)));
            }

            if current_builder.is_none() {
                let num = pending.allocate().ctx()?;
                let sst_path = self.storage_path.join(format!("{num:06}.sst"));
                let b = TableBuilder::new(&sst_path, self.ingest_build_opts(target_level)).ctx()?;
                current_builder = Some((num, b, 0));
            }

            ikey_buf.clear();
            ikey_buf.extend_from_slice(k);
            ikey_buf.extend_from_slice(&trailer);

            let (_, b, cur_bytes) = current_builder.as_mut().unwrap();
            b.add(&ikey_buf, v).ctx()?;
            *cur_bytes = cur_bytes.saturating_add((ikey_buf.len() + v.len()) as u64);

            if min_key.is_none() {
                min_key = Some(k.to_vec());
            }
            let pk = prev_key.get_or_insert_with(Vec::new);
            pk.clear();
            pk.extend_from_slice(k);
            count += 1;
            total_user_bytes = total_user_bytes.saturating_add((k.len() + v.len()) as u64);
        }

        if let Some((num, b, _)) = current_builder.take() {
            outputs.push(flush::file_metadata((num, b.finish().ctx()?)));
        }

        let min_k = min_key.as_deref().expect("non-empty ingest");
        let max_k = prev_key.as_deref().expect("non-empty ingest");

        if inner_overlaps_user_range(&self.inner.lock(), min_k, max_k) {
            return Err(Error::invalid_argument(
                "ingest_sorted key range overlaps existing database state",
            ));
        }

        let synced = sync_new_sst_parent_dir(&self.dir_sync, &self.read.manifest_poisoned)
            .inspect_err(|e| self.fail_stop_if_manifest_poisoned("ingest_sorted", e))?;
        let tables =
            VersionSet::prepare_tables(&self.storage_path, Some(&self.table_cache), &outputs)?;

        let (manifest_handle, claim) = {
            let mut inner = self.inner.lock();
            if let Err(e) = self.read.check_usable() {
                for m in &outputs {
                    self.table_cache.evict(m.number);
                }
                return Err(e);
            }
            if inner_overlaps_user_range(&inner, min_k, max_k) {
                for m in &outputs {
                    self.table_cache.evict(m.number);
                }
                return Err(Error::invalid_argument(
                    "ingest_sorted key range overlaps existing database state",
                ));
            }
            let mut edit = VersionEdit::new();
            edit.set_last_sequence(ingest_seq);
            edit.set_next_file_number(inner.versions.next_file_number());
            for meta in &outputs {
                edit.add_file(target_level as u32, meta.clone());
            }
            if let Err(e) = inner.versions.apply_with_tables(edit, synced, Some(tables)) {
                drop(inner);
                for m in &outputs {
                    self.table_cache.evict(m.number);
                }
                self.fail_stop_if_manifest_poisoned("ingest_sorted", &e);
                return Err(e).ctx();
            }
            pending.keep();
            self.sequence.store(ingest_seq + 1, Ordering::Release);
            // Snapshots can still register at the pre-ingest sequence while
            // the MANIFEST sync runs. Keep compaction from picking these files
            // with an older snapshot list and zeroing their sequence numbers.
            let claim = CompactionClaim {
                claims: self.compacting_files.clone(),
                numbers: outputs.iter().map(|m| m.number).collect(),
            };
            claim.claims.lock().extend(claim.numbers.iter().copied());
            (inner.versions.manifest_sync_handle(), claim)
        };

        #[cfg(test)]
        if let Some(hook) = AFTER_INGEST_INSTALL.take() {
            hook();
        }
        if let Err(e) = confirm_manifest_durable(&manifest_handle, &self.read.manifest_poisoned) {
            self.set_bg_error(format!("ingest_sorted manifest sync failed: {e}"));
            return Err(e).ctx();
        }

        {
            let mut inner = self.inner.lock();
            inner
                .ingest_ceiling
                .store(ingest_seq - 1, Ordering::Release);
            inner.ingest_ceiling = Arc::new(AtomicU64::new(MAX_SEQUENCE_NUMBER));
            self.install_super_version(&inner);
            self.read
                .committed_sequence
                .store(ingest_seq, Ordering::Release);
            self.read.stats.record_write(total_user_bytes);
        }
        drop(claim);
        drop(_build);
        drop(_leader);
        let first_user_key = types::user_key(
            &outputs
                .first()
                .expect("nonempty ingest outputs")
                .smallest_key,
        );
        let last_user_key =
            types::user_key(&outputs.last().expect("nonempty ingest outputs").largest_key);
        self.prune_settled_dead_keys(Some(DEAD_KEY_PRUNE_PER_FLUSH), None, None);
        let span_owed = {
            let _dead = self.dead_keys.read();
            self.dead_key_sweep
                .owed_in_inclusive_range(first_user_key, last_user_key)
        };
        if !span_owed.is_empty() {
            self.prune_settled_candidates(span_owed);
        }
        if super::flush::rearm_dead_key_sweep_if(&self.dead_keys, &self.dead_key_sweep, |owed| {
            owed.iter()
                .any(|k| k.as_slice() >= first_user_key && k.as_slice() <= last_user_key)
        }) {
            self.read.signal_compaction();
        }

        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorKind;

    #[test]
    fn ingest_sorted_protects_unpublished_files_from_compaction() {
        use std::{sync::mpsc, thread};

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions::default()
                .with_num_levels(2)
                .with_target_file_size_base(1),
            dir.path(),
        )
        .unwrap();
        let (installed_tx, installed_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        thread::scope(|scope| {
            let db = &db;
            let ingest = scope.spawn(move || {
                AFTER_INGEST_INSTALL.set(Some(Box::new(move || {
                    installed_tx.send(()).unwrap();
                    resume_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                })));
                db.ingest_sorted([(b"a", b"1"), (b"b", b"2")])
            });
            installed_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            let snapshot = db.snapshot();
            let files_protected = {
                let inner = db.inner.lock();
                let version = inner.versions.current();
                let claimed = db.compacting_files.lock();
                let files = version.level_files(1);
                files.len() == 2 && files.iter().all(|f| claimed.contains(&f.meta.number))
            };
            let compact = scope.spawn(|| db.compact());
            resume_tx.send(()).unwrap();
            assert_eq!(ingest.join().unwrap().unwrap(), 2);
            compact.join().unwrap().unwrap();
            assert!(
                files_protected,
                "compaction could pick an unpublished ingest"
            );
            assert!(db.compacting_files.lock().is_empty());
            for (key, value) in [(b"a", b"1"), (b"b", b"2")] {
                assert_eq!(snapshot.get(key).unwrap(), None);
                assert_eq!(db.get(key).unwrap().as_deref(), Some(value.as_slice()));
            }
        });
    }

    #[test]
    fn ingest_sorted_sync_failure_releases_claims_and_retains_referenced_files() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default().with_num_levels(2), dir.path()).unwrap();
        AFTER_INGEST_INSTALL.set(Some(Box::new(|| {
            crate::wal::writer::FAIL_NEXT_SYNC.set(true);
        })));
        assert_eq!(
            db.ingest_sorted([(b"a", b"v")]).unwrap_err().kind(),
            ErrorKind::Io
        );
        assert_eq!(db.get(b"a").unwrap_err().kind(), ErrorKind::Background);
        assert!(db.compacting_files.lock().is_empty());
        let version = db.inner.lock().versions.current();
        let files = version.level_files(1);
        assert_eq!(files.len(), 1);
        let number = files[0].meta.number;
        assert!(dir.path().join(format!("{number:06}.sst")).exists());
    }

    #[test]
    fn ingest_sorted_guards_input_callbacks_and_permits_reads() {
        struct Rows<'a>(&'a DB);
        struct Key<'a>(&'a DB);

        impl AsRef<[u8]> for Key<'_> {
            fn as_ref(&self) -> &[u8] {
                // A snapshot registers under inner. Detect an accidental
                // lock held across AsRef without hanging this regression test.
                assert!(
                    self.0
                        .inner
                        .try_lock_for(std::time::Duration::from_secs(5))
                        .is_some()
                );
                assert!(self.0.snapshot().get(b"source").unwrap().is_some());
                b"target"
            }
        }

        impl<'a> IntoIterator for Rows<'a> {
            type Item = (Key<'a>, &'static [u8]);
            type IntoIter = std::vec::IntoIter<Self::Item>;

            fn into_iter(self) -> Self::IntoIter {
                assert!(self.0.read.builds.contains_current_thread());
                assert_eq!(
                    self.0.close().unwrap_err().kind(),
                    ErrorKind::InvalidArgument
                );
                vec![(Key(self.0), b"v".as_slice())].into_iter()
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.put(b"source", b"v").unwrap();
        assert_eq!(db.ingest_sorted(Rows(&db)).unwrap(), 1);
        let first = std::iter::once_with(|| {
            assert!(db.read.builds.contains_current_thread());
            assert_eq!(
                db.put(b"nested", b"v").unwrap_err().kind(),
                ErrorKind::InvalidArgument
            );
            (b"z", b"v")
        });
        assert_eq!(db.ingest_sorted(first).unwrap(), 1);
        assert!(db.get(b"nested").unwrap().is_none());
        db.put(b"after", b"ok").unwrap();
    }

    #[test]
    fn ingest_sorted_splits_into_bottommost_level_with_zero_wal_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions::default()
            .with_num_levels(4)
            .with_target_file_size_base(4096);
        let db = DB::open(opts.clone(), dir.path()).unwrap();

        // Empty iterator is a no-op.
        let empty: Vec<(&[u8], &[u8])> = Vec::new();
        assert_eq!(db.ingest_sorted(empty).unwrap(), 0);
        assert_eq!(db.read.current_sequence(), 0);

        let rows: Vec<(Vec<u8>, Vec<u8>)> = (0..120u32)
            .map(|i| (format!("key_{i:05}").into_bytes(), vec![b'v'; 128]))
            .collect();
        let count = db
            .ingest_sorted(rows.iter().map(|(k, v)| (k.as_slice(), v.as_slice())))
            .unwrap();
        assert_eq!(count, 120);

        // Installed directly into L3 (`num_levels - 1`) across multiple SSTs,
        // with L0..L2 empty and zero WAL bytes written.
        {
            let inner = db.inner.lock();
            let v = inner.versions.current();
            for level in 0..3 {
                assert!(v.level_files(level).is_empty());
            }
            assert!(
                v.level_files(3).len() >= 3,
                "expected target_file_size_base splits in L3, got {}",
                v.level_files(3).len()
            );
            let wal_path = dir.path().join(format!("{:06}.wal", inner.wal_number));
            assert_eq!(
                fs::metadata(wal_path).unwrap().len(),
                0,
                "ingest_sorted must write 0 WAL bytes"
            );
        }

        db.close().unwrap();
        let reopened = DB::open_read_only(dir.path()).unwrap();
        let got: Vec<(Vec<u8>, Vec<u8>)> = reopened.iter().unwrap().collect();
        assert_eq!(got, rows);
    }

    #[test]
    fn ingest_sorted_preserves_snapshots_and_rejects_unsorted_or_overlapping_ranges() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default().with_num_levels(3), dir.path()).unwrap();

        db.put(b"b_mem", b"1").unwrap();
        db.delete_range(b"d_begin", b"d_end").unwrap();
        db.flush().unwrap();
        db.put(b"m_active", b"2").unwrap();
        db.delete_range(b"p_begin", b"p_end").unwrap();

        let snap_before = db.snapshot();

        // 1. Out-of-order and duplicate keys fail with InvalidArgument and leave no orphan SSTs.
        for bad in [
            vec![(b"z2".as_slice(), b"v".as_slice()), (b"z1", b"v")],
            vec![(b"z1".as_slice(), b"v1".as_slice()), (b"z1", b"v2")],
        ] {
            assert_eq!(
                db.ingest_sorted(bad).unwrap_err().kind(),
                ErrorKind::InvalidArgument
            );
        }

        // 2. Overlaps against SST point keys, SST range tombstones, active memtable points,
        //    and active memtable range tombstones all fail with InvalidArgument.
        for overlapping in [
            vec![(b"b_mem".as_slice(), b"x".as_slice())],
            vec![(b"d_begin\x00".as_slice(), b"x".as_slice())],
            vec![(b"m_active".as_slice(), b"x".as_slice())],
            vec![(b"p_begin\x00".as_slice(), b"x".as_slice())],
            vec![(b"a_lo".as_slice(), b"x".as_slice()), (b"c_hi", b"y")],
        ] {
            assert_eq!(
                db.ingest_sorted(overlapping).unwrap_err().kind(),
                ErrorKind::InvalidArgument
            );
        }

        // 3. Disjoint spans (`a_*` before `b_mem`, and `z_*` after `p_end`) succeed,
        //    while `snap_before` remains isolated from both post-snapshot ingests.
        assert_eq!(
            db.ingest_sorted([(b"a_01", b"va1"), (b"a_02", b"va2")])
                .unwrap(),
            2
        );
        assert_eq!(
            db.ingest_sorted([(b"z_01", b"vz1"), (b"z_02", b"vz2")])
                .unwrap(),
            2
        );

        assert_eq!(snap_before.get(b"a_01").unwrap(), None);
        assert_eq!(snap_before.get(b"z_01").unwrap(), None);
        assert_eq!(
            snap_before.get(b"b_mem").unwrap().as_deref(),
            Some(b"1".as_slice())
        );

        assert_eq!(db.get(b"a_01").unwrap().as_deref(), Some(b"va1".as_slice()));
        assert_eq!(db.get(b"z_02").unwrap().as_deref(), Some(b"vz2".as_slice()));

        // Verify no orphan SSTs were left behind by the rejected ingests.
        let live_ssts: usize = {
            let v = db.inner.lock().versions.current();
            (0..v.num_levels).map(|l| v.level_files(l).len()).sum()
        };
        let disk_ssts = fs::read_dir(dir.path())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .ok()
                    .is_some_and(|e| e.path().extension().is_some_and(|x| x == "sst"))
            })
            .count();
        assert_eq!(disk_ssts, live_ssts);
    }

    #[test]
    fn ingest_sorted_isolates_concurrent_pre_ingest_super_version_from_later_writes() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.put(b"b", b"1").unwrap();

        let (pinned_tx, pinned_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let db_ref = &db;
            let reader = scope.spawn(move || {
                super::super::AFTER_READ_VIEW.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        pinned_tx.send(()).unwrap();
                        resume_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                    }));
                });
                db_ref.iter().unwrap().collect::<Vec<_>>()
            });

            pinned_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            assert_eq!(db.ingest_sorted([(b"a", b"1")]).unwrap(), 1);
            db.delete(b"b").unwrap();
            db.put(b"c", b"2").unwrap();
            resume_tx.send(()).unwrap();

            let rows = reader.join().unwrap();
            assert_eq!(rows, vec![(b"b".to_vec(), b"1".to_vec())]);
        });

        assert_eq!(
            db.iter().unwrap().collect::<Vec<_>>(),
            vec![
                (b"a".to_vec(), b"1".to_vec()),
                (b"c".to_vec(), b"2".to_vec()),
            ]
        );
    }

    #[test]
    fn ingest_sorted_dir_sync_poison_immediately_wakes_flush_queue_waiters() {
        use std::{sync::mpsc, thread, time::Instant};

        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            DB::open(
                DbOptions::default()
                    .with_num_levels(2)
                    .with_write_buffer_size(8 << 10)
                    .with_max_immutable_memtables(1)
                    .with_l0_compaction_trigger(usize::MAX),
                dir.path(),
            )
            .unwrap(),
        );

        let (flush_started_tx, flush_started_rx) = mpsc::channel();
        let (flush_release_tx, flush_release_rx) = mpsc::channel();
        db.flush_queue.on_next_build(move || {
            flush_started_tx.send(()).unwrap();
            let _ = flush_release_rx.recv_timeout(Duration::from_secs(5));
        });

        db.put(b"a_gen1", &[b'x'; 9000]).unwrap();
        flush_started_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap();

        let (entered_tx, entered_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let db_writer = Arc::clone(&db);
        let writer = thread::spawn(move || {
            entered_tx.send(()).unwrap();
            let _ = done_tx.send(db_writer.put(b"b_blocked", b"v"));
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while !db.flush_queue.notify_waiter_for_test() {
            assert!(
                Instant::now() < deadline,
                "writer did not park on FlushQueue"
            );
            thread::sleep(Duration::from_millis(2));
        }

        crate::manifest::version_set::FAIL_NEXT_SST_DIR_SYNC.with(|f| f.set(true));
        assert_eq!(
            db.ingest_sorted([(b"z_ingest", b"v")]).unwrap_err().kind(),
            ErrorKind::Io
        );

        let blocked_res = done_rx
            .recv_timeout(Duration::from_millis(400))
            .expect("FlushQueue waiter stayed blocked after ingest_sorted poisoned MANIFEST");
        assert_eq!(blocked_res.unwrap_err().kind(), ErrorKind::Background);

        let _ = flush_release_tx.send(());
        writer.join().unwrap();
    }
}
