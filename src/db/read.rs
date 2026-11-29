//! Read resources shared by the DB handle and in-flight snapshot reads.
//! Snapshot registrations retain only a weak reference to this state.
use super::*;
use crate::{
    manifest::version::TableFile,
    pinned::PointValue,
    sst::table_reader::{GroupedPointBlocks, PointProbe},
    types::MAX_GROUPED_READ_KEYS,
};
use smallvec::SmallVec;

pub(super) struct ReadState {
    /// Whether this handle was opened without write capability.
    pub(super) read_only: bool,
    /// Last sequence number committed and visible to readers/snapshots.
    pub(super) committed_sequence: Arc<AtomicU64>,
    pub(super) closed: AtomicBool,
    pub(super) db_id: u64,
    /// Fast-check flag for background errors (avoids Mutex lock on every read).
    pub(super) has_bg_error: Arc<AtomicBool>,
    /// Background error (e.g. WAL sync failure). Once set, all subsequent
    /// operations are rejected. Models RocksDB's background error state.
    pub(super) bg_error: Arc<Mutex<Option<String>>>,
    /// Shared view of `VersionSet::poisoned` (see `poison_flag`). Lets
    /// `check_usable` fail fast on a poisoned MANIFEST without locking
    /// `inner`, and lets sync sites that go through `manifest_sync_handle`
    /// poison the writer when durability cannot be confirmed.
    pub(super) manifest_poisoned: Arc<AtomicBool>,
    pub(super) stats: Arc<DbStats>,
    /// Notification condvar for compaction threads: (has_work, condvar).
    pub(super) compaction_notify: Arc<(Mutex<bool>, Condvar)>,
    /// Lock-free read snapshot (SuperVersion).
    /// Readers do a single atomic load. Writers swap atomically after
    /// memtable/version changes — no RwLock contention.
    pub(super) super_version: Arc<ArcSwap<SuperVersion>>,
    /// Read-triggered compaction hints accumulated from the get path, with
    /// at most one pending hint per sampled level while workers are busy.
    pub(super) read_compaction_hints: Arc<Mutex<Vec<CompactionHint>>>,
}

impl ReadState {
    pub(super) fn point_lookup<V: PointValue>(
        &self,
        options: &ReadOptions<'_>,
        key: &[u8],
    ) -> Result<Option<V>> {
        // Pin storage before choosing the committed read sequence.
        let sv = self.get_super_version();
        self.check_usable().ctx()?;
        let sequence = self.resolve_read_sequence(&sv, options.snapshot)?;
        let fill_index_cache = options.effective_fill_index_cache();
        let mut probe = PointProbe::new(key, sequence);
        let value: Option<V> =
            self.point_lookup_in_view(&sv, options, key, sequence, |file, tomb_seq| {
                file.reader.point_value_with_probe(
                    &mut probe,
                    tomb_seq,
                    options.fill_cache,
                    fill_index_cache,
                )
            })?;
        if let Some(v) = &value {
            self.stats.record_read((key.len() + v.byte_len()) as u64);
        }
        Ok(value)
    }

    pub(super) fn grouped_point_lookup(
        &self,
        options: &ReadOptions<'_>,
        keys: &[&[u8]],
    ) -> Result<Vec<Option<PinnedSlice>>> {
        if let [key] = keys {
            return Ok(vec![self.point_lookup(options, key)?]);
        }
        let view = self.get_super_version();
        self.check_usable().ctx()?;
        if keys.len() > MAX_GROUPED_READ_KEYS {
            return Err(Error::invalid_argument(format!(
                "grouped reads support at most {MAX_GROUPED_READ_KEYS} keys"
            )));
        }
        let sequence = self.resolve_read_sequence(&view, options.snapshot)?;
        let fill_index_cache = options.effective_fill_index_cache();
        let mut slots: SmallVec<[usize; MAX_GROUPED_READ_KEYS]> = (0..keys.len()).collect();
        slots.sort_unstable_by_key(|&slot| keys[slot]);
        let mut blocks = GroupedPointBlocks::default();
        let mut values: Vec<_> = (0..keys.len()).map(|_| None).collect();
        let mut returned_bytes = 0;
        for run in slots.chunk_by(|&a, &b| keys[a] == keys[b]) {
            let (&first, duplicates) = run.split_first().expect("nonempty key run");
            let key = keys[first];
            let mut probe = PointProbe::new(key, sequence);
            let value =
                self.point_lookup_in_view(&view, options, key, sequence, |file, tomb_seq| {
                    file.reader.grouped_point_value(
                        file.meta.number,
                        &mut probe,
                        tomb_seq,
                        options.fill_cache,
                        fill_index_cache,
                        &mut blocks,
                    )
                })?;
            if let Some(pin) = &value {
                returned_bytes += ((key.len() + pin.len()) * run.len()) as u64;
                for &slot in duplicates {
                    values[slot] = Some(pin.repin());
                }
            }
            values[first] = value;
        }
        if returned_bytes != 0 {
            self.stats.record_read(returned_bytes);
        }
        Ok(values)
    }

    fn point_lookup_in_view<V: PointValue>(
        &self,
        sv: &SuperVersion,
        options: &ReadOptions<'_>,
        key: &[u8],
        sequence: SequenceNumber,
        mut probe: impl FnMut(&TableFile, SequenceNumber) -> Result<Option<(Option<V>, SequenceNumber)>>,
    ) -> Result<Option<V>> {
        let mut tomb_seq = self.max_covering_tombstone_seq(
            key,
            sequence,
            &sv.active_memtable,
            &sv.immutable_memtables,
        );

        for mem in std::iter::once(&sv.active_memtable).chain(&sv.immutable_memtables) {
            if !mem.is_empty()
                && let Some((value, _seq)) = mem.point_value(key, sequence, tomb_seq)
            {
                return Ok(value);
            }
        }
        if tomb_seq > 0 {
            return Ok(None);
        }

        let version = &sv.version;
        for level in 0..version.num_levels {
            let files = version.level_files(level);
            // Tombstone ends may extend beyond the last point in an SST.
            // Check covering deletions before resolving any point at this level.
            for reader in version.range_readers(level) {
                if !reader
                    .range_deletion_bounds()
                    .is_some_and(|(begin, end)| begin <= key && key < end)
                {
                    continue;
                }
                #[cfg(test)]
                tests::RANGE_DIRECTORY_SEARCHES.with(|n| n.set(n.get() + 1));
                tomb_seq = tomb_seq.max(
                    reader
                        .covering_sequence(key, sequence, options.fill_cache)
                        .ctx()?,
                );
            }
            let candidates = if level == 0 {
                files
            } else {
                // L1+ has disjoint point-key ranges ordered by smallest key.
                let end = files.partition_point(|f| types::user_key(&f.meta.smallest_key) <= key);
                &files[end.saturating_sub(1)..end]
            };
            for file in candidates {
                if key < types::user_key(&file.meta.smallest_key)
                    || key > types::user_key(&file.meta.largest_key)
                {
                    continue;
                }
                if let Some((value, _seq)) = probe(file, tomb_seq).ctx()? {
                    if level >= 2 && self.stats.record_l2_read_sample(level) && !self.read_only {
                        self.check_read_compaction();
                    }
                    return Ok(value);
                }
            }
        }
        Ok(None)
    }

    pub(super) fn scan(
        &self,
        options: &ReadOptions<'_>,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        prefix: Option<&[u8]>,
        batch: Option<&WriteBatchWithIndex>,
    ) -> Result<DBIterator> {
        // Retain the sources before choosing a visibility sequence. Compaction
        // can replace those sources and discard their old versions concurrently.
        let sv = self.get_super_version();
        self.check_usable().ctx()?;
        let sequence = self.resolve_read_sequence(&sv, options.snapshot)?;
        let (lower, upper) = intersect_iter_bounds(options, lower, upper);
        if lower.zip(upper).is_some_and(|(lo, hi)| lo >= hi) {
            return Ok(DBIterator::from_sources(Vec::new(), sequence));
        }

        let version = &sv.version;
        let mut sources = Vec::with_capacity(
            2 + sv.immutable_memtables.len() + version.level_files(0).len() + version.num_levels,
        );
        let mut tombstones = Vec::new();
        if let Some(batch) = batch {
            let base = MAX_SEQUENCE_NUMBER
                .checked_sub(batch.operation_count() - 1)
                .filter(|&base| base > sequence)
                .ok_or_else(|| Error::invalid_argument("sequence number space exhausted"))?;
            sources.push(IterSource::new(batch.sorted_entries(base).ctx()?).with_level(0));
            tombstones.extend(
                batch
                    .range_tombstones()
                    .map(|(lo, hi, pos)| (lo.to_vec(), hi.to_vec(), base + pos, 0)),
            );
        }
        for mem in std::iter::once(&sv.active_memtable).chain(&sv.immutable_memtables) {
            if mem.has_points_in_half_open_range(lower, upper) {
                sources.push(
                    IterSource::from_memtable(MemTableCursorIter::new(mem.clone())).with_level(0),
                );
            }
            mem.with_range_tombstones(|ranges| {
                tombstones.extend(
                    ranges
                        .iter()
                        .filter(|rt| {
                            rt.seq <= sequence
                                && tombstone_overlaps_bounds(&rt.begin, &rt.end, lower, upper)
                        })
                        .map(|rt| (rt.begin.to_vec(), rt.end.to_vec(), rt.seq, 0)),
                );
            });
        }

        let effective_prefix = prefix.or_else(|| inferred_range_prefix(lower, upper));
        let fill_index_cache = options.effective_fill_index_cache();
        let mut config = IterConfig::new(lower, upper, &options.block_property_filters);
        config.prefix = effective_prefix.map(Arc::from);
        for level in 0..version.num_levels {
            let files = version.level_files(level);
            if files.is_empty() {
                continue;
            }
            for reader in version.range_readers(level) {
                if (lower.is_some() || upper.is_some())
                    && !reader.range_deletion_bounds().is_some_and(|(begin, end)| {
                        tombstone_overlaps_bounds(begin, end, lower, upper)
                    })
                {
                    continue;
                }
                #[cfg(test)]
                tests::RANGE_DIRECTORY_SEARCHES.with(|n| n.set(n.get() + 1));
                tombstones.extend(
                    reader
                        .read_tombstones(lower, upper, sequence, options.fill_cache)
                        .ctx()?
                        .into_iter()
                        .map(|(b, e, s)| (b, e, s, level)),
                );
            }
            if level == 0 {
                for file in files {
                    if upper.is_some_and(|hi| types::user_key(&file.meta.smallest_key) >= hi)
                        || lower.is_some_and(|lo| types::user_key(&file.meta.largest_key) < lo)
                        || effective_prefix.is_some_and(|p| !file.reader.prefix_may_match(p))
                    {
                        continue;
                    }
                    let iter = TableIterator::new(file.reader.clone())
                        .with_fill_cache(options.fill_cache)
                        .with_fill_index_cache(fill_index_cache);
                    sources.push(IterSource::from_table_iter(iter).with_level(0));
                }
            } else {
                let lo_idx = lower.map_or(0, |lo| {
                    files.partition_point(|f| types::user_key(&f.meta.largest_key) < lo)
                });
                let hi_idx = upper.map_or(files.len(), |hi| {
                    files.partition_point(|f| types::user_key(&f.meta.smallest_key) < hi)
                });
                if lo_idx >= hi_idx {
                    continue;
                }
                if let Some(p) = effective_prefix
                    && hi_idx - lo_idx <= 4
                    && !files[lo_idx..hi_idx]
                        .iter()
                        .any(|f| f.reader.prefix_may_match(p))
                {
                    continue;
                }
                let iter = LevelIterator::for_level(version.clone(), level)
                    .with_fill_cache(options.fill_cache)
                    .with_fill_index_cache(fill_index_cache);
                sources.push(IterSource::from_level_iter(iter).with_level(level));
            }
        }

        let mut iter = DBIterator::from_sources(sources, sequence);
        if batch.is_some() {
            iter.include_batch_source();
        }
        if !tombstones.is_empty() {
            iter.set_range_tombstones_with_levels(tombstones);
        }
        iter.set_config(Arc::new(config));
        if let Some(skip) = &options.skip_point {
            iter.set_skip_point(skip.clone());
        }
        iter.prime_lower_bound();
        Ok(iter)
    }

    /// Find the highest sequence number among range tombstones covering `key`
    /// that are visible at the given read sequence.
    /// Returns 0 if no covering tombstone exists.
    /// Uses the dedicated range tombstone collection for O(T) lookup instead
    /// of O(N) full memtable scan.
    fn max_covering_tombstone_seq(
        &self,
        key: &[u8],
        seq: SequenceNumber,
        active_mem: &MemTable,
        imm_mems: &[Arc<MemTable>],
    ) -> SequenceNumber {
        let mut max_seq: SequenceNumber = 0;

        let s = active_mem.max_covering_tombstone_seq(key, seq);
        if s > max_seq {
            max_seq = s;
        }
        for imm in imm_mems {
            let s = imm.max_covering_tombstone_seq(key, seq);
            if s > max_seq {
                max_seq = s;
            }
        }
        max_seq
    }

    /// Get the current SuperVersion snapshot — single atomic load, truly lock-free.
    pub(super) fn get_super_version(&self) -> arc_swap::Guard<Arc<SuperVersion>> {
        #[cfg(test)]
        if let Some(hook) = BEFORE_READ_VIEW.with(|h| h.borrow_mut().take()) {
            hook();
        }
        let guard = self.super_version.load();
        #[cfg(test)]
        if let Some(hook) = AFTER_READ_VIEW.with(|h| h.borrow_mut().take()) {
            hook();
        }
        guard
    }

    /// Signal background compaction threads (non-blocking).
    pub(super) fn signal_compaction(&self) {
        if self.read_only {
            return;
        }
        let (lock, cvar) = &*self.compaction_notify;
        let mut has_work = lock.lock();
        *has_work = true;
        cvar.notify_one();
    }

    pub(super) fn fail_stop_error(&self) -> Option<Error> {
        if self.has_bg_error.load(Ordering::Acquire)
            && let Some(ref msg) = *self.bg_error.lock()
        {
            return Some(Error::background(msg.clone()));
        }
        if self.manifest_poisoned.load(Ordering::Acquire) {
            return Some(Error::background(
                "MANIFEST writer poisoned by an earlier write failure; \
                 reopen the database to recover"
                    .to_string(),
            ));
        }
        None
    }

    /// Take read-level samples and convert them into compaction hints.
    pub(super) fn check_read_compaction(&self) {
        let samples = self.stats.take_read_level_samples();
        let mut hints = self.read_compaction_hints.lock();
        for (level, &count) in samples.iter().enumerate() {
            if count > 0 && level >= 2 && !hints.iter().any(|hint| hint.level == level) {
                hints.push(CompactionHint { level });
            }
        }
        if !hints.is_empty() {
            self.signal_compaction();
        }
    }

    pub(super) fn check_usable(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::db_closed());
        }
        if let Some(error) = self.fail_stop_error() {
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn current_sequence(&self) -> SequenceNumber {
        self.committed_sequence.load(Ordering::Acquire)
    }

    fn resolve_read_sequence(
        &self,
        sv: &SuperVersion,
        snapshot: Option<SnapshotRef<'_>>,
    ) -> Result<SequenceNumber> {
        match snapshot {
            Some(snapshot) => snapshot.sequence_for(self),
            None => Ok(self
                .current_sequence()
                .min(sv.ingest_ceiling.load(Ordering::Acquire))),
        }
    }
}

/// Longest prefix of `lo` guaranteed to prefix every user key in `[lo, hi)`.
fn inferred_range_prefix<'a>(lower: Option<&'a [u8]>, upper: Option<&[u8]>) -> Option<&'a [u8]> {
    let (lo, hi) = lower.zip(upper)?;
    debug_assert!(lo < hi);
    let common = lo.iter().zip(hi).take_while(|(a, b)| a == b).count();
    let len = if common < lo.len() && hi.len() == common + 1 && hi[common] == lo[common] + 1 {
        let trailing_ff = lo[common + 1..].iter().take_while(|&&b| b == 0xff).count();
        common + 1 + trailing_ff
    } else {
        common
    };
    (len > 0).then_some(&lo[..len])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    thread_local! {
        pub(super) static RANGE_DIRECTORY_SEARCHES: Cell<usize> = const { Cell::new(0) };
    }

    #[test]
    fn tombstone_discovery_visits_only_files_with_range_deletions() {
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions::default()
            .with_num_levels(2)
            .with_target_file_size_base(1);
        let db = DB::open(opts.clone(), dir.path()).unwrap();
        db.ingest_sorted((0..64u8).map(|i| ([i], [i]))).unwrap();
        assert_eq!(
            db.get_property("num-files-at-level1").as_deref(),
            Some("64")
        );

        let check = |db: &DB, deleted: bool| {
            // Boundary-adjacent windows never enter the unrelated table's range directory.
            for key in [29, 32, 40] {
                let covered = deleted && key == 32;
                let expected = (!covered).then_some(vec![key]);
                let visits = usize::from(covered);
                RANGE_DIRECTORY_SEARCHES.with(|n| n.set(0));
                assert_eq!(db.get(&[key, 0]).unwrap(), None);
                assert_eq!(
                    RANGE_DIRECTORY_SEARCHES.with(|n| n.replace(0)),
                    visits,
                    "point miss at {key}"
                );
                assert_eq!(db.get(&[key]).unwrap(), expected);
                assert_eq!(
                    RANGE_DIRECTORY_SEARCHES.with(|n| n.replace(0)),
                    visits,
                    "point lookup at {key}"
                );
                let mut iter = db
                    .iter_with_range(&ReadOptions::default(), Some(&[key]), Some(&[key + 1]))
                    .unwrap();
                assert_eq!(iter.step_next().unwrap().map(|(_, v)| v.to_vec()), expected);
                assert_eq!(
                    RANGE_DIRECTORY_SEARCHES.with(Cell::get),
                    visits,
                    "bounded scan at {key}"
                );
            }
            RANGE_DIRECTORY_SEARCHES.with(|n| n.set(0));
            let mut all = db.iter().unwrap();
            let mut count = 0;
            while all.step_next().unwrap().is_some() {
                count += 1;
            }
            assert_eq!(count, if deleted { 54 } else { 64 });
            assert_eq!(
                RANGE_DIRECTORY_SEARCHES.with(Cell::get),
                usize::from(deleted)
            );
        };
        check(&db, false);
        // The tombstone starts below the scan and covers a point in a deeper SST.
        db.delete_range(&[30], &[40]).unwrap();
        db.flush().unwrap();
        check(&db, true);
        db.close().unwrap();
        let reopened = DB::open_read_only(dir.path()).unwrap();
        check(&reopened, true);
        reopened.close().unwrap();

        let db = DB::open(opts, dir.path()).unwrap();
        let old_version = db.inner.lock().versions.current();
        db.compact().unwrap();
        assert_eq!(old_version.range_readers(0).len(), 1);
        assert!(
            db.inner
                .lock()
                .versions
                .current()
                .range_readers(0)
                .is_empty()
        );
        assert_eq!(db.get(&[32]).unwrap(), None);
    }

    #[test]
    fn grouped_read_reports_latched_failure_before_oversized_input() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.set_bg_error("forced storage failure".to_owned());
        let keys = [b"x".as_slice(); MAX_GROUPED_READ_KEYS + 1];
        assert_eq!(
            db.get_many_pinned(&keys).unwrap_err().kind(),
            crate::ErrorKind::Background
        );
    }

    #[test]
    fn grouped_read_captures_one_view_before_concurrent_ingest() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.put(b"b", b"old").unwrap();
        let (pinned, waiting) = std::sync::mpsc::channel();
        let (resume, resumed) = std::sync::mpsc::channel();
        thread::scope(|scope| {
            let db = &db;
            let reader = scope.spawn(move || {
                AFTER_READ_VIEW.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        pinned.send(()).unwrap();
                        resumed.recv_timeout(Duration::from_secs(5)).unwrap();
                    }));
                });
                db.get_many_pinned_with_options(&ReadOptions::default(), &[b"c", b"b", b"a"])
                    .unwrap()
            });
            waiting.recv_timeout(Duration::from_secs(5)).unwrap();
            db.ingest_sorted([(b"a", b"ingest")]).unwrap();
            db.delete(b"b").unwrap();
            db.put(b"c", b"new").unwrap();
            resume.send(()).unwrap();
            let rows = reader.join().unwrap();
            assert!(rows[0].is_none());
            assert_eq!(rows[1].as_deref(), Some(b"old".as_slice()));
            assert!(rows[2].is_none());
        });
    }

    #[test]
    fn memtable_scan_copies_only_visible_overlapping_tombstones() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.put(b"z", b"visible").unwrap();
        let snapshot = db.snapshot();
        for i in 0..256u16 {
            let mut begin = vec![b'a'; 1024];
            begin[1..3].copy_from_slice(&i.to_be_bytes());
            let mut end = begin.clone();
            end[1023] += 1;
            db.delete_range(&begin, &end).unwrap();
        }
        // First scan excludes every deletion by key. The snapshot scans the
        // full keyspace and excludes the same deletions by sequence.
        for (options, lower) in [
            (ReadOptions::default(), Some(&b"z"[..])),
            (snapshot.read_options(), None),
        ] {
            let (mut iter, bytes) = crate::test_alloc::count_allocated(|| {
                db.iter_with_range(&options, lower, None).unwrap()
            });
            assert!(bytes < 32 * 1024, "cursor allocated {bytes} bytes");
            assert_eq!(
                iter.step_next().unwrap(),
                Some((b"z".as_slice(), b"visible".as_slice()))
            );
            assert!(iter.step_next().unwrap().is_none());
        }
    }

    #[test]
    fn uncached_large_reads_allocate_one_value_sized_buffer() {
        use crate::{CompressionType, test_alloc::count_allocated};

        let payload = vec![0x73; 1 << 20];
        for codec in [
            CompressionType::None,
            CompressionType::Lz4,
            CompressionType::Zstd,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let db = DB::open(DbOptions::default().with_compression(codec), dir.path()).unwrap();
            db.ingest_sorted([(b"blob", &payload)]).unwrap();
            let opts = ReadOptions::default().with_fill_cache(false);
            let (value, allocated) =
                count_allocated(|| db.get_pinned_with_options(&opts, b"blob").unwrap().unwrap());
            assert!(
                allocated < payload.len() + (64 << 10),
                "{codec:?}: {allocated} bytes"
            );
            let (owned, owned_bytes) =
                count_allocated(|| db.get_with_options(&opts, b"blob").unwrap().unwrap());
            assert!(
                owned_bytes < payload.len() + (64 << 10),
                "{codec:?}: {owned_bytes} bytes"
            );
            db.close().unwrap();
            assert_eq!(value.as_ref(), payload);
            assert_eq!(owned, payload);
        }
    }

    #[test]
    fn uncached_pin_for_one_of_two_wide_rows_keeps_only_its_value() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default().with_block_size(4 << 20), dir.path()).unwrap();
        let payload = vec![0x65; 1 << 20];
        db.ingest_sorted([(b"a", &payload), (b"b", &payload)])
            .unwrap();
        let options = ReadOptions::default().with_fill_cache(false);
        let pin = db.get_pinned_with_options(&options, b"a").unwrap().unwrap();
        assert_eq!(pin.sst_backing_charge().unwrap().1, payload.len());
        assert_eq!(pin.as_ref(), payload);
    }

    #[test]
    fn warm_point_reads_do_not_allocate_the_result_value() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.put(b"large", &vec![7; 1 << 20]).unwrap();
        for flushed in [false, true] {
            if flushed {
                db.flush().unwrap();
            }
            drop(db.get_pinned(b"large").unwrap().unwrap());
            let (pin, bytes) =
                crate::test_alloc::count_allocated(|| db.get_pinned(b"large").unwrap().unwrap());
            assert!(bytes < 1024, "point pin allocated {bytes} bytes");
            let (present, bytes) =
                crate::test_alloc::count_allocated(|| db.contains_key(b"large").unwrap());
            assert!(
                present && bytes < 1024,
                "contains_key allocated {bytes} bytes"
            );
            assert_eq!(pin.len(), 1 << 20);
        }
    }

    #[test]
    fn owned_get_does_not_copy_value_hidden_by_range_deletion() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions::default().with_block_cache_capacity(16 << 20),
            dir.path(),
        )
        .unwrap();
        let payload = vec![0x3cu8; 1 << 20];
        db.put(b"k", &payload).unwrap();
        let snap = db.snapshot();
        db.delete_range(b"a", b"z").unwrap();

        // 1. Active MemTable: `db.get(b"k")` resolves `tomb_seq > entry_seq` before copying.
        let (got_mem, mem_bytes) = crate::test_alloc::count_allocated(|| db.get(b"k").unwrap());
        assert!(got_mem.is_none());
        assert!(
            mem_bytes < 4096,
            "memtable range-deleted owned get allocated {mem_bytes} bytes"
        );
        assert_eq!(snap.get(b"k").unwrap().as_deref(), Some(payload.as_slice()));

        // 2. Flushed SST (kept intact by `snap`): warm cache via `snap.get_pinned`,
        //    then verify `db.get(b"k")` does not copy the 1 MiB value either.
        db.flush().unwrap();
        assert_eq!(snap.get_pinned(b"k").unwrap().unwrap().len(), 1 << 20);
        let _ = db.get_pinned(b"k").unwrap(); // warm rangedel leaf too
        let (got_sst, sst_bytes) = crate::test_alloc::count_allocated(|| db.get(b"k").unwrap());
        assert!(got_sst.is_none());
        assert!(
            sst_bytes < 4096,
            "SST range-deleted owned get allocated {sst_bytes} bytes"
        );
        assert_eq!(snap.get(b"k").unwrap().as_deref(), Some(payload.as_slice()));
    }

    #[test]
    fn iter_with_range_infers_shared_prefix_and_skips_unmatched_ssts() {
        assert_eq!(
            inferred_range_prefix(
                Some(b"\x02\x00\x00\x00\x01\x10"),
                Some(b"\x02\x00\x00\x00\x01\x20")
            ),
            Some(b"\x02\x00\x00\x00\x01".as_slice())
        );
        assert_eq!(
            inferred_range_prefix(Some(b"\x02\x00\xff"), Some(b"\x02\x01")),
            Some(b"\x02\x00\xff".as_slice())
        );
        assert_eq!(inferred_range_prefix(Some(b"\x01"), Some(b"\x03")), None);

        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions::default()
            .with_prefix_len(4)
            .with_bloom_bits_per_key(24);
        let db = DB::open(opts, dir.path()).unwrap();
        db.put(b"tblA_0001", b"v1").unwrap();
        db.put(b"tblC_0001", b"v2").unwrap();
        db.flush().unwrap();

        let misses_before = db
            .get_property("stats.block_cache_misses")
            .unwrap()
            .parse::<u64>()
            .unwrap();
        let read_opts = ReadOptions::default().with_fill_cache(false);
        let mut it = db
            .iter_with_range(&read_opts, Some(b"tblB_0000"), Some(b"tblB_9999"))
            .unwrap();
        assert!(it.step_next().unwrap().is_none());
        let misses_after = db
            .get_property("stats.block_cache_misses")
            .unwrap()
            .parse::<u64>()
            .unwrap();
        assert_eq!(
            misses_after, misses_before,
            "prefix bloom should skip L0 SST whose [tblA..tblC] range spans tblB"
        );
    }

    #[test]
    fn steady_state_step_prev_reuses_buffers_without_allocating() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        for i in 0..64u32 {
            let k = format!("row_{i:04}");
            db.put(k.as_bytes(), &[b'x'; 128]).unwrap();
        }
        db.flush().unwrap();
        db.compact().unwrap();
        // Warm the block cache once so we measure steady-state iterator stepping.
        {
            let mut warm = db.iter().unwrap();
            while warm.step_next().unwrap().is_some() {}
        }
        let mut iter = db.iter().unwrap();
        // Prime one full restart segment (default restart interval = 16) so the
        // iterator's segment arena reaches its steady-state capacity.
        for _ in 0..17 {
            assert!(iter.step_prev().unwrap().is_some());
        }
        let (count, allocated) = crate::test_alloc::count_allocated(|| {
            let mut seen = 0usize;
            while iter.step_prev().unwrap().is_some() {
                seen += 1;
            }
            seen
        });
        assert_eq!(count, 47);
        assert_eq!(
            allocated, 0,
            "steady-state step_prev allocated {allocated} bytes"
        );
    }
}
