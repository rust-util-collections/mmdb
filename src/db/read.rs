//! Read resources shared by the DB handle and in-flight snapshot reads.
//! Snapshot registrations retain only a weak reference to this state.
use super::*;
use crate::{
    manifest::version::{TableFile, Version},
    pinned::PointValue,
    sst::table_reader::{GroupedPointBlocks, PointProbe},
    types::{MAX_GROUPED_READ_KEYS, range_is_empty},
};
use smallvec::SmallVec;
use std::{any::Any, ops::ControlFlow};

pub(super) const OPEN: u8 = 0;
pub(super) const CLOSING: u8 = 1;
pub(super) const CLOSED: u8 = 2;

pub(super) struct ReadState {
    /// Whether this handle was opened without write capability.
    pub(super) read_only: bool,
    /// Last sequence number committed and visible to readers/snapshots.
    pub(super) committed_sequence: Arc<AtomicU64>,
    pub(super) lifecycle: AtomicU8,
    pub(super) builds: Arc<SstBuilds>,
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
        self.check_readable().ctx()?;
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

    pub(super) fn with_value<R>(
        &self,
        options: &ReadOptions<'_>,
        key: &[u8],
        f: impl FnOnce(Option<&[u8]>) -> R,
    ) -> Result<R> {
        let sv = self.get_super_version();
        self.check_readable().ctx()?;
        let sequence = self.resolve_read_sequence(&sv, options.snapshot)?;
        let mut tomb_seq = self.max_covering_tombstone_seq(
            key,
            sequence,
            &sv.active_memtable,
            &sv.immutable_memtables,
        );

        for mem in std::iter::once(&sv.active_memtable).chain(&sv.immutable_memtables) {
            if mem.has_points()
                && let Some((value, _seq)) = mem.borrow_point_value(key, sequence, tomb_seq)
            {
                if let Some(bytes) = value {
                    self.stats.record_read((key.len() + bytes.len()) as u64);
                }
                return Ok(f(value));
            }
        }
        if tomb_seq > 0 {
            return Ok(f(None));
        }

        let fill_index_cache = options.effective_fill_index_cache();
        let mut probe = PointProbe::new(key, sequence);
        let mut visitor = Some(f);
        let version = &sv.version;
        for level in 0..version.num_levels {
            tomb_seq = update_level_covering_tombstone_seq(
                version,
                level,
                key,
                sequence,
                options.fill_cache,
                tomb_seq,
            )?;
            for file in level_point_candidates(version, level, key) {
                if let ControlFlow::Break(out) = file
                    .reader
                    .visit_point_with_probe(
                        &mut probe,
                        tomb_seq,
                        options.fill_cache,
                        fill_index_cache,
                        |value, _seq| {
                            self.maybe_sample_l2_read(level);
                            if let Some(bytes) = value {
                                self.stats.record_read((key.len() + bytes.len()) as u64);
                            }
                            visitor.take().expect("visitor invoked once")(value)
                        },
                    )
                    .ctx()?
                {
                    return Ok(out);
                }
            }
        }
        Ok(visitor.take().expect("visitor not yet invoked")(None))
    }

    pub(super) fn grouped_point_lookup(
        &self,
        options: &ReadOptions<'_>,
        keys: &[&[u8]],
    ) -> Result<Vec<Option<PinnedSlice>>> {
        if let [key] = keys {
            return Ok(vec![self.point_lookup(options, key)?]);
        }
        self.check_readable().ctx()?;
        if keys.len() > MAX_GROUPED_READ_KEYS {
            return Err(Error::invalid_argument(format!(
                "grouped reads support at most {MAX_GROUPED_READ_KEYS} keys"
            )));
        }
        let mut values: Vec<_> = (0..keys.len()).map(|_| None).collect();
        self.grouped_point_lookup_into(options, keys, &mut values)?;
        Ok(values)
    }

    pub(super) fn grouped_point_lookup_into(
        &self,
        options: &ReadOptions<'_>,
        keys: &[&[u8]],
        out: &mut [Option<PinnedSlice>],
    ) -> Result<()> {
        out.fill_with(|| None);
        if let ([key], [slot]) = (keys, &mut *out) {
            *slot = self.point_lookup(options, key)?;
            return Ok(());
        }
        let view = self.get_super_version();
        self.check_readable().ctx()?;
        if out.len() != keys.len() {
            return Err(Error::invalid_argument(format!(
                "grouped output slice length ({}) does not match keys length ({})",
                out.len(),
                keys.len()
            )));
        }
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
        let mut returned_bytes = 0;
        for run in slots.chunk_by(|&a, &b| keys[a] == keys[b]) {
            let (&first, duplicates) = run.split_first().expect("nonempty key run");
            let key = keys[first];
            let mut probe = PointProbe::new(key, sequence);
            let value =
                match self.point_lookup_in_view(&view, options, key, sequence, |file, tomb_seq| {
                    file.reader.grouped_point_value(
                        file.meta.number,
                        &mut probe,
                        tomb_seq,
                        options.fill_cache,
                        fill_index_cache,
                        &mut blocks,
                    )
                }) {
                    Ok(value) => value,
                    Err(err) => {
                        out.fill_with(|| None);
                        return Err(err);
                    }
                };
            if let Some(pin) = &value {
                returned_bytes += ((key.len() + pin.len()) * run.len()) as u64;
                for &slot in duplicates {
                    out[slot] = Some(pin.repin());
                }
            }
            out[first] = value;
        }
        if returned_bytes != 0 {
            self.stats.record_read(returned_bytes);
        }
        Ok(())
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
            if mem.has_points()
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
            tomb_seq = update_level_covering_tombstone_seq(
                version,
                level,
                key,
                sequence,
                options.fill_cache,
                tomb_seq,
            )?;
            for file in level_point_candidates(version, level, key) {
                if let Some((value, _seq)) = probe(file, tomb_seq).ctx()? {
                    self.maybe_sample_l2_read(level);
                    return Ok(value);
                }
            }
        }
        Ok(None)
    }

    #[inline]
    fn maybe_sample_l2_read(&self, level: usize) {
        if level >= 2 && self.stats.record_l2_read_sample(level) && !self.read_only {
            self.check_read_compaction();
        }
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
        self.check_readable().ctx()?;
        // Validate caller-supplied overlay input only after the lifecycle and
        // fail-stop checks, so a closed or failed handle reports its state
        // rather than an argument error.
        if let Some(batch) = batch {
            batch.check_valid().ctx()?;
        }
        // An empty batch contributes no entries or tombstones. Dropping it
        // here keeps `has_batch_overlay` off, so source 0 remains the active
        // memtable and commits after the captured read sequence stay hidden.
        let batch = batch.filter(|batch| !batch.is_empty());
        let sequence = self.resolve_read_sequence(&sv, options.snapshot)?;
        let (lower, upper) = intersect_iter_bounds(options, lower, upper);
        if range_is_empty(lower, upper) {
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

    /// Record a background error message as the fail-stop root cause and fail
    /// pending flush waiters with `Error::background(msg)`.
    pub(super) fn latch_bg_error(&self, flush_queue: &FlushQueue, msg: String) {
        self.bg_error.lock().get_or_insert(msg.clone());
        self.has_bg_error.store(true, Ordering::Release);
        flush_queue.fail(Error::background(msg));
    }

    /// Record `err`'s message as the fail-stop root cause while delivering the
    /// underlying error directly to pending `flush()` waiters.
    pub(super) fn latch_bg_failure(&self, flush_queue: &FlushQueue, err: Error) {
        self.bg_error.lock().get_or_insert_with(|| err.to_string());
        self.has_bg_error.store(true, Ordering::Release);
        flush_queue.fail(err);
    }

    /// Format a `catch_unwind` payload under `prefix` for fail-stop reporting.
    pub(super) fn format_panic_payload(prefix: &str, payload: &(dyn Any + Send)) -> String {
        if let Some(s) = payload.downcast_ref::<String>() {
            format!("{prefix}: {s}")
        } else if let Some(s) = payload.downcast_ref::<&str>() {
            format!("{prefix}: {s}")
        } else {
            format!("{prefix} with unknown payload")
        }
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

    pub(super) fn is_open(&self) -> bool {
        self.lifecycle.load(Ordering::Acquire) == OPEN
    }

    pub(super) fn check_usable(&self) -> Result<()> {
        if !self.is_open() {
            return Err(Error::db_closed());
        }
        self.fail_stop_error().map_or(Ok(()), Err)
    }

    fn check_readable(&self) -> Result<()> {
        let state = self.lifecycle.load(Ordering::Acquire);
        // Explicit close drains registered SST callbacks before releasing
        // their read view. This includes the collector on its final flush.
        if state != OPEN && (state != CLOSING || !self.builds.contains_current_thread()) {
            return Err(Error::db_closed());
        }
        self.fail_stop_error().map_or(Ok(()), Err)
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

/// Fold covering range-deletion sequences at `level` into `tomb_seq`.
/// Tombstone ends may extend beyond the last point or range start in an SST,
/// so every covering `range_readers(level)` entry must be checked before
/// pruning point candidates by file metadata bounds.
#[inline]
fn update_level_covering_tombstone_seq(
    version: &Version,
    level: usize,
    key: &[u8],
    sequence: SequenceNumber,
    fill_cache: bool,
    mut tomb_seq: SequenceNumber,
) -> Result<SequenceNumber> {
    for reader in version.range_readers(level) {
        if !reader
            .range_deletion_bounds()
            .is_some_and(|(begin, end)| begin <= key && key < end)
        {
            continue;
        }
        #[cfg(test)]
        tests::RANGE_DIRECTORY_SEARCHES.with(|n| n.set(n.get() + 1));
        tomb_seq = tomb_seq.max(reader.covering_sequence(key, sequence, fill_cache).ctx()?);
    }
    Ok(tomb_seq)
}

#[inline]
fn level_point_candidates<'a>(
    version: &'a Version,
    level: usize,
    key: &'a [u8],
) -> impl Iterator<Item = &'a TableFile> {
    let slice = if level == 0 {
        version.level_files(0)
    } else {
        version.files[level].disjoint_candidate_slice(key)
    };
    slice.iter().filter(move |file| {
        key >= types::user_key(&file.meta.smallest_key)
            && key <= types::user_key(&file.meta.largest_key)
    })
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

    /// An empty `WriteBatchWithIndex` contributes no overlay source. Passing it
    /// through `iter_with_batch` must not mark source 0 (the active memtable)
    /// as a batch overlay, which would expose commits made after the captured
    /// read sequence in either scan direction.
    #[test]
    fn empty_batch_iterator_hides_future_commits() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.put(b"base", b"visible").unwrap();
        let empty = WriteBatchWithIndex::new();

        let mut forward = db.iter_with_batch(&empty).unwrap();
        let mut reverse = db.iter_with_batch(&empty).unwrap();
        // Both scans captured the sequence before these commits.
        db.put(b"z", b"future").unwrap();
        db.delete_range(b"", b"zzz").unwrap();

        let keys: Vec<_> = forward.by_ref().map(|(key, _)| key).collect();
        assert_eq!(keys, [b"base".to_vec()]);
        reverse.seek_to_last();
        assert_eq!(reverse.key(), Some(b"base".as_slice()));
        reverse.prev();
        assert!(!reverse.valid());
    }

    /// Batch validity is an argument check: lifecycle and fail-stop state take
    /// precedence, and an invalid batch with zero operations is still rejected
    /// rather than normalized away as empty.
    #[test]
    fn iter_with_batch_reports_handle_state_before_batch_validation() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        let mut invalid = WriteBatchWithIndex::new();
        invalid.put(&vec![b'k'; MAX_USER_KEY_SIZE + 1], b"v");
        assert!(invalid.check_valid().is_err());

        let mut empty_invalid = WriteBatchWithIndex::new();
        empty_invalid.delete_range(
            &vec![b'a'; MAX_USER_KEY_SIZE + 1],
            &vec![b'b'; MAX_USER_KEY_SIZE + 1],
        );
        assert!(empty_invalid.is_empty());
        assert!(empty_invalid.check_valid().is_err());

        for batch in [&invalid, &empty_invalid] {
            assert_eq!(
                db.iter_with_batch(batch).err().unwrap().kind(),
                crate::ErrorKind::InvalidArgument
            );
        }

        // Fail-stop state wins over batch validation.
        let stopped_dir = tempfile::tempdir().unwrap();
        let stopped = DB::open(DbOptions::default(), stopped_dir.path()).unwrap();
        stopped.set_bg_error("forced storage failure".to_owned());
        for batch in [&invalid, &empty_invalid] {
            assert_eq!(
                stopped.iter_with_batch(batch).err().unwrap().kind(),
                crate::ErrorKind::Background
            );
        }

        // Closed state wins over batch validation.
        db.close().unwrap();
        for batch in [&invalid, &empty_invalid] {
            assert_eq!(
                db.iter_with_batch(batch).err().unwrap().kind(),
                crate::ErrorKind::DbClosed
            );
        }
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

    #[test]
    fn with_value_borrows_without_allocating_and_supports_reentrant_reads() {
        let dir = tempfile::tempdir().unwrap();
        // A small block size keeps `sst_a` and `sst_b` in distinct data
        // blocks, so a reentrant read of `sst_b` must miss the block cache
        // instead of hitting the block warmed for `sst_a`.
        let db = DB::open(
            DbOptions::default()
                .with_block_size(256)
                .with_block_cache_capacity(1024 * 1024),
            dir.path(),
        )
        .unwrap();
        let payload = vec![0x5au8; 2048];
        db.put(b"mem_key", &payload).unwrap();
        // Prime the current thread's ArcSwap debt slot once before counting.
        assert_eq!(
            db.with_value(&ReadOptions::default(), b"mem_key", |v| v.unwrap().len())
                .unwrap(),
            payload.len()
        );

        let (len, mem_alloc) = crate::test_alloc::count_allocated(|| {
            db.with_value(&ReadOptions::default(), b"mem_key", |v| v.unwrap().len())
                .unwrap()
        });
        assert_eq!(len, payload.len());
        assert_eq!(
            mem_alloc, 0,
            "memtable with_value allocated {mem_alloc} bytes"
        );

        db.ingest_sorted([
            (b"sst_a".as_slice(), payload.as_slice()),
            (b"sst_b", b"two"),
        ])
        .unwrap();
        let cold_opts = ReadOptions::default()
            .with_fill_cache(false)
            .with_fill_index_cache(true);
        // Prime index leaf + thread-local cold scratch once.
        assert_eq!(
            db.with_value(&cold_opts, b"sst_a", |v| v.unwrap().len())
                .unwrap(),
            payload.len()
        );
        let (cold_len, cold_alloc) = crate::test_alloc::count_allocated(|| {
            db.with_value(&cold_opts, b"sst_a", |v| v.unwrap().len())
                .unwrap()
        });
        assert_eq!(cold_len, payload.len());
        assert_eq!(
            cold_alloc, 0,
            "cold SST with_value allocated {cold_alloc} bytes"
        );

        // Re-entrant cold and warm reads inside the visitor closure must neither
        // panic on COLD_BLOCK_SCRATCH nor deadlock on BlockCache shard locks.
        let nested_cold = db
            .with_value(&cold_opts, b"sst_a", |outer| {
                let inner = db
                    .with_value(&cold_opts, b"sst_b", |v| v.unwrap().to_vec())
                    .unwrap();
                (outer.unwrap().len(), inner)
            })
            .unwrap();
        assert_eq!(nested_cold, (payload.len(), b"two".to_vec()));

        // Warm the block cache, verify 0-byte allocation and re-entrant miss/insert.
        assert_eq!(
            db.with_value(&ReadOptions::default(), b"sst_a", |v| v.unwrap().len())
                .unwrap(),
            payload.len()
        );
        let (warm_len, warm_alloc) = crate::test_alloc::count_allocated(|| {
            db.with_value(&ReadOptions::default(), b"sst_a", |v| v.unwrap().len())
                .unwrap()
        });
        assert_eq!(warm_len, payload.len());
        assert_eq!(
            warm_alloc, 0,
            "warm SST with_value allocated {warm_alloc} bytes"
        );
        let cache_misses = |db: &DB| {
            db.get_property("stats.block_cache_misses")
                .unwrap()
                .parse::<u64>()
                .unwrap()
        };
        let nested_warm = db
            .with_value(&ReadOptions::default(), b"sst_a", |outer| {
                let before = cache_misses(&db);
                let inner = db.get(b"sst_b").unwrap().unwrap();
                let after_miss = cache_misses(&db);
                assert!(
                    after_miss > before,
                    "nested read of a distinct sst_b block must miss the cache"
                );
                let hits_before_repeat = db
                    .get_property("stats.block_cache_hits")
                    .unwrap()
                    .parse::<u64>()
                    .unwrap();
                let inner_again = db.get(b"sst_b").unwrap().unwrap();
                assert_eq!(
                    cache_misses(&db),
                    after_miss,
                    "the block inserted by the nested miss must hit on repeat"
                );
                let hits_after_repeat = db
                    .get_property("stats.block_cache_hits")
                    .unwrap()
                    .parse::<u64>()
                    .unwrap();
                assert!(
                    hits_after_repeat > hits_before_repeat,
                    "repeated lookup must hit the cache"
                );
                (outer.unwrap()[0], inner, inner_again)
            })
            .unwrap();
        assert_eq!(nested_warm, (0x5a, b"two".to_vec(), b"two".to_vec()));
    }

    #[test]
    fn write_and_snapshot_and_report_capture_atomic_view_and_group_identity() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(DB::open(DbOptions::default(), dir.path()).unwrap());
        let sync_opts = WriteOptions::default().with_durability(DurabilityMode::WalSync);

        let (empty_snap, empty_rep) = db
            .write_and_snapshot_with_report(&sync_opts, WriteBatch::new())
            .unwrap();
        assert_eq!(empty_rep.group_id, 0);
        assert_eq!(empty_rep.group_size, 0);
        assert!(!empty_rep.is_leader);
        assert_eq!(empty_snap.sequence(), 0);

        let mut b1 = WriteBatch::new();
        b1.put(b"k", b"v1");
        let (snap1, rep1) = db.write_and_snapshot_with_report(&sync_opts, b1).unwrap();
        assert!(rep1.group_id >= 1);
        assert_eq!(rep1.group_size, 1);
        assert!(rep1.is_leader);
        assert_eq!(rep1.sequence, snap1.sequence());
        assert!(rep1.wal_sync > Duration::ZERO);

        db.put(b"k", b"v2").unwrap();
        db.flush().unwrap();
        db.compact().unwrap();
        assert_eq!(snap1.get(b"k").unwrap().as_deref(), Some(b"v1".as_slice()));
        assert_eq!(db.get(b"k").unwrap().as_deref(), Some(b"v2".as_slice()));
        drop(snap1);

        // Concurrent writers must attribute shared groups consistently:
        // every group_id has exactly one leader and matching group_size.
        let threads = 8usize;
        let barrier = Arc::new(std::sync::Barrier::new(threads));
        let sync_opts_ref = &sync_opts;
        let reports: Vec<WriteReport> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..threads)
                .map(|i| {
                    let db = Arc::clone(&db);
                    let barrier = Arc::clone(&barrier);
                    s.spawn(move || {
                        let mut batch = WriteBatch::new();
                        batch.put(format!(" concurrent_{i}").as_bytes(), b"val");
                        barrier.wait();
                        db.write_with_report(sync_opts_ref, batch).unwrap()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let mut by_group = std::collections::BTreeMap::<u64, Vec<WriteReport>>::new();
        for rep in reports {
            assert!(rep.group_id > rep1.group_id);
            by_group.entry(rep.group_id).or_default().push(rep);
        }
        for (_, members) in by_group {
            let leaders = members.iter().filter(|m| m.is_leader).count();
            assert_eq!(leaders, 1);
            for m in &members {
                assert_eq!(m.group_size, members.len());
            }
        }
    }

    #[test]
    fn wide_key_warm_point_reads_skip_bound_copies_and_range_only_memtable_prunes_merger() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        let wide_key = vec![b'w'; 64 * 1024];
        db.put(&wide_key, b"wide_val").unwrap();
        db.put(b"a", b"keep").unwrap();
        db.flush().unwrap();

        // Warm both index leaf and data block for `wide_key` (64 KiB >> 128B inline bound).
        // Only `seek_key` and the single block-seek key buffer may spill; neither
        // `first_key` nor `separator` index bounds may be copied onto the heap.
        assert_eq!(
            db.with_value(&ReadOptions::default(), &wide_key, |v| v.unwrap().len())
                .unwrap(),
            8
        );
        let (wide_len, wide_alloc) = crate::test_alloc::count_allocated(|| {
            db.with_value(&ReadOptions::default(), &wide_key, |v| v.unwrap().len())
                .unwrap()
        });
        assert_eq!(wide_len, 8);
        assert!(
            wide_alloc <= 3 * wide_key.len() + 1024,
            "warm wide-key with_value copied index bounds onto heap ({wide_alloc} bytes)"
        );

        // Add range-only deletions in the active memtable above `a`; `active_memtable`
        // must report `!has_points()` so scans take the single-SST-source path.
        for i in 0..8u8 {
            db.delete_range(&[b'm', i], &[b'm', i + 1]).unwrap();
        }
        let sv = db.read.get_super_version();
        assert!(!sv.active_memtable.has_points());
        assert!(sv.active_memtable.has_range_deletions());
        drop(sv);

        let mut iter = db.iter().unwrap();
        let (first_k, first_v) = iter.step_next().unwrap().unwrap();
        assert_eq!((first_k, first_v), (b"a".as_slice(), b"keep".as_slice()));
    }

    #[test]
    fn owned_pinned_callback_and_grouped_reads_agree_across_cross_file_tombstones() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions::default().with_l0_compaction_trigger(usize::MAX),
            dir.path(),
        )
        .unwrap();

        // Deeper SSTs: `c` (covered), `d` (exclusive tombstone end), `h` (hit).
        db.ingest_sorted([
            (b"c".as_slice(), b"old_c".as_slice()),
            (b"d", b"end_d"),
            (b"h", b"hit_h"),
        ])
        .unwrap();
        let snap_before = db.snapshot();

        // Separate L0 SST whose point metadata ends at `b`, while its range
        // tombstone `[b, d)` reaches past `largest_key` to cover `c` and stop
        // before `d`.
        db.put(b"a", b"l0_a").unwrap();
        db.delete_range(b"b", b"d").unwrap();
        db.flush().unwrap();
        let snap_after = db.snapshot();

        let keys: &[&[u8]] = &[b"h", b"c", b"d", b"missing", b"c"];
        for (opts, expected) in [
            (
                snap_before.read_options(),
                [
                    Some(b"hit_h".as_slice()),
                    Some(b"old_c"),
                    Some(b"end_d"),
                    None,
                    Some(b"old_c"),
                ],
            ),
            (
                snap_after.read_options(),
                [Some(b"hit_h".as_slice()), None, Some(b"end_d"), None, None],
            ),
        ] {
            let grouped = db.get_many_pinned_with_options(&opts, keys).unwrap();
            assert_eq!(grouped.len(), keys.len());
            for (&key, (slot, exp)) in keys.iter().zip(grouped.iter().zip(expected)) {
                assert_eq!(db.get_with_options(&opts, key).unwrap().as_deref(), exp);
                assert_eq!(
                    db.get_pinned_with_options(&opts, key).unwrap().as_deref(),
                    exp
                );
                assert_eq!(
                    db.contains_key_with_options(&opts, key).unwrap(),
                    exp.is_some()
                );
                let mut calls = 0usize;
                let borrowed = db
                    .with_value(&opts, key, |v| {
                        calls += 1;
                        v.map(<[u8]>::to_vec)
                    })
                    .unwrap();
                assert_eq!(calls, 1);
                assert_eq!(borrowed.as_deref(), exp);
                assert_eq!(slot.as_deref(), exp);
            }
        }
    }

    #[test]
    fn range_only_scan_does_not_pin_flushed_memtable_with_only_range_deletion_start() {
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(
            DbOptions::default().with_write_buffer_size(32 << 20),
            dir.path(),
        )
        .unwrap();
        db.put(b"z", &vec![0x55; 1 << 20]).unwrap();
        db.delete_range(b"b", b"c").unwrap();

        let mem_weak = Arc::downgrade(&db.read.super_version.load().active_memtable);
        let mut iter = db
            .iter_with_range(&ReadOptions::default(), Some(b"b"), Some(b"c"))
            .unwrap();
        assert!(iter.step_next().unwrap().is_none());

        db.flush().unwrap();
        assert_eq!(
            mem_weak.strong_count(),
            0,
            "empty [b, c) iterator must not pin flushed memtable whose only [b, c) entry is a RangeDeletion"
        );
        drop(iter);
        db.close().unwrap();
    }
}
