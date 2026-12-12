//! One worker installs immutable generations in WAL order. Progress is
//! published only after the corresponding MANIFEST edit is durable.
use super::*;
use crate::error::ErrorKind;

#[cfg(test)]
type FlushNotifyHook = Box<dyn FnOnce(&FlushContext)>;

#[cfg(test)]
thread_local! {
    static BEFORE_FLUSH_NOTIFY: std::cell::RefCell<Option<FlushNotifyHook>> =
        const { std::cell::RefCell::new(None) };
}

#[derive(Default)]
struct Progress {
    submitted: u64,
    durable: u64,
    pending: VecDeque<FrozenMemtable>,
    prepare_standby: bool,
    shutdown: bool,
    error: Option<Error>,
}

#[derive(Default)]
pub(super) struct FlushQueue {
    progress: Mutex<Progress>,
    changed: Condvar,
    /// Mirrors `submitted - durable` so `check_capacity` avoids locking `progress`
    /// on the common unthrottled write path.
    inflight: AtomicU64,
    /// Mirrors `progress.error.is_some()` for lock-free fast-path admission checks.
    has_error: AtomicBool,
    standby_wal: Mutex<Option<(u64, WalWriter)>>,
    pub(super) standby_armed: AtomicBool,
    /// Set by `DB::simulate_crash` before shutdown is published. A crash
    /// abandons an unused standby WAL without unlinking it, preserving the
    /// 0-byte file that recovery expects to find and unlink itself.
    crash_teardown: AtomicBool,
    /// Leaf lock in production (test builds invoke `after_discard_check` and
    /// `before_crash_store` under it); orders crash publication with disposal
    /// of a local standby.
    crash_discard: Mutex<()>,
    #[cfg(test)]
    before_build: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    before_publish_standby: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    before_publish_standby_slot: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    before_discard_standby: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    after_discard_check: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    before_crash_store: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    on_fail: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl FlushQueue {
    #[cfg(test)]
    pub(super) fn on_next_build(&self, hook: impl FnOnce() + Send + 'static) {
        *self.before_build.lock() = Some(Box::new(hook));
    }

    #[cfg(test)]
    pub(super) fn on_next_fail(&self, hook: impl FnOnce() + Send + 'static) {
        *self.on_fail.lock() = Some(Box::new(hook));
    }

    /// Pause the flush worker in `prepare_standby_wal` after its shutdown
    /// check and before it publishes the standby slot. The regression test
    /// uses this to start crash teardown in that window deterministically.
    #[cfg(test)]
    pub(super) fn on_before_publish_standby(&self, hook: impl FnOnce() + Send + 'static) {
        *self.before_publish_standby.lock() = Some(Box::new(hook));
    }

    /// Pause the flush worker after its final shutdown/crash re-check and
    /// before it publishes the standby slot. The regression test uses this to
    /// start crash teardown in the window where a publication still slips
    /// through, exercising the deferred crash teardown path.
    #[cfg(test)]
    pub(super) fn on_before_publish_standby_slot(&self, hook: impl FnOnce() + Send + 'static) {
        *self.before_publish_standby_slot.lock() = Some(Box::new(hook));
    }

    /// Record that `DB::simulate_crash` initiated teardown. Call before
    /// `stop()` publishes `shutdown`, so a preparing WAL observes both.
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) fn mark_crash_teardown(&self) {
        let _guard = self.crash_discard.lock();
        #[cfg(test)]
        {
            let hook = self.before_crash_store.lock().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        self.crash_teardown.store(true, Ordering::Release);
    }

    fn discard_local_standby(&self, path: &Path) {
        #[cfg(test)]
        {
            let hook = self.before_discard_standby.lock().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        let _guard = self.crash_discard.lock();
        if !self.is_crash_teardown() {
            #[cfg(test)]
            {
                let hook = self.after_discard_check.lock().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            let _ = fs::remove_file(path);
        }
    }

    #[cfg(test)]
    pub(super) fn on_before_discard_standby(&self, hook: impl FnOnce() + Send + 'static) {
        *self.before_discard_standby.lock() = Some(Box::new(hook));
    }

    pub(super) fn is_crash_teardown(&self) -> bool {
        self.crash_teardown.load(Ordering::Acquire)
    }

    /// The latched flush/background error, if any (test observation).
    #[cfg(test)]
    pub(super) fn latched_error(&self) -> Option<Error> {
        self.progress.lock().error.clone()
    }

    pub(super) fn submit(&self, frozen: FrozenMemtable) -> u64 {
        let mut p = self.progress.lock();
        p.submitted += 1;
        p.pending.push_back(frozen);
        self.inflight
            .store(p.submitted - p.durable, Ordering::Release);
        let submitted = p.submitted;
        drop(p);
        self.changed.notify_all();
        submitted
    }

    pub(super) fn target(&self) -> u64 {
        self.progress.lock().submitted
    }

    pub(super) fn fail(&self, error: Error) {
        {
            let mut p = self.progress.lock();
            p.error.get_or_insert(error);
            self.has_error.store(true, Ordering::Release);
        }
        self.changed.notify_all();
        #[cfg(test)]
        if let Some(hook) = self.on_fail.lock().take() {
            hook();
        }
    }

    /// Replace the payload-less panic placeholder latched while a background
    /// panic unwound with the extracted panic message. An earlier root-cause
    /// error is preserved, and the failure hook does not run a second time.
    pub(super) fn upgrade_panic_error(&self, placeholder: &str, error: Error) {
        let replaced = {
            let mut p = self.progress.lock();
            if p.error
                .as_ref()
                .is_some_and(|current| current.message() == placeholder)
            {
                p.error = Some(error);
                true
            } else {
                false
            }
        };
        if replaced {
            self.changed.notify_all();
        }
    }

    #[inline]
    pub(super) fn check_capacity(&self, limit: usize, no_slowdown: bool) -> Result<()> {
        if !self.has_error.load(Ordering::Acquire)
            && self.inflight.load(Ordering::Acquire) < limit as u64
        {
            return Ok(());
        }
        self.check_capacity_slow(limit, no_slowdown)
    }

    #[cold]
    fn check_capacity_slow(&self, limit: usize, no_slowdown: bool) -> Result<()> {
        let mut p = self.progress.lock();
        loop {
            if let Some(e) = &p.error {
                // Admission on a fail-stopped handle reports `Background`: the
                // direct flush/build error (I/O, invalid properties) stays
                // available to the flush caller through `wait`, which runs on
                // the generation that failed.
                return Err(if e.kind() == ErrorKind::Background {
                    e.clone()
                } else {
                    Error::background(e.to_string())
                });
            }
            if p.shutdown {
                return Err(Error::db_closed());
            }
            if p.submitted - p.durable < limit as u64 {
                return Ok(());
            }
            if no_slowdown {
                return Err(Error::busy("immutable memtable queue is full"));
            }
            crate::profile::timed!(
                immutable_wait_ns,
                immutable_waits,
                self.changed.wait(&mut p)
            );
        }
    }

    pub(super) fn wait(&self, target: u64) -> Result<()> {
        let mut p = self.progress.lock();
        while p.durable < target {
            if let Some(e) = &p.error {
                return Err(e.clone());
            }
            if p.shutdown {
                return Err(Error::db_closed());
            }
            self.changed.wait(&mut p);
        }
        Ok(())
    }

    pub(super) fn stop(&self) {
        let mut p = self.progress.lock();
        p.shutdown = true;
        p.prepare_standby = false;
        p.pending.clear();
        self.changed.notify_all();
    }

    #[cfg(test)]
    pub(super) fn has_standby(&self) -> bool {
        self.standby_wal.lock().is_some()
    }

    #[cfg(test)]
    pub(super) fn notify_waiter_for_test(&self) -> bool {
        self.changed.notify_one()
    }

    pub(super) fn request_standby(&self) {
        let mut p = self.progress.lock();
        if !p.shutdown && p.error.is_none() && !p.prepare_standby {
            p.prepare_standby = true;
            self.changed.notify_all();
        }
    }

    pub(super) fn take_standby_wal(&self) -> Option<(u64, WalWriter)> {
        let taken = self.standby_wal.lock().take();
        self.standby_armed.store(false, Ordering::Release);
        taken
    }

    pub(super) fn restore_standby_wal(&self, num: u64, writer: WalWriter) {
        let mut slot = self.standby_wal.lock();
        if slot.is_none() {
            *slot = Some((num, writer));
            self.standby_armed.store(true, Ordering::Release);
        }
    }

    pub(super) fn cleanup_standby_wal(&self, storage_path: &Path) {
        if let Some((num, writer)) = self.standby_wal.lock().take() {
            drop(writer);
            let _ = fs::remove_file(storage_path.join(StoreFileKind::Wal.file_name(num)));
        }
        self.standby_armed.store(false, Ordering::Release);
    }

    pub(super) fn abandon_standby_wal_for_crash(&self) {
        if let Some((_, writer)) = self.standby_wal.lock().take() {
            // The standby is unused (0 bytes), so dropping it is lossless;
            // crash builds additionally avoid a best-effort BufWriter flush.
            #[cfg(any(test, feature = "test-utils"))]
            writer.discard_buffer();
            #[cfg(not(any(test, feature = "test-utils")))]
            drop(writer);
        }
        self.standby_armed.store(false, Ordering::Release);
    }

    pub(super) fn run(&self, ctx: &FlushContext) {
        enum Work {
            Flush(FrozenMemtable),
            Standby,
        }
        loop {
            let work = {
                let mut p = self.progress.lock();
                loop {
                    if p.shutdown || p.error.is_some() {
                        return;
                    }
                    if let Some(frozen) = p.pending.pop_front() {
                        break Work::Flush(frozen);
                    }
                    if p.prepare_standby {
                        p.prepare_standby = false;
                        break Work::Standby;
                    }
                    self.changed.wait(&mut p);
                }
            };
            match work {
                Work::Standby => {
                    ctx.prepare_standby_wal(self);
                }
                Work::Flush(frozen) => {
                    #[cfg(test)]
                    if let Some(hook) = self.before_build.lock().take() {
                        hook();
                    }
                    let result = catch_unwind(AssertUnwindSafe(|| ctx.flush(&frozen)))
                        .unwrap_or_else(|payload| {
                            // Match the serial compaction worker: keep the
                            // user panic text in the background error that is
                            // recorded and latched for fail-stop.
                            let msg = if let Some(s) = payload.downcast_ref::<String>() {
                                format!("flush worker panicked: {s}")
                            } else if let Some(s) = payload.downcast_ref::<&str>() {
                                format!("flush worker panicked: {s}")
                            } else {
                                "flush worker panicked with unknown payload".to_string()
                            };
                            tracing::error!("{msg}");
                            Err(Error::background(msg))
                        });
                    if let Err(e) = result {
                        ctx.bg_error.lock().get_or_insert_with(|| e.to_string());
                        ctx.has_bg_error.store(true, Ordering::Release);
                        self.fail(e);
                        return;
                    }
                    // Release the worker's memtable reference before waiters can observe completion.
                    drop(frozen);
                    {
                        let mut p = self.progress.lock();
                        p.durable += 1;
                        self.inflight
                            .store(p.submitted - p.durable, Ordering::Release);
                    }
                    self.changed.notify_all();
                }
            }
        }
    }
}

pub(super) struct FlushContext {
    pub(super) inner: Arc<Mutex<DBInner>>,
    pub(super) storage_path: PathBuf,
    pub(super) dir_sync: Arc<Mutex<Option<fs::File>>>,
    pub(super) options: DbOptions,
    pub(super) builds: Arc<SstBuilds>,
    pub(super) stats: Arc<DbStats>,
    pub(super) claims: Arc<CompactionClaims>,
    pub(super) table_cache: Arc<TableCache>,
    pub(super) super_version: Arc<ArcSwap<SuperVersion>>,
    pub(super) l0_file_count: Arc<AtomicUsize>,
    pub(super) compaction_notify: Arc<(Mutex<bool>, Condvar)>,
    pub(super) manifest_poisoned: Arc<AtomicBool>,
    pub(super) has_bg_error: Arc<AtomicBool>,
    pub(super) bg_error: Arc<Mutex<Option<String>>>,
    /// Shared lazy-delete registry and scheduler. A flush can publish a
    /// memtable that an earlier threshold-triggered sweep could not inspect.
    pub(super) dead_keys: Arc<RwLock<HashSet<Vec<u8>>>>,
    pub(super) dead_key_sweep: Arc<DeadKeySweepScheduler>,
}

/// Re-arm the owed dead-key sweep when a publication matches `should_rearm`.
///
/// The registry contents and the owed cohort are read, and the queue request
/// is recorded, under the registry lock. `register_dead_key` adds to the
/// cohort after inserting under the same lock, and pruning removes entries
/// there, so a prune followed by a fresh below-threshold registration cannot
/// pair a stale request with the new registration. Holding the lock through
/// `queue` also keeps a concurrent clear from turning an owed decision into an
/// unowed queue request.
///
/// Returns whether a sweep was re-armed.
pub(super) fn rearm_dead_key_sweep_if(
    dead_keys: &RwLock<HashSet<Vec<u8>>>,
    scheduler: &DeadKeySweepScheduler,
    should_rearm: impl FnOnce(&HashSet<Vec<u8>>) -> bool,
) -> bool {
    #[cfg(test)]
    {
        // Runs before either the registry or the owed set is read, so a
        // regression test can hand the contested state to a mutator and still
        // make the decision observe the post-mutation state.
        let hook = scheduler.before_rearm_decision.lock().take();
        if let Some(hook) = hook {
            hook();
        }
    }
    let dead_keys = dead_keys.read();
    let owed = !dead_keys.is_empty() && scheduler.is_owed_matching(should_rearm);
    if owed {
        scheduler.queue();
    }
    owed
}

/// Unconditionally re-arm any live owed dead-key sweep.
#[cfg(test)]
pub(super) fn rearm_dead_key_sweep(
    dead_keys: &RwLock<HashSet<Vec<u8>>>,
    scheduler: &DeadKeySweepScheduler,
) -> bool {
    rearm_dead_key_sweep_if(dead_keys, scheduler, |_| true)
}

/// Lock-free check for whether `mem` holds any point entry matching `owed`.
fn memtable_contains_any_owed_key(mem: &MemTable, owed: &HashSet<Vec<u8>>) -> bool {
    if owed.is_empty() {
        return false;
    }
    let probe_limit = (mem.approximate_size() / 32).max(16);
    if owed.len() <= probe_limit {
        owed.iter().any(|key| mem.contains_user_key(key))
    } else {
        mem.iter_ref().any(|(ikey, _)| {
            let ikey = crate::types::InternalKeyRef::new(ikey);
            ikey.value_type() != ValueType::RangeDeletion && owed.contains(ikey.user_key())
        })
    }
}

pub(super) fn file_metadata((number, result): (u64, TableBuildResult)) -> FileMetaData {
    FileMetaData {
        number,
        file_size: result.file_size,
        smallest_key: result.smallest_key.unwrap_or_default(),
        largest_key: result.largest_key.unwrap_or_default(),
        has_range_deletions: result.has_range_deletions,
    }
}

impl FlushContext {
    pub(super) fn prepare_standby_wal(&self, queue: &FlushQueue) {
        if queue.standby_wal.lock().is_some() {
            return;
        }
        let file_numbers = self.inner.lock().versions.file_numbers.clone();
        let (standby_num, writer) = match WalWriter::create_numbered_with_cleanup(
            &self.storage_path,
            &file_numbers,
            |path| queue.discard_local_standby(path),
        ) {
            Ok(created) => created,
            Err(e) => {
                queue.standby_armed.store(false, Ordering::Release);
                if e.kind() != crate::ErrorKind::Background {
                    tracing::warn!(
                        "standby WAL pre-creation failed, deferring to rotation: {}",
                        e
                    );
                }
                return;
            }
        };
        let path = self
            .storage_path
            .join(StoreFileKind::Wal.file_name(standby_num));
        let stopped = {
            let p = queue.progress.lock();
            p.shutdown || p.error.is_some()
        };
        if stopped {
            drop(writer);
            // A crash abandons the unused standby instead of unlinking it, so
            // recovery observes and unlinks the 0-byte orphan itself.
            queue.discard_local_standby(&path);
            return;
        }
        // Test seam: pause after the shutdown check and before publishing the
        // slot, so crash teardown can begin in exactly that window.
        #[cfg(test)]
        {
            let hook = queue.before_publish_standby.lock().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        // Teardown may have begun while this worker was between the check and
        // the publication. Re-check from `progress` so shutdown and crash mode
        // are observed together. A crash that begins after this re-check can
        // still find the slot published below; crash teardown then abandons
        // that slot without unlinking it, so recovery finds the 0-byte file.
        let (stopped, crash) = {
            let p = queue.progress.lock();
            (p.shutdown || p.error.is_some(), queue.is_crash_teardown())
        };
        // Test seam: pause after the final shutdown/crash re-check and before
        // the slot is published, so crash teardown can begin in that window.
        #[cfg(test)]
        {
            let hook = queue.before_publish_standby_slot.lock().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        let inner = self.inner.lock();
        let mut slot = queue.standby_wal.lock();
        if stopped || crash || slot.is_some() || standby_num <= inner.wal_number {
            drop(slot);
            drop(inner);
            drop(writer);
            // Order the final check and unlink against crash publication.
            queue.discard_local_standby(&path);
            return;
        }
        *slot = Some((standby_num, writer));
    }

    pub(super) fn flush(&self, frozen: &FrozenMemtable) -> Result<()> {
        let _build = self.builds.enter();
        let outputs = DB::write_memtable_ssts(
            &frozen.old_mem,
            &self.storage_path,
            &|| l0_build_opts(&self.options),
            &frozen.file_numbers,
            &frozen.snapshots,
        )
        .ctx()?;
        let pending = PendingSsts::new(&self.storage_path, &frozen.file_numbers);
        pending.track(outputs.iter().map(|(n, _)| *n));
        let mut edit = VersionEdit::new();
        edit.set_log_number(frozen.new_wal_number);
        edit.set_last_sequence(frozen.last_sequence);
        for output in outputs {
            edit.add_file(0, file_metadata(output));
        }
        let synced = sync_new_sst_parent_dir(&self.dir_sync, &self.manifest_poisoned)?;
        let tables = VersionSet::prepare_tables(
            &self.storage_path,
            Some(&self.table_cache),
            edit.new_files.iter().map(|(_, meta)| meta),
        )?;
        let pins: Vec<_> = if self.options.pin_l0_first_block_and_warm_index {
            tables
                .iter()
                .filter_map(|table| {
                    Some((table.meta.number, table.reader.prepare_first_block_pin()?))
                })
                .collect()
        } else {
            Vec::new()
        };
        let output_numbers: Vec<_> = edit.new_files.iter().map(|(_, m)| m.number).collect();
        let (claim, manifest) = {
            let mut inner = self.inner.lock();
            edit.set_next_file_number(inner.versions.next_file_number());
            inner
                .versions
                .apply_with_tables(edit, synced, Some(tables))
                .ctx()?;
            pending.keep();
            let version = inner.versions.current();
            #[cfg(feature = "bench-metrics")]
            {
                let mut p = self.stats.l0_profile.lock();
                p.peak_installed_l0_files = p
                    .peak_installed_l0_files
                    .max(version.l0_file_count() as u64);
            }
            for (number, pin) in pins {
                if let Some(tf) = version
                    .level_files(0)
                    .iter()
                    .find(|tf| tf.meta.number == number)
                {
                    tf.reader.publish_prepared_pin(pin);
                }
            }
            self.claims.lock().extend(output_numbers.iter().copied());
            (
                CompactionClaim {
                    claims: self.claims.clone(),
                    numbers: output_numbers,
                },
                inner.versions.manifest_sync_handle(),
            )
        };
        confirm_manifest_durable(&manifest, &self.manifest_poisoned).ctx()?;
        {
            let mut inner = self.inner.lock();
            let oldest = inner
                .immutable_memtables
                .pop_back()
                .expect("pending flush generation");
            debug_assert!(Arc::ptr_eq(&oldest, &frozen.old_mem));
            inner.l0_install_epoch += 1;
            self.l0_file_count
                .store(inner.versions.current().l0_file_count(), Ordering::Relaxed);
            refresh_super_version(&self.super_version, &inner);
        }
        // Release the durable L0 claim before waking mmdb-compaction so an
        // immediate pick_l0_compaction does not see the new L0 SSTs in_flight.
        drop(claim);
        self.stats.record_flush();
        // A threshold-triggered sweep that ran before this flush could not see
        // a key still in the frozen memtable, so its registration outlived the
        // pass. Now that the SST is published, make the sweep eligible again.
        // Only an owed threshold-triggered sweep is re-armed: registrations
        // that have not reached the configured threshold must not make a flush
        // start the first full-store rewrite. An active memtable by itself
        // must not cause repeated rewrites or polling.
        //
        // Read the registry and the owed cohort while holding the registry
        // lock. `register_dead_key` adds to the cohort under the same lock, and
        // `clear_dead_keys`/pruning remove entries there, so a prune that is
        // followed by a fresh below-threshold registration cannot pair the
        // stale request with the new registration.
        // Only re-arm when the flushed memtable actually published a point
        // entry for an owed registration: an unrelated flush must not wake a
        // full-store rewrite for registrations already absent from this table.
        rearm_dead_key_sweep_if(&self.dead_keys, &self.dead_key_sweep, |owed| {
            memtable_contains_any_owed_key(&frozen.old_mem, owed)
        });
        let old_wal = self
            .storage_path
            .join(StoreFileKind::Wal.file_name(frozen.old_wal_number));
        if let Err(e) = fs::remove_file(&old_wal) {
            tracing::warn!("failed to remove old WAL {}: {}", old_wal.display(), e);
        }
        #[cfg(test)]
        if let Some(hook) = BEFORE_FLUSH_NOTIFY.with(|h| h.borrow_mut().take()) {
            hook(self);
        }
        *self.compaction_notify.0.lock() = true;
        self.compaction_notify.1.notify_one();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crash_publication_is_ordered_after_inflight_standby_discard() {
        use std::sync::mpsc;

        let queue = Arc::new(FlushQueue::default());
        let (entered_tx, entered_rx) = mpsc::channel();
        let (proceed_tx, proceed_rx) = mpsc::channel();
        let hook_queue = Arc::downgrade(&queue);
        *queue.before_crash_store.lock() = Some(Box::new(move || {
            let queue = hook_queue.upgrade().unwrap();
            assert!(queue.crash_discard.try_lock().is_none());
            assert!(!queue.is_crash_teardown());
            entered_tx.send(()).unwrap();
            proceed_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        }));
        let guard = queue.crash_discard.lock();
        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let other = Arc::clone(&queue);
        let worker = thread::spawn(move || {
            started_tx.send(()).unwrap();
            other.mark_crash_teardown();
            done_tx.send(()).unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(!queue.is_crash_teardown());
        assert!(entered_rx.try_recv().is_err());
        drop(guard);
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(queue.crash_discard.try_lock().is_none());
        assert!(!queue.is_crash_teardown());
        proceed_tx.send(()).unwrap();
        done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        worker.join().unwrap();
        assert!(queue.is_crash_teardown());
    }

    #[test]
    fn standby_unlink_finishes_before_waiting_crash_publication() {
        use std::sync::mpsc;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("standby.wal");
        fs::write(&path, []).unwrap();
        let queue = Arc::new(FlushQueue::default());
        let (checked_tx, checked_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let hook_queue = Arc::downgrade(&queue);
        let hook_path = path.clone();
        *queue.after_discard_check.lock() = Some(Box::new(move || {
            let queue = hook_queue.upgrade().unwrap();
            assert!(queue.crash_discard.try_lock().is_none());
            assert!(hook_path.exists());
            checked_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        }));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (proceed_tx, proceed_rx) = mpsc::channel();
        let crash_hook_queue = Arc::downgrade(&queue);
        let crash_hook_path = path.clone();
        *queue.before_crash_store.lock() = Some(Box::new(move || {
            let queue = crash_hook_queue.upgrade().unwrap();
            assert!(queue.crash_discard.try_lock().is_none());
            assert!(!queue.is_crash_teardown());
            assert!(!crash_hook_path.exists());
            entered_tx.send(()).unwrap();
            proceed_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        }));
        let discard_queue = Arc::clone(&queue);
        let discard_path = path.clone();
        let discard = thread::spawn(move || discard_queue.discard_local_standby(&discard_path));
        checked_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        let crash_queue = Arc::clone(&queue);
        let crash_path = path.clone();
        let crash = thread::spawn(move || {
            crash_queue.mark_crash_teardown();
            assert!(!crash_path.exists());
            done_tx.send(()).unwrap();
        });
        release_tx.send(()).unwrap();
        discard.join().unwrap();
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(queue.crash_discard.try_lock().is_none());
        assert!(!queue.is_crash_teardown());
        proceed_tx.send(()).unwrap();
        done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        crash.join().unwrap();
        assert!(!path.exists());
        assert!(queue.is_crash_teardown());
    }
    use crate::DurabilityMode;
    use crate::wal::writer::FAIL_NEXT_SYNC;
    use std::sync::mpsc;

    fn options() -> DbOptions {
        DbOptions::default()
            .with_write_buffer_size(8 << 10)
            .with_max_immutable_memtables(2)
            .with_l0_compaction_trigger(usize::MAX)
    }

    fn pause_next_flush(
        db: &DB,
        inject_manifest_error: bool,
    ) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (started, running) = mpsc::channel();
        let (release, block) = mpsc::channel();
        db.flush_queue.on_next_build(move || {
            started.send(()).unwrap();
            block.recv_timeout(Duration::from_secs(10)).unwrap();
            FAIL_NEXT_SYNC.with(|f| f.set(inject_manifest_error));
        });
        (running, release)
    }

    #[test]
    fn a_waiting_flush_captures_its_generation_before_the_next_write_group() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(options(), dir.path()).unwrap();
        db.put(b"before", b"1").unwrap();
        // Park leadership with an active write buffer. Arrange both a flush
        // and a later write behind it before the group completes.
        db.write_queue.lock().leader_active = true;
        thread::scope(|scope| {
            let flush = scope.spawn(|| db.flush());
            while db.write_queue.lock().waiting_barriers == 0 {
                thread::yield_now();
            }
            let writer = scope.spawn(|| db.put(b"after", b"2"));
            while db.write_queue.lock().queue.is_empty() {
                thread::yield_now();
            }
            db.release_write_leadership();
            flush.join().unwrap().unwrap();
            writer.join().unwrap().unwrap();
        });
        let inner = db.inner.lock();
        assert!(
            inner
                .active_memtable
                .get(b"before", MAX_SEQUENCE_NUMBER)
                .is_none()
        );
        assert_eq!(
            inner.active_memtable.get(b"after", MAX_SEQUENCE_NUMBER),
            Some(Some(b"2".to_vec()))
        );
    }

    #[test]
    fn memory_usage_follows_the_installed_flush_generation() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.put(b"first", b"held by the caller").unwrap();
        let retained = db.get_pinned(b"first").unwrap().unwrap();
        let initial = db.memory_usage();
        assert!(initial.active_memtable_bytes > 0);
        assert_eq!(initial.immutable_memtable_count, 0);
        assert_eq!(initial.immutable_memtable_bytes, 0);
        assert_eq!(initial.l0_pin_bytes, 0);

        let (running, release) = pause_next_flush(&db, false);
        thread::scope(|scope| {
            let flush = scope.spawn(|| db.flush());
            running.recv_timeout(Duration::from_secs(2)).unwrap();
            let parked = db.memory_usage();
            assert_eq!(parked.active_memtable_bytes, 0);
            assert_eq!(parked.immutable_memtable_count, 1);
            assert_eq!(
                parked.immutable_memtable_bytes,
                initial.active_memtable_bytes
            );

            db.put(b"second", b"next generation").unwrap();
            let active_bytes = db.memory_usage().active_memtable_bytes;
            assert!(active_bytes > 0);
            release.send(()).unwrap();
            flush.join().unwrap().unwrap();
            let installed = db.memory_usage();
            assert_eq!(installed.active_memtable_bytes, active_bytes);
            assert_eq!(installed.immutable_memtable_count, 0);
            assert_eq!(installed.immutable_memtable_bytes, 0);
            assert!(installed.l0_pin_bytes > 0);
        });

        db.close().unwrap();
        let closed = db.memory_usage();
        assert_eq!(closed.active_memtable_bytes, 0);
        assert_eq!(closed.immutable_memtable_count, 0);
        assert_eq!(closed.immutable_memtable_bytes, 0);
        assert_eq!(closed.l0_pin_bytes, 0);
        assert_eq!(&*retained, b"held by the caller");
    }

    fn active_wal(db: &DB) -> PathBuf {
        db.path()
            .join(format!("{:06}.wal", db.inner.lock().wal_number))
    }

    #[test]
    fn newest_immutable_wins_while_oldest_flush_is_parked() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(options(), dir.path()).unwrap();
        let (running, release) = pause_next_flush(&db, false);
        let old = vec![1; (8 << 10) + 1];
        let new = vec![2; (8 << 10) + 1];
        db.put(b"k", &old).unwrap();
        running.recv_timeout(Duration::from_secs(2)).unwrap();
        let snapshot = db.snapshot();
        db.put(b"k", &new).unwrap();
        assert_eq!(db.inner.lock().immutable_memtables.len(), 2);
        assert_eq!(db.get(b"k").unwrap(), Some(new.clone()));
        assert_eq!(
            db.get_with_options(&snapshot.read_options(), b"k").unwrap(),
            Some(old.clone())
        );
        let no_wait = WriteOptions::default().with_no_slowdown(true);
        let wal = active_wal(&db);
        let before = fs::read(&wal).unwrap();
        let seq = db.read.current_sequence();
        assert_eq!(
            db.put_with_options(&no_wait, b"blocked", b"v")
                .unwrap_err()
                .kind(),
            ErrorKind::Busy
        );
        assert_eq!(db.read.current_sequence(), seq);
        assert_eq!(active_wal(&db), wal);
        assert_eq!(fs::read(wal).unwrap(), before);
        assert_eq!(db.get(b"blocked").unwrap(), None);
        db.sync_wal().unwrap();
        assert_eq!(db.read.current_sequence(), seq);
        thread::scope(|s| {
            let (done, finished) = mpsc::channel();
            let database = &db;
            let handle = s.spawn(move || {
                database.flush().unwrap();
                done.send(()).unwrap();
            });
            assert!(finished.recv_timeout(Duration::from_millis(50)).is_err());
            release.send(()).unwrap();
            handle.join().unwrap();
        });
        assert!(db.inner.lock().immutable_memtables.is_empty());
        assert_eq!(
            db.get_with_options(&snapshot.read_options(), b"k").unwrap(),
            Some(old)
        );
        drop(snapshot);
        db.close().unwrap();
        assert_eq!(
            DB::open(options(), dir.path()).unwrap().get(b"k").unwrap(),
            Some(new)
        );
    }

    fn wait_for(mut predicate: impl FnMut() -> bool) -> bool {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !predicate() {
            if std::time::Instant::now() >= deadline {
                return false;
            }
            thread::yield_now();
        }
        true
    }

    #[test]
    fn queued_no_slowdown_rechecks_l0_after_flush_install() {
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions::default()
            .with_l0_slowdown_trigger(1)
            .with_l0_compaction_trigger(usize::MAX);
        let db = DB::open(opts.clone(), dir.path()).unwrap();
        db.put(b"seed", b"initial").unwrap();
        let before = db.read.current_sequence();
        let no_wait = WriteOptions::default().with_no_slowdown(true);
        thread::scope(|scope| {
            db.write_queue.lock().leader_active = true;
            let refused = scope.spawn(|| db.put_with_options(&no_wait, b"refused", b"value"));
            let admitted = scope.spawn(|| db.put(b"admitted", b"value"));
            let queued = wait_for(|| db.write_queue.lock().queue.len() == 2);
            let generation = db.submit_active();
            let installed = generation
                .is_ok_and(|target| wait_for(|| db.flush_queue.progress.lock().durable >= target));
            db.release_write_leadership();
            assert!(
                queued && installed,
                "both requests must span the L0 install"
            );
            assert_eq!(refused.join().unwrap().unwrap_err().kind(), ErrorKind::Busy);
            admitted.join().unwrap().unwrap();
        });
        db.sync_wal().unwrap();
        assert_eq!(db.read.current_sequence(), before + 1);
        db.simulate_crash();
        let reopened = DB::open(opts, dir.path()).unwrap();
        assert_eq!(reopened.read.current_sequence(), before + 1);
        assert_eq!(reopened.get(b"refused").unwrap(), None);
        assert_eq!(
            reopened.get(b"admitted").unwrap().as_deref(),
            Some(&b"value"[..])
        );
    }

    #[test]
    fn mixed_group_busy_member_leaves_only_the_accepted_neighbors_wal() {
        let dir = tempfile::tempdir().unwrap();
        let reference_dir = tempfile::tempdir().unwrap();
        let opts = DbOptions::default().with_max_immutable_memtables(1);
        let synced = WriteOptions::default().with_durability(DurabilityMode::WalSync);
        let reference = DB::open(opts.clone(), reference_dir.path()).unwrap();
        reference.put(b"seed", b"initial").unwrap();
        reference.flush().unwrap();
        reference
            .put_with_options(&synced, b"admitted", b"value")
            .unwrap();
        let expected_wal = fs::read(active_wal(&reference)).unwrap();
        assert!(!expected_wal.is_empty());

        let db = DB::open(opts.clone(), dir.path()).unwrap();
        db.put(b"seed", b"initial").unwrap();
        let before = db.snapshot().sequence();
        let (running, release) = pause_next_flush(&db, false);
        #[cfg(feature = "bench-metrics")]
        let (send_profile, profiles) = mpsc::channel();
        let submit = |options: &WriteOptions, key: &[u8], value: &[u8]| {
            let result = db.put_with_options(options, key, value);
            #[cfg(feature = "bench-metrics")]
            send_profile
                .send(crate::take_thread_write_profile())
                .unwrap();
            result
        };
        let no_wait = WriteOptions::default().with_no_slowdown(true);
        thread::scope(|scope| {
            // Both calls pass public admission before our synthetic leader freezes
            // the generation. The real group leader must recheck capacity.
            db.write_queue.lock().leader_active = true;
            let refused = scope.spawn(|| submit(&no_wait, b"refused", b"absent"));
            let admitted = scope.spawn(|| submit(&synced, b"admitted", b"value"));
            let queued = wait_for(|| db.write_queue.lock().queue.len() == 2);
            let freeze = db.submit_active();
            db.release_write_leadership();
            freeze.unwrap();
            running.recv_timeout(Duration::from_secs(5)).unwrap();
            // The flush worker is parked in the build hook. Only the group leader
            // waits on changed, after recording Busy and before any WAL append.
            let leader_waiting = wait_for(|| db.flush_queue.changed.notify_one());
            let wal = active_wal(&db);
            let wal_before_release = fs::read(&wal).unwrap();
            let sequence_before_release = db.snapshot().sequence();
            let group_pending = !refused.is_finished() && !admitted.is_finished();
            release.send(()).unwrap();
            assert_eq!(refused.join().unwrap().unwrap_err().kind(), ErrorKind::Busy);
            admitted.join().unwrap().unwrap();
            assert!(
                queued,
                "both public calls must have passed initial admission"
            );
            assert!(
                leader_waiting,
                "the admitted neighbor must wait for capacity"
            );
            assert!(group_pending, "group completion preceded the flush release");
            assert!(wal_before_release.is_empty());
            assert_eq!(sequence_before_release, before);
            assert_eq!(active_wal(&db), wal);
            assert_eq!(fs::read(wal).unwrap(), expected_wal);
            #[cfg(feature = "bench-metrics")]
            {
                let a = profiles.recv().unwrap();
                let b = profiles.recv().unwrap();
                assert_eq!(a.queue_waits + b.queue_waits, 2);
                assert!(a.queue_wakeups + b.queue_wakeups >= 2);
                assert!(a.queue_wait_ns + b.queue_wait_ns > 0);
                assert_eq!(a.groups + b.groups, 1);
                assert_eq!(a.max_group_requests.max(b.max_group_requests), 2);
                assert!(a.immutable_waits + b.immutable_waits >= 1);
                assert!(a.immutable_wait_ns + b.immutable_wait_ns > 0);
            }
        });
        assert_eq!(db.snapshot().sequence(), before + 1);
        assert_eq!(db.get(b"refused").unwrap(), None);
        db.simulate_crash();
        reference.simulate_crash();
        for path in [dir.path(), reference_dir.path()] {
            let restored = DB::open(opts.clone(), path).unwrap();
            assert_eq!(restored.snapshot().sequence(), before + 1);
            assert_eq!(
                restored.get(b"admitted").unwrap().as_deref(),
                Some(&b"value"[..])
            );
            assert_eq!(restored.get(b"refused").unwrap(), None);
            assert_eq!(
                restored.get(b"seed").unwrap().as_deref(),
                Some(&b"initial"[..])
            );
        }
    }

    #[test]
    fn manifest_failure_keeps_both_generations_and_stops_close_before_freeze() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(options().with_max_immutable_memtables(3), dir.path()).unwrap();
        let (running, release) = pause_next_flush(&db, true);
        let first_wal = db.inner.lock().wal_number;
        db.put(b"first", &[1; (8 << 10) + 1]).unwrap();
        running.recv_timeout(Duration::from_secs(2)).unwrap();
        let second_wal = db.inner.lock().wal_number;
        db.put(b"second", &[2; (8 << 10) + 1]).unwrap();
        db.put(b"active", b"3").unwrap();
        let active_wal = db.inner.lock().wal_number;
        let target = db.flush_queue.target();
        release.send(()).unwrap();
        assert!(db.flush_queue.wait(target).is_err());
        let inner = db.inner.lock();
        assert_eq!(inner.immutable_memtables.len(), 2);
        assert_eq!(inner.versions.log_number(), second_wal);
        drop(inner);
        assert!(db.close().is_err());
        assert!(
            db.close().is_err(),
            "a second closer must observe failed durability"
        );
        assert_eq!(db.inner.lock().wal_number, active_wal);
        for number in [first_wal, second_wal, active_wal] {
            assert!(dir.path().join(format!("{number:06}.wal")).exists());
        }
        let db = DB::open(options(), dir.path()).unwrap();
        for (key, value) in [
            (b"first".as_slice(), vec![1; (8 << 10) + 1]),
            (b"second", vec![2; (8 << 10) + 1]),
            (b"active", vec![b'3']),
        ] {
            assert_eq!(db.get(key).unwrap(), Some(value));
        }
    }

    #[test]
    fn seal_and_fence_failures_preserve_wal_and_reject_further_writes() {
        for fence in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let db = DB::open(options(), dir.path()).unwrap();
            db.put(b"before", b"v").unwrap();
            let wal = db.inner.lock().wal_number;
            FAIL_NEXT_SYNC.with(|f| f.set(true));
            let failed = if fence { db.sync_wal() } else { db.flush() };
            assert_eq!(failed.unwrap_err().kind(), ErrorKind::Io);
            assert_eq!(
                db.put(b"later", b"v").unwrap_err().kind(),
                ErrorKind::Background
            );
            assert!(db.close().is_err());
            assert_eq!(db.inner.lock().wal_number, wal);
            assert!(dir.path().join(format!("{wal:06}.wal")).exists());
        }
    }

    #[cfg(unix)]
    #[test]
    fn power_loss_discards_only_the_unsynced_suffix_across_wal_rotation() {
        use crate::wal::writer::OBSERVE_SYNC_DATA;
        use std::collections::HashMap;
        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::tempdir().unwrap();
        let recovered = tempfile::tempdir().unwrap();
        let db = DB::open(options(), dir.path()).unwrap();
        let (running, release) = pause_next_flush(&db, false);
        // Model page-cache loss using only offsets observed after successful
        // data-sync syscalls. Buffered appends and flush() cannot advance them.
        let durable = Arc::new(Mutex::new(HashMap::new()));
        let observed = durable.clone();
        OBSERVE_SYNC_DATA.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |file, end| {
                observed.lock().insert(file.metadata().unwrap().ino(), end);
            }))
        });
        db.put(b"sealed", &[1; (8 << 10) + 1]).unwrap();
        running.recv_timeout(Duration::from_secs(2)).unwrap();
        db.put(b"fenced", b"2").unwrap();
        db.put(b"map-0001/gone", b"old").unwrap();
        let path = dir
            .path()
            .join(format!("{:06}.wal", db.inner.lock().wal_number));
        let end = fs::metadata(&path).unwrap().len();
        let active_inode = fs::metadata(&path).unwrap().ino();
        let seq = db.read.current_sequence();
        db.sync_wal().unwrap();
        assert_eq!(fs::metadata(&path).unwrap().len(), end);
        assert_eq!(db.read.current_sequence(), seq);
        assert_eq!(durable.lock().get(&active_inode), Some(&end));

        let mut batch = WriteBatch::new();
        batch.delete_range(b"map-0001", b"map-0002");
        batch.put_prefixed(b"map-0001", b"/new", b"");
        batch.put_prefixed(b"map-0002", b"/ref", b"linked");
        db.write_with_options(
            &WriteOptions::default().with_durability(DurabilityMode::WalSync),
            batch,
        )
        .unwrap();
        let synced_end = fs::metadata(&path).unwrap().len();
        assert!(synced_end > end);
        assert_eq!(durable.lock().get(&active_inode), Some(&synced_end));
        db.put_with_options(
            &WriteOptions::default().with_durability(DurabilityMode::WalAsync),
            b"suffix",
            b"3",
        )
        .unwrap();
        db.put_with_options(
            &WriteOptions::default().with_durability(DurabilityMode::DisableWal),
            b"volatile",
            b"4",
        )
        .unwrap();
        OBSERVE_SYNC_DATA.with(|hook| hook.borrow_mut().take());
        for entry in fs::read_dir(dir.path()).unwrap() {
            let entry = entry.unwrap();
            let destination = recovered.path().join(entry.file_name());
            fs::copy(entry.path(), &destination).unwrap();
            if entry.path().extension().is_some_and(|ext| ext == "wal") {
                let durable_len = durable
                    .lock()
                    .get(&entry.metadata().unwrap().ino())
                    .copied()
                    .unwrap_or(0);
                OpenOptions::new()
                    .write(true)
                    .open(destination)
                    .unwrap()
                    .set_len(durable_len)
                    .unwrap();
            }
        }
        release.send(()).unwrap();
        for read_only in [true, false] {
            let survivor = if read_only {
                DB::open_read_only(recovered.path()).unwrap()
            } else {
                DB::open(options(), recovered.path()).unwrap()
            };
            assert_eq!(
                survivor.get(b"sealed").unwrap(),
                Some(vec![1; (8 << 10) + 1])
            );
            assert_eq!(survivor.get(b"fenced").unwrap().as_deref(), Some(&b"2"[..]));
            assert_eq!(survivor.get(b"map-0001/gone").unwrap(), None);
            assert_eq!(survivor.get(b"map-0001/new").unwrap(), Some(Vec::new()));
            assert_eq!(
                survivor.get(b"map-0002/ref").unwrap().as_deref(),
                Some(b"linked".as_slice())
            );
            assert_eq!(survivor.get(b"suffix").unwrap(), None);
            assert_eq!(survivor.get(b"volatile").unwrap(), None);
        }
    }
    #[test]
    fn l0_epoch_change_discards_unlocked_rewrite_and_moves_current_files_into_l1() {
        use crate::BlockPropertyCollector;
        type Gate = Arc<Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>>;
        struct Park(Gate);
        impl BlockPropertyCollector for Park {
            fn add(&mut self, _: &[u8]) {
                let gate = self.0.lock().take();
                if let Some((entered, release)) = gate {
                    entered.send(()).unwrap();
                    release.recv_timeout(Duration::from_secs(5)).unwrap();
                }
            }
            fn finish_block(&mut self) -> Vec<u8> {
                Vec::new()
            }
            fn name(&self) -> &str {
                "rewrite-gate"
            }
        }
        let gate: Gate = Arc::default();
        let factory_gate = gate.clone();
        let dir = tempfile::tempdir().unwrap();
        let options = options().with_block_property_collectors(vec![Arc::new(move || {
            Box::new(Park(factory_gate.clone()))
        })]);
        let db = DB::open(options.clone(), dir.path()).unwrap();
        db.put(b"k", b"old").unwrap();
        db.flush().unwrap();
        db.put(b"other", b"value").unwrap();
        db.flush().unwrap();
        let (entered, parked) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        *gate.lock() = Some((entered, resume));
        thread::scope(|scope| {
            let rewrite = scope.spawn(|| {
                let ctx = CompactionContext {
                    db_path: &db.storage_path,
                    table_cache: Some(&db.table_cache),
                    dir_sync: &db.dir_sync,
                    manifest_poisoned: &db.read.manifest_poisoned,
                    options: &db.options,
                    builds: &db.read.builds,
                    stats: Some(&db.read.stats),
                    rate_limiter: None,
                    active_snapshots: &[],
                };
                db.level_rewrite().run(0, &ctx, false).unwrap()
            });
            parked.recv_timeout(Duration::from_secs(2)).unwrap();
            db.put(b"k", b"new").unwrap();
            db.flush().unwrap();
            assert_eq!(db.get(b"k").unwrap().as_deref(), Some(b"new".as_slice()));
            release.send(()).unwrap();
            assert!(!rewrite.join().unwrap().swept);
        });
        assert_eq!(db.inner.lock().versions.current().l0_file_count(), 0);
        assert_eq!(db.get(b"k").unwrap().as_deref(), Some(b"new".as_slice()));
        db.close().unwrap();
        let db = DB::open(options, dir.path()).unwrap();
        assert_eq!(db.get(b"k").unwrap().as_deref(), Some(b"new".as_slice()));
    }
    #[test]
    fn flush_collector_can_read_and_receives_errors_for_self_waiting_operations() {
        use crate::BlockPropertyCollector;
        use std::sync::Weak;
        struct Calls {
            store: Arc<Mutex<Weak<DB>>>,
            checked: mpsc::Sender<()>,
        }
        impl BlockPropertyCollector for Calls {
            fn add(&mut self, key: &[u8]) {
                let db = self.store.lock().upgrade().unwrap();
                assert!(db.get(key).unwrap().is_some());
                assert!(
                    db.with_value(&ReadOptions::default(), key, |value| value.is_some())
                        .unwrap()
                );
                assert!(db.get_many_pinned(&[key, b"missing"]).unwrap()[0].is_some());
                assert!(db.snapshot().contains_key(key).unwrap());
                let snapshot = db.arc_snapshot();
                assert!(snapshot.get_pinned(key).unwrap().is_some());
                assert!(snapshot.iter().unwrap().any(|(row, _)| row == key));
                for attempt in [
                    db.put(b"recursive", b"value"),
                    db.flush(),
                    db.sync_wal(),
                    db.compact_range(None, None),
                    db.compact(),
                    db.close(),
                ] {
                    assert_eq!(attempt.unwrap_err().kind(), ErrorKind::InvalidArgument);
                }
                self.checked.send(()).unwrap();
            }
            fn finish_block(&mut self) -> Vec<u8> {
                Vec::new()
            }
            fn name(&self) -> &str {
                "callback-test"
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Mutex::new(Weak::new()));
        let weak = store.clone();
        let (checked, received) = mpsc::channel();
        let db = Arc::new(
            DB::open(
                options()
                    .with_max_immutable_memtables(1)
                    .with_block_property_collectors(vec![Arc::new(move || {
                        Box::new(Calls {
                            store: weak.clone(),
                            checked: checked.clone(),
                        })
                    })]),
                dir.path(),
            )
            .unwrap(),
        );
        *store.lock() = Arc::downgrade(&db);
        db.put(b"k", &[1; (8 << 10) + 1]).unwrap();
        received.recv_timeout(Duration::from_secs(3)).unwrap();
        db.flush().unwrap();
        assert_eq!(db.get(b"recursive").unwrap(), None);

        // Keep this row in the active generation until close. With no WAL
        // record, reopen also proves that the final flush installed it.
        db.put_with_options(
            &WriteOptions::default().with_durability(DurabilityMode::DisableWal),
            b"final",
            b"value",
        )
        .unwrap();
        let (started, release) = pause_next_flush(&db, false);
        let closing_db = Arc::clone(&db);
        let (done_tx, done_rx) = mpsc::channel();
        let close = thread::spawn(move || done_tx.send(closing_db.close()).unwrap());
        started.recv_timeout(Duration::from_secs(3)).unwrap();
        assert_eq!(db.get(b"final").unwrap_err().kind(), ErrorKind::DbClosed);
        release.send(()).unwrap();
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("close never completed its final flush")
            .unwrap();
        close.join().unwrap();
        received.recv_timeout(Duration::from_secs(3)).unwrap();
        assert_eq!(db.get(b"final").unwrap_err().kind(), ErrorKind::DbClosed);
        let reopened = DB::open(options(), dir.path()).unwrap();
        assert_eq!(
            reopened.get(b"final").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
    }

    /// Regression: `lazy_delete`/`lazy_delete_batch` are no-ops once close
    /// has stored `CLOSING`, even while the final flush is still building its
    /// SST. The registration must not be published or arm the sweep.
    #[test]
    fn lazy_delete_during_close_does_not_publish_a_registration() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            DB::open(
                options().with_lazy_delete_compaction_threshold(1),
                dir.path(),
            )
            .unwrap(),
        );
        db.put(b"k", b"v").unwrap();
        let (started, release) = pause_next_flush(&db, false);
        let closing = Arc::clone(&db);
        let close = thread::spawn(move || closing.close());
        started.recv_timeout(Duration::from_secs(3)).unwrap();
        assert_eq!(db.get(b"k").unwrap_err().kind(), ErrorKind::DbClosed);

        db.lazy_delete(b"during_close");
        db.lazy_delete_batch([b"batch_during_close".as_slice()]);
        assert_eq!(
            db.dead_key_count(),
            0,
            "a closing handle must not publish dead-key registrations"
        );
        assert!(
            !db.dead_key_sweep.is_pending(),
            "a closing handle must not arm the dead-key sweep"
        );

        release.send(()).unwrap();
        close.join().unwrap().unwrap();
    }

    #[test]
    fn flush_collector_releasing_final_db_handle_exits_and_releases_lock() {
        use crate::BlockPropertyCollector;
        use std::sync::Weak;

        struct HoldWeakRead {
            store: Arc<Mutex<Weak<DB>>>,
            upgraded_tx: Mutex<Option<mpsc::Sender<()>>>,
            release_rx: Mutex<Option<mpsc::Receiver<()>>>,
            lock_held_during_flush: Arc<AtomicBool>,
            storage_path: PathBuf,
            crash: bool,
        }
        impl BlockPropertyCollector for HoldWeakRead {
            fn add(&mut self, key: &[u8]) {
                if let Some(rx) = self.release_rx.lock().take() {
                    let db = self.store.lock().upgrade().expect("live DB handle");
                    assert!(db.get(key).unwrap().is_some());
                    self.upgraded_tx.lock().take().unwrap().send(()).unwrap();
                    rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    // Consume the final DB handle from inside the flush
                    // collector. Ordinary `DB::drop` syncs the WAL and defers
                    // resource release; crash teardown cannot join this worker,
                    // so both must return here and defer LOCK/cache release to
                    // the last worker exit.
                    if self.crash {
                        let db = Arc::try_unwrap(db)
                            .unwrap_or_else(|_| panic!("collector must hold the final DB handle"));
                        db.simulate_crash();
                    } else {
                        drop(db);
                    }
                    // Even after teardown started on `mmdb-flush`, `LOCK` must
                    // stay held while the worker finishes. Use the same
                    // platform predicate as directory lock acquisition.
                    #[cfg(all(
                        unix,
                        any(
                            target_vendor = "apple",
                            target_os = "aix",
                            target_os = "android",
                            target_os = "cygwin",
                            target_os = "dragonfly",
                            target_os = "emscripten",
                            target_os = "freebsd",
                            target_os = "fuchsia",
                            target_os = "haiku",
                            target_os = "hurd",
                            target_os = "illumos",
                            target_os = "l4re",
                            target_os = "linux",
                            target_os = "netbsd",
                            target_os = "nto",
                            target_os = "openbsd",
                            target_os = "qnx",
                            target_os = "redox",
                        )
                    ))]
                    {
                        let probe = DB::open(options(), &self.storage_path);
                        self.lock_held_during_flush
                            .store(probe.is_err(), Ordering::Release);
                    }
                    #[cfg(not(all(
                        unix,
                        any(
                            target_vendor = "apple",
                            target_os = "aix",
                            target_os = "android",
                            target_os = "cygwin",
                            target_os = "dragonfly",
                            target_os = "emscripten",
                            target_os = "freebsd",
                            target_os = "fuchsia",
                            target_os = "haiku",
                            target_os = "hurd",
                            target_os = "illumos",
                            target_os = "l4re",
                            target_os = "linux",
                            target_os = "netbsd",
                            target_os = "nto",
                            target_os = "openbsd",
                            target_os = "qnx",
                            target_os = "redox",
                        )
                    )))]
                    {
                        // The path is only probed on flock targets; read it in
                        // the fallback so the fixture field stays used.
                        let _ = &self.storage_path;
                        self.lock_held_during_flush.store(true, Ordering::Release);
                    }
                }
            }
            fn finish_block(&mut self) -> Vec<u8> {
                Vec::new()
            }
            fn name(&self) -> &str {
                "final-drop-collector"
            }
        }

        fn run(crash: bool) {
            let dir = tempfile::tempdir().unwrap();
            let store = Arc::new(Mutex::new(Weak::new()));
            let (upgraded_tx, upgraded_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let lock_held = Arc::new(AtomicBool::new(false));
            let path_for_collector = dir.path().to_path_buf();
            let store_for_collector = Arc::clone(&store);
            let lock_held_for_collector = Arc::clone(&lock_held);
            let upgraded_slot = Arc::new(Mutex::new(Some(upgraded_tx)));
            let release_slot = Arc::new(Mutex::new(Some(release_rx)));
            let db = Arc::new(
                DB::open(
                    options()
                        .with_max_immutable_memtables(1)
                        .with_block_property_collectors(vec![Arc::new(move || {
                            Box::new(HoldWeakRead {
                                store: Arc::clone(&store_for_collector),
                                upgraded_tx: Mutex::new(upgraded_slot.lock().take()),
                                release_rx: Mutex::new(release_slot.lock().take()),
                                lock_held_during_flush: Arc::clone(&lock_held_for_collector),
                                storage_path: path_for_collector.clone(),
                                crash,
                            })
                        })]),
                    dir.path(),
                )
                .unwrap(),
            );
            *store.lock() = Arc::downgrade(&db);
            let lifecycle = Arc::clone(&db.worker_lifecycle);

            let payload = vec![7u8; (8 << 10) + 1];
            db.put(b"k", &payload).unwrap();
            upgraded_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("flush collector never ran");

            // Drop the caller's last external handle while the callback still holds
            // its upgraded Arc<DB>, then release the callback so teardown runs on
            // `mmdb-flush`.
            drop(db);
            release_tx.send(()).unwrap();

            let (done_tx, done_rx) = mpsc::channel();
            let waiter = thread::spawn(move || {
                lifecycle.wait_until_stopped();
                done_tx.send(()).unwrap();
            });
            done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("flush worker did not terminate cleanly");
            waiter.join().unwrap();
            assert!(
                lock_held.load(Ordering::Acquire),
                "LOCK must remain held until worker teardown completes"
            );

            let reopened = DB::open(options(), dir.path()).unwrap();
            assert_eq!(
                reopened.get(b"k").unwrap().as_deref(),
                Some(payload.as_slice())
            );
            reopened.close().unwrap();
        }

        // Ordinary `DB::drop` and crash teardown from the same starting state.
        run(false);
        run(true);
    }
    #[test]
    fn directory_sync_failure_leaves_manifest_boundary_and_old_wal_intact() {
        use crate::manifest::version_set::FAIL_NEXT_SST_DIR_SYNC;
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(options(), dir.path()).unwrap();
        let old_wal = db.inner.lock().wal_number;
        db.flush_queue
            .on_next_build(|| FAIL_NEXT_SST_DIR_SYNC.set(true));
        db.put(b"key", b"value").unwrap();
        assert!(db.flush().is_err());
        assert!(db.read.manifest_poisoned.load(Ordering::Acquire));
        assert_eq!(db.inner.lock().versions.log_number(), old_wal);
        assert!(dir.path().join(format!("{old_wal:06}.wal")).is_file());
        assert!(db.close().is_err());
        let db = DB::open(options(), dir.path()).unwrap();
        assert_eq!(
            db.get(b"key").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
    }

    #[test]
    fn failed_wal_creation_keeps_the_sealed_writer_and_generation() {
        let dir = tempfile::tempdir().unwrap();
        // Keep this write below the standby threshold so flush creates the next WAL itself.
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        db.put(b"key", b"value").unwrap();
        let old_wal = db.inner.lock().wal_number;
        let occupied = dir.path().join(format!(
            "{:06}.wal",
            db.inner.lock().versions.next_file_number()
        ));
        fs::create_dir(&occupied).unwrap();
        assert_eq!(db.flush().unwrap_err().kind(), ErrorKind::Io);
        {
            let inner = db.inner.lock();
            assert_eq!(inner.wal_number, old_wal);
            assert!(inner.wal_writer.is_some());
            assert!(inner.immutable_memtables.is_empty());
        }
        assert_eq!(db.flush_queue.target(), 0);
        assert!(db.close().is_err());
        fs::remove_dir(occupied).unwrap();
        let db = DB::open(DbOptions::default(), dir.path()).unwrap();
        assert_eq!(
            db.get(b"key").unwrap().as_deref(),
            Some(b"value".as_slice())
        );
    }

    #[test]
    fn auto_freeze_failure_still_acknowledges_committed_write_group() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(options(), dir.path()).unwrap();
        let occupied = dir.path().join(format!(
            "{:06}.wal",
            db.inner.lock().versions.next_file_number()
        ));
        fs::create_dir(&occupied).unwrap();

        let payload = vec![7u8; (8 << 10) + 64];
        let mut batch = WriteBatch::new();
        batch.put(b"committed", &payload);
        db.write_with_options(
            &WriteOptions::default().with_durability(DurabilityMode::WalSync),
            batch,
        )
        .expect("committed group must return Ok even when post-commit rotation fails");

        assert_eq!(
            db.get(b"committed").unwrap_err().kind(),
            ErrorKind::Background
        );
        assert_eq!(
            db.put(b"after", b"v").unwrap_err().kind(),
            ErrorKind::Background
        );
        assert_eq!(db.close().unwrap_err().kind(), ErrorKind::Background);

        fs::remove_dir(&occupied).unwrap();
        let reopened = DB::open(options(), dir.path()).unwrap();
        assert_eq!(
            reopened.get(b"committed").unwrap().as_deref(),
            Some(payload.as_slice())
        );
    }

    #[test]
    fn bg_error_is_published_before_waking_flush_queue_waiters() {
        // 1. Foreground DB::set_bg_error path.
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(options(), dir.path()).unwrap();
        db.put(b"k", b"v").unwrap();
        let snapshot = db.arc_snapshot();
        let (tx, rx) = mpsc::channel();
        db.flush_queue.on_next_fail(move || {
            let _ = tx.send(snapshot.get(b"k").map_err(|e| e.kind()));
        });
        db.set_bg_error("simulated foreground error".to_string());
        assert_eq!(rx.recv().unwrap(), Err(ErrorKind::Background));

        // 2. Background compaction worker set_error path.
        let dir2 = tempfile::tempdir().unwrap();
        let opts2 = DbOptions::default()
            .with_write_buffer_size(8 << 10)
            .with_l0_compaction_trigger(2)
            .with_pin_l0_first_block_and_warm_index(false);
        let db2 = DB::open(opts2, dir2.path()).unwrap();
        db2.put(b"a", b"1").unwrap();
        db2.flush().unwrap();
        let sst_num = db2.inner.lock().versions.current().level_files(0)[0]
            .meta
            .number;
        fs::write(dir2.path().join(format!("{sst_num:06}.sst")), b"corrupt").unwrap();
        // The hook reads on the compaction worker. Keep DB teardown on this thread.
        let snapshot = db2.arc_snapshot();
        let (tx2, rx2) = mpsc::channel();
        db2.flush_queue.on_next_fail(move || {
            let _ = tx2.send(snapshot.get(b"a").map_err(|e| e.kind()));
        });
        // This write triggers the second L0 flush, which wakes compaction before
        // updating flush progress. The error hook can run during that interval.
        db2.put(b"b", &[2u8; (8 << 10) + 64]).unwrap();
        assert_eq!(
            rx2.recv_timeout(Duration::from_secs(3)).unwrap(),
            Err(ErrorKind::Background)
        );
    }

    #[test]
    fn flush_releases_l0_claim_before_signaling_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let opts = DbOptions::default()
            .with_write_buffer_size(8 << 10)
            .with_l0_compaction_trigger(1);
        let db = DB::open(opts, dir.path()).unwrap();
        let (tx, rx) = mpsc::channel();
        db.flush_queue.on_next_build(move || {
            BEFORE_FLUSH_NOTIFY.with(|h| {
                *h.borrow_mut() = Some(Box::new(move |ctx| {
                    let version = ctx.inner.lock().versions.current();
                    let in_flight = ctx.claims.lock().clone();
                    let picked =
                        LeveledCompaction::pick_compaction(&version, &ctx.options, &in_flight)
                            .is_some();
                    tx.send((in_flight.is_empty(), picked)).unwrap();
                }));
            });
        });
        db.put(b"k", &[1u8; (8 << 10) + 64]).unwrap();
        let (claims_empty, pickable) = rx.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(
            claims_empty,
            "new L0 claim must drop before compaction_notify"
        );
        assert!(pickable, "woken compaction worker must be able to pick L0");
    }

    #[test]
    fn standby_wal_rotates_without_leader_create_and_unlinks_unused_on_close() {
        use crate::wal::writer::WAL_NEW_CALLS;

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(options(), dir.path()).unwrap();
        WAL_NEW_CALLS.with(|n| n.set(0));

        // Crossing 50% of write_buffer_size (8 KiB -> >= 4 KiB) arms background
        // zero-length standby WAL creation on mmdb-flush.
        db.put(b"half", &[b'a'; 4500]).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while !db.flush_queue.has_standby() {
            assert!(
                std::time::Instant::now() < deadline,
                "mmdb-flush did not prepare standby WAL in time"
            );
            thread::sleep(Duration::from_millis(5));
        }

        // Crossing 100% triggers freeze_memtable(), which swaps in the standby
        // WalWriter in O(1) with zero WalWriter::new calls on the leader thread.
        db.put(b"full", &[b'b'; 4500]).unwrap();
        assert_eq!(
            WAL_NEW_CALLS.with(|n| n.get()),
            0,
            "rotation leader must consume standby WAL without calling WalWriter::new"
        );
        db.flush_queue.wait(db.flush_queue.target()).unwrap();

        // Prepare another standby WAL on an empty active memtable, then close():
        // close() must unlink the unused standby WAL so no orphan .wal remains.
        db.flush_queue.request_standby();
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while !db.flush_queue.has_standby() {
            assert!(std::time::Instant::now() < deadline);
            thread::sleep(Duration::from_millis(5));
        }
        let live_wal = db.inner.lock().wal_number;
        db.close().unwrap();

        let wals: Vec<u64> = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| {
                let name = e.ok()?.file_name().into_string().ok()?;
                name.strip_suffix(".wal")?.parse::<u64>().ok()
            })
            .collect();
        assert_eq!(
            wals,
            vec![live_wal],
            "close() must unlink any unused standby WAL"
        );

        let ro = DB::open_read_only(dir.path()).unwrap();
        assert_eq!(ro.get(b"half").unwrap().map(|v| v.len()), Some(4500));
        assert_eq!(ro.get(b"full").unwrap().map(|v| v.len()), Some(4500));
    }

    #[test]
    fn crash_with_empty_standby_wal_recovers_torn_active_tail_and_cleans_orphan() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(options(), dir.path()).unwrap();
        let active_wal = db.inner.lock().wal_number;

        // Commit durable data + cross 50% so a higher-numbered 0-byte standby WAL
        // exists on disk alongside the active WAL.
        db.put_with_options(
            &WriteOptions::default().with_durability(DurabilityMode::WalSync),
            b"durable",
            &[b'x'; 4500],
        )
        .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while !db.flush_queue.has_standby() {
            assert!(std::time::Instant::now() < deadline);
            thread::sleep(Duration::from_millis(5));
        }
        let standby_wal = db.flush_queue.standby_wal.lock().as_ref().unwrap().0;
        assert!(standby_wal > active_wal);

        db.simulate_crash();

        let active_path = dir.path().join(format!("{active_wal:06}.wal"));
        let standby_path = dir.path().join(format!("{standby_wal:06}.wal"));
        assert!(active_path.is_file());
        assert_eq!(
            fs::metadata(&standby_path).unwrap().len(),
            0,
            "standby WAL must be 0 bytes on disk across crash"
        );

        // Append a torn 3-byte partial header to the active WAL: recovery must
        // still identify `active_wal` (not the 0-byte `standby_wal`) as
        // `recoverable_tail_wal_num`.
        {
            use std::io::Write;
            let mut f = fs::OpenOptions::new()
                .append(true)
                .open(&active_path)
                .unwrap();
            f.write_all(&[0xde, 0xad, 0xbe]).unwrap();
        }

        // Read-only open recovers cleanly without deleting the 0-byte standby WAL.
        let ro = DB::open_read_only(dir.path()).unwrap();
        assert_eq!(ro.get(b"durable").unwrap().map(|v| v.len()), Some(4500));
        drop(ro);
        assert!(standby_path.exists());

        // Writable open recovers cleanly and unlinks the 0-byte orphan standby WAL.
        let reopened = DB::open(options(), dir.path()).unwrap();
        assert_eq!(
            reopened.get(b"durable").unwrap().map(|v| v.len()),
            Some(4500)
        );
        assert!(
            !standby_path.exists(),
            "writable recovery must unlink the unused 0-byte standby WAL"
        );
        reopened.close().unwrap();
    }

    #[test]
    fn flush_queue_stop_wakes_blocked_capacity_and_target_waiters() {
        let queue = Arc::new(FlushQueue::default());
        let target = queue.submit(FrozenMemtable {
            old_mem: Arc::new(MemTable::new()),
            file_numbers: Arc::new(FileNumbers::new(2)),
            old_wal_number: 1,
            new_wal_number: 2,
            last_sequence: 1,
            snapshots: Vec::new(),
        });

        let (cap_entered_tx, cap_entered_rx) = mpsc::channel();
        let (cap_done_tx, cap_done_rx) = mpsc::channel();
        let q_cap = Arc::clone(&queue);
        let cap_handle = thread::spawn(move || {
            cap_entered_tx.send(()).unwrap();
            let res = q_cap.check_capacity(1, false);
            let _ = cap_done_tx.send(res);
        });

        let (wait_entered_tx, wait_entered_rx) = mpsc::channel();
        let (wait_done_tx, wait_done_rx) = mpsc::channel();
        let q_wait = Arc::clone(&queue);
        let wait_handle = thread::spawn(move || {
            wait_entered_tx.send(()).unwrap();
            let res = q_wait.wait(target);
            let _ = wait_done_tx.send(res);
        });

        cap_entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        wait_entered_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while queue.changed.notify_one() {
            thread::yield_now();
        }
        // Wait until both threads are parked inside `FlushQueue::changed.wait`.
        loop {
            let mut woke = 0;
            if queue.changed.notify_one() {
                woke += 1;
            }
            if queue.changed.notify_one() {
                woke += 1;
            }
            if woke == 2 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "waiters did not park on FlushQueue::changed"
            );
            thread::sleep(Duration::from_millis(2));
        }

        queue.stop();

        let cap_err = cap_done_rx
            .recv_timeout(Duration::from_millis(500))
            .expect("check_capacity waiter hung after FlushQueue::stop")
            .unwrap_err();
        let wait_err = wait_done_rx
            .recv_timeout(Duration::from_millis(500))
            .expect("FlushQueue::wait waiter hung after FlushQueue::stop")
            .unwrap_err();
        assert_eq!(cap_err.kind(), ErrorKind::DbClosed);
        assert_eq!(wait_err.kind(), ErrorKind::DbClosed);
        cap_handle.join().unwrap();
        wait_handle.join().unwrap();
    }

    fn wait_until(mut condition: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !condition() {
            assert!(std::time::Instant::now() < deadline, "condition timed out");
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn submitted_generation() -> FrozenMemtable {
        FrozenMemtable {
            old_mem: Arc::new(MemTable::new()),
            file_numbers: Arc::new(FileNumbers::new(2)),
            old_wal_number: 1,
            new_wal_number: 2,
            last_sequence: 1,
            snapshots: Vec::new(),
        }
    }

    /// Capacity admission on a failed queue reports the fail-stop kind both on
    /// the lock-free fast path and for a writer parked in the slow path, while
    /// `wait` keeps the direct flush error for the caller of the failing
    /// generation.
    #[test]
    fn fail_stop_capacity_errors_are_background_but_wait_stays_direct() {
        let queue = FlushQueue::default();
        queue.fail(Error::io(std::io::Error::other("injected flush I/O")));
        assert_eq!(
            queue.check_capacity(1, false).unwrap_err().kind(),
            ErrorKind::Background
        );
        assert_eq!(
            queue.check_capacity(1, true).unwrap_err().kind(),
            ErrorKind::Background
        );
        assert_eq!(queue.wait(1).unwrap_err().kind(), ErrorKind::Io);

        // A writer already parked in the slow capacity path sees the same
        // mapping when the failure is published.
        let queue = Arc::new(FlushQueue::default());
        let target = queue.submit(submitted_generation());
        let (done_tx, done_rx) = mpsc::channel();
        let waiter = Arc::clone(&queue);
        let handle = thread::spawn(move || {
            done_tx
                .send(waiter.check_capacity(1, false).map_err(|e| e.kind()))
                .unwrap();
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !queue.changed.notify_one() {
            assert!(
                std::time::Instant::now() < deadline,
                "capacity waiter did not park"
            );
            thread::sleep(Duration::from_millis(1));
        }
        queue.fail(Error::invalid_argument("injected flush failure"));
        assert_eq!(
            done_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("capacity waiter did not observe the failure")
                .unwrap_err(),
            ErrorKind::Background
        );
        handle.join().unwrap();
        assert_eq!(
            queue.wait(target).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
    }

    /// A flush worker failure with a non-`Background` I/O error: the direct
    /// error reaches the flush caller, and a writer parked on immutable-queue
    /// capacity (plus later writes) reports `Background`.
    #[test]
    fn flush_worker_io_failure_maps_write_admission_to_background() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(options().with_max_immutable_memtables(1), dir.path()).unwrap();
        let (running, release) = pause_next_flush(&db, true);
        db.put(b"first", &[1; (8 << 10) + 1]).unwrap();
        running.recv_timeout(Duration::from_secs(2)).unwrap();
        let target = db.flush_queue.target();

        // Park both a direct `flush()` waiter and a `put()` blocked on the full
        // immutable queue before releasing the failing flush worker.
        let (direct, parked_put) = thread::scope(|scope| {
            let flush = scope.spawn(|| db.flush());
            let writer = scope.spawn(|| db.put(b"parked", b"v"));
            wait_until(|| {
                let mut woke = 0;
                if db.flush_queue.notify_waiter_for_test() {
                    woke += 1;
                }
                if db.flush_queue.notify_waiter_for_test() {
                    woke += 1;
                }
                woke == 2
            });
            release.send(()).unwrap();
            (flush.join().unwrap(), writer.join().unwrap())
        });
        assert_eq!(direct.unwrap_err().kind(), ErrorKind::Io);
        assert_eq!(parked_put.unwrap_err().kind(), ErrorKind::Background);
        assert_eq!(
            db.flush_queue.wait(target).unwrap_err().kind(),
            ErrorKind::Io
        );
        assert_eq!(
            db.flush_queue
                .check_capacity(usize::MAX, false)
                .unwrap_err()
                .kind(),
            ErrorKind::Background
        );
        assert_eq!(
            db.flush_queue
                .check_capacity(usize::MAX, true)
                .unwrap_err()
                .kind(),
            ErrorKind::Background
        );
        assert_eq!(
            db.put(b"later", b"v").unwrap_err().kind(),
            ErrorKind::Background
        );
    }

    struct NamedOversizedProperty(String);

    impl crate::options::BlockPropertyCollector for NamedOversizedProperty {
        fn add(&mut self, _user_key: &[u8]) {}

        fn finish_block(&mut self) -> Vec<u8> {
            vec![7; u16::MAX as usize]
        }

        fn name(&self) -> &str {
            &self.0
        }
    }

    /// A flush build failure with `InvalidArgument` (oversized block-property
    /// metadata): same split as the I/O case, including a writer parked on
    /// immutable-queue capacity.
    #[test]
    fn flush_worker_invalid_argument_maps_write_admission_to_background() {
        let dir = tempfile::tempdir().unwrap();
        let factories: Vec<
            Arc<dyn Fn() -> Box<dyn crate::options::BlockPropertyCollector> + Send + Sync>,
        > = (0..1024)
            .map(|i| {
                let name = format!("p{i:04}");
                let factory = move || -> Box<dyn crate::options::BlockPropertyCollector> {
                    Box::new(NamedOversizedProperty(name.clone()))
                };
                Arc::new(factory)
                    as Arc<
                        dyn Fn() -> Box<dyn crate::options::BlockPropertyCollector> + Send + Sync,
                    >
            })
            .collect();
        let db = DB::open(
            options()
                .with_max_immutable_memtables(1)
                .with_block_property_collectors(factories),
            dir.path(),
        )
        .unwrap();
        let (running, release) = pause_next_flush(&db, false);
        db.put(b"first", &[1; (8 << 10) + 1]).unwrap();
        running.recv_timeout(Duration::from_secs(2)).unwrap();
        let target = db.flush_queue.target();

        let parked_put = thread::scope(|scope| {
            let writer = scope.spawn(|| db.put(b"parked", b"v"));
            wait_until(|| db.flush_queue.notify_waiter_for_test());
            release.send(()).unwrap();
            writer.join().unwrap()
        });
        assert_eq!(parked_put.unwrap_err().kind(), ErrorKind::Background);
        assert_eq!(
            db.flush_queue.wait(target).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            db.flush_queue
                .check_capacity(usize::MAX, false)
                .unwrap_err()
                .kind(),
            ErrorKind::Background
        );
        assert_eq!(
            db.put(b"later", b"v").unwrap_err().kind(),
            ErrorKind::Background
        );
    }

    #[test]
    fn owed_key_memtable_probe_ignores_range_deletion_only_start() {
        let mem = MemTable::new();
        mem.put(b"z", b"anchor", 1, crate::types::ValueType::Value);
        mem.put(b"b", b"c", 5, crate::types::ValueType::RangeDeletion);
        let owed: HashSet<Vec<u8>> = [b"b".to_vec()].into_iter().collect();

        assert!(
            !memtable_contains_any_owed_key(&mem, &owed),
            "RangeDeletion start at owed key b must not mark unrelated flush eligible"
        );

        mem.put(b"b", b"older", 2, crate::types::ValueType::Value);
        assert!(
            memtable_contains_any_owed_key(&mem, &owed),
            "older point entry at owed key b past RangeDeletion start must remain eligible"
        );
    }
}
