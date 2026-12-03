//! MergingIterator: merges multiple sorted iterators into a single sorted stream.
//!
//! Uses a min-heap for O(N·log K) performance instead of O(N·K) linear scan.

use std::{cmp::Ordering, sync::Arc};

use crate::{
    Error,
    options::IterConfig,
    types::{LazyValue, compare_internal_key},
};

pub use crate::iterator::source::{IterSource, SeekableIterator};

/// Monomorphized comparator for [`MergingIterator`] so hot heap comparisons
/// inline directly without function-pointer indirection.
pub trait KeyComparator {
    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering;
}

/// Zero-sized internal-key comparator used by [`crate::DBIterator`].
#[derive(Clone, Copy, Default)]
pub struct InternalKeyComparator;

impl KeyComparator for InternalKeyComparator {
    #[inline(always)]
    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        compare_internal_key(a, b)
    }
}

impl<F: Fn(&[u8], &[u8]) -> Ordering> KeyComparator for F {
    #[inline(always)]
    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        self(a, b)
    }
}

/// Direction of iteration for MergingIterator.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Direction {
    Forward,
    Backward,
}

/// Merges multiple sorted iterators using a heap for O(N·log K) performance.
///
/// Supports bidirectional iteration:
/// - Forward: min-heap (smallest key at top)
/// - Backward: max-heap (largest key at top)
pub struct MergingIterator<C: KeyComparator = InternalKeyComparator> {
    sources: Vec<IterSource>,
    compare: C,
    /// Heap of source indices.
    heap: Vec<usize>,
    /// Number of valid entries in the heap.
    heap_size: usize,
    /// Whether the heap has been built.
    initialized: bool,
    /// Current direction of iteration.
    direction: Direction,
    /// Current key (for direction switching).
    current_key: Vec<u8>,
    /// Fast path: bypass heap when exactly one source exists.
    /// Models RocksDB's MergeIteratorBuilder single-source optimization.
    single_source: bool,
    /// First source error observed. Once set the merged stream is over: a
    /// failed source must not be treated as exhausted (older versions from
    /// other sources would stand in for its unread entries), and later seeks
    /// are skipped so a source's own reset cannot clear the failure.
    error: Option<Error>,
}

impl<F: Fn(&[u8], &[u8]) -> Ordering> MergingIterator<F> {
    pub fn new(sources: Vec<IterSource>, compare: F) -> Self {
        Self::with_comparator(sources, compare)
    }
}

impl<C: KeyComparator> MergingIterator<C> {
    pub fn with_comparator(sources: Vec<IterSource>, compare: C) -> Self {
        let n = sources.len();
        let single = n == 1;
        Self {
            sources,
            compare,
            heap: (0..n).collect(),
            heap_size: 0,
            initialized: false,
            direction: Direction::Forward,
            single_source: single,
            current_key: Vec::new(),
            error: None,
        }
    }

    /// Record `idx`'s error, if any, now that it has no entry to offer.
    /// Returns true once the merged stream has failed.
    fn latch_source_error(&mut self, idx: usize) -> bool {
        if self.error.is_none() {
            self.error = self.sources[idx].iter_error().cloned();
        }
        if self.error.is_some() {
            self.heap_size = 0;
        }
        self.error.is_some()
    }

    /// Drop the heap top, whose source ran out of entries.
    fn remove_exhausted_top(&mut self, idx: usize) {
        if self.latch_source_error(idx) {
            return;
        }
        self.heap_size -= 1;
        if self.heap_size > 0 {
            self.heap.swap(0, self.heap_size);
            self.sift_down(0);
        }
    }

    /// Build the initial heap from all non-exhausted sources.
    fn init_heap(&mut self) {
        self.build_heap(true);
    }

    /// Rebuild the heap after `seek_to` positioned every source. Each source
    /// already decoded its entry, so a first-block readahead hint would only
    /// fetch a block the seek usually did not land on.
    fn init_heap_positioned(&mut self) {
        self.build_heap(false);
    }

    fn build_heap(&mut self, prefetch: bool) {
        if self.initialized {
            return;
        }
        self.initialized = true;

        // Backward seeks already seeded the buffers. Forward peek/prefetch
        // would reopen a source that correctly exhausted before its first key.
        if self.direction == Direction::Forward {
            // Phase 1: issue prefetch hints for all seekable sources (overlaps I/O)
            if prefetch {
                for source in self.sources.iter_mut() {
                    source.prefetch_hint();
                }
            }
            // Phase 2: peek keys of all sources (values stay unmaterialized until taken).
            for source in self.sources.iter_mut() {
                let _ = source.peek_key_only();
            }
        }

        // Collect non-exhausted source indices into the existing heap buffer.
        self.heap.clear();
        for i in 0..self.sources.len() {
            if self.sources[i].has_peeked {
                self.heap.push(i);
            } else if self.latch_source_error(i) {
                return;
            }
        }
        self.heap_size = self.heap.len();

        // Build heap (bottom-up)
        if self.heap_size > 1 {
            let start = (self.heap_size / 2).saturating_sub(1);
            for i in (0..=start).rev() {
                self.sift_down(i);
            }
        }
    }

    /// Compare two in-heap sources by their peeked key (direction-aware).
    /// In Forward mode: true if a < b (min-heap).
    /// In Backward mode: true if a > b (max-heap).
    #[inline(always)]
    fn source_less(&self, a: usize, b: usize) -> bool {
        let sa = &self.sources[a];
        let sb = &self.sources[b];
        debug_assert!(sa.has_peeked && sb.has_peeked);
        let cmp = self
            .compare
            .compare(sa.peeked_key.as_slice(), sb.peeked_key.as_slice());
        match self.direction {
            Direction::Forward => cmp == Ordering::Less,
            Direction::Backward => cmp == Ordering::Greater,
        }
    }

    fn sift_down(&mut self, mut pos: usize) {
        loop {
            let left = 2 * pos + 1;
            let right = 2 * pos + 2;
            let mut smallest = pos;

            if left < self.heap_size && self.source_less(self.heap[left], self.heap[smallest]) {
                smallest = left;
            }
            if right < self.heap_size && self.source_less(self.heap[right], self.heap[smallest]) {
                smallest = right;
            }

            if smallest == pos {
                break;
            }
            self.heap.swap(pos, smallest);
            pos = smallest;
        }
    }

    /// Get the next (key, value) pair from the merged stream (forward direction).
    pub fn next_entry(&mut self) -> Option<(Vec<u8>, LazyValue)> {
        if self.error.is_some() {
            return None;
        }
        // Direction check must come before single-source fast path:
        // after prev_entry() sets direction=Backward, the source is
        // backward-positioned and must be re-seeked forward.
        if self.direction != Direction::Forward {
            self.switch_to_forward();
        }

        // Single-source fast path: bypass heap entirely.
        if self.single_source {
            if !self.initialized {
                self.initialized = true;
                self.sources[0].prefetch_hint();
                let _ = self.sources[0].peek_key_only();
            }
            let entry = self.sources[0].take_peeked();
            if let Some(ref entry) = entry {
                // Track current key for direction switching (same as multi-source path).
                self.current_key.clear();
                self.current_key.extend_from_slice(&entry.0);
                let _ = self.sources[0].peek_key_only();
            }
            if !self.sources[0].has_peeked {
                self.latch_source_error(0);
            }
            return entry;
        }

        self.init_heap();

        if self.heap_size == 0 {
            return None;
        }

        // The minimum is at heap[0]
        let min_idx = self.heap[0];
        let entry = self.sources[min_idx].take_peeked()?;

        self.current_key.clear();
        self.current_key.extend_from_slice(&entry.0);

        // Advance the source and peek its next key
        let _ = self.sources[min_idx].peek_key_only();

        if self.sources[min_idx].has_peeked {
            // Source still has entries — sift down to maintain heap
            self.sift_down(0);
        } else {
            // Source exhausted (or failed) — remove from heap
            self.remove_exhausted_top(min_idx);
        }

        Some(entry)
    }

    /// Get the previous key, value and source index in backward order,
    /// recycling caller buffers via `swap` (`0` steady-state heap allocations).
    pub fn prev_entry_into(
        &mut self,
        key_out: &mut Vec<u8>,
        val_out: &mut LazyValue,
    ) -> Option<usize> {
        if self.error.is_some() {
            return None;
        }
        if self.direction != Direction::Backward {
            self.switch_to_backward();
        }

        // Single-source fast path: bypass heap entirely (mirrors next_entry).
        if self.single_source {
            self.initialized = true;
            if !self.sources[0].has_peeked {
                self.latch_source_error(0);
                return None;
            }
            if !self.sources[0].take_peeked_into(key_out, val_out) {
                self.latch_source_error(0);
                return None;
            }
            self.current_key.clear();
            self.current_key.extend_from_slice(key_out);
            if !self.sources[0].prev_advance() {
                self.latch_source_error(0);
            }
            return Some(0);
        }

        self.init_heap();

        if self.heap_size == 0 {
            return None;
        }

        // In backward mode, heap[0] is the source with the LARGEST key (max-heap)
        let max_idx = self.heap[0];
        if !self.sources[max_idx].take_peeked_into(key_out, val_out) {
            return None;
        }

        self.current_key.clear();
        self.current_key.extend_from_slice(key_out);

        // Move this source backward (after `take_peeked_into` recycled `key_out`/`val_out`
        // into `self.sources[max_idx]`).
        if self.sources[max_idx].prev_advance() {
            self.sift_down(0);
        } else {
            self.remove_exhausted_top(max_idx);
        }

        Some(max_idx)
    }

    /// Get the previous key, value and source index in backward order.
    #[cfg(test)]
    pub fn prev_entry(&mut self) -> Option<(Vec<u8>, LazyValue, usize)> {
        let mut key = Vec::new();
        let mut val = LazyValue::empty();
        self.prev_entry_into(&mut key, &mut val)
            .map(|src| (key, val, src))
    }

    /// Switch from backward to forward direction.
    fn switch_to_forward(&mut self) {
        self.direction = Direction::Forward;
        self.initialized = false;
        if self.current_key.is_empty() {
            for source in self.sources.iter_mut() {
                source.seek_to_first_impl();
            }
            self.init_heap();
        } else {
            // Re-seek ALL sources: in-heap sources hold peeked entries
            // from the backward (max-heap) direction and are not valid
            // for a forward (min-heap) without re-positioning.
            for source in self.sources.iter_mut() {
                let cmp = |a: &[u8], b: &[u8]| self.compare.compare(a, b);
                source.seek_to(&self.current_key, &cmp);
            }
            self.init_heap_positioned();
        }
    }

    /// Switch from forward to backward direction.
    fn switch_to_backward(&mut self) {
        self.direction = Direction::Backward;
        if self.current_key.is_empty() {
            for source in self.sources.iter_mut() {
                source.seek_to_last_impl();
            }
        } else {
            // Re-seek ALL sources: in-heap sources hold peeked entries
            // from the forward (min-heap) direction and are not valid
            // for a backward (max-heap) without re-positioning.
            for source in self.sources.iter_mut() {
                let cmp = |a: &[u8], b: &[u8]| self.compare.compare(a, b);
                source.seek_for_prev_to(&self.current_key, &cmp);
            }
        }
        self.initialized = false;
        self.init_heap();
    }

    /// Collect all entries.
    #[cfg(test)]
    pub fn collect_all(&mut self) -> Vec<(Vec<u8>, LazyValue)> {
        let mut result = Vec::new();
        while let Some(entry) = self.next_entry() {
            result.push(entry);
        }
        result
    }

    /// Seek all sources to a target key, then rebuild the heap.
    /// Uses `seek_to` for seekable sources (O(log N) binary search)
    /// instead of forward-only linear scan.
    pub fn seek(&mut self, target: &[u8]) {
        if self.error.is_some() {
            return;
        }
        self.direction = Direction::Forward;
        for source in self.sources.iter_mut() {
            let cmp = |a: &[u8], b: &[u8]| self.compare.compare(a, b);
            source.seek_to(target, &cmp);
        }
        self.current_key.clear();
        if self.single_source {
            self.initialized = true;
            if !self.sources[0].has_peeked {
                self.latch_source_error(0);
            }
            return;
        }
        // Rebuild heap
        self.initialized = false;
        self.init_heap_positioned();
    }

    /// Optimized seek: when `try_next` is true and the current position is <=
    /// target (forward direction), try advancing sources with up to 4 `next()`
    /// calls before falling back to a full seek.  This avoids expensive binary
    /// search + I/O when keys are nearby (e.g. sequential prefix scans).
    pub fn seek_opt(&mut self, target: &[u8], try_next: bool) {
        if self.error.is_some() {
            return;
        }
        // Fast path: if we can try seek-using-next and we're already forward
        // with a known position strictly before target, attempt incremental advancement.
        if try_next
            && self.direction == Direction::Forward
            && !self.current_key.is_empty()
            && self.compare.compare(self.current_key.as_slice(), target) == Ordering::Less
        {
            const MAX_STEPS: usize = 4;

            if self.single_source {
                // Single-source: advance up to MAX_STEPS before falling back to full seek,
                // latching any read/decode error before a fallback seek could run.
                let mut stepped = 0;
                let mut reached = false;
                if self.sources[0]
                    .peek_key_only()
                    .is_some_and(|k| self.compare.compare(k, target) != Ordering::Less)
                {
                    reached = true;
                } else if self.latch_source_error(0) {
                    self.current_key.clear();
                    return;
                } else if !self.sources[0].has_peeked {
                    reached = true;
                }
                while !reached {
                    self.sources[0].skip_peeked();
                    stepped += 1;
                    if let Some(k) = self.sources[0].peek_key_only() {
                        if self.compare.compare(k, target) != Ordering::Less {
                            reached = true;
                            break;
                        }
                    } else if self.latch_source_error(0) {
                        self.current_key.clear();
                        return;
                    } else {
                        reached = true;
                        break;
                    }
                    if stepped >= MAX_STEPS {
                        break;
                    }
                }
                if !reached {
                    let cmp = |a: &[u8], b: &[u8]| self.compare.compare(a, b);
                    self.sources[0].seek_to(target, &cmp);
                    if !self.sources[0].has_peeked {
                        self.latch_source_error(0);
                    }
                }
                self.current_key.clear();
                return;
            }

            // Multi-source: advance each source individually
            self.init_heap();
            for i in 0..self.sources.len() {
                if !self.sources[i].has_peeked {
                    continue;
                }
                let key_less = {
                    let k = self.sources[i].peeked_key.as_slice();
                    self.compare.compare(k, target) == Ordering::Less
                };
                if !key_less {
                    continue; // already >= target
                }
                // Try stepping forward
                let mut stepped = 0;
                let mut reached = false;
                loop {
                    self.sources[i].skip_peeked();
                    stepped += 1;
                    if let Some(k) = self.sources[i].peek_key_only() {
                        if self.compare.compare(k, target) != Ordering::Less {
                            reached = true;
                            break;
                        }
                    } else if self.latch_source_error(i) {
                        // The fallback seek below would clear the failure.
                        return;
                    } else {
                        // Clean exhaustion: no later entry exists, so a
                        // fallback seek could only re-open and re-read the
                        // source (mirrors the single-source path above).
                        reached = true;
                        break;
                    }
                    if stepped >= MAX_STEPS {
                        break;
                    }
                }
                if !reached {
                    // Not yet at target — fallback to full seek
                    let cmp = |a: &[u8], b: &[u8]| self.compare.compare(a, b);
                    self.sources[i].seek_to(target, &cmp);
                }
            }
            // Rebuild heap
            self.initialized = false;
            self.current_key.clear();
            self.init_heap_positioned();
            return;
        }

        // Fallback to full seek
        self.seek(target);
    }

    /// Seek all sources for prev to a target key, then rebuild the max-heap.
    pub fn seek_for_prev(&mut self, target: &[u8]) {
        if self.error.is_some() {
            return;
        }
        self.direction = Direction::Backward;
        for source in self.sources.iter_mut() {
            let cmp = |a: &[u8], b: &[u8]| self.compare.compare(a, b);
            source.seek_for_prev_to(target, &cmp);
        }
        self.current_key.clear();
        self.initialized = false;
        self.init_heap();
    }

    /// Peek the minimum key and the index of the source that supplies it.
    #[inline]
    pub fn peek_key(&mut self) -> Option<(&[u8], usize)> {
        if self.error.is_some() {
            return None;
        }
        if self.direction != Direction::Forward {
            self.switch_to_forward();
        }

        if self.single_source {
            if !self.initialized {
                self.initialized = true;
                self.sources[0].prefetch_hint();
            }
            if self.sources[0].peek_key_only().is_none() {
                self.latch_source_error(0);
                return None;
            }
            return self.sources[0].peek_key_only().map(|key| (key, 0));
        }

        self.init_heap();
        if self.heap_size == 0 {
            return None;
        }
        let min_idx = self.heap[0];
        self.sources[min_idx]
            .peek_key_only()
            .map(|key| (key, min_idx))
    }

    /// Advance past the current minimum entry (discard it).
    /// For single-source: clears peeked flag and re-peeks (reuses buffer capacity).
    /// For multi-source: pops heap top, advances source, sifts down.
    ///
    /// Does NOT update current_key — only take_entry_into() and next_entry()/prev_entry()
    /// do that. Direction switching always uses explicit seek (seek_for_prev, seek)
    /// which re-positions independently of current_key.
    #[inline]
    pub fn advance_entry(&mut self) {
        if self.error.is_some() {
            return;
        }
        if self.single_source {
            self.sources[0].skip_peeked();
            if self.sources[0].peek_key_only().is_none() {
                self.latch_source_error(0);
            }
            return;
        }

        if self.heap_size == 0 {
            return;
        }

        let min_idx = self.heap[0];
        self.sources[min_idx].skip_peeked();
        let _ = self.sources[min_idx].peek_key_only();

        if self.sources[min_idx].has_peeked {
            self.sift_down(0);
        } else {
            self.remove_exhausted_top(min_idx);
        }
    }

    /// Take the current minimum entry into caller-recycled buffers via `swap`
    /// (`0` heap allocations in steady state).
    #[inline]
    pub(crate) fn take_entry_into(
        &mut self,
        key_out: &mut Vec<u8>,
        val_out: &mut LazyValue,
    ) -> bool {
        if self.error.is_some() {
            return false;
        }
        if self.single_source {
            if !self.sources[0].take_peeked_into(key_out, val_out) {
                return false;
            }
            self.current_key.clear();
            self.current_key.extend_from_slice(key_out);
            if self.sources[0].peek_key_only().is_none() {
                self.latch_source_error(0);
            }
            return true;
        }

        if self.heap_size == 0 {
            return false;
        }

        let min_idx = self.heap[0];
        if !self.sources[min_idx].take_peeked_into(key_out, val_out) {
            return false;
        }

        self.current_key.clear();
        self.current_key.extend_from_slice(key_out);

        let _ = self.sources[min_idx].peek_key_only();

        if self.sources[min_idx].has_peeked {
            self.sift_down(0);
        } else {
            self.remove_exhausted_top(min_idx);
        }

        true
    }

    /// Seek all sources to first, rebuild the min-heap.
    pub fn seek_to_first(&mut self) {
        if self.error.is_some() {
            return;
        }
        self.direction = Direction::Forward;
        for source in self.sources.iter_mut() {
            source.seek_to_first_impl();
        }
        self.current_key.clear();
        if self.single_source {
            self.initialized = true;
            if !self.sources[0].has_peeked {
                self.latch_source_error(0);
            }
            return;
        }
        self.initialized = false;
        self.init_heap();
    }

    /// Seek all sources to last, rebuild the max-heap.
    pub fn seek_to_last_merge(&mut self) {
        if self.error.is_some() {
            return;
        }
        self.direction = Direction::Backward;
        for source in self.sources.iter_mut() {
            source.seek_to_last_impl();
        }
        self.current_key.clear();
        self.initialized = false;
        self.init_heap();
    }

    /// Set iteration bounds and propagate them to all sub-iterators.
    /// `lower` is inclusive, `upper` is exclusive (user keys).
    pub fn set_config(&mut self, config: Arc<IterConfig>) {
        for source in self.sources.iter_mut() {
            source.set_config(config.clone());
        }
    }

    pub fn source_level(&self, index: usize) -> usize {
        self.sources[index].level
    }

    /// True once a source failed; the merged stream then yields nothing.
    pub fn has_failed(&self) -> bool {
        self.error.is_some()
    }

    /// Return the first error from any source iterator. A latched error
    /// stays reported for the iterator's lifetime.
    /// Use after iteration returns `None` to distinguish normal exhaustion
    /// from I/O failures.
    pub fn error(&self) -> Option<&Error> {
        if self.error.is_some() {
            return self.error.as_ref();
        }
        for source in &self.sources {
            if let Some(e) = source.iter_error() {
                return Some(e);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Regression: after `seek` positioned and decoded every source, the heap
    /// rebuild still hinted readahead of data block 0 in each SST, which the
    /// seek had usually not landed on.
    #[test]
    fn seek_does_not_hint_block_zero_readahead() {
        use std::sync::Arc;

        use crate::sst::table_builder::{TableBuildOptions, TableBuilder};
        use crate::sst::table_reader::{TableIterator, TableReader, WILLNEED_HINTS};
        use crate::types::{InternalKey, ValueType, compare_internal_key};

        let dir = tempfile::tempdir().unwrap();
        let readers: Vec<Arc<TableReader>> = (0..2)
            .map(|file| {
                let path = dir.path().join(format!("{file:06}.sst"));
                let mut builder = TableBuilder::new(
                    &path,
                    TableBuildOptions {
                        block_size: 1,
                        ..Default::default()
                    },
                )
                .unwrap();
                for i in 0..8u64 {
                    let key = format!("k{i}_{file}");
                    let ikey = InternalKey::new(key.as_bytes(), 1, ValueType::Value);
                    builder.add(ikey.as_bytes(), b"v").unwrap();
                }
                builder.finish().unwrap();
                Arc::new(TableReader::open(&path).unwrap())
            })
            .collect();
        let sources = || {
            readers
                .iter()
                .map(|r| IterSource::from_table_iter(TableIterator::new(Arc::clone(r))))
                .collect::<Vec<_>>()
        };
        let hints = || WILLNEED_HINTS.with(|h| h.get());

        let mut merger = MergingIterator::new(sources(), compare_internal_key);
        let before = hints();
        merger.seek(InternalKey::new(b"k5", 10, ValueType::Value).as_bytes());
        assert!(merger.next_entry().is_some());
        assert_eq!(hints(), before, "seek must not hint block 0");

        // The unpositioned initial build still hints each source's first block.
        let mut fresh = MergingIterator::new(sources(), compare_internal_key);
        assert!(fresh.next_entry().is_some());
        assert!(hints() >= before + 2);
    }

    #[test]
    fn backward_seek_keeps_exhausted_sources_out_of_heap() {
        for source_count in [1, 2] {
            let sources = (0..source_count)
                .map(|i| IterSource::new(vec![(vec![b'b' + i], b"value".to_vec())]))
                .collect();
            let mut merger = MergingIterator::new(sources, |a, b| a.cmp(b));
            merger.seek_for_prev(b"a");
            assert!(merger.prev_entry().is_none());
            assert!(merger.prev_entry().is_none());
            merger.seek_to_first();
            assert_eq!(merger.next_entry().unwrap().0, b"b");
        }
        let sources = [b"a", b"b"]
            .into_iter()
            .map(|key| IterSource::new(vec![(key.to_vec(), b"value".to_vec())]))
            .collect();
        let mut merger = MergingIterator::new(sources, |a, b| a.cmp(b));
        merger.seek_for_prev(b"a");
        assert_eq!(merger.prev_entry().unwrap().0, b"a");
        assert!(merger.prev_entry().is_none());
    }

    #[test]
    fn test_merging_iterator_basic() {
        let s1 = IterSource::new(vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
            (b"e".to_vec(), b"5".to_vec()),
        ]);
        let s2 = IterSource::new(vec![
            (b"b".to_vec(), b"2".to_vec()),
            (b"d".to_vec(), b"4".to_vec()),
            (b"f".to_vec(), b"6".to_vec()),
        ]);

        let mut merger = MergingIterator::new(vec![s1, s2], |a, b| a.cmp(b));
        let result = merger.collect_all();

        assert_eq!(result.len(), 6);
        let keys: Vec<&[u8]> = result.iter().map(|(k, _)| k.as_slice()).collect();
        assert_eq!(keys, vec![b"a", b"b", b"c", b"d", b"e", b"f"]);
    }

    #[test]
    fn test_merging_iterator_empty() {
        let mut merger: MergingIterator<_> =
            MergingIterator::new(vec![], |a: &[u8], b: &[u8]| a.cmp(b));
        assert!(merger.next_entry().is_none());
    }

    #[test]
    fn test_merging_iterator_single_source() {
        let s1 = IterSource::new(vec![
            (b"x".to_vec(), b"1".to_vec()),
            (b"y".to_vec(), b"2".to_vec()),
        ]);
        let mut merger = MergingIterator::new(vec![s1], |a, b| a.cmp(b));
        let result = merger.collect_all();
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_merging_iterator_duplicates() {
        let s1 = IterSource::new(vec![
            (b"a".to_vec(), b"s1".to_vec()),
            (b"b".to_vec(), b"s1".to_vec()),
        ]);
        let s2 = IterSource::new(vec![
            (b"a".to_vec(), b"s2".to_vec()),
            (b"c".to_vec(), b"s2".to_vec()),
        ]);

        let mut merger = MergingIterator::new(vec![s1, s2], |a, b| a.cmp(b));
        let result = merger.collect_all();

        // Both "a" entries should appear (source 1 first since it's checked first)
        assert_eq!(result.len(), 4);
        assert_eq!(result[0].0, b"a");
        assert_eq!(result[0].1.as_slice(), b"s1");
        assert_eq!(result[1].0, b"a");
        assert_eq!(result[1].1.as_slice(), b"s2");
    }

    #[test]
    fn test_merging_iterator_boxed_source() {
        let data = vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
        ];
        let s1 = IterSource::from_boxed(Box::new(data.into_iter()));
        let s2 = IterSource::new(vec![(b"b".to_vec(), b"2".to_vec())]);

        let mut merger = MergingIterator::new(vec![s1, s2], |a, b| a.cmp(b));
        let result = merger.collect_all();
        assert_eq!(result.len(), 3);
        assert_eq!(result[0].0, b"a");
        assert_eq!(result[1].0, b"b");
        assert_eq!(result[2].0, b"c");
    }

    #[test]
    fn test_merging_iterator_many_sources() {
        // Test with 50 sources to validate heap correctness
        let sources: Vec<IterSource> = (0..50)
            .map(|i| {
                IterSource::new(vec![
                    (format!("key_{:04}_{:02}", i * 2, i).into_bytes(), vec![]),
                    (
                        format!("key_{:04}_{:02}", i * 2 + 1, i).into_bytes(),
                        vec![],
                    ),
                ])
            })
            .collect();

        let mut merger = MergingIterator::new(sources, |a, b| a.cmp(b));
        let result = merger.collect_all();
        assert_eq!(result.len(), 100);

        // Verify sorted order
        for i in 1..result.len() {
            assert!(result[i].0 >= result[i - 1].0, "not sorted at {}", i);
        }
    }

    #[test]
    fn test_merging_iterator_seek() {
        let s1 = IterSource::new(vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
            (b"e".to_vec(), b"5".to_vec()),
        ]);
        let s2 = IterSource::new(vec![
            (b"b".to_vec(), b"2".to_vec()),
            (b"d".to_vec(), b"4".to_vec()),
            (b"f".to_vec(), b"6".to_vec()),
        ]);

        let mut merger = MergingIterator::new(vec![s1, s2], |a, b| a.cmp(b));
        merger.seek(b"c");
        let result = merger.collect_all();
        assert_eq!(result.len(), 4);
        assert_eq!(result[0].0, b"c");
        assert_eq!(result[1].0, b"d");
    }

    #[test]
    fn test_single_source_direction_switch() {
        // Bug 2 regression: single_source fast path must respect direction changes.
        // After prev_entry() sets direction=Backward, next_entry() must re-seek forward.
        let s1 = IterSource::new(vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
            (b"d".to_vec(), b"4".to_vec()),
        ]);

        let mut merger = MergingIterator::new(vec![s1], |a, b| a.cmp(b));

        // Forward: get "a", "b", "c"
        assert_eq!(merger.next_entry().unwrap().0, b"a");
        assert_eq!(merger.next_entry().unwrap().0, b"b");
        assert_eq!(merger.next_entry().unwrap().0, b"c");
        // current_key = "c"

        // Backward: switch_to_backward re-seeks to "c" (seek_for_prev),
        // peeked = "c", prev_entry returns "c"
        assert_eq!(merger.prev_entry().unwrap().0, b"c");
        // prev_advance moves to "b"
        assert_eq!(merger.prev_entry().unwrap().0, b"b");
        // current_key = "b"

        // Forward again: switch_to_forward re-seeks to "b",
        // stream resumes from "b" forward.
        // Without the fix, direction wouldn't be switched and this would fail.
        assert_eq!(merger.next_entry().unwrap().0, b"b");
        assert_eq!(merger.next_entry().unwrap().0, b"c");
        assert_eq!(merger.next_entry().unwrap().0, b"d");
        assert!(merger.next_entry().is_none());
    }

    #[test]
    fn single_source_seek_and_seek_opt_latch_source_errors() {
        use std::fs::OpenOptions;
        use std::io::{Read, Seek, SeekFrom, Write};
        use std::sync::Arc;

        use crate::iterator::level_iter::LevelIterator;
        use crate::manifest::version::TableFile;
        use crate::manifest::version_edit::FileMetaData;
        use crate::sst::table_builder::{TableBuildOptions, TableBuilder};
        use crate::sst::table_reader::TableReader;
        use crate::types::{InternalKey, ValueType, compare_internal_key};

        let dir = tempfile::tempdir().unwrap();
        let build_file = |num: u64, keys: &[&[u8]], corrupt_block: Option<usize>| -> TableFile {
            let path = dir.path().join(format!("{num:06}.sst"));
            let mut builder = TableBuilder::new(
                &path,
                TableBuildOptions {
                    block_size: 1,
                    bloom_bits_per_key: 0,
                    ..Default::default()
                },
            )
            .unwrap();
            for k in keys {
                let ik = InternalKey::new(k, 10, ValueType::Value);
                builder.add(ik.as_bytes(), b"v").unwrap();
            }
            let res = builder.finish().unwrap();
            if let Some(bidx) = corrupt_block {
                let r = TableReader::open(&path).unwrap();
                let h = r.cached_index_entries().unwrap()[bidx].handle;
                let mut f = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&path)
                    .unwrap();
                let crc = h.offset + h.size + 1;
                f.seek(SeekFrom::Start(crc)).unwrap();
                let mut b = [0u8; 1];
                f.read_exact(&mut b).unwrap();
                f.seek(SeekFrom::Start(crc)).unwrap();
                f.write_all(&[b[0].wrapping_add(1)]).unwrap();
            }
            TableFile {
                meta: FileMetaData {
                    number: num,
                    file_size: res.file_size,
                    smallest_key: res.smallest_key.unwrap(),
                    largest_key: res.largest_key.unwrap(),
                    has_range_deletions: false,
                },
                reader: Arc::new(TableReader::open(&path).unwrap()),
            }
        };

        let corrupt0 = build_file(1, &[b"a", b"b"], Some(0));
        let intact2 = build_file(2, &[b"z"], None);

        // 1. single_source seek() must latch has_failed() immediately.
        let mut m1 = MergingIterator::new(
            vec![IterSource::from_level_iter(
                LevelIterator::new(vec![corrupt0.clone(), intact2.clone()]).with_fill_cache(false),
            )],
            compare_internal_key,
        );
        m1.seek(InternalKey::new(b"a", 100, ValueType::Value).as_bytes());
        assert!(
            m1.has_failed(),
            "single_source seek() must latch has_failed()"
        );
        assert!(m1.error().is_some());

        // 2. single_source seek_to_first() must latch has_failed() immediately.
        let mut m2 = MergingIterator::new(
            vec![IterSource::from_level_iter(
                LevelIterator::new(vec![corrupt0, intact2.clone()]).with_fill_cache(false),
            )],
            compare_internal_key,
        );
        m2.seek_to_first();
        assert!(
            m2.has_failed(),
            "single_source seek_to_first() must latch has_failed()"
        );
        assert!(m2.error().is_some());

        // 3. single_source seek_opt(..., true) must latch a step read error and halt.
        let corrupt2 = build_file(3, &[b"a", b"b", b"c"], Some(2));
        let mut m3 = MergingIterator::new(
            vec![IterSource::from_level_iter(
                LevelIterator::new(vec![corrupt2, intact2]).with_fill_cache(false),
            )],
            compare_internal_key,
        );
        assert!(m3.next_entry().is_some()); // yields "a", peeks "b"
        m3.seek_opt(
            InternalKey::new(b"z", 100, ValueType::Value).as_bytes(),
            true,
        );
        assert!(
            m3.has_failed(),
            "single_source seek_opt() must latch step failure"
        );
        assert!(m3.error().is_some());
        assert!(m3.next_entry().is_none());
    }

    /// Regression: multi-source incremental stepping treated a cleanly
    /// exhausted source as "not yet at target" and ran a full `seek_to`,
    /// re-opening and re-reading an SST whose entries had just been consumed.
    /// With `fill_cache = false` that is an extra storage read; the
    /// single-source path already stops without the fallback seek. The source
    /// keeps a key past its iteration upper bound so the redundant seek cannot
    /// be rejected from file metadata alone: it must actually read a block.
    #[test]
    fn seek_opt_does_not_reseek_a_source_that_stepped_to_exhaustion() {
        use std::sync::Arc;

        use crate::iterator::level_iter::{LevelIterator, SEEK_TO_CALLS};
        use crate::manifest::version::TableFile;
        use crate::manifest::version_edit::FileMetaData;
        use crate::sst::table_builder::{TableBuildOptions, TableBuilder};
        use crate::sst::table_reader::{AFTER_BLOCK_READ, TableReader};
        use crate::types::{InternalKey, ValueType, compare_internal_key};

        fn build_level(
            dir: &std::path::Path,
            number: u64,
            keys: &[&[u8]],
            upper: Option<&[u8]>,
        ) -> IterSource {
            let path = dir.join(format!("{number:06}.sst"));
            let mut builder = TableBuilder::new(
                &path,
                TableBuildOptions {
                    bloom_bits_per_key: 0,
                    ..Default::default()
                },
            )
            .unwrap();
            let mut smallest = Vec::new();
            let mut largest = Vec::new();
            for (index, key) in keys.iter().enumerate() {
                let ikey = InternalKey::new(key, 10, ValueType::Value);
                if index == 0 {
                    smallest = ikey.as_bytes().to_vec();
                }
                largest = ikey.as_bytes().to_vec();
                builder.add(ikey.as_bytes(), b"v").unwrap();
            }
            builder.finish().unwrap();
            let file_size = std::fs::metadata(&path).unwrap().len();
            let reader = Arc::new(TableReader::open(&path).unwrap());
            let mut level = LevelIterator::new(vec![TableFile {
                meta: FileMetaData {
                    number,
                    file_size,
                    smallest_key: smallest,
                    largest_key: largest,
                    has_range_deletions: false,
                },
                reader,
            }])
            .with_fill_cache(false);
            if let Some(upper) = upper {
                level = level.with_range_hints(None, Some(upper.to_vec()));
            }
            IterSource::from_level_iter(level)
        }

        let dir = tempfile::tempdir().unwrap();
        // Source A runs out one step into the incremental advance: its bound
        // excludes `y`, but its file metadata still spans past the target, so
        // a fallback seek would have to read a data block. Source B reaches
        // the target within the step budget either way.
        let sources = vec![
            build_level(dir.path(), 1, &[b"a", b"b", b"y"], Some(b"x")),
            build_level(dir.path(), 2, &[b"c", b"d", b"e"], None),
        ];
        let mut merger = MergingIterator::new(sources, compare_internal_key);
        assert_eq!(
            merger.next_entry().unwrap().0,
            InternalKey::new(b"a", 10, ValueType::Value).as_bytes()
        );

        let extra_block_reads = std::rc::Rc::new(std::cell::Cell::new(0u32));
        let counter = std::rc::Rc::clone(&extra_block_reads);
        AFTER_BLOCK_READ.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || counter.set(counter.get() + 1)));
        });
        SEEK_TO_CALLS.with(|n| n.set(0));
        merger.seek_opt(
            InternalKey::new(b"d", 10, ValueType::Value).as_bytes(),
            true,
        );
        let block_reads = extra_block_reads.get();
        AFTER_BLOCK_READ.with(|hook| hook.borrow_mut().take());
        let fallback_seeks = SEEK_TO_CALLS.with(std::cell::Cell::get);
        assert_eq!(
            (fallback_seeks, block_reads),
            (0, 0),
            "stepping into clean exhaustion must not fall back to a seek \
             (fallback seeks, extra block reads)"
        );
        assert!(!merger.has_failed());
        assert_eq!(
            merger.next_entry().unwrap().0,
            InternalKey::new(b"d", 10, ValueType::Value).as_bytes()
        );
        assert_eq!(
            merger.next_entry().unwrap().0,
            InternalKey::new(b"e", 10, ValueType::Value).as_bytes()
        );
        assert!(merger.next_entry().is_none());
    }
}
