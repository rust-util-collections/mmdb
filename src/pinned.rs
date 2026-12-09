//! Retained view of a point-read value.

use crate::{memtable::MemTablePin, types::LazyValue};
use std::{
    ops::{Deref, Range},
    sync::Arc,
};

/// Immutable bytes returned by [`crate::DB::get_pinned`] or by an occupied
/// result slot in [`crate::DB::get_many_pinned`].
///
/// A nonempty pin normally keeps its entire SST block (up to 64 MiB) or
/// memtable arena alive, including after eviction, compaction, and database
/// close. Uncached scalar SST point reads may instead return an inline copy of
/// the value bytes rather than retaining the full block. Those retained bytes
/// are outside the cache and write-buffer budgets. Use [`Self::into_vec`] to
/// retain just the value.
pub struct PinnedSlice(LazyValue);

/// Projection at a visible point entry. Existence and owned-byte reads avoid
/// constructing a pin or touching its backing owner's reference count.
pub(crate) trait PointValue: Sized {
    fn project(value: &[u8], pin: impl FnOnce() -> PinnedSlice) -> Self;
    /// Project a validated value from a cache miss. When the block is disposable
    /// and its excess capacity is bounded, the result can take the allocation.
    fn project_uncached(data: &mut Vec<u8>, range: Range<usize>, transfer: bool) -> Self;
    fn byte_len(&self) -> usize;
}

impl PointValue for usize {
    #[inline]
    fn project(value: &[u8], _pin: impl FnOnce() -> PinnedSlice) -> Self {
        value.len()
    }
    #[inline]
    fn project_uncached(_: &mut Vec<u8>, range: Range<usize>, _: bool) -> Self {
        range.len()
    }
    #[inline]
    fn byte_len(&self) -> usize {
        *self
    }
}

impl PointValue for Vec<u8> {
    #[inline]
    fn project(value: &[u8], _pin: impl FnOnce() -> PinnedSlice) -> Self {
        value.to_vec()
    }
    #[inline]
    fn project_uncached(data: &mut Vec<u8>, range: Range<usize>, transfer: bool) -> Self {
        if transfer {
            let mut owned = std::mem::take(data);
            let len = range.len();
            owned.copy_within(range, 0);
            owned.truncate(len);
            owned
        } else {
            data[range].to_vec()
        }
    }
    #[inline]
    fn byte_len(&self) -> usize {
        self.len()
    }
}

impl PointValue for PinnedSlice {
    #[inline]
    fn project(value: &[u8], pin: impl FnOnce() -> Self) -> Self {
        if value.is_empty() {
            Self(LazyValue::empty())
        } else {
            pin()
        }
    }
    #[inline]
    fn project_uncached(data: &mut Vec<u8>, range: Range<usize>, transfer: bool) -> Self {
        if transfer {
            Self::from_block(
                Arc::new(std::mem::take(data)),
                range.start as u32,
                range.len() as u32,
            )
        } else {
            Self::from_inline(data[range].to_vec())
        }
    }
    #[inline]
    fn byte_len(&self) -> usize {
        self.len()
    }
}

impl PinnedSlice {
    pub(crate) fn from_block(data: Arc<Vec<u8>>, offset: u32, len: u32) -> Self {
        Self(LazyValue::BlockRef { data, offset, len })
    }

    pub(crate) fn from_inline(data: Vec<u8>) -> Self {
        Self(LazyValue::Inline(data))
    }

    pub(crate) fn from_memtable(pin: MemTablePin) -> Self {
        Self(LazyValue::MemTable(pin))
    }

    pub(crate) fn repin(&self) -> Self {
        Self(self.0.clone())
    }

    /// Report the SST-backed allocation a pin retains, as `(identity, charge)`
    /// for grouped-read retention checks in `test-utils` experiments.
    ///
    /// `identity` names the retained backing for deduplication and is unique
    /// only while that backing stays live (it is an address, never
    /// dereferenced); `charge` is the retained capacity in bytes. A pin
    /// holding a cached SST block reports the shared block's ID and the whole
    /// block buffer's capacity. An uncached scalar read reports either the
    /// block scratch buffer it retained for a large value, with that buffer's
    /// capacity, or, when the value was copied out instead, the inline
    /// value-only allocation, whose capacity equals the visible value length.
    /// Memtable-backed and empty pins return `None` because they retain no
    /// SST allocation.
    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn sst_backing_charge(&self) -> Option<(usize, usize)> {
        match &self.0 {
            LazyValue::BlockRef { data, .. } => Some((Arc::as_ptr(data) as usize, data.capacity())),
            LazyValue::Inline(data) if !data.is_empty() => {
                Some((data.as_ptr() as usize, data.capacity()))
            }
            _ => None,
        }
    }

    /// Copy the value bytes and release this pin.
    pub fn into_vec(self) -> Vec<u8> {
        self.0.into_vec()
    }
}

impl Deref for PinnedSlice {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.0.as_slice()
    }
}

impl AsRef<[u8]> for PinnedSlice {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl std::fmt::Debug for PinnedSlice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.as_ref().fmt(f)
    }
}
