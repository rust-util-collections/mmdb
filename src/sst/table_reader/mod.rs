//! SST table reader: reads key-value pairs from an SST file.
mod iterator;
pub use iterator::TableIterator;

use std::{
    cmp::Ordering,
    fs::File,
    io,
    ops::{ControlFlow, Range},
    path::Path,
    sync::Arc,
};

#[cfg(not(unix))]
use parking_lot::Mutex;
use smallvec::SmallVec;

use crate::cache::block_cache::{BlockCache, CachedBlock, ValidatedKind};
use crate::error::{Error, ErrorKind, Result, ResultExt};
use crate::pinned::{PinnedSlice, PointValue};
use crate::sst::block::{
    Block, ColdLocateMatch, decode_entry_reuse, validate_block_restarts,
    validate_point_block_bytes_and_locate,
};
use crate::sst::filter::AlignedBytes;
use crate::sst::format::{
    BLOCK_TRAILER_SIZE, BlockHandle, CompressionType, FILTER_FORMAT_BLOCKED_64B,
    FILTER_FORMAT_NAME, FOOTER_SIZE, MAX_SEQUENCE_NAME, PREFIX_FILTER_LEN_NAME,
    RANGE_DEL_BLOCK_NAME, decode_footer, decode_index_entry,
};
use crate::sst::range::RangeFragment;
use crate::stats::DbStats;
use crate::types::{
    InternalKey, MAX_SEQUENCE_NUMBER, SequenceNumber, ValueType, compare_internal_key,
    decode_internal_key, pack_sequence_and_type, tombstone_overlaps_bounds,
};

/// A range tombstone: (begin_key, end_key, sequence_number).
type RangeTombstoneEntry = (Vec<u8>, Vec<u8>, SequenceNumber);

/// Outcome of a point lookup inside one SST file or data block.
type PointLookupOutcome<V> = Result<Option<(Option<V>, SequenceNumber)>>;

enum IndexCacheHit<R> {
    Resolved(R),
    Upgraded(Block),
}

/// Maximum allowed decompressed block size. Used by readers to cap
/// block buffer allocations from damaged length headers and by compaction to
/// reserve enough output file numbers when compacting compressed inputs.
pub(crate) const MAX_DECOMPRESSED_BLOCK_SIZE: usize = 64 * 1024 * 1024; // 64 MB

/// Parsed index entry: separator key + block handle + first key.
#[cfg(test)]
pub struct IndexEntry {
    /// Upper bound for this data block, strictly below the following block.
    pub separator_key: Vec<u8>,
    /// Handle pointing to the data block.
    pub handle: BlockHandle,
    /// First key of the data block for deferred block reads.
    pub first_key: Vec<u8>,
}

/// Shared index entries parsed from the SST index block.
#[cfg(test)]
type IndexEntries = Arc<Vec<IndexEntry>>;

/// A first data block read, checksummed, and decompressed by
/// [`TableReader::prepare_first_block_pin`], ready to be published into the
/// shared cache by [`TableReader::publish_prepared_pin`] without further I/O.
pub struct PreparedBlockPin {
    file_number: u64,
    index_leaf: Option<(u64, u64, Block)>,
    offset: u64,
    compressed_size: u64,
    data: Block,
}

/// Bloom filter data and range-del handle read from SST metaindex.
struct MetaIndexData {
    max_sequence: Option<SequenceNumber>,
    bloom: Option<Vec<u8>>,
    prefix: Option<Vec<u8>>,
    prefix_len: Option<usize>,
    range_del_handle: Option<BlockHandle>,
    min_offset: u64,
}

// Test-only seam: fires once, immediately before `prepare_first_block_pin`
// reads its data block, so a test can deterministically prove that step
// runs unlocked (e.g. by blocking here while a concurrent write proceeds).
// `pub(crate)` + thread-local so `db.rs`'s own tests can reach it without
// any cross-test leakage; `#[cfg(test)]`-only so it never builds into
// `test-utils` or release.
#[cfg(test)]
thread_local! {
    pub(crate) static PREPARE_FIRST_BLOCK_PIN_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    /// Fires once on this thread right after a block's raw bytes are read.
    pub(crate) static AFTER_BLOCK_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    /// Readahead hints issued on this thread.
    pub(crate) static WILLNEED_HINTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// `(offset, len)` byte spans passed to `advise_willneed` on this thread.
    pub(crate) static WILLNEED_RANGES: std::cell::RefCell<Vec<(u64, u64)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Maximum retained capacity for the thread-local cold-read scratch buffer.
/// Oversized blocks are released immediately after use so a single large block
/// cannot pin memory indefinitely in a worker thread.
const COLD_SCRATCH_MAX_CAP: usize = 64 * 1024;

thread_local! {
    static COLD_BLOCK_SCRATCH: std::cell::RefCell<Vec<u8>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

struct ScratchCapGuard<'a>(&'a mut Vec<u8>);

impl Drop for ScratchCapGuard<'_> {
    fn drop(&mut self) {
        if self.0.capacity() > COLD_SCRATCH_MAX_CAP {
            *self.0 = Vec::new();
        }
    }
}

/// An open, immutable SST file. On unix, block reads are positional
/// (`pread`), so concurrent cache misses on one file proceed in parallel;
/// elsewhere a mutex guards the shared file cursor.
struct SstFile {
    #[cfg(unix)]
    file: File,
    #[cfg(not(unix))]
    file: Mutex<File>,
    /// Captured at open; SST files never change size.
    size: u64,
}

impl SstFile {
    fn new(file: File, size: u64) -> Self {
        Self {
            #[cfg(unix)]
            file,
            #[cfg(not(unix))]
            file: Mutex::new(file),
            size,
        }
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.file.read_exact_at(buf, offset)
        }
        #[cfg(not(unix))]
        {
            use std::io::{Read, Seek, SeekFrom};
            let mut file = self.file.lock();
            file.seek(SeekFrom::Start(offset))?;
            file.read_exact(buf)
        }
    }
}

/// Consecutive index partitions can represent historical versions of the
/// same large key. Keep the shared user bytes only once in the resident root.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct PartitionKey {
    prefix: Arc<[u8]>,
    trailer: [u8; 8],
}

impl PartitionKey {
    fn decode(bytes: &[u8], previous: &mut Option<Arc<[u8]>>) -> Result<Self> {
        let (prefix, _, _) = decode_internal_key(bytes)?;
        if previous.as_deref() != Some(prefix) {
            *previous = Some(Arc::from(prefix));
        }
        Ok(Self {
            prefix: previous.as_ref().unwrap().clone(),
            trailer: bytes[prefix.len()..].try_into().unwrap(),
        })
    }

    fn compare_internal(&self, key: &[u8]) -> Ordering {
        let Some(n) = key.len().checked_sub(8) else {
            return Ordering::Greater;
        };
        self.prefix
            .as_ref()
            .cmp(&key[..n])
            .then_with(|| self.trailer[..].cmp(&key[n..]))
    }
}

// A shortened separator lies strictly between two user keys. Its trailer
// sorts before every point at that user key, so equality also excludes the
// preceding block when searching for a point or an inclusive lower bound.
fn separator_precedes(comparison: Ordering, separator: &[u8]) -> bool {
    comparison.is_lt()
        || (comparison.is_eq()
            && separator.ends_with(
                &(!pack_sequence_and_type(MAX_SEQUENCE_NUMBER, ValueType::RangeDeletion))
                    .to_be_bytes(),
            ))
}

struct RangePartition {
    begin: Vec<u8>,
    end: Vec<u8>,
    handle: BlockHandle,
}

fn handles_strictly_ascending(prev: BlockHandle, next: BlockHandle) -> bool {
    prev.size > 0
        && next.size > 0
        && prev
            .offset
            .checked_add(prev.size)
            .and_then(|n| n.checked_add(BLOCK_TRAILER_SIZE as u64))
            .is_some_and(|end| end <= next.offset)
}

fn decode_interval(value: &[u8]) -> Result<(&[u8], &[u8])> {
    let length = value
        .get(..4)
        .ok_or_else(|| Error::corruption("truncated range interval"))?;
    let length = u32::from_le_bytes(length.try_into().unwrap()) as usize;
    let (begin, seqs) = value[4..]
        .split_at_checked(length)
        .ok_or_else(|| Error::corruption("truncated interval begin"))?;
    if seqs.is_empty() || !seqs.len().is_multiple_of(8) {
        return Err(Error::corruption("invalid interval sequences"));
    }
    Ok((begin, seqs))
}

/// Reader for an SST file.
pub struct TableReader {
    file_number: u64,
    partitions: Vec<(PartitionKey, BlockHandle)>,
    index_dir_pages: Vec<BlockHandle>,
    meta_min_offset: u64,
    recorded_max_sequence: Option<SequenceNumber>,
    filter_data: Option<AlignedBytes>,
    prefix_filter_data: Option<AlignedBytes>,
    prefix_filter_len: Option<usize>,
    file: SstFile,
    block_cache: Option<Arc<BlockCache>>,
    stats: Option<Arc<DbStats>>,
    range_partitions: Vec<RangePartition>,
    range_key_bounds: Option<(Vec<u8>, Vec<u8>)>,
}

#[cfg(feature = "test-utils")]
thread_local! {
    pub(crate) static POINT_TABLE_PROBES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Reusable state for one user-key lookup across multiple SST files/levels:
/// computes the XXH3-64 Bloom hash and encoded internal seek key at most once.
pub(crate) struct PointProbe<'a> {
    pub(crate) user_key: &'a [u8],
    sequence: SequenceNumber,
    bloom_hash: Option<u64>,
    seek_key: SmallVec<[u8; 128]>,
}

impl<'a> PointProbe<'a> {
    #[inline]
    pub(crate) fn new(user_key: &'a [u8], sequence: SequenceNumber) -> Self {
        Self {
            user_key,
            sequence,
            bloom_hash: None,
            seek_key: SmallVec::new(),
        }
    }

    #[inline]
    pub(crate) fn bloom_hash(&mut self) -> u64 {
        *self
            .bloom_hash
            .get_or_insert_with(|| crate::sst::filter::bloom_hash(self.user_key))
    }

    #[inline]
    pub(crate) fn seek_key(&mut self) -> &[u8] {
        if self.seek_key.is_empty() {
            self.seek_key.reserve_exact(self.user_key.len() + 8);
            self.seek_key.extend_from_slice(self.user_key);
            self.seek_key.extend_from_slice(
                &(!pack_sequence_and_type(self.sequence, ValueType::RangeDeletion)).to_be_bytes(),
            );
        }
        &self.seek_key
    }
}

/// Retain a pair of cursors so alternating hits in an overlapping L0 and
/// deeper table reuse both data blocks. Additional files evict the least
/// recently used cursor. Scratch pins stay bounded independently of L0 size.
#[derive(Default)]
pub(crate) struct GroupedPointBlocks {
    files: [PointFileBlocks; 2],
    recent: usize,
}

#[derive(Default)]
struct PointFileBlocks {
    number: Option<u64>,
    leaf: Option<(usize, Block)>,
    data: Option<(u32, Block)>,
}

impl GroupedPointBlocks {
    fn for_file(&mut self, number: u64) -> &mut PointFileBlocks {
        if self.files[self.recent].number != Some(number) {
            self.recent ^= 1;
            if self.files[self.recent].number != Some(number) {
                self.files[self.recent] = PointFileBlocks {
                    number: Some(number),
                    ..Default::default()
                };
            }
        }
        &mut self.files[self.recent]
    }
}

enum IndexBound {
    Empty,
    Inline {
        bytes: [u8; 128],
        len: u8,
    },
    Shared {
        data: Arc<Vec<u8>>,
        range: Range<usize>,
    },
}

impl IndexBound {
    #[inline]
    fn set_from_leaf(&mut self, leaf: &Block, slice: &[u8]) {
        if slice.len() <= 128 {
            let mut bytes = [0u8; 128];
            bytes[..slice.len()].copy_from_slice(slice);
            *self = Self::Inline {
                bytes,
                len: slice.len() as u8,
            };
        } else {
            let base = leaf.data().as_ptr() as usize;
            let start = (slice.as_ptr() as usize) - base;
            debug_assert!(start + slice.len() <= leaf.data().len());
            *self = Self::Shared {
                data: leaf.data_arc().clone(),
                range: start..start + slice.len(),
            };
        }
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Empty => &[],
            Self::Inline { bytes, len } => &bytes[..usize::from(*len)],
            Self::Shared { data, range } => &data[range.clone()],
        }
    }
}

impl TableReader {
    pub(crate) fn file_size(&self) -> u64 {
        self.file.size
    }

    fn validate_prefix_filter_metadata(
        prefix_filter: Option<&[u8]>,
        prefix_len: Option<usize>,
    ) -> Result<()> {
        if prefix_filter.is_some() != prefix_len.is_some() || prefix_len == Some(0) {
            return Err(Error::corruption(
                "inconsistent prefix filter metadata".to_string(),
            ));
        }
        Ok(())
    }

    /// Open an SST file for reading.
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_all(path, 0, None, None)
    }

    /// Open with file number, optional block cache, and optional stats.
    pub fn open_with_all(
        path: &Path,
        file_number: u64,
        block_cache: Option<Arc<BlockCache>>,
        stats: Option<Arc<DbStats>>,
    ) -> Result<Self> {
        // Reject a non-regular SST path before `File::open`: a FIFO would
        // block the recovery open until a writer appears. Directories pass
        // through to their own size/read handling: the size check can report
        // `Corruption: SST file too small`, otherwise the later read reports
        // `EISDIR`. Missing files keep the NotFound error callers map to a
        // corrupt MANIFEST.
        crate::db::directory::verify_openable_store_path(path)
            .with_ctx(|| format!("checking SST {}", path.display()))?;
        let file = File::open(path).ctx()?;
        let file_size = file.metadata().ctx()?.len();

        if file_size < FOOTER_SIZE as u64 {
            return Err(Error::corruption(format!(
                "SST file too small: {} bytes",
                file_size
            )));
        }
        let file = SstFile::new(file, file_size);

        // Read footer
        let mut footer_buf = [0u8; FOOTER_SIZE];
        file.read_exact_at(&mut footer_buf, file_size - FOOTER_SIZE as u64)
            .ctx()?;
        let (metaindex_handle, index_handle) = decode_footer(&footer_buf).ctx()?;

        if index_handle
            .offset
            .checked_add(index_handle.size)
            .and_then(|n| n.checked_add(BLOCK_TRAILER_SIZE as u64))
            != Some(file_size - FOOTER_SIZE as u64)
        {
            return Err(Error::corruption(
                "index directory head does not precede footer",
            ));
        }
        let mut last_user = None;
        let (partitions, index_dir_pages) =
            Self::read_directory(&file, index_handle, |key, value| {
                if value.len() != 16 {
                    return Err(Error::corruption("invalid index partition handle"));
                }
                Ok((
                    PartitionKey::decode(&key, &mut last_user)?,
                    BlockHandle::decode(&value)?,
                ))
            })?;
        if partitions.iter().any(|(_, h)| h.size == 0)
            || partitions
                .windows(2)
                .any(|p| p[0].0 >= p[1].0 || !handles_strictly_ascending(p[0].1, p[1].1))
        {
            return Err(Error::corruption("unordered SST index partitions"));
        }
        let meta = Self::read_metaindex(&file, &metaindex_handle).ctx()?;
        let mut meta_min_offset = index_handle.offset.min(meta.min_offset);
        let range_partitions = if let Some(handle) = meta.range_del_handle {
            let (parts, range_dir_pages) = Self::read_directory(&file, handle, |end, value| {
                let handle = BlockHandle::decode(&value)?;
                let begin = &value[16..];
                if begin >= end.as_slice() {
                    return Err(Error::corruption("empty range partition"));
                }
                Ok(RangePartition {
                    begin: begin.to_vec(),
                    end,
                    handle,
                })
            })?;
            if parts.is_empty()
                || parts.iter().any(|p| p.handle.size == 0)
                || parts.windows(2).any(|p| {
                    p[0].end > p[1].begin || !handles_strictly_ascending(p[0].handle, p[1].handle)
                })
            {
                return Err(Error::corruption("invalid range directory"));
            }
            meta_min_offset = meta_min_offset
                .min(range_dir_pages[0].offset)
                .min(parts[0].handle.offset);
            parts
        } else {
            Vec::new()
        };

        let mut reader = Self {
            file_number,
            partitions,
            index_dir_pages,
            meta_min_offset,
            recorded_max_sequence: meta.max_sequence,
            filter_data: meta
                .bloom
                .as_deref()
                .map(AlignedBytes::decode)
                .transpose()?,
            prefix_filter_data: meta
                .prefix
                .as_deref()
                .map(AlignedBytes::decode)
                .transpose()?,
            prefix_filter_len: meta.prefix_len,

            file,
            block_cache,
            stats,

            range_partitions,
            range_key_bounds: None,
        };
        if !reader.range_partitions.is_empty() {
            let mut first_block = None;
            let mut last_block = None;
            let last_idx = reader.range_partitions.len() - 1;
            for (idx, part) in reader.range_partitions.iter().enumerate() {
                let block = reader.range_leaf_block(part, true)?;
                if idx == 0 {
                    first_block = Some(block.clone());
                }
                if idx == last_idx {
                    last_block = Some(block);
                }
            }
            reader.range_key_bounds = Some(Self::range_leaf_extremes(
                first_block.as_ref().unwrap(),
                last_block.as_ref().unwrap(),
            )?);
        }

        Ok(reader)
    }

    fn read_directory<T>(
        file: &SstFile,
        mut page: BlockHandle,
        mut entry: impl FnMut(Vec<u8>, Vec<u8>) -> Result<T>,
    ) -> Result<(Vec<T>, Vec<BlockHandle>)> {
        let mut entries = Vec::new();
        let mut pages = Vec::new();
        loop {
            pages.push(page);
            let mut data = Self::read_block_data(file, &page)?;
            let tail = data
                .len()
                .checked_sub(16)
                .ok_or_else(|| Error::corruption("truncated directory page"))?;
            let previous = BlockHandle::decode(&data[tail..])?;
            data.truncate(tail);
            let block = Block::from_vec(data)?;
            let start = entries.len();
            let mut iter = block.iter();
            for (k, v) in &mut iter {
                entries.push(entry(k, v)?);
            }
            if let Some(e) = iter.error() {
                return Err(e.clone());
            }
            entries[start..].reverse();
            if previous == BlockHandle::default() {
                break;
            }
            if previous.size == 0
                || previous
                    .offset
                    .checked_add(previous.size)
                    .and_then(|n| n.checked_add(BLOCK_TRAILER_SIZE as u64))
                    .is_none_or(|end| end > page.offset)
            {
                return Err(Error::corruption("directory predecessor is out of bounds"));
            }
            page = previous;
        }
        entries.reverse();
        pages.reverse();
        Ok((entries, pages))
    }

    fn check_index_leaf_partition_bounds(
        &self,
        part: usize,
        sep: &PartitionKey,
        block: &Block,
    ) -> Result<()> {
        let n = block.num_restarts();
        if n == 0 || block.data_end_offset() == 0 {
            return Err(Error::corruption("empty SST index leaf"));
        }
        if part > 0 {
            let (_, v0, _) = block.decode_restart_entry(0)?;
            let d0 = decode_index_entry(v0).ctx()?;
            if !self.partitions[part - 1]
                .0
                .compare_internal(d0.first_key)
                .is_lt()
            {
                return Err(Error::corruption(
                    "SST index leaf disagrees with partition bounds",
                ));
            }
        }
        let (k_last, _, _) = block.decode_restart_entry(n - 1)?;
        if !sep.compare_internal(k_last).is_eq() {
            return Err(Error::corruption(
                "SST index leaf disagrees with partition bounds",
            ));
        }
        Ok(())
    }

    /// Validate all `restart_interval = 1` entries and partition bounds of an SST v2
    /// index leaf in place with zero heap allocations.
    fn validate_index_leaf(&self, part: usize, sep: &PartitionKey, block: &Block) -> Result<()> {
        if block.data_end_offset() == 0 {
            return Err(Error::corruption("empty SST index leaf"));
        }
        let n = block.num_restarts();
        let mut prev_sep: Option<&[u8]> = None;
        let mut prev_handle: Option<BlockHandle> = None;
        for i in 0..n {
            let seg_end = if i + 1 < n {
                block.restart_point(i + 1) as usize
            } else {
                block.data_end_offset()
            };
            let (k, v, next_off) = block.decode_restart_entry(i)?;
            if next_off != seg_end {
                return Err(Error::corruption(
                    "multi-entry restart segment in SST index leaf",
                ));
            }
            let d = decode_index_entry(v).ctx()?;
            let leaf_handle = self.partitions[part].1;
            let earlier = &self.partitions[..part];
            let pos = earlier.partition_point(|(_, h)| h.offset <= d.handle.offset);
            let overlaps_earlier_leaf = (pos > 0
                && !handles_strictly_ascending(earlier[pos - 1].1, d.handle))
                || (pos < part && !handles_strictly_ascending(d.handle, earlier[pos].1));
            let dir_pos = self
                .index_dir_pages
                .partition_point(|h| h.offset <= d.handle.offset);
            let overlaps_dir_page = (dir_pos > 0
                && !handles_strictly_ascending(self.index_dir_pages[dir_pos - 1], d.handle))
                || (dir_pos < self.index_dir_pages.len()
                    && !handles_strictly_ascending(d.handle, self.index_dir_pages[dir_pos]));
            let past_meta = d
                .handle
                .offset
                .checked_add(d.handle.size)
                .and_then(|end| end.checked_add(BLOCK_TRAILER_SIZE as u64))
                .is_none_or(|end| end > self.meta_min_offset);
            if d.handle.size == 0
                || !handles_strictly_ascending(d.handle, leaf_handle)
                || overlaps_earlier_leaf
                || overlaps_dir_page
                || past_meta
                || prev_handle.is_some_and(|prev| !handles_strictly_ascending(prev, d.handle))
            {
                return Err(Error::corruption("unordered SST data block handles"));
            }
            decode_internal_key(k)?;
            decode_internal_key(d.first_key)?;
            if compare_internal_key(d.first_key, k).is_gt()
                || prev_sep.is_some_and(|prev| !compare_internal_key(prev, d.first_key).is_lt())
            {
                return Err(Error::corruption("unordered SST index entries"));
            }
            prev_sep = Some(k);
            prev_handle = Some(d.handle);
        }
        self.check_index_leaf_partition_bounds(part, sep, block)
    }

    fn validate_and_cache_index_leaf(
        &self,
        part: usize,
        sep: &PartitionKey,
        handle: &BlockHandle,
        block: &Block,
        fill_cache: bool,
    ) -> Result<()> {
        self.validate_index_leaf(part, sep, block)?;
        if fill_cache && let Some(ref cache) = self.block_cache {
            cache.insert_validated_block(
                self.file_number,
                handle.offset,
                handle.size,
                block,
                ValidatedKind::Index,
            );
        }
        Ok(())
    }

    fn load_cold_index_leaf(
        &self,
        part: usize,
        sep: &PartitionKey,
        handle: &BlockHandle,
        fill_cache: bool,
    ) -> Result<Block> {
        if let Some(ref s) = self.stats
            && self.block_cache.is_some()
        {
            s.record_cache_miss();
        }
        let data = Self::read_block_data(&self.file, handle).ctx()?;
        let block = Block::from_vec(data)?;
        self.validate_and_cache_index_leaf(part, sep, handle, &block, fill_cache)?;
        Ok(block)
    }

    #[inline]
    fn probe_cached_index_leaf<R>(
        &self,
        part: usize,
        sep: &PartitionKey,
        handle: &BlockHandle,
        fill_cache: bool,
        on_validated: impl FnOnce(&Block) -> Result<R>,
    ) -> Option<Result<IndexCacheHit<R>>> {
        enum RawOrValidated<R> {
            Validated(Result<R>),
            RoleMismatch,
            SizeMismatch,
            Raw(Arc<Vec<u8>>),
        }

        let cache = self.block_cache.as_ref()?;
        let hit = cache.with_cached_arc(self.file_number, handle.offset, |entry| {
            let cached_size = entry.compressed_size();
            if cached_size != u64::MAX && cached_size != handle.size {
                return RawOrValidated::SizeMismatch;
            }
            match entry.validated_ref() {
                Some((block, ValidatedKind::Index)) => {
                    RawOrValidated::Validated(on_validated(block))
                }
                Some((_, _)) => RawOrValidated::RoleMismatch,
                None => RawOrValidated::Raw(entry.raw_arc().clone()),
            }
        })?;

        Some(match hit {
            RawOrValidated::SizeMismatch => {
                Err(Error::corruption("SST index leaf block size mismatch"))
            }
            RawOrValidated::RoleMismatch => {
                if let Some(ref s) = self.stats {
                    s.record_cache_hit();
                }
                Err(Error::corruption("SST block role mismatch"))
            }
            RawOrValidated::Validated(res) => {
                if let Some(ref s) = self.stats {
                    s.record_cache_hit();
                }
                res.map(IndexCacheHit::Resolved)
            }
            RawOrValidated::Raw(raw) => {
                if let Some(ref s) = self.stats {
                    s.record_cache_hit();
                }
                (|| {
                    let block = Block::new(raw)?;
                    self.validate_and_cache_index_leaf(part, sep, handle, &block, fill_cache)?;
                    Ok(IndexCacheHit::Upgraded(block))
                })()
            }
        })
    }

    /// Load and return a validated `Block` for index partition `part`.
    /// Warm hits skip `Block::new`, `Arc<CachedBlock>` cloning, and full-leaf entry scans.
    pub(super) fn index_leaf_block(&self, part: usize, fill_cache: bool) -> Result<Option<Block>> {
        let Some((sep, handle)) = self.partitions.get(part) else {
            return Ok(None);
        };
        if let Some(hit) =
            self.probe_cached_index_leaf(part, sep, handle, fill_cache, |leaf| Ok(leaf.clone()))
        {
            return hit.map(|out| match out {
                IndexCacheHit::Resolved(block) | IndexCacheHit::Upgraded(block) => Some(block),
            });
        }
        self.load_cold_index_leaf(part, sep, handle, fill_cache)
            .map(Some)
    }

    /// Binary-search a validated `restart_interval = 1` index leaf in place:
    /// returns the first block that can reach `target`, or `num_restarts`.
    #[inline]
    pub(super) fn partition_point_index_leaf(block: &Block, target: &[u8]) -> u32 {
        let mut left = 0u32;
        let mut right = block.num_restarts();
        while left < right {
            let mid = left + (right - left) / 2;
            let (sep, _, _) = block
                .decode_restart_entry(mid)
                .expect("validated index leaf entry");
            if separator_precedes(compare_internal_key(sep, target), sep) {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        left
    }

    fn point_partition(&self, target: &[u8]) -> usize {
        self.partitions.partition_point(|(sep, _)| {
            separator_precedes(sep.compare_internal(target), &sep.trailer)
        })
    }

    #[cfg(test)]
    fn index_leaf(&self, part: usize, fill_cache: bool) -> Result<IndexEntries> {
        let Some(block) = self.index_leaf_block(part, fill_cache)? else {
            return Ok(Arc::new(Vec::new()));
        };
        Ok(Arc::new(Self::parse_index_entries(&block)?))
    }

    #[cfg(test)]
    pub(crate) fn cached_index_entries(&self) -> Result<IndexEntries> {
        let mut all = Vec::new();
        for i in 0..self.partitions.len() {
            all.extend(Arc::into_inner(self.index_leaf(i, false)?).unwrap());
        }
        Ok(Arc::new(all))
    }

    /// Parse index entries from the index block, propagating decode errors.
    #[cfg(test)]
    fn parse_index_entries(index_block: &Block) -> Result<Vec<IndexEntry>> {
        let mut iter = index_block.iter();
        let mut entries = Vec::new();
        for (k, v) in &mut iter {
            let d = decode_index_entry(&v).ctx()?;
            decode_internal_key(&k)?;
            decode_internal_key(d.first_key)?;
            if compare_internal_key(d.first_key, &k).is_gt()
                || entries.last().is_some_and(|prev: &IndexEntry| {
                    !compare_internal_key(&prev.separator_key, d.first_key).is_lt()
                })
            {
                return Err(Error::corruption("unordered SST index entries"));
            }
            entries.push(IndexEntry {
                separator_key: k,
                handle: d.handle,
                first_key: d.first_key.to_vec(),
            });
        }
        // A corrupt index entry makes the iterator stop early with the error
        // recorded internally; without this check the truncated entry list
        // would silently hide every data block past the corruption point.
        if let Some(e) = iter.error() {
            return Err(e.clone()).ctx();
        }
        Ok(entries)
    }

    /// Look up a key in the SST (exact byte match). Returns the value if found.
    #[cfg(test)]
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self
            .get_internal(key, crate::types::MAX_SEQUENCE_NUMBER)?
            .flatten())
    }

    /// Look up a user key in an SST that stores internal keys.
    /// Finds the latest entry for `user_key` with sequence <= `sequence`.
    /// Returns:
    /// - `Some(Some(value))` if a Value entry is found
    /// - `Some(None)` if a Deletion tombstone is found
    /// - `None` if the key doesn't exist in this table
    #[cfg(test)]
    pub fn get_internal(
        &self,
        user_key: &[u8],
        sequence: SequenceNumber,
    ) -> Result<Option<Option<Vec<u8>>>> {
        Ok(self
            .get_internal_with_seq(user_key, sequence, true)?
            .map(|(value, _)| value))
    }

    /// Like `get_internal` but also returns the sequence number of the found entry.
    /// Returns `Some((result, entry_seq))` if found, `None` if key not in this table.
    /// When `fill_cache` is false, a cache miss does not populate the block cache.
    #[cfg(test)]
    pub fn get_internal_with_seq(
        &self,
        user_key: &[u8],
        sequence: SequenceNumber,
        fill_cache: bool,
    ) -> Result<Option<(Option<Vec<u8>>, SequenceNumber)>> {
        Ok(self
            .point_value::<PinnedSlice>(user_key, sequence, fill_cache)?
            .map(|(v, seq)| (v.map(PinnedSlice::into_vec), seq)))
    }

    pub fn point_value<V: PointValue>(
        &self,
        user_key: &[u8],
        sequence: SequenceNumber,
        fill_cache: bool,
    ) -> Result<Option<(Option<V>, SequenceNumber)>> {
        let mut probe = PointProbe::new(user_key, sequence);
        self.point_value_with_probe(&mut probe, 0, fill_cache, fill_cache)
    }

    pub(crate) fn point_value_with_probe<V: PointValue>(
        &self,
        probe: &mut PointProbe<'_>,
        covering_tombstone_seq: SequenceNumber,
        fill_cache: bool,
        fill_index_cache: bool,
    ) -> Result<Option<(Option<V>, SequenceNumber)>> {
        #[cfg(feature = "test-utils")]
        POINT_TABLE_PROBES.with(|count| count.set(count.get() + 1));
        if let Some(ref filter) = self.filter_data
            && !filter.may_match_hash(probe.bloom_hash())
        {
            return Ok(None);
        }
        let user_key = probe.user_key;
        let seek_key = probe.seek_key();
        let part = self.point_partition(seek_key);
        let mut first_key_buf = IndexBound::Empty;
        let mut sep_buf = IndexBound::Empty;
        let Some((handle, idx)) = self
            .lookup_point_index_entry(
                part,
                seek_key,
                fill_index_cache,
                &mut first_key_buf,
                &mut sep_buf,
            )
            .ctx()?
        else {
            return Ok(None);
        };
        let slot_tag = u32::try_from(part)
            .ok()
            .map_or(0, |p| (1u64 << 63) | (u64::from(p) << 32) | u64::from(idx));
        self.point_in_data_block(
            (handle, first_key_buf.as_slice()),
            sep_buf.as_slice(),
            slot_tag,
            (user_key, seek_key, covering_tombstone_seq),
            fill_cache,
        )
    }

    pub(crate) fn visit_point_with_probe<R>(
        &self,
        probe: &mut PointProbe<'_>,
        covering_tombstone_seq: SequenceNumber,
        fill_cache: bool,
        fill_index_cache: bool,
        on_hit: impl FnOnce(Option<&[u8]>, SequenceNumber) -> R,
    ) -> Result<ControlFlow<R>> {
        #[cfg(feature = "test-utils")]
        POINT_TABLE_PROBES.with(|count| count.set(count.get() + 1));
        if let Some(ref filter) = self.filter_data
            && !filter.may_match_hash(probe.bloom_hash())
        {
            return Ok(ControlFlow::Continue(()));
        }
        let user_key = probe.user_key;
        let seek_key = probe.seek_key();
        let part = self.point_partition(seek_key);
        let mut first_key_buf = IndexBound::Empty;
        let mut sep_buf = IndexBound::Empty;
        let Some((handle, idx)) = self
            .lookup_point_index_entry(
                part,
                seek_key,
                fill_index_cache,
                &mut first_key_buf,
                &mut sep_buf,
            )
            .ctx()?
        else {
            return Ok(ControlFlow::Continue(()));
        };
        let slot_tag = u32::try_from(part)
            .ok()
            .map_or(0, |p| (1u64 << 63) | (u64::from(p) << 32) | u64::from(idx));
        if let Some(res) = self.point_in_cached_or_admitted_data_block::<PinnedSlice>(
            (&handle, first_key_buf.as_slice()),
            sep_buf.as_slice(),
            slot_tag,
            (user_key, seek_key, covering_tombstone_seq),
            fill_cache,
        ) {
            return match res? {
                Some((value, seq)) => Ok(ControlFlow::Break(on_hit(value.as_deref(), seq))),
                None => Ok(ControlFlow::Continue(())),
            };
        }
        self.visit_uncached_data_block(
            (&handle, first_key_buf.as_slice(), sep_buf.as_slice()),
            (user_key, seek_key, covering_tombstone_seq),
            on_hit,
        )
    }

    /// Resolve `(data_handle, leaf_idx)` for `seek_key` in partition `part`,
    /// borrowing warm cached index leaves in place without cloning `Arc<CachedBlock>`.
    fn lookup_point_index_entry(
        &self,
        part: usize,
        seek_key: &[u8],
        fill_cache: bool,
        first_key_out: &mut IndexBound,
        sep_out: &mut IndexBound,
    ) -> Result<Option<(BlockHandle, u32)>> {
        let Some((sep, handle)) = self.partitions.get(part) else {
            return Ok(None);
        };
        let extract = |leaf: &Block,
                       first_key_out: &mut IndexBound,
                       sep_out: &mut IndexBound|
         -> Result<(BlockHandle, u32)> {
            let idx = Self::partition_point_index_leaf(leaf, seek_key);
            if idx == leaf.num_restarts() {
                return Err(Error::corruption("index leaf ends before its separator"));
            }
            let (separator, raw, _) = leaf.decode_restart_entry(idx)?;
            let entry = decode_index_entry(raw)?;
            first_key_out.set_from_leaf(leaf, entry.first_key);
            sep_out.set_from_leaf(leaf, separator);
            Ok((entry.handle, idx))
        };

        if let Some(hit) = self.probe_cached_index_leaf(part, sep, handle, fill_cache, |block| {
            extract(block, first_key_out, sep_out)
        }) {
            return match hit? {
                IndexCacheHit::Resolved(res) => Ok(Some(res)),
                IndexCacheHit::Upgraded(block) => extract(&block, first_key_out, sep_out).map(Some),
            };
        }

        let block = self.load_cold_index_leaf(part, sep, handle, fill_cache)?;
        extract(&block, first_key_out, sep_out).map(Some)
    }

    #[inline]
    fn project_cold_match<V>(
        located: Option<ColdLocateMatch>,
        covering_tombstone_seq: SequenceNumber,
        project: impl FnOnce(Range<usize>) -> V,
    ) -> Result<Option<(Option<V>, SequenceNumber)>> {
        let Some(matched) = located else {
            return Ok(None);
        };
        let value = match matched.value_type {
            ValueType::Value if covering_tombstone_seq <= matched.entry_seq => Some(project(
                matched.value_start..matched.value_start + matched.value_len,
            )),
            ValueType::Value | ValueType::Deletion => None,
            ValueType::RangeDeletion => {
                return Err(Error::corruption("range deletion in point data block"));
            }
        };
        Ok(Some((value, matched.entry_seq)))
    }

    fn project_cached_match<V: PointValue>(
        block: &Block,
        located: Option<ColdLocateMatch>,
        covering_tombstone_seq: SequenceNumber,
    ) -> Result<Option<(Option<V>, SequenceNumber)>> {
        Self::project_cold_match(located, covering_tombstone_seq, |range| {
            V::project(&block.data()[range.clone()], || {
                PinnedSlice::from_block(
                    block.data_arc().clone(),
                    range.start as u32,
                    range.len() as u32,
                )
            })
        })
    }

    #[inline]
    fn verify_ordered_bounds(
        entry: &CachedBlock,
        block: &Block,
        first_key: &[u8],
        sep: &[u8],
        slot_tag: u64,
    ) -> Result<()> {
        if slot_tag != 0 && entry.verified_slot() == slot_tag {
            return Ok(());
        }
        let (k0, _, _) = block.decode_restart_entry(0).ctx()?;
        let (kl, _, _) = block.decode_restart_entry(block.num_restarts() - 1).ctx()?;
        if k0 != first_key || compare_internal_key(kl, sep).is_gt() {
            return Err(Error::corruption(
                "SST data block disagrees with index bounds",
            ))
            .ctx();
        }
        if slot_tag != 0 {
            entry.set_verified_slot(slot_tag);
        }
        Ok(())
    }

    #[inline]
    fn point_in_data_block<V: PointValue>(
        &self,
        indexed: (BlockHandle, &[u8]),
        sep: &[u8],
        slot_tag: u64,
        probe: (&[u8], &[u8], SequenceNumber),
        fill_cache: bool,
    ) -> Result<Option<(Option<V>, SequenceNumber)>> {
        let (ref handle, first_key) = indexed;
        let (user_key, seek_key, covering_tombstone_seq) = probe;
        if let Some(res) = self.point_in_cached_or_admitted_data_block(
            (handle, first_key),
            sep,
            slot_tag,
            probe,
            fill_cache,
        ) {
            return res;
        }
        self.point_in_uncached_data_block(
            handle,
            first_key,
            sep,
            user_key,
            seek_key,
            covering_tombstone_seq,
        )
    }

    #[inline]
    fn point_in_cached_or_admitted_data_block<V: PointValue>(
        &self,
        indexed: (&BlockHandle, &[u8]),
        sep: &[u8],
        slot_tag: u64,
        probe: (&[u8], &[u8], SequenceNumber),
        fill_cache: bool,
    ) -> Option<PointLookupOutcome<V>> {
        let (handle, first_key) = indexed;
        let (user_key, seek_key, covering_tombstone_seq) = probe;

        enum DataCacheHit<T> {
            Fast(PointLookupOutcome<T>),
            SizeMismatch,
            Slow(Arc<CachedBlock>),
        }

        if let Some(ref cache) = self.block_cache
            && let Some(hit) = cache.with_cached_arc(self.file_number, handle.offset, |entry| {
                let cached_size = entry.compressed_size();
                if cached_size != u64::MAX && cached_size != handle.size {
                    return DataCacheHit::SizeMismatch;
                }
                if let Some((block, ValidatedKind::DataOrdered)) = entry.validated_ref() {
                    if let Err(err) =
                        Self::verify_ordered_bounds(entry, block, first_key, sep, slot_tag)
                    {
                        return DataCacheHit::Fast(Err(err));
                    }
                    return DataCacheHit::Fast(Self::point_in_block(
                        block,
                        user_key,
                        seek_key,
                        covering_tombstone_seq,
                    ));
                }
                DataCacheHit::Slow(entry.clone())
            })
        {
            let data_entry = match hit {
                DataCacheHit::SizeMismatch => {
                    return Some(Err(Error::corruption("SST data block size mismatch")).ctx());
                }
                DataCacheHit::Fast(res) => {
                    if let Some(ref s) = self.stats {
                        s.record_cache_hit();
                    }
                    return Some(res);
                }
                DataCacheHit::Slow(entry) => entry,
            };
            if let Some(ref s) = self.stats {
                s.record_cache_hit();
            }
            return Some(match data_entry.validated_ref() {
                Some((block, ValidatedKind::DataOrdered)) => {
                    match Self::verify_ordered_bounds(&data_entry, block, first_key, sep, slot_tag)
                    {
                        Ok(()) => {
                            Self::point_in_block(block, user_key, seek_key, covering_tombstone_seq)
                        }
                        Err(err) => Err(err),
                    }
                }
                Some((block, ValidatedKind::Data)) => validate_point_block_bytes_and_locate(
                    block.data(),
                    block.data_end_offset(),
                    block.num_restarts(),
                    first_key,
                    sep,
                    user_key,
                    seek_key,
                )
                .ctx()
                .and_then(|located| {
                    if slot_tag != 0 {
                        data_entry.set_verified_slot(slot_tag);
                    }
                    data_entry.mark_data_ordered();
                    Self::project_cached_match(block, located, covering_tombstone_seq)
                }),
                Some((_, _)) => Err(Error::corruption("SST block role mismatch")).ctx(),
                None => Block::new(data_entry.raw_arc().clone())
                    .ctx()
                    .and_then(|block| {
                        let located = validate_point_block_bytes_and_locate(
                            block.data(),
                            block.data_end_offset(),
                            block.num_restarts(),
                            first_key,
                            sep,
                            user_key,
                            seek_key,
                        )
                        .ctx()?;
                        if fill_cache {
                            cache.insert_validated_block(
                                self.file_number,
                                handle.offset,
                                handle.size,
                                &block,
                                ValidatedKind::DataOrdered,
                            );
                        }
                        Self::project_cached_match(&block, located, covering_tombstone_seq)
                    }),
            });
        }

        if let Some(ref s) = self.stats
            && self.block_cache.is_some()
        {
            s.record_cache_miss();
        }
        let should_cache = fill_cache && self.block_cache.as_ref().is_some_and(|c| c.is_enabled());
        if should_cache {
            return Some((|| {
                let data = Self::read_block_data(&self.file, handle).ctx()?;
                let block = Block::from_vec(data).ctx()?;
                let located = validate_point_block_bytes_and_locate(
                    block.data(),
                    block.data_end_offset(),
                    block.num_restarts(),
                    first_key,
                    sep,
                    user_key,
                    seek_key,
                )
                .ctx()?;
                if let Some(ref cache) = self.block_cache {
                    cache.insert_validated_block(
                        self.file_number,
                        handle.offset,
                        handle.size,
                        &block,
                        ValidatedKind::DataOrdered,
                    );
                }
                Self::project_cached_match(&block, located, covering_tombstone_seq)
            })());
        }
        None
    }

    fn point_in_uncached_data_block<V: PointValue>(
        &self,
        handle: &BlockHandle,
        first_key: &[u8],
        sep: &[u8],
        user_key: &[u8],
        seek_key: &[u8],
        covering_tombstone_seq: SequenceNumber,
    ) -> Result<Option<(Option<V>, SequenceNumber)>> {
        let run = |raw_buf: &mut Vec<u8>| -> Result<Option<(Option<V>, SequenceNumber)>> {
            let scratch = ScratchCapGuard(raw_buf);
            let codec = Self::read_block_raw_and_verify(&self.file, handle, scratch.0).ctx()?;
            let mut decompressed;
            let bytes = match codec {
                CompressionType::None => &mut *scratch.0,
                _ => {
                    decompressed = Self::decompress_block_slice(codec, scratch.0).ctx()?;
                    &mut decompressed
                }
            };
            let (restart_offset, num_restarts) = validate_block_restarts(bytes).ctx()?;
            let located = validate_point_block_bytes_and_locate(
                bytes,
                restart_offset,
                num_restarts,
                first_key,
                sep,
                user_key,
                seek_key,
            )
            .ctx()?;
            Self::project_cold_match(located, covering_tombstone_seq, |range| {
                // A large value may consume its disposable block. Bound the
                // retained overhead even when a Vec has spare capacity.
                let transfer = range.len() > COLD_SCRATCH_MAX_CAP
                    && bytes.capacity() - range.len() <= COLD_SCRATCH_MAX_CAP;
                V::project_uncached(bytes, range, transfer)
            })
        };

        COLD_BLOCK_SCRATCH
            .try_with(|cell| match cell.try_borrow_mut() {
                Ok(mut scratch) => run(&mut scratch),
                Err(_) => {
                    let mut fallback = Vec::new();
                    run(&mut fallback)
                }
            })
            .unwrap_or_else(|_| {
                let mut fallback = Vec::new();
                run(&mut fallback)
            })
    }

    fn visit_uncached_data_block<R>(
        &self,
        indexed: (&BlockHandle, &[u8], &[u8]),
        probe: (&[u8], &[u8], SequenceNumber),
        on_hit: impl FnOnce(Option<&[u8]>, SequenceNumber) -> R,
    ) -> Result<ControlFlow<R>> {
        let (handle, first_key, sep) = indexed;
        let (user_key, seek_key, covering_tombstone_seq) = probe;
        let mut on_hit = Some(on_hit);
        let mut run = |raw_buf: &mut Vec<u8>| -> Result<ControlFlow<R>> {
            let scratch = ScratchCapGuard(raw_buf);
            let codec = Self::read_block_raw_and_verify(&self.file, handle, scratch.0).ctx()?;
            let decompressed;
            let bytes: &[u8] = match codec {
                CompressionType::None => scratch.0.as_slice(),
                _ => {
                    decompressed = Self::decompress_block_slice(codec, scratch.0).ctx()?;
                    decompressed.as_slice()
                }
            };
            let (restart_offset, num_restarts) = validate_block_restarts(bytes).ctx()?;
            let Some(matched) = validate_point_block_bytes_and_locate(
                bytes,
                restart_offset,
                num_restarts,
                first_key,
                sep,
                user_key,
                seek_key,
            )
            .ctx()?
            else {
                return Ok(ControlFlow::Continue(()));
            };
            let cb = on_hit.take().expect("visitor invoked at most once");
            match matched.value_type {
                ValueType::Value if covering_tombstone_seq <= matched.entry_seq => {
                    let slice =
                        &bytes[matched.value_start..matched.value_start + matched.value_len];
                    Ok(ControlFlow::Break(cb(Some(slice), matched.entry_seq)))
                }
                ValueType::Value | ValueType::Deletion => {
                    Ok(ControlFlow::Break(cb(None, matched.entry_seq)))
                }
                ValueType::RangeDeletion => {
                    Err(Error::corruption("range deletion in point data block"))
                }
            }
        };

        COLD_BLOCK_SCRATCH
            .try_with(|cell| match cell.try_borrow_mut() {
                Ok(mut scratch) => run(&mut scratch),
                Err(_) => {
                    let mut fallback = Vec::new();
                    run(&mut fallback)
                }
            })
            .unwrap_or_else(|_| {
                let mut fallback = Vec::new();
                run(&mut fallback)
            })
    }

    pub(crate) fn grouped_point_value(
        &self,
        file_number: u64,
        probe: &mut PointProbe<'_>,
        covering_tombstone_seq: SequenceNumber,
        fill_cache: bool,
        fill_index_cache: bool,
        blocks: &mut GroupedPointBlocks,
    ) -> Result<Option<(Option<PinnedSlice>, SequenceNumber)>> {
        #[cfg(feature = "test-utils")]
        POINT_TABLE_PROBES.with(|count| count.set(count.get() + 1));
        if let Some(ref filter) = self.filter_data
            && !filter.may_match_hash(probe.bloom_hash())
        {
            return Ok(None);
        }
        let user_key = probe.user_key;
        let seek_key = probe.seek_key();
        let part = self.point_partition(seek_key);
        if part == self.partitions.len() {
            return Ok(None);
        }
        let blocks = blocks.for_file(file_number);
        if !matches!(blocks.leaf, Some((index, _)) if index == part) {
            let Some(leaf) = self.index_leaf_block(part, fill_index_cache)? else {
                return Ok(None);
            };
            blocks.leaf = Some((part, leaf));
            blocks.data = None;
        }
        let leaf = &blocks.leaf.as_ref().expect("index leaf set above").1;
        let idx = Self::partition_point_index_leaf(leaf, seek_key);
        if idx >= leaf.num_restarts() {
            return Err(Error::corruption("index leaf ends before its separator"));
        }
        if !matches!(blocks.data, Some((index, _)) if index == idx) {
            let block = self.indexed_point_block(leaf, idx, fill_cache)?;
            blocks.data = Some((idx, block));
        }
        let block = &blocks.data.as_ref().expect("data block set above").1;
        Self::point_in_block(block, user_key, seek_key, covering_tombstone_seq)
    }

    #[inline]
    fn indexed_point_block(&self, leaf: &Block, index: u32, fill_cache: bool) -> Result<Block> {
        let (separator, raw, _) = leaf.decode_restart_entry(index)?;
        let entry = decode_index_entry(raw).ctx()?;
        self.read_data_block_ordered(&entry.handle, entry.first_key, separator, fill_cache)
            .ctx()
    }

    fn point_in_block<V: PointValue>(
        block: &Block,
        user_key: &[u8],
        seek_key: &[u8],
        covering_tombstone_seq: SequenceNumber,
    ) -> Result<Option<(Option<V>, SequenceNumber)>> {
        let mut encoded_ikey = SmallVec::<[u8; 128]>::new();
        match block
            .seek_by_reuse(seek_key, compare_internal_key, &mut encoded_ikey)
            .ctx()?
        {
            Some(value) => {
                let (uk, entry_seq, vt) = decode_internal_key(&encoded_ikey).ctx()?;
                if uk == user_key {
                    return Ok(Some((
                        match vt {
                            ValueType::Value => {
                                if covering_tombstone_seq > entry_seq {
                                    None
                                } else {
                                    Some(V::project(value, || {
                                        PinnedSlice::from_block(
                                            block.data_arc().clone(),
                                            (value.as_ptr() as usize
                                                - block.data().as_ptr() as usize)
                                                as u32,
                                            value.len() as u32,
                                        )
                                    }))
                                }
                            }
                            ValueType::Deletion => None,
                            ValueType::RangeDeletion => {
                                return Err(Error::corruption(
                                    "range deletion in point data block",
                                ));
                            }
                        },
                        entry_seq,
                    )));
                }
                Ok(None)
            }
            None => Ok(None),
        }
    }

    /// Find the highest-seq range tombstone covering `user_key` with seq <= `read_seq`.
    /// Returns 0 if none found. Only meaningful for SSTs that contain range deletions.
    ///
    /// Binary-search the resident directory by exclusive maximum end key.
    /// Disjoint elementary intervals ensure at most one leaf can cover a key.
    #[cfg(test)]
    pub fn max_covering_tombstone_seq(
        &self,
        user_key: &[u8],
        read_seq: SequenceNumber,
    ) -> Result<SequenceNumber> {
        self.covering_sequence(user_key, read_seq, true)
    }

    fn validate_range_leaf(part: &RangePartition, block: &Block) -> Result<()> {
        let data_end = block.data_end_offset();
        if data_end == 0 || block.num_restarts() == 0 {
            return Err(Error::corruption("empty SST range leaf"));
        }
        let mut prev_end = SmallVec::<[u8; 128]>::from_slice(part.begin.as_slice());
        let mut end = SmallVec::<[u8; 128]>::new();
        let mut offset = 0usize;
        let mut next_restart = 1u32;
        let mut seg_end = if block.num_restarts() > 1 {
            block.restart_point(1) as usize
        } else {
            data_end
        };
        let mut first_entry = true;
        while offset < data_end {
            if offset == seg_end {
                end.clear();
                let r = next_restart;
                next_restart = r + 1;
                seg_end = if r + 1 < block.num_restarts() {
                    block.restart_point(r + 1) as usize
                } else {
                    data_end
                };
            }
            let (vs, vl, next_off) =
                decode_entry_reuse(&block.data()[..seg_end], offset, &mut end)?;
            let v = &block.data()[vs..vs + vl];
            let (begin, seqs) = decode_interval(v)?;
            if first_entry {
                if begin != part.begin.as_slice() {
                    return Err(Error::corruption("incorrect range partition begin"));
                }
                first_entry = false;
            }
            if begin < prev_end.as_slice() || begin >= end.as_slice() {
                return Err(Error::corruption("overlapping range intervals"));
            }
            let stripes = seqs.as_chunks::<8>().0;
            if u64::from_le_bytes(stripes[0]) == 0
                || u64::from_le_bytes(*stripes.last().unwrap()) > MAX_SEQUENCE_NUMBER
                || stripes
                    .windows(2)
                    .any(|pair| u64::from_le_bytes(pair[0]) >= u64::from_le_bytes(pair[1]))
            {
                return Err(Error::corruption(
                    "invalid range sequence ordering or maximum",
                ));
            }
            prev_end.clear();
            prev_end.extend_from_slice(&end);
            offset = next_off;
        }
        if first_entry || prev_end.as_slice() != part.end.as_slice() {
            return Err(Error::corruption("incorrect range partition end"));
        }
        Ok(())
    }

    fn range_leaf_block(&self, part: &RangePartition, fill_cache: bool) -> Result<Block> {
        if let Some(ref cache) = self.block_cache
            && let Some(entry) = cache.get_cached_entry(self.file_number, part.handle.offset)
        {
            let cached_size = entry.compressed_size();
            if cached_size != u64::MAX && cached_size != part.handle.size {
                return Err(Error::corruption("SST range leaf block size mismatch"));
            }
            if let Some(ref s) = self.stats {
                s.record_cache_hit();
            }
            let block = match entry.validated_ref() {
                Some((block, ValidatedKind::RangeDel)) => return Ok(block.clone()),
                Some((_, _)) => return Err(Error::corruption("SST block role mismatch")),
                None => Block::new(entry.raw_arc().clone())?,
            };
            Self::validate_range_leaf(part, &block)?;
            if fill_cache {
                cache.insert_validated_block(
                    self.file_number,
                    part.handle.offset,
                    part.handle.size,
                    &block,
                    ValidatedKind::RangeDel,
                );
            }
            return Ok(block);
        }

        if let Some(ref s) = self.stats
            && self.block_cache.is_some()
        {
            s.record_cache_miss();
        }
        let data = Self::read_block_data(&self.file, &part.handle).ctx()?;
        let block = Block::from_vec(data)?;
        Self::validate_range_leaf(part, &block)?;
        if fill_cache && let Some(ref cache) = self.block_cache {
            cache.insert_validated_block(
                self.file_number,
                part.handle.offset,
                part.handle.size,
                &block,
                ValidatedKind::RangeDel,
            );
        }
        Ok(block)
    }

    pub fn covering_sequence(
        &self,
        user_key: &[u8],
        read_seq: SequenceNumber,
        fill_cache: bool,
    ) -> Result<SequenceNumber> {
        let i = self
            .range_partitions
            .partition_point(|p| p.end.as_slice() <= user_key);
        let Some(part) = self
            .range_partitions
            .get(i)
            .filter(|p| p.begin.as_slice() <= user_key)
        else {
            return Ok(0);
        };
        let block = self.range_leaf_block(part, fill_cache)?;
        // A tombstone's end is exclusive, so seek the first strictly greater end.
        let cmp = |end: &[u8], key: &[u8]| {
            if end <= key {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        };
        let mut end_key = SmallVec::<[u8; 128]>::new();
        let Some(v) = block.seek_by_reuse(user_key, cmp, &mut end_key)? else {
            return Err(Error::corruption("range leaf ends before its separator"));
        };
        let (begin, seqs) = decode_interval(v)?;
        if begin < part.begin.as_slice()
            || begin >= end_key.as_slice()
            || end_key.as_slice() > part.end.as_slice()
        {
            return Err(Error::corruption("overlapping range intervals"));
        }
        if begin > user_key {
            return Ok(0);
        }
        let seqs = seqs.as_chunks::<8>().0;
        let n = seqs.partition_point(|s| u64::from_le_bytes(*s) <= read_seq);
        Ok(n.checked_sub(1).map_or(0, |j| u64::from_le_bytes(seqs[j])))
    }

    pub(crate) fn has_data_partitions(&self) -> bool {
        !self.partitions.is_empty()
    }

    pub(crate) fn has_range_deletions(&self) -> bool {
        !self.range_partitions.is_empty()
    }

    fn range_leaf_extremes(first_block: &Block, last_block: &Block) -> Result<(Vec<u8>, Vec<u8>)> {
        let first_seg_end = if first_block.num_restarts() > 1 {
            first_block.restart_point(1) as usize
        } else {
            first_block.data_end_offset()
        };
        let mut end = SmallVec::<[u8; 128]>::new();
        let (vs, vl, _) = decode_entry_reuse(&first_block.data()[..first_seg_end], 0, &mut end)?;
        let (first_begin, first_seqs) = decode_interval(&first_block.data()[vs..vs + vl])?;
        let first_stripes = first_seqs.as_chunks::<8>().0;
        let first_seq = u64::from_le_bytes(*first_stripes.last().unwrap());
        let min_ikey =
            InternalKey::new(first_begin, first_seq, ValueType::RangeDeletion).into_bytes();

        let last_data_end = last_block.data_end_offset();
        let mut offset = last_block.restart_point(last_block.num_restarts() - 1) as usize;
        end.clear();
        let mut max_ikey = None;
        while offset < last_data_end {
            let (vs, vl, next_off) =
                decode_entry_reuse(&last_block.data()[..last_data_end], offset, &mut end)?;
            if next_off == last_data_end {
                let (last_begin, last_seqs) = decode_interval(&last_block.data()[vs..vs + vl])?;
                let last_stripes = last_seqs.as_chunks::<8>().0;
                let last_seq = u64::from_le_bytes(last_stripes[0]);
                max_ikey = Some(
                    InternalKey::new(last_begin, last_seq, ValueType::RangeDeletion).into_bytes(),
                );
                break;
            }
            offset = next_off;
        }
        Ok((
            min_ikey,
            max_ikey.ok_or_else(|| Error::corruption("empty range leaf block"))?,
        ))
    }

    /// First data-block key and the final point-index separator.
    fn point_directory_bounds(&self) -> Result<(Vec<u8>, Vec<u8>)> {
        let Some(block) = self.index_leaf_block(0, false)? else {
            return Err(Error::corruption("SST index partition has no leaf"));
        };
        let (_, raw, _) = block.decode_restart_entry(0)?;
        let first = decode_index_entry(raw)?.first_key.to_vec();
        let last_sep = &self
            .partitions
            .last()
            .ok_or_else(|| Error::corruption("SST index partition has no separator"))?
            .0;
        let mut last = Vec::with_capacity(last_sep.prefix.len() + last_sep.trailer.len());
        last.extend_from_slice(&last_sep.prefix);
        last.extend_from_slice(&last_sep.trailer);
        Ok((first, last))
    }

    pub(crate) fn validate_manifest_bounds(
        &self,
        smallest_key: &[u8],
        largest_key: &[u8],
    ) -> Result<()> {
        let point = if self.partitions.is_empty() {
            None
        } else {
            Some(self.point_directory_bounds()?)
        };
        let (expect_small, expect_large) = match (point.as_ref(), self.range_key_bounds.as_ref()) {
            (Some((first, last)), None) => (first.as_slice(), last.as_slice()),
            (None, Some((range_min, range_max))) => (range_min.as_slice(), range_max.as_slice()),
            (Some((first, last)), Some((range_min, range_max))) => {
                let small = if compare_internal_key(first, range_min).is_lt() {
                    first.as_slice()
                } else {
                    range_min.as_slice()
                };
                let large = if compare_internal_key(last, range_max).is_gt() {
                    last.as_slice()
                } else {
                    range_max.as_slice()
                };
                (small, large)
            }
            (None, None) => {
                return Err(Error::corruption(
                    "SST has neither data blocks nor range deletions",
                ));
            }
        };
        if smallest_key != expect_small {
            return Err(Error::corruption(
                "MANIFEST file bounds disagree with SST directories",
            ));
        }
        if largest_key != expect_large {
            let legacy_ok = self.recorded_max_sequence.is_none()
                && self
                    .range_key_bounds
                    .as_ref()
                    .map(|(range_min, _)| {
                        self.legacy_range_largest_key_matches(
                            point.as_ref().map(|(_, last)| last.as_slice()),
                            range_min,
                            largest_key,
                        )
                    })
                    .transpose()?
                    .unwrap_or(false);
            if !legacy_ok {
                return Err(Error::corruption(
                    "MANIFEST file bounds disagree with SST directories",
                ));
            }
        }
        if let Some(maximum) = self.recorded_max_sequence {
            let (_, first, _) = decode_internal_key(smallest_key)?;
            let (_, last, _) = decode_internal_key(largest_key)?;
            if first.max(last) > maximum {
                return Err(Error::corruption(
                    "SST sequence maximum precedes a file boundary",
                ));
            }
        }
        Ok(())
    }

    /// MMDB v5 tables lack `table.max_sequence` and computed range-deletion
    /// `largest_key` from the largest input tombstone start before interval
    /// fragmentation and stripe pruning. Verify that `largest_key` is
    /// consistent with the emitted range leaves without allowing a narrowed
    /// bound to hide a disjoint trailing range interval or point key.
    fn legacy_range_largest_key_matches(
        &self,
        last_point: Option<&[u8]>,
        range_min: &[u8],
        largest_key: &[u8],
    ) -> Result<bool> {
        let mut intervals: Vec<(Vec<u8>, Vec<u8>, SequenceNumber)> = Vec::new();
        self.visit_ranges(None, None, false, |begin, end, seqs| {
            let max_seq = u64::from_le_bytes(*seqs.last().unwrap());
            intervals.push((begin.to_vec(), end.to_vec(), max_seq));
        })?;
        if intervals.is_empty() {
            return Ok(false);
        }
        let mut suffix_start = intervals.len() - 1;
        while suffix_start > 0 && intervals[suffix_start - 1].1 == intervals[suffix_start].0 {
            suffix_start -= 1;
        }
        if last_point == Some(largest_key) {
            if compare_internal_key(largest_key, range_min).is_lt() {
                return Ok(false);
            }
            let earliest_suffix_key = InternalKey::new(
                &intervals[suffix_start].0,
                intervals[suffix_start].2,
                ValueType::RangeDeletion,
            );
            return Ok(compare_internal_key(earliest_suffix_key.as_bytes(), largest_key).is_le());
        }
        if last_point.is_some_and(|lp| !compare_internal_key(largest_key, lp).is_gt())
            || compare_internal_key(largest_key, range_min).is_lt()
        {
            return Ok(false);
        }
        let (uk, seq, vt) = decode_internal_key(largest_key)?;
        if vt != ValueType::RangeDeletion || seq == 0 {
            return Ok(false);
        }
        Ok(intervals[suffix_start..]
            .iter()
            .any(|(begin, _, max_seq)| begin.as_slice() == uk && seq <= *max_seq))
    }

    #[cfg(test)]
    pub(crate) fn bloom_filter_byte_len(&self) -> Option<usize> {
        self.filter_data.as_ref().map(AlignedBytes::byte_len)
    }

    /// Smallest begin and largest exclusive end of this table's range deletions.
    pub(crate) fn range_deletion_bounds(&self) -> Option<(&[u8], &[u8])> {
        Some((
            self.range_partitions.first()?.begin.as_slice(),
            self.range_partitions.last()?.end.as_slice(),
        ))
    }

    pub(crate) fn range_partition_extents(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.range_partitions
            .iter()
            .map(|p| (p.begin.as_slice(), p.end.as_slice()))
    }

    /// Read each packed interval once for all subcompactions. Endpoints and
    /// stripe arrays stay shared when an interval crosses an output boundary.
    pub(crate) fn collect_range_fragments(&self, output: &mut Vec<RangeFragment>) -> Result<()> {
        self.visit_ranges(None, None, false, |begin, end, sequences| {
            let stripes = sequences.iter().copied().map(u64::from_le_bytes).collect();
            output.push(RangeFragment::new(begin, end, stripes));
        })
    }

    #[cfg(test)]
    pub(crate) fn get_range_tombstones(&self) -> Result<Vec<RangeTombstoneEntry>> {
        let mut triples = Vec::new();
        self.visit_ranges(None, None, false, |begin, end, sequences| {
            triples.extend(
                sequences
                    .iter()
                    .map(|s| (begin.to_vec(), end.to_vec(), u64::from_le_bytes(*s))),
            );
        })?;
        Ok(triples)
    }

    /// A scan at a fixed sequence needs at most one version of each interval.
    pub(crate) fn read_tombstones(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        snapshot: u64,
        fill_cache: bool,
    ) -> Result<Vec<RangeTombstoneEntry>> {
        let mut triples = Vec::new();
        self.visit_ranges(lower, upper, fill_cache, |begin, end, seqs| {
            let n = seqs.partition_point(|s| u64::from_le_bytes(*s) <= snapshot);
            if let Some(i) = n.checked_sub(1) {
                triples.push((begin.to_vec(), end.to_vec(), u64::from_le_bytes(seqs[i])));
            }
        })?;
        Ok(triples)
    }

    fn visit_ranges(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        fill_cache: bool,
        mut visit: impl FnMut(&[u8], &[u8], &[[u8; 8]]),
    ) -> Result<()> {
        let first = lower.map_or(0, |lo| {
            self.range_partitions
                .partition_point(|p| p.end.as_slice() <= lo)
        });
        let mut end = SmallVec::<[u8; 128]>::new();
        for part in &self.range_partitions[first..] {
            if upper.is_some_and(|hi| part.begin.as_slice() >= hi) {
                break;
            }
            let block = self.range_leaf_block(part, fill_cache)?;
            let data_end = block.data_end_offset();
            let mut offset = 0usize;
            let mut next_restart = 1u32;
            let mut seg_end = if block.num_restarts() > 1 {
                block.restart_point(1) as usize
            } else {
                data_end
            };
            end.clear();
            while offset < data_end {
                if offset == seg_end {
                    end.clear();
                    let r = next_restart;
                    next_restart = r + 1;
                    seg_end = if r + 1 < block.num_restarts() {
                        block.restart_point(r + 1) as usize
                    } else {
                        data_end
                    };
                }
                let (vs, vl, next_off) =
                    decode_entry_reuse(&block.data()[..seg_end], offset, &mut end)?;
                let (begin, seqs) = decode_interval(&block.data()[vs..vs + vl])?;
                let stripes = seqs.as_chunks::<8>().0;
                if tombstone_overlaps_bounds(begin, &end, lower, upper) {
                    visit(begin, &end, stripes);
                }
                offset = next_off;
            }
        }
        Ok(())
    }

    /// Highest point-key or range-tombstone sequence stored in this SST.
    ///
    /// Recovery compares this with `MANIFEST` `last_sequence`. Endpoint
    /// trailers are not enough: internal-key order puts the newest sequence
    /// of the first user key first and the oldest sequence of the last user
    /// key last, so an interior key can be newer than both.
    ///
    /// The index still identifies real point keys if a data block cannot be
    /// decoded. Shortened separators are synthetic and do not carry a stored
    /// point sequence.
    pub(crate) fn max_stored_sequence(&self) -> Result<SequenceNumber> {
        if let Some(maximum) = self.recorded_max_sequence {
            return Ok(maximum);
        }
        // Older SST v2 writers did not include table.max_sequence.
        let mut max_seq = 0u64;
        for part in 0..self.partitions.len() {
            let Some(leaf) = self.index_leaf_block(part, false)? else {
                continue;
            };
            for idx in 0..leaf.num_restarts() {
                let (separator, raw, _) = leaf.decode_restart_entry(idx)?;
                let entry = decode_index_entry(raw)?;
                let (_, first_seq, _) = decode_internal_key(entry.first_key)?;
                max_seq = max_seq.max(first_seq);
                let (_, last_seq, kind) = decode_internal_key(separator)?;
                if kind != ValueType::RangeDeletion {
                    max_seq = max_seq.max(last_seq);
                }
                let block = match Self::read_block_data(&self.file, &entry.handle)
                    .and_then(Block::from_vec)
                {
                    Ok(block) => block,
                    Err(error) if error.kind() == ErrorKind::Corruption => continue,
                    Err(error) => return Err(error),
                };
                max_seq = max_seq.max(block.max_readable_point_sequence());
            }
        }
        self.visit_ranges(None, None, false, |_begin, _end, seqs| {
            // Range validation requires at least one stripe in ascending order.
            max_seq = max_seq.max(u64::from_le_bytes(*seqs.last().unwrap()));
        })?;
        Ok(max_seq)
    }

    /// Iterate over all key-value pairs in the table.
    #[cfg(test)]
    pub fn iter(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut result = Vec::new();

        for entry in self.cached_index_entries()?.iter() {
            let handle = entry.handle;
            let block_data = self.read_block_cached(&handle).ctx()?;
            let block = Block::new(block_data).ctx()?;
            let mut iter = block.iter();
            for entry in &mut iter {
                result.push(entry);
            }
            if let Some(e) = iter.error() {
                return Err(e.clone()).ctx();
            }
        }

        Ok(result)
    }

    fn read_block_raw_and_verify(
        file: &SstFile,
        handle: &BlockHandle,
        raw_buf: &mut Vec<u8>,
    ) -> Result<CompressionType> {
        const MAX_COMPRESSED_BLOCK_SIZE: u64 = 64 * 1024 * 1024;
        let file_size = file.size;
        let end = handle
            .offset
            .checked_add(handle.size)
            .and_then(|n| n.checked_add(BLOCK_TRAILER_SIZE as u64))
            .ok_or_else(|| Error::corruption("block handle range overflow"))
            .ctx()?;
        if end > file_size {
            return Err(Error::corruption(format!(
                "block handle out of bounds: offset={}, size={}, file_size={}",
                handle.offset, handle.size, file_size
            )));
        }
        if handle.size > MAX_COMPRESSED_BLOCK_SIZE {
            return Err(Error::corruption(format!(
                "compressed block size {} exceeds limit {}",
                handle.size, MAX_COMPRESSED_BLOCK_SIZE
            )));
        }
        // Read the block and its trailer in one positional read.
        let size = handle.size as usize;
        raw_buf.clear();
        raw_buf.resize(size + BLOCK_TRAILER_SIZE, 0);
        file.read_exact_at(raw_buf, handle.offset).ctx()?;
        let trailer: [u8; BLOCK_TRAILER_SIZE] = raw_buf[size..].try_into().unwrap();
        raw_buf.truncate(size);
        #[cfg(test)]
        if let Some(hook) = AFTER_BLOCK_READ.with(|hook| hook.borrow_mut().take()) {
            hook();
        }

        let compression_type = CompressionType::from_u8(trailer[0])
            .ok_or_else(|| Error::corruption("unknown compression type"))
            .ctx()?;

        let stored_crc = u32::from_le_bytes(trailer[1..5].try_into().unwrap());
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(raw_buf);
        hasher.update(&[trailer[0]]);
        let computed_crc = hasher.finalize();

        if stored_crc != computed_crc {
            return Err(Error::corruption(format!(
                "block CRC mismatch: stored {:#x}, computed {:#x}",
                stored_crc, computed_crc
            )));
        }

        Ok(compression_type)
    }

    fn decompress_block_slice(compression_type: CompressionType, data: &[u8]) -> Result<Vec<u8>> {
        match compression_type {
            CompressionType::Lz4 => {
                if data.len() < 4 {
                    return Err(Error::corruption(
                        "LZ4 block too small for size header".to_string(),
                    ));
                }
                let uncompressed_size =
                    u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
                if uncompressed_size > MAX_DECOMPRESSED_BLOCK_SIZE {
                    return Err(Error::corruption(format!(
                        "LZ4 decompressed size {} exceeds limit {}",
                        uncompressed_size, MAX_DECOMPRESSED_BLOCK_SIZE
                    )));
                }
                lz4_flex::decompress_size_prepended(data)
                    .map_err(|e| Error::corruption(format!("LZ4 decompression error: {}", e)))
                    .ctx()
            }
            CompressionType::Zstd => {
                // zstd::bulk::compress() embeds the frame's uncompressed content
                // size by default (confirmed by the zstd crate's own test suite).
                // Read it via the stable zstd_safe API to right-size the
                // allocation, instead of always allocating the full
                // MAX_DECOMPRESSED_BLOCK_SIZE regardless of actual block size
                // (the alternative, `Decompressor::upper_bound()`, requires the
                // unstable "experimental" cargo feature, which is not enabled).
                // The claimed size is still bounded against
                // MAX_DECOMPRESSED_BLOCK_SIZE before use, exactly like the LZ4
                // path above, since a damaged frame header could otherwise
                // report an oversized length.
                let capacity = match zstd::zstd_safe::get_frame_content_size(data) {
                    Ok(Some(size)) => {
                        if size > MAX_DECOMPRESSED_BLOCK_SIZE as u64 {
                            return Err(Error::corruption(format!(
                                "Zstd decompressed size {} exceeds limit {}",
                                size, MAX_DECOMPRESSED_BLOCK_SIZE
                            )));
                        }
                        size as usize
                    }
                    // Frame doesn't embed a content size — fall back to the
                    // conservative bound (matches prior behavior for this case).
                    Ok(None) => MAX_DECOMPRESSED_BLOCK_SIZE,
                    Err(_) => {
                        return Err(Error::corruption("malformed Zstd frame header"));
                    }
                };
                zstd::bulk::decompress(data, capacity)
                    .map_err(|e| Error::corruption(format!("Zstd decompression error: {}", e)))
                    .ctx()
            }
            CompressionType::None => Ok(data.to_vec()),
        }
    }

    fn read_block_data(file: &SstFile, handle: &BlockHandle) -> Result<Vec<u8>> {
        let mut data = Vec::new();
        let compression_type = Self::read_block_raw_and_verify(file, handle, &mut data)?;
        match compression_type {
            CompressionType::None => Ok(data),
            _ => Self::decompress_block_slice(compression_type, &data),
        }
    }

    fn read_metaindex(file: &SstFile, metaindex_handle: &BlockHandle) -> Result<MetaIndexData> {
        // Every writer emits a metaindex block (an empty block still carries
        // its restart array), and the footer has no checksum: a zero size can
        // only be corruption, and reading it as "no metadata" would drop the
        // file's range tombstones.
        if metaindex_handle.size == 0 {
            return Err(Error::corruption("zero-size SST metaindex block"));
        }

        let metaindex_data = Self::read_block_data(file, metaindex_handle).ctx()?;
        let metaindex = Block::from_vec(metaindex_data).ctx()?;

        let mut bloom = None;
        let mut prefix = None;
        let mut prefix_len = None;
        let mut filter_format = None;
        let mut range_del_handle = None;
        let mut max_sequence = None;
        let mut min_offset = metaindex_handle.offset;

        let mut iter = metaindex.iter();
        for (key, value) in &mut iter {
            if key == b"filter.bloom" {
                let handle = BlockHandle::decode(&value).ctx()?;
                min_offset = min_offset.min(handle.offset);
                bloom = Some(Self::read_block_data(file, &handle).ctx()?);
            } else if key == b"filter.prefix" {
                let handle = BlockHandle::decode(&value).ctx()?;
                min_offset = min_offset.min(handle.offset);
                prefix = Some(Self::read_block_data(file, &handle).ctx()?);
            } else if key == FILTER_FORMAT_NAME.as_bytes() {
                if value.len() != 1 {
                    return Err(Error::corruption(
                        "invalid filter.format length".to_string(),
                    ));
                }
                filter_format = Some(value[0]);
            } else if key == PREFIX_FILTER_LEN_NAME.as_bytes() {
                if value.len() != 8 {
                    return Err(Error::corruption(
                        "bad prefix filter length metadata".to_string(),
                    ));
                }
                let len = u64::from_le_bytes(value.as_slice().try_into().unwrap());
                prefix_len = Some(usize::try_from(len).map_err(|_| {
                    Error::corruption("prefix filter length overflows usize".to_string())
                })?);
            } else if key == RANGE_DEL_BLOCK_NAME.as_bytes() {
                let handle = BlockHandle::decode(&value).ctx()?;
                min_offset = min_offset.min(handle.offset);
                range_del_handle = Some(handle);
            } else if key == MAX_SEQUENCE_NAME.as_bytes() {
                let bytes = value
                    .as_slice()
                    .try_into()
                    .map_err(|_| Error::corruption("invalid SST sequence maximum length"))?;
                let maximum = u64::from_le_bytes(bytes);
                if maximum > MAX_SEQUENCE_NUMBER || max_sequence.replace(maximum).is_some() {
                    return Err(Error::corruption(
                        "invalid or duplicate SST sequence maximum",
                    ));
                }
            }
        }
        if let Some(e) = iter.error() {
            return Err(e.clone()).ctx();
        }
        Self::validate_prefix_filter_metadata(prefix.as_deref(), prefix_len).ctx()?;
        Self::validate_filter_format(bloom.is_some() || prefix.is_some(), filter_format)?;

        Ok(MetaIndexData {
            max_sequence,
            bloom,
            prefix,
            prefix_len,
            range_del_handle,
            min_offset,
        })
    }

    fn validate_filter_format(has_filter: bool, format: Option<u8>) -> Result<()> {
        if format != has_filter.then_some(FILTER_FORMAT_BLOCKED_64B) {
            return Err(Error::corruption(
                "missing or unsupported SST filter.format",
            ));
        }
        Ok(())
    }

    /// Check if a prefix may exist in this SST file using the prefix bloom filter.
    /// Returns `true` if the prefix might be present (or if no prefix bloom exists).
    pub fn prefix_may_match(&self, prefix: &[u8]) -> bool {
        match (self.prefix_filter_data.as_ref(), self.prefix_filter_len) {
            (Some(filter), Some(prefix_len)) if prefix_len > 0 && prefix.len() >= prefix_len => {
                filter.may_match(&prefix[..prefix_len])
            }
            _ => true, // No filter, or a query shorter than its fixed prefix.
        }
    }

    /// Read a block, consulting the cache first if available.
    /// Returns Arc<Vec<u8>> — zero-copy on cache hit.
    #[cfg(test)]
    fn read_block_cached(&self, handle: &BlockHandle) -> Result<Arc<Vec<u8>>> {
        self.read_block_cached_opt(handle, true)
    }

    /// Read and validate a `Block`, skipping `Block::new` restart scanning on cache hits.
    /// Returns `(block, is_data_ordered, was_cache_hit)`.
    pub(super) fn read_block_cached_block_with_hit(
        &self,
        handle: &BlockHandle,
        bounds: Option<(&[u8], &[u8])>,
        fill_cache: bool,
    ) -> Result<(Block, bool, bool)> {
        if let Some(ref cache) = self.block_cache
            && let Some(entry) = cache.get_cached_entry(self.file_number, handle.offset)
        {
            let cached_size = entry.compressed_size();
            if cached_size != u64::MAX && cached_size != handle.size {
                return Err(Error::corruption("SST data block size mismatch"));
            }
            if let Some(ref s) = self.stats {
                s.record_cache_hit();
            }
            match entry.validated_ref() {
                Some((block, ValidatedKind::DataOrdered)) => {
                    return Ok((block.clone(), true, true));
                }
                Some((block, ValidatedKind::Data)) => return Ok((block.clone(), false, true)),
                Some((_, _)) => return Err(Error::corruption("SST block role mismatch")),
                None => {
                    let block = Block::new(entry.raw_arc().clone())?;
                    if fill_cache && cache.is_enabled() {
                        if let Some((first_key, sep)) = bounds {
                            block.validate_point_block_ordered(first_key, sep)?;
                            cache.insert_validated_block(
                                self.file_number,
                                handle.offset,
                                handle.size,
                                &block,
                                ValidatedKind::DataOrdered,
                            );
                            return Ok((block, true, true));
                        }
                        cache.insert_validated_block(
                            self.file_number,
                            handle.offset,
                            handle.size,
                            &block,
                            ValidatedKind::Data,
                        );
                    }
                    return Ok((block, false, true));
                }
            }
        }

        if let Some(ref s) = self.stats
            && self.block_cache.is_some()
        {
            s.record_cache_miss();
        }

        let data = Self::read_block_data(&self.file, handle).ctx()?;
        let block = Block::from_vec(data)?;

        if fill_cache
            && let Some(ref cache) = self.block_cache
            && cache.is_enabled()
        {
            if let Some((first_key, sep)) = bounds {
                block.validate_point_block_ordered(first_key, sep)?;
                cache.insert_validated_block(
                    self.file_number,
                    handle.offset,
                    handle.size,
                    &block,
                    ValidatedKind::DataOrdered,
                );
                return Ok((block, true, false));
            }
            cache.insert_validated_block(
                self.file_number,
                handle.offset,
                handle.size,
                &block,
                ValidatedKind::Data,
            );
        }

        Ok((block, false, false))
    }

    pub(super) fn read_block_cached_block(
        &self,
        handle: &BlockHandle,
        bounds: Option<(&[u8], &[u8])>,
        fill_cache: bool,
    ) -> Result<(Block, bool)> {
        self.read_block_cached_block_with_hit(handle, bounds, fill_cache)
            .map(|(block, ordered, _)| (block, ordered))
    }

    /// Read a point data block and ensure its entries are strictly ordered within `[first_key, sep]`.
    /// Warm hits on `ValidatedKind::DataOrdered` skip full-block scans.
    pub(super) fn read_data_block_ordered(
        &self,
        handle: &BlockHandle,
        first_key: &[u8],
        sep: &[u8],
        fill_cache: bool,
    ) -> Result<Block> {
        if let Some(ref cache) = self.block_cache
            && let Some(entry) = cache.get_cached_entry(self.file_number, handle.offset)
        {
            let cached_size = entry.compressed_size();
            if cached_size != u64::MAX && cached_size != handle.size {
                return Err(Error::corruption("SST data block size mismatch"));
            }
            if let Some(ref s) = self.stats {
                s.record_cache_hit();
            }
            match entry.validated_ref() {
                Some((block, ValidatedKind::DataOrdered)) => {
                    let (k0, _, _) = block.decode_restart_entry(0)?;
                    let (kl, _, _) = block.decode_restart_entry(block.num_restarts() - 1)?;
                    if k0 != first_key || compare_internal_key(kl, sep).is_gt() {
                        return Err(Error::corruption(
                            "SST data block disagrees with index bounds",
                        ));
                    }
                    return Ok(block.clone());
                }
                Some((block, ValidatedKind::Data)) => {
                    block.validate_point_block_ordered(first_key, sep)?;
                    entry.mark_data_ordered();
                    return Ok(block.clone());
                }
                Some((_, _)) => return Err(Error::corruption("SST block role mismatch")),
                None => {
                    let block = Block::new(entry.raw_arc().clone())?;
                    block.validate_point_block_ordered(first_key, sep)?;
                    if fill_cache {
                        cache.insert_validated_block(
                            self.file_number,
                            handle.offset,
                            handle.size,
                            &block,
                            ValidatedKind::DataOrdered,
                        );
                    }
                    return Ok(block);
                }
            }
        }

        if let Some(ref s) = self.stats
            && self.block_cache.is_some()
        {
            s.record_cache_miss();
        }
        let data = Self::read_block_data(&self.file, handle).ctx()?;
        let block = Block::from_vec(data)?;
        block.validate_point_block_ordered(first_key, sep)?;
        if fill_cache && let Some(ref cache) = self.block_cache {
            cache.insert_validated_block(
                self.file_number,
                handle.offset,
                handle.size,
                &block,
                ValidatedKind::DataOrdered,
            );
        }
        Ok(block)
    }

    /// Read and decompress a block on a cache miss (test helper).
    #[cfg(test)]
    fn read_block_cached_opt(
        &self,
        handle: &BlockHandle,
        fill_cache: bool,
    ) -> Result<Arc<Vec<u8>>> {
        Ok(self
            .read_block_cached_block(handle, None, fill_cache)?
            .0
            .data_arc()
            .clone())
    }

    /// Read, checksum-verify, and decompress this file's first data block
    /// (if any, and if not already cached) without touching the shared
    /// cache. Pure I/O/CPU work with no cache-visible side effect, so it is
    /// safe to call before taking any lock that must stay short.
    ///
    /// Returns `None` when there is nothing to prepare: no block cache
    /// configured, no data blocks, the block is already cached, or the
    /// index/read/decode failed. Failures are intentionally silent here
    /// (best-effort warming); the normal read path reports them.
    pub fn prepare_first_block_pin(&self) -> Option<PreparedBlockPin> {
        let cache = self.block_cache.as_ref()?;
        if !cache.is_enabled() {
            return None;
        }
        let (sep, leaf) = self.partitions.first()?;
        let cached = cache.get_cached_entry(self.file_number, leaf.offset);
        let mut warm = false;
        let leaf_block = match cached {
            Some(ref entry)
                if entry.compressed_size() != u64::MAX && entry.compressed_size() != leaf.size =>
            {
                return None;
            }
            Some(entry) => match entry.validated_ref() {
                Some((block, ValidatedKind::Index)) => {
                    self.check_index_leaf_partition_bounds(0, sep, block).ok()?;
                    block.clone()
                }
                Some((_, _)) => return None,
                None => {
                    warm = true;
                    let block = Block::new(entry.raw_arc().clone()).ok()?;
                    self.validate_index_leaf(0, sep, &block).ok()?;
                    block
                }
            },
            None => {
                warm = true;
                let bytes = Self::read_block_data(&self.file, leaf).ok()?;
                let block = Block::from_vec(bytes).ok()?;
                self.validate_index_leaf(0, sep, &block).ok()?;
                block
            }
        };
        let (sep0, entry0) = {
            let (sep0, value, _) = leaf_block.decode_restart_entry(0).ok()?;
            (sep0, decode_index_entry(value).ok()?)
        };
        let handle = entry0.handle;
        if cache.get(self.file_number, handle.offset).is_some() {
            return None;
        }
        let index_leaf = warm.then_some((leaf.offset, leaf.size, leaf_block.clone()));
        #[cfg(test)]
        if let Some(hook) = PREPARE_FIRST_BLOCK_PIN_HOOK.with(|h| h.borrow_mut().take()) {
            hook();
        }
        let raw_data = Self::read_block_data(&self.file, &handle).ok()?;
        let data = Block::from_vec(raw_data).ok()?;
        data.validate_point_block_ordered(entry0.first_key, sep0)
            .ok()?;
        Some(PreparedBlockPin {
            file_number: self.file_number,
            offset: handle.offset,
            compressed_size: handle.size,
            index_leaf,
            data,
        })
    }

    /// Publish a block prepared by
    /// [`prepare_first_block_pin`](Self::prepare_first_block_pin) into the
    /// shared cache as pinned (non-evictable). Only an in-memory map
    /// insert — no I/O — so it is safe to call while holding a lock that
    /// must stay short (e.g. the flush-install critical section).
    pub fn publish_prepared_pin(&self, prepared: PreparedBlockPin) {
        if prepared.file_number != self.file_number {
            // Defensive: a prepared pin must be published through a reader
            // for the same physical file it was read from.
            return;
        }
        if let Some(ref cache) = self.block_cache {
            if let Some((offset, size, leaf_block)) = prepared.index_leaf {
                cache.insert_validated_block(
                    prepared.file_number,
                    offset,
                    size,
                    &leaf_block,
                    ValidatedKind::Index,
                );
            }
            cache.insert_pinned_validated_block(
                prepared.file_number,
                prepared.offset,
                prepared.compressed_size,
                &prepared.data,
                ValidatedKind::DataOrdered,
            );
        }
    }

    /// Hint the OS to prefetch the given file range into page cache.
    /// Uses `posix_fadvise` on Linux; no-op on other platforms.
    fn advise_willneed(&self, offset: u64, len: u64) {
        #[cfg(test)]
        {
            WILLNEED_HINTS.with(|hints| hints.set(hints.get() + 1));
            WILLNEED_RANGES.with(|ranges| ranges.borrow_mut().push((offset, len)));
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::io::AsRawFd;
            let (Ok(offset), Ok(len)) = (i64::try_from(offset), i64::try_from(len)) else {
                return;
            };
            // SAFETY: `posix_fadvise` is an advisory hint with no safety
            // invariants beyond a valid fd. The fd belongs to the `File` this
            // reader owns, which stays open for the duration of `&self`.
            // Checked conversions keep offset and length non-negative in the
            // platform `off_t` representation.
            unsafe {
                libc::posix_fadvise(
                    self.file.file.as_raw_fd(),
                    offset,
                    len,
                    libc::POSIX_FADV_WILLNEED,
                );
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (offset, len);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{FILTER_FORMAT_BLOCKED_64B, TableReader};

    #[test]
    fn recovery_uses_the_stored_maximum_without_reading_point_or_range_blocks() {
        use crate::sst::{
            range::RangeFragment,
            table_builder::{TableBuildOptions, TableBuilder},
        };
        use crate::types::{InternalKey, ValueType};
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        for (point_seq, range_seq) in [(70, 61), (50, 61)] {
            let path = dir.path().join(format!("{point_seq}.sst"));
            let mut builder = TableBuilder::new(&path, TableBuildOptions::default()).unwrap();
            builder.start_output(
                &[2],
                vec![RangeFragment::new(
                    b"k",
                    b"l",
                    Arc::from([1, 17, range_seq]),
                )],
            );
            for (key, seq, kind) in [
                (b"a", 1, ValueType::Value),
                (b"m", point_seq, ValueType::Deletion),
                (b"z", 2, ValueType::Value),
            ] {
                builder
                    .add(InternalKey::new(key, seq, kind).as_bytes(), b"")
                    .unwrap();
            }
            builder.finish().unwrap();
            let mut reader = TableReader::open(&path).unwrap();
            super::AFTER_BLOCK_READ.set(Some(Box::new(|| panic!("sequence lookup read a block"))));
            assert_eq!(
                reader.max_stored_sequence().unwrap(),
                point_seq.max(range_seq)
            );
            super::AFTER_BLOCK_READ.take();
            reader.recorded_max_sequence = None;
            assert_eq!(
                reader.max_stored_sequence().unwrap(),
                point_seq.max(range_seq)
            );
        }
    }

    #[test]
    fn partitioned_index_seeks_and_scans_across_every_leaf() {
        use crate::iterator::merge::SeekableIterator;
        use crate::sst::{
            table_builder::{TableBuildOptions, TableBuilder},
            table_reader::TableIterator,
        };
        use crate::types::{InternalKey, MAX_SEQUENCE_NUMBER, ValueType, decode_internal_key};
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("leaves.sst");
        let mut builder = TableBuilder::new(
            &path,
            TableBuildOptions {
                block_size: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let count = 4_000;
        let keys: Vec<_> = (0..count)
            .map(|i| {
                let mut user = format!("{:08}", i * 4).into_bytes();
                user.resize(72, b'x');
                InternalKey::new(&user, 1, ValueType::Value).into_bytes()
            })
            .collect();
        for key in &keys {
            builder.add(key, b"value").unwrap();
        }
        let trailing = InternalKey::new(b"zzz", 5, ValueType::RangeDeletion);
        builder.add(trailing.as_bytes(), b"zzzz").unwrap();
        builder.finish().unwrap();
        let reader = Arc::new(TableReader::open(&path).unwrap());
        assert!(reader.partitions.len() > 2);
        let mut total_leaf_bytes = 0;
        for (i, (separator, handle)) in reader.partitions.iter().enumerate() {
            total_leaf_bytes += handle.size as usize;
            let leaf = reader.index_leaf(i, false).unwrap();
            let encoded = &leaf.last().unwrap().separator_key;
            assert_eq!(
                separator.compare_internal(encoded),
                std::cmp::Ordering::Equal
            );
            let (user, seq, ty) = decode_internal_key(encoded).unwrap();
            if i + 1 < reader.partitions.len() {
                assert!(user.len() < 72);
                assert_eq!((seq, ty), (MAX_SEQUENCE_NUMBER, ValueType::RangeDeletion));
            } else {
                assert_eq!(encoded, keys.last().unwrap());
            }
            let mut iter = TableIterator::new(reader.clone());
            let start = &leaf[0].first_key;
            iter.seek(start);
            assert_eq!(&iter.next().unwrap().0, start);
            iter.seek_for_prev(start);
            assert_eq!(&iter.current().unwrap().0, start);
        }
        let directory_bytes: usize = reader
            .partitions
            .iter()
            .map(|(s, _)| {
                s.prefix.len()
                    + 2 * std::mem::size_of::<usize>()
                    + std::mem::size_of::<(super::PartitionKey, super::BlockHandle)>()
            })
            .sum();
        eprintln!(
            "{} data blocks, {} index leaves, {} directory bytes vs {} encoded leaf bytes",
            keys.len(),
            reader.partitions.len(),
            directory_bytes,
            total_leaf_bytes
        );
        assert!(directory_bytes * 2 < total_leaf_bytes);
        let mut iter = TableIterator::new(reader);
        assert_eq!(iter.by_ref().map(|(k, _)| k).collect::<Vec<_>>(), keys);
        iter.seek_to_last();
        assert_eq!(iter.current().unwrap().0, *keys.last().unwrap());
        for key in keys.iter().rev().skip(1) {
            assert_eq!(&iter.prev().unwrap().0, key);
        }
        assert!(iter.prev().is_none());
        assert!(iter.iter_error().is_none());
    }

    #[test]
    fn crossing_ranges_probe_one_leaf_and_keep_only_snapshot_stripes() {
        use crate::cache::block_cache::BlockCache;
        use crate::sst::table_builder::{TableBuildOptions, TableBuilder};
        use crate::stats::DbStats;
        use crate::types::{InternalKey, ValueType};
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ranges.sst");
        let mut builder = TableBuilder::new(&path, TableBuildOptions::default()).unwrap();
        let stripes: Vec<_> = (1..=256).map(|s| s * 3).collect();
        builder.start_output(&stripes, vec![]);
        for seq in (1..=800).rev() {
            let key = InternalKey::new(b"a", seq, ValueType::RangeDeletion);
            builder.add(key.as_bytes(), b"z").unwrap();
        }
        for i in 0..150 {
            let start = format!("k{i:03}");
            let key = InternalKey::new(start.as_bytes(), 900, ValueType::RangeDeletion);
            builder
                .add(key.as_bytes(), format!("{start}~").as_bytes())
                .unwrap();
        }
        builder.finish().unwrap();
        let stats = Arc::new(DbStats::new());
        let cache = Arc::new(BlockCache::new(8 << 20));
        let reader =
            TableReader::open_with_all(&path, 1, Some(Arc::clone(&cache)), Some(stats.clone()))
                .unwrap();
        assert!(reader.range_partitions.len() > 2);
        let cases = [
            (b"y".as_slice(), 1000, 800),
            (b"k080", 1000, 900),
            (b"k080~", 1000, 800),
            (b"k080", 255, 255),
            (b"k080", 0, 0),
            (b"z", 1000, 0),
        ];
        // Check both warm-cache probes (hits) and cold-cache probes (misses).
        for cold in [false, true] {
            if cold {
                cache.invalidate_file(1);
            }
            for (key, snapshot, expected) in cases {
                let before = stats.block_cache_hits() + stats.block_cache_misses();
                assert_eq!(
                    reader.max_covering_tombstone_seq(key, snapshot).unwrap(),
                    expected
                );
                let probes = (stats.block_cache_hits() + stats.block_cache_misses()) - before;
                assert_eq!(probes, u64::from(key != b"z"));
            }
        }
        let triples = reader.get_range_tombstones().unwrap();
        let at_k080: Vec<_> = triples
            .iter()
            .filter(|(b, _, _)| b == b"k080")
            .map(|(_, _, seq)| *seq)
            .collect();
        assert_eq!(at_k080.len(), stripes.len() + 1);
        assert!(at_k080.contains(&900));
        assert!(!at_k080.contains(&800));
    }

    #[test]
    fn warm_point_get_allocates_only_the_matching_value() {
        use std::sync::Arc;

        use crate::cache::block_cache::BlockCache;
        use crate::sst::table_builder::{TableBuildOptions, TableBuilder};
        use crate::types::{InternalKey, ValueType};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("point.sst");
        let mut builder = TableBuilder::new(
            &path,
            TableBuildOptions {
                block_size: 2 * 1024 * 1024,

                bloom_bits_per_key: 0,
                ..Default::default()
            },
        )
        .unwrap();
        let value = vec![7; 16 * 1024];
        for i in 0..64 {
            let key = InternalKey::new(format!("key{i:04}").as_bytes(), 1, ValueType::Value);
            builder.add(key.as_bytes(), &value).unwrap();
        }
        builder.finish().unwrap();
        let cache = Arc::new(BlockCache::new(4 * 1024 * 1024));
        let reader = TableReader::open_with_all(&path, 1, Some(cache), None).unwrap();
        reader.get_internal_with_seq(b"key0047", 1, true).unwrap();

        let (result, allocated) = crate::test_alloc::count_allocated(|| {
            reader.get_internal_with_seq(b"key0047", 1, true).unwrap()
        });
        assert_eq!(result, Some((Some(value.clone()), 1)));
        eprintln!("warm point hit allocated {allocated} bytes");
        assert!(
            allocated < value.len() + 1024,
            "allocated {allocated} bytes"
        );

        let (result, allocated) = crate::test_alloc::count_allocated(|| {
            reader
                .get_internal_with_seq(b"key0047-missing", 1, true)
                .unwrap()
        });
        assert_eq!(result, None);
        assert!(allocated < 1024, "miss allocated {allocated} bytes");
    }

    #[test]
    fn point_get_preserves_snapshot_versions_across_blocks() {
        use crate::sst::format::CompressionType;
        use crate::sst::table_builder::{TableBuildOptions, TableBuilder};
        use crate::types::{InternalKey, ValueType};

        for compression in [
            CompressionType::None,
            CompressionType::Lz4,
            CompressionType::Zstd,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("versions.sst");
            let mut builder = TableBuilder::new(
                &path,
                TableBuildOptions {
                    block_size: 256,
                    block_restart_interval: 2,
                    compression,
                    ..Default::default()
                },
            )
            .unwrap();
            for user_key in [b"a".as_slice(), b"a\0", b"aa"] {
                for seq in (1..=100).rev() {
                    let vt = if seq == 50 {
                        ValueType::Deletion
                    } else {
                        ValueType::Value
                    };
                    let key = InternalKey::new(user_key, seq, vt);
                    let value = [seq as u8; 80];
                    builder
                        .add(key.as_bytes(), if seq == 50 { &[] } else { &value })
                        .unwrap();
                }
            }
            builder.finish().unwrap();
            let reader = TableReader::open(&path).unwrap();
            let mut grouped = super::GroupedPointBlocks::default();
            for user_key in [b"a".as_slice(), b"a\0", b"aa"] {
                for seq in 0..=101 {
                    let expected = match seq {
                        0 => None,
                        50 => Some((None, 50)),
                        _ => Some((Some(vec![seq.min(100) as u8; 80]), seq.min(100))),
                    };
                    assert_eq!(
                        reader.get_internal_with_seq(user_key, seq, false).unwrap(),
                        expected
                    );
                    let mut probe = super::PointProbe::new(user_key, seq);
                    assert_eq!(
                        reader
                            .grouped_point_value(1, &mut probe, 0, false, false, &mut grouped)
                            .unwrap()
                            .map(|(v, seq)| (v.map(crate::PinnedSlice::into_vec), seq)),
                        expected
                    );
                }
            }
            for missing in [b"".as_slice(), b"a\0x", b"ab", b"z"] {
                assert_eq!(
                    reader.get_internal_with_seq(missing, 100, false).unwrap(),
                    None
                );
            }
        }
    }

    /// Regression: every cache-miss read of a file held one `Mutex<File>`
    /// through the read, CRC, and decompression, so independent misses on
    /// the same SST ran one at a time.
    #[test]
    fn cache_miss_reads_of_one_file_run_concurrently() {
        use std::sync::mpsc;
        use std::time::Duration;

        use crate::sst::table_builder::{TableBuildOptions, TableBuilder};
        use crate::types::{InternalKey, ValueType};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("000001.sst");
        let mut builder = TableBuilder::new(
            &path,
            TableBuildOptions {
                block_size: 1,
                ..Default::default()
            },
        )
        .unwrap();
        for i in 0..4u64 {
            let key = InternalKey::new(format!("k{i}").as_bytes(), 10 - i, ValueType::Value);
            builder.add(key.as_bytes(), b"v").unwrap();
        }
        builder.finish().unwrap();
        let reader = TableReader::open(&path).unwrap();
        let index = reader.cached_index_entries().unwrap();
        let (first, second) = (index[0].handle, index[1].handle);

        let (parked_tx, parked_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        std::thread::scope(|scope| {
            let reader = &reader;
            scope.spawn(move || {
                super::AFTER_BLOCK_READ.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        parked_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                    }));
                });
                reader.read_block_cached_opt(&first, false).unwrap();
            });
            parked_rx.recv_timeout(Duration::from_secs(10)).unwrap();

            let (done_tx, done_rx) = mpsc::channel();
            scope.spawn(move || {
                reader.read_block_cached_opt(&second, false).unwrap();
                done_tx.send(()).unwrap();
            });
            let finished = done_rx.recv_timeout(Duration::from_secs(5)).is_ok();
            release_tx.send(()).unwrap();
            assert!(
                finished,
                "a miss on another block waited for the parked read"
            );
        });
    }

    #[test]
    fn test_zero_prefix_filter_length_is_rejected() {
        assert!(
            TableReader::validate_prefix_filter_metadata(Some(&[1, 2]), Some(0)).is_err(),
            "a present filter cannot use the disabled zero-length prefix"
        );
        assert!(TableReader::validate_prefix_filter_metadata(Some(&[1, 2]), Some(3)).is_ok());
        assert!(
            TableReader::validate_prefix_filter_metadata(Some(&[1, 2]), None).is_err(),
            "prefix bloom requires its prefix length"
        );
    }

    #[test]
    fn require_blocked_filter_marker() {
        assert!(TableReader::validate_filter_format(true, None).is_err());
        assert!(TableReader::validate_filter_format(true, Some(1)).is_err());
        assert!(TableReader::validate_filter_format(true, Some(FILTER_FORMAT_BLOCKED_64B)).is_ok());
        assert!(TableReader::validate_filter_format(false, None).is_ok());
    }

    #[test]
    fn index_leaf_disagreeing_with_partition_bounds_returns_corruption() {
        use super::{BlockHandle, CompressionType, FOOTER_SIZE};
        use crate::ErrorKind;
        use crate::iterator::source::SeekableIterator;
        use crate::sst::block_builder::BlockBuilder;
        use crate::sst::format::{decode_footer, encode_index_value_with_props};
        use crate::sst::table_builder::{TableBuildOptions, TableBuilder};
        use crate::sst::table_reader::TableIterator;
        use crate::types::{InternalKey, ValueType, user_key};
        use std::{fs, sync::Arc};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("partition_bounds.sst");
        let mut builder = TableBuilder::new(
            &path,
            TableBuildOptions {
                block_size: 1,
                bloom_bits_per_key: 0,
                ..Default::default()
            },
        )
        .unwrap();
        for i in 0..40u32 {
            // Step by 3 so consecutive keys have room strictly between them
            // at fixed 5-byte shortened-separator width.
            let mut uk = format!("k{:04}_", i * 3).into_bytes();
            uk.resize(2048, b'x');
            let ik = InternalKey::new(&uk, 1, ValueType::Value);
            builder.add(ik.as_bytes(), b"v").unwrap();
        }
        builder.finish().unwrap();

        let clean = TableReader::open(&path).unwrap();
        assert!(
            clean.partitions.len() >= 2,
            "expected multi-partition SST, got {}",
            clean.partitions.len()
        );
        let first_leaf_entries = clean.index_leaf(0, false).unwrap();
        let part0_handle = clean.partitions[0].1;
        let part1_handle = clean.partitions[1].1;
        let second_leaf_entries = clean.index_leaf(1, false).unwrap();

        let write_rechecksummed_block = |file_bytes: &mut [u8], offset: usize, raw: &[u8]| {
            file_bytes[offset..offset + raw.len()].copy_from_slice(raw);
            let comp_byte = CompressionType::None as u8;
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(raw);
            hasher.update(&[comp_byte]);
            let crc = hasher.finalize();
            file_bytes[offset + raw.len()] = comp_byte;
            file_bytes[offset + raw.len() + 1..offset + raw.len() + 5]
                .copy_from_slice(&crc.to_le_bytes());
        };

        // Leaf 0 contains only its first entry. Its last separator now falls
        // short of the upper bound recorded in the partition directory.
        {
            let mut short_leaf = BlockBuilder::new(1);
            let e0 = &first_leaf_entries[0];
            let val0 = encode_index_value_with_props(&e0.handle, &e0.first_key, &[]).unwrap();
            short_leaf.add(&e0.separator_key, &val0);
            let raw = short_leaf.finish();

            let mut bytes = fs::read(&path).unwrap();
            write_rechecksummed_block(&mut bytes, part0_handle.offset as usize, &raw);
            // Update partition 0's BlockHandle size in a rewritten index directory + footer.
            let footer_slice: &[u8; FOOTER_SIZE] =
                bytes[bytes.len() - FOOTER_SIZE..].try_into().unwrap();
            let (meta_handle, index_dir_handle) = decode_footer(footer_slice).unwrap();
            let mut dir_builder = BlockBuilder::new(16);
            for (idx, (pk, h)) in clean.partitions.iter().enumerate() {
                let mut h = *h;
                if idx == 0 {
                    h.size = raw.len() as u64;
                }
                let mut ik = pk.prefix.to_vec();
                ik.extend_from_slice(&pk.trailer);
                dir_builder.add(&ik, &h.encode());
            }
            let mut dir_raw = dir_builder.finish();
            dir_raw.extend_from_slice(&BlockHandle::default().encode());
            let dir_offset = index_dir_handle.offset as usize;
            bytes.resize(dir_offset + dir_raw.len() + 5, 0);
            write_rechecksummed_block(&mut bytes, dir_offset, &dir_raw);
            let new_dir_handle = BlockHandle {
                offset: index_dir_handle.offset,
                size: dir_raw.len() as u64,
            };
            bytes.extend_from_slice(&crate::sst::format::encode_footer(
                &meta_handle,
                &new_dir_handle,
            ));

            let bad_path = dir.path().join("short_sep.sst");
            fs::write(&bad_path, &bytes).unwrap();

            let reader = Arc::new(TableReader::open(&bad_path).unwrap());
            let last_p0_uk = user_key(&first_leaf_entries.last().unwrap().first_key);
            let err = reader.get(last_p0_uk).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Corruption);

            let mut iter = TableIterator::new(reader);
            iter.seek_to_first();
            assert_eq!(
                iter.iter_error().map(|e| e.kind()),
                Some(ErrorKind::Corruption)
            );
        }

        // Leaf 1 starts inside partition 0. A point read and an iterator
        // seek must both report the overlapping bounds as corruption.
        {
            let mut leaf_builder = BlockBuilder::new(1);
            for (idx, e) in second_leaf_entries.iter().enumerate() {
                let mut fk = e.first_key.clone();
                if idx == 0 {
                    fk[1] = b'0';
                    fk[2] = b'0';
                    fk[3] = b'0';
                    fk[4] = b'0';
                }
                let val = encode_index_value_with_props(&e.handle, &fk, &[]).unwrap();
                leaf_builder.add(&e.separator_key, &val);
            }
            let raw = leaf_builder.finish();
            assert_eq!(raw.len() as u64, part1_handle.size);
            let mut bytes = fs::read(&path).unwrap();
            write_rechecksummed_block(&mut bytes, part1_handle.offset as usize, &raw);
            let bad_path = dir.path().join("low_first_key.sst");
            fs::write(&bad_path, &bytes).unwrap();

            let reader = Arc::new(TableReader::open(&bad_path).unwrap());
            let first_p1_uk = user_key(&second_leaf_entries[0].first_key);
            let err = reader.get(first_p1_uk).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Corruption);

            let mut iter = TableIterator::new(reader);
            iter.seek(&second_leaf_entries[0].first_key);
            assert_eq!(
                iter.iter_error().map(|e| e.kind()),
                Some(ErrorKind::Corruption)
            );
        }
    }

    #[test]
    fn warm_table_iterator_seek_allocates_zero_index_heap_bytes() {
        use crate::cache::block_cache::BlockCache;
        use crate::sst::table_builder::{TableBuildOptions, TableBuilder};
        use crate::sst::table_reader::TableIterator;
        use crate::types::{InternalKey, ValueType};
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("zero_alloc_seek.sst");
        let mut builder = TableBuilder::new(
            &path,
            TableBuildOptions {
                block_size: 128,
                ..Default::default()
            },
        )
        .unwrap();
        for i in 0..500u32 {
            let uk = format!("user_key_{i:06}");
            let ik = InternalKey::new(uk.as_bytes(), 7, ValueType::Value);
            builder.add(ik.as_bytes(), &[b'v'; 64]).unwrap();
        }
        builder.finish().unwrap();

        let cache = Arc::new(BlockCache::new(16 * 1024 * 1024));
        let reader = Arc::new(TableReader::open_with_all(&path, 1, Some(cache), None).unwrap());
        // Warm index leaf and target data block into BlockCache, and pre-size
        // the iterator's reusable cursor key buffer on one initial seek.
        let warm_target = InternalKey::new(b"user_key_000250", 10, ValueType::Value);
        let mut iter = TableIterator::new(Arc::clone(&reader));
        iter.seek(warm_target.as_bytes());
        let _ = iter.next().unwrap();

        // A fresh TableIterator open + mid-block seek on warm cache must not
        // heap-parse the ~500-entry index leaf (previously 3*500 + 1 Vec allocs).
        let mid_target = InternalKey::new(b"user_key_000251", 10, ValueType::Value);
        let (_, fresh_iter_alloc) = crate::test_alloc::count_allocated(|| {
            let mut fresh = TableIterator::new(Arc::clone(&reader));
            fresh.seek(mid_target.as_bytes());
            std::hint::black_box(fresh);
        });
        assert!(
            fresh_iter_alloc <= 256,
            "fresh warm TableIterator::seek allocated {fresh_iter_alloc} bytes (expected <= 256B cursor buffer)"
        );

        // Re-seeking an already-warmed TableIterator allocates 0 heap bytes.
        let (_, reseek_alloc) = crate::test_alloc::count_allocated(|| {
            iter.seek(mid_target.as_bytes());
        });
        assert_eq!(
            reseek_alloc, 0,
            "warm TableIterator re-seek allocated {reseek_alloc} bytes"
        );
    }

    #[test]
    fn corrupt_directory_handles_range_stripes_and_point_blocks_return_corruption() {
        use super::{BlockHandle, CompressionType, FOOTER_SIZE};
        use crate::ErrorKind;
        use crate::cache::block_cache::BlockCache;
        use crate::iterator::source::SeekableIterator;
        use crate::sst::block_builder::BlockBuilder;
        use crate::sst::format::{decode_footer, encode_footer, encode_index_value_with_props};
        use crate::sst::table_builder::{TableBuildOptions, TableBuilder};
        use crate::sst::table_reader::TableIterator;
        use crate::types::{InternalKey, ValueType};
        use std::{fs, sync::Arc};

        let rechecksum = |raw: &[u8]| -> Vec<u8> {
            let mut out = raw.to_vec();
            out.push(CompressionType::None as u8);
            let crc = crc32fast::hash(&out);
            out.extend_from_slice(&crc.to_le_bytes());
            out
        };

        // 1. Aliased index partition leaf BlockHandles must be rejected at open even with BlockCache.
        {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("aliased_parts.sst");
            let mut builder = TableBuilder::new(
                &path,
                TableBuildOptions {
                    block_size: 1,
                    bloom_bits_per_key: 0,
                    ..Default::default()
                },
            )
            .unwrap();
            for i in 0..40u32 {
                let mut uk = format!("k{:04}_", i * 3).into_bytes();
                uk.resize(2048, b'x');
                builder
                    .add(InternalKey::new(&uk, 1, ValueType::Value).as_bytes(), b"v")
                    .unwrap();
            }
            builder.finish().unwrap();
            let clean = TableReader::open(&path).unwrap();
            assert!(clean.partitions.len() >= 2);
            let mut bytes = fs::read(&path).unwrap();
            let (meta_h, idx_h) =
                decode_footer(bytes[bytes.len() - FOOTER_SIZE..].try_into().unwrap()).unwrap();
            let mut dir_b = BlockBuilder::new(16);
            let p0_handle = clean.partitions[0].1;
            for (pk, _) in &clean.partitions {
                let mut ik = pk.prefix.to_vec();
                ik.extend_from_slice(&pk.trailer);
                dir_b.add(&ik, &p0_handle.encode());
            }
            let mut dir_raw = dir_b.finish();
            dir_raw.extend_from_slice(&BlockHandle::default().encode());
            bytes.truncate(idx_h.offset as usize);
            let dir_framed = rechecksum(&dir_raw);
            let new_idx_h = BlockHandle::new(idx_h.offset, dir_raw.len() as u64);
            bytes.extend_from_slice(&dir_framed);
            bytes.extend_from_slice(&encode_footer(&meta_h, &new_idx_h));
            let bad_path = dir.path().join("bad_aliased.sst");
            fs::write(&bad_path, &bytes).unwrap();
            let cache = Arc::new(BlockCache::new(8 << 20));
            let err = TableReader::open_with_all(&bad_path, 1, Some(cache), None)
                .err()
                .expect("aliased partition handles must fail open");
            assert_eq!(err.kind(), ErrorKind::Corruption);
        }

        // 2. Unordered rangedel stripes and shifted first-interval begin fail covering_sequence & read_tombstones.
        {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("bad_range.sst");
            let mut builder = TableBuilder::new(
                &path,
                TableBuildOptions {
                    bloom_bits_per_key: 0,
                    ..Default::default()
                },
            )
            .unwrap();
            builder.start_output(&[5, 15, 20], vec![]);
            for s in [20u64, 15, 5] {
                builder
                    .add(
                        InternalKey::new(b"a", s, ValueType::RangeDeletion).as_bytes(),
                        b"z",
                    )
                    .unwrap();
            }
            builder
                .add(
                    InternalKey::new(b"c", 4, ValueType::Value).as_bytes(),
                    b"val",
                )
                .unwrap();
            builder.finish().unwrap();
            let clean = TableReader::open(&path).unwrap();
            let rpart = &clean.range_partitions[0];

            for shifted_begin in [false, true] {
                let mut leaf_b = BlockBuilder::new(1);
                let mut val = Vec::new();
                let begin: &[u8] = if shifted_begin { b"f" } else { b"a" };
                val.extend_from_slice(&(begin.len() as u32).to_le_bytes());
                val.extend_from_slice(begin);
                let seqs: &[u64] = if shifted_begin {
                    &[5, 15, 20]
                } else {
                    &[20, 15, 5]
                };
                for &s in seqs {
                    val.extend_from_slice(&s.to_le_bytes());
                }
                leaf_b.add(b"z", &val);
                let raw_leaf = leaf_b.finish();
                assert_eq!(raw_leaf.len() as u64, rpart.handle.size);
                let mut bytes = fs::read(&path).unwrap();
                let framed = rechecksum(&raw_leaf);
                bytes[rpart.handle.offset as usize..rpart.handle.offset as usize + framed.len()]
                    .copy_from_slice(&framed);
                let bad_path = dir.path().join(format!("range_{shifted_begin}.sst"));
                fs::write(&bad_path, &bytes).unwrap();
                assert_eq!(
                    TableReader::open(&bad_path).err().unwrap().kind(),
                    ErrorKind::Corruption
                );
            }
        }

        // 3. ValueType::RangeDeletion in a point data block is rejected by both point_value and TableIterator.
        {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("rangedel_in_point.sst");
            let mut builder = TableBuilder::new(
                &path,
                TableBuildOptions {
                    bloom_bits_per_key: 0,
                    ..Default::default()
                },
            )
            .unwrap();
            builder
                .add(
                    InternalKey::new(b"k", 10, ValueType::Value).as_bytes(),
                    b"z",
                )
                .unwrap();
            builder
                .add(InternalKey::new(b"k", 5, ValueType::Value).as_bytes(), b"v")
                .unwrap();
            builder.finish().unwrap();

            let mut data_b = BlockBuilder::new(16);
            let bad_first = InternalKey::new(b"k", 10, ValueType::RangeDeletion);
            let second = InternalKey::new(b"k", 5, ValueType::Value);
            data_b.add(bad_first.as_bytes(), b"z");
            data_b.add(second.as_bytes(), b"v");
            let raw_data = data_b.finish();
            let framed_data = rechecksum(&raw_data);

            let mut idx_leaf = BlockBuilder::new(1);
            let data_h = BlockHandle::new(0, raw_data.len() as u64);
            let idx_val =
                encode_index_value_with_props(&data_h, bad_first.as_bytes(), &[]).unwrap();
            idx_leaf.add(second.as_bytes(), &idx_val);
            let raw_leaf = idx_leaf.finish();
            let framed_leaf = rechecksum(&raw_leaf);

            let mut meta_b = BlockBuilder::new(1);
            meta_b.add(b"props.none", b"");
            let raw_meta = meta_b.finish();
            let framed_meta = rechecksum(&raw_meta);

            let mut dir_b = BlockBuilder::new(1);
            let leaf_h = BlockHandle::new(framed_data.len() as u64, raw_leaf.len() as u64);
            dir_b.add(second.as_bytes(), &leaf_h.encode());
            let mut raw_dir = dir_b.finish();
            raw_dir.extend_from_slice(&BlockHandle::default().encode());
            let framed_dir = rechecksum(&raw_dir);

            let meta_h = BlockHandle::new(
                (framed_data.len() + framed_leaf.len()) as u64,
                raw_meta.len() as u64,
            );
            let dir_h = BlockHandle::new(
                (framed_data.len() + framed_leaf.len() + framed_meta.len()) as u64,
                raw_dir.len() as u64,
            );
            let mut image = Vec::new();
            image.extend_from_slice(&framed_data);
            image.extend_from_slice(&framed_leaf);
            image.extend_from_slice(&framed_meta);
            image.extend_from_slice(&framed_dir);
            image.extend_from_slice(&encode_footer(&meta_h, &dir_h));
            fs::write(&path, &image).unwrap();

            let reader = Arc::new(TableReader::open(&path).unwrap());
            assert_eq!(
                reader.get_internal(b"k", 10).unwrap_err().kind(),
                ErrorKind::Corruption
            );
            let mut iter = TableIterator::new(reader);
            assert!(iter.next().is_none());
            assert_eq!(
                iter.iter_error().map(|e| e.kind()),
                Some(ErrorKind::Corruption)
            );
        }
    }

    #[test]
    fn cold_point_read_rejects_trailing_corruption_after_match_and_does_not_cache() {
        use crate::ErrorKind;
        use crate::cache::block_cache::BlockCache;
        use crate::sst::block_builder::BlockBuilder;
        use crate::sst::format::{
            BlockHandle, CompressionType, encode_footer, encode_index_value_with_props,
        };
        use crate::types::{InternalKey, ValueType};
        use std::fs;
        use std::sync::Arc;

        let rechecksum = |raw: &[u8]| -> Vec<u8> {
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(raw);
            hasher.update(&[CompressionType::None as u8]);
            let crc = hasher.finalize();
            let mut out = raw.to_vec();
            out.push(CompressionType::None as u8);
            out.extend_from_slice(&crc.to_le_bytes());
            out
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trailing_corrupt.sst");

        let k0 = InternalKey::new(b"a_first", 10, ValueType::Value);
        let k1 = InternalKey::new(b"z_middle", 10, ValueType::Value);
        let k2_unordered = InternalKey::new(b"m_unordered", 10, ValueType::Value);
        let mut data_b = BlockBuilder::new(16);
        data_b.add(k0.as_bytes(), &[0xAB; 280]);
        data_b.add(k1.as_bytes(), &[0xCD; 280]);
        data_b.add(k2_unordered.as_bytes(), &[0xEF; 280]);
        let raw_data = data_b.finish();
        let framed_data = rechecksum(&raw_data);

        let mut idx_leaf = BlockBuilder::new(1);
        let data_h = BlockHandle::new(0, raw_data.len() as u64);
        let idx_val = encode_index_value_with_props(&data_h, k0.as_bytes(), &[]).unwrap();
        idx_leaf.add(k1.as_bytes(), &idx_val);
        let raw_leaf = idx_leaf.finish();
        let framed_leaf = rechecksum(&raw_leaf);

        let mut meta_b = BlockBuilder::new(1);
        meta_b.add(b"props.none", b"");
        let raw_meta = meta_b.finish();
        let framed_meta = rechecksum(&raw_meta);

        let mut dir_b = BlockBuilder::new(1);
        let leaf_h = BlockHandle::new(framed_data.len() as u64, raw_leaf.len() as u64);
        dir_b.add(k1.as_bytes(), &leaf_h.encode());
        let mut raw_dir = dir_b.finish();
        raw_dir.extend_from_slice(&BlockHandle::default().encode());
        let framed_dir = rechecksum(&raw_dir);

        let meta_h = BlockHandle::new(
            (framed_data.len() + framed_leaf.len()) as u64,
            raw_meta.len() as u64,
        );
        let dir_h = BlockHandle::new(
            (framed_data.len() + framed_leaf.len() + framed_meta.len()) as u64,
            raw_dir.len() as u64,
        );
        let mut image = Vec::new();
        image.extend_from_slice(&framed_data);
        image.extend_from_slice(&framed_leaf);
        image.extend_from_slice(&framed_meta);
        image.extend_from_slice(&framed_dir);
        image.extend_from_slice(&encode_footer(&meta_h, &dir_h));
        fs::write(&path, &image).unwrap();

        let cache = Arc::new(BlockCache::new(4 << 20));
        let reader = TableReader::open_with_all(&path, 1, Some(Arc::clone(&cache)), None).unwrap();

        // Reading the valid FIRST key must still detect trailing corruption
        // on both uncached (scratch) and cached paths, and must never admit the
        // corrupt data block into the block cache.
        for fill_cache in [false, true] {
            let err = reader
                .get_internal_with_seq(b"a_first", 10, fill_cache)
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Corruption);
            assert!(
                cache.get_cached_entry(1, data_h.offset).is_none(),
                "corrupt block must not be cached"
            );
        }
    }

    #[test]
    fn cold_uncached_scalar_point_read_handles_compression_large_cap_and_data_upgrade() {
        use crate::PinnedSlice;
        use crate::cache::block_cache::BlockCache;
        use crate::sst::format::CompressionType;
        use crate::sst::table_builder::{TableBuildOptions, TableBuilder};
        use crate::types::{InternalKey, ValueType};
        use std::sync::Arc;

        for compression in [
            CompressionType::None,
            CompressionType::Lz4,
            CompressionType::Zstd,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("cold.sst");
            let mut builder = TableBuilder::new(
                &path,
                TableBuildOptions {
                    block_size: 4096,
                    compression,
                    bloom_bits_per_key: 0,
                    ..Default::default()
                },
            )
            .unwrap();
            let v_small = vec![0x11u8; 280];
            let v_huge = vec![0x77u8; 96 * 1024]; // > COLD_SCRATCH_MAX_CAP (64 KiB)
            builder
                .add(
                    InternalKey::new(b"k_empty", 5, ValueType::Value).as_bytes(),
                    b"",
                )
                .unwrap();
            builder
                .add(
                    InternalKey::new(b"k_huge", 5, ValueType::Value).as_bytes(),
                    &v_huge,
                )
                .unwrap();
            builder
                .add(
                    InternalKey::new(b"k_small", 5, ValueType::Value).as_bytes(),
                    &v_small,
                )
                .unwrap();
            builder.finish().unwrap();

            let cache = Arc::new(BlockCache::new(4 << 20));
            let reader =
                TableReader::open_with_all(&path, 7, Some(Arc::clone(&cache)), None).unwrap();

            // Uncached reads exercise the thread-local scratch path.
            let got_empty = reader
                .point_value::<PinnedSlice>(b"k_empty", 5, false)
                .unwrap()
                .unwrap()
                .0
                .unwrap();
            assert!(got_empty.is_empty());

            let got_small = reader
                .point_value::<PinnedSlice>(b"k_small", 5, false)
                .unwrap()
                .unwrap()
                .0
                .unwrap();
            assert_eq!(got_small.as_ref(), v_small.as_slice());

            let got_huge = reader
                .point_value::<PinnedSlice>(b"k_huge", 5, false)
                .unwrap()
                .unwrap()
                .0
                .unwrap();
            assert_eq!(got_huge.as_ref(), v_huge.as_slice());

            // Oversized block must have been released from the thread-local scratch buffer.
            super::COLD_BLOCK_SCRATCH.with(|cell| {
                assert!(
                    cell.borrow().capacity() <= super::COLD_SCRATCH_MAX_CAP,
                    "scratch buffer retained capacity above cap"
                );
            });

            // Cached read after an unbounded block load populates ValidatedKind::Data
            // exercises fused Data -> DataOrdered upgrade in point_in_data_block.
            let reader2 =
                TableReader::open_with_all(&path, 8, Some(Arc::clone(&cache)), None).unwrap();
            let (leaf, _) = reader2
                .read_block_cached_block(&reader2.partitions[0].1, None, false)
                .unwrap();
            let (_, idx_val, _) = leaf.decode_restart_entry(0).unwrap();
            let data_h0 = super::BlockHandle::decode(idx_val).unwrap();
            let _ = reader2
                .read_block_cached_block(&data_h0, None, true)
                .unwrap();
            let before = cache
                .get_cached_entry(8, data_h0.offset)
                .expect("unbounded read must have cached block 0");
            assert_eq!(
                before.validated_ref().map(|(_, k)| k),
                Some(crate::cache::block_cache::ValidatedKind::Data),
                "unbounded read must populate ValidatedKind::Data before point upgrade"
            );
            drop(before);
            let upgraded = reader2
                .point_value::<PinnedSlice>(b"k_empty", 5, true)
                .unwrap()
                .unwrap()
                .0
                .unwrap();
            assert!(upgraded.is_empty());
            let after = cache
                .get_cached_entry(8, data_h0.offset)
                .expect("block 0 must remain cached after upgrade");
            assert_eq!(
                after.validated_ref().map(|(_, k)| k),
                Some(crate::cache::block_cache::ValidatedKind::DataOrdered),
                "point read must upgrade ValidatedKind::Data to DataOrdered in place"
            );
            let upgraded_small = reader2
                .point_value::<PinnedSlice>(b"k_small", 5, true)
                .unwrap()
                .unwrap()
                .0
                .unwrap();
            assert_eq!(upgraded_small.as_ref(), v_small.as_slice());
        }
    }

    #[test]
    fn index_leaf_cache_admission_hit_counts_and_raw_upgrade_guard_bounds() {
        use super::{
            Arc, BlockCache, DbStats, ErrorKind, InternalKey, PinnedSlice, PointProbe,
            ValidatedKind, ValueType,
        };
        use crate::sst::block_builder::BlockBuilder;
        use crate::sst::table_builder::{TableBuildOptions, TableBuilder};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("idx_cache.sst");
        let mut builder = TableBuilder::new(&path, TableBuildOptions::default()).unwrap();
        let ik = InternalKey::new(b"row_1", 10, ValueType::Value);
        builder.add(ik.as_bytes(), b"val_1").unwrap();
        builder.finish().unwrap();

        let cache = Arc::new(BlockCache::new(1024 * 1024));
        let stats = Arc::new(DbStats::new());
        let reader = TableReader::open_with_all(
            &path,
            77,
            Some(Arc::clone(&cache)),
            Some(Arc::clone(&stats)),
        )
        .unwrap();
        let leaf_handle = reader.partitions[0].1;

        // Cold non-admitting reads succeed without populating the cache.
        assert!(reader.index_leaf_block(0, false).unwrap().is_some());
        assert!(cache.get_cached_entry(77, leaf_handle.offset).is_none());
        assert_eq!(
            (stats.block_cache_hits(), stats.block_cache_misses()),
            (0, 1)
        );

        let mut probe = PointProbe::new(b"row_1", 10);
        let found = reader
            .point_value_with_probe::<PinnedSlice>(&mut probe, 0, false, false)
            .unwrap()
            .unwrap()
            .0
            .unwrap();
        assert_eq!(found.as_ref(), b"val_1");
        assert!(cache.get_cached_entry(77, leaf_handle.offset).is_none());
        assert_eq!(
            (stats.block_cache_hits(), stats.block_cache_misses()),
            (0, 3)
        );

        // Raw cached bytes disagreeing with partition separator must report
        // partition-bounds corruption and never upgrade to ValidatedKind::Index.
        let valid_raw = TableReader::read_block_data(&reader.file, &leaf_handle).unwrap();
        let valid_leaf = crate::sst::block::Block::from_vec(valid_raw.clone()).unwrap();
        let (_, valid_idx_val, _) = valid_leaf.decode_restart_entry(0).unwrap();
        let mut bad = BlockBuilder::new(1);
        let wrong_sep = InternalKey::new(b"zzz", 10, ValueType::Value);
        bad.add(wrong_sep.as_bytes(), valid_idx_val);
        cache.insert(77, leaf_handle.offset, bad.finish());

        let err = reader.index_leaf_block(0, true).err().unwrap();
        assert_eq!(err.kind(), ErrorKind::Corruption);
        assert_eq!(
            err.message(),
            "SST index leaf disagrees with partition bounds"
        );
        assert!(
            cache
                .get_cached_entry(77, leaf_handle.offset)
                .unwrap()
                .validated_ref()
                .is_none()
        );
        assert_eq!(
            (stats.block_cache_hits(), stats.block_cache_misses()),
            (1, 3)
        );

        // Replace with valid raw bytes: point read upgrades to ValidatedKind::Index
        // on one hit, and subsequent index_leaf_block / point reads hit in place.
        cache.insert(77, leaf_handle.offset, valid_raw);
        let mut probe2 = PointProbe::new(b"row_1", 10);
        assert!(
            reader
                .point_value_with_probe::<PinnedSlice>(&mut probe2, 0, true, true)
                .unwrap()
                .is_some()
        );
        assert_eq!(
            cache
                .get_cached_entry(77, leaf_handle.offset)
                .unwrap()
                .validated_ref()
                .map(|(_, k)| k),
            Some(ValidatedKind::Index)
        );
        assert_eq!(
            (stats.block_cache_hits(), stats.block_cache_misses()),
            (2, 4)
        );

        assert!(reader.index_leaf_block(0, true).unwrap().is_some());
        let mut probe3 = PointProbe::new(b"row_1", 10);
        assert!(
            reader
                .point_value_with_probe::<PinnedSlice>(&mut probe3, 0, true, true)
                .unwrap()
                .is_some()
        );
        assert_eq!(
            (stats.block_cache_hits(), stats.block_cache_misses()),
            (5, 4)
        );
    }

    #[test]
    fn legacy_range_bounds_allow_v5_overlapping_starts_but_reject_disjoint_narrowing() {
        use crate::ErrorKind;
        use crate::sst::table_builder::{TableBuildOptions, TableBuilder};
        use crate::types::{InternalKey, ValueType};

        let dir = tempfile::tempdir().unwrap();

        // Overlapping [a, c)@1 and [b, d)@2: v5 recorded largest_key at b@2
        // while the final emitted elementary interval starts at c@2.
        let overlap_path = dir.path().join("overlap.sst");
        let mut builder = TableBuilder::new(&overlap_path, TableBuildOptions::default()).unwrap();
        builder
            .add(
                InternalKey::new(b"a", 1, ValueType::RangeDeletion).as_bytes(),
                b"c",
            )
            .unwrap();
        builder
            .add(
                InternalKey::new(b"b", 2, ValueType::RangeDeletion).as_bytes(),
                b"d",
            )
            .unwrap();
        let overlap_res = builder.finish().unwrap();
        let smallest = overlap_res.smallest_key.unwrap();
        let v5_largest = InternalKey::new(b"b", 2, ValueType::RangeDeletion).into_bytes();

        let mut reader = TableReader::open(&overlap_path).unwrap();
        assert_eq!(
            reader
                .validate_manifest_bounds(&smallest, &v5_largest)
                .unwrap_err()
                .kind(),
            ErrorKind::Corruption,
            "current tables with table.max_sequence must keep strict exact bounds"
        );
        reader.recorded_max_sequence = None;
        reader
            .validate_manifest_bounds(&smallest, &v5_largest)
            .expect("legacy v5 overlapping range bounds must be accepted");

        // Disjoint [a, b)@1 and [d, e)@2: narrowing largest_key to a@1 hides [d, e).
        let disjoint_path = dir.path().join("disjoint.sst");
        let mut builder = TableBuilder::new(&disjoint_path, TableBuildOptions::default()).unwrap();
        builder
            .add(
                InternalKey::new(b"a", 1, ValueType::RangeDeletion).as_bytes(),
                b"b",
            )
            .unwrap();
        builder
            .add(
                InternalKey::new(b"d", 2, ValueType::RangeDeletion).as_bytes(),
                b"e",
            )
            .unwrap();
        let disjoint_res = builder.finish().unwrap();
        let disjoint_smallest = disjoint_res.smallest_key.unwrap();
        let narrowed = InternalKey::new(b"a", 1, ValueType::RangeDeletion).into_bytes();

        let mut disjoint_reader = TableReader::open(&disjoint_path).unwrap();
        disjoint_reader.recorded_max_sequence = None;
        assert_eq!(
            disjoint_reader
                .validate_manifest_bounds(&disjoint_smallest, &narrowed)
                .unwrap_err()
                .kind(),
            ErrorKind::Corruption,
            "legacy validation must still reject narrowed bounds hiding disjoint intervals"
        );
    }
}
