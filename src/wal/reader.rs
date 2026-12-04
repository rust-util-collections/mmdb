//! WAL reader: reads and reassembles records from a WAL file.

use std::fs::File;
use std::io::{BufReader, ErrorKind, Read, Seek, SeekFrom};
use std::path::Path;

use crate::error::{Error, Result, ResultExt};
use crate::wal::record::*;

#[cfg(test)]
thread_local! {
    /// Fail the next suffix read used to verify a potentially torn log tail.
    pub(crate) static FAIL_NEXT_TAIL_READ: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// WAL reader. Reads records from a WAL file, handling fragmentation.
pub struct WalReader {
    reader: BufReader<File>,
    /// File offset after validated physical fragments and consumed block padding.
    physical_offset: u64,
    /// Whether we've reached EOF.
    eof: bool,
    /// Byte position of the end of the last successfully read complete record.
    /// After iterating all records, this is the safe truncation point for
    /// append-after-crash (any bytes beyond this are corrupt/partial).
    last_valid_offset: u64,
    /// Set when the most recent `read_record` failure is a structural short
    /// read (partial header/payload/trailer, Zero header, multi-fragment EOF).
    /// Zero-suffixed checksum failures are also candidates, but payload
    /// failures first exclude complete checksum-valid fragments whose header
    /// changed or which an invalid length hid. Recovery must verify the suffix.
    last_error_is_truncation: bool,
}

impl WalReader {
    /// Open a WAL file for reading.
    pub fn new(path: &Path) -> Result<Self> {
        crate::db::directory::verify_openable_store_path(path)
            .with_ctx(|| format!("checking store path {}", path.display()))?;
        let file = File::open(path).ctx()?;
        Ok(Self {
            reader: BufReader::new(file),
            physical_offset: 0,
            eof: false,
            last_valid_offset: 0,
            last_error_is_truncation: false,
        })
    }

    /// Byte position of the end of the last successfully read complete record.
    /// Use this as the truncation point when reopening for append after a crash.
    pub fn last_valid_offset(&self) -> u64 {
        self.last_valid_offset
    }

    /// True when the previous `read_record` error is a structural short-read
    /// that recovery may treat as a torn active log tail (subject to
    /// [`Self::rest_is_zero_padding`]). A zero-extended payload can also be a
    /// candidate; any complete checksum-valid fragment makes the failure fatal.
    pub fn last_error_is_truncation(&self) -> bool {
        self.last_error_is_truncation
    }

    /// True if every byte from the current read position to EOF is zero.
    ///
    /// After a **structural truncation** from `read_record()`, this
    /// distinguishes a torn tail from mid-log corruption: a record torn by a
    /// crash is the last thing in the file, followed at most by block padding
    /// or a filesystem zero-extended tail. Non-zero bytes after the failed
    /// record mean data was written after it, so the failure is real
    /// corruption and the log suffix would be silently lost by prefix recovery.
    ///
    /// Must not be used alone after checksum/type/length simulation of a full
    /// physical record: an untrusted length may already have skipped later
    /// valid records. Map that case with [`Self::last_error_is_truncation`].
    ///
    /// Consumes the remaining bytes; the reader is not usable for further
    /// record reads afterwards (`last_valid_offset` is unaffected).
    pub fn rest_is_zero_padding(&mut self) -> Result<bool> {
        let mut buf = [0u8; 4096];
        loop {
            #[cfg(test)]
            if FAIL_NEXT_TAIL_READ.with(|fail| fail.replace(false)) {
                return Err(std::io::Error::other("injected tail read failure")).ctx();
            }
            match self.reader.read(&mut buf) {
                Ok(0) => return Ok(true),
                Ok(n) => {
                    if buf[..n].iter().any(|&b| b != 0) {
                        return Ok(false);
                    }
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(e).ctx(),
            }
        }
    }

    fn fail_truncation<T>(&mut self, msg: impl Into<String>) -> Result<T> {
        self.last_error_is_truncation = true;
        Err(Error::corruption(msg.into()))
    }

    fn fail_corruption<T>(&mut self, msg: impl Into<String>) -> Result<T> {
        self.last_error_is_truncation = false;
        Err(Error::corruption(msg.into()))
    }

    /// Check the failed payload and the rest of its physical block for a
    /// complete checksummed fragment. A changed type or length can leave the
    /// current payload intact, or an invalid length can consume a later record.
    /// Read-ahead is bounded to this block and restores the position so recovery
    /// still checks every unread byte for zero padding. This conservative scan
    /// runs only on failed reads, never on the normal replay path.
    fn failed_payload_contains_complete_fragment(
        &mut self,
        checksum: u32,
        data: &[u8],
    ) -> Result<bool> {
        let remaining = BLOCK_SIZE - self.offset_in_block() - HEADER_SIZE;
        let position = self.reader.stream_position().ctx()?;
        let mut suffix = data.to_vec();
        let read_result = (&mut self.reader)
            .take((remaining - data.len()) as u64)
            .read_to_end(&mut suffix);
        self.reader.seek(SeekFrom::Start(position)).ctx()?;
        read_result.ctx()?;

        // Neither the stored type nor length is trusted after a failed read.
        // Check every actual payload prefix under each real type, including
        // bytes past the declared end. A match proves a complete fragment is
        // present, even when the remainder is zero. Incremental hashing keeps
        // this bounded to linear work in one physical block.
        for record_type in [
            RecordType::Full,
            RecordType::First,
            RecordType::Middle,
            RecordType::Last,
        ] {
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&[record_type as u8]);
            if hasher.clone().finalize() == checksum {
                return Ok(true);
            }
            for byte in &suffix {
                hasher.update(std::slice::from_ref(byte));
                if hasher.clone().finalize() == checksum {
                    return Ok(true);
                }
            }
        }

        for start in 0..suffix.len().saturating_sub(HEADER_SIZE - 1) {
            let header = &suffix[start..start + HEADER_SIZE];
            let Some(record_type) = RecordType::from_u8(header[6]) else {
                continue;
            };
            if record_type == RecordType::Zero {
                continue;
            }
            let length = u16::from_le_bytes([header[4], header[5]]) as usize;
            let end = start + HEADER_SIZE + length;
            if end > suffix.len() {
                continue;
            }
            let checksum = u32::from_le_bytes(header[..4].try_into().unwrap());
            if fragment_checksum(record_type, &suffix[start + HEADER_SIZE..end]) == checksum {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Return an iterator over all records in the WAL.
    #[cfg(test)]
    pub fn iter(&mut self) -> WalIterator<'_> {
        WalIterator { reader: self }
    }

    /// Read the next complete record.
    ///
    /// Returns `Ok(Some(data))` for a record, `Ok(None)` at EOF.
    pub fn read_record(&mut self) -> Result<Option<Vec<u8>>> {
        if self.eof {
            return Ok(None);
        }

        let mut result = Vec::new();
        let mut in_fragmented_record = false;

        loop {
            match self.read_physical_record()? {
                None => {
                    self.eof = true;
                    if in_fragmented_record {
                        tracing::warn!("WAL: partial record without end (truncated)");
                        return self.fail_truncation("partial WAL record without end");
                    }
                    return Ok(None);
                }
                Some((record_type, data)) => match record_type {
                    RecordType::Full => {
                        if in_fragmented_record {
                            return self.fail_corruption("full record inside fragment");
                        }
                        self.last_valid_offset = self.physical_offset;
                        return Ok(Some(data));
                    }
                    RecordType::First => {
                        if in_fragmented_record {
                            return self.fail_corruption("first record inside fragment");
                        }
                        in_fragmented_record = true;
                        result = data;
                    }
                    RecordType::Middle => {
                        if !in_fragmented_record {
                            return self.fail_corruption("middle record without first");
                        }
                        result.extend_from_slice(&data);
                    }
                    RecordType::Last => {
                        if !in_fragmented_record {
                            return self.fail_corruption("last record without first");
                        }
                        result.extend_from_slice(&data);
                        self.last_valid_offset = self.physical_offset;
                        return Ok(Some(result));
                    }
                    RecordType::Zero => unreachable!("zero records are handled as padding"),
                },
            }
        }
    }

    fn offset_in_block(&self) -> usize {
        (self.physical_offset % BLOCK_SIZE as u64) as usize
    }

    /// Read a single physical record (fragment).
    /// Returns None at EOF.
    fn read_physical_record(&mut self) -> Result<Option<(RecordType, Vec<u8>)>> {
        let mut skipped_trailer = false;
        loop {
            // Check if we need to skip to the next block
            let leftover = BLOCK_SIZE - self.offset_in_block();
            if leftover < HEADER_SIZE {
                // Skip the trailer padding. A clean EOF at the trailer start is
                // a normal end of file; any non-zero trailer byte is corruption,
                // and a partial trailer (or a full trailer with no following
                // block) is a torn tail so only the recoverable active WAL or
                // MANIFEST tolerates it.
                if leftover > 0 {
                    let mut skip = [0u8; HEADER_SIZE];
                    let mut skipped = 0;
                    while skipped < leftover {
                        match self.reader.read(&mut skip[skipped..leftover]) {
                            Ok(0) if skipped == 0 => return Ok(None),
                            Ok(0) => {
                                if skip[..skipped].iter().any(|&b| b != 0) {
                                    return self.fail_corruption("non-zero WAL block trailer");
                                }
                                return self.fail_truncation("truncated WAL block trailer");
                            }
                            Ok(n) => skipped += n,
                            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                            Err(e) => return Err(e).ctx(),
                        }
                    }
                    if skip[..leftover].iter().any(|&b| b != 0) {
                        return self.fail_corruption("non-zero WAL block trailer");
                    }
                    skipped_trailer = true;
                }
                self.physical_offset += leftover as u64;
                continue;
            }

            // Read the header. A clean EOF before the first header byte is normal
            // unless we just consumed a non-empty block trailer, which the writer
            // only emits immediately before another fragment in the next block.
            let mut header_buf = [0u8; HEADER_SIZE];
            let mut header_read = 0;
            while header_read < HEADER_SIZE {
                match self.reader.read(&mut header_buf[header_read..]) {
                    Ok(0) if header_read == 0 => {
                        if skipped_trailer {
                            return self
                                .fail_truncation("WAL block trailer without following record");
                        }
                        return Ok(None);
                    }
                    Ok(0) => {
                        return self.fail_truncation("truncated WAL record header");
                    }
                    Ok(n) => header_read += n,
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e).ctx(),
                }
            }

            // A full zero header is only valid in a zero-extended tail. Surface
            // it as truncation so recovery can accept it only after proving
            // that every remaining byte is also zero.
            if header_buf == [0u8; HEADER_SIZE] {
                return self.fail_truncation("zero WAL record before proven zero tail");
            }

            let (checksum, length, record_type) = decode_header(&header_buf);
            let record_type = match record_type {
                Some(rt) => rt,
                None => {
                    return self
                        .fail_corruption(format!("unknown WAL record type: {}", header_buf[6]));
                }
            };
            let length = length as usize;

            // Validate that the record payload fits within the current block.
            // An invalid length must fail closed: it is semantic corruption,
            // not a short read of a real physical record.
            let remaining = BLOCK_SIZE - self.offset_in_block() - HEADER_SIZE;
            if length > remaining {
                return self.fail_corruption(format!(
                    "WAL record length {} exceeds remaining block space {}",
                    length, remaining
                ));
            }

            // Track actual bytes read: unwritten buffer zeros are not evidence
            // that an invalid stored length stopped at the final record.
            let mut data = vec![0u8; length];
            let mut consumed = 0;
            while consumed < length {
                match self.reader.read(&mut data[consumed..]) {
                    Ok(0) => {
                        return if self.failed_payload_contains_complete_fragment(
                            checksum,
                            &data[..consumed],
                        )? {
                            self.fail_corruption("complete WAL fragment inside truncated payload")
                        } else {
                            self.fail_truncation("truncated WAL record payload")
                        };
                    }
                    Ok(n) => consumed += n,
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e).ctx(),
                }
            }

            if matches!(record_type, RecordType::Zero) {
                // The writer never emits type 0. A zero-extended tear can leave
                // a non-zero checksum, a zero type byte, and a zero payload.
                // A non-zero payload is a real record whose type byte changed,
                // and a later fragment in this block is not a torn tail: both
                // fail closed so recovery does not drop a committed record.
                // A torn header's checksum covers the real type and payload,
                // not these zeros. If it verifies the zero payload under a
                // real type, the fragment is complete and only its type byte
                // changed. A tear of exactly that byte on an all-zero fragment
                // leaves the same bytes; it fails closed too.
                if data.iter().any(|&b| b != 0)
                    || self.failed_payload_contains_complete_fragment(checksum, &data)?
                {
                    return self.fail_corruption("non-padding WAL zero record");
                }
                return self.fail_truncation("zero-extended WAL header");
            }

            // A checksum mismatch with a zero suffix can be an interrupted
            // append, but a complete fragment with a changed header, or a later
            // fragment hidden by the declared length, must fail closed.
            let expected_checksum = fragment_checksum(record_type, &data);

            if checksum != expected_checksum {
                let msg = format!(
                    "WAL checksum mismatch: expected {:#x}, got {:#x}",
                    expected_checksum, checksum
                );
                return if data.last().is_some_and(|&b| b == 0)
                    && !self.failed_payload_contains_complete_fragment(checksum, &data)?
                {
                    self.fail_truncation(msg)
                } else {
                    self.fail_corruption(msg)
                };
            }

            self.physical_offset += (HEADER_SIZE + length) as u64;
            return Ok(Some((record_type, data)));
        }
    }
}

/// Iterator adapter over WAL records (test helper).
#[cfg(test)]
pub struct WalIterator<'a> {
    reader: &'a mut WalReader,
}

#[cfg(test)]
impl<'a> Iterator for WalIterator<'a> {
    type Item = Result<Vec<u8>>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.reader.read_record() {
            Ok(Some(data)) => Some(Ok(data)),
            Ok(None) => None,
            Err(e) => Some(Err(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::writer::WalWriter;
    use std::{fs::OpenOptions, io::SeekFrom};

    #[test]
    fn replay_offsets_follow_complete_records_across_block_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("offsets.wal");
        let mut writer = WalWriter::new(&path).unwrap();
        // Leave a three-byte trailer, span two boundaries, and finish with
        // small records that share the same buffered read.
        let sizes = [BLOCK_SIZE - HEADER_SIZE - 3, 2 * BLOCK_SIZE, 0]
            .into_iter()
            .chain(std::iter::repeat_n(24, 1024));
        let mut expected = Vec::new();
        for size in sizes {
            writer.add_record(&vec![7; size]).unwrap();
            writer.flush().unwrap();
            expected.push((size, std::fs::metadata(&path).unwrap().len()));
        }
        writer.add_record(&[9; 80]).unwrap();
        writer.flush().unwrap();
        drop(writer);
        let last_complete = expected.last().unwrap().1;
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(last_complete + HEADER_SIZE as u64 + 1)
            .unwrap();

        let mut reader = WalReader::new(&path).unwrap();
        for (size, end) in expected {
            assert_eq!(reader.read_record().unwrap().unwrap(), vec![7; size]);
            assert_eq!(reader.last_valid_offset(), end);
        }
        assert!(reader.read_record().is_err());
        assert!(reader.last_error_is_truncation());
        assert_eq!(reader.last_valid_offset(), last_complete);
    }

    #[test]
    fn changed_complete_fragment_type_is_not_a_torn_tail() {
        let real_types = [
            RecordType::Full,
            RecordType::First,
            RecordType::Middle,
            RecordType::Last,
        ];
        for original in real_types {
            for replacement in [
                RecordType::Zero,
                RecordType::Full,
                RecordType::First,
                RecordType::Middle,
                RecordType::Last,
            ] {
                if replacement == original {
                    continue;
                }
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("changed-type.wal");
                let payload = vec![
                    0;
                    if original == RecordType::Full {
                        100
                    } else {
                        2 * BLOCK_SIZE + 100
                    }
                ];
                let mut writer = WalWriter::new(&path).unwrap();
                writer.add_record(&payload).unwrap();
                writer.sync().unwrap();
                drop(writer);
                let mut bytes = std::fs::read(&path).unwrap();
                let offset = match original {
                    RecordType::Full | RecordType::First => 0,
                    RecordType::Middle => BLOCK_SIZE,
                    RecordType::Last => 2 * BLOCK_SIZE,
                    RecordType::Zero => unreachable!(),
                };
                assert_eq!(bytes[offset + 6], original as u8);
                bytes[offset + 6] = replacement as u8;
                std::fs::write(&path, bytes).unwrap();
                let mut reader = WalReader::new(&path).unwrap();
                assert_eq!(
                    reader.read_record().unwrap_err().kind(),
                    crate::ErrorKind::Corruption
                );
                assert!(
                    !reader.last_error_is_truncation(),
                    "{original:?} -> {replacement:?} must preserve a complete fragment"
                );
            }
        }
    }

    #[test]
    fn changed_complete_fragment_length_is_not_a_torn_tail() {
        for adjustment in [-1isize, 1] {
            for padded in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("changed-length.wal");
                let payload = b"committed\0\0";
                let mut writer = WalWriter::new(&path).unwrap();
                writer.add_record(payload).unwrap();
                writer.sync().unwrap();
                drop(writer);
                let mut bytes = std::fs::read(&path).unwrap();
                let length = payload.len().checked_add_signed(adjustment).unwrap();
                bytes[4..6].copy_from_slice(&(length as u16).to_le_bytes());
                if padded {
                    bytes.extend_from_slice(&[0; 10]);
                }
                std::fs::write(&path, bytes).unwrap();
                let mut reader = WalReader::new(&path).unwrap();
                assert!(reader.read_record().is_err());
                assert!(
                    !reader.last_error_is_truncation(),
                    "adjustment {adjustment}, padded {padded}"
                );
            }
        }
    }

    #[test]
    fn enlarged_payload_preserves_later_fragments() {
        for adjustment in [-1isize, 0, 17] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("length.wal");
            let mut writer = WalWriter::new(&path).unwrap();
            writer.add_record(b"first").unwrap();
            writer.add_record(b"middle").unwrap();
            writer.add_record(b"last\0\0").unwrap();
            writer.sync().unwrap();
            drop(writer);
            let mut bytes = std::fs::read(&path).unwrap();
            let middle = HEADER_SIZE + b"first".len();
            let enlarged = (bytes.len() - middle - HEADER_SIZE)
                .checked_add_signed(adjustment)
                .unwrap();
            bytes[middle + 4..middle + 6].copy_from_slice(&(enlarged as u16).to_le_bytes());
            std::fs::write(&path, bytes).unwrap();

            let mut reader = WalReader::new(&path).unwrap();
            assert_eq!(reader.read_record().unwrap().unwrap(), b"first");
            assert!(reader.read_record().is_err());
            assert!(
                !reader.last_error_is_truncation(),
                "adjustment {adjustment}"
            );
        }
    }

    #[test]
    fn test_empty_wal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty.wal");

        // Create empty file
        {
            let _writer = WalWriter::new(&path).unwrap();
        }

        let mut reader = WalReader::new(&path).unwrap();
        assert!(reader.read_record().unwrap().is_none());
    }

    #[test]
    fn test_checksum_verification() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("corrupt.wal");

        {
            let mut writer = WalWriter::new(&path).unwrap();
            writer.add_record(b"test data").unwrap();
            writer.sync().unwrap();
        }

        // Corrupt the data portion (after the 7-byte header)
        {
            use std::io::Write;
            let mut file = OpenOptions::new().write(true).open(&path).unwrap();
            file.seek(SeekFrom::Start(HEADER_SIZE as u64)).unwrap();
            file.write_all(b"CORRUPTED").unwrap();
        }

        let mut reader = WalReader::new(&path).unwrap();
        let result = reader.read_record();
        assert!(result.is_err());
    }

    #[test]
    fn test_block_trailer_truncation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trailer.wal");

        // First record ends 6 bytes before the block boundary (< HEADER_SIZE),
        // so the writer emits 6 bytes of trailer padding before record two.
        let trailer_len = 6u64;
        let payload = vec![0x42_u8; BLOCK_SIZE - HEADER_SIZE - trailer_len as usize];
        {
            let mut writer = WalWriter::new(&path).unwrap();
            writer.add_record(&payload).unwrap();
            writer.add_record(b"next_block").unwrap();
            writer.sync().unwrap();
        }
        let trailer_start = (BLOCK_SIZE as u64) - trailer_len;

        // Truncated mid-trailer: committed records in the next block were
        // lost, so this must surface as corruption, not clean EOF.
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(trailer_start + 3).unwrap();
        drop(file);
        let mut reader = WalReader::new(&path).unwrap();
        assert_eq!(reader.read_record().unwrap().unwrap(), payload);
        assert!(reader.read_record().is_err());

        // Truncated exactly at the trailer start: a legitimate end of file
        // (the writer only pads when it is about to append another record).
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(trailer_start).unwrap();
        drop(file);
        let mut reader = WalReader::new(&path).unwrap();
        assert_eq!(reader.read_record().unwrap().unwrap(), payload);
        assert!(reader.read_record().unwrap().is_none());
    }

    #[test]
    fn test_enlarged_length_through_later_records_is_not_truncation() {
        // Three same-block records. Inflating the middle length through the
        // third consumes later payload bytes before the checksum fails; that
        // must be semantic corruption, not a torn-tail candidate.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("enlarged_len.wal");
        {
            let mut writer = WalWriter::new(&path).unwrap();
            writer.add_record(b"rec-a").unwrap();
            writer.add_record(b"rec-b").unwrap();
            writer.add_record(b"rec-c").unwrap();
            writer.sync().unwrap();
        }

        let mut bytes = std::fs::read(&path).unwrap();
        let physical_len = |offset: usize| {
            HEADER_SIZE + u16::from_le_bytes([bytes[offset + 4], bytes[offset + 5]]) as usize
        };
        let a_len = physical_len(0);
        let b_off = a_len;
        let b_len = physical_len(b_off);
        let c_off = b_off + b_len;
        let c_len = physical_len(c_off);
        assert!(
            c_off + c_len <= bytes.len(),
            "expected three complete same-block records"
        );

        // Length of B is enlarged so the declared payload covers through C.
        let enlarged = (c_off + c_len - b_off - HEADER_SIZE) as u16;
        bytes[b_off + 4..b_off + 6].copy_from_slice(&enlarged.to_le_bytes());
        std::fs::write(&path, &bytes).unwrap();

        let mut reader = WalReader::new(&path).unwrap();
        assert_eq!(reader.read_record().unwrap().unwrap(), b"rec-a");
        let err = reader.read_record().unwrap_err();
        assert!(
            err.to_string().contains("checksum mismatch"),
            "enlarged length should fail at checksum, got: {err}"
        );
        assert!(
            !reader.last_error_is_truncation(),
            "checksum after full untrusted-length read must not be a torn tail"
        );
        // With the pre-fix policy, rest_is_zero_padding alone would return
        // true (EOF after swallowing C) and hide the third record.
        assert!(reader.rest_is_zero_padding().unwrap());
    }

    /// Regression: a crash mid-append can leave a record whose header and
    /// leading payload bytes landed while the tail was zero-extended by the
    /// filesystem. The declared length is still valid and the type byte is
    /// still valid, so the failure surfaces at the checksum — but it is a
    /// genuine torn active tail and recovery must be allowed to truncate it.
    /// Classifying every post-payload checksum failure as semantic corruption
    /// made such a WAL unopenable, so a normal crash could refuse to reopen.
    #[test]
    fn test_zero_extended_payload_tail_is_truncation_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("zero_extended_tail.wal");
        {
            let mut writer = WalWriter::new(&path).unwrap();
            writer.add_record(b"complete-one").unwrap();
            writer.add_record(b"second-record-payload").unwrap();
            writer.sync().unwrap();
        }

        // Zero the tail of the second record's payload, leaving its header and
        // the payload's first bytes intact — the filesystem zero-extension a
        // crash mid-append produces.
        let mut bytes = std::fs::read(&path).unwrap();
        let first_len = HEADER_SIZE + u16::from_le_bytes([bytes[4], bytes[5]]) as usize;
        let second_payload_start = first_len + HEADER_SIZE;
        for b in bytes[second_payload_start + 4..].iter_mut() {
            *b = 0;
        }
        std::fs::write(&path, &bytes).unwrap();

        let mut reader = WalReader::new(&path).unwrap();
        assert_eq!(reader.read_record().unwrap().unwrap(), b"complete-one");
        let err = reader.read_record().unwrap_err();
        assert!(err.to_string().contains("checksum mismatch"), "got {err}");
        assert!(
            reader.last_error_is_truncation(),
            "a zero-extended payload tail must stay a torn-tail candidate"
        );
        assert!(reader.rest_is_zero_padding().unwrap());
    }

    #[test]
    fn test_truncated_payload_is_truncation_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("torn_payload.wal");
        {
            let mut writer = WalWriter::new(&path).unwrap();
            writer.add_record(b"complete").unwrap();
            writer.add_record(b"will-be-torn").unwrap();
            writer.sync().unwrap();
        }
        let len = std::fs::metadata(&path).unwrap().len();
        assert!(len > 4);
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(len - 4).unwrap();
        drop(file);

        let mut reader = WalReader::new(&path).unwrap();
        assert_eq!(reader.read_record().unwrap().unwrap(), b"complete");
        assert!(reader.read_record().is_err());
        assert!(reader.last_error_is_truncation());
        assert!(reader.rest_is_zero_padding().unwrap());
    }

    #[test]
    fn test_zero_extended_partial_header_is_truncation_candidate() {
        // Crash mid-header: checksum bytes landed, length and type were
        // zero-extended. Recovery must treat that as a torn active tail.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("partial_header.wal");
        {
            let mut writer = WalWriter::new(&path).unwrap();
            writer.add_record(b"complete-one").unwrap();
            writer.sync().unwrap();
        }
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.extend_from_slice(&[0x11, 0x22, 0x33, 0x44, 0x00, 0x00, 0x00]);
        std::fs::write(&path, &bytes).unwrap();

        let mut reader = WalReader::new(&path).unwrap();
        assert_eq!(reader.read_record().unwrap().unwrap(), b"complete-one");
        let err = reader.read_record().unwrap_err();
        assert!(
            reader.last_error_is_truncation(),
            "zero-extended partial header must be a torn-tail candidate, got {err}"
        );
        assert!(reader.rest_is_zero_padding().unwrap());
    }

    #[test]
    fn test_zero_type_hiding_later_record_is_not_a_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("zero_then_record.wal");
        {
            let mut writer = WalWriter::new(&path).unwrap();
            writer.add_record(b"complete-one").unwrap();
            writer.add_record(b"still-here").unwrap();
            writer.sync().unwrap();
        }
        let bytes = std::fs::read(&path).unwrap();
        let first_len = HEADER_SIZE + u16::from_le_bytes([bytes[4], bytes[5]]) as usize;
        let mut injected = bytes[..first_len].to_vec();
        injected.extend_from_slice(&[0x11, 0x22, 0x33, 0x44, 0x00, 0x00, 0x00]);
        injected.extend_from_slice(&bytes[first_len..]);
        std::fs::write(&path, injected).unwrap();

        let mut reader = WalReader::new(&path).unwrap();
        assert_eq!(reader.read_record().unwrap().unwrap(), b"complete-one");
        let err = reader.read_record().unwrap_err();
        let recoverable =
            reader.last_error_is_truncation() && reader.rest_is_zero_padding().unwrap();
        assert!(
            !recoverable,
            "a zero type in front of a later record must not be a recoverable torn tail, got {err}"
        );
    }

    /// Regression: a complete fragment with an all-zero payload whose type
    /// byte changed to 0 was taken for a torn header, so recovery dropped a
    /// synced record. Its checksum still verifies under the real type.
    #[test]
    fn test_zero_type_with_zero_payload_and_valid_checksum_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("zero_payload.wal");
        let payload = vec![0u8; BLOCK_SIZE + 100];
        {
            let mut writer = WalWriter::new(&path).unwrap();
            writer.add_record(&payload).unwrap();
            writer.sync().unwrap();
        }
        let mut bytes = std::fs::read(&path).unwrap();
        let last = BLOCK_SIZE;
        assert_eq!(bytes[last + 6], RecordType::Last as u8);
        bytes[last + 6] = 0;
        std::fs::write(&path, &bytes).unwrap();

        let mut reader = WalReader::new(&path).unwrap();
        let err = reader.read_record().unwrap_err();
        assert!(
            !reader.last_error_is_truncation(),
            "a type-0 fragment whose checksum verifies must fail closed, got {err}"
        );
    }

    #[test]
    fn test_zero_type_with_nonzero_payload_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("flipped_type.wal");
        {
            let mut writer = WalWriter::new(&path).unwrap();
            writer.add_record(b"complete-one").unwrap();
            writer.add_record(b"committed").unwrap();
            writer.sync().unwrap();
        }
        let mut bytes = std::fs::read(&path).unwrap();
        let first_len = HEADER_SIZE + u16::from_le_bytes([bytes[4], bytes[5]]) as usize;
        bytes[first_len + 6] = 0;
        std::fs::write(&path, &bytes).unwrap();

        let mut reader = WalReader::new(&path).unwrap();
        assert_eq!(reader.read_record().unwrap().unwrap(), b"complete-one");
        let err = reader.read_record().unwrap_err();
        assert!(
            !reader.last_error_is_truncation(),
            "a type-0 record with a non-zero payload must fail closed, got {err}"
        );
    }

    #[test]
    fn block_trailer_full_padding_eof_and_nonzero_bytes_fail_appropriately() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trailer_boundary.wal");
        let trailer_len = 6usize;
        let payload = vec![0x42_u8; BLOCK_SIZE - HEADER_SIZE - trailer_len];
        {
            let mut writer = WalWriter::new(&path).unwrap();
            writer.add_record(&payload).unwrap();
            writer.add_record(b"committed_in_block_1").unwrap();
            writer.sync().unwrap();
        }
        let full_bytes = std::fs::read(&path).unwrap();

        // 1. Non-zero byte inside a full trailer before block 1 is corruption, not skipped padding.
        let trailer_start = BLOCK_SIZE - trailer_len;
        let mut damaged_full = full_bytes.clone();
        damaged_full[trailer_start + 2] = 0xFF;
        std::fs::write(&path, &damaged_full).unwrap();
        let mut reader = WalReader::new(&path).unwrap();
        assert_eq!(reader.read_record().unwrap().unwrap(), payload);
        assert!(reader.read_record().is_err());
        assert!(
            !reader.last_error_is_truncation(),
            "non-zero bytes in a full block trailer must fail closed"
        );

        // 2. Truncated at exact BLOCK_SIZE (after all 6 trailer zero bytes, losing block 1):
        // must surface as a truncation error (so non-tail WALs reject it), NOT clean Ok(None).
        std::fs::write(&path, &full_bytes[..BLOCK_SIZE]).unwrap();
        let mut reader = WalReader::new(&path).unwrap();
        assert_eq!(reader.read_record().unwrap().unwrap(), payload);
        assert!(
            reader.read_record().is_err(),
            "EOF right after non-empty block trailer lost next block and must not be clean EOF"
        );
        assert!(reader.last_error_is_truncation());

        // 3. Non-zero bytes in a partial trailer must fail as non-truncation corruption
        // (must not be hidden from rest_is_zero_padding()).
        let mut damaged_partial = full_bytes[..trailer_start + 3].to_vec();
        damaged_partial[trailer_start + 2] = 0xFF;
        std::fs::write(&path, &damaged_partial).unwrap();
        let mut reader = WalReader::new(&path).unwrap();
        assert_eq!(reader.read_record().unwrap().unwrap(), payload);
        assert!(reader.read_record().is_err());
        assert!(
            !reader.last_error_is_truncation(),
            "non-zero bytes in partial block trailer must not be treated as a zero-padded torn tail"
        );
    }
}
