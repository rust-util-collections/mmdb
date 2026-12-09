//! Publish a new local store only after its directory entries are durable.

use std::{
    fs::{self, File},
    io,
    path::Path,
};

/// Reject a store path that resolves to neither a regular file nor a
/// directory before it is opened for recovery or serving.
///
/// A FIFO opened for reading blocks until a writer appears, and a character
/// device such as `/dev/null` reads as immediate EOF; neither is store state.
/// Directories pass through to each path's own open/read handling: reading
/// `CURRENT`, a MANIFEST, or an eligible WAL reports `EISDIR`; opening a
/// writable `LOCK` reports `EISDIR`; on `flock`-enabled targets a read-only
/// `LOCK` directory opens and takes a shared `flock` without reading bytes;
/// and a live SST size check
/// reports `Corruption: SST file too small` or its later read reports
/// `EISDIR`. A missing path keeps its original `NotFound` error. Metadata
/// failures retain their original I/O source so callers can report
/// `ELOOP`/`PermissionDenied` with the failing path.
pub(crate) fn verify_openable_store_path(path: &Path) -> io::Result<()> {
    let meta = fs::metadata(path)?;
    if meta.is_file() || meta.is_dir() {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!("store path {} is not a regular file", path.display()),
    ))
}

/// Return whether `dir` currently lists an entry whose exact directory-entry
/// spelling equals `expected_name`.
///
/// On case-insensitive filesystems, `OpenOptions::create_new` or `try_exists`
/// can collide with a differently-cased foreign entry such as `000003.WAL`.
/// Checking the exact directory spelling distinguishes those non-canonical
/// aliases from a true canonical store-file collision (`000003.wal`).
pub(crate) fn dir_has_exact_entry_name(dir: &Path, expected_name: &str) -> io::Result<bool> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_name().to_str() == Some(expected_name) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Called with an absolute path, before opening LOCK or publishing CURRENT.
/// Establish each link before creating children, including when creators race.
pub(super) fn create_durable(
    path: &Path,
    sync: impl Fn(&File) -> io::Result<()>,
) -> io::Result<()> {
    let mut missing = Vec::new();
    let mut existing = path;
    while !existing.try_exists()? {
        missing.push(existing);
        existing = existing.parent().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "store path has no existing ancestor",
            )
        })?;
    }

    // An interrupted mkdir can leave its last link visible but unconfirmed.
    // Earlier links were synced before descent. Resolve symlinks to confirm
    // the actual directory's link, including on a retry with an empty store.
    if let Some(parent) = fs::canonicalize(existing)?.parent() {
        match File::open(parent) {
            Ok(dir) => sync(&dir)?,
            // A caller can supply a directory under a search-only parent.
            // Its existing links must already be durable. For every new
            // link we open the parent for sync *before* attempting mkdir.
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {}
            Err(e) => return Err(e),
        }
    }

    for child in missing.into_iter().rev() {
        let parent = File::open(child.parent().expect("absolute non-root path"))?;
        match fs::create_dir(child) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && child.is_dir() => {}
            Err(e) => return Err(e),
        }
        sync(&parent)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[cfg(unix)]
    fn assert_directory(fd: &File, path: &Path) {
        use std::os::unix::fs::MetadataExt;
        let actual = fd.metadata().unwrap();
        let expected = fs::metadata(path).unwrap();
        assert_eq!(
            (actual.dev(), actual.ino()),
            (expected.dev(), expected.ino())
        );
    }

    #[test]
    fn retry_confirms_the_last_link_before_descending() {
        let temp = tempfile::tempdir().unwrap();
        let first = temp.path().join("one");
        let nested = first.join("two/store");
        let fail_after_first_mkdir = |fd: &File| {
            if first.exists() {
                #[cfg(unix)]
                assert_directory(fd, temp.path());
                Err(io::Error::other("directory sync failed"))
            } else {
                fd.sync_all()
            }
        };
        assert!(create_durable(&nested, fail_after_first_mkdir).is_err());
        assert!(first.is_dir());
        assert!(!first.join("two").exists());

        let calls = Cell::new(0);
        create_durable(&nested, |fd| {
            // The first retry sync is the parent of the visible 'one' entry.
            assert_eq!(first.join("two").exists(), calls.get() >= 1);
            assert_eq!(nested.exists(), calls.get() >= 2);
            #[cfg(unix)]
            assert_directory(fd, [temp.path(), &first, &first.join("two")][calls.get()]);
            calls.set(calls.get() + 1);
            fd.sync_all()
        })
        .unwrap();
        assert_eq!(calls.get(), 3);
        assert!(nested.is_dir());
    }

    #[test]
    fn confirms_a_directory_created_by_a_competing_opener() {
        let temp = tempfile::tempdir().unwrap();
        let store = temp.path().join("store");
        let calls = Cell::new(0);
        create_durable(&store, |fd| {
            if calls.get() == 0 {
                // Another creator wins mkdir after we discover the missing suffix.
                fs::create_dir(&store)?;
            } else {
                #[cfg(unix)]
                assert_directory(fd, temp.path());
            }
            calls.set(calls.get() + 1);
            fd.sync_all()
        })
        .unwrap();
        assert_eq!(calls.get(), 2);
    }
}
