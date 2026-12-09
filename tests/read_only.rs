use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    time::SystemTime,
};

#[cfg(target_os = "linux")]
use std::process::Command;

use mmdb::{DB, DbOptions, ErrorKind, WriteBatch};

#[derive(Debug, Eq, PartialEq)]
struct FileState {
    contents: Vec<u8>,
    len: u64,
    modified: SystemTime,
}

fn store_state(path: &Path) -> BTreeMap<String, FileState> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(path).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            let metadata = entry.metadata().unwrap();
            files.insert(
                entry.file_name().to_string_lossy().into_owned(),
                FileState {
                    contents: fs::read(entry.path()).unwrap(),
                    len: metadata.len(),
                    modified: metadata.modified().unwrap(),
                },
            );
        }
    }
    files
}

fn assert_read_only(err: mmdb::Error) {
    assert_eq!(err.kind(), ErrorKind::ReadOnly, "unexpected error: {err}");
}

#[cfg(unix)]
fn set_store_permissions(path: &Path, read_only: bool) {
    use std::os::unix::fs::PermissionsExt;

    for entry in fs::read_dir(path).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            fs::set_permissions(
                entry.path(),
                fs::Permissions::from_mode(if read_only { 0o444 } else { 0o644 }),
            )
            .unwrap();
        }
    }
    fs::set_permissions(
        path,
        fs::Permissions::from_mode(if read_only { 0o555 } else { 0o755 }),
    )
    .unwrap();
}

#[test]
fn read_only_replays_residual_wal_and_leaves_store_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();

    let db = DB::open(DbOptions::default(), path).unwrap();
    db.put(b"a", b"old-a").unwrap();
    db.put(b"b", b"old-b").unwrap();
    db.put(b"c", b"old-c").unwrap();
    db.flush().unwrap();
    db.put(b"a", b"new-a").unwrap();
    db.delete(b"b").unwrap();
    db.delete_range(b"c", b"d").unwrap();
    db.simulate_crash();

    let before = store_state(path);
    #[cfg(unix)]
    set_store_permissions(path, true);

    let db = DB::open_read_only(path).unwrap();
    assert_eq!(db.get(b"a").unwrap().as_deref(), Some(b"new-a".as_ref()));
    assert_eq!(db.get(b"b").unwrap(), None);
    assert_eq!(db.get(b"c").unwrap(), None);

    let mut batch = WriteBatch::new();
    batch.put(b"x", b"y");
    assert_read_only(db.put(b"x", b"y").unwrap_err());
    assert_read_only(db.delete(b"a").unwrap_err());
    assert_read_only(db.delete_range(b"a", b"z").unwrap_err());
    assert_read_only(db.write(batch).unwrap_err());
    assert_read_only(db.write(WriteBatch::new()).unwrap_err());
    assert_read_only(db.flush().unwrap_err());
    assert_read_only(db.sync_wal().unwrap_err());
    assert_read_only(db.compact().unwrap_err());
    assert_read_only(db.compact_range(None, None).unwrap_err());

    db.lazy_delete(b"a");
    db.lazy_delete_batch([b"a".as_slice(), b"b".as_slice()]);
    assert_eq!(db.dead_key_count(), 0);
    db.close().unwrap();
    drop(db);

    // Exercise the implicit Drop path separately while the recovered
    // memtable is still non-empty.
    let db = DB::open_read_only(path).unwrap();
    assert_eq!(db.get(b"a").unwrap().as_deref(), Some(b"new-a".as_ref()));
    drop(db);

    #[cfg(unix)]
    set_store_permissions(path, false);
    assert_eq!(store_state(path), before);
}

#[test]
fn read_only_requires_current_but_does_not_require_or_create_lock() {
    let empty = tempfile::tempdir().unwrap();
    let err = match DB::open_read_only(empty.path()) {
        Ok(_) => panic!("read-only open must reject a directory without CURRENT"),
        Err(err) => err,
    };
    assert_eq!(err.kind(), ErrorKind::InvalidArgument);
    assert!(store_state(empty.path()).is_empty());

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = DB::open(DbOptions::default(), path).unwrap();
    db.put(b"key", b"value").unwrap();
    db.close().unwrap();
    drop(db);

    fs::remove_file(path.join("LOCK")).unwrap();
    let before = store_state(path);
    let db = DB::open_read_only(path).unwrap();
    assert_eq!(db.get(b"key").unwrap().as_deref(), Some(b"value".as_ref()));
    drop(db);
    assert!(!path.join("LOCK").exists());
    assert_eq!(store_state(path), before);
}

#[test]
fn read_only_ignores_writer_only_open_options() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(DbOptions::default(), dir.path()).unwrap();
    db.close().unwrap();
    drop(db);

    let db = DB::open_read_only_with_options(
        DbOptions::default()
            .with_create_if_missing(true)
            .with_error_if_exists(true)
            .with_l0_slowdown_trigger(100)
            .with_l0_stop_trigger(1),
        dir.path(),
    )
    .unwrap();
    db.close().unwrap();
}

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
#[test]
fn directory_lock_reopen_does_not_see_stale_flock() {
    // close/fput can defer releasing a flock. A same-process reopen must not
    // observe EAGAIN after the previous handle has been dropped.
    for _ in 0..20 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = DB::open(DbOptions::default(), path).unwrap();
        db.put(b"k", b"v").unwrap();
        db.simulate_crash();
        let reader = DB::open_read_only(path).unwrap();
        assert_eq!(reader.get(b"k").unwrap().as_deref(), Some(b"v".as_slice()));
        drop(reader);

        let first = DB::open_read_only(path).unwrap();
        let second = DB::open_read_only(path).unwrap();
        drop(first);
        drop(second);
        let writer = DB::open(DbOptions::default().with_create_if_missing(false), path).unwrap();
        writer.close().unwrap();
    }
}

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
#[test]
fn read_only_handles_share_lock_and_exclude_writers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = DB::open(DbOptions::default(), path).unwrap();
    db.close().unwrap();
    drop(db);

    let first = DB::open_read_only(path).unwrap();
    let second = DB::open_read_only(path).unwrap();
    let writer = DB::open(DbOptions::default().with_create_if_missing(false), path);
    assert!(writer.is_err(), "LOCK_EX must conflict with shared readers");

    drop(first);
    drop(second);
    let writer = DB::open(DbOptions::default().with_create_if_missing(false), path).unwrap();
    let reader = DB::open_read_only(path);
    assert!(reader.is_err(), "LOCK_SH must conflict with a live writer");
    writer.close().unwrap();
}

const STORE_TRACE: &str = "trace=open,openat,creat,write,writev,pwrite64,pwritev,pwritev2,truncate,ftruncate,rename,renameat,renameat2,unlink,unlinkat,mkdir,mkdirat,rmdir,fsync,fdatasync";

fn descriptor_path(argument: &str) -> Option<PathBuf> {
    let (fd, rest) = argument.trim().split_once('<')?;
    if fd != "AT_FDCWD" && fd.parse::<i32>().is_err() {
        return None;
    }
    Some(PathBuf::from(decode_quoted(rest.split_once('>')?.0)))
}

/// Byte spans of top-level double-quoted arguments, from the opening quote to
/// one past the closing quote. An escaped quote (`\"`) stays inside its span.
/// A `-yy` descriptor annotation (`fd<pathname>`) is read as one unit, so a
/// quote or `) =` inside the annotated pathname is not mistaken for syntax.
fn quoted_spans(args: &str) -> Vec<(usize, usize)> {
    let bytes = args.as_bytes();
    let mut spans = Vec::new();
    let mut in_annotation = false;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'<' if !in_annotation => {
                in_annotation = true;
                i += 1;
            }
            b'>' if in_annotation => {
                in_annotation = false;
                i += 1;
            }
            _ if in_annotation => i += 1,
            b'"' => {
                let start = i;
                i += 1;
                while i < bytes.len() {
                    match bytes[i] {
                        b'\\' => i = (i + 2).min(bytes.len()),
                        b'"' => {
                            i += 1;
                            break;
                        }
                        _ => i += 1,
                    }
                }
                spans.push((start, i));
            }
            _ => i += 1,
        }
    }
    spans
}

/// Decode the C-style escapes strace uses inside a quoted syscall argument.
fn decode_quoted(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'\\' || i + 1 == bytes.len() {
            out.push(bytes[i]);
            i += 1;
            continue;
        }
        let escaped = bytes[i + 1];
        match escaped {
            b'n' => {
                out.push(b'\n');
                i += 2;
            }
            b'r' => {
                out.push(b'\r');
                i += 2;
            }
            b't' => {
                out.push(b'\t');
                i += 2;
            }
            b'a' => {
                out.push(0x07);
                i += 2;
            }
            b'b' => {
                out.push(0x08);
                i += 2;
            }
            b'f' => {
                out.push(0x0c);
                i += 2;
            }
            b'v' => {
                out.push(0x0b);
                i += 2;
            }
            b'0'..=b'7' => {
                let mut value = u16::from(escaped - b'0');
                let mut end = i + 2;
                while end < bytes.len() && end < i + 4 && (b'0'..=b'7').contains(&bytes[end]) {
                    value = value * 8 + u16::from(bytes[end] - b'0');
                    end += 1;
                }
                out.push(value as u8);
                i = end;
            }
            b'x' if i + 3 < bytes.len() => {
                let hex = |byte: u8| char::from(byte).to_digit(16);
                match (hex(bytes[i + 2]), hex(bytes[i + 3])) {
                    (Some(high), Some(low)) => {
                        out.push((high * 16 + low) as u8);
                        i += 4;
                    }
                    _ => {
                        out.push(escaped);
                        i += 2;
                    }
                }
            }
            other => {
                out.push(other);
                i += 2;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Each quoted argument with the text preceding its opening quote, so `*at`
/// calls can resolve a relative pathname against their directory descriptor.
fn quoted_arguments(args: &str) -> Vec<(&str, String)> {
    let mut prev_end = 0;
    quoted_spans(args)
        .into_iter()
        .map(|(start, end)| {
            let close = if end > start + 1 && args.as_bytes()[end - 1] == b'"' {
                end - 1
            } else {
                end
            };
            // Only the text between the previous argument and this opening
            // quote describes this argument's own directory descriptor.
            let before = &args[prev_end..start];
            prev_end = end;
            (before, decode_quoted(&args[start + 1..close]))
        })
        .collect()
}

/// Index one past the last top-level quoted argument, i.e. where trailing open
/// flags begin. A filename may contain flag names, so flags are never scanned
/// inside quotes.
fn after_last_quoted(args: &str) -> usize {
    quoted_spans(args).last().map_or(0, |&(_, end)| end)
}

/// Drop strace's `) = ...` result suffix, which may otherwise appear inside a
/// quoted pathname. strace column-aligns the result, so the `)` and `=` may be
/// separated by any amount of whitespace.
fn syscall_args(args: &str) -> &str {
    let bytes = args.as_bytes();
    let mut quoted = false;
    let mut in_annotation = false;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' if quoted => i = (i + 2).min(bytes.len()),
            b'"' if !in_annotation => {
                quoted = !quoted;
                i += 1;
            }
            b'<' if !quoted && !in_annotation => {
                in_annotation = true;
                i += 1;
            }
            b'>' if in_annotation => {
                in_annotation = false;
                i += 1;
            }
            b')' if !quoted && !in_annotation => {
                let mut end = i + 1;
                while end < bytes.len() && bytes[end].is_ascii_whitespace() {
                    end += 1;
                }
                if end < bytes.len() && bytes[end] == b'=' {
                    return &args[..i];
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    args
}

fn args_touch_store(args: &str, store: &str) -> bool {
    // For *at calls, resolve each relative pathname against its annotated
    // directory descriptor. An absolute pathname ignores that descriptor.
    for (before, name) in quoted_arguments(args) {
        let path = Path::new(&name);
        if path.starts_with(store)
            || (path.is_relative()
                && descriptor_path(before.trim().trim_matches(','))
                    .is_some_and(|dir| dir.join(path).starts_with(store)))
        {
            return true;
        }
    }
    false
}

fn open_has_write_intent(args: &str) -> bool {
    // Flags follow the final quoted pathname.
    let flags = &args[after_last_quoted(args)..];
    ["O_WRONLY", "O_RDWR", "O_CREAT", "O_TRUNC", "O_APPEND"]
        .iter()
        .any(|flag| flags.contains(flag))
}

fn store_mutating_syscall(line: &str, store: &str) -> bool {
    let Some((prefix, args)) = line.split_once('(') else {
        return false;
    };
    let syscall = prefix.split_whitespace().last().unwrap_or("");
    let args = syscall_args(args);
    match syscall {
        "write" | "writev" | "pwrite64" | "pwritev" | "pwritev2" | "ftruncate" | "fsync"
        | "fdatasync" => return descriptor_path(args).is_some_and(|path| path.starts_with(store)),
        "open" | "openat" => {
            if !open_has_write_intent(args) {
                return false;
            }
        }
        "creat" | "truncate" | "rename" | "renameat" | "renameat2" | "unlink" | "unlinkat"
        | "mkdir" | "mkdirat" | "rmdir" => {}
        _ => return false,
    }
    args_touch_store(args, store)
}

fn store_read_only_open(line: &str, store: &str) -> bool {
    let Some((prefix, args)) = line.split_once('(') else {
        return false;
    };
    let syscall = prefix.split_whitespace().last().unwrap_or("");
    if !matches!(syscall, "open" | "openat") {
        return false;
    }
    let args = syscall_args(args);
    !open_has_write_intent(args) && args_touch_store(args, store)
}

#[test]
fn read_only_trace_rejects_descriptor_write_intent() {
    let store = "/tmp/mmdb-store";
    for line in [
        r#"123 write(3</tmp/mmdb-store/000001.wal>, "x", 1) = -1 EBADF (Bad file descriptor)"#,
        r#"123 pwrite64(3</tmp/mmdb-store/000001.sst>, "x", 1, 0) = -1 EBADF (Bad file descriptor)"#,
        r#"123 writev(3</tmp/mmdb-store/000001.wal>, [{iov_base="x", iov_len=1}], 1) = -1 EBADF"#,
        r#"123 openat(3</tmp/mmdb-store>, "LOCK", O_RDWR) = -1 EACCES"#,
        r#"123 rename("/tmp/scratch/new", "/tmp/mmdb-store/CURRENT") = -1 EACCES"#,
        r#"123 openat(AT_FDCWD, "/tmp/mmdb-store/LOCK", O_WRONLY) = -1 EACCES (Permission denied)"#,
        "123 fsync(3</tmp/mmdb-store/000001.wal>) = 0",
    ] {
        let syscall = line
            .split_once('(')
            .unwrap()
            .0
            .split_whitespace()
            .last()
            .unwrap();
        assert!(
            STORE_TRACE
                .trim_start_matches("trace=")
                .split(',')
                .any(|s| s == syscall)
        );
        assert!(
            store_mutating_syscall(line, store),
            "missed write intent: {line}"
        );
    }
    for line in [
        r#"123 openat(AT_FDCWD, "/tmp/mmdb-store/LOCK", O_RDONLY) = 3</tmp/mmdb-store/LOCK>"#,
        r#"123 write(1<pipe:[123]>, "/tmp/mmdb-store", 15) = 15"#,
        r#"123 write(2</dev/pts/0>, "probe passed", 12) = 12"#,
        r#"123 write(3</tmp/mmdb-store-other/log>, "x", 1) = 1"#,
        "123 fsync(3</tmp/mmdb-store-other/log>) = 0",
        "123 fdatasync(3</tmp/unrelated>) = 0",
        "123 ftruncate(3</tmp/unrelated>, 0) = 0",
        r#"123 openat(AT_FDCWD, "/tmp/mmdb-store-other/LOCK", O_RDWR) = 3</tmp/mmdb-store-other/LOCK>"#,
        r#"123 openat(3</tmp/mmdb-store>, "/tmp/unrelated", O_RDWR) = -1 EACCES"#,
    ] {
        assert!(
            !store_mutating_syscall(line, store),
            "unrelated syscall: {line}"
        );
    }
    assert!(store_read_only_open(
        r#"123 openat(AT_FDCWD, "/tmp/mmdb-store/LOCK", O_RDONLY) = 3</tmp/mmdb-store/LOCK>"#,
        store,
    ));
    assert!(store_read_only_open(
        r#"123 openat(3</tmp/mmdb-store>, "CURRENT", O_RDONLY|O_CLOEXEC) = 4</tmp/mmdb-store/CURRENT>"#,
        store,
    ));
    assert!(!store_read_only_open(
        r#"123 openat(AT_FDCWD, "/tmp/mmdb-store/LOCK", O_RDWR) = -1 EACCES"#,
        store,
    ));
    assert!(!store_read_only_open(
        r#"123 openat(AT_FDCWD, "/tmp/mmdb-store-other/LOCK", O_RDONLY) = 3</tmp/mmdb-store-other/LOCK>"#,
        store,
    ));
}

#[test]
fn trace_parser_handles_escaped_quotes_and_result_delimiters_in_pathnames() {
    // The real pathname contains both an escaped quote and the text `) =`,
    // which strace prints literally inside the quoted argument.
    let store = "/tmp/mmdb-\"quoted) = store";
    let traced = "/tmp/mmdb-\\\"quoted) = store";

    // Write intent: the escaped quote must not split the argument and the
    // result delimiter inside the pathname must not truncate the open flags.
    let write_line = format!(
        "123 openat(AT_FDCWD, \"{traced}/LOCK\", O_WRONLY|O_CREAT) = -1 EACCES (Permission denied)"
    );
    assert!(
        store_mutating_syscall(&write_line, store),
        "missed write intent for an escaped pathname: {write_line}"
    );
    assert!(!store_read_only_open(&write_line, store));

    // Read-only open: the same pathname must still be recognized.
    let read_line = format!(
        "123 openat(AT_FDCWD, \"{traced}/CURRENT\", O_RDONLY|O_CLOEXEC) = 4<{traced}/CURRENT>"
    );
    assert!(
        store_read_only_open(&read_line, store),
        "missed read-only open for an escaped pathname: {read_line}"
    );
    assert!(!store_mutating_syscall(&read_line, store));

    // A filename containing flag names is not write intent on its own.
    let flag_name_line = format!("123 openat(AT_FDCWD, \"{traced}/O_WRONLY) = x\", O_RDONLY) = 3");
    assert!(!store_mutating_syscall(&flag_name_line, store));
    assert!(store_read_only_open(&flag_name_line, store));

    // The same pathname also appears inside `-yy` descriptor annotations.
    // `) =` and escaped quotes there must not truncate the arguments or be
    // mistaken for the result delimiter.
    let annotated_write = format!("123 fsync(3<{traced}/000001.wal>) = 0");
    assert!(
        store_mutating_syscall(&annotated_write, store),
        "missed annotated write: {annotated_write}"
    );
    let annotated_open = format!(r#"123 openat(3<{traced}>, "LOCK", O_RDWR) = -1 EACCES"#);
    assert!(
        store_mutating_syscall(&annotated_open, store),
        "missed annotated open: {annotated_open}"
    );
    assert!(!store_read_only_open(&annotated_open, store));
    let annotated_read =
        format!(r#"123 openat(4<{traced}>, "CURRENT", O_RDONLY|O_CLOEXEC) = 5<{traced}/CURRENT>"#);
    assert!(
        store_read_only_open(&annotated_read, store),
        "missed annotated read-only open: {annotated_read}"
    );
    assert!(!store_mutating_syscall(&annotated_read, store));

    // `\f` is a form feed, not the letter `f`.
    let form_feed_store = "/tmp/mmdb-\x0cb";
    let form_feed_line = r#"123 openat(4</tmp/mmdb-\fb>, "LOCK", O_RDONLY) = 3"#;
    assert!(
        store_read_only_open(form_feed_line, form_feed_store),
        "form feed in an annotated pathname must decode"
    );
}

#[test]
fn trace_parser_handles_column_aligned_result_delimiter() {
    let store = "/tmp/mmdb-store";
    // strace column-aligns `= result`, so the `)` and `=` are not adjacent.
    // The result annotation repeats a flag-looking name; it must not leak into
    // the flag scan once the delimiter is found.
    let read_line = r#"123 open("/tmp/mmdb-store/O_TRUNC/x", O_RDONLY)            = 3</tmp/mmdb-store/O_TRUNC/x>"#;
    assert!(
        !store_mutating_syscall(read_line, store),
        "an aligned result annotation must not look like write intent: {read_line}"
    );
    assert!(store_read_only_open(read_line, store));

    let write_line = r#"123 open("/tmp/mmdb-store/O_TRUNC/x", O_WRONLY|O_CREAT)            = 3</tmp/mmdb-store/O_TRUNC/x>"#;
    assert!(
        store_mutating_syscall(write_line, store),
        "write intent must survive an aligned result delimiter: {write_line}"
    );
    assert!(!store_read_only_open(write_line, store));
}

#[test]
fn trace_parser_resolves_each_at_argument_against_its_own_descriptor() {
    let store = "/tmp/mmdb-store";
    // Each relative pathname uses the descriptor immediately preceding it,
    // never an earlier argument's descriptor.
    assert!(store_mutating_syscall(
        r#"123 renameat(3</tmp/scratch>, "new", 4</tmp/mmdb-store>, "CURRENT") = -1 EACCES"#,
        store,
    ));
    assert!(store_mutating_syscall(
        r#"123 renameat(AT_FDCWD, "/tmp/scratch/new", 4</tmp/mmdb-store>, "CURRENT") = -1 EACCES"#,
        store,
    ));
    assert!(store_mutating_syscall(
        r#"123 renameat(3</tmp/mmdb-store>, "CURRENT", 4</tmp/scratch>, "b") = 0"#,
        store,
    ));
    assert!(!store_mutating_syscall(
        r#"123 renameat(3</tmp/scratch>, "b", 4</tmp/unrelated>, "CURRENT") = 0"#,
        store,
    ));
    assert!(store_read_only_open(
        r#"123 openat(4</tmp/mmdb-store>, "CURRENT", O_RDONLY) = 5</tmp/mmdb-store/CURRENT>"#,
        store,
    ));
}

#[cfg(target_os = "linux")]
#[test]
fn read_only_uses_no_store_mutating_syscalls() {
    if Command::new("strace").arg("--version").output().is_err() {
        // The trace is the only check that no write-intent syscall reaches a
        // read-only store. A silent skip in CI would remove that coverage.
        assert!(
            std::env::var_os("CI").is_none(),
            "strace is required for the read-only syscall acceptance test in CI"
        );
        eprintln!("skipping syscall acceptance test: strace is unavailable");
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    // Canonicalize the store root so strace -yy descriptor annotations and
    // DB::open_read_only's canonicalized paths always match `store`, even when
    // TMPDIR traverses a symlink.
    let root = fs::canonicalize(dir.path()).unwrap();
    let path = root.join("current");
    let corrupt_path = root.join("corrupt");
    fs::create_dir(&corrupt_path).unwrap();
    fs::write(corrupt_path.join("CURRENT"), b"MANIFEST-000001\n").unwrap();
    fs::write(corrupt_path.join("MANIFEST-000001"), []).unwrap();
    let db = DB::open(DbOptions::default(), &path).unwrap();
    db.put(b"probe", b"value").unwrap();
    db.simulate_crash();

    let trace_file = tempfile::NamedTempFile::new().unwrap();
    let output = Command::new("strace")
        .args(["-f", "-yy", "-e", STORE_TRACE, "-o"])
        .arg(trace_file.path())
        .arg(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "read_only_syscall_probe_child",
            "--ignored",
            "--nocapture",
        ])
        .env("MMDB_READ_ONLY_PROBE_PATH", &path)
        .env("MMDB_READ_ONLY_CORRUPT_PATH", corrupt_path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "straced read-only probe failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let trace = fs::read_to_string(trace_file.path()).unwrap();
    let store = root.to_string_lossy();
    let mut observed_store_open = false;
    for line in trace.lines() {
        assert!(
            !store_mutating_syscall(line, &store),
            "read-only probe issued a mutating syscall: {line}"
        );
        observed_store_open |= store_read_only_open(line, &store);
    }
    assert!(
        observed_store_open,
        "strace output recorded no read-only open under {store}"
    );
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "helper executed under strace by read_only_uses_no_store_mutating_syscalls"]
fn read_only_syscall_probe_child() {
    let path = std::env::var_os("MMDB_READ_ONLY_PROBE_PATH")
        .expect("MMDB_READ_ONLY_PROBE_PATH must be set by the parent test");
    let db = DB::open_read_only(path).unwrap();
    assert_eq!(
        db.get(b"probe").unwrap().as_deref(),
        Some(b"value".as_ref())
    );
    assert!(db.contains_key(b"probe").unwrap());
    assert_eq!(db.sync_wal().unwrap_err().kind(), ErrorKind::ReadOnly);
    let corrupt = std::env::var_os("MMDB_READ_ONLY_CORRUPT_PATH").unwrap();
    assert_eq!(
        DB::open_read_only(corrupt).err().unwrap().kind(),
        ErrorKind::Corruption
    );
    drop(db);
}
