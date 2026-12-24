//! `fs.read`, `fs.list`, `fs.stat` and `fs.write` over the manifest's roots.
//!
//! Scope: a path is resolved with `realpath` (for a path that does not
//! exist, its parent is resolved and the last component kept) and must lie
//! under one of the roots of the call's kind, each resolved the same way.
//! Resolution follows every symlink and removes every `..`, so an escape
//! through either lands outside the roots and is refused.
//!
//! The race: the path is resolved first and opened after, and someone who
//! can write inside a root could swap a component for a symlink between the
//! two. Two things close it where macOS allows:
//! - the last component is opened with `O_NOFOLLOW`, so a symlink swapped
//!   in there fails the open instead of being followed;
//! - after the open, the kernel is asked where the opened file or directory
//!   really is (`F_GETPATH`), and that path must still lie under a root. A
//!   directory higher up swapped for a symlink is caught here, because the
//!   opened file's real path then lies outside.
//!
//! `fs.stat` and `fs.write` open the parent directory and act relative to
//! that verified descriptor (`fstatat`, `openat`, `renameat`), so the name
//! they act on is in the directory that was checked. What this cannot
//! close: a file hard-linked into a root from outside is inside the root
//! by every path the kernel reports, so it is read like any other; and a
//! swap that happens after the open changes nothing for this call, which
//! already holds the checked file.

#[cfg(unix)]
use std::ffi::CString;
use std::ffi::{OsStr, OsString};
#[cfg(unix)]
use std::fs::File;
#[cfg(all(unix, not(target_os = "linux")))]
use std::fs::OpenOptions;
#[cfg(unix)]
use std::io::{Read, Write};
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
#[cfg(all(unix, not(target_os = "linux")))]
use std::os::unix::fs::OpenOptionsExt;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(unix)]
use std::path::Component;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{Value, json};

#[cfg(unix)]
use super::expand_home;
use super::limit::{HELPERS, Place, Step, short_limit};
use super::{Denial, codes};

#[cfg(target_os = "linux")]
pub use linux::{
    KernelCapability, ResolvedPath, Target, open_checked, open_checked_with_capability, resolve,
    stat,
};

pub mod windows;
#[cfg(windows)]
use windows::remove_temp_step;
#[cfg(windows)]
pub use windows::{
    Target, list, open_checked, read, remove_legacy_temps, resolve, stat, write_step,
};

/// `fs.read`'s default cap.
pub const DEFAULT_READ_BYTES: u64 = super::MAX_TEXT_RESULT_BYTES as u64;
/// The largest cap `fs.read` accepts.
pub const MAX_READ_BYTES: u64 = DEFAULT_READ_BYTES;
/// The largest text `fs.write` writes.
pub const MAX_WRITE_BYTES: usize = 1024 * 1024;
/// The most entries `fs.list` returns.
pub const MAX_LIST_ENTRIES: usize = 1000;
/// The longest path accepted.
pub const MAX_PATH_BYTES: usize = 4096;

/// What a path is resolved for. A write's last component is never
/// followed: the file is replaced, so its parent is what must be in scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Purpose {
    Read,
    Write,
}

/// Where a path resolved to.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg(all(unix, not(target_os = "linux")))]
pub enum Target {
    /// It exists; this is its real path.
    Existing(PathBuf),
    /// It does not exist (or, for a write, is about to be replaced): the
    /// real path of its parent, and its last component.
    Entry { parent: PathBuf, name: OsString },
}

/// The roots, each resolved to its real path. A root that does not exist
/// now grants nothing.
#[cfg(all(unix, not(target_os = "linux")))]
fn real_roots(roots: &[String]) -> Vec<PathBuf> {
    roots
        .iter()
        .filter_map(|r| expand_home(r))
        .filter_map(|r| std::fs::canonicalize(r).ok())
        .collect()
}

/// Whether `path` lies under one of `roots` (component by component, so
/// `/a/bc` is not under `/a/b`).
pub fn inside(path: &Path, roots: &[PathBuf]) -> bool {
    roots.iter().any(|root| path.starts_with(root))
}

fn outside(_path: &Path) -> Denial {
    Denial::denied("path is outside the manifest's roots or missing")
}

fn io_denial(path: &Path, e: &std::io::Error) -> Denial {
    match e.kind() {
        std::io::ErrorKind::NotFound => Denial::new(
            codes::NOT_FOUND,
            format!("{} does not exist", path.display()),
        ),
        _ => Denial::new(codes::IO, format!("{}: {e}", path.display())),
    }
}

/// The script's path as an absolute path, with `~` expanded.
#[cfg(unix)]
fn absolute(path: &str) -> Result<PathBuf, Denial> {
    if path.len() > MAX_PATH_BYTES || path.contains('\0') {
        return Err(Denial::invalid(format!(
            "a path is at most {MAX_PATH_BYTES} bytes with no NUL"
        )));
    }
    expand_home(path).ok_or_else(|| Denial::invalid(format!("{path:?} is not an absolute path")))
}

/// Resolves `path` and requires it to lie under one of `roots`.
#[cfg(all(unix, not(target_os = "linux")))]
pub fn resolve(path: &str, roots: &[String], purpose: Purpose) -> Result<Target, Denial> {
    let roots = real_roots(roots);
    resolve_real(path, &roots, purpose)
}

#[cfg(all(unix, not(target_os = "linux")))]
fn resolve_real(path: &str, roots: &[PathBuf], purpose: Purpose) -> Result<Target, Denial> {
    let path = absolute(path)?;
    if purpose == Purpose::Read {
        match std::fs::canonicalize(&path) {
            Ok(real) => {
                return if inside(&real, roots) {
                    Ok(Target::Existing(real))
                } else {
                    Err(outside(&real))
                };
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err(outside(&path)),
        }
    }
    // A missing path, or a write: resolve the parent and keep the name.
    let name = match path.components().next_back() {
        Some(Component::Normal(name)) => name.to_owned(),
        _ => {
            return Err(Denial::invalid(format!(
                "{} does not name an entry in a directory",
                path.display()
            )));
        }
    };
    let parent = path.parent().unwrap_or(Path::new("/"));
    let real_parent = std::fs::canonicalize(parent).map_err(|_| outside(&path))?;
    if inside(&real_parent.join(&name), roots) {
        Ok(Target::Entry {
            parent: real_parent,
            name,
        })
    } else {
        Err(outside(&real_parent.join(&name)))
    }
}

/// Where the kernel says an open descriptor's file is.
#[cfg(unix)]
pub(super) fn fd_path(fd: RawFd) -> std::io::Result<PathBuf> {
    #[cfg(target_os = "macos")]
    {
        let mut buf = vec![0u8; libc::PATH_MAX as usize + 1];
        // SAFETY: F_GETPATH writes at most PATH_MAX bytes, NUL included,
        // into a buffer larger than that.
        let r = unsafe { libc::fcntl(fd, libc::F_GETPATH, buf.as_mut_ptr()) };
        if r == -1 {
            return Err(std::io::Error::last_os_error());
        }
        let end = buf.iter().position(|b| *b == 0).unwrap_or(buf.len());
        buf.truncate(end);
        let os: OsString = std::os::unix::ffi::OsStringExt::from_vec(buf);
        Ok(PathBuf::from(os))
    }
    #[cfg(not(target_os = "macos"))]
    {
        std::fs::read_link(format!("/proc/self/fd/{fd}"))
    }
}

/// Checks the kernel's F_GETPATH result against the approved roots.
#[cfg(target_os = "macos")]
fn verify(fd: RawFd, name: Option<&OsStr>, roots: &[PathBuf]) -> Result<(), Denial> {
    verify_path(
        fd_path(fd).map_err(|e| Denial::new(codes::IO, e.to_string()))?,
        name,
        roots,
    )
}

#[cfg(all(unix, not(target_os = "linux"), not(target_os = "macos")))]
fn verify(fd: RawFd, name: Option<&OsStr>, roots: &[PathBuf]) -> Result<(), Denial> {
    verify_path(
        fd_path(fd).map_err(|e| Denial::new(codes::IO, e.to_string()))?,
        name,
        roots,
    )
}

#[cfg(all(unix, not(target_os = "linux")))]
fn verify_path(mut real: PathBuf, name: Option<&OsStr>, roots: &[PathBuf]) -> Result<(), Denial> {
    if let Some(name) = name {
        real.push(name);
    }
    if inside(&real, roots) {
        Ok(())
    } else {
        Err(outside(&real))
    }
}

/// Opens an already resolved path without following a symlink in its last
/// component, then checks where the opened file really is.
///
/// `resolved` is a real path from [`resolve`]; `roots` are the same roots
/// it was resolved against. A symlink swapped into the last component
/// since resolution fails the open; one swapped in higher up is caught by
/// the check after it.
#[cfg(all(unix, not(target_os = "linux")))]
pub fn open_checked(resolved: &Path, roots: &[String], directory: bool) -> Result<File, Denial> {
    open_checked_real(resolved, &real_roots(roots), directory)
}

#[cfg(all(unix, not(target_os = "linux")))]
fn open_checked_real(resolved: &Path, roots: &[PathBuf], directory: bool) -> Result<File, Denial> {
    let mut flags = libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK;
    if directory {
        flags |= libc::O_DIRECTORY;
    }
    #[cfg(all(test, target_os = "macos"))]
    super::git::before_verified_open();
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(flags)
        .open(resolved)
        .map_err(|e| {
            if e.raw_os_error() == Some(libc::ELOOP) {
                Denial::denied(format!(
                    "{} became a symlink while it was being opened",
                    resolved.display()
                ))
            } else {
                io_denial(resolved, &e)
            }
        })?;
    verify(file.as_raw_fd(), None, roots)?;
    Ok(file)
}

/// `fs.read`: the file's text, refused over `max_bytes` or when not UTF-8.
#[cfg(unix)]
pub fn read(path: &str, roots: &[String], max_bytes: u64) -> Result<Value, Denial> {
    #[cfg(not(target_os = "linux"))]
    let roots = real_roots(roots);
    let max_bytes = max_bytes.min(MAX_READ_BYTES);
    #[cfg(not(target_os = "linux"))]
    let target = resolve_real(path, &roots, Purpose::Read)?;
    #[cfg(target_os = "linux")]
    let target = resolve(path, roots, Purpose::Read)?;
    let real = match target {
        Target::Existing(real) => real,
        Target::Entry { parent, name } => {
            return Err(Denial::new(
                codes::NOT_FOUND,
                format!("{} does not exist", parent.join(name).display()),
            ));
        }
    };
    #[cfg(not(target_os = "linux"))]
    let file = open_checked_real(&real, &roots, false)?;
    #[cfg(target_os = "linux")]
    let file = open_checked(&real, roots, false)?;
    let meta = file.metadata().map_err(|e| io_denial(&real, &e))?;
    if !meta.is_file() {
        return Err(Denial::invalid(format!(
            "{} is not a regular file",
            real.display()
        )));
    }
    let too_large = || {
        Denial::new(
            codes::TOO_LARGE,
            format!("{} is larger than {max_bytes} bytes", real.display()),
        )
    };
    if meta.len() > max_bytes {
        return Err(too_large());
    }
    let mut bytes = Vec::new();
    file.take(max_bytes + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| io_denial(&real, &e))?;
    // The file can grow between the size check and the read.
    if bytes.len() as u64 > max_bytes {
        return Err(too_large());
    }
    let text = String::from_utf8(bytes).map_err(|_| {
        Denial::new(
            codes::NOT_UTF8,
            format!("{} is not UTF-8 text", real.display()),
        )
    })?;
    Ok(json!({ "text": text }))
}

#[cfg(unix)]
fn kind_of(mode: libc::mode_t) -> &'static str {
    match mode & libc::S_IFMT {
        libc::S_IFREG => "file",
        libc::S_IFDIR => "dir",
        libc::S_IFLNK => "symlink",
        _ => "other",
    }
}

#[cfg(unix)]
fn c_name(name: &OsStr) -> Result<CString, Denial> {
    CString::new(name.as_bytes()).map_err(|_| Denial::invalid("a name with a NUL byte"))
}

/// `lstat` of `name` in the directory behind `dir`; `None` when it does
/// not exist.
#[cfg(unix)]
fn stat_at(dir: RawFd, name: &OsStr) -> Result<Option<libc::stat>, Denial> {
    let c = c_name(name)?;
    let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `c` is a NUL-terminated name and `st` is large enough for a
    // `stat`; fstatat fills it in when it returns 0.
    let r = unsafe { libc::fstatat(dir, c.as_ptr(), st.as_mut_ptr(), libc::AT_SYMLINK_NOFOLLOW) };
    if r == 0 {
        // SAFETY: fstatat returned 0, so it initialised `st`.
        return Ok(Some(unsafe { st.assume_init() }));
    }
    let e = std::io::Error::last_os_error();
    if e.kind() == std::io::ErrorKind::NotFound {
        Ok(None)
    } else {
        Err(Denial::new(codes::IO, e.to_string()))
    }
}

/// Opens the parent of an entry and checks the entry's real path.
#[cfg(all(unix, not(target_os = "linux")))]
fn open_parent(parent: &Path, name: &OsStr, roots: &[PathBuf]) -> Result<File, Denial> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_DIRECTORY)
        .open(parent)
        .map_err(|e| io_denial(parent, &e))?;
    verify(file.as_raw_fd(), Some(name), roots)?;
    Ok(file)
}

/// `fs.stat`: `{exists, kind, size, mtime_ms}`. A path that does not exist
/// answers `{exists: false}` when its parent lies under a root.
/// Existing symlinks are followed by resolution; only a dangling symlink is
/// reported as `kind: "symlink"` by the descriptor-relative metadata lookup.
#[cfg(all(unix, not(target_os = "linux")))]
pub fn stat(path: &str, roots: &[String]) -> Result<Value, Denial> {
    let roots = real_roots(roots);
    let (parent, name) = match resolve_real(path, &roots, Purpose::Read)? {
        Target::Existing(real) => match (real.parent(), real.file_name()) {
            (Some(parent), Some(name)) => (parent.to_owned(), name.to_owned()),
            // The file system root itself.
            _ => (real.clone(), OsString::from(".")),
        },
        Target::Entry { parent, name } => (parent, name),
    };
    let dir = open_parent(&parent, &name, &roots)?;
    let Some(st) = stat_at(dir.as_raw_fd(), &name)? else {
        return Ok(json!({ "exists": false }));
    };
    #[allow(clippy::unnecessary_cast)] // the field types differ between platforms
    let mtime_ms = (st.st_mtime as i64) * 1000 + (st.st_mtime_nsec as i64) / 1_000_000;
    Ok(json!({
        "exists": true,
        "kind": kind_of(st.st_mode),
        "size": st.st_size,
        "mtime_ms": mtime_ms,
    }))
}

/// `fs.list`: the directory's entries, sorted by name, refused over
/// [`MAX_LIST_ENTRIES`] or when a name is not UTF-8.
#[cfg(unix)]
pub fn list(path: &str, roots: &[String]) -> Result<Value, Denial> {
    #[cfg(not(target_os = "linux"))]
    let roots = real_roots(roots);
    #[cfg(not(target_os = "linux"))]
    let target = resolve_real(path, &roots, Purpose::Read)?;
    #[cfg(target_os = "linux")]
    let target = resolve(path, roots, Purpose::Read)?;
    let real = match target {
        Target::Existing(real) => real,
        Target::Entry { parent, name } => {
            return Err(Denial::new(
                codes::NOT_FOUND,
                format!("{} does not exist", parent.join(name).display()),
            ));
        }
    };
    #[cfg(not(target_os = "linux"))]
    let dir = open_checked_real(&real, &roots, true)?;
    #[cfg(target_os = "linux")]
    let dir = open_checked(&real, roots, true)?;
    let names = read_dir_fd(dir.as_raw_fd()).map_err(|e| io_denial(&real, &e))?;
    if names.len() > MAX_LIST_ENTRIES {
        return Err(Denial::new(
            codes::TOO_LARGE,
            format!(
                "{} has more than {MAX_LIST_ENTRIES} entries",
                real.display()
            ),
        ));
    }
    let mut entries = Vec::with_capacity(names.len());
    for (name, d_type) in names {
        let kind = match d_type {
            libc::DT_REG => "file",
            libc::DT_DIR => "dir",
            libc::DT_LNK => "symlink",
            libc::DT_UNKNOWN => match stat_at(dir.as_raw_fd(), &name)? {
                Some(st) => kind_of(st.st_mode),
                None => continue,
            },
            _ => "other",
        };
        let Some(text) = name.to_str() else {
            return Err(Denial::new(
                codes::NOT_UTF8,
                format!("{} holds a name that is not UTF-8", real.display()),
            ));
        };
        entries.push((text.to_owned(), kind));
    }
    entries.sort();
    Ok(Value::Array(
        entries
            .into_iter()
            .map(|(name, kind)| json!({ "name": name, "kind": kind }))
            .collect(),
    ))
}

/// The entries of the directory behind `fd` (not `.` or `..`) with their
/// `d_type`, reading at most one more than [`MAX_LIST_ENTRIES`].
#[cfg(unix)]
fn read_dir_fd(fd: RawFd) -> std::io::Result<Vec<(OsString, u8)>> {
    let mut out = Vec::new();
    scan_dir(fd, |name, d_type| {
        out.push((name, d_type));
        out.len() <= MAX_LIST_ENTRIES
    })?;
    Ok(out)
}

/// Hands each entry of the directory behind `fd` (not `.` or `..`) with its
/// `d_type` to `visit`, until `visit` answers false.
#[cfg(unix)]
fn scan_dir(fd: RawFd, mut visit: impl FnMut(OsString, u8) -> bool) -> std::io::Result<()> {
    // fdopendir takes ownership of the descriptor it is given, so it gets
    // a duplicate and the caller keeps its own.
    // SAFETY: dup of a descriptor this function's caller holds open.
    let dup = unsafe { libc::dup(fd) };
    if dup == -1 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `dup` is an open directory descriptor this function owns.
    let dir = unsafe { libc::fdopendir(dup) };
    if dir.is_null() {
        let e = std::io::Error::last_os_error();
        // SAFETY: fdopendir failed, so `dup` is still ours to close.
        unsafe { libc::close(dup) };
        return Err(e);
    }
    let scanned = loop {
        // readdir answers null at the end and also when reading fails, and only
        // then sets errno. A part of a directory must not pass for all of it.
        // SAFETY: errno belongs to this thread; `dir` is the open stream from
        // fdopendir above.
        let entry = unsafe {
            *errno() = 0;
            next_entry(dir)
        };
        if entry.is_null() {
            let e = std::io::Error::last_os_error();
            break if e.raw_os_error() == Some(0) {
                Ok(())
            } else {
                Err(e)
            };
        }
        // SAFETY: readdir returned a valid entry whose name is
        // NUL-terminated; both are read before the next readdir call.
        let (name, d_type) = unsafe {
            let name = std::ffi::CStr::from_ptr((*entry).d_name.as_ptr());
            (
                OsStr::from_bytes(name.to_bytes()).to_owned(),
                (*entry).d_type,
            )
        };
        if name == "." || name == ".." {
            continue;
        }
        if !visit(name, d_type) {
            break Ok(());
        }
    };
    // SAFETY: `dir` is open and is closed exactly once, here; closing it
    // also closes `dup`.
    unsafe { libc::closedir(dir) };
    scanned
}

#[cfg(all(unix, test))]
use failing_directory::next_entry;
#[cfg(all(unix, not(test)))]
use libc::readdir as next_entry;

#[cfg(target_os = "linux")]
use libc::__errno_location as errno;
#[cfg(all(unix, not(target_os = "linux")))]
use libc::__error as errno;

#[cfg(all(unix, test))]
mod failing_directory {
    use super::*;
    use std::cell::Cell;

    thread_local! {
        /// How many entries this thread still reads before reading fails.
        static BEFORE_FAILURE: Cell<Option<usize>> = const { Cell::new(None) };
    }

    /// `readdir`, which fails with `EIO` once this thread has read as many entries as
    /// [`BEFORE_FAILURE`] says.
    pub(super) unsafe fn next_entry(dir: *mut libc::DIR) -> *mut libc::dirent {
        let left = BEFORE_FAILURE.get();
        BEFORE_FAILURE.set(left.map(|n| n.saturating_sub(1)));
        // SAFETY: errno belongs to this thread, and the caller passes an open
        // stream.
        unsafe {
            if left == Some(0) {
                *errno() = libc::EIO;
                return std::ptr::null_mut();
            }
            libc::readdir(dir)
        }
    }

    #[test]
    fn a_listing_that_fails_part_way_is_refused_and_not_shortened() {
        let dir = std::env::temp_dir().join(format!(
            "basal-fs-listing-{}-{}",
            std::process::id(),
            TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        for name in ["a", "b", "c", "d"] {
            std::fs::write(dir.join(name), "").unwrap();
        }
        let path = dir.to_str().unwrap().to_owned();
        let roots = [path.clone()];
        // `.`, `..` and at least one name come before the failure.
        BEFORE_FAILURE.set(Some(4));
        let partial = list(&path, &roots);
        BEFORE_FAILURE.set(None);
        let whole = list(&path, &roots);
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(partial.unwrap_err().code, codes::IO);
        assert_eq!(whole.unwrap().as_array().unwrap().len(), 4);
    }
}

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// What every temporary file `fs.write` creates is named with: the call's
/// key between these, so the name belongs to one call and to no other.
const TEMP_PREFIX: &str = ".basal-call-";
const TEMP_SUFFIX: &str = ".tmp";
/// The longest call key a temporary file name carries.
const MAX_TEMP_KEY_BYTES: usize = 64;

/// One `fs.write` temporary file, described before it is created.
///
/// Everything needed to remove the file later is here: the directory it is
/// created in (a real path), the name it replaces there (removal reopens
/// the directory through that name, exactly as the write did, so a grant
/// of a single file still reaches it), its own name, and the roots the
/// write was granted, which removal checks again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TempLease {
    pub call_key: String,
    pub dir: PathBuf,
    pub target: OsString,
    pub temp: OsString,
    pub roots: Vec<String>,
}

/// Somewhere durable to record temporary files before they exist.
///
/// A write records its file before creating it and clears the record once
/// the file has been renamed over its target or removed. A record that is
/// never cleared names a file a crash, or a write that died part way, may
/// have left behind; whoever owns the ledger removes it with
/// [`remove_temp`].
pub trait TempLedger: Send + Sync {
    /// Durably records `lease`. The write creates nothing unless this
    /// succeeds.
    fn record(&self, lease: &TempLease) -> Result<Box<dyn TempHold>, String>;

    /// Called once the temporary file exists, before its contents are
    /// written. Production ledgers do nothing here; tests use it to stop a
    /// write while its file is on disk.
    fn created(&self, _lease: &TempLease) {}
}

/// A recorded lease held by the write that recorded it. Dropping it without
/// [`TempHold::clear`] means the write ended without accounting for its
/// file, so the record stays for cleanup.
pub trait TempHold: Send {
    /// The file was renamed over its target, removed, or never created.
    fn clear(self: Box<Self>);
}

/// The temporary file name for the call with key `call_key`. The key is
/// kept as it is (basal's keys are short hex digests), so the same call
/// always names the same file and recovery can recognise it.
pub fn temp_name(call_key: &str) -> Result<OsString, Denial> {
    let usable = !call_key.is_empty()
        && call_key.len() <= MAX_TEMP_KEY_BYTES
        && call_key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !usable {
        return Err(Denial::invalid(
            "the call's key cannot name a temporary file",
        ));
    }
    Ok(OsString::from(format!(
        "{TEMP_PREFIX}{call_key}{TEMP_SUFFIX}"
    )))
}

/// Whether `name` is one this module's [`temp_name`] produces.
fn is_temp_name(name: &OsStr) -> bool {
    name.to_str()
        .and_then(|n| n.strip_prefix(TEMP_PREFIX))
        .and_then(|n| n.strip_suffix(TEMP_SUFFIX))
        .is_some_and(|key| temp_name(key).is_ok())
}

/// Whether `name` is a temporary file name earlier versions of basal used,
/// `.basal-<process id>-<sequence>.tmp`, with both numbers in decimal.
pub fn is_legacy_temp_name(name: &OsStr) -> bool {
    let Some(rest) = name
        .to_str()
        .and_then(|n| n.strip_prefix(".basal-"))
        .and_then(|n| n.strip_suffix(TEMP_SUFFIX))
    else {
        return false;
    };
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    rest.split_once('-')
        .is_some_and(|(pid, seq)| digits(pid) && digits(seq))
}

/// What [`unlink_regular`] found under a name.
#[cfg(unix)]
enum Unlinked {
    Removed,
    Absent,
    /// Something other than a regular file, left in place; its `st_mode`.
    NotRegular(libc::mode_t),
}

/// Removes `name` from the directory behind `dir` only if it is a regular
/// file. The name is examined without following a symlink, and unlinkat
/// removes the entry itself, so a symlink's target is never touched.
#[cfg(unix)]
fn unlink_regular(dir: RawFd, name: &OsStr) -> Result<Unlinked, Denial> {
    match stat_at(dir, name)? {
        None => return Ok(Unlinked::Absent),
        Some(st) if st.st_mode & libc::S_IFMT == libc::S_IFREG => {}
        Some(st) => return Ok(Unlinked::NotRegular(st.st_mode)),
    }
    let c = c_name(name)?;
    // SAFETY: `c` is NUL-terminated and `dir` is a directory the caller
    // opened and checked; unlinkat with no flags removes the entry itself
    // and never follows a symlink.
    if unsafe { libc::unlinkat(dir, c.as_ptr(), 0) } == 0 {
        return Ok(Unlinked::Removed);
    }
    let e = std::io::Error::last_os_error();
    if e.kind() == std::io::ErrorKind::NotFound {
        Ok(Unlinked::Absent)
    } else {
        Err(Denial::new(codes::IO, e.to_string()))
    }
}

#[cfg(unix)]
fn replacement_mode(mode: libc::mode_t) -> libc::mode_t {
    mode & 0o777
}

pub(super) fn check_write_size(bytes: usize) -> Result<(), Denial> {
    if bytes > MAX_WRITE_BYTES {
        Err(Denial::new(
            codes::TOO_LARGE,
            format!("{bytes} bytes exceed the write cap of {MAX_WRITE_BYTES}"),
        ))
    } else {
        Ok(())
    }
}

/// The key of a write outside a journaled call.
pub(super) fn local_key() -> String {
    format!(
        "local-{}-{}",
        std::process::id(),
        TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

/// What `fs.write` answers.
pub(super) fn written(bytes: usize) -> Value {
    json!({ "bytes": bytes })
}

/// `fs.write` outside a journaled call, under a key of its own.
pub fn write(path: &str, roots: &[String], text: &str) -> Result<Value, Denial> {
    write_call(path, roots, text, &local_key(), None)
}

/// [`write_step`] for a caller that waits until the write ends.
pub fn write_call(
    path: &str,
    roots: &[String],
    text: &str,
    call_key: &str,
    ledger: Option<&dyn TempLedger>,
) -> Result<Value, Denial> {
    write_step(path, roots, text, call_key, ledger, &Step::default())
}

/// The refusal of work whose caller left.
fn given_up() -> Denial {
    Denial::new(codes::TIMEOUT, "the caller stopped waiting")
}

/// Resolves `path` for a write and opens its parent directory, checked
/// against `roots`: the directory's real path, the name in it, and the
/// open directory.
#[cfg(unix)]
fn open_write_parent(path: &str, roots: &[String]) -> Result<(PathBuf, OsString, File), Denial> {
    #[cfg(not(target_os = "linux"))]
    let real = real_roots(roots);
    #[cfg(not(target_os = "linux"))]
    let target = resolve_real(path, &real, Purpose::Write)?;
    #[cfg(target_os = "linux")]
    let target = resolve(path, roots, Purpose::Write)?;
    let Target::Entry { parent, name } = target else {
        return Err(Denial::invalid("a write resolves to a directory entry"));
    };
    #[cfg(not(target_os = "linux"))]
    let dir = open_parent(&parent, &name, &real)?;
    #[cfg(target_os = "linux")]
    let dir = linux::open_parent(&parent, &name, roots, KernelCapability::Openat2)?;
    Ok((parent.to_path_buf(), name, dir))
}

/// Creates the temporary file `name` (`c` is the same name) in the
/// directory behind `dir`, never following a symlink.
#[cfg(unix)]
fn create_temp(dir: RawFd, name: &OsStr, c: &CString, mode: libc::mode_t) -> std::io::Result<File> {
    let mut replaced = false;
    loop {
        // SAFETY: `c` is NUL-terminated and `dir` is the verified parent
        // directory; O_EXCL|O_NOFOLLOW create a new file and never follow a
        // symlink.
        let raw = unsafe {
            libc::openat(
                dir,
                c.as_ptr(),
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                libc::c_uint::from(mode),
            )
        };
        if raw != -1 {
            // SAFETY: openat returned a new descriptor this function owns.
            return Ok(File::from(unsafe { OwnedFd::from_raw_fd(raw) }));
        }
        let e = std::io::Error::last_os_error();
        // The name belongs to this call alone, so a regular file already
        // under it is what an earlier send of the same call left when it
        // never finished. It is replaced once; anything else is an error.
        if e.raw_os_error() == Some(libc::EEXIST)
            && !replaced
            && matches!(unlink_regular(dir, name), Ok(Unlinked::Removed))
        {
            replaced = true;
            continue;
        }
        return Err(e);
    }
}

/// Gives a new file the permissions `mode` of the one it replaces. The process's
/// umask may have taken some away when the file was created.
#[cfg(unix)]
fn keep_permissions(file: &File, mode: libc::mode_t) -> std::io::Result<()> {
    let wanted = libc::c_uint::from(mode);
    if file.metadata()?.permissions().mode() & 0o777 == wanted {
        return Ok(());
    }
    where_supported(file.set_permissions(std::fs::Permissions::from_mode(wanted)))
}

/// `set`, but not a failure if the file system just doesn't keep Unix permissions,
/// as on FAT drives and some network shares. The file then stays as it was
/// created, which never gives anyone more access than `mode` does.
#[cfg(unix)]
fn where_supported(set: std::io::Result<()>) -> std::io::Result<()> {
    match set.as_ref().err().and_then(std::io::Error::raw_os_error) {
        Some(libc::EPERM | libc::ENOTSUP | libc::EINVAL) => Ok(()),
        _ => set,
    }
}

#[cfg(all(unix, test))]
#[test]
fn only_a_file_system_without_permissions_may_refuse_to_set_them() {
    let failed = |code| Err(std::io::Error::from_raw_os_error(code));
    for unsupported in [libc::EPERM, libc::ENOTSUP, libc::EINVAL] {
        assert!(where_supported(failed(unsupported)).is_ok());
    }
    for real in [libc::EIO, libc::EROFS, libc::EACCES] {
        let error = where_supported(failed(real)).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(real));
    }
    assert!(where_supported(Ok(())).is_ok());
}

/// Makes the contents of `file` durable. On macOS, `sync_all` asks the drive itself
/// to write out its cache (`F_FULLFSYNC`), which network shares refuse. There, a
/// plain `fsync` is all the system offers.
#[cfg(unix)]
fn sync_contents(file: &File) -> std::io::Result<()> {
    let synced = file.sync_all();
    if cfg!(target_os = "macos") {
        or_plain_fsync(synced, || {
            // SAFETY: the descriptor is open for as long as `file` is borrowed.
            match unsafe { libc::fsync(file.as_raw_fd()) } {
                0 => Ok(()),
                _ => Err(std::io::Error::last_os_error()),
            }
        })
    } else {
        synced
    }
}

/// `fsync` instead of `synced` if that failed only because the file system doesn't
/// know the request.
#[cfg(unix)]
fn or_plain_fsync(
    synced: std::io::Result<()>,
    fsync: impl FnOnce() -> std::io::Result<()>,
) -> std::io::Result<()> {
    match synced.as_ref().err().and_then(std::io::Error::raw_os_error) {
        Some(libc::ENOTSUP | libc::EINVAL) => fsync(),
        _ => synced,
    }
}

#[cfg(all(unix, test))]
#[test]
fn only_an_unknown_full_sync_falls_back_to_a_plain_one() {
    let failed = |code| Err(std::io::Error::from_raw_os_error(code));
    for unknown in [libc::ENOTSUP, libc::EINVAL] {
        assert!(or_plain_fsync(failed(unknown), || Ok(())).is_ok());
        // The plain one can fail too, and then the write must.
        let error = or_plain_fsync(failed(unknown), || failed(libc::ENOSPC)).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::ENOSPC));
    }
    let error = or_plain_fsync(failed(libc::EIO), || panic!("a real failure")).unwrap_err();
    assert_eq!(error.raw_os_error(), Some(libc::EIO));
    assert!(or_plain_fsync(Ok(()), || panic!("already synced")).is_ok());
}

/// `fs.write`: replaces the whole file with `text`, atomically. The text
/// goes to a new temporary file in the same directory, which is flushed to
/// disk and then renamed over the target, so a reader sees the old file or
/// the new one and never a part. Writing the same text again leaves the
/// same file, which is why a lost reply may be sent again.
///
/// The temporary file is named after `call_key` ([`temp_name`]). With a
/// `ledger`, the file is recorded there before it is created and the record
/// is cleared only once the file is gone and that is durable, so however
/// the call ends, crash included, a file it left behind is on record.
///
/// The rename is the write's [`Step`]: it doesn't happen once the caller has
/// stopped waiting.
#[cfg(unix)]
pub fn write_step(
    path: &str,
    roots: &[String],
    text: &str,
    call_key: &str,
    ledger: Option<&dyn TempLedger>,
    step: &Step,
) -> Result<Value, Denial> {
    // Public callers may bypass the argument parser, so enforce the shared
    // write limit here as well as before authorization.
    check_write_size(text.len())?;
    let temp_name = temp_name(call_key)?;
    let (parent, name, dir) = open_write_parent(path, roots)?;
    let dirfd = dir.as_raw_fd();
    let replaced = match stat_at(dirfd, &name)? {
        Some(st) if st.st_mode & libc::S_IFMT == libc::S_IFLNK => {
            return Err(Denial::denied(format!(
                "{} is a symlink; fs.write does not replace symlinks",
                parent.join(&name).display()
            )));
        }
        Some(st) if st.st_mode & libc::S_IFMT != libc::S_IFREG => {
            return Err(Denial::invalid(format!(
                "{} is not a regular file",
                parent.join(&name).display()
            )));
        }
        // Preserve access permissions, never privilege bits on a new inode.
        Some(st) => Some(replacement_mode(st.st_mode)),
        None => None,
    };
    let temp = c_name(&temp_name)?;
    let target = c_name(&name)?;
    let lease = TempLease {
        call_key: call_key.to_owned(),
        dir: parent.clone(),
        target: name.clone(),
        temp: temp_name.clone(),
        roots: roots.to_vec(),
    };
    // With a ledger, the record is durable before the file exists, so no
    // crash can leave a temporary file that nothing has recorded.
    let hold = match ledger {
        Some(ledger) => Some(ledger.record(&lease).map_err(|e| {
            Denial::new(
                codes::IO,
                format!(
                    "the temporary file for {} could not be recorded: {e}",
                    parent.join(&name).display()
                ),
            )
        })?),
        None => None,
    };
    let clear = |hold: Option<Box<dyn TempHold>>| {
        if let Some(hold) = hold {
            hold.clear();
        }
    };
    // On a failed create the record stays: a file an earlier send left
    // under this name may still be there, and cleanup checks for it.
    let mut file = create_temp(dirfd, &temp_name, &temp, replaced.unwrap_or(0o644))
        .map_err(|e| io_denial(&parent.join(&temp_name), &e))?;
    if let Some(ledger) = ledger {
        ledger.created(&lease);
    }
    let written = replaced
        .map_or(Ok(()), |mode| keep_permissions(&file, mode))
        .and_then(|()| file.write_all(text.as_bytes()))
        .and_then(|()| sync_contents(&file));
    drop(file);
    if written.is_ok() && !step.begin() {
        if unlink_regular(dirfd, &temp_name).is_ok() {
            clear(hold);
        }
        return Err(given_up());
    }
    let renamed = written.and_then(|()| {
        // SAFETY: both names are NUL-terminated and relative to the same
        // verified directory descriptor.
        let r = unsafe { libc::renameat(dirfd, temp.as_ptr(), dirfd, target.as_ptr()) };
        if r == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    });
    if let Err(e) = renamed {
        // Remove the temporary file this call created. The record is
        // cleared only when that worked; otherwise cleanup tries again.
        if unlink_regular(dirfd, &temp_name).is_ok() {
            clear(hold);
        }
        return Err(io_denial(&parent.join(&name), &e));
    }
    step.done();
    // Make the rename itself durable; a failure here leaves the new file
    // in place, so it is not an error. The record is cleared only after
    // this: until the rename is on disk, a power loss could bring the
    // temporary name back.
    let _ = dir.sync_all();
    clear(hold);
    Ok(self::written(text.len()))
}

/// What [`remove_temp`] did with a recorded temporary file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TempRemoval {
    /// The file was there and was removed.
    Removed,
    /// No file of that name was there.
    Absent,
    /// The record no longer names a file this module may remove: the
    /// directory now resolves outside the roots or somewhere else, or the
    /// name holds a symlink or anything but a regular file. Nothing was
    /// touched, and nothing ever will be for this record.
    Refused(Denial),
}

/// Removes the temporary file `lease` records, only if it is still a
/// regular file with exactly the recorded name, in exactly the recorded
/// directory, inside one of the lease's roots. If the system doesn't answer soon,
/// it gives up and the file stays for the next try: the caller holds up new
/// writes and other upkeep meanwhile.
pub fn remove_temp(lease: &TempLease) -> Result<TempRemoval, Denial> {
    let place = Place::new(&lease.dir.to_string_lossy(), &lease.roots);
    if !HELPERS.answers(&place) {
        return Err(place.late(""));
    }
    let lease = lease.clone();
    let job = HELPERS.start(&place, move |step| remove_temp_step(&lease, step))?;
    HELPERS
        .wait(&job, &place, short_limit())
        .unwrap_or_else(|| {
            // A later write of the same call uses the same name, so a removal
            // that comes back late must leave the file alone.
            job.step.cancel();
            Err(place.late(""))
        })
}

/// [`remove_temp`]'s work. The directory is reached the way [`write_step`]
/// reached it (beneath the root with `openat2` on Linux, checked with
/// `F_GETPATH` on macOS), the name is examined without following a symlink,
/// and nothing else is ever removed. Removing a file that is already gone is
/// not an error, so this may run any number of times. `Err` is a failure that
/// may pass: keep the record and try again.
#[cfg(unix)]
fn remove_temp_step(lease: &TempLease, step: &Step) -> Result<TempRemoval, Denial> {
    if !is_temp_name(&lease.temp) && !is_legacy_temp_name(&lease.temp) {
        return Ok(TempRemoval::Refused(Denial::invalid(
            "the record does not name a temporary file",
        )));
    }
    let joined = lease.dir.join(&lease.target);
    let Some(path) = joined.to_str() else {
        return Ok(TempRemoval::Refused(Denial::invalid(
            "the recorded path is not UTF-8",
        )));
    };
    let (parent, name, dir) = match open_write_parent(path, &lease.roots) {
        Ok(opened) => opened,
        Err(d) if d.code == codes::NOT_FOUND => return Ok(TempRemoval::Absent),
        Err(d) if d.code == codes::IO => return Err(d),
        Err(d) => return Ok(TempRemoval::Refused(d)),
    };
    if parent != lease.dir || name != lease.target {
        return Ok(TempRemoval::Refused(Denial::denied(format!(
            "{} now resolves to {}",
            joined.display(),
            parent.join(&name).display()
        ))));
    }
    if !step.begin() {
        return Err(given_up());
    }
    Ok(match unlink_regular(dir.as_raw_fd(), &lease.temp)? {
        Unlinked::Removed => TempRemoval::Removed,
        Unlinked::Absent => TempRemoval::Absent,
        Unlinked::NotRegular(mode) => TempRemoval::Refused(Denial::denied(format!(
            "{} is a {}, not a temporary file",
            parent.join(&lease.temp).display(),
            kind_of(mode)
        ))),
    })
}

/// Removes temporary files earlier versions of basal may have left beside
/// `path`: entries of its parent directory named exactly as
/// [`is_legacy_temp_name`] describes that are regular files. The directory
/// is opened and checked against `roots` as a write to `path` would be;
/// symlinks are never followed and nothing else is removed. Returns how
/// many files were removed.
#[cfg(unix)]
pub fn remove_legacy_temps(path: &str, roots: &[String]) -> Result<usize, Denial> {
    let (parent, _, dir) = open_write_parent(path, roots)?;
    let mut names = Vec::new();
    scan_dir(dir.as_raw_fd(), |name, _| {
        if is_legacy_temp_name(&name) {
            names.push(name);
        }
        true
    })
    .map_err(|e| io_denial(&parent, &e))?;
    let mut removed = 0;
    for name in names {
        if let Unlinked::Removed = unlink_regular(dir.as_raw_fd(), &name)? {
            removed += 1;
        }
    }
    Ok(removed)
}

/// Linux opens the canonical component list beneath a descriptor whose identity
/// was captured during resolution. Renames after acquisition keep acting on the
/// held object; they cannot redirect a later operation through a symlink.
#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use std::os::unix::fs::MetadataExt;

    /// Whether to try openat2 or force the component walk used before Linux 5.6.
    /// Even when openat2 is selected, ENOSYS alone selects the walk.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum KernelCapability {
        Openat2,
        NoOpenat2,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Identity {
        dev: u64,
        ino: u64,
    }

    impl Identity {
        fn of(meta: &std::fs::Metadata) -> Self {
            Self {
                dev: meta.dev(),
                ino: meta.ino(),
            }
        }

        fn check(&self, file: &File, path: &Path) -> Result<(), Denial> {
            let meta = file.metadata().map_err(|_| outside(path))?;
            if *self == Self::of(&meta) {
                Ok(())
            } else {
                Err(outside(path))
            }
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Root {
        manifest: String,
        path: PathBuf,
        identity: Identity,
        directory: bool,
        // A file grant permits replacement of only its own basename, even
        // though atomic replacement needs a descriptor for the parent.
        parent_identity: Option<Identity>,
    }

    /// A canonical path and the selected grant's identity snapshot. The private
    /// snapshot prevents callers from opening a path without first resolving it.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct ResolvedPath {
        path: PathBuf,
        root: Root,
    }

    impl AsRef<Path> for ResolvedPath {
        fn as_ref(&self) -> &Path {
            &self.path
        }
    }

    impl std::ops::Deref for ResolvedPath {
        type Target = Path;
        fn deref(&self) -> &Path {
            &self.path
        }
    }

    /// A resolved path carries the identity of the root used to authorize it.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum Target {
        Existing(ResolvedPath),
        Entry {
            parent: ResolvedPath,
            name: OsString,
        },
    }

    fn snapshot_roots(roots: &[String]) -> Vec<Root> {
        roots
            .iter()
            .filter_map(|manifest| {
                let path = std::fs::canonicalize(expand_home(manifest)?).ok()?;
                let meta = std::fs::metadata(&path).ok()?;
                let directory = meta.is_dir();
                let parent_identity = if directory {
                    None
                } else {
                    Some(Identity::of(&std::fs::metadata(path.parent()?).ok()?))
                };
                Some(Root {
                    manifest: manifest.clone(),
                    path,
                    identity: Identity::of(&meta),
                    directory,
                    parent_identity,
                })
            })
            .collect()
    }

    fn select(path: &Path, roots: &[Root]) -> Result<Root, Denial> {
        roots
            .iter()
            .find(|root| path.starts_with(&root.path) && (root.directory || path == root.path))
            .cloned()
            .ok_or_else(|| outside(path))
    }

    pub fn resolve(path: &str, roots: &[String], purpose: Purpose) -> Result<Target, Denial> {
        let path = absolute(path)?;
        let roots = snapshot_roots(roots);
        if purpose == Purpose::Read {
            match std::fs::canonicalize(&path) {
                Ok(real) => {
                    let root = select(&real, &roots)?;
                    return Ok(Target::Existing(ResolvedPath { path: real, root }));
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(outside(&path)),
            }
        }
        let name = match path.components().next_back() {
            Some(Component::Normal(name)) => name.to_owned(),
            _ => {
                return Err(Denial::invalid(format!(
                    "{} does not name an entry in a directory",
                    path.display()
                )));
            }
        };
        let parent = std::fs::canonicalize(path.parent().unwrap_or(Path::new("/")))
            .map_err(|_| outside(&path))?;
        let root = select(&parent.join(&name), &roots)?;
        Ok(Target::Entry {
            parent: ResolvedPath { path: parent, root },
            name,
        })
    }

    fn flags(directory: bool) -> libc::c_int {
        let mut flags = libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK;
        if directory {
            flags |= libc::O_DIRECTORY;
        }
        flags
    }

    fn owned(raw: libc::c_int) -> std::io::Result<File> {
        if raw == -1 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: a successful open returned a new descriptor owned by this call.
        Ok(File::from(unsafe { OwnedFd::from_raw_fd(raw) }))
    }

    fn walk(dir: RawFd, path: &Path, directory: bool) -> std::io::Result<File> {
        let mut current = None;
        let mut components = path.components().peekable();
        while let Some(component) = components.next() {
            let name = match component {
                Component::RootDir => OsStr::new("/"),
                Component::Normal(name) => name,
                _ => return Err(std::io::Error::from_raw_os_error(libc::EINVAL)),
            };
            let name = CString::new(name.as_bytes())
                .map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?;
            let fd = current.as_ref().map_or(dir, AsRawFd::as_raw_fd);
            // SAFETY: the name is NUL-terminated and fd is either AT_FDCWD or
            // a held directory. Every component rejects symlinks, not just the last.
            let raw = unsafe {
                libc::openat(
                    fd,
                    name.as_ptr(),
                    flags(directory || components.peek().is_some()),
                )
            };
            current = Some(owned(raw)?);
        }
        current.ok_or_else(|| std::io::Error::from_raw_os_error(libc::EINVAL))
    }

    fn open_path(
        dir: RawFd,
        path: &Path,
        directory: bool,
        capability: KernelCapability,
    ) -> std::io::Result<File> {
        if capability == KernelCapability::Openat2 {
            let name = CString::new(path.as_os_str().as_bytes())
                .map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?;
            // SAFETY: open_how contains only integer fields; zero selects no
            // creation mode and no additional resolution flags.
            let mut how: libc::open_how = unsafe { std::mem::zeroed() };
            how.flags = flags(directory) as u64;
            how.resolve = libc::RESOLVE_NO_SYMLINKS | libc::RESOLVE_NO_MAGICLINKS;
            if !path.is_absolute() {
                how.resolve |= libc::RESOLVE_BENEATH;
            }
            // RESOLVE_NO_XDEV is deliberately absent: mounts under a grant
            // remain reachable, just as they are on the other platforms.
            // SAFETY: name and how are valid for the syscall, with the exact
            // open_how size; ownership of a successful result is taken below.
            let raw = unsafe {
                libc::syscall(
                    libc::SYS_openat2,
                    dir,
                    name.as_ptr(),
                    &how,
                    std::mem::size_of::<libc::open_how>(),
                )
            } as libc::c_int;
            match owned(raw) {
                Ok(file) => return Ok(file),
                Err(e) if e.raw_os_error() == Some(libc::ENOSYS) => {}
                Err(e) => return Err(e),
            }
        }
        walk(dir, path, directory)
    }

    /// The refusal for a path that was found inside its root and then couldn't be
    /// opened. The system's reason is given, except for the errors that mean that
    /// the path isn't there any more: it may lie outside the root by now.
    fn unopened(path: &Path, e: &std::io::Error) -> Denial {
        match e.raw_os_error() {
            None | Some(libc::ENOENT | libc::ENOTDIR | libc::EXDEV | libc::ELOOP) => outside(path),
            Some(_) => io_denial(path, e),
        }
    }

    fn acquire_root(
        resolved: &ResolvedPath,
        roots: &[String],
        capability: KernelCapability,
    ) -> Result<File, Denial> {
        let root = &resolved.root;
        if !roots.contains(&root.manifest) {
            return Err(outside(&resolved.path));
        }
        let file = open_path(libc::AT_FDCWD, &root.path, root.directory, capability)
            .map_err(|e| unopened(&resolved.path, &e))?;
        root.identity.check(&file, &resolved.path)?;
        Ok(file)
    }

    pub fn open_checked(
        resolved: &ResolvedPath,
        roots: &[String],
        directory: bool,
    ) -> Result<File, Denial> {
        open_checked_with_capability(resolved, roots, directory, KernelCapability::Openat2)
    }

    /// The capability is explicit so the old-kernel walk can be exercised on a
    /// new kernel without environment variables or a timing-dependent race.
    pub fn open_checked_with_capability(
        resolved: &ResolvedPath,
        roots: &[String],
        directory: bool,
        capability: KernelCapability,
    ) -> Result<File, Denial> {
        let root = acquire_root(resolved, roots, capability)?;
        let relative = resolved
            .path
            .strip_prefix(&resolved.root.path)
            .map_err(|_| outside(&resolved.path))?;
        if relative.as_os_str().is_empty() {
            if directory && !resolved.root.directory {
                return Err(outside(&resolved.path));
            }
            return Ok(root);
        }
        let parent = relative.parent().ok_or_else(|| outside(&resolved.path))?;
        let dir = if parent.as_os_str().is_empty() {
            root
        } else {
            open_path(root.as_raw_fd(), parent, true, capability)
                .map_err(|e| unopened(&resolved.path, &e))?
        };
        let name = relative
            .file_name()
            .ok_or_else(|| outside(&resolved.path))?;
        open_path(dir.as_raw_fd(), Path::new(name), directory, capability).map_err(|e| {
            if e.raw_os_error() == Some(libc::ELOOP) {
                Denial::denied(format!(
                    "{} became a symlink while it was being opened",
                    resolved.display()
                ))
            } else {
                unopened(&resolved.path, &e)
            }
        })
    }

    pub(super) fn open_parent(
        parent: &ResolvedPath,
        name: &OsStr,
        roots: &[String],
        capability: KernelCapability,
    ) -> Result<File, Denial> {
        let root = acquire_root(parent, roots, capability)?;
        if parent.root.directory {
            let relative = parent
                .path
                .strip_prefix(&parent.root.path)
                .map_err(|_| outside(&parent.path))?;
            if relative.as_os_str().is_empty() {
                return Ok(root);
            }
            open_path(root.as_raw_fd(), relative, true, capability)
                .map_err(|e| unopened(&parent.path, &e))
        } else {
            // Acquiring the parent grants no authority over its other names.
            if parent.path.join(name) != parent.root.path {
                return Err(outside(&parent.path));
            }
            let dir = open_path(libc::AT_FDCWD, &parent.path, true, capability)
                .map_err(|e| unopened(&parent.path, &e))?;
            parent
                .root
                .parent_identity
                .as_ref()
                .ok_or_else(|| outside(&parent.path))?
                .check(&dir, &parent.path)?;
            Ok(dir)
        }
    }

    pub fn stat(path: &str, roots: &[String]) -> Result<Value, Denial> {
        let target = resolve(path, roots, Purpose::Read)?;
        let (parent, name) = match target {
            Target::Existing(real) if real.path == real.root.path => {
                let file = acquire_root(&real, roots, KernelCapability::Openat2)?;
                let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
                // SAFETY: file is held open and fstat initializes st on success.
                if unsafe { libc::fstat(file.as_raw_fd(), st.as_mut_ptr()) } != 0 {
                    return Err(outside(&real.path));
                }
                // SAFETY: fstat succeeded, so st is initialized.
                return Ok(stat_value(unsafe { st.assume_init() }));
            }
            Target::Existing(real) => {
                let name = real
                    .path
                    .file_name()
                    .ok_or_else(|| outside(&real.path))?
                    .to_owned();
                let parent = ResolvedPath {
                    path: real
                        .path
                        .parent()
                        .ok_or_else(|| outside(&real.path))?
                        .to_owned(),
                    root: real.root,
                };
                (parent, name)
            }
            Target::Entry { parent, name } => (parent, name),
        };
        let dir = open_parent(&parent, &name, roots, KernelCapability::Openat2)?;
        Ok(match stat_at(dir.as_raw_fd(), &name)? {
            Some(st) => stat_value(st),
            None => json!({ "exists": false }),
        })
    }

    fn stat_value(st: libc::stat) -> Value {
        let mtime_ms = st.st_mtime * 1000 + st.st_mtime_nsec / 1_000_000;
        json!({ "exists": true, "kind": kind_of(st.st_mode), "size": st.st_size, "mtime_ms": mtime_ms })
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        struct FileRoot(PathBuf);

        impl FileRoot {
            fn new() -> Self {
                let base = std::env::temp_dir().join(format!(
                    "basal-fs-file-parent-{}-{}",
                    std::process::id(),
                    TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
                ));
                std::fs::create_dir_all(base.join("parent")).expect("parent");
                std::fs::write(base.join("parent/file"), "inside").expect("file");
                Self(base)
            }

            fn resolved(&self) -> (ResolvedPath, OsString, Vec<String>) {
                let file = self.0.join("parent/file");
                let roots = vec![file.display().to_string()];
                let Target::Entry { parent, name } =
                    resolve(file.to_str().unwrap(), &roots, Purpose::Write)
                        .expect("resolve file-root write")
                else {
                    panic!("write entry");
                };
                (parent, name, roots)
            }
        }

        impl Drop for FileRoot {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        #[test]
        fn file_root_parent_identity_is_checked_even_when_the_file_inode_is_unchanged() {
            let t = FileRoot::new();
            let (parent, name, roots) = t.resolved();
            std::fs::rename(t.0.join("parent"), t.0.join("parent-moved")).expect("move parent");
            std::fs::create_dir(t.0.join("parent")).expect("replacement parent");
            // Retain the granted file's inode so only the parent identity check
            // can distinguish the replacement directory from the original.
            std::fs::hard_link(t.0.join("parent-moved/file"), t.0.join("parent/file"))
                .expect("same file inode");
            for capability in [KernelCapability::Openat2, KernelCapability::NoOpenat2] {
                let denial = open_parent(&parent, &name, &roots, capability)
                    .expect_err("replacement parent");
                assert_eq!(denial.code, codes::DENIED);
            }
        }

        #[test]
        fn file_root_parent_descriptor_cannot_authorize_a_sibling_name() {
            let t = FileRoot::new();
            let (parent, name, roots) = t.resolved();
            for capability in [KernelCapability::Openat2, KernelCapability::NoOpenat2] {
                let dir = open_parent(&parent, &name, &roots, capability).expect("own basename");
                assert!(dir.metadata().expect("parent metadata").is_dir());
                let denial = open_parent(&parent, OsStr::new("sibling"), &roots, capability)
                    .expect_err("sibling basename");
                assert_eq!(denial.code, codes::DENIED);
            }
        }
    }
}
