//! Offline SQLite checks shared by the serving process and doctor.

use std::fmt::Write as _;
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use basal_core::CoreError;
use cortexkit_lease::{FileLeaseStore, LeaseError, LeaseHandle, LeaseKey, LeaseStore};
use cortexkit_store::StoreError;
use rusqlite::{Connection, OpenFlags};

pub(super) fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    name.into()
}

pub(super) fn damage_marker(path: &Path) -> PathBuf {
    path.with_file_name(".basal-damage-marker")
}

#[derive(Debug, PartialEq, Eq)]
struct FileStamp {
    len: u64,
    modified: Option<SystemTime>,
    created: Option<SystemTime>,
    #[cfg(unix)]
    identity: (u64, u64),
}

fn stamp(path: &Path) -> io::Result<Option<FileStamp>> {
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;

    match fs::metadata(path) {
        Ok(meta) if meta.is_file() => Ok(Some(FileStamp {
            len: meta.len(),
            modified: meta.modified().ok(),
            created: meta.created().ok(),
            #[cfg(unix)]
            identity: (meta.dev(), meta.ino()),
        })),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a regular database file",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct StoreStamp {
    database: Option<FileStamp>,
    wal: Option<FileStamp>,
}

impl StoreStamp {
    pub(crate) fn read(path: &Path) -> io::Result<Self> {
        Ok(Self {
            database: stamp(path)?,
            wal: stamp(&sidecar(path, "-wal"))?,
        })
    }

    pub(super) fn has_database(&self) -> bool {
        self.database.is_some()
    }

    pub(super) fn has_wal(&self) -> bool {
        self.wal.as_ref().is_some_and(|wal| wal.len != 0)
    }

    pub(super) fn has_wal_without_database(&self) -> bool {
        // Match cortexkit-store's is_log_without_database rule: SQLite can
        // treat one byte as empty, and a WAL needs a header and at least one
        // minimum-sized frame to hold data. The store still decides whether
        // a writable open is allowed.
        const MIN_WAL_LEN: u64 = 32 + 24 + 512;
        self.database.as_ref().is_none_or(|db| db.len <= 1)
            && self.wal.as_ref().is_some_and(|wal| wal.len >= MIN_WAL_LEN)
    }

    pub(super) fn require_unchanged(&self, path: &Path) -> Result<(), CoreError> {
        if self != &Self::read(path).map_err(StoreError::Io)? {
            return Err(CoreError::Store(
                "the database changed during inspection".into(),
            ));
        }
        Ok(())
    }
}

pub(super) fn open_immutable(path: &Path) -> rusqlite::Result<Connection> {
    open_readonly(path, true)
}

pub(super) fn open_readonly(path: &Path, immutable: bool) -> rusqlite::Result<Connection> {
    let mut uri = String::from("file:");
    let path = path
        .to_str()
        .ok_or(rusqlite::Error::InvalidPath(path.to_owned()))?;
    for byte in path.bytes() {
        if byte.is_ascii_alphanumeric() || b"/:-_.".contains(&byte) {
            uri.push(char::from(byte));
        } else {
            // Paths can contain SQLite URI delimiters, including '%' itself.
            write!(uri, "%{byte:02X}").expect("writing to a String");
        }
    }
    uri.push_str("?mode=ro");
    if immutable {
        uri.push_str("&immutable=1");
    }
    let conn = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    Ok(conn)
}

fn integrity_problems(conn: &Connection) -> rusqlite::Result<u64> {
    let mut stmt = conn.prepare("PRAGMA quick_check")?;
    let mut rows = stmt.query([])?;
    let mut problems = 0;
    let mut saw_ok = false;
    while let Some(row) = rows.next()? {
        if row.get::<_, String>(0)? == "ok" {
            saw_ok = true;
        } else {
            problems += 1;
        }
    }
    Ok(if saw_ok { problems } else { problems.max(1) })
}

fn scratch_root(path: &Path) -> io::Result<PathBuf> {
    let path = std::path::absolute(path)?;
    let path = match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => {
            fs::canonicalize(parent).map_or_else(|_| path.clone(), |dir| dir.join(name))
        }
        _ => path,
    };
    let key = blake3::hash(path.as_os_str().as_encoded_bytes());
    Ok(std::env::temp_dir().join(format!("cortexkit-basal-integrity-{key}")))
}

struct Snapshot {
    directory: PathBuf,
    _guard: Box<dyn LeaseHandle>,
}

fn remove_directory(path: &Path) -> io::Result<()> {
    match fs::remove_dir_all(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

impl Snapshot {
    fn lock(root: &Path) -> io::Result<Self> {
        cortexkit_lease::create_private_dir(root)?;
        let metadata = fs::symlink_metadata(root)?;
        if !metadata.is_dir() {
            return Err(io::Error::other(
                "the integrity scratch root is not a directory",
            ));
        }
        cortexkit_lease::verify_private(root).map_err(io::Error::other)?;
        let guard = FileLeaseStore::new(root)
            .acquire(&LeaseKey::new("basal", "scratch", "integrity"))
            .map_err(|error| match error {
                LeaseError::Io(error) => error,
                LeaseError::Held { .. } => io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "another integrity check is still using the scratch directory",
                ),
            })?;
        let directory = root.join("database-copy");
        // A killed checker drops its OS lock but cannot remove the database copy.
        remove_directory(&directory)?;
        Ok(Self {
            directory,
            _guard: guard,
        })
    }

    fn copy(&self, path: &Path) -> io::Result<PathBuf> {
        fn copy_private(source: &Path, destination: &Path) -> io::Result<()> {
            io::copy(
                &mut File::open(source)?,
                &mut cortexkit_lease::create_private_file(destination)?,
            )?;
            Ok(())
        }
        cortexkit_lease::create_private_dir(&self.directory)?;
        let copy = self.directory.join("db");
        copy_private(path, &copy)?;
        copy_private(&sidecar(path, "-wal"), &sidecar(&copy, "-wal"))?;
        Ok(copy)
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        let _ = remove_directory(&self.directory);
    }
}

pub(crate) fn cleanup_leftovers(path: &Path) -> io::Result<()> {
    let root = scratch_root(path)?;
    if root.join("database-copy").try_exists()? {
        drop(Snapshot::lock(&root)?);
    }
    Ok(())
}

/// Reads a stable database image, using a private copy if the WAL has frames.
pub(super) fn inspect<T>(
    path: &Path,
    before: &StoreStamp,
    read: impl FnOnce(&Connection) -> Result<T, CoreError>,
) -> Result<T, CoreError> {
    if !before.has_database() {
        return Err(CoreError::Store(
            "the database disappeared before inspection".into(),
        ));
    }
    let result = if before.has_wal() {
        // Immutable SQLite ignores the WAL. Keep its writes to the shared-memory
        // index (or any attempt to recover the WAL) off the original files.
        let copy = || -> io::Result<_> {
            let snapshot = Snapshot::lock(&scratch_root(path)?)?;
            let copy = snapshot.copy(path)?;
            Ok((snapshot, copy))
        };
        let (_snapshot, copy) = copy().map_err(StoreError::Io)?;
        before.require_unchanged(path)?;
        (|| {
            let conn = Connection::open_with_flags(copy, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            conn.pragma_update(None, "temp_store", "MEMORY")?;
            read(&conn)
        })()
    } else {
        open_immutable(path)
            .map_err(CoreError::from)
            .and_then(|conn| read(&conn))
    };
    before.require_unchanged(path)?;
    result
}

pub(super) fn check_integrity(path: &Path, before: &StoreStamp) -> Result<u64, CoreError> {
    inspect(path, before, |conn| {
        integrity_problems(conn).map_err(CoreError::from)
    })
}
