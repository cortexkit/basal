//! A permanent sibling lock for startup and stopped restore. A restore may
//! replace the data directory, but both callers must keep locking the same file.

use std::ffi::{OsStr, OsString};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

/// Exclusive ownership of the restore lock until this guard is dropped.
#[must_use = "dropping the guard releases the restore lock"]
pub struct RestoreLock {
    file: File,
}

impl RestoreLock {
    pub(crate) fn into_file(self) -> File {
        self.file
    }

    /// Locks `.<folder name>.restore.lock` next to `data_folder` without waiting.
    ///
    /// The caller supplies an absolute, clean directory path whose parent is
    /// trusted, stable, and already exists. The data directory may be absent.
    /// Contention returns [`ErrorKind::WouldBlock`]. Dropping the guard closes
    /// the file without removing it.
    pub fn acquire(data_folder: &Path) -> io::Result<Self> {
        let file = open_private(&lock_path(data_folder)?)?;
        match file.try_lock() {
            Ok(()) => Ok(Self { file }),
            Err(TryLockError::WouldBlock) => Err(ErrorKind::WouldBlock.into()),
            Err(TryLockError::Error(error)) => Err(error),
        }
    }
}

fn invalid_folder() -> io::Error {
    io::Error::new(
        ErrorKind::InvalidInput,
        "expected an ordinary data directory",
    )
}

fn parent_and_leaf(path: &Path) -> io::Result<(&Path, &OsStr)> {
    path.parent()
        .zip(path.file_name())
        .ok_or_else(invalid_folder)
}

fn lock_path(data_folder: &Path) -> io::Result<PathBuf> {
    if !data_folder.is_absolute() {
        return Err(invalid_folder());
    }
    let (parent, leaf) = parent_and_leaf(data_folder)?;
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;

        // A colon in a leaf would select an alternate stream, not a sibling file.
        if leaf.encode_wide().any(|unit| unit == u16::from(b':')) {
            return Err(invalid_folder());
        }
    }
    // A trailing separator can make a no-follow stat follow a directory link.
    let data_folder = parent.join(leaf);
    let folder = match fs::symlink_metadata(&data_folder) {
        Ok(metadata) if ordinary_directory(&metadata) => {
            // In particular, expand Windows 8.3 aliases before deriving the lock name.
            fs::canonicalize(&data_folder)?
        }
        Ok(_) => return Err(invalid_folder()),
        Err(error) if error.kind() == ErrorKind::NotFound => fs::canonicalize(parent)?.join(leaf),
        Err(error) => return Err(error),
    };
    let (parent, leaf) = parent_and_leaf(&folder)?;
    let mut name = OsString::from(".");
    name.push(leaf);
    name.push(".restore.lock");
    Ok(parent.join(name))
}

fn ordinary_directory(metadata: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;

        if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return false;
        }
    }
    metadata.is_dir()
}

#[cfg(unix)]
fn open_private(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

    let invalid_lock = || {
        io::Error::new(
            ErrorKind::PermissionDenied,
            "restore lock is not a private regular file",
        )
    };
    // Refuse special files before opening them. Also check the opened handle
    // so the check applies to the actual file being locked.
    match fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.is_file() => return Err(invalid_lock()),
        Ok(_) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY)
        .open(path)?;
    let metadata = file.metadata()?;
    // SAFETY: geteuid has no arguments and returns the effective user ID.
    let owner = unsafe { libc::geteuid() };
    if !metadata.is_file()
        || metadata.uid() != owner
        || metadata.mode() & 0o077 != 0
        || metadata.nlink() != 1
    {
        return Err(invalid_lock());
    }
    Ok(file)
}

#[cfg(windows)]
fn open_private(path: &Path) -> io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    use subc_os::windows_acl::{create_private_file, verify_owner_only};
    use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;

    let file = match create_private_file(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::AlreadyExists => OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?,
        Err(error) => return Err(error),
    };
    // Validate the opened handle, including ordinary disk file type and no
    // reparse point, without rewriting the existing access-control list.
    verify_owner_only(&file)?;
    Ok(file)
}

#[cfg(test)]
#[path = "restore_lock_tests.rs"]
mod tests;
