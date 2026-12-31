//! A permanent sibling lock for startup and stopped restore. A restore may
//! replace the data directory, but both callers must keep locking the same file.

use std::ffi::{OsStr, OsString};
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use basal_core::store::RestoreLockFile;

pub const UNDO_PENDING_SENTENCE: &str = "Undo isn't finished. Run the same Undo again.";

/// Exclusive ownership of the restore lock until this guard is dropped.
#[must_use = "dropping the guard releases the restore lock"]
pub struct RestoreLock {
    file: RestoreLockFile,
    folder: PathBuf,
    canonical_leaf_supplied: bool,
}

pub(crate) enum LockAttempt {
    Locked(RestoreLock),
    UnwritableParent { folder: PathBuf, error: io::Error },
}

impl RestoreLock {
    pub(crate) fn into_file(self) -> RestoreLockFile {
        self.file
    }

    pub(crate) fn canonical_folder(&self) -> &Path {
        &self.folder
    }

    pub(crate) fn pending_path(&self) -> io::Result<PathBuf> {
        sibling_path(self.canonical_folder(), ".undo.pending")
    }

    pub(crate) fn ready_path(&self) -> io::Result<PathBuf> {
        sibling_path(self.canonical_folder(), ".undo.ready")
    }

    pub(crate) fn handoff_present(&self) -> io::Result<bool> {
        handoff_present(self.canonical_folder())
    }

    pub(crate) fn check_publication_leaf(&self) -> io::Result<()> {
        // Once the destination is absent, a new lock has only the supplied leaf
        // to reconstruct its sibling names. An alias cannot do that reliably.
        if self.canonical_leaf_supplied {
            Ok(())
        } else {
            Err(ErrorKind::InvalidInput.into())
        }
    }

    /// Locks `.<folder name>.restore.lock` next to `data_folder` without waiting.
    ///
    /// The caller supplies an absolute, clean directory path whose parent is
    /// trusted, stable, and already exists. The data directory may be absent.
    /// Contention returns [`ErrorKind::WouldBlock`]. Dropping the guard releases
    /// the lock without removing the file.
    pub fn acquire(data_folder: &Path) -> io::Result<Self> {
        match Self::acquire_for_command(data_folder)? {
            LockAttempt::Locked(lock) => Ok(lock),
            LockAttempt::UnwritableParent { error, .. } => Err(error),
        }
    }

    pub(crate) fn acquire_for_command(data_folder: &Path) -> io::Result<LockAttempt> {
        Self::acquire_resolved(data_folder, false)
    }

    pub(crate) fn acquire_for_startup(data_folder: &Path) -> io::Result<LockAttempt> {
        Self::acquire_resolved(data_folder, true)
    }

    fn acquire_resolved(data_folder: &Path, follow_link: bool) -> io::Result<LockAttempt> {
        let folder = canonical_folder(data_folder, follow_link)?;
        let path = sibling_path(&folder, ".restore.lock")?;
        let file = match open_private(&path) {
            Ok(file) => file,
            Err(error) if creation_denied(&error) && matches!(name_exists(&path), Ok(false)) => {
                // A failed open of an existing lock, or an inaccessible name
                // whose absence can't be confirmed, must still block startup.
                return Ok(LockAttempt::UnwritableParent { folder, error });
            }
            Err(error) => return Err(error),
        };
        Ok(LockAttempt::Locked(Self {
            file: RestoreLockFile::try_lock(file)?,
            canonical_leaf_supplied: data_folder.file_name() == folder.file_name(),
            folder,
        }))
    }
}

fn creation_denied(error: &io::Error) -> bool {
    #[cfg(windows)]
    if error.raw_os_error() == Some(windows_sys::Win32::Foundation::ERROR_WRITE_PROTECT as i32) {
        return true;
    }
    matches!(
        error.kind(),
        ErrorKind::PermissionDenied | ErrorKind::ReadOnlyFilesystem
    )
}

/// Check the names without opening or following either record.
pub(crate) fn handoff_present(folder: &Path) -> io::Result<bool> {
    Ok(name_exists(&sibling_path(folder, ".undo.pending")?)?
        || name_exists(&sibling_path(folder, ".undo.ready")?)?)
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

fn canonical_folder(data_folder: &Path, follow_link: bool) -> io::Result<PathBuf> {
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
    match fs::symlink_metadata(&data_folder) {
        Ok(metadata) if ordinary_directory(&metadata) => {
            // In particular, expand Windows 8.3 aliases before deriving the lock name.
            fs::canonicalize(&data_folder)
        }
        Ok(_) if follow_link => {
            let target = fs::canonicalize(&data_folder)?;
            if ordinary_directory(&fs::symlink_metadata(&target)?) {
                Ok(target)
            } else {
                Err(invalid_folder())
            }
        }
        Ok(_) => Err(invalid_folder()),
        Err(error) if error.kind() == ErrorKind::NotFound => {
            Ok(fs::canonicalize(parent)?.join(leaf))
        }
        Err(error) => Err(error),
    }
}

fn sibling_path(folder: &Path, suffix: &str) -> io::Result<PathBuf> {
    let (parent, leaf) = parent_and_leaf(folder)?;
    let mut name = OsString::from(".");
    name.push(leaf);
    name.push(suffix);
    Ok(parent.join(name))
}

fn name_exists(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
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
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};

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
    if !metadata.is_file() || metadata.uid() != owner || metadata.nlink() != 1 {
        return Err(invalid_lock());
    }
    if metadata.mode() & 0o077 != 0 {
        file.set_permissions(fs::Permissions::from_mode(metadata.mode() & 0o700))?;
    }
    Ok(file)
}

#[cfg(windows)]
fn open_private(path: &Path) -> io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    use std::os::windows::io::AsRawHandle;
    use subc_os::windows_acl::{create_private_file, verify_owner_only};
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT,
        FILE_FLAG_OPEN_REPARSE_POINT, FILE_TYPE_DISK, GetFileInformationByHandle, GetFileType,
    };

    let file = match create_private_file(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::AlreadyExists => OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?,
        Err(error) => return Err(error),
    };
    let handle = file.as_raw_handle();
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: the File owns the open handle, and info is writable for the call.
    let is_private_file_shape = unsafe {
        GetFileType(handle) == FILE_TYPE_DISK && GetFileInformationByHandle(handle, &mut info) != 0
    } && info.dwFileAttributes
        & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)
        == 0
        && info.nNumberOfLinks == 1;
    if !is_private_file_shape {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "restore lock is not a private regular file",
        ));
    }
    if verify_owner_only(&file).is_err() {
        let _ = cortexkit_lease::protect_file(path);
        // The name might have changed; verify the handle we will actually lock.
        verify_owner_only(&file)?;
    }
    Ok(file)
}

#[cfg(test)]
#[path = "restore_lock_tests.rs"]
mod tests;
