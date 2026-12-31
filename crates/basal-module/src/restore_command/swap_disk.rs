use std::fs::{self, File, Metadata};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use basal_core::Durability;

use super::is_link_or_reparse;

#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub(in super::super) enum Operation {
    Rename,
    SyncFile,
    SyncParent,
    OpenInspection,
    CloseInspection,
    RemoveRetired,
    CreateUndoStage,
    RemoveUndoStageEntry,
    RemoveUndoStage,
    MigrateUndoStage,
    SyncUndoDirectory,
    ApplyUndoEffects,
    CheckpointUndoStage,
    RemoveEmptyOriginal,
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub(in super::super) enum Edge {
    Before,
    After,
}

pub(in super::super) trait Observe {
    fn observe(&mut self, operation: Operation, edge: Edge, path: &Path) -> io::Result<()>;

    fn worked(&mut self) {}
}
impl<F: FnMut(Operation, Edge, &Path) -> io::Result<()>> Observe for F {
    fn observe(&mut self, operation: Operation, edge: Edge, path: &Path) -> io::Result<()> {
        self(operation, edge, path)
    }
}

pub(in super::super) struct ReportProgress<F>(pub F);

impl<F: FnMut()> Observe for ReportProgress<F> {
    fn observe(&mut self, _: Operation, _: Edge, _: &Path) -> io::Result<()> {
        Ok(())
    }

    fn worked(&mut self) {
        (self.0)();
    }
}

pub(in super::super) fn unobserved(_: Operation, _: Edge, _: &Path) -> io::Result<()> {
    Ok(())
}

pub(super) fn observe<T>(
    observer: &mut impl Observe,
    operation: Operation,
    path: &Path,
    action: impl FnOnce() -> io::Result<T>,
) -> io::Result<T> {
    observe_with(observer, operation, path, action, std::convert::identity)
}

pub(super) fn observe_with<T, E>(
    observer: &mut impl Observe,
    operation: Operation,
    path: &Path,
    action: impl FnOnce() -> Result<T, E>,
    io_error: impl Fn(io::Error) -> E,
) -> Result<T, E> {
    observer
        .observe(operation, Edge::Before, path)
        .map_err(&io_error)?;
    let result = action()?;
    observer
        .observe(operation, Edge::After, path)
        .map_err(io_error)?;
    Ok(result)
}

fn leaf_path(path: &Path) -> io::Result<PathBuf> {
    // A trailing separator can hide a directory symlink from a no-follow stat.
    path.parent()
        .zip(path.file_name())
        .map(|(parent, leaf)| parent.join(leaf))
        .ok_or_else(|| ErrorKind::InvalidInput.into())
}

fn directory_metadata(path: &Path) -> io::Result<Metadata> {
    let metadata = fs::symlink_metadata(leaf_path(path)?)?;
    if !metadata.is_dir() || is_link_or_reparse(&metadata) {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(metadata)
}

pub(super) fn directory_present(path: &Path) -> io::Result<bool> {
    match directory_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub(super) fn check_private_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;

        let metadata = directory_metadata(path)?;
        // SAFETY: geteuid has no arguments or memory access.
        let owner = unsafe { libc::geteuid() };
        if metadata.uid() != owner || metadata.mode() & 0o077 != 0 {
            return Err(ErrorKind::PermissionDenied.into());
        }
    }
    #[cfg(windows)]
    {
        directory_metadata(path)?;
        subc_os::windows_acl::verify_private_dir(&leaf_path(path)?)?;
    }
    Ok(())
}

pub(super) fn move_directory(
    from: &Path,
    to: &Path,
    observer: &mut impl Observe,
) -> io::Result<()> {
    let from = leaf_path(from)?;
    let to = leaf_path(to)?;
    directory_metadata(&from)?;
    publish(&from, &to, observer)
}

pub(super) fn publish(from: &Path, to: &Path, observer: &mut impl Observe) -> io::Result<()> {
    observe(observer, Operation::Rename, to, || {
        rename_to_empty_name(from, to)
    })?;
    // Sync the new name before the disappearance of the old one. A record is
    // published within one directory, which needs only one sync.
    sync_parent(to, observer)?;
    if from.parent() != to.parent() {
        sync_parent(from, observer)?;
    }
    Ok(())
}

pub(super) fn sync_parent(path: &Path, observer: &mut impl Observe) -> io::Result<()> {
    observe(observer, Operation::SyncParent, path, || {
        sync_directory_inner(path.parent().ok_or(ErrorKind::InvalidInput)?)
    })
}

pub(super) fn sync_directory(path: &Path, observer: &mut impl Observe) -> io::Result<()> {
    observe(observer, Operation::SyncUndoDirectory, path, || {
        sync_directory_inner(path)
    })
}

fn sync_directory_inner(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    sync_file(&File::open(path)?)?;
    // MoveFileExW supplies the write-through guarantee on Windows.
    #[cfg(windows)]
    let _ = path;
    Ok(())
}

pub(in super::super) fn sync_file(file: &File) -> io::Result<()> {
    #[cfg(test)]
    if !super::super::test_support::real_flush() {
        return Ok(());
    }
    file.sync_all()
}

pub(in super::super) fn sqlite_durability() -> Durability {
    #[cfg(test)]
    {
        super::super::test_support::sqlite_durability()
    }
    #[cfg(not(test))]
    {
        Durability::default()
    }
}

pub(in super::super) fn checkpoint_pragmas() -> &'static str {
    #[cfg(test)]
    if !super::super::test_support::real_flush() {
        return super::super::test_support::NO_SYNC_PRAGMAS;
    }
    "PRAGMA synchronous=FULL; PRAGMA fullfsync=ON;"
}

#[cfg(unix)]
pub(super) fn create_record(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;

    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
}

#[cfg(windows)]
pub(super) fn create_record(path: &Path) -> io::Result<File> {
    subc_os::windows_acl::create_private_file(path)
}

#[cfg(unix)]
pub(super) fn check_private_record(file: &File) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;

    let metadata = file.metadata()?;
    // SAFETY: geteuid has no arguments or memory access.
    let owner = unsafe { libc::geteuid() };
    if metadata.uid() != owner || metadata.mode() & 0o077 != 0 {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(())
}

#[cfg(windows)]
pub(super) fn check_private_record(file: &File) -> io::Result<()> {
    subc_os::windows_acl::verify_owner_only(file).map_err(|error| {
        if error.kind() == ErrorKind::PermissionDenied {
            ErrorKind::InvalidData.into()
        } else {
            error
        }
    })
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn rename_to_empty_name(from: &Path, to: &Path) -> io::Result<()> {
    use std::ffi::CString;

    let c_path = |path: &Path| {
        CString::new(path.as_os_str().as_encoded_bytes()).map_err(|_| ErrorKind::InvalidInput)
    };
    let from = c_path(from)?;
    let to = c_path(to)?;
    #[cfg(target_os = "linux")]
    // SAFETY: Both NUL-terminated paths stay live during the synchronous call.
    let status = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            from.as_ptr(),
            libc::AT_FDCWD,
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    #[cfg(target_os = "macos")]
    // SAFETY: Both NUL-terminated paths stay live during the synchronous call.
    let status = unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL) };
    if status != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(windows)]
fn rename_to_empty_name(from: &Path, to: &Path) -> io::Result<()> {
    subc_os::durable_move_to_new_name(from, to)
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
fn rename_to_empty_name(_from: &Path, _to: &Path) -> io::Result<()> {
    Err(ErrorKind::Unsupported.into())
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use basal_core::Store;

    use super::*;
    use crate::restore_command::stage::checkpoint;
    use crate::restore_command::test_support::{private_tempdir, with_real_flush};

    #[test]
    fn writes_and_flushes_a_restore_record() {
        with_real_flush(|| {
            let folder = private_tempdir();
            let path = folder.path().join("record");
            let mut file = create_record(&path).unwrap();
            file.write_all(b"restore record").unwrap();
            sync_file(&file).unwrap();
            drop(file);
            assert_eq!(fs::read(path).unwrap(), b"restore record");
        });
    }

    #[cfg(unix)]
    #[test]
    fn flushes_a_restore_directory_entry() {
        with_real_flush(|| {
            let folder = private_tempdir();
            let entry = folder.path().join("new-directory");
            fs::create_dir(&entry).unwrap();
            sync_parent(&entry, &mut unobserved).unwrap();
            assert!(entry.is_dir());
        });
    }

    #[test]
    fn commits_and_checkpoints_a_restore_store_with_full_sync() {
        with_real_flush(|| {
            let folder = private_tempdir();
            let path = folder.path().join("store.db");
            let store = Store::open(&path, sqlite_durability()).unwrap();
            let settings: (i64, i64) = store
                .write(|tx| {
                    tx.execute_batch("CREATE TABLE flush_test (value INTEGER)")?;
                    Ok((
                        tx.pragma_query_value(None, "synchronous", |row| row.get(0))?,
                        tx.pragma_query_value(None, "fullfsync", |row| row.get(0))?,
                    ))
                })
                .unwrap();
            assert_eq!(settings, (2, 1));
            drop(store);
            checkpoint(&path).unwrap();
        });
    }
}
