use super::{RestoreLock, canonical_folder, sibling_path};
use std::fs;
use std::io::{self, ErrorKind};
use std::path::Path;

fn acquire_error(data: &Path) -> io::Error {
    RestoreLock::acquire(data).err().expect("lock was acquired")
}

fn private_tempdir() -> tempfile::TempDir {
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o700));
    }
    builder.prefix("restore-lock-").tempdir().unwrap()
}

#[test]
fn stays_locked_through_absence_and_swap_until_drop() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("basal");
    let sibling = root.path().join(".basal.restore.lock");
    let held = RestoreLock::acquire(&data).unwrap();
    assert!(!data.exists());
    assert!(sibling.is_file());
    assert_eq!(acquire_error(&data).kind(), ErrorKind::WouldBlock);

    let staged = root.path().join("staged");
    let retired = root.path().join("retired");
    fs::create_dir(&data).unwrap();
    fs::create_dir(&staged).unwrap();
    assert_eq!(acquire_error(&data).kind(), ErrorKind::WouldBlock);
    fs::rename(&data, &retired).unwrap();
    assert_eq!(acquire_error(&data).kind(), ErrorKind::WouldBlock);
    fs::rename(&staged, &data).unwrap();
    assert_eq!(acquire_error(&data).kind(), ErrorKind::WouldBlock);
    assert_eq!(fs::read_dir(&data).unwrap().count(), 0);

    drop(held);
    assert!(sibling.is_file());
    fs::write(&sibling, b"leave existing bytes in place").unwrap();
    let held_again = RestoreLock::acquire(&data).unwrap();
    drop(held_again);
    assert_eq!(
        fs::read(&sibling).unwrap(),
        b"leave existing bytes in place"
    );
}

#[cfg(unix)]
#[test]
fn releases_while_a_duplicate_descriptor_is_still_open() {
    let root = private_tempdir();
    let data = root.path().join("basal");
    let held = RestoreLock::acquire(&data).unwrap();
    // Like a descriptor inherited through fork, this shares the open file description.
    let duplicate = held.file.try_clone_file_for_test().unwrap();
    assert_eq!(acquire_error(&data).kind(), ErrorKind::WouldBlock);

    drop(held);
    let reacquired = RestoreLock::acquire(&data)
        .expect("dropping the restore lock must unlock despite a duplicate descriptor");
    drop(duplicate);
    assert_eq!(acquire_error(&data).kind(), ErrorKind::WouldBlock);
    drop(reacquired);
}

#[cfg(unix)]
#[test]
fn store_keeps_the_lock_through_handover_and_releases_it_on_close() {
    use basal_core::{Durability, Store};

    let root = private_tempdir();
    let data = root.path().join("basal");
    let held = RestoreLock::acquire(&data).unwrap();
    let duplicate = held.file.try_clone_file_for_test().unwrap();
    let file = held.into_file();
    assert_eq!(acquire_error(&data).kind(), ErrorKind::WouldBlock);

    let store = Store::open_locked(
        &data.join("store.db"),
        Durability::throwaway(),
        file,
        || Ok(()),
    )
    .unwrap();
    assert_eq!(acquire_error(&data).kind(), ErrorKind::WouldBlock);
    drop(store);
    let reacquired = RestoreLock::acquire(&data)
        .expect("closing the store must unlock despite a duplicate descriptor");
    drop(duplicate);
    drop(reacquired);
}

#[cfg(unix)]
#[test]
fn failed_store_open_releases_the_lock_with_a_duplicate_descriptor() {
    use basal_core::{Durability, Store};

    let root = private_tempdir();
    let data = root.path().join("basal");
    fs::create_dir(&data).unwrap();
    let path = data.join("store.db");
    fs::write(&path, b"not a SQLite database").unwrap();
    let held = RestoreLock::acquire(&data).unwrap();
    let duplicate = held.file.try_clone_file_for_test().unwrap();

    assert!(
        Store::open_locked(&path, Durability::throwaway(), held.into_file(), || Ok(())).is_err()
    );
    let reacquired = RestoreLock::acquire(&data)
        .expect("a failed store open must unlock despite a duplicate descriptor");
    drop(duplicate);
    drop(reacquired);
}

#[test]
fn unrelated_folders_have_distinct_locks_and_keep_their_names() {
    let root = tempfile::tempdir().unwrap();
    let first = root.path().join("básal [A] & B");
    let second = root.path().join("básal [A] & C");
    let _first = RestoreLock::acquire(&first).unwrap();
    let _second = RestoreLock::acquire(&second).unwrap();
    assert!(root.path().join(".básal [A] & B.restore.lock").is_file());
    assert!(root.path().join(".básal [A] & C.restore.lock").is_file());
}

#[test]
fn handoff_siblings_keep_the_captured_spelling_after_move() {
    let root = private_tempdir();
    let parent = root.path().join("parent");
    let data = parent.join("basal");
    fs::create_dir_all(&data).unwrap();
    let alias = root.path().join("alias");
    link_directory(&alias, &parent);

    let held = RestoreLock::acquire(&alias.join("basal")).unwrap();
    let canonical = fs::canonicalize(&data).unwrap();
    let canonical_parent = canonical.parent().unwrap();
    fs::rename(&data, parent.join("moved")).unwrap();

    assert_eq!(held.canonical_folder(), canonical);
    assert_eq!(
        held.pending_path().unwrap(),
        canonical_parent.join(".basal.undo.pending")
    );
    assert_eq!(
        held.ready_path().unwrap(),
        canonical_parent.join(".basal.undo.ready")
    );
    fs::write(parent.join(".basal.undo.pending"), b"pending").unwrap();
    assert!(held.handoff_present().unwrap());
    assert!(!data.exists());
}

#[test]
fn handoff_check_fits_the_longest_lockable_leaf() {
    let root = private_tempdir();
    let leaf = "x".repeat(255 - ".restore.lock".len() - 1);
    let held = RestoreLock::acquire(&root.path().join(&leaf)).unwrap();
    assert!(!held.handoff_present().unwrap());
    assert!(RestoreLock::acquire(&root.path().join(format!("{leaf}x"))).is_err());
}

#[test]
fn handoff_check_ignores_temporary_and_retired_names() {
    let root = private_tempdir();
    let held = RestoreLock::acquire(&root.path().join("basal")).unwrap();
    let temporary = root.path().join(".basal.undo.pending.tmp");
    let retired = root.path().join(".basal.undo.ready.retired");
    fs::write(&temporary, b"temporary").unwrap();
    fs::write(&retired, b"retired").unwrap();

    assert!(!held.handoff_present().unwrap());
    assert_eq!(fs::read(&temporary).unwrap(), b"temporary");
    assert_eq!(fs::read(&retired).unwrap(), b"retired");
}

#[test]
fn refuses_missing_parent_and_non_directory_data() {
    let root = tempfile::tempdir().unwrap();
    let parent = root.path().join("missing");
    assert_eq!(
        acquire_error(&parent.join("basal")).kind(),
        ErrorKind::NotFound
    );
    assert!(!parent.exists());

    let data = root.path().join("basal");
    fs::write(&data, b"not a directory").unwrap();
    assert_eq!(acquire_error(&data).kind(), ErrorKind::InvalidInput);
    assert!(!root.path().join(".basal.restore.lock").exists());
}

#[test]
fn refuses_directory_at_lock_path() {
    let root = tempfile::tempdir().unwrap();
    let sibling = root.path().join(".basal.restore.lock");
    fs::create_dir(&sibling).unwrap();
    let _error = acquire_error(&root.path().join("basal"));
    assert!(sibling.is_dir());
}

#[test]
fn refuses_linked_data_leaf_but_resolves_alias_of_trusted_parent() {
    let root = tempfile::tempdir().unwrap();
    let parent = root.path().join("parent");
    let data = parent.join("basal");
    fs::create_dir(&parent).unwrap();
    fs::create_dir(&data).unwrap();
    let linked_data = root.path().join("linked-data");
    link_directory(&linked_data, &data);
    assert_eq!(acquire_error(&linked_data).kind(), ErrorKind::InvalidInput);
    assert_eq!(
        acquire_error(&linked_data.join("")).kind(),
        ErrorKind::InvalidInput
    );
    assert!(!root.path().join(".linked-data.restore.lock").exists());
    assert!(!parent.join(".basal.restore.lock").exists());

    let linked_parent = root.path().join("linked-parent");
    link_directory(&linked_parent, &parent);
    let alias = linked_parent.join("basal");
    let lock_path =
        |path| sibling_path(&canonical_folder(path, false).unwrap(), ".restore.lock").unwrap();
    assert_eq!(lock_path(&alias), lock_path(&data));
    let _held = RestoreLock::acquire(&data).unwrap();
    assert_eq!(acquire_error(&alias).kind(), ErrorKind::WouldBlock);
}

#[cfg(unix)]
fn link_directory(link: &Path, target: &Path) {
    std::os::unix::fs::symlink(target, link).unwrap();
}

#[cfg(windows)]
fn link_directory(link: &Path, target: &Path) {
    // Directory junctions don't need Developer Mode or symlink privileges.
    let output = std::process::Command::new("cmd.exe")
        .args(["/d", "/c", "mklink", "/J"])
        .arg(link)
        .arg(target)
        .output()
        .unwrap();
    assert!(output.status.success(), "mklink /J failed: {output:?}");
}

#[cfg(unix)]
mod unix {
    use super::*;
    use std::ffi::{CString, OsStr};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn handoff_check_propagates_metadata_errors_other_than_not_found() {
        let root = private_tempdir();
        let parent = root.path().join("parent");
        fs::create_dir(&parent).unwrap();
        let held = RestoreLock::acquire(&parent.join("basal")).unwrap();

        // Replace the parent with a file so stat fails even when run as root.
        fs::rename(&parent, root.path().join("moved")).unwrap();
        fs::write(&parent, b"not a parent").unwrap();
        assert_eq!(
            held.handoff_present().unwrap_err().kind(),
            ErrorKind::NotADirectory
        );
    }

    #[test]
    fn new_lock_is_private_and_existing_broad_mode_is_repaired() {
        let root = tempfile::tempdir().unwrap();
        #[cfg(target_os = "linux")]
        let (data_name, lock_name) = (
            OsStr::from_bytes(b"basal-\xff"),
            OsStr::from_bytes(b".basal-\xff.restore.lock"),
        );
        #[cfg(not(target_os = "linux"))]
        let (data_name, lock_name) = (OsStr::new("basal"), OsStr::new(".basal.restore.lock"));
        let data = root.path().join(data_name);
        let sibling = root.path().join(lock_name);
        drop(RestoreLock::acquire(&data).unwrap());
        assert_eq!(
            fs::metadata(&sibling).unwrap().permissions().mode() & 0o777,
            0o600
        );
        fs::set_permissions(&sibling, fs::Permissions::from_mode(0o644)).unwrap();
        let lock = RestoreLock::acquire(&data).unwrap();
        assert_eq!(
            fs::metadata(&sibling).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(acquire_error(&data).kind(), ErrorKind::WouldBlock);
        drop(lock);
    }

    #[test]
    fn refuses_symbolic_and_hard_link_lock_files() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("basal");
        let sibling = root.path().join(".basal.restore.lock");
        let target = root.path().join("ordinary");
        fs::write(&target, b"untouched").unwrap();
        fs::set_permissions(&target, fs::Permissions::from_mode(0o644)).unwrap();

        symlink(&target, &sibling).unwrap();
        assert_eq!(acquire_error(&data).kind(), ErrorKind::PermissionDenied);
        fs::remove_file(&sibling).unwrap();

        fs::hard_link(&target, &sibling).unwrap();
        assert_eq!(acquire_error(&data).kind(), ErrorKind::PermissionDenied);
        assert_eq!(fs::read(&target).unwrap(), b"untouched");
        assert_eq!(
            fs::metadata(&target).unwrap().permissions().mode() & 0o777,
            0o644
        );
    }

    #[test]
    fn refuses_fifo_at_lock_path() {
        let root = tempfile::tempdir().unwrap();
        let sibling = root.path().join(".basal.restore.lock");
        let path = CString::new(sibling.as_os_str().as_bytes()).unwrap();
        // SAFETY: path is a NUL-terminated name in the isolated test directory.
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
        assert_eq!(
            acquire_error(&root.path().join("basal")).kind(),
            ErrorKind::PermissionDenied
        );
    }
}

#[cfg(windows)]
mod windows {
    use super::*;
    use std::ffi::OsString;
    use std::os::windows::ffi::{OsStrExt, OsStringExt};
    use std::path::PathBuf;
    use std::process::Command;
    use subc_os::windows_acl::verify_owner_only;
    use windows_sys::Win32::Storage::FileSystem::GetShortPathNameW;

    #[test]
    fn new_lock_is_private_and_existing_broad_dacl_is_repaired() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("basal");
        let sibling = root.path().join(".basal.restore.lock");
        drop(RestoreLock::acquire(&data).unwrap());
        verify_owner_only(&fs::File::open(&sibling).unwrap()).unwrap();

        grant_read_to_everyone(&sibling);
        assert!(verify_owner_only(&fs::File::open(&sibling).unwrap()).is_err());
        let lock = RestoreLock::acquire(&data).unwrap();
        verify_owner_only(&fs::File::open(&sibling).unwrap()).unwrap();
        assert_eq!(acquire_error(&data).kind(), ErrorKind::WouldBlock);
        drop(lock);
    }

    fn grant_read_to_everyone(path: &Path) {
        let output = Command::new("icacls.exe")
            .arg(path)
            .args(["/grant", "*S-1-1-0:(R)"])
            .output()
            .unwrap();
        assert!(output.status.success(), "icacls grant failed: {output:?}");
    }

    #[test]
    fn refuses_hard_link_at_lock_path_without_repairing_dacl() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("basal");
        let sibling = root.path().join(".basal.restore.lock");
        let target = root.path().join("other-name");
        drop(RestoreLock::acquire(&data).unwrap());
        grant_read_to_everyone(&sibling);
        fs::hard_link(&sibling, &target).unwrap();
        assert_eq!(acquire_error(&data).kind(), ErrorKind::PermissionDenied);
        fs::remove_file(&sibling).unwrap();
        assert!(verify_owner_only(&fs::File::open(target).unwrap()).is_err());
    }

    #[test]
    fn refuses_junction_at_lock_path() {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("ordinary");
        let sibling = root.path().join(".basal.restore.lock");
        fs::create_dir(&target).unwrap();
        link_directory(&sibling, &target);
        let _error = acquire_error(&root.path().join("basal"));
        assert!(target.is_dir());
    }

    #[test]
    fn existing_short_name_uses_the_long_name_lock() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("basal long directory name");
        fs::create_dir(&data).unwrap();
        let wide: Vec<u16> = data.as_os_str().encode_wide().chain([0]).collect();
        // SAFETY: wide is NUL-terminated; a null output and length zero query the size.
        let size = unsafe { GetShortPathNameW(wide.as_ptr(), std::ptr::null_mut(), 0) };
        assert_ne!(size, 0, "GetShortPathNameW: {}", io::Error::last_os_error());
        let mut short = vec![0; size as usize];
        // SAFETY: short is writable and its length matches the size passed to Windows.
        let written = unsafe { GetShortPathNameW(wide.as_ptr(), short.as_mut_ptr(), size) };
        assert!(
            written > 0 && written < size,
            "GetShortPathNameW: {}",
            io::Error::last_os_error()
        );
        let alias = PathBuf::from(OsString::from_wide(&short[..written as usize]));
        if alias.file_name() == data.file_name() {
            eprintln!("8.3 alias unavailable on the temporary volume");
            return;
        }
        let held = RestoreLock::acquire(&alias).unwrap();
        assert!(
            root.path()
                .join(".basal long directory name.restore.lock")
                .is_file()
        );
        assert_eq!(
            held.pending_path().unwrap(),
            fs::canonicalize(root.path())
                .unwrap()
                .join(".basal long directory name.undo.pending")
        );
        assert_eq!(acquire_error(&data).kind(), ErrorKind::WouldBlock);
    }
}
