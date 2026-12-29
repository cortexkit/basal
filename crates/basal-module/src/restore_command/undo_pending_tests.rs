use std::io::Write;

use basal_core::{Durability, Store};
use sha2::{Digest, Sha256};

use super::disk::{Edge, Operation, unobserved};
use super::*;
use crate::restore_command::handoff::STORE_FILE;
use crate::restore_command::inventory::tests::seed_wal_with;
use crate::restore_command::inventory::undo_bindings::capture_outgoing;
use crate::restore_command::swap::path_identity;
use crate::restore_command::test_support::{PRIVATE_NOTE, RUN_ID, private_tempdir, snapshot};
use crate::restore_command::undo_handoff::{HANDOFF_RECORD_LIMIT, tests::capture};

fn seed(data: &Path) {
    fs::create_dir(data).unwrap();
    drop(Store::open(data.join(STORE_FILE), Durability::default()).unwrap());
}

fn capture_store<'lock>(
    lock: &'lock RestoreLock,
    count: usize,
    extra: usize,
) -> CapturedOutgoing<'lock> {
    let undo = lock.canonical_folder().with_file_name("undo");
    capture_outgoing(lock, &undo, |_| Ok(capture(count, extra))).unwrap()
}

fn binding(lock: &RestoreLock, intent: IntentDigest) -> StepBinding<'static> {
    StepBinding {
        run_id: RUN_ID,
        intent,
        destination: DestinationDigest::of_canonical_path(lock.canonical_folder()),
    }
}

fn window() -> CaptureWindow {
    CaptureWindow {
        restored_at_ms: 10,
        undone_at_ms: 20,
    }
}

fn intent() -> IntentDigest {
    IntentDigest::of_bytes(b"intent fixture")
}

fn publish<'lock>(
    captured: CapturedOutgoing<'lock>,
    observer: &mut impl disk::Observe,
) -> io::Result<OpenedHandoff<'lock>> {
    let step = binding(captured.lock(), intent());
    publish_pending(captured, step, window(), Original::Absent {}, observer)
}

fn refused<T>(result: io::Result<T>) -> ErrorKind {
    let error = result.err().expect("expected a pending record refusal");
    let text = format!("{error} {error:?}");
    for private in [PRIVATE_NOTE, RUN_ID, "private-restore-"] {
        assert!(!text.contains(private), "refusal leaked fixture contents");
    }
    error.kind()
}

#[test]
fn publishes_with_canonical_binding_and_reopens_with_destination_absent() {
    let root = private_tempdir();
    let data = root.path().join(".").join(PRIVATE_NOTE);
    seed(&data);
    let lock = RestoreLock::acquire(&data).unwrap();
    let spelling = path_identity(&data);
    assert_ne!(spelling, path_identity(lock.canonical_folder()));
    let intent = IntentDigest::of_bytes(format!("{{\"path_identity\":\"{spelling}\"}}").as_bytes());
    let published = publish_pending(
        capture_store(&lock, 0, 0),
        binding(&lock, intent),
        window(),
        Original::Absent {},
        &mut unobserved,
    )
    .unwrap();
    let path = lock.pending_path().unwrap();
    let opened = File::open(&path).unwrap();
    disk::check_private_record(&opened).unwrap();
    assert_eq!(file_location(&opened).unwrap().1, 1);
    let bytes = fs::read(&path).unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains(PRIVATE_NOTE));
    assert_eq!(
        serde_json::to_value(published.digest()).unwrap(),
        format!("{:x}", Sha256::digest(&bytes))
    );
    let exchange = published.record().apply_inputs().exchange_id.to_owned();
    let digest = published.digest();
    drop(published);
    drop(opened);
    fs::rename(&data, root.path().join("taken-back")).unwrap();
    drop(lock);

    let retry = RestoreLock::acquire(&data).unwrap();
    assert!(!data.exists());
    assert_eq!(path, retry.pending_path().unwrap());
    let reopened = reopen_pending(&retry, RUN_ID, intent).unwrap();
    assert_eq!(reopened.record().apply_inputs().exchange_id, exchange);
    assert!(reopened.digest() == digest);
}

#[test]
fn longest_lockable_leaf_publishes_beside_stale_temporaries() {
    let root = private_tempdir();
    let data = root
        .path()
        .join("x".repeat(255 - ".restore.lock".len() - 1));
    let short = root.path().join("short");
    seed(&short);
    fs::rename(short, &data).unwrap();
    let lock = RestoreLock::acquire(&data).unwrap();
    let stale = root.path().join(".u-0123456789ab");
    fs::write(&stale, PRIVATE_NOTE).unwrap();
    assert!(!lock.handoff_present().unwrap());

    let mut observe = |operation, _, path: &Path| {
        if operation == Operation::SyncFile {
            assert!(path.file_name().unwrap().len() <= ".restore.lock".len() + 2);
            assert!(path != stale);
        }
        Ok(())
    };
    publish(capture_store(&lock, 0, 0), &mut observe).unwrap();
    assert_eq!(fs::read_to_string(stale).unwrap(), PRIVATE_NOTE);
    reopen_pending(&lock, RUN_ID, intent()).unwrap();
}

#[test]
fn longest_lockable_leaf_allows_retirement_even_if_cleanup_stops() {
    // The file names must fit even when the full path would exceed SQLite's
    // Windows limit. Open the database before moving it to the long path.
    for stop_cleanup in [false, true] {
        let root = private_tempdir();
        let data = root
            .path()
            .join("x".repeat(255 - ".restore.lock".len() - 1));
        let short = root.path().join("short");
        seed(&short);
        fs::rename(short, &data).unwrap();
        let lock = RestoreLock::acquire(&data).unwrap();
        let pending = lock.pending_path().unwrap();
        let ready = lock.ready_path().unwrap();
        let digest = publish(capture_store(&lock, 0, 0), &mut unobserved)
            .unwrap()
            .digest();
        disk::publish(&pending, &ready, &mut unobserved).unwrap();
        let mut retired = None;
        let opened = reopen_ready(&lock).unwrap();
        assert!(opened.digest() == digest);
        opened
            .retire_ready(&mut |op, edge, path: &Path| {
                if op == Operation::RemoveRetired && edge == Edge::Before {
                    assert_eq!(path.parent(), ready.parent());
                    assert!(path.file_name().unwrap().len() <= ".restore.lock".len() + 2);
                    retired = Some(path.to_owned());
                    if stop_cleanup {
                        return Err(ErrorKind::Interrupted.into());
                    }
                }
                Ok(())
            })
            .unwrap();
        drop(opened);
        assert_eq!(retired.unwrap().try_exists().unwrap(), stop_cleanup);
        assert!(!lock.handoff_present().unwrap());
        drop(lock);
        let reopened = RestoreLock::acquire(&data).unwrap();
        assert!(!reopened.handoff_present().unwrap());
    }
}

#[test]
fn publication_enforces_inclusive_limit_before_creating_a_name() {
    let root = private_tempdir();
    let data = root.path().join("data");
    seed(&data);
    let lock = RestoreLock::acquire(&data).unwrap();
    let len = |count| {
        capture_store(&lock, count, 0)
            .into_handoff_record(binding(&lock, intent()), window(), Original::Absent {})
            .unwrap()
            .encode()
            .unwrap()
            .as_bytes()
            .len()
    };
    let base = len(0);
    // Each synthetic removal has the same width, with commas between records.
    let row_with_comma = len(1) - base + 1;
    let budget = HANDOFF_RECORD_LIMIT - base + 1;
    let (count, extra) = (budget / row_with_comma, budget % row_with_comma);

    let before = snapshot(root.path());
    let over = capture_store(&lock, count, extra + 1);
    assert_eq!(
        refused(publish(over, &mut unobserved)),
        ErrorKind::InvalidData
    );
    assert_eq!(before, snapshot(root.path()));
    assert!(!lock.handoff_present().unwrap());

    publish(capture_store(&lock, count, extra), &mut unobserved).unwrap();
    let path = lock.pending_path().unwrap();
    assert_eq!(
        fs::metadata(&path).unwrap().len(),
        HANDOFF_RECORD_LIMIT as u64
    );
    let reopened = reopen_pending(&lock, RUN_ID, intent()).unwrap();
    assert_eq!(reopened.record().effects().removals().len(), count);
    drop(reopened);
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(b" ")
        .unwrap();
    assert_eq!(
        refused(reopen_pending(&lock, RUN_ID, intent())),
        ErrorKind::InvalidData
    );
}

#[test]
fn publication_cuts_leave_only_admissible_pending_or_an_ignored_temporary() {
    for operation in [
        Operation::SyncFile,
        Operation::Rename,
        Operation::SyncParent,
    ] {
        for edge in [Edge::Before, Edge::After] {
            let root = private_tempdir();
            let data = root.path().join("data");
            seed(&data);
            let first = RestoreLock::acquire(&data).unwrap();
            let before = snapshot(&data);
            let path = first.pending_path().unwrap();
            let mut observed = false;
            let mut interrupt = |op, at, _: &Path| {
                if op == operation && at == edge {
                    observed = true;
                    Err(io::Error::other(PRIVATE_NOTE))
                } else {
                    Ok(())
                }
            };
            assert_eq!(
                refused(publish(capture_store(&first, 1, 0), &mut interrupt)),
                ErrorKind::Other
            );
            assert!(observed, "missed {operation:?} {edge:?}");
            assert_eq!(snapshot(&data), before);
            assert!(!first.ready_path().unwrap().exists());
            drop(first);

            let retry = RestoreLock::acquire(&data).unwrap();
            let visible = operation == Operation::SyncParent
                || (operation == Operation::Rename && edge == Edge::After);
            assert_eq!(retry.handoff_present().unwrap(), visible);
            if visible {
                let pending = reopen_pending(&retry, RUN_ID, intent()).unwrap();
                let bytes = fs::read(&path).unwrap();
                let index = file_location(&File::open(&path).unwrap()).unwrap();
                let mut edges = Vec::new();
                pending
                    .resync(&mut |op, at, name: &Path| {
                        assert_eq!(op, Operation::SyncParent);
                        assert_eq!(name, path);
                        edges.push(at);
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(edges, [Edge::Before, Edge::After]);
                assert_eq!(fs::read(&path).unwrap(), bytes);
                assert_eq!(file_location(&File::open(&path).unwrap()).unwrap(), index);
                assert!(
                    reopen_pending(&retry, RUN_ID, intent()).unwrap().digest() == pending.digest()
                );
            } else {
                assert_eq!(
                    refused(reopen_pending(&retry, RUN_ID, intent())),
                    ErrorKind::NotFound
                );
                let stale = fs::read_dir(root.path())
                    .unwrap()
                    .map(|e| e.unwrap().path())
                    .find(|path| {
                        path.file_name()
                            .unwrap()
                            .to_string_lossy()
                            .starts_with(".u-")
                    })
                    .unwrap();
                disk::check_private_record(&File::open(&stale).unwrap()).unwrap();
                let bytes = fs::read(&stale).unwrap();
                publish(capture_store(&retry, 1, 0), &mut unobserved).unwrap();
                assert_eq!(fs::read(stale).unwrap(), bytes);
            }
            assert_eq!(snapshot(&data), before);
        }
    }
}

#[test]
fn refuses_wrong_step_conflicting_names_and_malformed_pending_without_changes() {
    let root = private_tempdir();
    let data = root.path().join(PRIVATE_NOTE);
    seed(&data);
    let lock = RestoreLock::acquire(&data).unwrap();
    publish(capture_store(&lock, 0, 0), &mut unobserved).unwrap();
    let before = snapshot(root.path());
    assert_eq!(
        refused(reopen_pending(&lock, PRIVATE_NOTE, intent())),
        ErrorKind::InvalidData
    );
    assert_eq!(
        refused(reopen_pending(
            &lock,
            RUN_ID,
            IntentDigest::of_bytes(b"another intent")
        )),
        ErrorKind::InvalidData
    );
    assert_eq!(
        refused(publish(capture_store(&lock, 0, 0), &mut unobserved)),
        ErrorKind::InvalidData
    );
    assert_eq!(snapshot(root.path()), before);

    let ready = lock.ready_path().unwrap();
    let path = lock.pending_path().unwrap();
    fs::create_dir(&ready).unwrap();
    let both = snapshot(root.path());
    assert_eq!(
        refused(reopen_pending(&lock, RUN_ID, intent())),
        ErrorKind::InvalidData
    );
    assert_eq!(
        refused(publish(capture_store(&lock, 0, 0), &mut unobserved)),
        ErrorKind::InvalidData
    );
    assert_eq!(snapshot(root.path()), both);
    fs::remove_dir(&ready).unwrap();

    let other = RestoreLock::acquire(&root.path().join("other")).unwrap();
    fs::rename(&path, other.pending_path().unwrap()).unwrap();
    assert_eq!(
        refused(reopen_pending(&other, RUN_ID, intent())),
        ErrorKind::InvalidData
    );
    write!(
        disk::create_record(&path).unwrap(),
        "{{\"fields\":\"{PRIVATE_NOTE}\"}}"
    )
    .unwrap();
    let damaged = snapshot(root.path());
    assert_eq!(
        refused(reopen_pending(&lock, RUN_ID, intent())),
        ErrorKind::InvalidData
    );
    assert_eq!(snapshot(root.path()), damaged);

    fs::remove_file(&path).unwrap();
    fs::create_dir(&ready).unwrap();
    let ready_only = snapshot(root.path());
    assert_eq!(
        refused(publish(capture_store(&lock, 0, 0), &mut unobserved)),
        ErrorKind::InvalidData
    );
    assert_eq!(snapshot(root.path()), ready_only);
}

#[test]
fn never_overwrites_pending_if_the_exclusive_rename_finds_a_conflict() {
    let root = private_tempdir();
    let data = root.path().join("data");
    seed(&data);
    let lock = RestoreLock::acquire(&data).unwrap();
    let pending = lock.pending_path().unwrap();
    let mut contest = |op, at, target: &Path| {
        if (op, at) == (Operation::Rename, Edge::Before) {
            assert_eq!(target, pending);
            fs::write(target, PRIVATE_NOTE).unwrap();
        }
        Ok(())
    };
    assert_eq!(
        refused(publish(capture_store(&lock, 0, 0), &mut contest)),
        ErrorKind::AlreadyExists
    );
    assert_eq!(fs::read_to_string(pending).unwrap(), PRIVATE_NOTE);
}

#[test]
fn resync_refuses_an_identical_copy_or_different_bytes_at_the_pending_name() {
    let root = private_tempdir();
    let data = root.path().join("data");
    seed(&data);
    let lock = RestoreLock::acquire(&data).unwrap();
    let pending = publish(capture_store(&lock, 0, 0), &mut unobserved).unwrap();
    let path = lock.pending_path().unwrap();
    let first = root.path().join("first");
    fs::rename(&path, &first).unwrap();
    let write = |bytes: &[u8]| {
        let mut file = disk::create_record(&path).unwrap();
        file.write_all(bytes).unwrap();
    };
    write(&fs::read(&first).unwrap());
    assert!(reopen_pending(&lock, RUN_ID, intent()).unwrap().digest() == pending.digest());
    let mut no_sync = |_, _, _: &Path| panic!("a substituted name must not be synced");
    assert_eq!(
        refused(pending.resync(&mut no_sync)),
        ErrorKind::InvalidData
    );

    fs::remove_file(&path).unwrap();
    fs::rename(&first, &path).unwrap();
    let different = capture_store(&lock, 0, 0)
        .into_handoff_record(binding(&lock, intent()), window(), Original::Absent {})
        .unwrap()
        .encode()
        .unwrap();
    fs::write(&path, different.as_bytes()).unwrap();
    assert!(reopen_pending(&lock, RUN_ID, intent()).unwrap().digest() == different.digest());
    assert_eq!(
        refused(pending.resync(&mut no_sync)),
        ErrorKind::InvalidData
    );
    assert_eq!(fs::read(path).unwrap(), different.as_bytes());
}

#[test]
fn refuses_wal_only_change_before_creating_any_pending_name() {
    let root = private_tempdir();
    let data = root.path().join("data");
    seed_wal_with(&data, |writer| {
        assert_eq!(
            writer
                .execute(
                    "UPDATE meta SET value = '0123456789abcdef' WHERE key = 'store_id'",
                    []
                )
                .unwrap(),
            1
        );
    });
    let lock = RestoreLock::acquire(&data).unwrap();
    let main = data.join(STORE_FILE);
    let wal = data.join(format!("{STORE_FILE}-wal"));
    let main_bytes = fs::read(&main).unwrap();
    let captured = capture_store(&lock, 0, 0);
    fs::OpenOptions::new()
        .append(true)
        .open(wal)
        .unwrap()
        .write_all(b"w")
        .unwrap();
    assert_eq!(fs::read(main).unwrap(), main_bytes);
    let before = snapshot(root.path());
    assert_eq!(
        refused(publish(captured, &mut |_, _, _: &Path| panic!(
            "publication started"
        ))),
        ErrorKind::InvalidData
    );
    assert!(!lock.handoff_present().unwrap());
    assert_eq!(snapshot(root.path()), before);
}

#[test]
fn refuses_a_hard_link_even_when_the_bytes_and_permissions_are_valid() {
    let root = private_tempdir();
    let data = root.path().join("data");
    seed(&data);
    let lock = RestoreLock::acquire(&data).unwrap();
    publish(capture_store(&lock, 0, 0), &mut unobserved).unwrap();
    let path = lock.pending_path().unwrap();
    let other = root.path().join("other-name");
    fs::hard_link(&path, &other).unwrap();
    let before = snapshot(root.path());
    assert_eq!(
        refused(reopen_pending(&lock, RUN_ID, intent())),
        ErrorKind::InvalidData
    );
    assert_eq!(snapshot(root.path()), before);
}

#[cfg(unix)]
#[test]
fn refuses_symlinks_and_group_readable_pending_records() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let root = private_tempdir();
    let data = root.path().join("data");
    seed(&data);
    let lock = RestoreLock::acquire(&data).unwrap();
    publish(capture_store(&lock, 0, 0), &mut unobserved).unwrap();
    let path = lock.pending_path().unwrap();
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let other = root.path().join("other-name");
    fs::rename(&path, &other).unwrap();
    symlink(&other, &path).unwrap();
    let before = snapshot(root.path());
    assert_eq!(
        refused(reopen_pending(&lock, RUN_ID, intent())),
        ErrorKind::InvalidInput
    );
    assert_eq!(snapshot(root.path()), before);
    fs::remove_file(&path).unwrap();
    fs::rename(other, &path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
    assert_eq!(
        refused(reopen_pending(&lock, RUN_ID, intent())),
        ErrorKind::InvalidData
    );
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o640
    );
}

#[cfg(windows)]
#[test]
fn refuses_pending_record_with_a_broader_windows_acl() {
    let root = private_tempdir();
    let data = root.path().join("data");
    seed(&data);
    let lock = RestoreLock::acquire(&data).unwrap();
    publish(capture_store(&lock, 0, 0), &mut unobserved).unwrap();
    let path = lock.pending_path().unwrap();
    let before = fs::read(&path).unwrap();
    let output = std::process::Command::new("icacls.exe")
        .arg(&path)
        .args(["/grant", "*S-1-1-0:(R)"])
        .output()
        .unwrap();
    assert!(output.status.success(), "icacls grant failed: {output:?}");
    assert_eq!(
        refused(reopen_pending(&lock, RUN_ID, intent())),
        ErrorKind::InvalidData
    );
    assert_eq!(fs::read(path).unwrap(), before);
}

#[cfg(windows)]
#[test]
fn refuses_publication_from_a_noncanonical_leaf() {
    let root = private_tempdir();
    let data = root.path().join("Actual-Leaf");
    seed(&data);
    let alias = root.path().join("actual-leaf");
    let lock = RestoreLock::acquire(&alias).unwrap();
    assert_eq!(lock.canonical_folder().file_name(), data.file_name());
    assert_ne!(lock.canonical_folder().file_name(), alias.file_name());
    let before = snapshot(root.path());
    assert_eq!(
        refused(publish(capture_store(&lock, 0, 0), &mut unobserved)),
        ErrorKind::InvalidInput
    );
    assert_eq!(snapshot(root.path()), before);
}
