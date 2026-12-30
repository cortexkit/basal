use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, Ordering};

use basal_core::restore_at_rest::undo::{ApplyInputs, ApplyOutcome, apply as apply_undo};
use basal_core::store::RestoreHold;
use rusqlite::ffi;

use crate::restore_command::inventory::undo_bindings::capture_outgoing;
use crate::restore_command::swap::undo_consume::consume_ready;
use crate::restore_command::swap::undo_consume::undo_stage::Stage;
use crate::restore_command::swap::undo_impl::HandoffBinding;
use crate::restore_command::undo_handoff::tests::capture as removal_fixture;

use super::*;

#[path = "swap_fresh_consume_tests.rs"]
mod fresh_tests;
#[path = "swap_retirement_tests.rs"]
mod retirement_tests;

const SHM: &str = "store.db-shm";
const RETIREMENT_EDGES: [(Operation, Edge); 6] = [
    (Operation::Rename, Edge::Before),
    (Operation::Rename, Edge::After),
    (Operation::SyncParent, Edge::Before),
    (Operation::SyncParent, Edge::After),
    (Operation::RemoveRetired, Edge::Before),
    (Operation::RemoveRetired, Edge::After),
];

async fn completed(run: &RunFixture, present: bool, at_place: AtPlace) -> HandoffBinding {
    PlacementOrigin::Installed.cut(run, present).await;
    let PrivateUndoOutcome::Ready(binding) = attempt(
        run,
        at_place,
        UNDONE_AT,
        |_| Ok(removal_fixture(1, 0)),
        &mut disk::unobserved,
    )
    .await
    .unwrap() else {
        panic!("the completed exchange must reach ready");
    };
    binding
}

fn refuse_before_open(run: &RunFixture, expected: Option<&HandoffBinding>) -> io::Error {
    let lock = RestoreLock::acquire(&run.data).unwrap();
    consume_ready(
        lock,
        expected,
        Durability::default(),
        |_, _, _| panic!("refused handoff reached application"),
        &mut no_disk_operation,
    )
    .err()
    .expect("handoff must be refused")
}

fn assert_consume_refused(run: &RunFixture, expected: Option<&HandoffBinding>) {
    let before = snapshot(run.root.path());
    let error = refuse_before_open(run, expected);
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert!(error.get_ref().is_none());
    assert_eq!(snapshot(run.root.path()), before);
}

#[tokio::test]
async fn consume_refuses_any_pending_name_beside_correct_ready() {
    let run = matrix_run(true);
    let expected = completed(&run, true, AtPlace::Unspecified).await;
    let (pending, ready) = siblings(&run);
    let ready_bytes = fs::read(&ready).unwrap();
    disk::create_record(&pending)
        .unwrap()
        .write_all(&ready_bytes)
        .unwrap();
    assert_consume_refused(&run, Some(&expected));

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        fs::set_permissions(&pending, fs::Permissions::from_mode(0o000)).unwrap();
        let error = refuse_before_open(&run, Some(&expected));
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(
            fs::metadata(&pending).unwrap().permissions().mode() & 0o777,
            0
        );
        fs::set_permissions(&pending, fs::Permissions::from_mode(0o600)).unwrap();
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;

        let unreadable = fs::OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(&pending)
            .unwrap();
        assert!(fs::read(&pending).is_err());
        assert!(
            refuse_before_open(&run, Some(&expected))
                .get_ref()
                .is_none()
        );
        assert!(fs::read(&pending).is_err());
        drop(unreadable);
    }
    assert_eq!(fs::read(pending).unwrap(), ready_bytes);
    assert_eq!(fs::read(ready).unwrap(), ready_bytes);
}

#[tokio::test]
async fn consume_requires_both_expected_values_even_for_the_same_original() {
    let run = matrix_run(true);
    let first = completed(&run, true, AtPlace::Unspecified).await;
    let (_, ready) = siblings(&run);
    let first_bytes = fs::read(&ready).unwrap();
    fs::rename(&ready, run.root.path().join("first-ready")).unwrap();
    fs::rename(&run.undo, run.root.path().join("first-undo")).unwrap();
    private_dir(run.undo.clone());
    let second = completed(&run, true, AtPlace::Unspecified).await;
    let second_bytes = fs::read(&ready).unwrap();
    let first_record = HandoffRecord::read(first_bytes.as_slice()).unwrap().0;
    let second_record = HandoffRecord::read(second_bytes.as_slice()).unwrap().0;
    assert!(first_record.original() == second_record.original());
    assert_ne!(first, second);

    for expected in [
        None,
        Some(&first),
        Some(&HandoffBinding {
            exchange_id: second.exchange_id.clone(),
            handoff_digest: first.handoff_digest,
        }),
        Some(&HandoffBinding {
            exchange_id: first.exchange_id.clone(),
            handoff_digest: second.handoff_digest,
        }),
    ] {
        assert_consume_refused(&run, expected);
    }
}

#[tokio::test]
async fn consume_fresh_original_applies_to_a_new_store() {
    for empty in [false, true] {
        let run = matrix_run(false);
        let at_place = if empty {
            fs::create_dir(&run.data).unwrap();
            AtPlace::ProvenEmpty
        } else {
            AtPlace::Unspecified
        };
        let expected = completed(&run, empty, at_place).await;
        assert_eq!(run.data.exists(), empty);
        assert!(!run.data.join(STORE_FILE).exists());
        let (_, ready) = siblings(&run);
        let lock = consume_ready(
            RestoreLock::acquire(&run.data).unwrap(),
            Some(&expected),
            Durability::default(),
            |store, effects, inputs| Ok(apply_undo(store, inputs, effects).unwrap()),
            &mut disk::unobserved,
        )
        .unwrap();
        assert!(!ready.exists());
        Stage::complete(&lock, lock.canonical_folder()).unwrap();
        let store = Store::open(run.data.join(STORE_FILE), Durability::default()).unwrap();
        store
            .read(|conn| {
                assert_eq!(
                    conn.query_row("SELECT exchange_id FROM undo_exchanges", [], |row| {
                        row.get::<_, String>(0)
                    })?,
                    expected.exchange_id.as_str(),
                );
                assert_eq!(
                    conn.query_row("SELECT count(*) FROM undo_denials", [], |row| {
                        row.get::<_, i64>(0)
                    })?,
                    1,
                );
                Ok(())
            })
            .unwrap();
        drop(lock);
    }
}

#[tokio::test]
async fn consume_refuses_substituted_main_before_open() {
    let run = matrix_run(true);
    let expected = completed(&run, true, AtPlace::Unspecified).await;
    let main = run.data.join(STORE_FILE);
    let held = run.root.path().join("withheld-main");
    fs::rename(&main, &held).unwrap();
    assert_consume_refused(&run, Some(&expected));
    fs::copy(&held, &main).unwrap();
    assert_consume_refused(&run, Some(&expected));
}

fn edit_store(path: &Path, sql: &str) {
    Connection::open(path).unwrap().execute_batch(sql).unwrap();
}

#[tokio::test]
async fn consume_refuses_invalid_inspection_hold_and_changed_store_ids() {
    let run = matrix_run(true);
    let expected = completed(&run, true, AtPlace::Unspecified).await;
    let (_, ready) = siblings(&run);
    let ready_bytes = fs::read(&ready).unwrap();
    let path = run.data.join(STORE_FILE);
    let edit_id = "UPDATE meta SET value = '0123456789abcdef' WHERE key = 'store_id'";

    for edit_during_open in [false, true] {
        if !edit_during_open {
            edit_store(
                &path,
                "INSERT INTO meta VALUES ('restore.at_rest', 'invalid')",
            );
            let inspection = Store::open(&path, Durability::default()).unwrap();
            assert!(matches!(inspection.restore_hold(), RestoreHold::Invalid(_)));
        }

        let lock = RestoreLock::acquire(&run.data).unwrap();
        let mut edges = Vec::new();
        let error = consume_ready(
            lock,
            Some(&expected),
            Durability::default(),
            |_, _, _| panic!("invalid inspection reached application"),
            &mut |op, edge, _: &Path| {
                assert_locked(&run);
                edges.push((op, edge));
                if edit_during_open && (op, edge) == (Operation::OpenInspection, Edge::Before) {
                    edit_store(&path, edit_id);
                }
                Ok(())
            },
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(
            edges,
            [Edge::Before, Edge::After].map(|edge| (Operation::OpenInspection, edge))
        );
        assert_eq!(fs::read(&ready).unwrap(), ready_bytes);
        if !edit_during_open {
            edit_store(&path, "DELETE FROM meta WHERE key = 'restore.at_rest'");
        }
    }
    assert_consume_refused(&run, Some(&expected));
}

struct CloseProbe {
    data: PathBuf,
    closed: Arc<AtomicBool>,
}

fn observe_sqlite_close(store: &Store, probe: CloseProbe) {
    unsafe extern "C" fn on_close(data: *mut c_void) {
        // SAFETY: SQLite passes back the unique pointer installed with sqlite3_create_function_v2.
        let probe = unsafe { Box::from_raw(data.cast::<CloseProbe>()) };
        let locked = matches!(RestoreLock::acquire(&probe.data), Err(e) if e.kind() == ErrorKind::WouldBlock);
        probe.closed.store(locked, Ordering::SeqCst);
    }

    unsafe extern "C" fn noop(
        _: *mut ffi::sqlite3_context,
        _: i32,
        _: *mut *mut ffi::sqlite3_value,
    ) {
    }

    // SQLite destroys its function registrations as it closes the inspection connection.
    store
        .read(|conn| {
            let probe = Box::into_raw(Box::new(probe));
            // SAFETY: Store::read holds the connection mutex for this call. SQLite owns
            // the probe after registration and calls on_close even if registration fails.
            let status = unsafe {
                ffi::sqlite3_create_function_v2(
                    conn.handle(),
                    c"consume_close_probe".as_ptr(),
                    0,
                    ffi::SQLITE_UTF8,
                    probe.cast(),
                    Some(noop),
                    None,
                    None,
                    Some(on_close),
                )
            };
            assert_eq!(status, ffi::SQLITE_OK);
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn consume_keeps_the_lock_and_restored_identity_through_inspection_and_retry() {
    let run = matrix_run(false);
    let scratch = private_dir(run.root.path().join("initial-restore"));
    stage_at(&run, &scratch);
    fs::rename(scratch, &run.data).unwrap();
    let path = run.data.join(STORE_FILE);
    let store = Store::open(&path, Durability::default()).unwrap();
    assert!(matches!(store.restore_hold(), RestoreHold::Held(_)));
    let original_id = store.store_id().to_owned();
    drop(store);

    let expected = completed(&run, true, AtPlace::Unspecified).await;
    let (_, ready) = siblings(&run);
    let ready_bytes = fs::read(&ready).unwrap();
    let original_effects = removal_fixture(1, 0);
    let inputs = ApplyInputs {
        exchange_id: expected.exchange_id.as_str(),
        run_id: RUN_ID,
        restored_at_ms: RESTORED,
        undone_at_ms: UNDONE_AT,
        effects_digest: original_effects.digest,
    };

    let lock = RestoreLock::acquire(&run.data).unwrap();
    let cut = consume_ready(
        lock,
        Some(&expected),
        Durability::default(),
        |_, _, _| panic!("the cut before application must skip the callback"),
        &mut |op, edge, _: &Path| {
            assert_locked(&run);
            if (op, edge) == (Operation::OpenInspection, Edge::After) {
                Err(ErrorKind::Interrupted.into())
            } else {
                Ok(())
            }
        },
    );
    assert_eq!(cut.err().unwrap().kind(), ErrorKind::Interrupted);
    assert_eq!(fs::read(&ready).unwrap(), ready_bytes);

    for attempt in 0..3 {
        let lock = RestoreLock::acquire(&run.data).unwrap();
        assert_locked(&run);
        let closed = Arc::new(AtomicBool::new(false));
        let mut observed = Vec::new();
        let result = consume_ready(
            lock,
            Some(&expected),
            Durability::default(),
            |store, effects, supplied| {
                assert_locked(&run);
                assert_eq!(store.store_id(), original_id);
                assert!(matches!(store.restore_hold(), RestoreHold::Held(_)));
                assert_eq!(supplied, inputs);
                assert_eq!(
                    effects.canonical_json(),
                    original_effects.effects.canonical_json()
                );
                observe_sqlite_close(
                    store,
                    CloseProbe {
                        data: run.data.clone(),
                        closed: closed.clone(),
                    },
                );
                if attempt == 0 {
                    return Err(io::Error::new(
                        ErrorKind::Interrupted,
                        "private application error",
                    ));
                }
                let outcome = apply_undo(store, supplied, effects).unwrap();
                assert_eq!(
                    outcome,
                    if attempt == 1 {
                        ApplyOutcome::Applied
                    } else {
                        ApplyOutcome::AlreadyApplied
                    }
                );
                Ok(outcome)
            },
            &mut |op, edge, _: &Path| {
                assert_locked(&run);
                assert_eq!(
                    closed.load(Ordering::SeqCst),
                    (op, edge) == (Operation::CloseInspection, Edge::After)
                        || RETIREMENT_EDGES.contains(&(op, edge))
                );
                observed.push((op, edge));
                if attempt == 1 && (op, edge) == (Operation::CloseInspection, Edge::Before) {
                    Err(ErrorKind::Interrupted.into())
                } else {
                    Ok(())
                }
            },
        );
        let inspection_edges = [
            (Operation::OpenInspection, Edge::Before),
            (Operation::OpenInspection, Edge::After),
            (Operation::CloseInspection, Edge::Before),
            (Operation::CloseInspection, Edge::After),
        ];
        assert!(closed.load(Ordering::SeqCst));
        if attempt < 2 {
            assert_eq!(
                observed,
                inspection_edges[..inspection_edges.len() - attempt]
            );
            assert_eq!(fs::read(&ready).unwrap(), ready_bytes);
            let error = result.err().unwrap();
            assert_eq!(error.kind(), ErrorKind::Interrupted);
            assert!(error.get_ref().is_none());
        } else {
            assert_eq!(&observed[..inspection_edges.len()], &inspection_edges);
            assert_eq!(&observed[inspection_edges.len()..], &RETIREMENT_EDGES);
            let lock = result.unwrap();
            assert_locked(&run);
            assert!(!ready.exists());
            assert!(!lock.handoff_present().unwrap());
            let serving =
                Store::open_locked(&path, Durability::default(), lock.into_file(), || Ok(()))
                    .unwrap();
            assert_locked(&run);
            let serving_id = serving.store_id().to_owned();
            assert_ne!(serving_id, original_id);
            assert_single_transfer(&serving, inputs);
            drop(serving);
            let lock = RestoreLock::acquire(&run.data).unwrap();
            let reopened =
                Store::open_locked(&path, Durability::default(), lock.into_file(), || Ok(()))
                    .unwrap();
            assert_eq!(reopened.store_id(), serving_id);
            assert_single_transfer(&reopened, inputs);
            assert_locked(&run);
            drop(reopened);
        }
        assert!(RestoreLock::acquire(&run.data).is_ok());
    }
}

fn assert_single_transfer(store: &Store, inputs: ApplyInputs<'_>) {
    store
        .read(|conn| {
            // The original undo_exchanges row must still name just one queued removal.
            let matched: bool = conn.query_row(
                "SELECT count(*)=1 AND (SELECT count(*) FROM outbox
                     WHERE kind='secret.revoke_flow_grants')=1
                 FROM undo_exchanges e JOIN undo_transfer_authority t USING(exchange_id)
                 JOIN outbox o ON o.seq=t.seq
                 WHERE e.exchange_id=?1 AND e.run_id=?2 AND e.restored_at_ms=?3
                   AND e.undone_at_ms=?4 AND e.effects_digest=?5 AND t.position=0
                   AND t.install_id='install-b' AND t.scope_version=1
                   AND o.kind='secret.revoke_flow_grants' AND o.delivered_at IS NULL",
                rusqlite::params![
                    inputs.exchange_id,
                    inputs.run_id,
                    inputs.restored_at_ms,
                    inputs.undone_at_ms,
                    inputs.effects_digest.as_slice()
                ],
                |row| row.get(0),
            )?;
            assert!(matched);
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn consume_accepts_only_the_bound_empty_wal_with_nonempty_shm() {
    let mut run = matrix_run(false);
    seed_local(&run);
    allow_local_loss(&mut run);
    let expected = completed(&run, true, AtPlace::Unspecified).await;
    let (_, ready) = siblings(&run);
    let main = run.data.join(STORE_FILE);
    let source = run.root.path().join("sidecar-source.db");
    fs::copy(&main, &source).unwrap();
    let writer = Connection::open(&source).unwrap();
    writer
        .query_row("SELECT count(*) FROM meta", [], |row| row.get::<_, i64>(0))
        .unwrap();
    let shm = run.data.join(SHM);
    assert!(fs::copy(source.with_extension("db-shm"), shm).unwrap() > 0);
    let wal = run.data.join(WAL);
    assert!(!wal.exists());
    assert_consume_refused(&run, Some(&expected));

    let source_wal = source.with_extension("db-wal");
    assert_eq!(fs::copy(source_wal, &wal).unwrap(), 0);
    drop(writer);
    let journal = run.data.join("store.db-journal");
    fs::write(&journal, b"nonempty journal").unwrap();
    assert_consume_refused(&run, Some(&expected));
    fs::remove_file(journal).unwrap();

    let lock = RestoreLock::acquire(&run.data).unwrap();
    assert!(
        capture_outgoing(&lock, &run.undo, |_| panic!("capture must refuse the pair")).is_err()
    );
    assert!(
        bind_original(
            &lock,
            OriginalLocation::Destination,
            true,
            AtPlace::Unspecified
        )
        .is_err()
    );
    let lock = consume_ready(
        lock,
        Some(&expected),
        Durability::default(),
        |store, effects, inputs| {
            assert_locked(&run);
            Ok(apply_undo(store, inputs, effects).unwrap())
        },
        &mut disk::unobserved,
    )
    .unwrap();
    assert_locked(&run);
    assert!(!ready.exists());
    assert!(!lock.handoff_present().unwrap());
    drop(lock);
}

#[tokio::test]
async fn consume_sidecar_exception_does_not_allow_pending_publication() {
    let run = matrix_run(false);
    PlacementOrigin::Installed.cut(&run, false).await;
    let wal = run.data.join(WAL);
    let shm = run.data.join(SHM);
    let error = attempt(
        &run,
        AtPlace::Unspecified,
        UNDONE_AT,
        |_| {
            fs::write(&wal, b"").unwrap();
            fs::write(&shm, b"orphaned index").unwrap();
            Ok(effects())
        },
        &mut no_disk_operation,
    )
    .await
    .unwrap_err();
    assert_refusal(error, RestoreErrorKind::SwapRunUnknown);
    assert_no_siblings(&run);
    assert!(!run.undo.join(UNDOING).exists());
    assert!(run.data.join(STORE_FILE).exists());
}
