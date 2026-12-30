use basal_core::restore_at_rest::undo::{CapturedUndoEffects, UndoEffects};
use rusqlite::Connection;

use crate::restore_command::inventory::undo_bindings::{
    AtPlace, OriginalLocation, bind_original, check_original,
};
use crate::restore_command::undo_handoff::{CaptureWindow, HandoffRecord, tests::empty_requests};

use super::super::super::undo_impl::{
    HandoffCapture, PrivateUndoOutcome, ReplacementStart, undo_private,
};
use super::no_handoff_tests::{PlacementOrigin, assert_no_siblings};
use super::*;

#[path = "swap_handoff_retry_tests.rs"]
mod retry_tests;

const WAL: &str = "store.db-wal";
const RESTORED: i64 = 10;
const UNDONE_AT: i64 = 20;

fn capture_input<F>(at_place: AtPlace, capture: F) -> HandoffCapture<F>
where
    F: FnOnce(&Connection) -> io::Result<CapturedUndoEffects>,
{
    HandoffCapture {
        at_place,
        window: CaptureWindow {
            restored_at_ms: RESTORED,
            undone_at_ms: UNDONE_AT,
        },
        capture,
    }
}

fn effects() -> CapturedUndoEffects {
    effects_at(UNDONE_AT)
}

fn effects_at(undone_at_ms: i64) -> CapturedUndoEffects {
    let effects: UndoEffects = serde_json::from_value(json!({
        "version": 1,
        "run_id": RUN_ID,
        "restored_at_ms": RESTORED,
        "undone_at_ms": undone_at_ms,
        "replacement_use": "used",
        "removals": [],
        "requests": empty_requests(undone_at_ms),
    }))
    .unwrap();
    CapturedUndoEffects {
        digest: effects.digest(),
        effects,
    }
}

// Commits run on a separate producer; the destination receives only the WAL.
struct WalProducer {
    conn: Connection,
    main: Vec<u8>,
    path: PathBuf,
}

impl WalProducer {
    fn new(run: &RunFixture) -> Self {
        let main = fs::read(run.data.join(STORE_FILE)).unwrap();
        let path = run.root.path().join("wal-producer.db");
        fs::write(&path, &main).unwrap();
        let conn = Connection::open(&path).unwrap();
        conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        Self { conn, main, path }
    }

    fn edit(&self, run: &RunFixture, value: &str) {
        self.conn
            .execute(
                "INSERT OR REPLACE INTO meta(key, value) VALUES ('wal-probe', ?1)",
                [value],
            )
            .unwrap();
        assert_eq!(fs::read(&self.path).unwrap(), self.main);
        assert!(fs::copy(self.path.with_extension("db-wal"), run.data.join(WAL)).unwrap() > 0);
        assert_eq!(fs::read(run.data.join(STORE_FILE)).unwrap(), self.main);
    }
}

fn assert_wal_probe(conn: &Connection, value: &str) {
    let captured: String = conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'wal-probe'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(captured, value);
}

fn no_disk_operation(_: Operation, _: Edge, _: &Path) -> io::Result<()> {
    panic!("a refusal before publication must not perform a durable operation")
}

#[tokio::test]
async fn first_exchange_binds_v2_proofs_and_returns_all_original_layouts() {
    for (origin, origin_name) in [
        (PlacementOrigin::Moved, "moved"),
        (PlacementOrigin::Installed, "installed"),
    ] {
        for original_kind in ["absent", "database", "empty"] {
            let run = matrix_run(original_kind == "database");
            let at_place = || {
                if original_kind == "empty" {
                    AtPlace::ProvenEmpty
                } else {
                    AtPlace::Unspecified
                }
            };
            if original_kind == "empty" {
                fs::create_dir(&run.data).unwrap();
            }
            let original_present = original_kind != "absent";
            let expected_original = {
                let lock = RestoreLock::acquire(&run.data).unwrap();
                bind_original(
                    &lock,
                    OriginalLocation::Destination,
                    original_present,
                    at_place(),
                )
                .unwrap()
            };
            let original_tree = optional_tree(&run.data);
            let (stage, replacement) = origin.cut(&run, original_present).await;
            let (call, reply) = undo_reply(&run);
            let held = hold_undo(&call, &reply).await;
            let lock = held.restore_lock();
            let pending = lock.pending_path().unwrap();
            let ready = lock.ready_path().unwrap();
            let capture_then_recheck = Cell::new(0);
            let mut observed = Vec::new();
            let outcome = undo_private(
                &held,
                &call,
                ReplacementStart::Started,
                capture_input(at_place(), |_| {
                    assert_locked(&run);
                    assert_eq!(capture_then_recheck.replace(1), 0);
                    Ok(effects())
                }),
                &async |call| {
                    assert_locked(&run);
                    assert_eq!(capture_then_recheck.replace(2), 1);
                    assert!(!pending.exists());
                    assert!(!run.undo.join(UNDOING).exists());
                    assert!(!run.undo.join(TAKEN_BACK).exists());
                    check_step(call, reply.clone())
                },
                &mut |op, edge, path: &Path| {
                    assert_locked(&run);
                    assert_eq!(capture_then_recheck.get(), 2);
                    if edge == Edge::After {
                        observed.push((op, path.to_owned()));
                    }
                    Ok(())
                },
            )
            .await
            .unwrap();
            let PrivateUndoOutcome::Ready(binding) = outcome else {
                panic!("a completed started Undo must return the ready binding");
            };
            let (op, temporary) = observed.remove(0);
            assert_eq!(op, Operation::SyncFile);
            assert_eq!(temporary.parent(), pending.parent());
            assert_ne!(temporary, pending);
            let mut expected = vec![
                (Operation::Rename, pending.clone()),
                (Operation::SyncParent, pending.clone()),
            ];
            expected.extend(
                Timeline::undo(original_present)
                    .0
                    .into_iter()
                    .map(|(op, site)| (op, site.path(&run, &stage))),
            );
            expected.extend([
                (Operation::SyncParent, run.undo.join(UNDONE)),
                (Operation::Rename, ready.clone()),
                (Operation::SyncParent, ready.clone()),
            ]);
            assert_eq!(observed, expected);

            let ready_bytes = fs::read(&ready).unwrap();
            let handoff_digest = format!("{:x}", Sha256::digest(&ready_bytes));
            assert_eq!(
                serde_json::to_value(binding.handoff_digest).unwrap(),
                handoff_digest
            );
            let (record, _) = HandoffRecord::read(ready_bytes.as_slice()).unwrap();
            assert!(binding.exchange_id == *record.exchange_id());
            record.check_original(&expected_original).unwrap();
            check_original(lock, OriginalLocation::Destination, record.original()).unwrap();
            let intent_digest = format!(
                "{:x}",
                Sha256::digest(fs::read(run.undo.join(INTENT)).unwrap())
            );
            let undoing_bytes = fs::read(run.undo.join(UNDOING)).unwrap();
            let undoing: Value = serde_json::from_slice(&undoing_bytes).unwrap();
            assert_eq!(
                undoing,
                json!({
                    "version": 2, "origin": origin_name, "intent_sha256": intent_digest,
                    "handoff_sha256": handoff_digest
                })
            );
            let undone: Value =
                serde_json::from_slice(&fs::read(run.undo.join(UNDONE)).unwrap()).unwrap();
            assert_eq!(
                undone,
                json!({
                    "version": 2, "intent_sha256": intent_digest, "handoff_sha256": handoff_digest,
                    "undoing_sha256": format!("{:x}", Sha256::digest(&undoing_bytes))
                })
            );
            assert!(!pending.exists());
            assert!(!run.undo.join(ORIGINAL).exists());
            assert_eq!(optional_tree(&run.data), original_tree);
            assert_eq!(snapshot(&run.undo.join(TAKEN_BACK)), replacement);
        }
    }
}

#[tokio::test]
async fn changed_service_step_after_capture_leaves_no_evidence_or_move() {
    let run = matrix_run(true);
    PlacementOrigin::Installed.cut(&run, true).await;
    let (call, mut reply) = undo_reply(&run);
    let held = hold_undo(&call, &reply).await;
    reply["confirmed_at_ms"] = json!(43);
    let before = snapshot(run.root.path());
    let captured = Cell::new(false);
    let result = undo_private(
        &held,
        &call,
        ReplacementStart::Started,
        capture_input(AtPlace::Unspecified, |_| {
            captured.set(true);
            Ok(effects())
        }),
        &async |call| {
            assert!(captured.get());
            check_step(call, reply.clone())
        },
        &mut no_disk_operation,
    )
    .await;
    assert_refusal(result.unwrap_err(), RestoreErrorKind::SwapRunUnknown);
    assert!(captured.get());
    assert_eq!(snapshot(run.root.path()), before);
    drop(held);
    assert_no_siblings(&run);
}

#[tokio::test]
async fn installed_capture_accepts_a_prior_wal_only_edit() {
    let run = matrix_run(false);
    PlacementOrigin::Installed.cut(&run, false).await;
    let producer = WalProducer::new(&run);
    producer.edit(&run, "before capture");
    let replacement = snapshot(&run.data);
    let (call, reply) = undo_reply(&run);
    let held = hold_undo(&call, &reply).await;
    let result = undo_private(
        &held,
        &call,
        ReplacementStart::Started,
        capture_input(AtPlace::Unspecified, |conn| {
            assert_wal_probe(conn, "before capture");
            Ok(effects())
        }),
        &async |call| check_step(call, reply.clone()),
        &mut disk::unobserved,
    )
    .await;
    assert!(matches!(result.unwrap(), PrivateUndoOutcome::Ready(_)));
    assert_eq!(snapshot(&run.undo.join(TAKEN_BACK)), replacement);
    assert!(!run.data.exists());
}

#[tokio::test]
async fn wal_only_mutation_after_capture_refuses_before_pending_publication() {
    let run = matrix_run(true);
    PlacementOrigin::Installed.cut(&run, true).await;
    let producer = WalProducer::new(&run);
    producer.edit(&run, "captured");
    let wal = fs::read(run.data.join(WAL)).unwrap();
    let undo_before = snapshot(&run.undo);
    let (call, reply) = undo_reply(&run);
    let held = hold_undo(&call, &reply).await;
    let result = undo_private(
        &held,
        &call,
        ReplacementStart::Started,
        capture_input(AtPlace::Unspecified, |conn| {
            assert_wal_probe(conn, "captured");
            Ok(effects())
        }),
        &async |call| {
            producer.edit(&run, PRIVATE_NOTE);
            check_step(call, reply.clone())
        },
        &mut no_disk_operation,
    )
    .await;
    assert_refusal(result.unwrap_err(), RestoreErrorKind::SwapRunUnknown);
    assert_ne!(fs::read(run.data.join(WAL)).unwrap(), wal);
    assert_eq!(snapshot(&run.undo), undo_before);
    drop(held);
    assert_no_siblings(&run);
}

#[tokio::test]
async fn wal_only_mutation_after_both_publications_refuses_before_a_move() {
    let run = matrix_run(true);
    PlacementOrigin::Installed.cut(&run, true).await;
    let producer = WalProducer::new(&run);
    producer.edit(&run, "captured");
    let original = snapshot(&run.undo.join(ORIGINAL));
    let (call, reply) = undo_reply(&run);
    let held = hold_undo(&call, &reply).await;
    let pending = held.restore_lock().pending_path().unwrap();
    let mut edited = false;
    let result = undo_private(
        &held,
        &call,
        ReplacementStart::Started,
        capture_input(AtPlace::Unspecified, |conn| {
            assert_wal_probe(conn, "captured");
            Ok(effects())
        }),
        &async |call| check_step(call, reply.clone()),
        &mut |op, edge, path: &Path| {
            assert!(
                !edited,
                "a durable operation followed the outgoing mutation"
            );
            if op == Operation::SyncParent && edge == Edge::After && path == run.data {
                assert!(pending.is_file());
                assert!(run.undo.join(UNDOING).is_file());
                producer.edit(&run, PRIVATE_NOTE);
                edited = true;
            }
            Ok(())
        },
    )
    .await;
    assert!(edited);
    assert_refusal(result.unwrap_err(), RestoreErrorKind::SwapRunUnknown);
    assert!(pending.is_file());
    assert!(!held.restore_lock().ready_path().unwrap().exists());
    assert!(!run.undo.join(UNDONE).exists());
    assert!(!run.undo.join(TAKEN_BACK).exists());
    assert_eq!(snapshot(&run.undo.join(ORIGINAL)), original);
}

#[tokio::test]
async fn production_undo_refuses_the_v2_proof_even_without_the_sibling() {
    let run = matrix_run(false);
    PlacementOrigin::Moved.cut(&run, false).await;
    let (call, reply) = undo_reply(&run);
    let held = hold_undo(&call, &reply).await;
    let ready = held.restore_lock().ready_path().unwrap();
    let result = undo_private(
        &held,
        &call,
        ReplacementStart::Started,
        capture_input(AtPlace::Unspecified, |_| Ok(effects())),
        &async |call| check_step(call, reply.clone()),
        &mut disk::unobserved,
    )
    .await;
    assert!(matches!(result.unwrap(), PrivateUndoOutcome::Ready(_)));
    drop(held);

    for remove_ready in [false, true] {
        if remove_ready {
            fs::remove_file(&ready).unwrap();
            assert_no_siblings(&run);
        }
        let before = snapshot(run.root.path());
        assert_refusal(
            run_undo(&run).await.unwrap_err(),
            RestoreErrorKind::SwapRunUnknown,
        );
        assert_eq!(snapshot(run.root.path()), before);
    }
}

#[tokio::test]
async fn empty_saved_original_requires_the_callers_positive_proof() {
    let run = matrix_run(false);
    fs::create_dir(&run.data).unwrap();
    PlacementOrigin::Moved.cut(&run, true).await;
    let (call, reply) = undo_reply(&run);
    let held = hold_undo(&call, &reply).await;
    let before = snapshot(run.root.path());
    let result = undo_private(
        &held,
        &call,
        ReplacementStart::Started,
        capture_input(AtPlace::Unspecified, |_| {
            panic!("the original is not bound")
        }),
        &async |_| panic!("the original is not bound"),
        &mut no_disk_operation,
    )
    .await;
    assert_refusal(result.unwrap_err(), RestoreErrorKind::SwapRunUnknown);
    assert_eq!(snapshot(run.root.path()), before);
    drop(held);
    assert_no_siblings(&run);
}
