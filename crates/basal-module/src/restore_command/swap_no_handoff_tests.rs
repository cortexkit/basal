use basal_core::restore_at_rest::undo::CapturedUndoEffects;
use rusqlite::Connection;

use crate::restore_command::inventory::undo_bindings::AtPlace;
use crate::restore_command::undo_handoff::CaptureWindow;

use super::super::super::undo_impl::{
    HandoffCapture, PrivateUndoOutcome, ReplacementStart, undo_private,
};
use super::*;

use PrivateUndoOutcome::NoHandoff;
use ReplacementStart::{ProvenNeverStarted, Started};

#[derive(Clone, Copy, Debug)]
pub(super) enum PlacementOrigin {
    Intent,
    Ready,
    Saved,
    Moved,
    Installed,
}

impl PlacementOrigin {
    pub(super) async fn cut(self, run: &RunFixture, original_present: bool) -> (PathBuf, Tree) {
        let timeline = Timeline::place(original_present);
        let (op, site) = match self {
            Self::Intent => (Operation::Rename, Site::Undo(INTENT)),
            Self::Ready => (Operation::Rename, Site::Undo(READY)),
            Self::Saved => (Operation::Rename, Site::Undo(ORIGINAL)),
            Self::Moved => (Operation::Rename, Site::Data),
            Self::Installed => (Operation::SyncParent, Site::Undo(INSTALLED)),
        };
        cut_place(run, &timeline, timeline.index(op, site, Edge::After)).await
    }
}

async fn run_private(
    run: &RunFixture,
    start: ReplacementStart,
    observer: &mut impl disk::Observe,
) -> Result<PrivateUndoOutcome, RestoreError> {
    run_private_with_capture(run, start, |_| panic!("unexpected capture"), observer).await
}

async fn run_private_with_capture(
    run: &RunFixture,
    start: ReplacementStart,
    capture: impl FnOnce(&Connection) -> io::Result<CapturedUndoEffects>,
    observer: &mut impl disk::Observe,
) -> Result<PrivateUndoOutcome, RestoreError> {
    let (call, reply) = undo_reply(run);
    let held = hold_undo(&call, &reply).await;
    undo_private(
        &held,
        &call,
        start,
        HandoffCapture {
            at_place: AtPlace::Unspecified,
            window: CaptureWindow {
                restored_at_ms: 10,
                undone_at_ms: 20,
            },
            capture,
        },
        &async |call| {
            assert_locked(run);
            check_step(call, reply.clone())
        },
        observer,
    )
    .await
}

pub(super) fn assert_no_siblings(run: &RunFixture) {
    let held = RestoreLock::acquire(&run.data).unwrap();
    for path in [held.pending_path().unwrap(), held.ready_path().unwrap()] {
        assert_eq!(
            fs::symlink_metadata(path).unwrap_err().kind(),
            ErrorKind::NotFound
        );
    }
}

fn no_disk_operation(_: Operation, _: Edge, _: &Path) -> io::Result<()> {
    panic!("route must not perform a durable operation")
}

async fn assert_refused_and_unchanged(run: &RunFixture, start: ReplacementStart) {
    let before = snapshot(run.root.path());
    let error = run_private(run, start, &mut no_disk_operation)
        .await
        .unwrap_err();
    assert_refusal(error, RestoreErrorKind::SwapRunUnknown);
    assert_eq!(snapshot(run.root.path()), before);
}

#[tokio::test]
async fn selects_routes_for_all_origins_and_original_presence() {
    use PlacementOrigin::*;

    for origin in [Intent, Ready, Saved, Moved, Installed] {
        for original_present in [false, true] {
            if matches!(origin, Saved) && !original_present {
                continue;
            }
            for start in [Started, ProvenNeverStarted] {
                let run = matrix_run(original_present);
                let original = optional_tree(&run.data);
                let (_, replacement) = origin.cut(&run, original_present).await;
                let replacement_at_data = matches!(origin, Moved | Installed);

                if replacement_at_data && matches!(start, Started) {
                    let before = snapshot(run.root.path());
                    let captured = Cell::new(false);
                    let result = run_private_with_capture(
                        &run,
                        start,
                        |_| {
                            assert_locked(&run);
                            captured.set(true);
                            Err(ErrorKind::Interrupted.into())
                        },
                        &mut no_disk_operation,
                    )
                    .await;
                    assert!(
                        captured.get(),
                        "{origin:?} with original={original_present}"
                    );
                    assert_refusal(result.unwrap_err(), RestoreErrorKind::SwapFailed);
                    assert_eq!(snapshot(run.root.path()), before);
                } else {
                    let expected = if matches!(origin, Intent | Ready) {
                        UndoOutcome::Nothing
                    } else {
                        UndoOutcome::Undone
                    };
                    assert_eq!(
                        run_private(&run, start, &mut disk::unobserved)
                            .await
                            .unwrap(),
                        NoHandoff(expected),
                        "{origin:?} with original={original_present}"
                    );
                    assert_eq!(optional_tree(&run.data), original);
                    assert_eq!(
                        optional_tree(&run.undo.join(TAKEN_BACK)),
                        replacement_at_data.then_some(replacement)
                    );
                    for marker in [UNDOING, UNDONE] {
                        let proof: Value =
                            serde_json::from_slice(&fs::read(run.undo.join(marker)).unwrap())
                                .unwrap();
                        assert_eq!(proof["version"], 1);
                        assert!(proof.get("handoff_sha256").is_none());
                    }
                }
                assert_no_siblings(&run);
            }
        }
    }
}

#[tokio::test]
async fn started_moved_replacement_still_requires_the_exact_staged_pair() {
    let run = matrix_run(false);
    PlacementOrigin::Moved.cut(&run, false).await;
    fs::write(run.data.join("store.db-wal"), b"extra sidecar").unwrap();
    assert_refused_and_unchanged(&run, Started).await;
    assert_no_siblings(&run);
}

#[tokio::test]
async fn never_started_resumes_each_durable_cut_and_repeats() {
    for origin in [PlacementOrigin::Moved, PlacementOrigin::Installed] {
        for original_present in [false, true] {
            let timeline = Timeline::undo(original_present);
            for stop in timeline.cuts() {
                let run = matrix_run(original_present);
                let original = optional_tree(&run.data);
                let (folder, replacement) = origin.cut(&run, original_present).await;
                let mut cut = Cut::new(&timeline, stop);
                let result = run_private(&run, ProvenNeverStarted, &mut |op, edge, path: &Path| {
                    cut.observe(&run, &folder, op, edge, path)
                })
                .await;
                cut.check(result, RestoreErrorKind::SwapFailed);
                assert_no_siblings(&run);

                if timeline.renamed(stop, Site::Undo(UNDOING)) {
                    assert_refused_and_unchanged(&run, Started).await;
                }

                assert_eq!(
                    run_private(&run, ProvenNeverStarted, &mut disk::unobserved)
                        .await
                        .unwrap(),
                    NoHandoff(UndoOutcome::Undone)
                );
                assert_eq!(optional_tree(&run.data), original);
                assert_eq!(snapshot(&run.undo.join(TAKEN_BACK)), replacement);
                assert!(!run.undo.join(ORIGINAL).exists());
                assert_no_siblings(&run);

                let completed = snapshot(run.root.path());
                assert_refused_and_unchanged(&run, Started).await;
                let mut repeat_edges = Vec::new();
                let result = run_private(&run, ProvenNeverStarted, &mut |op, edge, path: &Path| {
                    assert_eq!(op, Operation::SyncParent);
                    assert_eq!(path, run.undo.join(UNDONE));
                    repeat_edges.push(edge);
                    Ok(())
                })
                .await;
                assert_eq!(result.unwrap(), NoHandoff(UndoOutcome::Undone));
                assert_eq!(repeat_edges, [Edge::Before, Edge::After]);
                assert_eq!(snapshot(run.root.path()), completed);
                assert_no_siblings(&run);
            }
        }
    }
}

#[tokio::test]
async fn never_started_refuses_either_sibling_or_either_v2_proof() {
    let run = matrix_run(true);
    PlacementOrigin::Installed.cut(&run, true).await;

    let held = RestoreLock::acquire(&run.data).unwrap();
    let siblings = [held.pending_path().unwrap(), held.ready_path().unwrap()];
    drop(held);
    for sibling in siblings {
        disk::create_record(&sibling)
            .unwrap()
            .write_all(b"existing record")
            .unwrap();
        assert_refused_and_unchanged(&run, ProvenNeverStarted).await;
        fs::remove_file(sibling).unwrap();
    }

    let undoing = run.undo.join(UNDOING);
    let v2 = json!({
        "version": 2,
        "origin": "installed",
        "intent_sha256": format!("{:x}", Sha256::digest(fs::read(run.undo.join(INTENT)).unwrap())),
        "handoff_sha256": "a".repeat(64),
    });
    disk::create_record(&undoing)
        .unwrap()
        .write_all(&serde_json::to_vec(&v2).unwrap())
        .unwrap();
    assert_refused_and_unchanged(&run, ProvenNeverStarted).await;
    fs::remove_file(undoing).unwrap();

    assert_eq!(
        run_private(&run, ProvenNeverStarted, &mut disk::unobserved)
            .await
            .unwrap(),
        NoHandoff(UndoOutcome::Undone)
    );
    // Leave Undoing at version 1 so the completion proof itself must be rejected.
    let undone = run.undo.join(UNDONE);
    let mut v2: Value = serde_json::from_slice(&fs::read(&undone).unwrap()).unwrap();
    v2["version"] = json!(2);
    v2["handoff_sha256"] = json!("a".repeat(64));
    fs::write(undone, serde_json::to_vec(&v2).unwrap()).unwrap();
    assert_refused_and_unchanged(&run, ProvenNeverStarted).await;
    assert_no_siblings(&run);
}

#[tokio::test]
async fn never_started_undo_allows_same_run_place_after_service_rotates_undo_folder() {
    let run = matrix_run(true);
    let original = snapshot(&run.data);
    let (folder, _) = PlacementOrigin::Moved.cut(&run, true).await;
    assert_eq!(
        run_private(&run, ProvenNeverStarted, &mut disk::unobserved)
            .await
            .unwrap(),
        NoHandoff(UndoOutcome::Undone)
    );
    assert_no_siblings(&run);
    same_run_after_service_rotation(&run, &folder, Some(&original)).await;
    assert_no_siblings(&run);
}
