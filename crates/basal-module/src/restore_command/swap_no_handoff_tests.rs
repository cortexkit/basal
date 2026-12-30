use super::*;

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

pub(super) fn assert_no_siblings(run: &RunFixture) {
    let held = RestoreLock::acquire(&run.data).unwrap();
    for path in [held.pending_path().unwrap(), held.ready_path().unwrap()] {
        assert_eq!(
            fs::symlink_metadata(path).unwrap_err().kind(),
            ErrorKind::NotFound
        );
    }
}

#[tokio::test]
async fn non_replacement_origins_have_bound_proofs_without_a_handoff() {
    for (origin, present, expected) in [
        (PlacementOrigin::Intent, false, UndoOutcome::Nothing),
        (PlacementOrigin::Ready, true, UndoOutcome::Nothing),
        (PlacementOrigin::Saved, true, UndoOutcome::Undone),
    ] {
        let run = matrix_run(present);
        let original = optional_tree(&run.data);
        origin.cut(&run, present).await;
        assert_eq!(run_undo(&run).await.unwrap(), expected);
        assert_eq!(optional_tree(&run.data), original);
        assert!(!run.undo.join(TAKEN_BACK).exists());
        for marker in [UNDOING, UNDONE] {
            let proof: Value =
                serde_json::from_slice(&fs::read(run.undo.join(marker)).unwrap()).unwrap();
            assert_eq!(proof["version"], 2);
            assert!(proof.get("handoff_sha256").is_none());
        }
        assert_no_siblings(&run);
    }
}

#[tokio::test]
async fn moved_replacement_still_requires_the_exact_staged_pair() {
    let run = matrix_run(false);
    PlacementOrigin::Moved.cut(&run, false).await;
    fs::write(run.data.join("store.db-wal"), b"extra sidecar").unwrap();
    let before = snapshot(run.root.path());
    assert_refusal(
        run_undo(&run).await.unwrap_err(),
        RestoreErrorKind::SwapRunUnknown,
    );
    assert_eq!(snapshot(run.root.path()), before);
    assert_no_siblings(&run);
}
