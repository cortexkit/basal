use std::collections::BTreeSet;

use super::super::super::test_support::TreeEntry;
use super::super::undo_impl::undo_observed;
use super::disk::{Edge, Operation};
use super::undo_tests::{hold_undo, optional_tree, run_undo, undo_reply};
use super::*;

const UNDOING: &str = "undoing";
const UNDONE: &str = "undone";
const TAKEN_BACK: &str = "taken-back";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Site {
    Data,
    Stage,
    Undo(&'static str),
}

impl Site {
    fn path(self, run: &RunFixture, stage: &Path) -> PathBuf {
        match self {
            Self::Data => run.data.clone(),
            Self::Stage => stage.to_owned(),
            Self::Undo(name) => run.undo.join(name),
        }
    }
}

// Specify the expected operation order independently of the observer. Deriving
// cuts from a trace alone would let a missing rename or sync go untested.
#[derive(Default)]
struct Timeline(Vec<(Operation, Site)>);

impl Timeline {
    fn marker(&mut self, temp: &'static str, name: &'static str) {
        self.0.push((Operation::SyncFile, Site::Undo(temp)));
        self.0.push((Operation::Rename, Site::Undo(name)));
        self.0.push((Operation::SyncParent, Site::Undo(name)));
    }

    fn swap(&mut self, from: Site, to: Site) {
        self.0.push((Operation::Rename, to));
        self.0.push((Operation::SyncParent, to));
        self.0.push((Operation::SyncParent, from));
    }

    fn place(original_present: bool) -> Self {
        let mut sequence = Self(vec![(Operation::SyncParent, Site::Stage)]);
        sequence.marker(".intent.json.tmp", INTENT);
        sequence.swap(Site::Stage, Site::Undo(READY));
        if original_present {
            sequence.swap(Site::Data, Site::Undo(ORIGINAL));
        }
        sequence.swap(Site::Undo(READY), Site::Data);
        sequence.marker(".installed.tmp", INSTALLED);
        sequence
    }

    fn undo(original_present: bool) -> Self {
        let mut sequence = Self::default();
        sequence.marker(".undoing.tmp", UNDOING);
        sequence.0.extend([
            (Operation::SyncParent, Site::Undo(INTENT)),
            (Operation::SyncParent, Site::Data),
        ]);
        sequence.swap(Site::Data, Site::Undo(TAKEN_BACK));
        if original_present {
            sequence.swap(Site::Undo(ORIGINAL), Site::Data);
        }
        sequence.marker(".undone.tmp", UNDONE);
        sequence
    }

    fn cuts(&self) -> impl Iterator<Item = usize> {
        0..self.0.len() * 2
    }

    fn index(&self, operation: Operation, site: Site, edge: Edge) -> usize {
        2 * self
            .0
            .iter()
            .position(|&point| point == (operation, site))
            .unwrap()
            + usize::from(edge == Edge::After)
    }

    fn renamed(&self, cut: usize, site: Site) -> bool {
        self.index(Operation::Rename, site, Edge::After) <= cut
    }

    fn temporary(
        &self,
        cut: usize,
        temp: &'static str,
        name: &'static str,
    ) -> Option<&'static str> {
        (self.index(Operation::SyncFile, Site::Undo(temp), Edge::Before) <= cut
            && !self.renamed(cut, Site::Undo(name)))
        .then_some(temp)
    }
}

struct Cut<'a> {
    timeline: &'a Timeline,
    stop: usize,
    seen: usize,
}

impl<'a> Cut<'a> {
    fn new(timeline: &'a Timeline, stop: usize) -> Self {
        Self {
            timeline,
            stop,
            seen: 0,
        }
    }

    fn observe(
        &mut self,
        run: &RunFixture,
        stage: &Path,
        op: Operation,
        edge: Edge,
        path: &Path,
    ) -> io::Result<()> {
        let (expected, site) = self.timeline.0[self.seen / 2];
        assert_eq!(op, expected, "wrong operation at cut point {}", self.seen);
        assert_eq!(edge == Edge::After, self.seen % 2 == 1);
        assert!(
            path == site.path(run, stage),
            "wrong path for {site:?} {op:?} {edge:?}"
        );
        assert_locked(run);
        self.seen += 1;
        if self.seen == self.stop + 1 {
            Err(ErrorKind::Interrupted.into())
        } else {
            Ok(())
        }
    }

    fn check(&self, result: Result<impl std::fmt::Debug, RestoreError>, kind: RestoreErrorKind) {
        assert_refusal(result.unwrap_err(), kind);
        assert_eq!(
            self.seen,
            self.stop + 1,
            "did not cut at the requested boundary"
        );
    }
}

fn matrix_run(original_present: bool) -> RunFixture {
    let mut run = fixture().run;
    if original_present {
        seed_local(&run);
        allow_local_loss(&mut run);

        // Copy a live WAL snapshot so the old tree has real, nonempty sidecars.
        // The only live writer is for the producer, never for the destination.
        let producer = run.root.path().join("matrix-producer.db");
        fs::copy(run.data.join(STORE_FILE), &producer).unwrap();
        let writer = rusqlite::Connection::open(&producer).unwrap();
        writer.pragma_update(None, "journal_mode", "WAL").unwrap();
        writer
            .execute("UPDATE flows SET created_at = 2", [])
            .unwrap();
        fs::copy(&producer, run.data.join(STORE_FILE)).unwrap();
        assert!(
            fs::copy(
                producer.with_extension("db-wal"),
                run.data.join("store.db-wal")
            )
            .unwrap()
                > 0
        );
        fs::write(run.data.join("store.db-shm"), b"original stale SHM bytes").unwrap();
        writer.close().unwrap();
    }
    run
}

fn assert_undo_layout<'a>(
    run: &RunFixture,
    dirs: impl IntoIterator<Item = (&'a str, &'a Tree)>,
    records: impl IntoIterator<Item = &'a str>,
) {
    let mut tree = snapshot(&run.undo);
    assert_eq!(tree.remove(Path::new("")), Some(TreeEntry::Directory));
    for (name, expected) in dirs {
        assert_eq!(
            &snapshot(&run.undo.join(name)),
            expected,
            "wrong tree at {name}"
        );
        tree.retain(|path, _| !path.starts_with(name));
    }
    assert!(
        tree.values()
            .all(|entry| matches!(entry, TreeEntry::File(_)))
    );
    assert_eq!(
        tree.keys().map(PathBuf::as_path).collect::<BTreeSet<_>>(),
        records.into_iter().map(Path::new).collect()
    );
}

fn assert_records_retained(before: &Tree, after: &Tree) {
    for (path, entry) in before {
        if path.components().count() == 1 && matches!(entry, TreeEntry::File(_)) {
            assert_eq!(after.get(path), Some(entry));
        }
    }
}

async fn cut_place(run: &RunFixture, timeline: &Timeline, stop: usize) -> (PathBuf, Tree) {
    let held = lock(run).await;
    let staged = stage(run, &held);
    let folder = staged.scratch_folder().to_owned();
    let pair = snapshot(&folder);
    let scratch = tempfile::tempdir_in(run.root.path()).unwrap();
    let mut cut = Cut::new(timeline, stop);
    let result = place_observed(
        &held,
        &run.call,
        &staged,
        &private_dir(scratch.path().join("inventory")),
        &async |call| check_step(call, run.reply.clone()),
        &mut |op, edge, path: &Path| cut.observe(run, &folder, op, edge, path),
    )
    .await;
    let publication = timeline.index(Operation::Rename, Site::Undo(INTENT), Edge::Before);
    cut.check(
        result,
        if stop < publication {
            RestoreErrorKind::StageFailed
        } else {
            RestoreErrorKind::SwapFailed
        },
    );
    (folder, pair)
}

async fn cut_undo(run: &RunFixture, folder: &Path, timeline: &Timeline, stop: usize) {
    let (call, reply) = undo_reply(run);
    let held = hold_undo(&call, &reply).await;
    let mut cut = Cut::new(timeline, stop);
    let result = undo_observed(
        &held,
        &call,
        &async |call| check_step(call, reply.clone()),
        &mut |op, edge, path: &Path| cut.observe(run, folder, op, edge, path),
    )
    .await;
    cut.check(result, RestoreErrorKind::SwapFailed);
}

async fn refuse_fresh_place(run: &RunFixture, folder: &Path) {
    let paths = [run.undo.as_path(), run.data.as_path(), folder];
    let before = paths.map(optional_tree);
    if before[0].as_ref().unwrap().len() == 1 {
        return;
    }
    let held = lock(run).await;
    assert_refusal(
        reserve_stage(&held, &run.call).unwrap_err(),
        RestoreErrorKind::SwapRunUnknown,
    );

    // The real stage cannot be reserved. Supply a freshly staged pair from
    // separate scratch to check that Place itself refuses before inspecting it.
    let scratch = tempfile::tempdir_in(run.root.path()).unwrap();
    let other_source;
    let source = if run.handoff.exists() {
        run
    } else {
        other_source = fixture();
        &other_source.run
    };
    let candidate = stage_at(source, &private_dir(scratch.path().join("candidate")));
    let result = run_place(
        run,
        &held,
        &candidate,
        &private_dir(scratch.path().join("inventory")),
    )
    .await;
    assert_refusal(result.unwrap_err(), RestoreErrorKind::SwapRunUnknown);
    assert_eq!(paths.map(optional_tree), before);
}

fn service_rotate(run: &RunFixture, generation: usize) -> Option<(PathBuf, Tree)> {
    let contents = snapshot(&run.undo);
    if contents.len() == 1 {
        return None;
    }
    let archive = run.undo.with_file_name(format!("matrix-undo-{generation}"));
    assert!(!archive.exists());
    fs::rename(&run.undo, &archive).unwrap();
    private_dir(run.undo.clone());
    assert_eq!(snapshot(&archive), contents);
    Some((archive, contents))
}

async fn same_run_after_service_rotation(run: &RunFixture, folder: &Path, original: Option<&Tree>) {
    let previous = service_rotate(run, 1);
    let handoff = snapshot(&run.handoff);
    let pair = {
        let held = lock(run).await;
        assert_eq!(reserve_stage(&held, &run.call).unwrap(), folder);
        assert_eq!(
            snapshot(folder),
            Tree::from([(PathBuf::new(), TreeEntry::Directory)])
        );
        let staged = stage_at(run, folder);
        let pair = snapshot(folder);
        let scratch = tempfile::tempdir_in(run.root.path()).unwrap();
        let counts = run_place(
            run,
            &held,
            &staged,
            &private_dir(scratch.path().join("inventory")),
        )
        .await
        .unwrap();
        assert_eq!(&counts, staged.counts());
        assert_eq!(snapshot(&run.data), pair);
        assert!(!folder.exists());
        pair
    };
    assert_eq!(run_undo(run).await.unwrap(), UndoOutcome::Undone);
    assert_eq!(optional_tree(&run.data).as_ref(), original);
    assert_eq!(snapshot(&run.handoff), handoff);
    assert_undo_layout(
        run,
        [(TAKEN_BACK, &pair)],
        [INTENT, INSTALLED, UNDOING, UNDONE],
    );
    for (archive, contents) in [previous, service_rotate(run, 2)].into_iter().flatten() {
        assert_eq!(snapshot(&archive), contents);
    }
}

#[tokio::test]
async fn interruption_matrix_place() {
    for original_present in [false, true] {
        let timeline = Timeline::place(original_present);
        for stop in timeline.cuts() {
            let run = matrix_run(original_present);
            let original = optional_tree(&run.data);
            let handoff = snapshot(&run.handoff);
            let (folder, pair) = cut_place(&run, &timeline, stop).await;

            let intent = timeline.renamed(stop, Site::Undo(INTENT));
            let ready = timeline.renamed(stop, Site::Undo(READY));
            let saved = original_present && timeline.renamed(stop, Site::Undo(ORIGINAL));
            let moved = timeline.renamed(stop, Site::Data);
            let installed = timeline.renamed(stop, Site::Undo(INSTALLED));
            let temporary = timeline
                .temporary(stop, ".intent.json.tmp", INTENT)
                .or_else(|| timeline.temporary(stop, ".installed.tmp", INSTALLED));
            let staged_at_ready = (ready && !moved).then_some((READY, &pair));
            let dirs = staged_at_ready
                .into_iter()
                .chain(saved.then_some(ORIGINAL).zip(original.as_ref()));
            let mut records: Vec<_> = intent
                .then_some(INTENT)
                .into_iter()
                .chain(installed.then_some(INSTALLED))
                .chain(temporary)
                .collect();
            assert_undo_layout(&run, dirs, records.iter().copied());
            let destination = if moved {
                Some(&pair)
            } else if saved {
                None
            } else {
                original.as_ref()
            };
            assert_eq!(
                optional_tree(&run.data).as_ref(),
                destination,
                "Place cut {stop}"
            );
            assert_eq!(optional_tree(&folder).as_ref(), (!ready).then_some(&pair));

            refuse_fresh_place(&run, &folder).await;
            let placed = snapshot(&run.undo);
            if intent {
                // Interrupt recovery as well, once its decision is on disk but
                // before it makes either directory move.
                let mut recovery = Timeline::default();
                recovery.marker(".undoing.tmp", UNDOING);
                let sync = Site::Undo(INTENT);
                recovery.0.push((Operation::SyncParent, sync));
                let stop = recovery.index(Operation::SyncParent, sync, Edge::Before) + stop % 2;
                cut_undo(&run, &folder, &recovery, stop).await;
                refuse_fresh_place(&run, &folder).await;
                records.extend([UNDOING, UNDONE]);
            }
            let before = snapshot(&run.undo);
            assert_records_retained(&placed, &before);
            let outcome = if saved || moved {
                UndoOutcome::Undone
            } else {
                UndoOutcome::Nothing
            };
            assert_eq!(run_undo(&run).await.unwrap(), outcome, "Place cut {stop}");
            assert_eq!(optional_tree(&run.data), original);
            assert_eq!(optional_tree(&folder).as_ref(), (!ready).then_some(&pair));
            assert_undo_layout(
                &run,
                staged_at_ready
                    .into_iter()
                    .chain(moved.then_some((TAKEN_BACK, &pair))),
                records,
            );
            let recovered = snapshot(&run.undo);
            assert_records_retained(&before, &recovered);
            assert_eq!(run_undo(&run).await.unwrap(), outcome);
            assert_eq!(optional_tree(&run.data), original);
            assert_eq!(snapshot(&run.undo), recovered);
            assert_eq!(snapshot(&run.handoff), handoff);

            same_run_after_service_rotation(&run, &folder, original.as_ref()).await;
        }
    }
}

fn remove_handoff(run: &RunFixture, handoff: &Tree) -> Vec<(PathBuf, Vec<u8>)> {
    let files = handoff
        .iter()
        .filter_map(|(path, entry)| match entry {
            TreeEntry::Directory => None,
            TreeEntry::File(_) => Some((path.clone(), fs::read(run.handoff.join(path)).unwrap())),
            TreeEntry::Link(_) => panic!("the handoff fixture must not contain links"),
        })
        .collect();
    fs::remove_dir_all(&run.handoff).unwrap();
    files
}

fn resupply_handoff(run: &RunFixture, files: Vec<(PathBuf, Vec<u8>)>, handoff: &Tree) {
    private_dir(run.handoff.clone());
    for (path, bytes) in files {
        let target = run.handoff.join(path);
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        fs::write(target, bytes).unwrap();
    }
    assert_eq!(&snapshot(&run.handoff), handoff);
}

#[tokio::test]
async fn interruption_matrix_undo_modified_install() {
    for original_present in [false, true] {
        let timeline = Timeline::undo(original_present);
        for stop in timeline.cuts() {
            let run = matrix_run(original_present);
            let original = optional_tree(&run.data);
            let folder = {
                let held = lock(&run).await;
                let staged = stage(&run, &held);
                run_place(&run, &held, &staged, &inventory(&run))
                    .await
                    .unwrap();
                staged.scratch_folder().to_owned()
            };
            let handoff = snapshot(&run.handoff);
            let source = remove_handoff(&run, &handoff);

            fs::write(
                run.data.join(STORE_FILE),
                b"new application data, not a SQLite database",
            )
            .unwrap();
            fs::write(run.data.join("store.db-wal"), b"new app sidecar").unwrap();
            fs::create_dir(run.data.join("programs")).unwrap();
            fs::write(run.data.join("programs/new"), b"new program data").unwrap();
            fs::write(run.data.join("unrelated"), PRIVATE_NOTE).unwrap();
            let replacement = snapshot(&run.data);
            let installed = snapshot(&run.undo);

            cut_undo(&run, &folder, &timeline, stop).await;
            let taken = timeline.renamed(stop, Site::Undo(TAKEN_BACK));
            let returned = original_present && timeline.renamed(stop, Site::Data);
            let undoing = timeline.renamed(stop, Site::Undo(UNDOING));
            let undone = timeline.renamed(stop, Site::Undo(UNDONE));
            let temporary = timeline
                .temporary(stop, ".undoing.tmp", UNDOING)
                .or_else(|| timeline.temporary(stop, ".undone.tmp", UNDONE));
            let dirs = taken
                .then_some((TAKEN_BACK, &replacement))
                .into_iter()
                .chain((!returned).then_some(ORIGINAL).zip(original.as_ref()));
            assert_undo_layout(
                &run,
                dirs,
                [INTENT, INSTALLED]
                    .into_iter()
                    .chain(undoing.then_some(UNDOING))
                    .chain(undone.then_some(UNDONE))
                    .chain(temporary),
            );
            let destination = if !taken {
                Some(&replacement)
            } else if returned {
                original.as_ref()
            } else {
                None
            };
            assert_eq!(
                optional_tree(&run.data).as_ref(),
                destination,
                "Undo cut {stop}"
            );
            assert!(!folder.exists());
            refuse_fresh_place(&run, &folder).await;
            let interrupted = snapshot(&run.undo);
            assert_records_retained(&installed, &interrupted);

            if stop >= timeline.index(Operation::SyncParent, Site::Undo(UNDONE), Edge::Before) {
                // If `undone` is visible, the repeat syncs its parent before
                // returning the outcome without any directory moves.
                let repeat = Timeline(vec![(Operation::SyncParent, Site::Undo(UNDONE))]);
                cut_undo(&run, &folder, &repeat, stop % 2).await;
                assert_eq!(snapshot(&run.undo), interrupted);
                refuse_fresh_place(&run, &folder).await;
            }
            assert!(!run.handoff.exists());
            assert_eq!(run_undo(&run).await.unwrap(), UndoOutcome::Undone);
            assert_eq!(optional_tree(&run.data), original);
            assert_undo_layout(
                &run,
                [(TAKEN_BACK, &replacement)],
                [INTENT, INSTALLED, UNDOING, UNDONE]
                    .into_iter()
                    .chain(temporary),
            );
            let recovered = snapshot(&run.undo);
            assert_records_retained(&interrupted, &recovered);
            assert_eq!(run_undo(&run).await.unwrap(), UndoOutcome::Undone);
            assert_eq!(optional_tree(&run.data), original);
            assert_eq!(snapshot(&run.undo), recovered);
            assert!(!run.handoff.exists());
            assert!(!folder.exists());

            resupply_handoff(&run, source, &handoff);
            same_run_after_service_rotation(&run, &folder, original.as_ref()).await;
        }
    }
}
