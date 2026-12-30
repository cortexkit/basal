use basal_core::restore_at_rest::undo::UndoEffects;

use super::*;
use crate::restore_command::inventory::undo_bindings::{OriginalLocation, check_original};
use crate::restore_command::stage::open_immutable;
use crate::restore_command::swap::undo_consume::fresh_stage_path;
use crate::restore_command::test_support::seed_store;

fn seed_empty(run: &RunFixture, empty: bool) {
    if empty {
        fs::create_dir(&run.data).unwrap();
    }
}

async fn fresh_ready(empty: bool) -> (RunFixture, HandoffBinding, PathBuf) {
    let run = matrix_run(false);
    seed_empty(&run, empty);
    let binding = completed(&run, empty).await;
    let lock = RestoreLock::acquire(&run.data).unwrap();
    let stage = fresh_stage_path(&lock, &binding.exchange_id).unwrap();
    (run, binding, stage)
}

fn consume_fresh(
    run: &RunFixture,
    binding: &HandoffBinding,
    observer: &mut impl disk::Observe,
) -> io::Result<RestoreLock> {
    consume_ready(
        RestoreLock::acquire(&run.data).unwrap(),
        Some(binding),
        disk::sqlite_durability(),
        |store, effects, inputs| apply_undo(store, inputs, effects).map_err(io::Error::other),
        observer,
    )
}

#[tokio::test]
async fn consume_fresh_original_without_effects_keeps_the_bound_place() {
    for empty in [false, true] {
        let run = matrix_run(false);
        seed_empty(&run, empty);
        PlacementOrigin::Installed.cut(&run, empty).await;
        let PrivateUndoOutcome::Ready(binding) = attempt(
            &run,
            UNDONE_AT,
            |_| Ok(UndoEffects::never_started(RUN_ID, RESTORED, UNDONE_AT).unwrap()),
            &mut disk::unobserved,
        )
        .await
        .unwrap() else {
            panic!("expected a ready handoff");
        };
        let (_, ready) = siblings(&run);
        let record = HandoffRecord::read(fs::read(&ready).unwrap().as_slice())
            .unwrap()
            .0;
        let lock = consume_ready(
            RestoreLock::acquire(&run.data).unwrap(),
            Some(&binding),
            disk::sqlite_durability(),
            |_, _, _| panic!("an unused replacement with no effects must not open a store"),
            &mut |op, _, path: &Path| {
                assert!(matches!(
                    op,
                    Operation::Rename | Operation::SyncParent | Operation::RemoveRetired
                ));
                assert_ne!(path, run.data);
                Ok(())
            },
        )
        .unwrap();
        check_original(&lock, OriginalLocation::Destination, record.original()).unwrap();
        assert!(!ready.exists());
        assert!(
            !fresh_stage_path(&lock, &binding.exchange_id)
                .unwrap()
                .exists()
        );
    }
}

fn assert_published(run: &RunFixture, binding: &HandoffBinding, stage: &Path) {
    assert_no_siblings(run);
    assert!(!stage.exists());
    let lock = RestoreLock::acquire(&run.data).unwrap();
    Stage::complete(&lock, lock.canonical_folder()).unwrap();
    let conn = open_immutable(&run.data.join(STORE_FILE)).unwrap();
    let (count, exchange): (i64, String) = conn
        .query_row(
            "SELECT count(*), max(exchange_id) FROM undo_exchanges",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(count, 1);
    assert_eq!(exchange, binding.exchange_id.as_str());
}

mod consume_fresh_original_retries_every_disk_edge {
    use super::*;

    cut_shards!(retry;
        absent: false => [first, second, third, fourth],
        empty: true => [first, second, third, fourth],
    );

    async fn retry(empty: bool, shard: CutShard) {
        let (run, binding, stage) = fresh_ready(empty).await;
        let mut edges = Vec::new();
        drop(
            consume_fresh(&run, &binding, &mut |op, edge, _: &Path| {
                edges.push((op, edge));
                Ok(())
            })
            .unwrap(),
        );
        assert_published(&run, &binding, &stage);

        for stop in shard.indices(edges.len()) {
            let target = edges[stop];
            let (run, binding, stage) = fresh_ready(empty).await;
            let mut observed = 0;
            let first = consume_fresh(&run, &binding, &mut |op, edge, _: &Path| {
                assert_locked(&run);
                assert_eq!((op, edge), edges[observed]);
                observed += 1;
                if observed == stop + 1 {
                    return Err(ErrorKind::Interrupted.into());
                }
                Ok(())
            });
            if target.0 == Operation::RemoveRetired {
                drop(first.unwrap());
            } else {
                assert_eq!(first.err().unwrap().kind(), ErrorKind::Interrupted);
            }
            assert_eq!(observed, stop + 1);
            let (_, ready) = siblings(&run);
            if ready.exists() {
                let published = run.data.join(STORE_FILE).exists();
                let waiting_to_publish = empty && !run.data.exists();
                let pair = if published {
                    Some(snapshot(&run.data))
                } else if waiting_to_publish {
                    Some(snapshot(&stage))
                } else {
                    None
                };
                if pair.is_some() {
                    let again = consume_fresh(&run, &binding, &mut |op, edge, _: &Path| {
                        assert_ne!(op, Operation::ApplyUndoEffects);
                        assert_ne!(op, Operation::RemoveUndoStage);
                        if (op, edge) == (Operation::SyncParent, Edge::Before) {
                            Err(ErrorKind::Interrupted.into())
                        } else {
                            Ok(())
                        }
                    });
                    assert_eq!(again.err().unwrap().kind(), ErrorKind::Interrupted);
                    assert!(ready.exists());
                }
                drop(
                    consume_fresh(&run, &binding, &mut |op, _, _: &Path| {
                        if pair.is_some() {
                            assert_ne!(op, Operation::ApplyUndoEffects);
                            assert_ne!(op, Operation::RemoveUndoStage);
                        }
                        Ok(())
                    })
                    .unwrap_or_else(|error| panic!("retry after {target:?} failed: {error}")),
                );
                if let Some(pair) = pair {
                    assert_eq!(snapshot(&run.data), pair);
                }
            }
            assert_published(&run, &binding, &stage);
        }
    }
}

#[tokio::test]
async fn consume_fresh_original_retries_cuts_while_discarding_an_incomplete_stage() {
    for (operation, edge) in [Operation::RemoveUndoStageEntry, Operation::RemoveUndoStage]
        .into_iter()
        .flat_map(|op| [Edge::Before, Edge::After].map(|edge| (op, edge)))
    {
        let (run, binding, stage) = fresh_ready(true).await;
        private_dir(stage.clone());
        fs::write(stage.join(STORE_FILE), b"interrupted bootstrap").unwrap();
        let log = stage.join("run-log");
        let epoch = log.join("e1");
        private_dir(log);
        private_dir(epoch.clone());
        disk::create_record(&epoch.join("0000000000000001.seg"))
            .unwrap()
            .write_all(b"partial segment header")
            .unwrap();
        let attempt = consume_fresh(&run, &binding, &mut |op, at, _: &Path| {
            if (op, at) == (operation, edge) {
                Err(ErrorKind::Interrupted.into())
            } else {
                Ok(())
            }
        });
        assert_eq!(attempt.err().unwrap().kind(), ErrorKind::Interrupted);
        assert!(run.data.is_dir());
        assert!(run.data.read_dir().unwrap().next().is_none());
        drop(consume_fresh(&run, &binding, &mut disk::unobserved).unwrap());
        assert_published(&run, &binding, &stage);
    }
}

fn assert_fresh_refused_unchanged(run: &RunFixture, binding: &HandoffBinding) {
    let before = snapshot(run.root.path());
    let error = consume_ready(
        RestoreLock::acquire(&run.data).unwrap(),
        Some(binding),
        disk::sqlite_durability(),
        |_, _, _| panic!("a foreign place reached application"),
        &mut disk::unobserved,
    )
    .err()
    .expect("a foreign place must refuse");
    assert!(error.get_ref().is_none());
    assert_eq!(snapshot(run.root.path()), before);
}

#[tokio::test]
async fn consume_fresh_original_refuses_a_lost_empty_folder_without_a_finished_stage() {
    let (run, binding, stage) = fresh_ready(true).await;
    let bound = run.root.path().join("bound-empty");
    fs::rename(&run.data, bound).unwrap();
    fs::create_dir(&run.data).unwrap();
    assert_fresh_refused_unchanged(&run, &binding);
    fs::remove_dir(&run.data).unwrap();
    assert_fresh_refused_unchanged(&run, &binding);
    private_dir(stage.clone());
    fs::write(stage.join(STORE_FILE), b"incomplete store").unwrap();
    assert_fresh_refused_unchanged(&run, &binding);
}

#[tokio::test]
async fn consume_fresh_original_refuses_run_records_or_a_wrong_log_header() {
    let (run, binding, stage) = fresh_ready(true).await;
    let cut = consume_fresh(&run, &binding, &mut |op, edge, _: &Path| {
        if (op, edge) == (Operation::RemoveEmptyOriginal, Edge::After) {
            Err(ErrorKind::Interrupted.into())
        } else {
            Ok(())
        }
    });
    assert_eq!(cut.err().unwrap().kind(), ErrorKind::Interrupted);
    assert!(!run.data.exists());
    let active = stage.join("run-log/e1/0000000000000001.seg");
    fs::OpenOptions::new()
        .append(true)
        .open(&active)
        .unwrap()
        .write_all(b"unexpected bytes after the segment header")
        .unwrap();
    assert_fresh_refused_unchanged(&run, &binding);
    fs::copy(stage.join("run-log/e1/0000000000000002.seg"), &active).unwrap();
    assert_fresh_refused_unchanged(&run, &binding);

    let (other, other_binding, _) = fresh_ready(false).await;
    drop(consume_fresh(&other, &other_binding, &mut disk::unobserved).unwrap());
    fs::copy(other.data.join("run-log/e1/0000000000000001.seg"), active).unwrap();
    assert_fresh_refused_unchanged(&run, &binding);
}

#[tokio::test]
async fn consume_fresh_original_preserves_a_file_added_to_the_empty_place() {
    let (run, binding, stage) = fresh_ready(true).await;
    let note = run.data.join("note.txt");
    fs::write(&note, b"belongs here").unwrap();
    assert_fresh_refused_unchanged(&run, &binding);
    fs::remove_file(&note).unwrap();

    let stopped = consume_fresh(&run, &binding, &mut |op, edge, _: &Path| {
        if (op, edge) == (Operation::RemoveEmptyOriginal, Edge::Before) {
            fs::write(&note, b"arrived just before removal").unwrap();
        }
        Ok(())
    });
    assert!(stopped.is_err());
    assert_eq!(fs::read(&note).unwrap(), b"arrived just before removal");
    assert!(stage.is_dir());
    assert_fresh_refused_unchanged(&run, &binding);
}

#[tokio::test]
async fn consume_fresh_original_refuses_a_foreign_store_and_conflicting_receipts() {
    let (run, binding, _) = fresh_ready(false).await;
    let path = seed_store(&run.data);
    assert_fresh_refused_unchanged(&run, &binding);

    let (_, ready) = siblings(&run);
    let record = HandoffRecord::read(fs::read(ready).unwrap().as_slice())
        .unwrap()
        .0;
    let mut inputs = record.apply_inputs();
    inputs.exchange_id = "a-different-exchange";
    let store = Store::open(&path, disk::sqlite_durability()).unwrap();
    assert_eq!(
        apply_undo(&store, inputs, record.effects()).unwrap(),
        ApplyOutcome::Applied
    );
    drop(store);
    assert_fresh_refused_unchanged(&run, &binding);

    let (run, binding, _) = fresh_ready(false).await;
    let path = seed_store(&run.data);
    let (_, ready) = siblings(&run);
    let record = HandoffRecord::read(fs::read(ready).unwrap().as_slice())
        .unwrap()
        .0;
    let store = Store::open(&path, disk::sqlite_durability()).unwrap();
    apply_undo(&store, record.apply_inputs(), record.effects()).unwrap();
    drop(store);
    let conn = Connection::open(path).unwrap();
    conn.execute("UPDATE undo_exchanges SET effects_digest=zeroblob(32)", [])
        .unwrap();
    conn.close().unwrap();
    assert_fresh_refused_unchanged(&run, &binding);
}

#[tokio::test]
async fn consume_fresh_original_refuses_a_link_at_the_stage_name() {
    let (run, binding, stage) = fresh_ready(false).await;
    let foreign = run.root.path().join("foreign");
    private_dir(foreign.clone());
    let marker = foreign.join("note.txt");
    fs::write(&marker, b"leave in place").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&foreign, &stage).unwrap();
    #[cfg(windows)]
    assert!(
        std::process::Command::new("cmd")
            .args(["/C", "mklink", "/J"])
            .arg(&stage)
            .arg(&foreign)
            .status()
            .unwrap()
            .success()
    );

    let (_, ready) = siblings(&run);
    let ready_bytes = fs::read(&ready).unwrap();
    let target = fs::read_link(&stage).unwrap();
    assert!(consume_fresh(&run, &binding, &mut no_disk_operation).is_err());
    assert_eq!(fs::read_link(&stage).unwrap(), target);
    assert_eq!(fs::read(&marker).unwrap(), b"leave in place");
    assert_eq!(fs::read(ready).unwrap(), ready_bytes);
    assert!(!run.data.exists());
    #[cfg(windows)]
    fs::remove_dir(&stage).unwrap();
}
