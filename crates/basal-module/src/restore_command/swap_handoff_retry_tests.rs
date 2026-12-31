use std::sync::Arc;

use basal_core::{Clock, Config, NoHooks};

use crate::dryrun::DryRunConfig;
use crate::engine::EngineConfig;
use crate::module::{Module, ModuleConfig};
use crate::pool::PoolConfig;
use crate::process::WorkerLaunch;

use super::*;

#[path = "swap_consume_tests.rs"]
mod consume_tests;
#[path = "swap_promotion_tests.rs"]
mod promotion_tests;

const LATER: i64 = UNDONE_AT + 100_000;
const PENDING_EDGES: usize = 6;

async fn attempt(
    run: &RunFixture,
    now: i64,
    capture: impl FnOnce(&Connection) -> io::Result<CapturedUndoEffects>,
    observer: &mut impl disk::Observe,
) -> Result<PrivateUndoOutcome, RestoreError> {
    let (call, reply) = undo_reply(run);
    let held = hold_undo(&call, &reply).await;
    undo_private(
        &held,
        &call,
        || Ok(now),
        |conn, _| capture(conn),
        &async |call| check_step(call, reply.clone()),
        observer,
    )
    .await
}

fn siblings(run: &RunFixture) -> (PathBuf, PathBuf) {
    let lock = RestoreLock::acquire(&run.data).unwrap();
    (lock.pending_path().unwrap(), lock.ready_path().unwrap())
}

fn startup_config(run: &RunFixture) -> ModuleConfig {
    ModuleConfig {
        store_path: run.data.join(STORE_FILE),
        durability: disk::sqlite_durability(),
        runtime: Config {
            clock: Clock::manual(LATER),
            ..Config::default()
        },
        pool: PoolConfig::new("unused", WorkerLaunch::Plain),
        engine: EngineConfig::default(),
        dry_run: DryRunConfig::new(run.data.join("dry-run")),
    }
}

fn assert_startup_refused(run: &RunFixture) {
    assert!(!run.data.exists());
    let before = snapshot(run.root.path());
    assert_eq!(
        Module::prepare(&startup_config(run), None, Arc::new(NoHooks))
            .err()
            .unwrap()
            .detail,
        "Undo isn't finished. Run the same Undo again."
    );
    assert!(!run.data.exists());
    assert_eq!(snapshot(run.root.path()), before);
}

mod started_undo_retries_every_cut_with_the_published_exchange {
    use super::*;

    cut_shards!(retry;
        moved_absent: (PlacementOrigin::Moved, "absent") => [first, second],
        moved_database: (PlacementOrigin::Moved, "database") => [first, second],
        moved_empty: (PlacementOrigin::Moved, "empty") => [first, second],
        installed_absent: (PlacementOrigin::Installed, "absent") => [first, second],
        installed_database: (PlacementOrigin::Installed, "database") => [first, second],
        installed_empty: (PlacementOrigin::Installed, "empty") => [first, second],
    );

    async fn retry((origin, original_kind): (PlacementOrigin, &str), shard: CutShard) {
        let original_present = original_kind != "absent";
        let timeline = Timeline::undo(original_present);
        for stop in shard.indices(PENDING_EDGES + timeline.cuts().count()) {
            let run = matrix_run(original_kind == "database");
            if original_kind == "empty" {
                fs::create_dir(&run.data).unwrap();
            }
            let original = optional_tree(&run.data);
            let (stage, replacement) = origin.cut(&run, original_present).await;
            let (pending, ready) = siblings(&run);
            let tail_stop = stop.checked_sub(PENDING_EDGES);
            let mut tail_cut = Cut::new(&timeline, tail_stop.unwrap_or(0));
            let mut seen = 0;
            let cut = attempt(
                &run,
                UNDONE_AT,
                |_| Ok(effects()),
                &mut |op, edge, path: &Path| {
                    let index = seen;
                    seen += 1;
                    if index >= PENDING_EDGES {
                        return tail_cut.observe(&run, &stage, op, edge, path);
                    }
                    assert_locked(&run);
                    assert_eq!(edge == Edge::After, index % 2 == 1);
                    match index / 2 {
                        0 => {
                            assert_eq!(op, Operation::SyncFile);
                            assert_eq!(path.parent(), pending.parent());
                            assert_ne!(path, pending);
                        }
                        1 => assert_eq!((op, path), (Operation::Rename, pending.as_path())),
                        2 => assert_eq!((op, path), (Operation::SyncParent, pending.as_path())),
                        _ => unreachable!(),
                    }
                    if index == stop {
                        Err(ErrorKind::Interrupted.into())
                    } else {
                        Ok(())
                    }
                },
            )
            .await;
            assert_refusal(cut.unwrap_err(), RestoreErrorKind::SwapFailed);
            assert_eq!(seen, stop + 1);

            let renamed = |site| tail_stop.is_some_and(|stop| timeline.renamed(stop, site));
            let taken = renamed(Site::Undo(TAKEN_BACK));
            let returned = original_present && renamed(Site::Data);
            let done = renamed(Site::Undo(UNDONE));
            assert_eq!(pending.exists(), stop >= 3);
            assert_eq!(
                run.undo.join(UNDOING).exists(),
                renamed(Site::Undo(UNDOING))
            );
            assert_eq!(run.undo.join(UNDONE).exists(), done);
            assert_eq!(
                optional_tree(&run.undo.join(ORIGINAL)).as_ref(),
                if returned { None } else { original.as_ref() }
            );
            assert_eq!(
                optional_tree(&run.undo.join(TAKEN_BACK)).as_ref(),
                taken.then_some(&replacement)
            );
            assert_eq!(
                optional_tree(&run.data).as_ref(),
                if returned {
                    original.as_ref()
                } else if taken {
                    None
                } else {
                    Some(&replacement)
                }
            );
            if tail_stop
                == Some(timeline.index(Operation::Rename, Site::Undo(TAKEN_BACK), Edge::After))
            {
                assert_startup_refused(&run);
            }

            let previous = pending.exists().then(|| fs::read(&pending).unwrap());
            let previous_proofs = snapshot(&run.undo);
            let mut observed = Vec::new();
            let result = attempt(
                &run,
                LATER,
                |_| {
                    assert!(
                        previous.is_none(),
                        "a visible pending record must prevent recapture"
                    );
                    Ok(effects_at(LATER))
                },
                &mut |op, edge, path: &Path| {
                    assert_locked(&run);
                    observed.push((op, edge, path.to_owned()));
                    Ok(())
                },
            )
            .await;
            let PrivateUndoOutcome::Ready(binding) = result
                .unwrap_or_else(|error| panic!("{origin:?}/{original_kind} cut {stop}: {error:?}"))
            else {
                panic!("a completed started Undo must return the ready exchange");
            };
            let bytes = fs::read(&ready).unwrap();
            if let Some(previous) = &previous {
                assert_eq!(&bytes, previous);
                let expected_sync = if done {
                    run.undo.join(UNDONE)
                } else {
                    pending.clone()
                };
                assert_eq!(
                    observed[0],
                    (Operation::SyncParent, Edge::Before, expected_sync)
                );
            }
            if done {
                assert_eq!(
                    observed,
                    [
                        (Operation::SyncParent, Edge::Before, run.undo.join(UNDONE)),
                        (Operation::SyncParent, Edge::After, run.undo.join(UNDONE)),
                        (Operation::Rename, Edge::Before, ready.clone()),
                        (Operation::Rename, Edge::After, ready.clone()),
                        (Operation::SyncParent, Edge::Before, ready.clone()),
                        (Operation::SyncParent, Edge::After, ready.clone()),
                    ],
                    "a completed receipt only needs promotion"
                );
            }
            let (record, digest) = HandoffRecord::read(bytes.as_slice()).unwrap();
            let expected_time = if previous.is_some() { UNDONE_AT } else { LATER };
            assert_eq!(record.apply_inputs().restored_at_ms, RESTORED);
            assert_eq!(record.apply_inputs().undone_at_ms, expected_time);
            assert!(
                record.effects().canonical_json()
                    == effects_at(expected_time).effects.canonical_json()
            );
            assert!(binding.exchange_id == *record.exchange_id());
            assert!(binding.handoff_digest == digest);
            assert!(!pending.exists());
            assert!(!run.undo.join(ORIGINAL).exists());
            assert_eq!(optional_tree(&run.data), original);
            assert_eq!(snapshot(&run.undo.join(TAKEN_BACK)), replacement);
            assert_records_retained(&previous_proofs, &snapshot(&run.undo));
            assert!(run.undo.join(UNDONE).is_file());
        }
    }
}

fn never_capture(_: &Connection) -> io::Result<CapturedUndoEffects> {
    panic!("a retry must not capture again")
}

async fn cut_after(run: &RunFixture, now: i64, path: &Path, operation: Operation) {
    let cut = attempt(
        run,
        now,
        |_: &Connection| {
            assert_eq!(now, UNDONE_AT, "a retry must not capture again");
            Ok(effects())
        },
        &mut |op, edge, observed: &Path| {
            if (op, edge, observed) == (operation, Edge::After, path) {
                Err(ErrorKind::Interrupted.into())
            } else {
                Ok(())
            }
        },
    )
    .await;
    assert_refusal(cut.unwrap_err(), RestoreErrorKind::SwapFailed);
    assert!(path.exists());
}

async fn assert_retry_refused(run: &RunFixture) {
    let before = snapshot(run.root.path());
    let result = attempt(run, LATER, never_capture, &mut no_disk_operation).await;
    assert_refusal(result.unwrap_err(), RestoreErrorKind::SwapRunUnknown);
    assert_eq!(snapshot(run.root.path()), before);
}

#[tokio::test]
async fn retry_checks_saved_database_before_finishing_undo_moves() {
    for origin in [PlacementOrigin::Installed, PlacementOrigin::Saved] {
        let run = matrix_run(true);
        origin.cut(&run, true).await;
        cut_after(&run, UNDONE_AT, &run.undo.join(UNDOING), Operation::Rename).await;

        // Keep the store ID and file number unchanged but make a data
        // constraint fail quick_check after the first Undo already passed it.
        let original = Connection::open(run.undo.join(ORIGINAL).join(STORE_FILE)).unwrap();
        original
            .execute_batch(
                "CREATE TABLE damage (n INTEGER); INSERT INTO damage VALUES (NULL);
                 PRAGMA writable_schema=ON;
                 UPDATE sqlite_schema SET sql='CREATE TABLE damage (n INTEGER NOT NULL)'
                 WHERE name='damage'; PRAGMA writable_schema=OFF;",
            )
            .unwrap();
        drop(original);
        let before = snapshot(run.root.path());

        let error = attempt(&run, LATER, never_capture, &mut disk::unobserved)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "The earlier data is damaged. Nothing was changed."
        );
        assert_eq!(error.kind(), RestoreErrorKind::EarlierDataDamaged);
        assert_eq!(snapshot(run.root.path()), before);
    }
}

#[tokio::test]
async fn partial_handoff_retries_after_changed_step_refuses_without_writing() {
    let run = matrix_run(true);
    let original = snapshot(&run.data);
    let (_, replacement) = PlacementOrigin::Installed.cut(&run, true).await;
    cut_after(
        &run,
        UNDONE_AT,
        &run.undo.join(TAKEN_BACK),
        Operation::Rename,
    )
    .await;
    let (pending, _) = siblings(&run);
    let published = fs::read(&pending).unwrap();
    let before = snapshot(run.root.path());

    let (call, mut reply) = undo_reply(&run);
    let held = hold_undo(&call, &reply).await;
    reply["confirmed_at_ms"] = json!(43);
    let result = undo_private(
        &held,
        &call,
        || Ok(LATER),
        |conn, _| never_capture(conn),
        &async |call| check_step(call, reply.clone()),
        &mut no_disk_operation,
    )
    .await;
    assert_refusal(result.unwrap_err(), RestoreErrorKind::SwapRunUnknown);
    drop(held);
    assert_eq!(snapshot(run.root.path()), before);

    let result = attempt(&run, LATER + 1, never_capture, &mut disk::unobserved).await;
    assert!(matches!(result.unwrap(), PrivateUndoOutcome::Ready(_)));
    let (_, ready) = siblings(&run);
    assert!(!pending.exists());
    assert_eq!(fs::read(&ready).unwrap(), published);
    assert_eq!(snapshot(&run.data), original);
    assert_eq!(snapshot(&run.undo.join(TAKEN_BACK)), replacement);
}

#[tokio::test]
async fn retry_refuses_conflicting_siblings_and_undoing_without_pending() {
    let run = matrix_run(false);
    PlacementOrigin::Moved.cut(&run, false).await;
    let (pending, ready) = siblings(&run);
    cut_after(&run, UNDONE_AT, &pending, Operation::Rename).await;

    for (proof, now) in [(UNDOING, LATER), (UNDONE, LATER + 1)] {
        fs::copy(&pending, &ready).unwrap();
        assert_retry_refused(&run).await;
        fs::remove_file(&ready).unwrap();
        cut_after(&run, now, &run.undo.join(proof), Operation::Rename).await;
        if proof == UNDOING {
            let held_name = run.root.path().join("held-record");
            fs::rename(&pending, &held_name).unwrap();
            assert_retry_refused(&run).await;
            fs::rename(&held_name, &pending).unwrap();
        }
    }
    fs::copy(&pending, &ready).unwrap();
    assert_retry_refused(&run).await;
    fs::remove_file(&ready).unwrap();
    // A ready record must be checked against the exact completed exchange.
    let mut bytes = fs::read(&pending).unwrap();
    bytes.push(b' ');
    fs::write(&ready, bytes).unwrap();
    fs::remove_file(&pending).unwrap();
    assert_retry_refused(&run).await;
}

#[tokio::test]
async fn pending_retry_checks_the_live_wal_and_saved_original_before_writing() {
    let run = matrix_run(true);
    PlacementOrigin::Installed.cut(&run, true).await;
    let (pending, _) = siblings(&run);
    let producer = WalProducer::new(&run);
    producer.edit(&run, "captured");
    let wal = run.data.join(WAL);
    let original_wal = fs::read(&wal).unwrap();
    cut_after(&run, UNDONE_AT, &pending, Operation::Rename).await;

    producer.edit(&run, "changed");
    assert_retry_refused(&run).await;
    fs::write(&wal, original_wal).unwrap();

    let intent = run.undo.join(INTENT);
    let intent_bytes = fs::read(&intent).unwrap();
    let mut different = intent_bytes.clone();
    different.push(b' ');
    fs::write(&intent, different).unwrap();
    assert_retry_refused(&run).await;
    fs::write(&intent, intent_bytes).unwrap();

    let saved = run.undo.join(ORIGINAL).join(STORE_FILE);
    let original = run.root.path().join("bound-main");
    fs::rename(&saved, &original).unwrap();
    fs::copy(&original, &saved).unwrap();
    assert_retry_refused(&run).await;
    fs::remove_file(&saved).unwrap();
    fs::rename(&original, &saved).unwrap();

    let result = attempt(&run, LATER + 1, never_capture, &mut disk::unobserved).await;
    assert!(matches!(result.unwrap(), PrivateUndoOutcome::Ready(_)));
}

#[tokio::test]
async fn bound_undoing_and_undone_retry_require_the_exact_current_proofs() {
    let run = matrix_run(true);
    PlacementOrigin::Moved.cut(&run, true).await;
    let undoing = run.undo.join(UNDOING);
    let undone = run.undo.join(UNDONE);
    cut_after(&run, UNDONE_AT, &undoing, Operation::Rename).await;

    let receipt_bytes = fs::read(&undoing).unwrap();
    let mut receipt: Value = serde_json::from_slice(&receipt_bytes).unwrap();
    receipt["handoff_sha256"] = json!("0".repeat(64));
    fs::write(&undoing, serde_json::to_vec(&receipt).unwrap()).unwrap();
    assert_retry_refused(&run).await;
    fs::write(&undoing, &receipt_bytes).unwrap();
    cut_after(&run, LATER, &undone, Operation::Rename).await;

    // Whitespace leaves the decoded Undoing receipt unchanged, but Undone binds its exact bytes.
    let mut different = receipt_bytes.clone();
    different.push(b' ');
    fs::write(&undoing, different).unwrap();
    assert_retry_refused(&run).await;
    fs::write(&undoing, receipt_bytes).unwrap();

    let main = run.data.join(STORE_FILE);
    let original = run.root.path().join("bound-main");
    fs::rename(&main, &original).unwrap();
    fs::copy(&original, &main).unwrap();
    assert_retry_refused(&run).await;
    fs::remove_file(&main).unwrap();
    fs::rename(&original, &main).unwrap();

    let result = attempt(&run, LATER + 1, never_capture, &mut disk::unobserved).await;
    assert!(matches!(result.unwrap(), PrivateUndoOutcome::Ready(_)));
}
