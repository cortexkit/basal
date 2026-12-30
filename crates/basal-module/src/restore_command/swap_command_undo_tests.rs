use std::rc::Rc;

use cortexkit_restore::answer::AnswerResult;

use super::*;
use crate::restore_command::command::{check_or_place_with, undo_with};
use crate::restore_command::swap::disk::{Edge, Operation};

async fn used_fixture(original: AtPlace) -> HandoffFixture {
    prepare_used_fixture(backup(true, |_| {}), original, seed_store).await
}

async fn prepare_used_fixture(
    fixture: HandoffFixture,
    original: AtPlace,
    seed: impl FnOnce(&Path) -> PathBuf,
) -> HandoffFixture {
    let run = &fixture.run;
    match original {
        AtPlace::Absent => {}
        AtPlace::Empty => {
            private_dir(run.data.clone());
        }
        AtPlace::Database => {
            seed(&run.data);
        }
    }
    place(run, NOW).await;
    let module = start_placed(run);
    module
        .flow_tool(&context(), &flow_request("command-cut"))
        .unwrap();
    drop(module);
    fs::write(run.data.join("replacement-only"), b"new data").unwrap();
    fixture
}

fn assert_completed(run: &RunFixture, expected_time: i64) {
    let lock = RestoreLock::acquire(&run.data).unwrap();
    assert!(!lock.handoff_present().unwrap());
    assert!(
        !fs::read_dir(lock.canonical_folder().parent().unwrap())
            .unwrap()
            .any(|entry| {
                entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".basal-undo-stage-")
            })
    );
    assert!(!run.undo.join("original").exists());
    assert_eq!(
        fs::read(run.undo.join("taken-back/replacement-only")).unwrap(),
        b"new data"
    );
    let conn = Connection::open(run.data.join(STORE_FILE)).unwrap();
    let receipt = conn
        .query_row(
            "SELECT count(*), min(undone_at_ms) FROM undo_exchanges",
            [],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
        )
        .unwrap();
    assert_eq!(receipt, (1, expected_time));
}

mod undo_command_resumes_every_observed_cut_with_one_applied_exchange {
    use super::*;

    cut_shards!(resume;
        database: AtPlace::Database => [first, second, third, fourth],
        empty: AtPlace::Empty => [first, second, third, fourth],
        absent: AtPlace::Absent => [first, second, third, fourth],
    );

    async fn fixture(original: AtPlace) -> HandoffFixture {
        let (main, lease) = matrix_store_pair(false);
        prepare_used_fixture(backup_with_pair(true, main, lease), original, |path| {
            let (main, lease) = matrix_store_pair(true);
            write_store_pair(path, main, lease)
        })
        .await
    }

    async fn resume(original: AtPlace, shard: CutShard) {
        let baseline = fixture(original).await;
        let mut operations = Vec::new();
        assert_eq!(
            command_undo(&baseline.run, UNDONE, &mut |op, edge, _: &Path| {
                operations.push((op, edge));
                Ok(())
            })
            .await
            .result,
            AnswerResult::Undone
        );
        assert!(operations.contains(&(Operation::ApplyUndoEffects, Edge::Before)));
        assert!(operations.contains(&(Operation::ApplyUndoEffects, Edge::After)));
        assert!(operations.contains(&(Operation::RemoveRetired, Edge::After)));
        assert_completed(&baseline.run, UNDONE);

        for cut in shard.indices(operations.len()) {
            let operation = operations[cut];
            let fixture = fixture(original).await;
            let run = Rc::new(fixture.run);
            let child = run.clone();
            let local = tokio::task::LocalSet::new();
            let stopped = local
                .run_until(async move {
                    tokio::task::spawn_local(async move {
                        let mut seen = 0;
                        command_undo(&child, UNDONE, &mut |op, edge, _: &Path| {
                            if seen == cut {
                                assert_eq!((op, edge), operation);
                                std::panic::panic_any("interrupted Undo");
                            }
                            seen += 1;
                            Ok(())
                        })
                        .await
                    })
                    .await
                })
                .await
                .unwrap_err();
            assert_eq!(
                stopped.into_panic().downcast_ref::<&str>(),
                Some(&"interrupted Undo")
            );

            let lock = RestoreLock::acquire(&run.data).unwrap();
            let guarded = lock.handoff_present().unwrap();
            drop(lock);
            if guarded {
                let before = snapshot(run.root.path());
                assert_eq!(
                    Module::prepare(
                        &module_config(&run, UNDONE),
                        None,
                        Arc::new(basal_core::NoHooks)
                    )
                    .err()
                    .unwrap()
                    .detail,
                    "an unfinished Undo must complete before Automations can start"
                );
                assert_eq!(snapshot(run.root.path()), before);
            }
            let published = guarded || run.undo.join("taken-back").exists();
            let retry = UNDONE + 10;
            let answer = command_undo(&run, retry, &mut disk::unobserved).await;
            let mut wire = Vec::new();
            assert_eq!(answer.write_to(&mut wire).unwrap(), 0);
            assert_eq!(
                wire.split(|byte| *byte == b'\n')
                    .filter(|line| !line.is_empty())
                    .count(),
                1
            );
            let line: Value = serde_json::from_slice(&wire).unwrap();
            assert_eq!(line["result"], "undone");
            assert!(line.get("pending_start").is_none());
            assert_completed(&run, if published { UNDONE } else { retry });
            let before = snapshot(run.root.path());
            assert_eq!(
                command_undo(&run, retry + 1, &mut disk::unobserved)
                    .await
                    .result,
                AnswerResult::Undone
            );
            assert_eq!(snapshot(run.root.path()), before);
        }
    }
}

async fn pause_at_ready(run: &RunFixture) -> PathBuf {
    let lock = RestoreLock::acquire(&run.data).unwrap();
    let ready = lock.ready_path().unwrap();
    drop(lock);
    let answer = command_undo(run, UNDONE, &mut |op, edge, path: &Path| {
        if (op, edge, path) == (Operation::Rename, Edge::After, ready.as_path()) {
            Err(io::ErrorKind::Interrupted.into())
        } else {
            Ok(())
        }
    })
    .await;
    assert_eq!(answer.result, AnswerResult::Refused);
    assert!(ready.is_file());
    ready
}

#[tokio::test]
async fn undo_command_refuses_unreadable_outgoing_and_full_disk_before_any_move() {
    let fixture = used_fixture(AtPlace::Database).await;
    let run = &fixture.run;
    let store = run.data.join(STORE_FILE);
    let good = fs::read(&store).unwrap();
    fs::write(&store, b"unreadable outgoing store").unwrap();
    let before = snapshot(run.root.path());
    let answer = command_undo(run, UNDONE, &mut disk::unobserved).await;
    assert_eq!(answer.code, "here_unreadable");
    assert!(answer.sentence.contains("Nothing was changed."));
    assert_eq!(snapshot(run.root.path()), before);
    fs::write(&store, good).unwrap();

    let (data, undo) = (snapshot(&run.data), snapshot(&run.undo));
    let answer = command_undo(run, UNDONE, &mut |op, edge, _: &Path| {
        assert_eq!((op, edge), (Operation::SyncFile, Edge::Before));
        Err(io::ErrorKind::StorageFull.into())
    })
    .await;
    assert_eq!(answer.code, "no_room");
    assert_eq!(snapshot(&run.data), data);
    assert_eq!(snapshot(&run.undo), undo);
    assert!(
        !RestoreLock::acquire(&run.data)
            .unwrap()
            .handoff_present()
            .unwrap()
    );
    assert_eq!(
        command_undo(run, UNDONE + 1, &mut disk::unobserved)
            .await
            .result,
        AnswerResult::Undone
    );
    assert_completed(run, UNDONE + 1);
}

#[tokio::test]
async fn undo_command_keeps_ready_when_the_returned_store_cannot_take_effects() {
    let fixture = used_fixture(AtPlace::Database).await;
    let run = &fixture.run;
    let ready = pause_at_ready(run).await;
    let binding = fs::read(&ready).unwrap();
    let store = run.data.join(STORE_FILE);
    let original = fs::read(&store).unwrap();
    for newer in [false, true] {
        if newer {
            let conn = Connection::open(&store).unwrap();
            conn.execute("UPDATE cortexkit_schema_version SET version=1000000 WHERE version=(SELECT MAX(version) FROM cortexkit_schema_version)", []).unwrap();
        } else {
            fs::write(&store, b"unreadable returned store").unwrap();
        }
        let before = snapshot(run.root.path());
        let answer = command_undo(run, UNDONE + 10, &mut disk::unobserved).await;
        assert_eq!(answer.code, "restore_swap_failed", "newer={newer}");
        assert_eq!(snapshot(run.root.path()), before);
        assert_eq!(fs::read(&ready).unwrap(), binding);
        fs::write(&store, &original).unwrap();
    }
    let answer = command_undo(run, UNDONE + 10, &mut |op, edge, _: &Path| {
        if (op, edge) == (Operation::ApplyUndoEffects, Edge::Before) {
            Err(io::ErrorKind::StorageFull.into())
        } else {
            Ok(())
        }
    })
    .await;
    assert_eq!(answer.code, "restore_swap_failed");
    assert_eq!(fs::read(&ready).unwrap(), binding);
    assert_eq!(
        command_undo(run, UNDONE + 20, &mut disk::unobserved)
            .await
            .result,
        AnswerResult::Undone
    );
    assert_completed(run, UNDONE);
}

#[tokio::test]
async fn undo_command_refuses_a_wrong_run_destination_or_foreign_ready() {
    let fixture = used_fixture(AtPlace::Database).await;
    let run = &fixture.run;
    let ready = pause_at_ready(run).await;
    let foreign = used_fixture(AtPlace::Database).await;
    let foreign_ready = pause_at_ready(&foreign.run).await;
    let (call, reply) = undo_reply(run);
    let alternate = run.data.with_file_name("wrong-destination");
    drop(RestoreLock::acquire(&alternate).unwrap());
    let wrong_call = Call::parse([
        "--undo",
        run.undo.to_str().unwrap(),
        "--run",
        "rr_wrong",
        "--json",
    ])
    .unwrap();
    let mut wrong_destination = reply.clone();
    wrong_destination["step"]["storage"] = storage_at(alternate.join(STORE_FILE));
    let no_write = &mut |_: Operation, _: Edge, _: &Path| -> io::Result<()> {
        panic!("a foreign step must not write")
    };
    let before = snapshot(run.root.path());
    for (call, reply) in [(&wrong_call, &reply), (&call, &wrong_destination)] {
        let answer = undo_with(
            call,
            &async |call| check_step(call, reply.clone()),
            || Ok(UNDONE),
            no_write,
        )
        .await;
        assert_eq!(answer.code, "run_unknown");
        assert_eq!(snapshot(run.root.path()), before);
    }
    let own = fs::read(&ready).unwrap();
    fs::write(&ready, fs::read(&foreign_ready).unwrap()).unwrap();
    let before = snapshot(run.root.path());
    assert_eq!(
        command_undo(run, UNDONE + 10, no_write).await.code,
        "run_unknown"
    );
    assert_eq!(snapshot(run.root.path()), before);
    fs::write(&ready, own).unwrap();
    assert_eq!(
        command_undo(run, UNDONE + 10, &mut disk::unobserved)
            .await
            .result,
        AnswerResult::Undone
    );
    assert_completed(run, UNDONE);
}

#[tokio::test]
async fn undo_command_rotates_the_service_folder_and_places_the_same_run_again() {
    let fixture = backup(true, |_| {});
    let run = &fixture.run;
    let place = async || {
        check_or_place_with(
            &run.call,
            || run.data.join(STORE_FILE),
            async |call| check_step(call, run.reply.clone()),
        )
        .await
    };
    assert_eq!(place().await.result, AnswerResult::Placed);
    let undone_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    assert_eq!(
        command_undo(run, undone_at, &mut disk::unobserved)
            .await
            .result,
        AnswerResult::Undone
    );
    let archive = run.undo.with_file_name("previous-undo");
    let previous = snapshot(&run.undo);
    fs::rename(&run.undo, &archive).unwrap();
    private_dir(run.undo.clone());
    assert_eq!(place().await.result, AnswerResult::Placed);
    assert_eq!(snapshot(&archive), previous);
}

#[tokio::test]
async fn undo_command_ends_a_due_one_time_reminder_only_if_the_replacement_was_used() {
    const DUE: i64 = NOW + 60_000;
    const CUTOFF: i64 = DUE + 1;
    for used in [false, true] {
        let mut fixture = backup(true, |_| {});
        let run = &mut fixture.run;
        let module = start_module(run, NOW);
        let manifest = json!({
            "id":"remind-at","version":1,"purpose":"Send a reminder.",
            "explanation":"Checks what happens to a one-time reminder after Undo.",
            "trigger":{"schedule":{"at":"$params.at","missed":"once"}},
            "params":{"at":{"type":"timestamp","max_ahead":"7d"}},
            "template":{"max_per_agent":4,"max_lifetime":"7d","fire_is_due":true},
            "sinks":[{"kind":"wait"}]
        });
        module
            .rt
            .register_approved_package_fixture("return true;", &manifest.to_string())
            .unwrap();
        let at = jiff::Timestamp::from_millisecond(DUE).unwrap().to_string();
        let instance = module
            .rt
            .instantiate("remind-at", 1, "BASAL", &json!({"at":at}), "1h")
            .unwrap();
        let flow = instance["flow_id"].as_str().unwrap();
        drop(module);
        let here = {
            let held = lock(run).await;
            let scratch = tempfile::tempdir_in(run.root.path()).unwrap();
            held.local_inventory(NOW, &private_dir(scratch.path().join("inventory")))
                .unwrap()
        };
        assert_eq!(here.len(), 1);
        let ids = here[0].ids.clone().unwrap();
        run.reply["plan"]["modules"][0]["lost_here"] =
            json!([cortexkit_restore::plan::LostHere::from_all("automations", ids, None).unwrap()]);
        sign_plan(&mut run.reply);
        place(run, NOW).await;
        if used {
            let module = start_placed(run);
            approve_event_flow(&module);
            let admitted = module
                .rt
                .admit_events(&[native_notice("while-reminder-waited")])
                .unwrap()
                .admitted;
            assert_eq!(admitted, 1);
        }
        for retry in [CUTOFF, CUTOFF + 1] {
            assert_eq!(
                command_undo(run, retry, &mut disk::unobserved).await.result,
                AnswerResult::Undone
            );
            let conn = Connection::open(run.data.join(STORE_FILE)).unwrap();
            let ended: i64 = conn.query_row("SELECT count(*) FROM template_event_outbox WHERE event_name='flow_instance_ended'", [], |r| r.get(0)).unwrap();
            assert_eq!(ended, i64::from(used));
            let due: Option<i64> = conn
                .query_row(
                    "SELECT next_due_ms FROM schedules WHERE flow_id=?1",
                    [flow],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(due, (!used).then_some(DUE));
        }
        if used {
            let module = start_module(run, CUTOFF);
            assert_eq!(run_count(module.rt.store()), 0);
            assert_eq!(module.rt.live_instances().unwrap()["instances"], json!([]));
        }
    }
}
