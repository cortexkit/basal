use std::rc::Rc;

use cortexkit_restore::answer::AnswerResult;

use super::*;
use crate::restore_command::command::{check_or_place_with, undo_with};
use crate::restore_command::swap::disk::{Edge, Operation};
use crate::restore_command::swap::undo_impl::limit_next_undo_write;
use crate::restore_command::undo_handoff::HandoffRecord;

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

#[tokio::test]
async fn interrupted_place_drops_copied_mail_notices_and_undo_keeps_local_ones() {
    for this_computer in [true, false] {
        let fixture = backup(this_computer, |store| {
            store
                .write(|tx| {
                    tx.execute_batch(
                        "INSERT INTO meta(key,value) VALUES
                         ('mail_notice:','empty assignment suffix'),
                         ('mail_notice:one','copied position and batch'),
                         ('mail_notice:two','copied budget'),
                         ('mail_notice9','before the prefix'),
                         ('mail_notice;','after the prefix'),
                         ('mailXnotice:one','underscore is literal');",
                    )?;
                    Ok(())
                })
                .unwrap();
        });
        let run = &fixture.run;
        let conn = Connection::open(seed_store(&run.data)).unwrap();
        conn.execute(
            "INSERT INTO meta(key,value) VALUES ('mail_notice:one','local position and batch')",
            [],
        )
        .unwrap();
        drop(conn);

        {
            let held = lock(run).await;
            let staged = try_stage(run, &held, NOW).unwrap();
            let error = place_observed(
                &held,
                &run.call,
                &staged,
                &inventory(run),
                &async |call| check_step(call, run.reply.clone()),
                &mut |op, edge, path: &Path| {
                    if (op, edge) == (Operation::SyncParent, Edge::After)
                        && path == run.undo.join(INSTALLED)
                    {
                        return Err(ErrorKind::Interrupted.into());
                    }
                    Ok(())
                },
            )
            .await
            .unwrap_err();
            assert_refusal(error, RestoreErrorKind::SwapFailed);
        }

        // Check the installed database before any startup could clean it up.
        let conn = Connection::open(run.data.join(STORE_FILE)).unwrap();
        let rows = conn
            .prepare(
                "SELECT key,value FROM meta WHERE key IN
                 ('mail_notice:', 'mail_notice:one', 'mail_notice:two',
                  'mail_notice9', 'mail_notice;', 'mailXnotice:one') ORDER BY key",
            )
            .unwrap()
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            rows,
            [
                ("mailXnotice:one".into(), "underscore is literal".into()),
                ("mail_notice9".into(), "before the prefix".into()),
                ("mail_notice;".into(), "after the prefix".into()),
            ],
            "only the mail_notice: namespace should be removed at placement",
        );
        drop(conn);

        let held = start_module(run, NOW);
        assert!(!held.rt.uses_run_log());
        drop(held);
        assert_eq!(
            command_undo(run, UNDONE, &mut disk::unobserved)
                .await
                .result,
            AnswerResult::Undone
        );
        let conn = Connection::open(run.data.join(STORE_FILE)).unwrap();
        let value: String = conn
            .query_row(
                "SELECT value FROM meta WHERE key='mail_notice:one'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(value, "local position and batch");
    }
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
                    "Undo isn't finished. Run the same Undo again."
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
    assert!(
        answer
            .sentence
            .contains("The data from the restore can't be read")
    );
    assert!(
        answer
            .sentence
            .contains("Any earlier data is still in the undo folder.")
    );
    assert!(
        answer
            .sentence
            .contains("Leave the data folder where it is.")
    );
    assert!(!answer.sentence.contains("restore again"));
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
async fn undo_command_reports_damage_in_the_returned_store() {
    let fixture = used_fixture(AtPlace::Database).await;
    let run = &fixture.run;
    let ready = pause_at_ready(run).await;
    let binding = fs::read(&ready).unwrap();
    let store = run.data.join(STORE_FILE);
    let original = fs::read(&store).unwrap();
    fs::write(&store, b"unreadable returned store").unwrap();
    let before = snapshot(run.root.path());
    let answer = command_undo(run, UNDONE + 10, &mut disk::unobserved).await;
    assert_store_refused(run, &answer, "store_damaged", "database_damaged", "disk");
    assert!(answer.sentence.contains("earlier data is damaged"));
    assert!(
        answer
            .sentence
            .contains("data from the restore is still in the undo folder")
    );
    assert_eq!(snapshot(run.root.path()), before);
    assert_undo_stays_pending(run, &ready, &binding);

    fs::write(&store, original).unwrap();
    resume_returned_store(run).await;
}

#[tokio::test]
async fn undo_command_regression_refuses_saved_damage_before_publishing() {
    let fixture = prepare_used_fixture(backup(true, |_| {}), AtPlace::Database, |data| {
        use std::io::{Seek, SeekFrom, Write};

        let path = seed_store(data);
        let conn = Connection::open(&path).unwrap();
        let page: u32 = conn
            .query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name='schedules'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let page_size: u32 = conn
            .pragma_query_value(None, "page_size", |row| row.get(0))
            .unwrap();
        drop(conn);
        let mut file = fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.seek(SeekFrom::Start(u64::from(page - 1) * u64::from(page_size)))
            .unwrap();
        file.write_all(&[0]).unwrap();
        path
    })
    .await;
    let run = &fixture.run;
    let before = snapshot(run.root.path());
    let answer = command_undo(run, UNDONE, &mut disk::unobserved).await;
    assert_store_refused(run, &answer, "store_damaged", "database_damaged", "disk");
    assert_eq!(
        answer.sentence,
        "The earlier data is damaged. Nothing was changed."
    );
    assert_eq!(snapshot(run.root.path()), before);
}

#[tokio::test]
async fn undo_command_regression_resumes_with_a_stale_recorded_volume() {
    for original in [AtPlace::Database, AtPlace::Empty] {
        let fixture = used_fixture(original).await;
        let run = &fixture.run;
        let lock = RestoreLock::acquire(&run.data).unwrap();
        let pending = lock.pending_path().unwrap();
        drop(lock);
        let answer = command_undo(run, UNDONE, &mut |op, edge, path: &Path| {
            if (op, edge, path) == (Operation::Rename, Edge::After, pending.as_path()) {
                Err(io::ErrorKind::Interrupted.into())
            } else {
                Ok(())
            }
        })
        .await;
        assert_eq!(answer.result, AnswerResult::Refused);
        let (record, _) = HandoffRecord::read(fs::File::open(&pending).unwrap()).unwrap();
        let encoded = record.with_stale_original_volume().encode().unwrap();
        fs::write(&pending, encoded.as_bytes()).unwrap();
        assert_eq!(
            command_undo(run, UNDONE + 10, &mut disk::unobserved)
                .await
                .result,
            AnswerResult::Undone
        );
        assert_completed(run, UNDONE);
    }
}

#[tokio::test]
async fn undo_command_regression_accepts_an_empty_log_with_its_index() {
    let fixture = used_fixture(AtPlace::Database).await;
    let run = &fixture.run;
    let wal = run.data.join("store.db-wal");
    fs::write(run.data.join("store.db-shm"), b"nonempty index").unwrap();
    assert!(!wal.exists());
    assert_eq!(
        command_undo(run, UNDONE, &mut disk::unobserved).await.code,
        "here_unreadable"
    );
    fs::write(wal, []).unwrap();
    assert_eq!(
        command_undo(run, UNDONE, &mut disk::unobserved)
            .await
            .result,
        AnswerResult::Undone
    );
    assert_completed(run, UNDONE);
}

#[tokio::test]
async fn undo_command_regression_ignores_plain_files_but_names_unsafe_entries() {
    let fixture = used_fixture(AtPlace::Database).await;
    let run = &fixture.run;
    let stray = run.undo.join(".DS_Store");
    fs::write(&stray, b"view preferences").unwrap();
    let unknown = run.undo.join("private foreign folder");
    fs::create_dir(&unknown).unwrap();
    let before = snapshot(run.root.path());
    let answer = command_undo(run, UNDONE, &mut disk::unobserved).await;
    assert_eq!(answer.code, "run_unknown");
    assert!(answer.sentence.contains("unexpected folder"));
    assert!(!answer.sentence.contains("private foreign folder"));
    assert_eq!(snapshot(run.root.path()), before);
    fs::remove_dir(&unknown).unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&stray, &unknown).unwrap();
        let answer = command_undo(run, UNDONE, &mut disk::unobserved).await;
        assert_eq!(answer.code, "run_unknown");
        assert!(answer.sentence.contains("unexpected link"));
        assert!(fs::symlink_metadata(&unknown).unwrap().is_symlink());
        fs::remove_file(unknown).unwrap();
    }
    assert_eq!(
        command_undo(run, UNDONE, &mut disk::unobserved)
            .await
            .result,
        AnswerResult::Undone
    );
    assert_eq!(fs::read(stray).unwrap(), b"view preferences");
    assert_completed(run, UNDONE);
}

#[tokio::test]
async fn undo_command_reports_a_newer_returned_store() {
    let fixture = used_fixture(AtPlace::Database).await;
    let run = &fixture.run;
    let ready = pause_at_ready(run).await;
    let binding = fs::read(&ready).unwrap();
    let store = run.data.join(STORE_FILE);
    let original = fs::read(&store).unwrap();
    let version = basal_core::schema::program_version() + 1;
    let namespace = basal_core::schema::NAMESPACE;
    let conn = Connection::open(&store).unwrap();
    conn.execute(
        "INSERT INTO cortexkit_schema_version (namespace, version, applied_at_unix) VALUES (?1, ?2, 0)",
        (namespace, version),
    )
    .unwrap();
    conn.execute(
        "UPDATE cortexkit_schema_needed SET version=?2 WHERE namespace=?1",
        (namespace, version),
    )
    .unwrap();
    drop(conn);

    let before = snapshot(run.root.path());
    let answer = command_undo(run, UNDONE + 10, &mut disk::unobserved).await;
    assert_store_refused(
        run,
        &answer,
        "store_unavailable",
        "database_newer",
        "update",
    );
    assert!(
        answer
            .sentence
            .contains("Update Automations, then run Undo again.")
    );
    assert_eq!(snapshot(run.root.path()), before);
    assert_undo_stays_pending(run, &ready, &binding);

    fs::write(&store, original).unwrap();
    resume_returned_store(run).await;
}

#[tokio::test]
async fn undo_command_reports_a_full_disk_during_effects_write() {
    let fixture = used_fixture(AtPlace::Database).await;
    let run = &fixture.run;
    let ready = pause_at_ready(run).await;
    let binding = fs::read(&ready).unwrap();
    let store = run.data.join(STORE_FILE);
    // Force the receipt insert to allocate pages even if the existing table has room.
    Connection::open(&store)
        .unwrap()
        .execute_batch(
            "CREATE TABLE fill_disk (payload BLOB);
             CREATE TRIGGER fill_on_undo BEFORE INSERT ON undo_exchanges
             BEGIN INSERT INTO fill_disk VALUES (zeroblob(1048576)); END;",
        )
        .unwrap();
    let answer = command_undo(run, UNDONE + 10, &mut |op, edge, path: &Path| {
        if (op, edge) == (Operation::ApplyUndoEffects, Edge::Before) {
            assert_eq!(path, fs::canonicalize(&store).unwrap());
            limit_next_undo_write();
        }
        Ok(())
    })
    .await;
    assert_store_refused(run, &answer, "no_room", "disk_full", "disk");
    assert!(
        answer
            .sentence
            .contains("Free some space, then run Undo again.")
    );
    assert_undo_stays_pending(run, &ready, &binding);
    assert_eq!(
        Connection::open(&store)
            .unwrap()
            .query_row("SELECT count(*) FROM undo_exchanges", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    resume_returned_store(run).await;
}

#[tokio::test]
async fn undo_command_regression_reports_full_disk_after_pending_is_published() {
    let fixture = used_fixture(AtPlace::Database).await;
    let run = &fixture.run;
    let answer = command_undo(run, UNDONE, &mut |op, edge, path: &Path| {
        if (op, edge) == (Operation::SyncFile, Edge::Before)
            && path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(".undoing.")
        {
            Err(io::ErrorKind::StorageFull.into())
        } else {
            Ok(())
        }
    })
    .await;
    assert_store_refused(run, &answer, "no_room", "disk_full", "disk");
    assert!(answer.sentence.contains("run Undo again"));
    assert!(!answer.sentence.contains("unchanged"));
    assert!(
        RestoreLock::acquire(&run.data)
            .unwrap()
            .handoff_present()
            .unwrap()
    );
    assert!(!run.undo.join("taken-back").exists());
    resume_returned_store(run).await;
}

#[tokio::test]
async fn undo_command_regression_reports_full_disk_in_fresh_store_setup_and_checkpoint() {
    for operation in [Operation::MigrateUndoStage, Operation::CheckpointUndoStage] {
        let fixture = used_fixture(AtPlace::Empty).await;
        let run = &fixture.run;
        let answer = command_undo(run, UNDONE, &mut |op, edge, _: &Path| {
            if (op, edge) == (operation, Edge::Before) {
                Err(io::ErrorKind::StorageFull.into())
            } else {
                Ok(())
            }
        })
        .await;
        assert_store_refused(run, &answer, "no_room", "disk_full", "disk");
        assert!(answer.sentence.contains("run Undo again"));
        resume_returned_store(run).await;
    }
}

#[tokio::test]
async fn undo_command_regression_names_lock_and_confirmation_refusals() {
    let fixture = used_fixture(AtPlace::Database).await;
    let run = &fixture.run;
    let lock = RestoreLock::acquire(&run.data).unwrap();
    let answer = command_undo(run, UNDONE, &mut disk::unobserved).await;
    assert_eq!(answer.code, "in_use");
    assert!(answer.sentence.contains("still in use"));
    assert!(answer.sentence.contains("Run Undo again"));
    drop(lock);

    let (call, _reply) = undo_reply(run);
    let answer = undo_with(
        &call,
        &async |_| Err(RestoreError::new(RestoreErrorKind::RunUnknown)),
        || Ok(UNDONE),
        &mut disk::unobserved,
    )
    .await;
    assert_eq!(answer.code, "run_unknown");
    assert!(
        answer
            .sentence
            .contains("service did not confirm the Undo step")
    );
    assert!(answer.sentence.contains("Run Undo again"));
    assert!(!answer.sentence.contains("unchanged"));
}

fn assert_store_refused(run: &RunFixture, answer: &Answer, code: &str, cause: &str, group: &str) {
    let mut wire = Vec::new();
    assert_eq!(answer.write_to(&mut wire).unwrap(), 1);
    let line: Value = serde_json::from_slice(&wire).unwrap();
    assert_eq!(line["result"], "refused");
    assert_eq!(line["code"], code);
    let causes = line["causes"].as_array().unwrap();
    assert_eq!(causes.len(), 1);
    assert_eq!(causes[0]["code"], cause);
    assert_eq!(causes[0]["group"], group);
    assert_eq!(causes[0]["module"], "cortexkit-store");
    assert_eq!(causes[0]["values"]["module"], json!({"id": "basal"}));
    assert!(
        !String::from_utf8(wire)
            .unwrap()
            .contains(run.root.path().to_str().unwrap())
    );
}

fn assert_undo_stays_pending(run: &RunFixture, ready: &Path, binding: &[u8]) {
    assert_eq!(fs::read(ready).unwrap(), binding);
    assert!(run.data.join(STORE_FILE).is_file());
    assert!(!run.undo.join("original").exists());
    assert_eq!(
        fs::read(run.undo.join("taken-back/replacement-only")).unwrap(),
        b"new data"
    );
    let before = snapshot(run.root.path());
    assert_eq!(
        Module::prepare(
            &module_config(run, UNDONE),
            None,
            Arc::new(basal_core::NoHooks)
        )
        .err()
        .unwrap()
        .detail,
        "Undo isn't finished. Run the same Undo again."
    );
    assert_eq!(snapshot(run.root.path()), before);
}

async fn resume_returned_store(run: &RunFixture) {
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
