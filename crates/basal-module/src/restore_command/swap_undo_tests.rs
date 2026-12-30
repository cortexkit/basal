use super::*;

async fn undo_with(
    held: &LockedStep,
    call: &Call,
    read: &impl AsyncFn(&Call) -> Result<CheckedStep, RestoreError>,
) -> Result<UndoOutcome, RestoreError> {
    undo_observed(held, call, read, || Ok(300), &mut disk::unobserved).await
}

const UNDOING: &str = "undoing";
const UNDONE: &str = "undone";
const TAKEN_BACK: &str = "taken-back";

pub(super) fn undo_reply(run: &RunFixture) -> (Call, Value) {
    let call = run_call(Phase::Undo, &run.handoff, &run.undo);
    let mut reply = run.reply.clone();
    let step = reply["step"].as_object_mut().unwrap();
    step.insert("phase".into(), json!(Phase::Undo));
    step.remove("folder");
    step.remove("document_sha256");
    (call, reply)
}

pub(super) async fn hold_undo(call: &Call, reply: &Value) -> LockedStep {
    LockedStep::acquire_with(call, async |call| check_step(call, reply.clone()))
        .await
        .unwrap()
}

pub(super) async fn run_undo(run: &RunFixture) -> Result<UndoOutcome, RestoreError> {
    let (call, reply) = undo_reply(run);
    let held = hold_undo(&call, &reply).await;
    undo_with(&held, &call, &async |call| {
        assert_locked(run);
        check_step(call, reply.clone())
    })
    .await
}

pub(super) fn optional_tree(path: &Path) -> Option<Tree> {
    path.exists().then(|| snapshot(path))
}

fn private_record(path: &Path, bytes: &[u8]) {
    disk::create_record(path).unwrap().write_all(bytes).unwrap();
}

fn write_json(path: &Path, value: &Value) {
    private_record(path, &serde_json::to_vec(value).unwrap());
}

fn intent_value(run: &RunFixture, present: bool, staged: Option<&StagedRestore>) -> Value {
    let step = check_step(&run.call, run.reply.clone()).unwrap();
    json!({
        "version": 1,
        "run": run_identity(&step),
        "plan_sha256": run.reply["plan_sha256"],
        "confirmed_at_ms": 42,
        "this_computer": false,
        "destination": path_identity(&run.data),
        "undo": path_identity(&run.undo),
        "handoff": path_identity(&run.handoff),
        "document_sha256": run.reply["step"]["document_sha256"],
        "original": if present { "database" } else { "absent" },
        "restored_at_ms": staged.map_or(123, |s| s.summary().restored_at_ms),
        "store_sha256": staged.map_or_else(|| "1".repeat(64), |s| s.store_sha256().into()),
        "writer_lease_sha256": staged.map_or_else(|| "2".repeat(64), |s| s.writer_lease_sha256().into()),
        "counts": staged.map_or_else(Counts::default, |s| s.counts().clone()),
    })
}

fn marker(run: &RunFixture, name: &str, origin: Option<&str>) {
    let intent = fs::read(run.undo.join(INTENT)).unwrap();
    let mut record =
        json!({"version": 1, "intent_sha256": format!("{:x}", Sha256::digest(intent))});
    if let Some(origin) = origin {
        record["origin"] = json!(origin);
    }
    write_json(&run.undo.join(name), &record);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Row {
    Empty,
    Temporaries,
    Intent,
    Ready,
    Saved,
    Moved,
    Installed,
    Undone,
}

#[tokio::test]
async fn undo_recognizes_every_legal_row_and_place_refuses_all_nonempty_rows() {
    use Row::*;
    for row in [
        Empty,
        Temporaries,
        Intent,
        Ready,
        Saved,
        Moved,
        Installed,
        Undone,
    ] {
        for original_present in [false, true] {
            if row == Saved && !original_present {
                continue;
            }
            let fixture = fixture();
            let run = &fixture.run;
            if original_present {
                private_dir(run.data.clone());
            }
            let original = optional_tree(&run.data);
            let identity_before = path_identity(&run.data);
            let held = lock(run).await;
            // Place refuses a folder with only a foreign file. Undo has to
            // recognize its rows anyway, so stage without reading the place.
            let staged = stage_at(run, &reserve_stage(&held, &run.call).unwrap());
            let replacement = snapshot(staged.scratch_folder());
            if !matches!(row, Empty | Temporaries) {
                let mut intent = intent_value(run, original_present, Some(&staged));
                if original_present {
                    intent["original"] = json!("empty");
                }
                write_json(&run.undo.join(INTENT), &intent);
            }
            if row == Temporaries {
                private_record(&run.undo.join(".intent.json.tmp"), b"not a record");
                private_record(&run.undo.join(".installed.27.tmp"), b"not installed");
            }
            if row == Intent {
                // Intent may stand without the pair, or with a different stage.
                if original_present {
                    fs::write(staged.scratch_folder().join(STORE_FILE), b"changed stage").unwrap();
                } else {
                    fs::rename(
                        staged.scratch_folder(),
                        run.root.path().join("displaced stage"),
                    )
                    .unwrap();
                }
            }
            if matches!(row, Ready | Saved | Moved | Installed | Undone) {
                fs::rename(staged.scratch_folder(), run.undo.join(READY)).unwrap();
            }
            if original_present && matches!(row, Saved | Moved | Installed | Undone) {
                fs::rename(&run.data, run.undo.join(ORIGINAL)).unwrap();
            }
            if matches!(row, Moved | Installed | Undone) {
                fs::rename(run.undo.join(READY), &run.data).unwrap();
            }
            if matches!(row, Installed | Undone) {
                marker(run, INSTALLED, None);
            }
            assert_eq!(path_identity(&run.data), identity_before);
            drop(held);
            if row == Undone {
                assert_eq!(run_undo(run).await.unwrap(), UndoOutcome::Undone);
            }
            let state = trees(run, &staged);
            if row != Empty {
                let held = lock(run).await;
                assert_refusal(
                    reserve_stage(&held, &run.call).unwrap_err(),
                    RestoreErrorKind::SwapRunUnknown,
                );
                assert_refusal(
                    run_place(run, &held, &staged, &inventory(run))
                        .await
                        .unwrap_err(),
                    RestoreErrorKind::SwapRunUnknown,
                );
                assert_eq!(trees(run, &staged), state, "{row:?}");
            }

            let expected = if matches!(row, Empty | Temporaries | Intent | Ready) {
                UndoOutcome::Nothing
            } else {
                UndoOutcome::Undone
            };
            assert_eq!(run_undo(run).await.unwrap(), expected, "{row:?}");
            assert_eq!(optional_tree(&run.data), original, "{row:?}");
            assert_eq!(path_identity(&run.data), identity_before);
            assert_eq!(
                optional_tree(&run.undo.join(TAKEN_BACK)),
                matches!(row, Moved | Installed | Undone).then_some(replacement)
            );
            assert_eq!(trees(run, &staged)[2..], state[2..]);
            let completed = trees(run, &staged);
            if matches!(row, Empty | Temporaries | Undone) {
                assert_eq!(completed, state, "{row:?}");
            } else {
                for proof in [UNDOING, UNDONE] {
                    assert_private_text(&fs::read_to_string(run.undo.join(proof)).unwrap());
                }
            }
            assert_eq!(run_undo(run).await.unwrap(), expected, "{row:?}");
            assert_eq!(trees(run, &staged), completed, "{row:?}");
        }
    }
}

#[tokio::test]
async fn production_undo_refuses_foreign_and_corrupt_siblings_without_changing_either_tree() {
    let mut fixture = fixture();
    let run = &mut fixture.run;
    seed_local(run);
    allow_local_loss(run);
    let locked = lock(run).await;
    let staged = stage(run, &locked);
    run_place(run, &locked, &staged, &inventory(run))
        .await
        .unwrap();
    drop(locked);

    let (call, reply) = undo_reply(run);
    let locked = hold_undo(&call, &reply).await;
    let guard = locked.restore_lock();
    for path in [guard.pending_path().unwrap(), guard.ready_path().unwrap()] {
        for bytes in [
            br#"{"run":"another private run"}"#.as_slice(),
            b"corrupt private record",
        ] {
            private_record(&path, bytes);
            let before = snapshot(run.root.path());
            assert_locked(run);
            let error = undo_with(&locked, &call, &async |call| {
                check_step(call, reply.clone())
            })
            .await
            .unwrap_err();
            assert_refusal(error, RestoreErrorKind::SwapRunUnknown);
            assert_eq!(snapshot(run.root.path()), before);
            fs::remove_file(&path).unwrap();
        }
    }
    drop(locked);

    assert_eq!(run_undo(run).await.unwrap(), UndoOutcome::Undone);
    let guard = RestoreLock::acquire(&run.data).unwrap();
    assert!(!guard.handoff_present().unwrap());
}

#[tokio::test]
async fn undo_refuses_an_unreadable_outgoing_store_before_the_first_move() {
    for original_present in [false, true] {
        let mut fixture = fixture();
        let run = &mut fixture.run;
        if original_present {
            seed_local(run);
            allow_local_loss(run);
        }
        let held = lock(run).await;
        let staged = stage(run, &held);
        run_place(run, &held, &staged, &inventory(run))
            .await
            .unwrap();
        drop(held);

        let store = run.data.join(STORE_FILE);
        let valid = fs::read(&store).unwrap();
        for bytes in [Some(b"not a SQLite database".as_slice()), None] {
            if let Some(bytes) = bytes {
                fs::write(&store, bytes).unwrap();
            } else {
                fs::remove_file(&store).unwrap();
            }
            let before = trees(run, &staged);
            assert_refusal(
                run_undo(run).await.unwrap_err(),
                RestoreErrorKind::HereUnreadable,
            );
            assert_eq!(trees(run, &staged), before);
        }
        fs::write(&store, valid).unwrap();
        change_installed_store(
            run,
            "ALTER TABLE flow_tool_calls RENAME TO missing_receipts",
        );
        let before = trees(run, &staged);
        assert_refusal(
            run_undo(run).await.unwrap_err(),
            RestoreErrorKind::HereUnreadable,
        );
        assert_eq!(trees(run, &staged), before);
        fs::remove_file(run.data.join("store.db-wal")).unwrap();
        assert_eq!(run_undo(run).await.unwrap(), UndoOutcome::Undone);
    }
}

#[tokio::test]
async fn undo_takes_back_an_entire_modified_install_without_the_backup() {
    for original_present in [false, true] {
        let mut fixture = fixture();
        let run = &mut fixture.run;
        if original_present {
            seed_local(run);
            allow_local_loss(run);
        }
        let original = optional_tree(&run.data);
        let held = lock(run).await;
        let staged = stage(run, &held);
        run_place(run, &held, &staged, &inventory(run))
            .await
            .unwrap();
        drop(held);

        fs::remove_dir_all(&run.handoff).unwrap();
        change_installed_store(run, "INSERT INTO meta VALUES('test.after_place','1')");
        fs::create_dir(run.data.join("private programs")).unwrap();
        fs::write(run.data.join("private programs/new"), b"new program data").unwrap();
        fs::write(run.data.join("unrelated"), PRIVATE_NOTE).unwrap();
        let replacement = snapshot(&run.data);

        for _ in 0..2 {
            assert_eq!(run_undo(run).await.unwrap(), UndoOutcome::Undone);
            if original_present {
                assert_returned_local(run);
            } else {
                assert_eq!(optional_tree(&run.data), original);
            }
            assert_eq!(snapshot(&run.undo.join(TAKEN_BACK)), replacement);
            assert!(!run.undo.join(ORIGINAL).exists());
        }

        // On an exact repeat, Undo does not inspect the destination even
        // if its leaf no longer has the type it had when we locked it.
        let (call, reply) = undo_reply(run);
        let held = hold_undo(&call, &reply).await;
        let step = held.checked_step().clone();
        if original_present {
            fs::rename(&run.data, run.root.path().join("already restored")).unwrap();
        }
        fs::write(&run.data, b"not an installed directory anymore").unwrap();
        let after = snapshot(&run.undo);
        assert_eq!(
            undo_with(&held, &call, &async |_| Ok(step.clone()))
                .await
                .unwrap(),
            UndoOutcome::Undone
        );
        assert_eq!(
            fs::read(&run.data).unwrap(),
            b"not an installed directory anymore"
        );
        assert_eq!(snapshot(&run.undo), after);
    }
}

fn record_fixture(present: bool) -> RunFixture {
    let run = RunFixture::new(Phase::Place);
    private_dir(run.undo.clone());
    if present {
        fs::create_dir(&run.data).unwrap();
        fs::write(run.data.join("private original log"), PRIVATE_NOTE).unwrap();
    }
    run
}

async fn refuse_unchanged(run: &RunFixture) {
    let data = optional_tree(&run.data);
    let undo = snapshot(&run.undo);
    assert_refusal(
        run_undo(run).await.unwrap_err(),
        RestoreErrorKind::SwapRunUnknown,
    );
    assert_eq!(optional_tree(&run.data), data);
    assert_eq!(snapshot(&run.undo), undo);
}

#[tokio::test]
async fn undo_binds_each_supplied_service_field_without_opening_the_handoff() {
    let run = record_fixture(true);
    // The source is missing, but the service may still name it.
    assert!(!run.handoff.exists());
    write_json(&run.undo.join(INTENT), &intent_value(&run, true, None));
    let (call, minimum) = undo_reply(&run);
    let mut supplied = minimum.clone();
    supplied["step"]["folder"] = json!(run.handoff);
    supplied["step"]["document_sha256"] = run.reply["step"]["document_sha256"].clone();
    let original = snapshot(&run.data);
    let records = snapshot(&run.undo);
    let mut other_plan = supplied.clone();
    other_plan["plan"]["backup"]["made_at_ms"] = json!(2);
    sign_plan(&mut other_plan);
    for reply in [
        other_plan,
        {
            let mut reply = supplied.clone();
            reply["confirmed_at_ms"] = json!(43);
            reply
        },
        {
            let mut reply = minimum.clone();
            reply["step"]["folder"] = json!(run.root.path().join("other backup"));
            reply
        },
        {
            let mut reply = minimum.clone();
            reply["step"]["document_sha256"] = json!("0".repeat(64));
            reply
        },
    ] {
        let held = hold_undo(&call, &reply).await;
        assert_refusal(
            undo_with(&held, &call, &async |call| check_step(call, reply.clone()))
                .await
                .unwrap_err(),
            RestoreErrorKind::SwapRunUnknown,
        );
        assert_eq!(snapshot(&run.data), original);
        assert_eq!(snapshot(&run.undo), records);
    }
    let held = hold_undo(&call, &supplied).await;
    assert_eq!(
        undo_with(&held, &call, &async |call| check_step(
            call,
            supplied.clone()
        ))
        .await
        .unwrap(),
        UndoOutcome::Nothing,
    );
    assert_eq!(snapshot(&run.data), original);
}

#[tokio::test]
async fn undo_rechecks_before_receipts_or_moves_and_reports_unreadable_undo() {
    let mut fixture = fixture();
    let run = &mut fixture.run;
    seed_local(run);
    allow_local_loss(run);
    let lock = lock(run).await;
    let staged = stage(run, &lock);
    run_place(run, &lock, &staged, &inventory(run))
        .await
        .unwrap();
    drop(lock);
    let (call, reply) = undo_reply(run);
    let held = hold_undo(&call, &reply).await;
    let mut changed = reply.clone();
    changed["confirmed_at_ms"] = json!(43);
    let data = snapshot(&run.data);
    let records = snapshot(&run.undo);
    let reads = Cell::new(0);
    assert_refusal(
        undo_with(&held, &call, &async |call| {
            assert_locked(run);
            reads.set(reads.get() + 1);
            assert_eq!(snapshot(&run.data), data);
            assert_eq!(snapshot(&run.undo), records);
            check_step(call, changed.clone())
        })
        .await
        .unwrap_err(),
        RestoreErrorKind::SwapRunUnknown,
    );
    assert_eq!(reads.get(), 1);
    assert_refusal(
        undo_with(&held, &call, &async |_| Err(run_unknown()))
            .await
            .unwrap_err(),
        RestoreErrorKind::SwapRunUnknown,
    );

    let wrong = Call {
        run: Some("foreign run".into()),
        ..call.clone()
    };
    let wrong_folder = run_call(
        Phase::Undo,
        &run.handoff,
        &run.root.path().join("other undo"),
    );
    for wrong in [&run.call, &wrong, &wrong_folder] {
        assert_refusal(
            undo_with(&held, wrong, &async |_| unreachable!())
                .await
                .unwrap_err(),
            RestoreErrorKind::SwapRunUnknown,
        );
    }
    assert_eq!(snapshot(&run.data), data);
    assert_eq!(snapshot(&run.undo), records);

    let moved_undo = run.root.path().join("unavailable undo");
    fs::rename(&run.undo, &moved_undo).unwrap();
    assert_refusal(
        undo_with(&held, &call, &async |_| unreachable!())
            .await
            .unwrap_err(),
        RestoreErrorKind::SwapFailed,
    );
    assert_eq!(snapshot(&run.data), data);
    assert_eq!(snapshot(&moved_undo), records);
}

#[tokio::test]
async fn undo_refuses_strictly_invalid_or_foreign_proofs() {
    let run = record_fixture(true);
    let intent = intent_value(&run, true, None);
    let path = run.undo.join(INTENT);
    for (field, value) in [
        ("version", json!(2)),
        ("run", json!("0".repeat(64))),
        ("destination", json!("0".repeat(64))),
        ("undo", json!("0".repeat(64))),
        ("this_computer", json!(true)),
        ("handoff", json!("invalid digest")),
        ("extra", json!(PRIVATE_NOTE)),
    ] {
        let mut bad = intent.clone();
        bad[field] = value;
        write_json(&path, &bad);
        refuse_unchanged(&run).await;
        fs::remove_file(&path).unwrap();
    }
    let mut bad_counts = intent.clone();
    bad_counts["counts"]["extra"] = json!(PRIVATE_NOTE);
    let mut old_intent = intent.clone();
    old_intent.as_object_mut().unwrap().remove("original");
    old_intent["original_present"] = json!(true);
    let duplicate = serde_json::to_string(&intent)
        .unwrap()
        .replacen('{', "{\"version\":1,", 1);
    for bytes in [
        b"not json".to_vec(),
        vec![b' '; RECORD_LIMIT + 1],
        serde_json::to_vec(&bad_counts).unwrap(),
        serde_json::to_vec(&old_intent).unwrap(),
        duplicate.into_bytes(),
    ] {
        private_record(&path, &bytes);
        refuse_unchanged(&run).await;
        fs::remove_file(&path).unwrap();
    }
    let linked = run.root.path().join("private outside proof");
    write_json(&linked, &intent);
    fs::hard_link(&linked, &path).unwrap();
    refuse_unchanged(&run).await;
    fs::remove_file(&path).unwrap();
    write_json(&path, &intent);
    // Both receipts must match the intent, not just carry a recognizable name.
    fs::rename(&run.data, run.undo.join(ORIGINAL)).unwrap();
    fs::create_dir(&run.data).unwrap();
    for name in [INSTALLED, UNDOING] {
        let bad = if name == INSTALLED {
            json!({"version": 1, "intent_sha256": "0".repeat(64)})
        } else {
            json!({"version": 1, "intent_sha256": "0".repeat(64), "origin": "moved"})
        };
        write_json(&run.undo.join(name), &bad);
        refuse_unchanged(&run).await;
        fs::remove_file(run.undo.join(name)).unwrap();
    }
    let digest = format!("{:x}", Sha256::digest(fs::read(&path).unwrap()));
    write_json(&run.undo.join(INSTALLED), &json!([1, digest]));
    refuse_unchanged(&run).await;
    fs::remove_file(run.undo.join(INSTALLED)).unwrap();
    marker(&run, INSTALLED, None);
    fs::hard_link(
        run.undo.join(INSTALLED),
        run.root.path().join("linked receipt"),
    )
    .unwrap();
    refuse_unchanged(&run).await;
}

#[tokio::test]
async fn undo_refuses_unlisted_layouts_and_preserves_a_recreated_unreceipted_destination() {
    let run = record_fixture(true);
    let unknown = run.undo.join("not a marker");
    private_record(&unknown, b"unrecognized");
    refuse_unchanged(&run).await;
    fs::remove_file(unknown).unwrap();

    write_json(&run.undo.join(INTENT), &intent_value(&run, true, None));
    let original = run.undo.join(ORIGINAL);
    fs::rename(&run.data, &original).unwrap();
    refuse_unchanged(&run).await; // Neither a ready pair nor a replacement at the destination.
    fs::create_dir(&run.data).unwrap();
    fs::write(run.data.join("recreated"), PRIVATE_NOTE).unwrap();
    refuse_unchanged(&run).await; // No installed receipt and the destination is not the bound pair.
    fs::rename(&run.data, run.root.path().join("preserved different D")).unwrap();
    marker(&run, INSTALLED, None);
    refuse_unchanged(&run).await; // Installed cannot have a missing destination directory.
    fs::create_dir(&run.data).unwrap();
    let taken = run.undo.join(TAKEN_BACK);
    fs::create_dir(&taken).unwrap();
    refuse_unchanged(&run).await; // No undoing receipt to explain taken-back.
    marker(&run, UNDOING, Some("installed"));
    refuse_unchanged(&run).await; // Cannot take back the destination while both folders remain.
    fs::remove_dir(&taken).unwrap();
    fs::rename(&original, run.root.path().join("preserved original")).unwrap();
    refuse_unchanged(&run).await; // Cannot return the original before taking back the destination.
}

#[tokio::test]
async fn undo_rejects_an_aliased_staged_file_even_with_the_recorded_file_hash() {
    for folder in [READY, "data"] {
        let fixture = fixture();
        let run = &fixture.run;
        let held = lock(run).await;
        let staged = stage(run, &held);
        write_json(
            &run.undo.join(INTENT),
            &intent_value(run, false, Some(&staged)),
        );
        let pair = if folder == READY {
            run.undo.join(READY)
        } else {
            run.data.clone()
        };
        fs::rename(staged.scratch_folder(), &pair).unwrap();
        fs::hard_link(pair.join(STORE_FILE), run.root.path().join("private alias")).unwrap();
        drop(held);
        refuse_unchanged(run).await;
    }
}

#[tokio::test]
async fn undo_ignores_only_ordinary_private_marker_temporaries() {
    let run = record_fixture(false);
    for invalid in [
        ".undoing.0.tmp",
        ".undoing.01.tmp",
        ".undoing.+1.tmp",
        ".undo.1.tmp",
        ".undone.18446744073709551616.tmp",
    ] {
        let path = run.undo.join(invalid);
        private_record(&path, b"ignored only if name is valid");
        refuse_unchanged(&run).await;
        fs::remove_file(path).unwrap();
    }
    let temp = run.undo.join(".undone.1.tmp");
    fs::create_dir(&temp).unwrap();
    refuse_unchanged(&run).await;
    fs::remove_dir(&temp).unwrap();
    let target = run.root.path().join("outside temporary");
    private_record(&target, b"the target is not an ignored temporary");
    fs::hard_link(&target, &temp).unwrap();
    refuse_unchanged(&run).await;
    fs::remove_file(&temp).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::{PermissionsExt, symlink};

        symlink(&target, &temp).unwrap();
        refuse_unchanged(&run).await;
        fs::remove_file(&temp).unwrap();
        symlink(&target, run.undo.join(INTENT)).unwrap();
        refuse_unchanged(&run).await;
        fs::remove_file(run.undo.join(INTENT)).unwrap();
        private_record(&temp, b"ordinary but not private");
        fs::set_permissions(&temp, fs::Permissions::from_mode(0o644)).unwrap();
        refuse_unchanged(&run).await;
    }
}

#[tokio::test]
async fn undo_retries_publication_without_clobbering_unfinished_marker_temporaries() {
    let run = record_fixture(false);
    let temporaries = [".undoing.tmp", ".undoing.1.tmp", ".undone.tmp"];
    for name in temporaries {
        private_record(&run.undo.join(name), name.as_bytes());
    }
    assert_eq!(run_undo(&run).await.unwrap(), UndoOutcome::Nothing);
    assert!(!run.data.exists());
    assert!(!run.undo.join(UNDOING).exists());
    assert!(!run.undo.join(UNDONE).exists());

    write_json(&run.undo.join(INTENT), &intent_value(&run, false, None));
    assert_eq!(run_undo(&run).await.unwrap(), UndoOutcome::Nothing);
    for name in temporaries {
        assert_eq!(fs::read(run.undo.join(name)).unwrap(), name.as_bytes());
    }
    for proof in [UNDOING, UNDONE] {
        assert_private_text(&fs::read_to_string(run.undo.join(proof)).unwrap());
    }
    let after = snapshot(&run.undo);
    assert_eq!(run_undo(&run).await.unwrap(), UndoOutcome::Nothing);
    assert_eq!(snapshot(&run.undo), after);
}
