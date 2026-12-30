use basal_core::restore_at_rest::undo::UndoEffects;

use super::*;

fn write_private(path: &Path, bytes: &[u8]) {
    let mut file = disk::create_record(path).unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

#[tokio::test]
async fn consume_retirement_refuses_replaced_or_rewritten_ready() {
    for replace in [true, false] {
        let run = matrix_run(true);
        completed(&run, true, AtPlace::Unspecified).await;
        let (pending, ready) = siblings(&run);
        let alternate = fs::read(&ready).unwrap();
        fs::remove_file(&ready).unwrap();
        fs::rename(&run.undo, run.root.path().join("prior-undo")).unwrap();
        private_dir(run.undo.clone());

        let expected = completed(&run, true, AtPlace::Unspecified).await;
        let ready_bytes = fs::read(&ready).unwrap();
        let current_bytes = if replace { &ready_bytes } else { &alternate };
        assert_ne!(alternate, ready_bytes);
        let original_file = fs::File::open(&ready).unwrap();
        let original_location = file_location(&original_file).unwrap();
        let displaced = run.root.path().join("applied-ready");
        let error = consume_ready(
            RestoreLock::acquire(&run.data).unwrap(),
            Some(&expected),
            Durability::default(),
            |store, effects, inputs| {
                assert_locked(&run);
                let outcome = apply_undo(store, inputs, effects).unwrap();
                assert_eq!(outcome, ApplyOutcome::Applied);
                if replace {
                    fs::rename(&ready, &displaced).unwrap();
                    write_private(&ready, current_bytes);
                } else {
                    // Use the valid bytes of another exchange to isolate the digest check.
                    fs::write(&ready, current_bytes).unwrap();
                }
                Ok(ApplyOutcome::Applied)
            },
            &mut |op, edge, _: &Path| {
                assert!(!RETIREMENT_EDGES.contains(&(op, edge)));
                Ok(())
            },
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(error.get_ref().is_none());
        let current_file = fs::File::open(&ready).unwrap();
        disk::check_private_record(&current_file).unwrap();
        assert_eq!(
            file_location(&current_file).unwrap() == original_location,
            !replace
        );
        assert_eq!(&fs::read(&ready).unwrap(), current_bytes);
        assert!(!pending.exists());
        if replace {
            assert_eq!(fs::read(displaced).unwrap(), ready_bytes);
        }
    }
}

#[tokio::test]
async fn consume_retirement_never_overwrites_or_tidies_an_unknown_name() {
    let run = matrix_run(true);
    let expected = completed(&run, true, AtPlace::Unspecified).await;
    let (pending, ready) = siblings(&run);
    let ready_bytes = fs::read(&ready).unwrap();
    let mut collision = None;
    let error = consume_ready(
        RestoreLock::acquire(&run.data).unwrap(),
        Some(&expected),
        Durability::default(),
        |store, effects, inputs| Ok(apply_undo(store, inputs, effects).unwrap()),
        &mut |op, edge, path: &Path| {
            if (op, edge) == (Operation::Rename, Edge::Before) {
                write_private(path, b"unrelated sibling");
                collision = Some(path.to_owned());
            } else {
                assert!(!RETIREMENT_EDGES.contains(&(op, edge)));
            }
            Ok(())
        },
    )
    .err()
    .unwrap();
    assert_eq!(error.kind(), ErrorKind::AlreadyExists);
    assert!(error.get_ref().is_none());
    assert_eq!(fs::read(collision.unwrap()).unwrap(), b"unrelated sibling");
    assert_eq!(fs::read(ready).unwrap(), ready_bytes);
    assert!(!pending.exists());
}

#[tokio::test]
async fn consume_retirement_cuts_retry_the_exact_receipt() {
    for (index, cut) in RETIREMENT_EDGES.into_iter().enumerate() {
        let mut run = matrix_run(true);
        if cut == (Operation::RemoveRetired, Edge::Before) {
            // SQLite on Windows limits the entire database path, not just the
            // folder name. The file-only retirement test covers the longest
            // lockable name even where SQLite cannot open the store under it.
            let leaf_len = if cfg!(windows) {
                64
            } else {
                255 - ".restore.lock".len() - 1
            };
            let folder = run.data.with_file_name("x".repeat(leaf_len));
            fs::rename(&run.data, &folder).unwrap();
            run.data = folder;
            run.reply["step"]["storage"] = storage_at(run.data.join(STORE_FILE));
        }
        let expected = completed(&run, true, AtPlace::Unspecified).await;
        let (pending, ready) = siblings(&run);
        let ready_bytes = fs::read(&ready).unwrap();
        let effects = removal_fixture(1, 0);
        let inputs = ApplyInputs {
            exchange_id: expected.exchange_id.as_str(),
            run_id: RUN_ID,
            restored_at_ms: RESTORED,
            undone_at_ms: UNDONE_AT,
            effects_digest: effects.digest,
        };
        let apply = |store: &Store, value: &UndoEffects, supplied: ApplyInputs<'_>, outcome| {
            assert_locked(&run);
            assert_eq!(fs::read(&ready).unwrap(), ready_bytes);
            assert_eq!(supplied, inputs);
            assert_eq!(value.canonical_json(), effects.effects.canonical_json());
            assert_eq!(apply_undo(store, supplied, value).unwrap(), outcome);
            assert_single_transfer(store, supplied);
            Ok(outcome)
        };

        let mut seen = Vec::new();
        let mut retired = None;
        let result = consume_ready(
            RestoreLock::acquire(&run.data).unwrap(),
            Some(&expected),
            Durability::default(),
            |store, effects, inputs| apply(store, effects, inputs, ApplyOutcome::Applied),
            &mut |op, edge, path: &Path| {
                assert_locked(&run);
                if !RETIREMENT_EDGES.contains(&(op, edge)) {
                    return Ok(());
                }
                assert_eq!(path.parent(), ready.parent());
                assert!(path.file_name().unwrap().len() <= ".restore.lock".len() + 2);
                let retired = retired.get_or_insert_with(|| path.to_owned());
                assert_eq!(retired.as_path(), path);
                seen.push((op, edge));
                if (op, edge) == cut {
                    Err(io::Error::new(ErrorKind::Interrupted, "private cut"))
                } else {
                    Ok(())
                }
            },
        );
        assert_eq!(seen, RETIREMENT_EDGES[..=index]);
        let retired = retired.unwrap();
        if cut.0 == Operation::RemoveRetired {
            let lock = result.unwrap();
            assert!(!lock.handoff_present().unwrap());
            assert_locked(&run);
            drop(lock);
        } else {
            let error = result.err().unwrap();
            assert_eq!(error.kind(), ErrorKind::Interrupted);
            assert!(error.get_ref().is_none());
        }
        assert!(!pending.exists());

        if cut == (Operation::Rename, Edge::Before) {
            assert!(!retired.exists());
            assert_eq!(fs::read(&ready).unwrap(), ready_bytes);
        } else {
            assert!(!ready.exists());
            let before = snapshot(run.root.path());
            assert_eq!(
                refuse_before_open(&run, Some(&expected)).kind(),
                ErrorKind::NotFound
            );
            assert_eq!(snapshot(run.root.path()), before);

            if cut == (Operation::RemoveRetired, Edge::After) {
                assert!(!retired.exists());
                write_private(&ready, &ready_bytes);
            } else {
                assert_eq!(fs::read(&retired).unwrap(), ready_bytes);
                disk::check_private_record(&fs::File::open(&retired).unwrap()).unwrap();
                if cut == (Operation::RemoveRetired, Edge::Before) {
                    let prepared =
                        Module::prepare(&startup_config(&run), None, Arc::new(NoHooks)).unwrap();
                    assert_locked(&run);
                    drop(prepared);
                    assert_eq!(fs::read(&retired).unwrap(), ready_bytes);
                }
                fs::rename(&retired, &ready).unwrap();
            }
        }

        let lock = consume_ready(
            RestoreLock::acquire(&run.data).unwrap(),
            Some(&expected),
            Durability::default(),
            |store, effects, inputs| apply(store, effects, inputs, ApplyOutcome::AlreadyApplied),
            &mut disk::unobserved,
        )
        .unwrap();
        assert!(!lock.handoff_present().unwrap());
        assert_locked(&run);
        drop(lock);

        let before = snapshot(run.root.path());
        assert_eq!(
            attempt(
                &run,
                AtPlace::Unspecified,
                LATER,
                never_capture,
                &mut disk::unobserved
            )
            .await
            .unwrap(),
            PrivateUndoOutcome::AlreadyConsumed
        );
        assert_eq!(snapshot(run.root.path()), before);
    }
}
