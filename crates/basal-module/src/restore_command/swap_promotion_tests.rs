use std::io::Write;

use crate::restore_command::swap::undo_impl::{HandoffBinding, promote_handoff};

use super::*;

async fn promote(
    run: &RunFixture,
    observer: &mut impl disk::Observe,
) -> Result<HandoffBinding, RestoreError> {
    let (call, reply) = undo_reply(run);
    let held = hold_undo(&call, &reply).await;
    promote_handoff(&held, &call, observer)
}

async fn assert_promotion_refused(run: &RunFixture) {
    let before = snapshot(run.root.path());
    let error = promote(run, &mut no_disk_operation).await.unwrap_err();
    assert_refusal(error, RestoreErrorKind::SwapRunUnknown);
    assert_eq!(snapshot(run.root.path()), before);
}

#[tokio::test]
async fn promotion_rereads_and_checks_the_completed_chain_and_original() {
    let run = matrix_run(true);
    PlacementOrigin::Installed.cut(&run, true).await;
    let (pending, ready) = siblings(&run);
    let undone = run.undo.join(UNDONE);
    cut_after(&run, UNDONE_AT, &undone, Operation::Rename).await;
    let pending_bytes = fs::read(&pending).unwrap();
    let held_file = run.root.path().join("withheld");

    for member in [INTENT, INSTALLED, UNDOING, UNDONE, TAKEN_BACK] {
        let proof = run.undo.join(member);
        fs::rename(&proof, &held_file).unwrap();
        assert_promotion_refused(&run).await;
        fs::rename(&held_file, &proof).unwrap();
    }

    for member in [INTENT, INSTALLED, UNDOING, UNDONE] {
        let proof = run.undo.join(member);
        let bytes = fs::read(&proof).unwrap();
        let substitution = match member {
            // These digests bind exact bytes, not just the decoded values.
            INTENT | UNDOING => [&bytes[..], b" "].concat(),
            INSTALLED | UNDONE => {
                let mut wire: Value = serde_json::from_slice(&bytes).unwrap();
                let field = if member == INSTALLED {
                    "intent_sha256"
                } else {
                    "handoff_sha256"
                };
                wire[field] = json!("0".repeat(64));
                serde_json::to_vec(&wire).unwrap()
            }
            _ => unreachable!(),
        };
        fs::write(&proof, substitution).unwrap();
        assert_promotion_refused(&run).await;
        fs::write(&proof, bytes).unwrap();
    }

    let undoing = run.undo.join(UNDOING);
    let undoing_bytes = fs::read(&undoing).unwrap();
    let undone_bytes = fs::read(&undone).unwrap();
    let mut undoing_v1: Value = serde_json::from_slice(&undoing_bytes).unwrap();
    let mut undone_v1: Value = serde_json::from_slice(&undone_bytes).unwrap();
    for proof in [&mut undoing_v1, &mut undone_v1] {
        proof["version"] = json!(1);
        proof.as_object_mut().unwrap().remove("handoff_sha256");
    }
    let undoing_v1 = serde_json::to_vec(&undoing_v1).unwrap();
    undone_v1["undoing_sha256"] = json!(format!("{:x}", Sha256::digest(&undoing_v1)));
    fs::write(&undoing, undoing_v1).unwrap();
    fs::write(&undone, serde_json::to_vec(&undone_v1).unwrap()).unwrap();
    assert_promotion_refused(&run).await;
    fs::write(&undoing, undoing_bytes).unwrap();
    fs::write(&undone, undone_bytes).unwrap();

    let main = run.data.join(STORE_FILE);
    fs::rename(&main, &held_file).unwrap();
    assert_promotion_refused(&run).await;
    fs::copy(&held_file, &main).unwrap();
    assert_promotion_refused(&run).await;
    fs::remove_file(&main).unwrap();
    fs::rename(&held_file, &main).unwrap();

    let binding = promote(&run, &mut disk::unobserved).await.unwrap();
    assert!(!pending.exists());
    assert_eq!(fs::read(&ready).unwrap(), pending_bytes);
    let (record, digest) = HandoffRecord::read(pending_bytes.as_slice()).unwrap();
    assert!(binding.exchange_id == *record.exchange_id());
    assert!(binding.handoff_digest == digest);
}

#[tokio::test]
async fn promotion_retries_every_cut_with_the_same_record() {
    for stop in 0..6 {
        let run = matrix_run(true);
        PlacementOrigin::Installed.cut(&run, true).await;
        let (pending, ready) = siblings(&run);
        let undone = run.undo.join(UNDONE);
        cut_after(&run, UNDONE_AT, &undone, Operation::Rename).await;
        let bytes = fs::read(&pending).unwrap();
        let proofs = snapshot(&run.undo);
        let mut seen = 0;
        let error = promote(&run, &mut |op, edge, path: &Path| {
            assert_locked(&run);
            assert_eq!(
                edge,
                if seen % 2 == 0 {
                    Edge::Before
                } else {
                    Edge::After
                }
            );
            let expected = match seen / 2 {
                0 => (Operation::SyncParent, undone.as_path()),
                1 => (Operation::Rename, ready.as_path()),
                2 => (Operation::SyncParent, ready.as_path()),
                _ => unreachable!(),
            };
            assert_eq!((op, path), expected);
            seen += 1;
            if seen == stop + 1 {
                Err(ErrorKind::Interrupted.into())
            } else {
                Ok(())
            }
        })
        .await
        .unwrap_err();
        assert_refusal(error, RestoreErrorKind::SwapFailed);
        assert_eq!(seen, stop + 1);
        let renamed = stop >= 3;
        assert_eq!(pending.exists(), !renamed);
        assert_eq!(ready.exists(), renamed);

        let mut retry_ops = Vec::new();
        let result = attempt(
            &run,
            AtPlace::Unspecified,
            LATER,
            never_capture,
            &mut |op, edge, path: &Path| {
                assert_locked(&run);
                if edge == Edge::After {
                    retry_ops.push((op, path.to_owned()));
                }
                Ok(())
            },
        )
        .await
        .unwrap();
        let PrivateUndoOutcome::Ready(binding) = result else {
            panic!("the completed exchange must reach ready");
        };
        let expected = if renamed {
            vec![(Operation::SyncParent, ready.clone())]
        } else {
            vec![
                (Operation::SyncParent, undone),
                (Operation::Rename, ready.clone()),
                (Operation::SyncParent, ready.clone()),
            ]
        };
        assert_eq!(retry_ops, expected);
        assert!(!pending.exists());
        assert_eq!(fs::read(&ready).unwrap(), bytes);
        let (record, digest) = HandoffRecord::read(bytes.as_slice()).unwrap();
        assert_eq!(record.apply_inputs().undone_at_ms, UNDONE_AT);
        assert!(binding.exchange_id == *record.exchange_id());
        assert!(binding.handoff_digest == digest);
        assert_eq!(snapshot(&run.undo), proofs);
    }
}

#[tokio::test]
async fn ready_requires_the_returned_original_but_consumed_repeat_does_not() {
    for (database, empty) in [(true, false), (false, true), (false, false)] {
        let run = matrix_run(database);
        let at_place = if empty {
            fs::create_dir(&run.data).unwrap();
            AtPlace::ProvenEmpty
        } else {
            AtPlace::Unspecified
        };
        PlacementOrigin::Installed
            .cut(&run, database || empty)
            .await;
        let (pending, ready) = siblings(&run);
        let result = attempt(
            &run,
            at_place,
            UNDONE_AT,
            |_| Ok(effects()),
            &mut disk::unobserved,
        )
        .await
        .unwrap();
        let PrivateUndoOutcome::Ready(binding) = result else {
            panic!("the completed exchange must reach ready");
        };

        for interrupted_at in [Edge::Before, Edge::After] {
            let error = attempt(
                &run,
                AtPlace::Unspecified,
                LATER,
                never_capture,
                &mut |op, edge, path: &Path| {
                    assert_locked(&run);
                    assert_eq!((op, path), (Operation::SyncParent, ready.as_path()));
                    if edge == interrupted_at {
                        Err(ErrorKind::Interrupted.into())
                    } else {
                        Ok(())
                    }
                },
            )
            .await
            .unwrap_err();
            assert_refusal(error, RestoreErrorKind::SwapFailed);
        }
        assert_eq!(
            attempt(
                &run,
                AtPlace::Unspecified,
                LATER + 1,
                never_capture,
                &mut disk::unobserved
            )
            .await
            .unwrap(),
            PrivateUndoOutcome::Ready(binding)
        );

        let original = run.root.path().join("returned-original");
        if database || empty {
            fs::rename(&run.data, &original).unwrap();
            assert_retry_refused(&run).await;
        }
        fs::create_dir(&run.data).unwrap();
        if database {
            fs::copy(original.join(STORE_FILE), run.data.join(STORE_FILE)).unwrap();
        }
        assert_retry_refused(&run).await;

        // Model the file layout after the handoff is retired without simulating an application.
        fs::remove_file(&ready).unwrap();
        fs::write(run.data.join(STORE_FILE), b"not a SQLite store").unwrap();
        let proof = run.undo.join(UNDOING);
        let undoing_bytes = fs::read(&proof).unwrap();
        fs::write(&proof, [&undoing_bytes[..], b" "].concat()).unwrap();
        assert_retry_refused(&run).await;
        fs::write(&proof, undoing_bytes).unwrap();

        let before = snapshot(run.root.path());
        assert_eq!(
            attempt(
                &run,
                AtPlace::Unspecified,
                LATER + 2,
                never_capture,
                &mut disk::unobserved
            )
            .await
            .unwrap(),
            PrivateUndoOutcome::AlreadyConsumed
        );
        assert!(!pending.exists());
        assert!(!ready.exists());
        assert_eq!(snapshot(run.root.path()), before);
    }
}

#[tokio::test]
async fn promotion_never_overwrites_a_ready_name() {
    let run = matrix_run(false);
    PlacementOrigin::Moved.cut(&run, false).await;
    let (pending, ready) = siblings(&run);
    cut_after(&run, UNDONE_AT, &run.undo.join(UNDONE), Operation::Rename).await;
    let bytes = fs::read(&pending).unwrap();
    let error = promote(&run, &mut |op, edge, path: &Path| {
        if (op, edge, path) == (Operation::Rename, Edge::Before, ready.as_path()) {
            disk::create_record(&ready)?.write_all(b"other record")?;
        }
        Ok(())
    })
    .await
    .unwrap_err();
    assert_refusal(error, RestoreErrorKind::SwapFailed);
    assert_eq!(fs::read(&ready).unwrap(), b"other record");
    assert_eq!(fs::read(&pending).unwrap(), bytes);
    assert_retry_refused(&run).await;
}
