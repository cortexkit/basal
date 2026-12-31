use std::{path::Path, sync::Arc};

use basal_host::{
    DecisionPath, MockCatalog,
    consent::{InstallAnswer, InstallChoice, InstallKind},
    mock::MockHost,
    transport::WireError,
};
use rusqlite::{Transaction, types::Value as SqlValue};
use serde_json::{Value, json};

use super::{
    Inputs, MARKER_KEY, Summary, binding,
    interrupted::tests::{Fixture, dump_entire_store, new_program},
    prepare,
    programs::{
        self, ProgramExclusions, ReleaseChoice, ReleaseResult,
        release::{confirm_pending_task, pending_tasks},
    },
    released_receipt,
    stopped::tests::{add_flow, manifest, one_shot, run, schedule},
};
use crate::{
    CoreError, Durability, NoHooks, RestoreHold, Runtime, Store,
    cards::Filing,
    catalog_copy_cards::{self, Reservation},
    codemode::store::insert_run,
};

const INPUTS: Inputs<'static> = Inputs {
    run_id: "program-exclusions",
    this_computer: false,
    restored_at_ms: 10_000,
    read_at_ms: 20_000,
};
const INITIALIZATION_KEY: &str = "restore.local_initialization";
const REVIEW_ID: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

#[path = "programs/release_tests.rs"]
mod release_tests;

pub(super) fn prepare_with_reminders(
    store: &Store,
    inputs: Inputs<'_>,
    due_ms: i64,
    include_started: bool,
) -> Summary {
    store
        .write(|tx| {
            let scheduled = format!("{}-scheduled", inputs.run_id);
            add_flow(tx, &scheduled, "own", None, false);
            schedule(tx, &scheduled, &one_shot(due_ms), Some(due_ms), false);
            if include_started {
                let started = format!("{}-started", inputs.run_id);
                add_flow(tx, &started, "own", None, false);
                let due = inputs.restored_at_ms - 1_000;
                run(tx, &started, due, &manifest(&one_shot(due)), "{}", true);
            }
            Ok(())
        })
        .unwrap();
    prepare(store, inputs).unwrap()
}

fn record(conn: &rusqlite::Connection) -> crate::Result<Value> {
    Ok(serde_json::from_str(&binding::meta(conn, programs::KEY)?.unwrap()).unwrap())
}

fn recheck(record: &mut Value) {
    let typed: ProgramExclusions = serde_json::from_value(record.clone()).unwrap();
    record["checksum"] = json!(typed.checksum().unwrap());
}

fn store_record(tx: &Transaction<'_>, record: &Value) -> crate::Result<()> {
    binding::save_meta(tx, programs::KEY, &record.to_string())
}

pub(crate) fn simulate_release(store: &Store) {
    store.write(|tx| simulate_release_in_tx(store, tx)).unwrap();
}

pub(crate) fn simulate_release_in_tx(store: &Store, tx: &Transaction<'_>) -> crate::Result<()> {
    release_in_tx(
        tx,
        store.store_id(),
        ReleaseResult::NoReviewNeeded { pending: vec![] },
    )
}

pub(super) fn simulate_release_with(store: &Store, result: ReleaseResult) {
    store
        .write(|tx| release_in_tx(tx, store.store_id(), result))
        .unwrap();
}

fn release_in_tx(tx: &Transaction<'_>, store_id: &str, result: ReleaseResult) -> crate::Result<()> {
    let record = ProgramExclusions::load(tx)?.expect("prepared program record");
    record.save_release(tx, store_id, result)?;
    binding::remove_held_markers(tx)?;
    assert!(matches!(
        binding::load_binding(tx)?,
        binding::Evidence::Released(_)
    ));
    Ok(())
}

pub(super) fn open(root: &Path) -> crate::Result<Store> {
    Store::open_serving(root.join("core.db"), Durability::throwaway())
}

fn exec(store: &Store, sql: &str) {
    store.write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
}

pub(super) fn snapshot_without_lease(store: &Store) -> Vec<(String, Vec<Vec<SqlValue>>)> {
    let mut snapshot = dump_entire_store(store);
    // Taking the writer lease advances the `cortexkit_fence` counter even on an inspection open.
    snapshot.retain(|(table, _)| table != "cortexkit_fence");
    snapshot
}

fn refuse(root: &Path, message: &str) -> CoreError {
    let error = open(root).map(|_| ()).unwrap_err();
    assert!(matches!(error, CoreError::Corrupt(_)), "{error}");
    assert!(error.to_string().contains(message), "{error}");
    let inspection = Store::open(root.join("core.db"), Durability::throwaway()).unwrap();
    assert!(matches!(inspection.restore_hold(), RestoreHold::Invalid(_)));
    assert!(inspection.restored_program_floor().is_err());
    assert!(matches!(
        inspection.consent_restore_store(),
        Err(CoreError::Corrupt(_))
    ));
    error
}

#[test]
fn released_receipt_returns_only_the_current_exact_review_after_reopen() {
    for (choice, label) in [
        (ReleaseChoice::SwitchBackOn, "switch_back_on"),
        (ReleaseChoice::KeepAllOff, "keep_all_off"),
    ] {
        let mut f = Fixture::new(label);
        let summary = prepare_with_reminders(f.store(), INPUTS, 8_000, true);
        drop(f.take_reopened());
        let held = open(f.root()).unwrap();
        let result = ReleaseResult::reviewed(&summary, REVIEW_ID, choice).unwrap();
        assert_eq!(format!("{result:?}"), "ReleaseResult { .. }");
        simulate_release_with(&held, result);
        assert_eq!(
            held.read(record).unwrap()["disposition"],
            json!({
                "state": "released",
                "store_id": held.store_id(),
                "result": {
                    "state": "reviewed",
                    "review_id": REVIEW_ID,
                    "choice": label,
                    "pending": [
                        "restore_automations_paused",
                        "restore_reminders_due",
                        "restore_reminders_unfinished",
                    ],
                },
            })
        );
        drop(held);

        let released = open(f.root()).unwrap();
        let expected = Some(json!({
            "restore": null,
            "released": true,
            "run": INPUTS.run_id,
            "review_id": REVIEW_ID,
            "choice": label,
        }));
        released
            .read(|conn| {
                assert_eq!(released_receipt(conn, INPUTS.run_id)?, expected);
                assert!(conn.is_autocommit());
                let tx = conn.unchecked_transaction()?;
                assert_eq!(released_receipt(&tx, INPUTS.run_id)?, expected);
                let tasks = pending_tasks(&tx)?;
                assert!(tasks.iter().all(|task| task.run() == INPUTS.run_id));
                assert_eq!(
                    tasks.iter().map(|task| task.code()).collect::<Vec<_>>(),
                    [
                        "restore_automations_paused",
                        "restore_reminders_due",
                        "restore_reminders_unfinished",
                    ]
                );
                assert_eq!(released_receipt(&tx, "PROGRAM-EXCLUSIONS")?, None);
                assert_eq!(released_receipt(&tx, "")?, None);
                Ok(())
            })
            .unwrap();

        let next = Inputs {
            run_id: "second-restore",
            ..INPUTS
        };
        prepare(&released, next).unwrap();
        released
            .read(|conn| {
                assert_eq!(released_receipt(conn, INPUTS.run_id)?, None);
                assert_eq!(released_receipt(conn, next.run_id)?, None);
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn released_receipt_is_absent_for_pristine_held_and_no_review_needed() {
    let assert_absent = |store: &Store| {
        assert!(store.read(pending_tasks).unwrap().is_empty());
        assert_eq!(
            store
                .read(|conn| released_receipt(conn, INPUTS.run_id))
                .unwrap(),
            None
        );
    };
    let mut f = Fixture::new("no-review-receipt");
    assert_absent(f.store());
    prepare(f.store(), INPUTS).unwrap();
    assert_absent(f.store());
    drop(f.take_reopened());
    let held = open(f.root()).unwrap();
    simulate_release(&held);
    assert_eq!(
        held.read(record).unwrap()["disposition"]["result"],
        json!({"state": "no_review_needed"})
    );
    drop(held);
    assert_absent(&open(f.root()).unwrap());
}

#[test]
fn released_program_record_carries_pruned_exclusions_and_floor_into_another_restore() {
    let mut f = Fixture::new("program-release-repeat");
    f.store()
        .write(|tx| {
            assert!(insert_run(tx, &new_program("copied", 1), None)?);
            tx.execute(
                "INSERT INTO codemode_late_acks(custodian,through_seq) VALUES ('old',91)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let first = prepare(f.store(), INPUTS).unwrap();
    assert_eq!(first.restored_programs_count, 1);
    assert_eq!(first.old_rows_through.codemode_late_results, 91);
    assert_eq!(f.store().restored_program_floor().unwrap(), Some(91));
    drop(f.take_reopened());

    let held = open(f.root()).unwrap();
    let id = held.store_id().to_owned();
    assert!(matches!(
        held.consent_restore_store(),
        Err(CoreError::Unavailable(_))
    ));
    assert!(held.held_catalog_progress().unwrap().is_some());
    exec(
        &held,
        "INSERT INTO codemode_tombstones(run_id,pruned_at) VALUES ('copied',20000);
         DELETE FROM codemode_runs WHERE run_id='copied';
         DELETE FROM codemode_late_acks;",
    );
    simulate_release(&held);
    assert!(matches!(held.restore_hold(), RestoreHold::Held(_)));
    assert!(
        held.consent_restore_store().is_err(),
        "release takes effect on reopen"
    );
    assert!(held.held_catalog_progress().unwrap().is_none());
    drop(held);

    let released = open(f.root()).unwrap();
    assert_eq!(released.store_id(), id);
    assert_eq!(
        released.steps_for_test(|| released.consent_restore_store().unwrap()),
        (Some(id.as_str()), 0)
    );
    assert!(matches!(released.restore_hold(), RestoreHold::Absent));
    let (floor, steps) = released.steps_for_test(|| released.restored_program_floor().unwrap());
    assert_eq!((floor, steps), (Some(91), 0));
    let before = dump_entire_store(&released);
    let error = prepare(&released, INPUTS).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("restore run id was already released")
    );
    assert_eq!(dump_entire_store(&released), before);

    released
        .write(|tx| {
            assert!(insert_run(tx, &new_program("later-local", 30_000), None)?);
            Ok(())
        })
        .unwrap();
    let next = Inputs {
        run_id: "second-restore",
        this_computer: true,
        ..INPUTS
    };
    let second = prepare(&released, next).unwrap();
    let progress = released.held_catalog_progress().unwrap().unwrap();
    assert_eq!(progress.run_id(), next.run_id);
    assert_eq!(second.restored_programs_count, 2);
    assert_eq!(second.old_rows_through.codemode_late_results, 91);
    assert!(!second.replacement_checks_pending);
    let before = dump_entire_store(&released);
    let writes = released.write_transactions_for_test();
    assert_eq!(prepare(&released, next).unwrap(), second);
    assert_eq!(released.write_transactions_for_test(), writes);
    assert_eq!(dump_entire_store(&released), before);
    drop(released);

    let second_open = open(f.root()).unwrap();
    assert_ne!(second_open.store_id(), id);
    assert!(matches!(second_open.restore_hold(), RestoreHold::Held(_)));
    assert_eq!(second_open.restored_program_floor().unwrap(), Some(91));
    simulate_release(&second_open);
    drop(second_open);
    let second_released = open(f.root()).unwrap();
    assert_eq!(
        second_released.consent_restore_store().unwrap(),
        Some(second_released.store_id())
    );
    assert_ne!(
        second_released.consent_restore_store().unwrap(),
        Some(id.as_str())
    );
}

#[test]
fn pristine_store_does_not_create_program_evidence_or_query_for_the_floor() {
    let mut f = Fixture::new("program-record-pristine");
    let staged = f.take_reopened();
    let before = snapshot_without_lease(&staged);
    let id = staged.store_id().to_owned();
    drop(staged);
    let store = open(f.root()).unwrap();
    assert_eq!(store.store_id(), id);
    assert!(matches!(store.restore_hold(), RestoreHold::Absent));
    assert_eq!(
        store.steps_for_test(|| store.consent_restore_store().unwrap()),
        (None, 0)
    );
    assert_eq!(
        store.steps_for_test(|| store.restored_program_floor().unwrap()),
        (None, 0)
    );
    assert_eq!(snapshot_without_lease(&store), before);
}

#[test]
fn consent_install_requests_keep_their_binding_and_bytes_across_retries() {
    for restored in [false, true] {
        let mut f = Fixture::new("consent-install-binding");
        if restored {
            prepare(
                f.store(),
                Inputs {
                    this_computer: true,
                    ..INPUTS
                },
            )
            .unwrap();
        }
        drop(f.take_reopened());
        if restored {
            simulate_release(&open(f.root()).unwrap());
        }
        let store = Arc::new(if restored {
            open(f.root()).unwrap()
        } else {
            Store::open_serving(f.root().join("pristine.db"), Durability::throwaway()).unwrap()
        });
        let rt = Runtime::new(
            store.clone(),
            Arc::new(MockHost::new()),
            Arc::new(MockCatalog::standard()),
            Arc::new(NoHooks),
            None,
            Default::default(),
        )
        .unwrap();
        store.write(|tx| {
            tx.execute_batch(
                "INSERT INTO flows(flow_id,created_at,owner) VALUES ('flow',0,'agent-a');
                 INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
                 VALUES ('flow',1,zeroblob(32),'{}','return 1','operator','validated',1);
                 INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
                 VALUES ('pack',1,zeroblob(32),'{}','return 1',1);
                 INSERT INTO package_approvals(package,version,code_hash) VALUES ('pack',1,zeroblob(32));
                 INSERT INTO catalog_installs(package,version,code_hash,manifest,script,item_id,incarnation,state_epoch,op_kinds,generation,installed)
                 VALUES ('catalog',1,zeroblob(32),'{}','return 1','item','incarnation',1,'[]',1,1);
                 INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq)
                 VALUES ('copy','catalog','agent-a','on',1);",
            )?;
            catalog_copy_cards::reserve(tx, Reservation {
                flow_id: "copy", agent: "agent-a", version: 1, hash: &[0; 32],
                intent_seq: 1, origin: "ensure", ensure_generation: Some(1), now: 1,
            })?;
            Ok(())
        }).unwrap();

        for (kind, id, table) in [
            (InstallKind::Flow, "flow", "install_cards"),
            (InstallKind::Package, "pack", "package_cards"),
            (InstallKind::CatalogCopy, "copy", "catalog_copy_cards"),
        ] {
            let Filing::Send(attempt) = rt
                .begin_install_filing(
                    kind,
                    id,
                    1,
                    "cingulate",
                    &json!({}),
                    crate::cards::FilingOrigin::Basal,
                )
                .unwrap()
            else {
                panic!("expected a reserved attempt for {id}");
            };
            let dedup_key = format!("{id}:v1:a1");
            let original = json!({"dedup_key":dedup_key,"binding":{"attempt":1,"install_id":attempt.install_id},"require_presence":true});
            let mut expected = original.clone();
            if restored {
                expected["binding"]["restore_store"] = json!(store.store_id());
            }
            assert!(rt.store_install_request(&attempt, &original, &[]).unwrap());
            let select = format!(
                "SELECT request,binding,dedup_key,sending,send_result FROM {table} WHERE card_id=?1"
            );
            let stored = || {
                store
                    .read(|conn| {
                        Ok(conn.query_row(&select, [&attempt.card.card_id], |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, String>(1)?,
                                row.get::<_, String>(2)?,
                                row.get::<_, bool>(3)?,
                                row.get::<_, Option<String>>(4)?,
                            ))
                        })?)
                    })
                    .unwrap()
            };
            let (request, binding, dedup, ..) = stored();
            assert_eq!(request, expected.to_string());
            assert_eq!(binding, expected["binding"].to_string());
            assert_eq!(dedup, dedup_key);
            assert_eq!(
                rt.mark_install_sending(&attempt).unwrap(),
                Some(expected.clone())
            );
            assert!(
                !rt.finish_install_send(&attempt, &Err(WireError::Unknown("reply lost".into())))
                    .unwrap()
            );
            let Filing::Send(retry) = rt.install_filing(kind, id, 1).unwrap() else {
                panic!("expected a retry for {id}");
            };
            assert_eq!(retry.request.as_ref(), Some(&expected));
            assert_eq!(
                rt.mark_install_sending(&retry).unwrap(),
                Some(expected.clone())
            );
            assert!(
                !rt.finish_install_send(
                    &retry,
                    &Err(WireError::Unknown("reply lost again".into()))
                )
                .unwrap()
            );

            let overwrite_request = |request: &Value| {
                store
                    .write(|tx| {
                        tx.execute(
                            &format!("UPDATE {table} SET request=?2 WHERE card_id=?1"),
                            rusqlite::params![attempt.card.card_id, request.to_string()],
                        )?;
                        Ok(())
                    })
                    .unwrap()
            };
            for wrong in [Some(json!("copied-store")), Some(Value::Null), None] {
                if wrong.is_none() && !restored {
                    continue;
                }
                let mut stale = expected.clone();
                let binding = stale["binding"].as_object_mut().unwrap();
                if let Some(mark) = wrong {
                    binding.insert("restore_store".into(), mark);
                } else {
                    binding.remove("restore_store");
                }
                overwrite_request(&stale);
                let before = stored();
                assert!(matches!(
                    rt.mark_install_sending(&retry),
                    Err(CoreError::Corrupt(_))
                ));
                assert_eq!(
                    stored(),
                    before,
                    "a stale retry must not be changed or restamped"
                );
            }
            overwrite_request(&expected);

            if kind == InstallKind::Package {
                // There is no confirmed id after the lost sends. Matching the
                // current binding by the unchanged key still applies the answer.
                let path = DecisionPath::Consent("cingulate".into());
                assert!(
                    rt.answer_install_on(
                        &path,
                        &InstallAnswer {
                            kind,
                            elicitation_id: "accepted-without-reply".into(),
                            dedup_key: Some(dedup_key),
                            subject: id.into(),
                            version: 1,
                            code_hash: "00".repeat(32),
                            binding: expected["binding"].clone(),
                            attempt: 1,
                            choice: InstallChoice::Approved,
                            presence_verified: true,
                        }
                    )
                    .unwrap()
                );
                assert!(matches!(
                    rt.install_filing(kind, id, 1).unwrap(),
                    Filing::Approved { .. }
                ));
            }
        }
    }
}

#[test]
fn lost_release_record_never_makes_an_empty_program_history_look_pristine() {
    let mut f = Fixture::new("lost-release-empty-programs");
    let summary = prepare(f.store(), INPUTS).unwrap();
    assert_eq!(summary.restored_programs_count, 0);
    drop(f.take_reopened());
    let store = open(f.root()).unwrap();
    assert!(matches!(
        super::finish(&store, INPUTS.run_id, super::FinishDecision::NoReview).unwrap(),
        super::FinishOutcome::Recorded { receipt: None }
    ));
    drop(store);
    let store = open(f.root()).unwrap();
    assert!(
        store
            .write(|tx| crate::cards::lacks_install_id_proof(tx, "copied"))
            .unwrap()
    );
    exec(
        &store,
        "DELETE FROM meta WHERE key='restore.program_exclusions'",
    );
    let proof = store.write(|tx| crate::cards::lacks_install_id_proof(tx, "copied"));
    drop(store);
    refuse(f.root(), "missing restore.program_exclusions");
    assert!(matches!(proof, Err(CoreError::Corrupt(_))));
}

#[test]
fn local_installation_proofs_alone_rule_out_a_pristine_store() {
    let mut f = Fixture::new("orphaned-local-ids");
    exec(
        f.store(),
        "INSERT INTO local_install_ids(install_id) VALUES ('issued-here')",
    );
    drop(f.take_reopened());
    refuse(f.root(), "missing restore.program_exclusions");
}

#[test]
fn held_program_record_requires_all_evidence_even_with_no_copied_ids() {
    let mut f = Fixture::new("program-record-held");
    prepare(f.store(), INPUTS).unwrap();
    drop(f.take_reopened());
    let serving = open(f.root()).unwrap();
    let original = serving.read(record).unwrap();
    assert_eq!(original["restored_programs_count"], 0);
    let mut wrong_identity = original.clone();
    wrong_identity["disposition"]["identity"]["store_id"] = json!("fedcba9876543210");
    assert_ne!(serving.store_id(), "fedcba9876543210");
    recheck(&mut wrong_identity);
    serving
        .write(|tx| store_record(tx, &wrong_identity))
        .unwrap();
    drop(serving);
    refuse(f.root(), "does not match the restore hold binding");

    f.reopen(20_000);
    let inspection = f.take_reopened();
    exec(
        &inspection,
        "DELETE FROM meta WHERE key='restore.program_exclusions';",
    );
    drop(inspection);
    refuse(f.root(), "missing restore.program_exclusions");

    f.reopen(20_000);
    let inspection = f.take_reopened();
    inspection
        .write(|tx| {
            store_record(tx, &original)?;
            tx.execute(
                "DELETE FROM meta WHERE key IN (?1,?2)",
                [MARKER_KEY, INITIALIZATION_KEY],
            )?;
            Ok(())
        })
        .unwrap();
    drop(inspection);
    refuse(f.root(), "restore.program_exclusions is held");

    let mut forged = original;
    forged["disposition"] = json!({
        "state": "released",
        "store_id": forged["disposition"]["identity"]["store_id"],
        "result": {"state": "no_review_needed"},
    });
    f.reopen(20_000);
    let inspection = f.take_reopened();
    inspection.write(|tx| store_record(tx, &forged)).unwrap();
    drop(inspection);
    refuse(f.root(), "checksum does not match");
}

#[test]
fn program_record_failure_rolls_back_first_serving_identity_and_hold_binding() {
    let mut f = Fixture::new("program-record-init-rollback");
    prepare(f.store(), INPUTS).unwrap();
    let before = snapshot_without_lease(f.store());
    exec(
        f.store(),
        "CREATE TRIGGER reject_program_record BEFORE UPDATE ON meta
        WHEN NEW.key='restore.program_exclusions'
        BEGIN SELECT RAISE(ABORT,'program record write failed'); END;",
    );
    drop(f.take_reopened());
    let error = open(f.root()).map(|_| ()).unwrap_err();
    assert!(
        error.to_string().contains("program record write failed"),
        "{error}"
    );
    f.reopen(20_000);
    assert_eq!(snapshot_without_lease(f.store()), before);
}

#[test]
fn released_program_record_rejects_malformed_or_damaged_evidence() {
    let mut f = Fixture::new("program-record-corrupt");
    f.store()
        .write(|tx| {
            assert!(insert_run(tx, &new_program("copied", 1), None)?);
            tx.execute(
                "INSERT INTO codemode_late_acks(custodian,through_seq) VALUES ('old',91)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    prepare(f.store(), INPUTS).unwrap();
    drop(f.take_reopened());
    let serving = open(f.root()).unwrap();
    simulate_release(&serving);
    let good = serving.read(record).unwrap();
    drop(serving);
    drop(open(f.root()).unwrap());

    let malformed = "restore.program_exclusions: invalid record";
    for (field, value, recompute, message) in [
        (
            "version",
            json!(2),
            false,
            "restore.program_exclusions: unknown version",
        ),
        ("unknown_field", json!(false), false, malformed),
        ("version", json!("private-program-value"), false, malformed),
        (
            "run_id",
            json!(""),
            true,
            "restore.program_exclusions: missing restore run id",
        ),
        ("disposition", json!({"state":"released"}), false, malformed),
        (
            "disposition",
            json!({"state":"released","store_id":good["disposition"]["store_id"],"result":good["disposition"]["result"],"identity":{"state":"pending"}}),
            false,
            malformed,
        ),
        (
            "codemode_late_results",
            json!(1),
            false,
            "restore.program_exclusions: checksum does not match",
        ),
        (
            "codemode_late_results",
            json!(91_u64 + 1),
            true,
            "codemode_late_results: allocator below restore floor",
        ),
        (
            "codemode_late_results",
            json!(i64::MAX as u64),
            true,
            "codemode_late_results: no higher position left",
        ),
        (
            "restored_programs_digest",
            json!("0".repeat(64)),
            true,
            "restored_programs does not match restore.program_exclusions",
        ),
    ] {
        f.reopen(20_000);
        let inspection = f.take_reopened();
        let mut edited = good.clone();
        edited[field] = value;
        if recompute {
            recheck(&mut edited);
        }
        inspection.write(|tx| store_record(tx, &edited)).unwrap();
        drop(inspection);
        assert_eq!(
            refuse(f.root(), message),
            CoreError::Corrupt(message.into())
        );
    }

    f.reopen(20_000);
    let inspection = f.take_reopened();
    inspection
        .write(|tx| {
            store_record(tx, &good)?;
            tx.execute("UPDATE restored_programs SET run_id='substituted'", [])?;
            Ok(())
        })
        .unwrap();
    drop(inspection);
    refuse(f.root(), "restored_programs does not match");
}

#[test]
fn released_receipt_rejects_checksum_and_semantic_damage() {
    let mut f = Fixture::new("damaged-review-receipt");
    let summary = prepare_with_reminders(f.store(), INPUTS, 8_000, true);
    drop(f.take_reopened());
    let serving = open(f.root()).unwrap();
    simulate_release_with(
        &serving,
        ReleaseResult::reviewed(&summary, REVIEW_ID, ReleaseChoice::SwitchBackOn).unwrap(),
    );
    let good = serving.read(record).unwrap();
    let tasks = serving.read(pending_tasks).unwrap();

    let checksum = "checksum does not match";
    let bad_id = "invalid released review id";
    let bad_pending = "invalid released pending causes";
    for (field, value, recompute, message) in [
        ("choice", json!("keep_all_off"), false, checksum),
        ("review_id", json!("f".repeat(64)), false, checksum),
        ("pending", json!([]), false, checksum),
        ("review_id", json!("a".repeat(63)), true, bad_id),
        ("review_id", json!("a".repeat(65)), true, bad_id),
        ("review_id", json!("A".repeat(64)), true, bad_id),
        ("review_id", json!("g".repeat(64)), true, bad_id),
        (
            "pending",
            json!(["restore_reminders_due", "restore_reminders_due"]),
            true,
            bad_pending,
        ),
        (
            "pending",
            json!(["restore_reminders_unfinished", "restore_automations_paused"]),
            true,
            bad_pending,
        ),
    ] {
        let mut edited = good.clone();
        edited["disposition"]["result"][field] = value;
        if recompute {
            recheck(&mut edited);
        }
        serving.write(|tx| store_record(tx, &edited)).unwrap();
        let expected = CoreError::Corrupt(format!("restore.program_exclusions: {message}"));
        for run in [INPUTS.run_id, "another-run"] {
            assert_eq!(
                serving
                    .read(|conn| released_receipt(conn, run))
                    .unwrap_err(),
                expected
            );
        }
        assert_eq!(serving.read(pending_tasks).unwrap_err(), expected);
        assert_eq!(
            serving
                .write(|tx| confirm_pending_task(tx, &tasks[0]))
                .unwrap_err(),
            expected
        );
        assert_eq!(serving.read(record).unwrap(), edited);
    }
}

#[test]
fn released_receipt_rejects_old_and_unknown_shapes() {
    let mut f = Fixture::new("unknown-review-receipt");
    let summary = prepare_with_reminders(f.store(), INPUTS, 8_000, true);
    drop(f.take_reopened());
    let serving = open(f.root()).unwrap();
    simulate_release_with(
        &serving,
        ReleaseResult::reviewed(&summary, REVIEW_ID, ReleaseChoice::KeepAllOff).unwrap(),
    );
    let good = serving.read(record).unwrap();

    let old = json!({"state": "released", "store_id": serving.store_id()});
    let with_result =
        |result| json!({"state": "released", "store_id": serving.store_id(), "result": result});
    let review = |choice: Value, pending| json!({"state": "reviewed", "review_id": REVIEW_ID, "choice": choice, "pending": pending});
    for (index, disposition) in [
        old,
        with_result(Value::Null),
        with_result(json!({"state": "unknown-review-state"})),
        with_result(json!({"state": "no_review_needed", "pending": ["private-cause-text"]})),
        with_result(json!({"state": "reviewed", "review_id": REVIEW_ID, "choice": "keep_all_off"})),
        with_result(review(json!("private-choice-text"), json!([]))),
        with_result(review(json!("keep_all_off"), json!(["private-cause-text"]))),
        with_result(review(json!({"keep_all_off": null}), json!([]))),
        with_result(review(
            json!("keep_all_off"),
            json!([{"restore_reminders_due": null}]),
        )),
        with_result(json!(["reviewed", REVIEW_ID, "keep_all_off", []])),
        with_result(json!({
            "state": "reviewed", "review_id": REVIEW_ID, "choice": "keep_all_off",
            "pending": [], "note": "private-note-text",
        })),
    ]
    .into_iter()
    .enumerate()
    {
        let mut edited = good.clone();
        edited["disposition"] = disposition;
        serving.write(|tx| store_record(tx, &edited)).unwrap();
        assert_eq!(
            serving
                .read(|conn| released_receipt(conn, INPUTS.run_id))
                .unwrap_err(),
            CoreError::Corrupt("restore.program_exclusions: invalid record".into()),
            "shape case {index}"
        );
    }
}

#[test]
fn released_program_record_cannot_be_reopened_with_another_stores_identity() {
    let mut f = Fixture::new("program-record-source");
    prepare(f.store(), INPUTS).unwrap();
    drop(f.take_reopened());
    let source = open(f.root()).unwrap();
    simulate_release(&source);
    let released = source.read(record).unwrap();

    let mut other = Fixture::new("program-record-recipient");
    assert_ne!(source.store_id(), other.store().store_id());
    assert_eq!(other.store().restored_program_floor().unwrap(), None);
    other
        .store()
        .write(|tx| store_record(tx, &released))
        .unwrap();
    drop(other.take_reopened());
    refuse(other.root(), "does not match the stored store_id");
}
