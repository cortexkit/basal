use std::num::NonZeroU32;
use std::sync::Arc;

use rusqlite::types::Value;

use super::super::{
    ApplyInputs, ApplyOutcome, RemovalDisposition, RemovalRecord, RemovalScope, RemovalSource,
    ReplacementUse, Requests, UndoEffects, apply, capture, denial,
};
use super::{
    Clock, Fixture, INPUTS, Inputs, Store, Vault, approved, json, open, params, prepare, release,
    runtime,
};
use crate::CoreError;
use crate::restore_at_rest::interrupted::tests::dump_entire_store;
use crate::restore_at_rest::stopped::tests::run;
use crate::restore_at_rest::{FinishDecision, FinishOutcome, ReleaseChoice, finish, review};

const EXCHANGE: &str = "exchange";
const RUN: &str = "outgoing-restore";
const RESTORED: i64 = 60_000;
const UNDONE: i64 = 62_000;

fn handoff(value: &UndoEffects) -> ApplyInputs<'static> {
    ApplyInputs {
        exchange_id: EXCHANGE,
        run_id: RUN,
        restored_at_ms: RESTORED,
        undone_at_ms: UNDONE,
        effects_digest: value.digest(),
    }
}

fn used() -> UndoEffects {
    let version = NonZeroU32::new(1).unwrap();
    let scope = RemovalScope::OneVersion { version };
    let removal = RemovalRecord {
        source: RemovalSource::LocalJob { seq: 500 },
        flow_id: "keys".into(),
        install_id: "original-id".into(),
        scope,
        version,
        catalog: false,
        retirement: false,
        disposition: RemovalDisposition::Waiting,
    };
    let copied = RemovalRecord {
        source: RemovalSource::DenialOnly {
            install_id: "copied-id".into(),
            scope,
        },
        flow_id: "paused-keys".into(),
        install_id: "copied-id".into(),
        disposition: RemovalDisposition::DenialOnly,
        ..removal.clone()
    };
    UndoEffects::from_parts(
        RUN.into(),
        RESTORED,
        UNDONE,
        ReplacementUse::Used,
        vec![removal, copied],
        Requests::empty(UNDONE).unwrap(),
    )
    .unwrap()
}

fn seed_original(store: &Store) {
    store.write(|tx| {
        approved(tx, "keys", 1, "original-id")?;
        approved(tx, "paused-keys", 1, "copied-id")?;
        let manifest: String = tx.query_row(
            "SELECT manifest FROM installs WHERE flow_id='keys' AND version=1",
            [],
            |r| r.get(0),
        )?;
        run(tx, "keys", 1_000, &manifest, "{}", true);
        let origin = if crate::restore_at_rest::is_restored(tx)? {
            "restored"
        } else {
            "pristine"
        };
        tx.execute(
            "INSERT INTO local_install_ids(install_id,origin) VALUES ('original-id',?1),('copied-id',?1)",
            [origin],
        )?;
        tx.execute_batch(
            "UPDATE flows SET state='disabled',disabled_by='operator',disabled_at=1,disabled_reason='paused'
                WHERE flow_id='paused-keys';
             INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at,generation)
                 VALUES ('keys',1,'{\"interval\":\"1m\"}','active',1000,61000,1000,1);
             INSERT INTO schedule_fires(flow_id,trigger_id,version,due_ms,payload,planned_at,generation)
                 VALUES ('keys','due-in-window',1,61000,'{}',61000,1),('keys','future',1,121000,'{}',61000,1);",
        )?;
        Ok(())
    }).unwrap();
}

fn unrelated_rows(store: &Store) -> Vec<(String, Vec<Vec<Value>>)> {
    dump_entire_store(store)
        .into_iter()
        .filter(|(table, _)| {
            !matches!(
                table.as_str(),
                "cortexkit_fence"
                    | "undo_exchanges"
                    | "undo_denials"
                    | "undo_denied_runs"
                    | "undo_transfer_authority"
                    | "undo_schedule_skips"
                    | "schedules"
                    | "schedule_fires"
                    | "outbox"
                    | "sqlite_sequence"
            )
        })
        .collect()
}

fn assert_applied(store: &Store, inputs: ApplyInputs<'_>) {
    store.read(|conn| {
        assert!(conn.query_row(
            "SELECT run_id=?2 AND restored_at_ms=?3 AND undone_at_ms=?4 AND effects_digest=?5
             FROM undo_exchanges WHERE exchange_id=?1",
            params![inputs.exchange_id, RUN, RESTORED, UNDONE, inputs.effects_digest.as_slice()],
            |r| r.get::<_, bool>(0),
        )?);
        assert!(denial::is_denied(conn, "original-id", 1)?);
        assert!(!denial::is_denied(conn, "original-id", 2)?);
        assert!(denial::is_denied(conn, "copied-id", 1)?);
        assert!(denial::is_run_denied(conn, "keys")?);
        assert!(conn.query_row(
            "SELECT position=0 AND install_id='original-id' AND scope_version=1 AND seq<>500
             FROM undo_transfer_authority WHERE exchange_id=?1",
            [inputs.exchange_id],
            |r| r.get::<_, bool>(0),
        )?);
        assert!(conn.query_row(
            "SELECT next_due_ms=121000 AND updated_at=?1 FROM schedules WHERE flow_id='keys'",
            [UNDONE],
            |r| r.get::<_, bool>(0),
        )?);
        assert!(conn.query_row(
            "SELECT (SELECT count(*) FROM schedule_fires WHERE flow_id='keys')=1
             AND EXISTS (SELECT 1 FROM schedule_fires WHERE trigger_id='future')
             AND EXISTS (SELECT 1 FROM undo_schedule_skips WHERE exchange_id=?1 AND flow_id='keys')",
            [inputs.exchange_id],
            |r| r.get::<_, bool>(0),
        )?);
        Ok(())
    }).unwrap();
}

#[test]
fn commits_once_preserves_unrelated_rows_and_replays_after_restart() {
    let mut f = Fixture::new("combined-apply");
    let store = f.store();
    seed_original(store);
    let before = unrelated_rows(store);
    let value = used();
    let inputs = handoff(&value);
    let bytes = value.canonical_json();
    let writes = store.write_transactions_for_test();
    assert_eq!(apply(store, inputs, &value).unwrap(), ApplyOutcome::Applied);
    assert_eq!(store.write_transactions_for_test(), writes + 1);
    assert_applied(store, inputs);
    assert_eq!(unrelated_rows(store), before);

    drop(f.take_reopened());
    let store = Arc::new(open(f.root()).unwrap());
    assert_applied(&store, inputs);
    assert_eq!(unrelated_rows(&store), before);
    let vault = Arc::new(Vault::default());
    vault.expect(
        json!({"flow_install_id":"original-id","flow_version":1}),
        Ok(json!({"status":"revoked","grants":0})),
    );
    let rt = runtime(store, vault.clone(), Clock::manual(UNDONE));
    rt.drain_secret_revocations().unwrap();
    vault.assert_done();
    let store = rt.store();
    let after_work = dump_entire_store(store);
    let replay: UndoEffects = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        apply(store, inputs, &replay).unwrap(),
        ApplyOutcome::AlreadyApplied
    );
    assert_eq!(dump_entire_store(store), after_work);
    rt.drain_secret_revocations().unwrap();
}

#[test]
fn refuses_changed_first_handoff_and_conflicting_receipt_keys() {
    let f = Fixture::new("apply-conflicts");
    let store = f.store();
    seed_original(store);
    let value = used();
    let inputs = handoff(&value);
    let mut wire = serde_json::to_value(&value).unwrap();
    wire["removals"][0]["install_id"] = json!("changed-id");
    let changed: UndoEffects = serde_json::from_value(wire).unwrap();
    let before = dump_entire_store(store);
    let writes = store.write_transactions_for_test();
    for mismatched in [
        ApplyInputs {
            exchange_id: "",
            ..inputs
        },
        ApplyInputs {
            run_id: "wrong",
            ..inputs
        },
        ApplyInputs {
            restored_at_ms: RESTORED + 1,
            ..inputs
        },
        ApplyInputs {
            undone_at_ms: UNDONE + 1,
            ..inputs
        },
    ] {
        assert!(matches!(
            apply(store, mismatched, &value),
            Err(CoreError::Invalid(_))
        ));
    }
    assert!(matches!(
        apply(store, inputs, &changed),
        Err(CoreError::Invalid(reason)) if reason.contains("digest")
    ));
    assert_eq!(store.write_transactions_for_test(), writes);
    assert_eq!(dump_entire_store(store), before);

    assert_eq!(apply(store, inputs, &value).unwrap(), ApplyOutcome::Applied);
    let after_apply = dump_entire_store(store);
    assert!(matches!(
        apply(store, handoff(&changed), &changed),
        Err(CoreError::Invalid(reason)) if reason.contains("exchange id was already applied")
    ));
    assert!(matches!(
        apply(store, ApplyInputs { exchange_id: "new-id", ..inputs }, &value),
        Err(CoreError::Invalid(reason)) if reason.contains("different exchange id")
    ));
    assert_eq!(dump_entire_store(store), after_apply);
}

#[test]
fn rolls_back_receipt_permissions_and_timers_when_last_delete_fails() {
    let mut f = Fixture::new("apply-rollback");
    let store = release(&mut f);
    seed_original(&store);
    store.write(|tx| {
        tx.execute_batch(
            "CREATE TRIGGER stop_undo BEFORE DELETE ON schedule_fires
             WHEN OLD.trigger_id='due-in-window'
               AND EXISTS(SELECT 1 FROM undo_exchanges WHERE exchange_id='exchange')
               AND (SELECT count(*) FROM undo_denials WHERE exchange_id='exchange')=2
               AND EXISTS(SELECT 1 FROM undo_denied_runs WHERE exchange_id='exchange' AND run_id='keys')
               AND EXISTS(SELECT 1 FROM undo_transfer_authority WHERE exchange_id='exchange')
               AND (SELECT record_count FROM undo_tracking)=2
               AND (SELECT used FROM undo_use)=1
               AND EXISTS(SELECT 1 FROM undo_schedule_skips WHERE exchange_id='exchange' AND flow_id='keys')
               AND (SELECT next_due_ms FROM schedules WHERE flow_id='keys')=121000
             BEGIN SELECT RAISE(ABORT, 'late Undo fault'); END;",
        )?;
        Ok(())
    }).unwrap();
    let before = dump_entire_store(&store);
    let value = used();
    let inputs = handoff(&value);
    let err = apply(&store, inputs, &value).unwrap_err();
    assert!(err.to_string().contains("late Undo fault"), "{err}");
    assert_eq!(dump_entire_store(&store), before);

    store
        .write(|tx| Ok(tx.execute_batch("DROP TRIGGER stop_undo")?))
        .unwrap();
    assert_eq!(
        apply(&store, inputs, &value).unwrap(),
        ApplyOutcome::Applied
    );
    assert_applied(&store, inputs);
    let captured = store
        .read(|conn| capture(conn, INPUTS.run_id, INPUTS.restored_at_ms, UNDONE))
        .unwrap();
    assert_eq!(captured.effects.replacement_use(), ReplacementUse::Used);
    assert_eq!(captured.effects.removals().len(), 2);
}

#[test]
fn first_start_requires_an_intact_transfer_for_every_new_outbox_row() {
    for damage in [
        "UPDATE outbox SET body='{}'",
        "UPDATE outbox SET kind='run.removed'",
        "DELETE FROM undo_transfer_authority",
        "UPDATE undo_tracking SET run_id='different-restore'",
        "DELETE FROM outbox",
    ] {
        let mut f = Fixture::new("apply-before-first-start");
        prepare(f.store(), INPUTS).unwrap();
        let value = used();
        apply(f.store(), handoff(&value), &value).unwrap();
        f.store()
            .write(|tx| {
                assert_eq!(tx.execute(damage, [])?, 1);
                Ok(())
            })
            .unwrap();
        drop(f.take_reopened());
        assert!(
            matches!(open(f.root()), Err(CoreError::Corrupt(_))),
            "{damage}"
        );
    }
}

#[test]
fn never_started_leaves_scheduler_and_every_other_table_untouched() {
    let f = Fixture::new("apply-never-started");
    let store = f.store();
    seed_original(store);
    let before = dump_entire_store(store);
    let value = UndoEffects::never_started(RUN, RESTORED, UNDONE).unwrap();
    let inputs = ApplyInputs {
        effects_digest: value.digest,
        ..handoff(&value.effects)
    };
    assert_eq!(
        apply(store, inputs, &value.effects).unwrap(),
        ApplyOutcome::Applied
    );
    let mut after = dump_entire_store(store);
    let (_, rows) = after
        .iter_mut()
        .find(|(table, _)| table == "undo_exchanges")
        .unwrap();
    assert_eq!(rows.len(), 1);
    rows.clear();
    assert_eq!(after, before);
}

#[test]
fn next_restore_quarantines_transferred_job_and_keeps_receipt_denials_and_skip() {
    let mut f = Fixture::new("apply-then-prepare");
    let store = f.store();
    seed_original(store);
    let value = used();
    let inputs = handoff(&value);
    assert_eq!(apply(store, inputs, &value).unwrap(), ApplyOutcome::Applied);
    let next = Inputs {
        run_id: "next-restore",
        this_computer: true,
        restored_at_ms: UNDONE + 1,
        read_at_ms: UNDONE + 2,
    };
    prepare(store, next).unwrap();
    drop(f.take_reopened());
    let held = open(f.root()).unwrap();
    held.set_clock(Clock::manual(next.read_at_ms));
    let snapshot = review::read_store(&held).unwrap().unwrap();
    let findings = review::cleared(&snapshot);
    let review::Join::Review(review) = snapshot.join(&findings).unwrap() else {
        panic!("the enabled flow requires restore review");
    };
    assert!(matches!(
        finish(
            &held,
            next.run_id,
            FinishDecision::Reviewed {
                review_id: review.review_id(),
                choice: ReleaseChoice::KeepAllOff,
                findings: &findings,
            },
        )
        .unwrap(),
        FinishOutcome::Recorded { receipt: Some(_) }
    ));
    drop(held);
    let store = open(f.root()).unwrap();
    let vault = Arc::new(Vault::default());
    let rt = runtime(Arc::new(store), vault.clone(), Clock::manual(UNDONE + 3));
    rt.drain_secret_revocations().unwrap();
    vault.assert_done();
    let store = rt.store();
    store
        .read(|conn| {
            assert!(denial::is_denied(conn, "original-id", 1)?);
            assert!(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM undo_exchanges WHERE exchange_id=?1)
                 AND EXISTS(SELECT 1 FROM undo_schedule_skips WHERE exchange_id=?1)
                 AND NOT EXISTS(SELECT 1 FROM undo_transfer_authority)
                 AND (SELECT count(*) FROM outbox WHERE kind='secret.revoke_flow_grants'
                      AND failure_code='restore_source_only')=1",
                [EXCHANGE],
                |r| r.get::<_, bool>(0),
            )?);
            let captured = capture(conn, next.run_id, next.restored_at_ms, UNDONE + 3)?;
            assert_eq!(captured.effects.replacement_use(), ReplacementUse::Unused);
            assert!(captured.effects.removals().is_empty());
            Ok(())
        })
        .unwrap();
    let before_retry = dump_entire_store(store);
    assert_eq!(
        apply(store, inputs, &value).unwrap(),
        ApplyOutcome::AlreadyApplied
    );
    assert_eq!(dump_entire_store(store), before_retry);
}
