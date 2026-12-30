use std::num::NonZeroU32;

use rusqlite::{Connection, OpenFlags, Transaction, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::tracking::{self, Removal, transfer};
use super::transaction::validate_handoff;
use super::{
    ApplyInputs, CapturedUndoEffects, RemovalDisposition, RemovalScope, RemovalSource,
    ReplacementUse, UndoEffects, capture, use_mark,
};
use crate::clock::Clock;
use crate::restore_at_rest::interrupted::tests::Fixture;
use crate::restore_at_rest::{
    FinishDecision, FinishOutcome, Inputs, finish, prepare, programs_tests,
};
use crate::{CoreError, Result, Store};

const INPUTS: Inputs<'static> = Inputs {
    run_id: "undo-capture",
    this_computer: true,
    restored_at_ms: 10_000,
    read_at_ms: 11_000,
};
const NOW: i64 = 20_000;
const KIND: &str = "secret.revoke_flow_grants";

fn staged() -> Fixture {
    let f = Fixture::new("capture-donor");
    prepare(f.store(), INPUTS).unwrap();
    f
}

fn read_only(f: &Fixture) -> Connection {
    Connection::open_with_flags(f.root().join("core.db"), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

fn read(f: &Fixture) -> Result<CapturedUndoEffects> {
    capture(&read_only(f), INPUTS.run_id, INPUTS.restored_at_ms, NOW)
}

fn removal() -> Removal<'static> {
    let version = NonZeroU32::new(4).unwrap();
    Removal {
        flow: "removed-flow",
        install_id: "removed-install",
        version,
        scope: RemovalScope::OneVersion { version },
        catalog: false,
        retirement: true,
    }
}

fn outbox(tx: &Transaction<'_>, body: &Value) -> Result<i64> {
    Ok(tx.query_row(
        "INSERT INTO outbox(at,kind,flow_id,body) VALUES(?1,?2,?3,?4) RETURNING seq",
        params![NOW, KIND, removal().flow, body.to_string()],
        |r| r.get(0),
    )?)
}

fn queue(store: &Store) -> i64 {
    store
        .write(|tx| {
            let removal = removal();
            let seq = outbox(tx, &removal.body())?;
            tracking::record_job(tx, &tracking::binding(tx)?.unwrap(), seq, &removal)?;
            Ok(seq)
        })
        .unwrap()
}

fn settle(store: &Store, seq: i64, success: bool) {
    store
        .write(|tx| {
            let removal = removal();
            let binding = tracking::binding(tx)?.unwrap();
            let checked = tracking::check_job(tx, &binding, seq, removal.flow, &removal.body())?
                .expect("checked local removal");
            assert!(tracking::settle_job(
                tx,
                &binding,
                seq,
                &checked.digest,
                success
            )?);
            if success {
                tx.execute(
                    "UPDATE outbox SET delivered_at=?2 WHERE seq=?1",
                    params![seq, NOW],
                )?;
            } else {
                tx.execute(
                    "UPDATE outbox SET failed_at=?2,failure_code='not_found' WHERE seq=?1",
                    params![seq, NOW],
                )?;
            }
            Ok(())
        })
        .unwrap();
}

fn history_sweep(store: &Store) {
    let now = NOW + 100 * 24 * 60 * 60 * 1_000;
    let cutoff = now - 30 * 24 * 60 * 60 * 1_000;
    crate::codemode::retention::sweep(store, now).unwrap();
    crate::run_retention::prune(store, now, now - cutoff).unwrap();
    while crate::run_retention::prune_history(store, cutoff, cutoff, |_| vec![]).unwrap() {}
}

fn permission_error(f: &Fixture, reason: &str) {
    let conn = read_only(f);
    let error = capture(&conn, INPUTS.run_id, INPUTS.restored_at_ms, NOW).unwrap_err();
    assert!(
        matches!(error, CoreError::Corrupt(ref error)
        if error.starts_with("Undo permission evidence:") && error.contains(reason)),
        "{error}"
    );
    assert!(conn.is_autocommit());
    assert_eq!(conn.total_changes(), 0);
}

fn sql(store: &Store, sql: &str) {
    store.write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
}

#[test]
fn pristine_store_with_matching_undo_evidence_is_a_binding_error() {
    let f = Fixture::new("pristine-undo-evidence");
    f.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO undo_tracking(singleton,run_id,restored_at_ms,record_count)
                 VALUES(1,?1,?2,0)",
                params![INPUTS.run_id, INPUTS.restored_at_ms],
            )?;
            use_mark::prepare_in_tx(tx, INPUTS.run_id, INPUTS.restored_at_ms)
        })
        .unwrap();
    assert!(matches!(
        read(&f).unwrap_err(),
        CoreError::Invalid(reason) if reason.contains("no restore binding")
    ));
}

#[test]
fn empty_header_survives_full_history_retention_and_donor_jobs_are_ignored() {
    let f = Fixture::new("capture-donor-history");
    f.store()
        .write(|tx| {
            let seq = outbox(tx, &removal().body())?;
            let delivered = outbox(tx, &removal().body())?;
            tx.execute(
                "UPDATE outbox SET delivered_at=?2 WHERE seq=?1",
                params![delivered, NOW],
            )?;
            assert!(delivered > seq);
            Ok(())
        })
        .unwrap();
    prepare(f.store(), INPUTS).unwrap();
    history_sweep(f.store());
    assert_eq!(
        f.store()
            .read(|c| Ok(c.query_row(
                "SELECT failure_code FROM outbox WHERE kind=?1",
                [KIND],
                |r| r.get::<_, String>(0),
            )?))
            .unwrap(),
        "restore_source_only"
    );
    let captured = read(&f).unwrap();
    assert_eq!(
        captured,
        super::UndoEffects::never_started(INPUTS.run_id, INPUTS.restored_at_ms, NOW).unwrap()
    );
}

#[test]
fn undo_requests_capture_unused_replacement_and_use_the_undo_cutoff() {
    use crate::exchanged_requests::{Identity, insert};

    let f = staged();
    let accepted = Identity::FlowCall {
        carrier: "test:carrier",
        call_key: "from-backup",
    };
    let unexpired = Identity::FlowCall {
        carrier: "test:carrier",
        call_key: "first-exchange",
    };
    let expired = Identity::FlowCall {
        carrier: "test:carrier",
        call_key: "expired-since-place",
    };
    let carried_event = Identity::Event {
        trigger_key: "7:example\0event:already-carried",
    };
    f.store().write(|tx| {
        tx.execute(
            "INSERT INTO flow_tool_calls(carrier,call_key,agent) VALUES('test:carrier','from-backup','fixture')",
            [],
        )?;
        insert(tx, unexpired.kind(), unexpired.digest(), NOW + 1)?;
        insert(tx, expired.kind(), expired.digest(), NOW)?;
        insert(tx, carried_event.kind(), carried_event.digest(), NOW + 1)?;
        tx.execute(
            "INSERT INTO trigger_inbox(flow_id,trigger_id,attempt,run_id,admitted_at)
             VALUES('example','event:history',0,'fixture-run',?1)",
            [NOW],
        )?;
        Ok(())
    }).unwrap();

    let captured = read(&f).unwrap();
    assert_eq!(captured.effects.replacement_use(), ReplacementUse::Unused);
    let mut expected = [accepted.digest(), unexpired.digest()];
    expected.sort_unstable();
    let expected = expected
        .iter()
        .map(|digest| crate::ids::hex(digest))
        .collect::<String>();
    assert_eq!(
        serde_json::to_value(&captured.effects).unwrap()["requests"],
        json!({"expires_at": NOW + 2_592_000_000_i64, "flow_call": expected,
            "program_call": "", "program_run": "", "event": crate::ids::hex(&carried_event.digest())})
    );
}

#[test]
fn undo_events_capture_only_event_history_at_or_after_place() {
    use crate::admission::trigger_key;
    use crate::exchanged_requests::{self, Identity};

    let f = staged();
    let at = INPUTS.restored_at_ms;
    let flow = "雪:\0event:inside-flow-id";
    let inbox = [
        ("event:inbox", at),
        ("event:old-inbox", at - 1),
        ("schedule:fire", at),
    ];
    let tombstones = [
        ("event:tombstone", at),
        ("event:old-tombstone", at - 1),
        ("created:1", at),
        ("manual:one", at),
    ];
    f.store()
        .write(|tx| {
            for (trigger, admitted_at) in inbox {
                tx.execute(
                    "INSERT INTO trigger_inbox VALUES (?1,?2,1,?2,?3)",
                    params![flow, trigger, admitted_at],
                )?;
            }
            for (trigger, pruned_at) in tombstones {
                tx.execute(
                    "INSERT INTO tombstones VALUES ('trigger',?1,?2,?3)",
                    params![trigger_key(flow, trigger), trigger, pruned_at],
                )?;
            }
            tx.execute(
                "INSERT INTO tombstones VALUES ('idempotency_key',?1,'not-a-trigger',?2)",
                params![trigger_key(flow, "event:not-a-trigger"), at],
            )?;
            crate::restore_at_rest::undo::mark_used_in_tx(tx)
        })
        .unwrap();
    assert!(
        exchanged_requests::capture(&read_only(&f), 79, at, None)
            .unwrap()
            .is_empty()
    );

    let mut expected = ["event:inbox", "event:tombstone"].map(|trigger| {
        Identity::Event {
            trigger_key: &trigger_key(flow, trigger),
        }
        .digest()
    });
    expected.sort_unstable();
    let expected = expected
        .iter()
        .map(|digest| crate::ids::hex(digest))
        .collect::<String>();
    let captured = read(&f).unwrap();
    assert_eq!(captured.effects.replacement_use(), ReplacementUse::Used);
    assert_eq!(
        serde_json::to_value(&captured.effects).unwrap()["requests"]["event"],
        expected
    );
}

#[test]
fn outstanding_job_is_waiting_with_exact_scope() {
    let f = staged();
    let seq = queue(f.store());
    let captured = read(&f).unwrap();
    let [record] = captured.effects.removals() else {
        panic!("expected one removal")
    };
    assert_eq!(record.source, RemovalSource::LocalJob { seq });
    assert_eq!(record.disposition, RemovalDisposition::Waiting);
    assert_eq!(
        record.scope,
        RemovalScope::OneVersion {
            version: NonZeroU32::new(4).unwrap()
        }
    );
    assert_eq!(record.install_id, "removed-install");
    assert_eq!(captured.digest, captured.effects.digest());
}

#[test]
fn pending_job_with_source_only_failure_code_is_a_permission_evidence_error() {
    let f = staged();
    queue(f.store());
    sql(
        f.store(),
        "UPDATE outbox SET failure_code='restore_source_only' WHERE kind='secret.revoke_flow_grants'",
    );
    permission_error(&f, "source-only failure code");
}

#[test]
fn outstanding_catalog_job_from_central_enqueue_is_waiting() {
    let f = staged();
    f.store()
        .write(|tx| {
            let id = crate::cards::mint_install_id(tx)?;
            crate::secret_revocation::enqueue_catalog_attempt(tx, "catalog", &id, 1, NOW, false)
        })
        .unwrap();
    let effects = read(&f).unwrap().effects;
    let [record] = effects.removals() else {
        panic!("expected one removal")
    };
    assert_eq!(record.flow_id, "catalog");
    assert_eq!(record.scope, RemovalScope::AllVersions {});
    assert_eq!(record.disposition, RemovalDisposition::Waiting);
    assert!(record.catalog);
}

#[test]
fn waiting_record_without_its_job_is_unknown_without_rewriting_the_record() {
    let f = staged();
    queue(f.store());
    sql(
        f.store(),
        "DELETE FROM outbox WHERE kind='secret.revoke_flow_grants'",
    );
    assert_eq!(
        read(&f).unwrap().effects.removals()[0].disposition,
        RemovalDisposition::Unknown
    );
    let persisted = f
        .store()
        .read(|conn| {
            Ok(
                conn.query_row("SELECT disposition FROM undo_removals", [], |r| {
                    r.get::<_, String>(0)
                })?,
            )
        })
        .unwrap();
    assert_eq!(persisted, "waiting");
}

#[test]
fn confirmed_local_record_survives_delivery_retention() {
    let f = staged();
    let seq = queue(f.store());
    settle(f.store(), seq, true);
    history_sweep(f.store());
    assert!(
        !f.store()
            .read(|c| Ok(c.query_row(
                "SELECT EXISTS(SELECT 1 FROM outbox WHERE seq=?1)",
                [seq],
                |r| r.get::<_, bool>(0),
            )?))
            .unwrap()
    );
    assert_eq!(
        read(&f).unwrap().effects.removals()[0].disposition,
        RemovalDisposition::Confirmed
    );
}

#[test]
fn first_apply_refuses_decodable_edits_against_captured_digest() {
    let f = staged();
    let seq = queue(f.store());
    settle(f.store(), seq, true);
    f.store().write(use_mark::mark_used_in_tx).unwrap();
    let captured = read(&f).unwrap();
    assert_eq!(captured.effects.replacement_use(), ReplacementUse::Used);
    assert_eq!(captured.effects.removals().len(), 1);
    assert_eq!(
        captured.effects.removals()[0].disposition,
        RemovalDisposition::Confirmed
    );
    assert_eq!(captured.effects.removals()[0].scope, removal().scope);
    let inputs = ApplyInputs {
        exchange_id: "first-apply",
        run_id: INPUTS.run_id,
        restored_at_ms: INPUTS.restored_at_ms,
        undone_at_ms: NOW,
        effects_digest: captured.digest,
    };
    let encoded = captured.effects.canonical_json();
    let exact: UndoEffects = serde_json::from_slice(&encoded).unwrap();
    validate_handoff(inputs, &exact).unwrap();

    let original: Value = serde_json::from_slice(&encoded).unwrap();
    let mut removed = original.clone();
    removed["removals"] = json!([]);
    let mut widened = original.clone();
    widened["removals"][0]["scope"] = json!({"kind": "all_versions"});
    let mut unused = original;
    unused["replacement_use"] = json!("unused");
    for (edit, encoded) in [
        ("removed", removed),
        ("widened", widened),
        ("unused", unused),
    ] {
        let changed: UndoEffects = serde_json::from_value(encoded).unwrap();
        let result = validate_handoff(inputs, &changed);
        assert!(
            matches!(result, Err(CoreError::Invalid(ref reason)) if reason.contains("digest does not match")),
            "{edit}: {result:?}"
        );
    }
}

#[test]
fn definite_failure_stays_failed_without_outbox_history() {
    let f = staged();
    let seq = queue(f.store());
    settle(f.store(), seq, false);
    sql(
        f.store(),
        "DELETE FROM outbox WHERE kind='secret.revoke_flow_grants'",
    );
    assert_eq!(
        read(&f).unwrap().effects.removals()[0].disposition,
        RemovalDisposition::DefiniteFailure
    );
}

#[test]
fn jobless_transferred_records_keep_their_dispositions_and_numeric_source_order() {
    let f = staged();
    f.store().write(|tx| {
        for (position, disposition) in [(12, "confirmed"), (2, "definite_failure")] {
            let removal = removal();
            let source = RemovalSource::Transferred { exchange_id: "incoming".into(), position };
            let mut digest = Sha256::new();
            digest.update(b"basal undo removal v1\0");
            digest.update(serde_json::to_vec(&(INPUTS.run_id, INPUTS.restored_at_ms, source, &removal, disposition)).unwrap());
            let digest: [u8; 32] = digest.finalize().into();
            tx.execute(
                "INSERT INTO undo_removals(exchange_id,position,flow_id,install_id,scope,scope_version,version,catalog,retirement,disposition,digest)
                 VALUES('incoming',?1,?2,?3,'one_version',4,4,0,1,?4,?5)",
                params![i64::try_from(position).unwrap(), removal.flow, removal.install_id, disposition, digest.as_slice()],
            )?;
        }
        tx.execute("UPDATE undo_tracking SET record_count=2", [])?;
        Ok(())
    }).unwrap();
    let captured = read(&f).unwrap();
    let [failed, confirmed] = captured.effects.removals() else {
        panic!("expected two records")
    };
    assert_eq!(
        failed.source,
        RemovalSource::Transferred {
            exchange_id: "incoming".into(),
            position: 2
        }
    );
    assert_eq!(failed.disposition, RemovalDisposition::DefiniteFailure);
    assert_eq!(
        confirmed.source,
        RemovalSource::Transferred {
            exchange_id: "incoming".into(),
            position: 12
        }
    );
    assert_eq!(confirmed.disposition, RemovalDisposition::Confirmed);
}

#[test]
fn unreadable_ordinary_outbox_text_uses_independent_waiting_record() {
    let f = staged();
    queue(f.store());
    sql(
        f.store(),
        "UPDATE outbox SET body='{' WHERE kind='secret.revoke_flow_grants'",
    );
    assert_eq!(
        read(&f).unwrap().effects.removals()[0].disposition,
        RemovalDisposition::Waiting
    );
}

#[test]
fn outstanding_job_without_a_record_is_an_error_even_when_count_matches() {
    let f = staged();
    f.store().write(|tx| outbox(tx, &removal().body())).unwrap();
    permission_error(&f, "has no record");
}

#[test]
fn decodable_job_with_missing_zero_other_or_duplicate_selector_is_an_error() {
    for edit in [
        "json_remove(body,'$.request.flow_version')",
        "json_set(body,'$.request.flow_version',0)",
        "json_set(body,'$.request.flow_version',5)",
        "replace(body,'\"flow_version\":4','\"flow_version\":5,\"flow_version\":4')",
        "json_remove(body,'$.version')",
        "json_set(body,'$.request.flow_install_id','other-install')",
    ] {
        let f = staged();
        queue(f.store());
        sql(
            f.store(),
            &format!("UPDATE outbox SET body={edit} WHERE kind='{KIND}'"),
        );
        permission_error(&f, "disagrees");
    }
}

#[test]
fn tracked_removal_with_missing_zero_or_mismatched_selector_is_an_error() {
    let f = staged();
    queue(f.store());
    for selector in ["NULL", "0", "5"] {
        sql(
            f.store(),
            &format!(
                "PRAGMA ignore_check_constraints=ON;
                 UPDATE undo_removals SET scope_version={selector};
                 PRAGMA ignore_check_constraints=OFF;"
            ),
        );
        permission_error(&f, "invalid removal fields");
    }
}

#[test]
fn pending_job_with_conflicting_confirmed_disposition_is_an_error() {
    let f = staged();
    let seq = queue(f.store());
    settle(f.store(), seq, true);
    sql(
        f.store(),
        "UPDATE outbox SET delivered_at=NULL WHERE kind='secret.revoke_flow_grants'",
    );
    permission_error(&f, "outstanding removal job disagrees with its record");
}

#[test]
fn outstanding_job_with_other_flow_is_an_error() {
    let f = staged();
    queue(f.store());
    sql(
        f.store(),
        "UPDATE outbox SET flow_id='different' WHERE kind='secret.revoke_flow_grants'",
    );
    permission_error(&f, "disagrees");
}

#[test]
fn unclassified_record_is_an_error_without_a_job() {
    let f = staged();
    f.store()
        .write(|tx| {
            tracking::record_unproven_removal(
                tx,
                &tracking::binding(tx)?.unwrap(),
                &removal(),
                tracking::CopiedSource::Ordinary,
            )
        })
        .unwrap();
    permission_error(&f, "unclassified removal");
}

#[test]
fn missing_header_is_an_error_even_without_jobs() {
    let f = staged();
    sql(f.store(), "DELETE FROM undo_tracking");
    permission_error(&f, "missing tracking header");
}

#[test]
fn header_for_other_run_or_time_is_an_error_even_without_jobs() {
    for edit in ["run_id='other-run'", "restored_at_ms=restored_at_ms+1"] {
        let f = staged();
        sql(f.store(), &format!("UPDATE undo_tracking SET {edit}"));
        permission_error(&f, "tracking header has the wrong binding");
    }
}

#[test]
fn wrong_header_count_is_an_error_even_without_jobs() {
    let f = staged();
    sql(f.store(), "UPDATE undo_tracking SET record_count=1");
    permission_error(&f, "tracking count");
}

#[test]
fn deleted_confirmed_record_is_an_error_after_history_retention() {
    let f = staged();
    let seq = queue(f.store());
    settle(f.store(), seq, true);
    history_sweep(f.store());
    sql(f.store(), "DELETE FROM undo_removals");
    permission_error(&f, "tracking count");
}

#[test]
fn changed_confirmed_record_is_an_error_after_history_retention() {
    let f = staged();
    let seq = queue(f.store());
    settle(f.store(), seq, true);
    history_sweep(f.store());
    sql(
        f.store(),
        "UPDATE undo_removals SET disposition='definite_failure'",
    );
    permission_error(&f, "removal digest");
}

fn transfer_job(store: &Store) -> i64 {
    store.write(|tx| {
        let removal = removal();
        let seq = outbox(tx, &transfer::envelope("incoming", 8, &removal))?;
        tx.execute_batch(
            "INSERT INTO undo_exchanges VALUES('incoming','other-restore',10,20,zeroblob(32));
             INSERT INTO undo_denials VALUES('incoming',8,'removed-flow','removed-install','one_version',4);",
        )?;
        let digest = transfer::authority_digest(seq, "incoming", 8, &removal);
        tx.execute(
            "INSERT INTO undo_transfer_authority VALUES(?1,'incoming',8,?2,?3,'one_version',4,4,0,1,?4)",
            params![seq, removal.flow, removal.install_id, digest.as_slice()],
        )?;
        tracking::record_job(tx, &tracking::binding(tx)?.unwrap(), seq, &removal)?;
        Ok(seq)
    }).unwrap()
}

#[test]
fn transferred_pending_job_uses_its_local_sequence_and_matching_authority() {
    let f = staged();
    let seq = transfer_job(f.store());
    let envelope = transfer::envelope("incoming", 8, &removal());
    assert_eq!(
        envelope,
        json!({"undo_transfer":{"exchange_id":"incoming","position":8,"removal":{
            "request":{"flow_install_id":"removed-install","flow_version":4},"version":4,"retirement":true
        }}})
    );
    let effects = read(&f).unwrap().effects;
    let [record] = effects.removals() else {
        panic!("expected one removal")
    };
    assert_eq!(record.source, RemovalSource::LocalJob { seq });
    assert_eq!(record.disposition, RemovalDisposition::Waiting);
    assert_eq!(record.install_id, "removed-install");
    assert_eq!(record.scope, removal().scope);
}

#[test]
fn transferred_envelope_without_authority_is_an_error() {
    let f = staged();
    transfer_job(f.store());
    sql(f.store(), "DELETE FROM undo_transfer_authority");
    permission_error(&f, "transfer authority");
}

#[test]
fn transferred_authority_without_envelope_is_an_error_even_with_an_exact_ordinary_body() {
    let f = staged();
    transfer_job(f.store());
    sql(
        f.store(),
        "UPDATE outbox SET body=json_extract(body,'$.undo_transfer.removal') WHERE kind='secret.revoke_flow_grants'",
    );
    permission_error(&f, "transfer authority");
}

#[test]
fn transferred_job_with_invalid_text_is_not_carried_like_an_ordinary_job() {
    let f = staged();
    transfer_job(f.store());
    sql(
        f.store(),
        "UPDATE outbox SET body='{' WHERE kind='secret.revoke_flow_grants'",
    );
    permission_error(&f, "transfer authority");
}

#[test]
fn transferred_job_with_mismatched_exchange_position_or_denial_is_an_error() {
    for edit in [
        "UPDATE outbox SET body=json_set(body,'$.undo_transfer.exchange_id','other') WHERE kind='secret.revoke_flow_grants'",
        "UPDATE outbox SET body=json_set(body,'$.undo_transfer.position',9) WHERE kind='secret.revoke_flow_grants'",
        "UPDATE undo_denials SET install_id='different'",
        "UPDATE undo_denials SET scope='all_versions',scope_version=NULL",
    ] {
        let f = staged();
        transfer_job(f.store());
        sql(f.store(), edit);
        permission_error(&f, "transfer authority");
    }
}

#[test]
fn transferred_job_with_damaged_authority_digest_is_an_error() {
    let f = staged();
    transfer_job(f.store());
    assert!(read(&f).is_ok());
    sql(
        f.store(),
        "UPDATE undo_transfer_authority SET digest=zeroblob(32)",
    );
    permission_error(&f, "transfer authority");
}

#[test]
fn transferred_job_without_waiting_record_is_an_error() {
    let f = staged();
    let seq = transfer_job(f.store());
    settle(f.store(), seq, false);
    sql(
        f.store(),
        "UPDATE outbox SET failed_at=NULL,failure_code=NULL WHERE kind='secret.revoke_flow_grants'",
    );
    permission_error(&f, "disagrees");
}

#[test]
fn missing_use_mark_is_captured_as_used() {
    let f = staged();
    sql(f.store(), "DELETE FROM undo_use");
    assert_eq!(
        read(&f).unwrap().effects.replacement_use(),
        ReplacementUse::Used
    );
}

#[test]
fn damaged_use_mark_is_captured_as_used() {
    let f = staged();
    sql(f.store(), "UPDATE undo_use SET digest=zeroblob(32)");
    assert_eq!(
        read(&f).unwrap().effects.replacement_use(),
        ReplacementUse::Used
    );
}

#[test]
fn internally_valid_use_mark_for_wrong_run_is_captured_as_used() {
    let f = staged();
    f.store()
        .write(|tx| use_mark::prepare_in_tx(tx, "wrong-run", INPUTS.restored_at_ms))
        .unwrap();
    assert_eq!(
        read(&f).unwrap().effects.replacement_use(),
        ReplacementUse::Used
    );
}

#[test]
fn wrong_run_or_held_restore_time_is_a_binding_error() {
    let f = staged();
    let conn = read_only(&f);
    for (run_id, restored_at_ms) in [
        ("wrong-run", INPUTS.restored_at_ms),
        (INPUTS.run_id, INPUTS.restored_at_ms + 1),
    ] {
        assert!(matches!(capture(&conn, run_id, restored_at_ms, NOW),
            Err(CoreError::Invalid(reason)) if reason.contains("does not match the held restore")));
    }
    assert!(conn.is_autocommit());
    assert_eq!(conn.total_changes(), 0);
}

#[test]
fn capture_accepts_matching_reverse_window_but_not_invalid_times() {
    let f = staged();
    let conn = read_only(&f);
    let before_restore = INPUTS.restored_at_ms - 1;
    let captured = capture(&conn, INPUTS.run_id, INPUTS.restored_at_ms, before_restore).unwrap();
    assert_eq!(captured.effects.undone_at_ms(), before_restore);
    for time in [-1, i64::MAX] {
        for (restored_at_ms, undone_at_ms) in [(time, NOW), (INPUTS.restored_at_ms, time)] {
            assert!(matches!(
                capture(&conn, INPUTS.run_id, restored_at_ms, undone_at_ms),
                Err(CoreError::Invalid(reason)) if reason.contains("outside the scheduler's range")
            ));
        }
    }
    assert_eq!(conn.total_changes(), 0);
}

#[test]
fn released_restore_keeps_the_capture_binding_and_use_proof() {
    let mut f = staged();
    drop(f.take_reopened());
    let store = programs_tests::open(f.root()).unwrap();
    store.set_clock(Clock::manual(INPUTS.read_at_ms));
    assert!(matches!(
        finish(&store, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { .. }
    ));
    let conn = read_only(&f);
    assert!(
        matches!(capture(&conn, "other", INPUTS.restored_at_ms, NOW),
        Err(CoreError::Invalid(reason)) if reason.contains("does not match the released restore"))
    );
    assert_eq!(
        read(&f).unwrap().effects.replacement_use(),
        ReplacementUse::Unused
    );
}

#[test]
fn missing_use_table_is_a_layout_error_not_used() {
    let f = staged();
    sql(f.store(), "DROP TABLE undo_use");
    assert!(
        matches!(read(&f), Err(CoreError::Corrupt(reason)) if reason.contains("incompatible schema 79"))
    );
}

#[test]
fn unreadable_store_returns_a_read_error_without_effects() {
    let f = staged();
    let path = f.root().join("not-a-database");
    std::fs::write(&path, b"this file has no SQLite header").unwrap();
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let error = capture(&conn, INPUTS.run_id, INPUTS.restored_at_ms, NOW)
        .err()
        .unwrap();
    assert!(error.is_storage(), "{error}");
    assert!(conn.is_autocommit());
}

#[test]
fn caller_read_transaction_keeps_one_snapshot_across_a_concurrent_write() {
    let f = staged();
    let mut conn = read_only(&f);
    let tx = conn.transaction().unwrap();
    tx.query_row("SELECT run_id FROM undo_tracking", [], |r| {
        r.get::<_, String>(0)
    })
    .unwrap();
    f.store().write(use_mark::mark_used_in_tx).unwrap();
    queue(f.store());
    let captured = capture(&tx, INPUTS.run_id, INPUTS.restored_at_ms, NOW).unwrap();
    assert_eq!(captured.effects.replacement_use(), ReplacementUse::Unused);
    assert!(captured.effects.removals().is_empty());
    tx.commit().unwrap();

    let captured = capture(&conn, INPUTS.run_id, INPUTS.restored_at_ms, NOW).unwrap();
    assert_eq!(captured.effects.replacement_use(), ReplacementUse::Used);
    assert_eq!(captured.effects.removals().len(), 1);
}
