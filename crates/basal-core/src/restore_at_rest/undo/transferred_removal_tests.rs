use std::num::NonZeroU32;

use super::{
    Clock, Fixture, INPUTS, Inputs, NOW, Result, Store, Vault, WireError, approved, assert_pending,
    finish_and_reopen, open, params, prepare, queue_version_cleanup, release, runtime,
};
use crate::restore_at_rest::{
    stopped::tests::run,
    undo::{
        RemovalDisposition::{self, Confirmed, DefiniteFailure, DenialOnly, Unknown, Waiting},
        RemovalRecord, RemovalScope, RemovalSource, ReplacementUse, Requests, UndoEffects, capture,
        denial,
        tracking::transfer,
    },
};
use rusqlite::Transaction;
use serde_json::json;
use std::sync::Arc;

fn removal(seq: i64, flow: &str, id: &str, disposition: RemovalDisposition) -> RemovalRecord {
    let version = NonZeroU32::new(1).unwrap();
    let scope = RemovalScope::OneVersion { version };
    RemovalRecord {
        source: if disposition == DenialOnly {
            RemovalSource::DenialOnly {
                install_id: id.into(),
                scope,
            }
        } else {
            RemovalSource::LocalJob { seq }
        },
        flow_id: flow.into(),
        install_id: id.into(),
        scope,
        version,
        catalog: false,
        retirement: false,
        disposition,
    }
}

fn effects(replacement_use: ReplacementUse, records: Vec<RemovalRecord>) -> UndoEffects {
    UndoEffects::from_parts(
        "outgoing".into(),
        NOW - 10,
        NOW,
        replacement_use,
        records,
        Requests::empty(NOW).unwrap(),
    )
    .unwrap()
}

fn apply(tx: &Transaction<'_>, exchange: &str, effects: &UndoEffects) -> Result<()> {
    // Supply the receipt and denials in the same writer transaction as the jobs.
    tx.execute(
        "INSERT INTO undo_exchanges VALUES (?1,?2,?3,?4,?5)",
        params![
            exchange,
            effects.run_id(),
            effects.restored_at_ms(),
            effects.undone_at_ms(),
            effects.digest().as_slice()
        ],
    )?;
    for (position, removal) in (0i64..).zip(effects.removals()) {
        denial::insert(tx, exchange, position, removal)?;
    }
    transfer::apply_in_tx(tx, exchange, effects)
}

fn transferred_seq(store: &Store, position: i64) -> i64 {
    store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT seq FROM undo_transfer_authority WHERE position=?1",
                [position],
                |r| r.get(0),
            )?)
        })
        .unwrap()
}

fn outgoing(store: &Store, inputs: Inputs<'_>, undone_at: i64) -> Result<UndoEffects> {
    store.read(|conn| Ok(capture(conn, inputs.run_id, inputs.restored_at_ms, undone_at)?.effects))
}

#[test]
fn transferred_removals_queue_only_owed_work_with_new_local_sequences() {
    let mut f = Fixture::new("transferred-dispositions");
    let (own, own_seq) = queue_version_cleanup(f.store(), "same-as-denial");
    let mut all = removal(own_seq + 1, "absent", "outgoing-all", Unknown);
    all.scope = RemovalScope::AllVersions {};
    all.catalog = true;
    let value = effects(
        ReplacementUse::Used,
        vec![
            removal(own_seq, "same-as-denial", "outgoing-one", Waiting),
            all,
            removal(own_seq + 2, "absent", "already-confirmed", Confirmed),
            removal(own_seq + 3, "absent", "already-failed", DefiniteFailure),
            removal(0, "same-as-denial", &own, DenialOnly),
        ],
    );
    f.store().write(|tx| apply(tx, "incoming", &value)).unwrap();
    let one_seq = transferred_seq(f.store(), 0);
    let all_seq = transferred_seq(f.store(), 1);
    assert!(all_seq > one_seq && one_seq > own_seq);
    f.store().read(|conn| {
        let counts: (i64, i64, i64, i64) = conn.query_row(
            "SELECT (SELECT count(*) FROM undo_denials),
               (SELECT count(*) FROM undo_transfer_authority),
               (SELECT count(*) FROM local_install_ids WHERE install_id IN ('outgoing-all','outgoing-one')),
               (SELECT count(*) FROM outbox WHERE kind='secret.revoke_flow_grants')",
            [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        assert_eq!(counts, (5, 2, 0, 3));
        assert!(denial::is_denied(conn, "outgoing-one", 1)?);
        assert!(!denial::is_denied(conn, "outgoing-one", 2)?);
        assert!(denial::is_denied(conn, "outgoing-all", 2)?);
        Ok(())
    }).unwrap();

    drop(f.take_reopened());
    let vault = Arc::new(Vault::default());
    vault.expect(
        json!({"flow_install_id":own,"flow_version":1}),
        Ok(json!({"status":"revoked","grants":0})),
    );
    vault.expect(
        json!({"flow_install_id":"outgoing-one","flow_version":1}),
        Ok(json!({"status":"revoked","grants":0})),
    );
    vault.expect(
        json!({"flow_install_id":"outgoing-all"}),
        Err(WireError::Refused {
            code: "not_found".into(),
            message: "test refusal".into(),
        }),
    );
    let clock = Clock::manual(NOW);
    let rt = runtime(
        Arc::new(open(f.root()).unwrap()),
        vault.clone(),
        clock.clone(),
    );
    rt.drain_secret_revocations().unwrap();
    vault.assert_done();
    rt.store().read(|conn| {
        assert!(conn.query_row("SELECT count(*)=2 FROM outbox WHERE seq IN (?1,?2) AND delivered_at=?3 AND failed_at IS NULL", params![own_seq, one_seq, NOW], |r| r.get::<_, bool>(0))?);
        assert!(conn.query_row("SELECT delivered_at IS NULL AND failure_code='not_found' AND failed_at=?2 FROM outbox WHERE seq=?1", params![all_seq, NOW], |r| r.get::<_, bool>(0))?);
        Ok(())
    }).unwrap();
    clock.advance(10_000);
    rt.drain_secret_revocations().unwrap();
}

#[test]
fn transferred_removals_capture_again_without_widening_or_reusing_authority() {
    let mut first = Fixture::new("tracked-returning");
    let store = release(&mut first);
    let value = effects(
        ReplacementUse::Used,
        vec![
            removal(70, "absent", "pending-id", Waiting),
            removal(71, "absent", "unknown-id", Unknown),
            removal(72, "absent", "confirmed-id", Confirmed),
            removal(73, "absent", "failed-id", DefiniteFailure),
            removal(0, "absent", "copied-id", DenialOnly),
        ],
    );
    store
        .write(|tx| apply(tx, "first-incoming", &value))
        .unwrap();
    let missing_job = transferred_seq(&store, 1);
    let carried = outgoing(&store, INPUTS, NOW + 100).unwrap();
    assert_eq!(carried.replacement_use(), ReplacementUse::Used);
    assert_eq!(
        carried
            .removals()
            .iter()
            .map(|r| r.disposition)
            .collect::<Vec<_>>(),
        [Waiting, Waiting, Confirmed, DefiniteFailure, DenialOnly]
    );
    assert_eq!(
        carried.removals()[0].source,
        RemovalSource::LocalJob {
            seq: transferred_seq(&store, 0)
        }
    );
    assert_eq!(
        carried.removals()[2].source,
        RemovalSource::Transferred {
            exchange_id: "first-incoming".into(),
            position: 2
        }
    );
    store
        .write(|tx| {
            tx.execute("DELETE FROM outbox WHERE seq=?1", [missing_job])?;
            Ok(())
        })
        .unwrap();
    let carried = outgoing(&store, INPUTS, NOW + 100).unwrap();
    assert_eq!(carried.removals()[1].disposition, Unknown);

    let mut second = Fixture::new("second-returning");
    let store = release(&mut second);
    store
        .write(|tx| apply(tx, "second-incoming", &carried))
        .unwrap();
    let vault = Arc::new(Vault::default());
    vault.expect(
        json!({"flow_install_id":"pending-id","flow_version":1}),
        Ok(json!({"status":"revoked","grants":0})),
    );
    vault.expect(
        json!({"flow_install_id":"unknown-id","flow_version":1}),
        Err(WireError::Refused {
            code: "not_found".into(),
            message: "test refusal".into(),
        }),
    );
    let rt = runtime(Arc::new(store), vault.clone(), Clock::manual(NOW + 100));
    rt.drain_secret_revocations().unwrap();
    vault.assert_done();
    let final_value = outgoing(rt.store(), INPUTS, NOW + 200).unwrap();
    assert_eq!(
        final_value
            .removals()
            .iter()
            .map(|r| r.disposition)
            .collect::<Vec<_>>(),
        [
            Confirmed,
            DefiniteFailure,
            Confirmed,
            DefiniteFailure,
            DenialOnly
        ]
    );
    assert_eq!(
        final_value.removals()[2].source,
        RemovalSource::Transferred {
            exchange_id: "second-incoming".into(),
            position: 2
        }
    );
    assert!(
        final_value
            .removals()
            .iter()
            .all(|r| r.scope == value.removals()[0].scope)
    );
}

fn returning(f: &mut Fixture, tracking: bool) -> Arc<Store> {
    if tracking {
        return Arc::new(release(f));
    }
    drop(f.take_reopened());
    Arc::new(open(f.root()).unwrap())
}

fn single_transfer(store: &Store, id: &str) -> i64 {
    let value = effects(
        ReplacementUse::Unused,
        vec![removal(91, "keys", id, Waiting)],
    );
    store.write(|tx| apply(tx, "incoming", &value)).unwrap();
    transferred_seq(store, 0)
}

#[test]
fn transferred_removals_reject_damaged_authority_before_send_and_at_reply() {
    for tracking in [false, true] {
        for (damage, missing_record) in [
            ("DELETE FROM undo_transfer_authority WHERE seq=?1", false),
            (
                "UPDATE outbox SET body=json_extract(body,'$.undo_transfer.removal') WHERE seq=?1",
                false,
            ),
            (
                "UPDATE outbox SET body=json_set(body,'$.undo_transfer.exchange_id','foreign') WHERE seq=?1",
                false,
            ),
            (
                "UPDATE undo_transfer_authority SET digest=zeroblob(32) WHERE seq=?1",
                false,
            ),
            (
                "UPDATE outbox SET body=json_remove(body,'$.undo_transfer.removal.request.flow_version') WHERE seq=?1",
                false,
            ),
            ("DELETE FROM undo_removals WHERE seq=?1", true),
        ] {
            if missing_record && !tracking {
                continue;
            }
            for in_flight in [false, true] {
                let mut f = Fixture::new("transferred-damage");
                let store = returning(&mut f, tracking);
                let seq = single_transfer(&store, "outgoing-id");
                if tracking {
                    assert_eq!(
                        outgoing(&store, INPUTS, NOW).unwrap().replacement_use(),
                        ReplacementUse::Unused
                    );
                }
                let vault = Arc::new(Vault::default());
                let apply_damage = {
                    let store = store.clone();
                    move || {
                        assert_eq!(store.write(|tx| Ok(tx.execute(damage, [seq])?)).unwrap(), 1);
                    }
                };
                if in_flight {
                    vault.expect(
                        json!({"flow_install_id":"outgoing-id","flow_version":1}),
                        Ok(json!({"status":"revoked","grants":1})),
                    );
                    *vault.during_send.lock().unwrap() = Some(Box::new(apply_damage));
                } else {
                    apply_damage();
                }
                let rt = runtime(store, vault.clone(), Clock::manual(NOW));
                rt.drain_secret_revocations().unwrap();
                vault.assert_done();
                assert_pending(rt.store(), seq, 1);
                if tracking {
                    assert!(
                        matches!(outgoing(rt.store(), INPUTS, NOW), Err(crate::CoreError::Corrupt(reason)) if reason.contains("Undo permission evidence")),
                        "{damage}"
                    );
                }
            }
        }
    }
}

#[test]
fn transferred_removals_refuse_a_pending_source_only_row_even_after_send() {
    for transferred in [false, true] {
        for in_flight in [false, true] {
            let mut f = Fixture::new("source-only-pending");
            let store = returning(&mut f, true);
            let (id, seq) = if transferred {
                ("outgoing-id".into(), single_transfer(&store, "outgoing-id"))
            } else {
                queue_version_cleanup(&store, "keys")
            };
            let vault = Arc::new(Vault::default());
            let corrupt = {
                let store = store.clone();
                move || {
                    store
                        .write(|tx| {
                            tx.execute(
                                "UPDATE outbox SET failure_code='restore_source_only' WHERE seq=?1",
                                [seq],
                            )?;
                            Ok(())
                        })
                        .unwrap()
                }
            };
            if in_flight {
                vault.expect(
                    json!({"flow_install_id":id,"flow_version":1}),
                    Ok(json!({"status":"revoked","grants":0})),
                );
                *vault.during_send.lock().unwrap() = Some(Box::new(corrupt));
            } else {
                corrupt();
            }
            let rt = runtime(store, vault.clone(), Clock::manual(NOW));
            rt.drain_secret_revocations().unwrap();
            vault.assert_done();
            assert_pending(rt.store(), seq, 1);
            rt.store().read(|conn| {
                assert!(conn.query_row("SELECT failure_code='restore_source_only' AND disposition='waiting' FROM outbox JOIN undo_removals USING(seq) WHERE seq=?1", [seq], |r| r.get::<_, bool>(0))?);
                Ok(())
            }).unwrap();
            assert!(
                matches!(outgoing(rt.store(), INPUTS, NOW), Err(crate::CoreError::Corrupt(reason)) if reason.contains("source-only failure code"))
            );
        }
    }
}

#[test]
fn transferred_removals_wait_only_for_the_denials_unsettled_runs() {
    let mut f = Fixture::new("transferred-retirement");
    let store = returning(&mut f, false);
    store
        .write(|tx| {
            approved(tx, "keys", 1, "old-install")?;
            run(tx, "keys", 2000, "{}", "{}", false);
            tx.execute_batch(
            "INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,
                trigger,attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,
                deadline_ms,self_input,params_input,grant_guards,end_instance)
             SELECT 'successor-run',flow_id,flow_version,snapshot_id,'other-trigger',trigger_kind,
                trigger,0,2000,2,1,1,0,5000,'null','{}','[]',0 FROM run_history WHERE run_id='keys';
             INSERT INTO catalog_run_installs VALUES ('successor-run','keys','new-install');
             INSERT INTO classify_costs(kind,run_id,position,flow_id,created_at,reserved,args)
                  VALUES ('flow','keys',0,'keys',2900,0.75,'{}');",
        )?;
            let mut retiring = removal(2, "keys", "old-install", Waiting);
            retiring.retirement = true;
            apply(
                tx,
                "incoming",
                &effects(ReplacementUse::Unused, vec![retiring]),
            )
        })
        .unwrap();
    let seq = transferred_seq(&store, 0);
    let vault = Arc::new(Vault::default());
    let clock = Clock::manual(NOW);
    let rt = runtime(store, vault.clone(), clock.clone());
    rt.drain_secret_revocations().unwrap();
    assert_pending(rt.store(), seq, 1);
    rt.store()
        .write(|tx| {
            assert_eq!(
                tx.query_row("SELECT run_id FROM undo_denied_runs", [], |r| r
                    .get::<_, String>(0))?,
                "keys"
            );
            assert_eq!(
                tx.execute(
                    "UPDATE classify_costs SET charged=0.25 WHERE run_id='keys'",
                    []
                )?,
                1
            );
            assert!(crate::run_readers::retirement_busy(tx, "keys", 1)?);
            Ok(())
        })
        .unwrap();
    clock.advance(10_000);
    vault.expect(
        json!({"flow_install_id":"old-install","flow_version":1}),
        Ok(json!({"status":"revoked","grants":0})),
    );
    rt.drain_secret_revocations().unwrap();
    vault.assert_done();
    rt.store()
        .read(|conn| {
            assert_eq!(
                conn.query_row("SELECT delivered_at FROM outbox WHERE seq=?1", [seq], |r| r
                    .get::<_, i64>(0))?,
                NOW + 10_000
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn transferred_removals_cannot_settle_another_valid_authority_for_the_same_request() {
    let mut f = Fixture::new("transferred-rebound");
    let store = returning(&mut f, true);
    let seq = single_transfer(&store, "outgoing-id");
    let vault = Arc::new(Vault::default());
    vault.expect(
        json!({"flow_install_id":"outgoing-id","flow_version":1}),
        Ok(json!({"status":"revoked","grants":1})),
    );
    let callback_store = store.clone();
    *vault.during_send.lock().unwrap() = Some(Box::new(move || {
        callback_store
            .write(|tx| {
                let record = removal(91, "keys", "outgoing-id", Waiting);
                let removal = crate::restore_at_rest::undo::tracking::Removal {
                    flow: "keys",
                    install_id: "outgoing-id",
                    version: record.version,
                    scope: record.scope,
                    catalog: false,
                    retirement: false,
                };
                // Simulate a change to the obligation, not just malformed authority.
                tx.execute(
                    "INSERT INTO undo_exchanges VALUES ('other','other-run',100,200,zeroblob(32))",
                    [],
                )?;
                denial::insert(tx, "other", 0, &record)?;
                tx.execute(
                    "UPDATE undo_transfer_authority SET exchange_id='other',digest=?2 WHERE seq=?1",
                    params![
                        seq,
                        transfer::authority_digest(seq, "other", 0, &removal).as_slice()
                    ],
                )?;
                tx.execute(
                    "UPDATE outbox SET body=?2 WHERE seq=?1",
                    params![seq, transfer::envelope("other", 0, &removal).to_string()],
                )?;
                Ok(())
            })
            .unwrap()
    }));
    let rt = runtime(store, vault.clone(), Clock::manual(NOW));
    rt.drain_secret_revocations().unwrap();
    vault.assert_done();
    assert_pending(rt.store(), seq, 1);
    assert_eq!(
        outgoing(rt.store(), INPUTS, NOW).unwrap().removals()[0].disposition,
        Waiting
    );
}

#[test]
fn transferred_removals_later_preparation_quarantines_donor_and_keeps_denials() {
    let mut f = Fixture::new("transferred-donor");
    let store = release(&mut f);
    store.write(|tx| {
        approved(tx, "keys", 1, "denied-id")?;
        approved(tx, "another", 2, "version-two")?;
        // The narrow request doesn't target the still-approved version two.
        tx.execute("INSERT INTO outbox(at,kind,flow_id,body,retry_at) VALUES (?1,'secret.revoke_flow_grants','another',?2,?1)",
            params![NOW, json!({"version":1,"request":{"flow_install_id":"version-two","flow_version":1}}).to_string()])?;
        tx.execute_batch(
            "UPDATE flows SET state='disabled',disabled_by='operator',disabled_at=1,disabled_reason='paused'
                 WHERE flow_id IN ('keys','another');
             INSERT INTO undo_copied_installs VALUES ('previous-copy',1,'ordinary','previous-id');
             INSERT INTO undo_ended_attempts(provider,dedup_key,attempt,binding_digest,flow_id,version,install_id,catalog)
                 VALUES ('test','ended',1,zeroblob(32),'keys',1,'old-attempt',0);",
        )?;
        Ok(())
    }).unwrap();
    let seq = single_transfer(&store, "denied-id");
    store
        .write(|tx| {
            tx.execute(
                "INSERT INTO undo_schedule_skips VALUES ('keys','incoming',1,10,10,20)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let next = Inputs {
        run_id: "next-restore",
        restored_at_ms: 500,
        ..INPUTS
    };
    prepare(&store, next).unwrap();
    store.read(|conn| {
        assert!(conn.query_row("SELECT count(*)=2 FROM outbox WHERE kind='secret.revoke_flow_grants' AND failed_at=500 AND failure_code='restore_source_only'", [], |r| r.get::<_, bool>(0))?);
        assert!(conn.query_row("SELECT json_extract(body,'$.undo_transfer.removal.request.flow_version')=1 FROM outbox WHERE seq=?1", [seq], |r| r.get::<_, bool>(0))?);
        assert!(conn.query_row("SELECT record_count=0 AND run_id=?1 FROM undo_tracking", [next.run_id], |r| r.get::<_, bool>(0))?);
        assert!(conn.query_row("SELECT NOT EXISTS(SELECT 1 FROM undo_transfer_authority)
              AND NOT EXISTS(SELECT 1 FROM undo_removals) AND NOT EXISTS(SELECT 1 FROM undo_ended_attempts)
              AND NOT EXISTS(SELECT 1 FROM undo_copied_installs WHERE install_id='previous-id')
              AND EXISTS(SELECT 1 FROM undo_copied_installs WHERE flow_id='another' AND version=2 AND install_id='version-two')
              AND EXISTS(SELECT 1 FROM undo_exchanges WHERE exchange_id='incoming')
              AND EXISTS(SELECT 1 FROM undo_schedule_skips WHERE exchange_id='incoming')",
            [], |r| r.get::<_, bool>(0))?);
        assert!(denial::is_denied(conn, "denied-id", 1)?);
        Ok(())
    }).unwrap();
    drop(store);
    let rt = runtime(
        Arc::new(finish_and_reopen(&f, next.run_id)),
        Arc::new(Vault::default()),
        Clock::manual(NOW),
    );
    rt.drain_secret_revocations().unwrap();
    assert!(
        outgoing(rt.store(), next, NOW)
            .unwrap()
            .removals()
            .is_empty()
    );
}

#[test]
fn transferred_removals_preparation_does_not_ignore_a_denial_for_the_wrong_version() {
    let f = Fixture::new("deny-version-quarantine");
    f.store().write(|tx| {
        approved(tx, "keys", 2, "active-id")?;
        denial::fixture_denial(tx, "keys", "active-id", 1, false)?;
        tx.execute("INSERT INTO outbox(at,kind,flow_id,body,retry_at) VALUES (?1,'secret.revoke_flow_grants','keys',?2,?1)",
            params![NOW, json!({"version":2,"request":{"flow_install_id":"active-id"}}).to_string()])?;
        Ok(())
    }).unwrap();
    assert!(
        matches!(prepare(f.store(), INPUTS), Err(crate::CoreError::Corrupt(reason)) if reason.contains("backup still uses"))
    );
    assert_pending(f.store(), 1, 0);
}
