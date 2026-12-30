use std::io;
use std::sync::Mutex;

use basal_core::restore_at_rest::undo::{
    self, ApplyInputs, ApplyOutcome, CapturedUndoEffects, ReplacementUse, UndoEffects,
};
use basal_host::{CallClass, CallRequest, CompletionSink, Dispatched, Host, TransportError};
use basal_proto::CallKind;
use cortexkit_restore::answer::Answer;

use super::super::undo_tests::{hold_undo, undo_reply};
use super::*;
use crate::restore_command::swap::tests::consume_ready;
use crate::restore_command::swap::undo_impl::{HandoffBinding, PrivateUndoOutcome, undo_private};
use crate::restore_command::swap::undo_pending::reopen_ready;
use crate::restore_command::undo_handoff::Original;

#[path = "swap_command_undo_tests.rs"]
mod command_tests;

const UNDONE: i64 = NOW + 100;
const FIRST_REPLY: &str = r#"{"Ok":{"original_answer":true}}"#;

async fn command_undo(run: &RunFixture, now: i64, observer: &mut impl disk::Observe) -> Answer {
    let (call, reply) = undo_reply(run);
    crate::restore_command::command::undo_with(
        &call,
        &async |call| check_step(call, reply.clone()),
        || Ok(now),
        observer,
    )
    .await
}

async fn place(run: &RunFixture, time: i64) {
    let held = lock(run).await;
    let staged = try_stage(run, &held, time).unwrap();
    run_place(run, &held, &staged, &inventory(run))
        .await
        .unwrap();
}

async fn take_back(
    run: &RunFixture,
    undone_at_ms: i64,
    capture: impl FnOnce(&Connection) -> io::Result<CapturedUndoEffects>,
    observer: &mut impl disk::Observe,
) -> Result<PrivateUndoOutcome, RestoreError> {
    let (call, reply) = undo_reply(run);
    let held = hold_undo(&call, &reply).await;
    undo_private(
        &held,
        &call,
        || Ok(undone_at_ms),
        |conn, _| capture(conn),
        &async |call| check_step(call, reply.clone()),
        observer,
    )
    .await
}

fn capture(conn: &Connection) -> io::Result<CapturedUndoEffects> {
    undo::capture(conn, RUN_ID, NOW, UNDONE).map_err(io::Error::other)
}

fn ready(outcome: PrivateUndoOutcome) -> HandoffBinding {
    let PrivateUndoOutcome::Ready(binding) = outcome else {
        panic!("expected a completed private Undo handoff");
    };
    binding
}

fn consume(
    run: &RunFixture,
    binding: &HandoffBinding,
    apply: impl FnOnce(&Store, &UndoEffects, ApplyInputs<'_>) -> io::Result<ApplyOutcome>,
    observer: &mut impl disk::Observe,
) -> io::Result<RestoreLock> {
    consume_ready(
        RestoreLock::acquire(&run.data).unwrap(),
        Some(binding),
        disk::sqlite_durability(),
        apply,
        observer,
    )
}

fn expiry(conn: &Connection, identity: Identity<'_>) -> i64 {
    conn.query_row(
        "SELECT expires_at FROM exchanged_requests WHERE kind=?1 AND digest=?2",
        (identity.kind().as_str(), identity.digest().as_slice()),
        |r| r.get(0),
    )
    .unwrap()
}

#[tokio::test]
async fn undo_request_replays_and_second_place_after_interrupted_undo() {
    let first = backup(true, |_| {});
    let run = &first.run;
    let expiry_after_undo = carried_expiry(UNDONE).unwrap();
    let original_conn = Connection::open(seed_store(&run.data)).unwrap();
    store_call(&original_conn, "original", Some(FIRST_REPLY), NOW - 1);
    original_conn
        .execute(
            "INSERT INTO exchanged_requests(kind,digest,expires_at) VALUES('flow_call',?1,?2)",
            (
                flow("later-expiry").digest().as_slice(),
                expiry_after_undo + 1,
            ),
        )
        .unwrap();
    drop(original_conn);
    place(run, NOW).await;

    let module = start_placed(run);
    module
        .flow_tool(&context(), &flow_request("replacement"))
        .unwrap();
    seed_programs_in_replacement(&module);
    drop(module);

    let cut = take_back(run, UNDONE, capture, &mut |op, edge, path: &Path| {
        if (op, edge) == (disk::Operation::Rename, disk::Edge::After)
            && path == run.undo.join("taken-back")
        {
            Err(ErrorKind::Interrupted.into())
        } else {
            Ok(())
        }
    })
    .await;
    assert_refusal(cut.unwrap_err(), RestoreErrorKind::SwapFailed);
    let binding = ready(
        take_back(
            run,
            UNDONE + 10,
            |_| panic!("the pending record must prevent recapture"),
            &mut disk::unobserved,
        )
        .await
        .unwrap(),
    );

    let interrupted = consume(
        run,
        &binding,
        |store, effects, inputs| {
            assert_eq!(inputs.undone_at_ms, UNDONE);
            assert_eq!(
                undo::apply(store, inputs, effects).unwrap(),
                ApplyOutcome::Applied
            );
            Ok(ApplyOutcome::Applied)
        },
        &mut |op, edge, _: &Path| {
            if (op, edge) == (disk::Operation::CloseInspection, disk::Edge::After) {
                Err(ErrorKind::Interrupted.into())
            } else {
                Ok(())
            }
        },
    );
    assert_eq!(interrupted.err().unwrap().kind(), ErrorKind::Interrupted);
    let guard = consume(
        run,
        &binding,
        |store, effects, inputs| {
            let outcome = undo::apply(store, inputs, effects).unwrap();
            assert_eq!(outcome, ApplyOutcome::AlreadyApplied);
            let receipts = store
                .read(|conn| {
                    Ok(
                        conn.query_row("SELECT count(*) FROM undo_exchanges", [], |r| {
                            r.get::<_, i64>(0)
                        })?,
                    )
                })
                .unwrap();
            assert_eq!(receipts, 1);
            Ok(outcome)
        },
        &mut disk::unobserved,
    )
    .unwrap();
    drop(guard);

    let module = start_module(run, UNDONE);
    assert_unknown_flow(&module, "replacement");
    assert_eq!(
        module
            .flow_tool(&context(), &flow_request("original"))
            .unwrap(),
        json!({"original_answer": true})
    );
    module
        .rt
        .store()
        .read(|conn| {
            assert_eq!(expiry(conn, flow("replacement")), expiry_after_undo);
            assert_eq!(expiry(conn, flow("later-expiry")), expiry_after_undo + 1);
            for key in PROGRAM_KEYS {
                let run_id = crate::codemode::run_id(AGENT, key);
                assert_eq!(
                    expiry(
                        conn,
                        Identity::ProgramCall {
                            carrier: CARRIER,
                            call_key: key
                        }
                    ),
                    expiry_after_undo
                );
                assert_eq!(
                    expiry(conn, Identity::ProgramRun { run_id: &run_id }),
                    expiry_after_undo
                );
            }
            Ok(())
        })
        .unwrap();
    drop(module);

    let mut second = backup(false, |_| {});
    second.run.data = run.data.clone();
    second.run.reply["step"]["storage"] = storage_at(run.data.join(STORE_FILE));
    let second_place = UNDONE + 20;
    place(&second.run, second_place).await;
    let conn = Connection::open(run.data.join(STORE_FILE)).unwrap();
    assert_eq!(
        expiry(&conn, flow("replacement")),
        carried_expiry(second_place).unwrap()
    );
    assert_eq!(
        expiry(&conn, flow("original")),
        carried_expiry(second_place).unwrap()
    );
}

fn seed_programs_in_replacement(module: &Module) {
    module
        .rt
        .store()
        .write(|tx| {
            seed_programs(tx);
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn undo_request_handoff_on_an_empty_computer_contains_backup_and_new_calls() {
    let first = backup(true, |store| {
        store
            .write(|tx| {
                store_call(tx, "backup-a-call", Some(FIRST_REPLY), NOW - 1);
                Ok(())
            })
            .unwrap();
    });
    let run = &first.run;
    assert!(!run.data.exists());
    place(run, NOW).await;
    let module = start_placed(run);
    module
        .flow_tool(&context(), &flow_request("new-call"))
        .unwrap();
    drop(module);

    let binding = ready(
        take_back(run, UNDONE, capture, &mut disk::unobserved)
            .await
            .unwrap(),
    );
    assert!(!run.data.exists());
    let lock = RestoreLock::acquire(&run.data).unwrap();
    let handoff = reopen_ready(&lock).unwrap();
    assert!(matches!(handoff.record().original(), Original::Absent {}));
    assert!(handoff.digest() == binding.handoff_digest);
    let mut digests = [flow("backup-a-call").digest(), flow("new-call").digest()];
    digests.sort_unstable();
    let expected = digests
        .iter()
        .map(|digest| basal_core::ids::hex(digest))
        .collect::<String>();
    let effects = serde_json::to_value(handoff.record().effects()).unwrap();
    assert_eq!(
        effects["requests"],
        json!({
            "expires_at": UNDONE + 2_592_000_000_i64,
            "flow_call": expected,
            "program_call": "",
            "program_run": "",
            "event": "",
        })
    );
}

struct ScriptedVault(Mutex<Option<Value>>);

impl Host for ScriptedVault {
    fn classify(&self, _: &CallKind) -> CallClass {
        panic!("a carried request reached dispatch classification");
    }

    fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
        panic!("a carried request reached dispatch");
    }

    fn now_ms(&self) -> f64 {
        UNDONE as f64
    }

    fn random(&self) -> f64 {
        0.5
    }

    fn attach(&self, _: Arc<dyn CompletionSink>) {}

    fn secret_revoke(&self, request: Value) -> Result<Value, WireError> {
        let expected = self
            .0
            .lock()
            .unwrap()
            .take()
            .expect("unexpected vault call");
        assert_eq!(request, expected);
        Ok(json!({"status":"revoked","grants":1}))
    }
}

#[tokio::test]
async fn undo_command_carries_requests_events_and_vault_removals_to_every_original() {
    for original in [AtPlace::Absent, AtPlace::Empty, AtPlace::Database] {
        let fixture = backup(true, |_| {});
        let run = &fixture.run;
        match original {
            AtPlace::Absent => {}
            AtPlace::Empty => fs::create_dir(&run.data).unwrap(),
            AtPlace::Database => {
                seed_store(&run.data);
            }
        }
        place(run, NOW).await;
        let module = start_placed(run);
        let old_store_id = module.rt.store().store_id().to_owned();
        module
            .flow_tool(&context(), &flow_request("accepted"))
            .unwrap();
        seed_programs_in_replacement(&module);
        approve_event_flow(&module);
        let event = native_notice("undo-native-event");
        let admitted = module
            .rt
            .admit_events(std::slice::from_ref(&event))
            .unwrap();
        assert_eq!((admitted.admitted, admitted.duplicate), (1, 0));
        queue_permission_removal(&module);
        drop(module);

        let answer = command_undo(run, UNDONE, &mut disk::unobserved).await;
        assert_eq!(answer.code, "undone");

        let vault = Arc::new(ScriptedVault(Mutex::new(Some(json!({
            "flow_install_id":"test-install-id"
        })))));
        let module = start_module_with_host(run, UNDONE, vault.clone());
        let store = module.rt.store();
        assert_ne!(store.store_id(), old_store_id);
        let before = store.write_transactions_for_test();
        assert_unknown_flow(&module, "accepted");
        for key in PROGRAM_KEYS {
            let request =
                ToolCallRequest::new("codemode", json!({"code":"return 2;"})).with_call_key(key);
            let refusal = module
                .codemode
                .begin_watched(
                    &context(),
                    &request,
                    || false,
                    |_| {
                        panic!("a carried program entered admission");
                    },
                )
                .err()
                .unwrap();
            assert!(matches!(refusal, InvocationRefusal::Restored(refusal)
                if refusal.code == "outcome_unknown"));
        }
        assert_eq!(store.write_transactions_for_test(), before);
        assert!(
            module
                .flow_tool(&context(), &flow_request("new-call"))
                .is_ok()
        );
        // A fresh returned store has no subscriptions. Re-create the same
        // subscription so redelivery reaches admission rather than just no match.
        // Give the fixture its original approval time so the notice also passes
        // the first-approval time check.
        module.rt.config().clock.set(NOW);
        approve_event_flow(&module);
        module.rt.config().clock.set(UNDONE);
        let before = run_count(store);
        let duplicate = module
            .rt
            .admit_events(std::slice::from_ref(&event))
            .unwrap();
        assert_eq!(
            (duplicate.matched, duplicate.admitted, duplicate.duplicate),
            (1, 0, 1)
        );
        assert_eq!(run_count(store), before);
        module.rt.drain_secret_revocations().unwrap();
        assert!(vault.0.lock().unwrap().is_none());
        drop(module);

        let restarted = start_module_with_host(run, UNDONE, vault);
        restarted.rt.drain_secret_revocations().unwrap();
        restarted
            .rt
            .store()
            .read(|conn| {
                assert_eq!(
                    conn.query_row(
                        "SELECT delivered_at FROM outbox WHERE kind='secret.revoke_flow_grants'",
                        [],
                        |row| row.get::<_, i64>(0),
                    )?,
                    UNDONE
                );
                Ok(())
            })
            .unwrap();
    }
}

fn run_count(store: &Store) -> i64 {
    store
        .read(|conn| Ok(conn.query_row("SELECT count(*) FROM run_identities", [], |r| r.get(0))?))
        .unwrap()
}

fn native_notice(key: &str) -> basal_core::events::Notice {
    basal_core::events::Notice {
        published_at_ms: NOW + 1,
        subject: "ck.account.event.plexus.pull_request_review.v1".into(),
        event_key: key.into(),
        digest: "b".repeat(64),
        headers: Default::default(),
    }
}

fn approve_event_flow(module: &Module) {
    let installed = module
        .rt
        .install(&basal_core::InstallRequest {
            script: "return 1;".into(),
            manifest:
                json!({"id":"undo-event-flow","version":1,"purpose":"Test Undo event admission",
            "explanation":"Admits an event so a later copy can refuse its redelivery.",
            "trigger":{"events":[{"module":"plexus","name":"pull_request_review","version":1}]}})
                .to_string(),
            author: "operator".into(),
            loop_override: false,
        })
        .unwrap();
    module
        .rt
        .approve(
            "undo-event-flow",
            1,
            &installed.code_hash,
            "fixture-approval",
        )
        .unwrap();
}

#[tokio::test]
async fn unused_replacement_carries_live_requests_without_reviving_old_expiries() {
    let first = backup(true, |store| {
        store
            .write(|tx| {
                store_call(tx, "backup-only", Some(FIRST_REPLY), NOW - 1);
                Ok(())
            })
            .unwrap();
    });
    let run = &first.run;
    let path = seed_store(&run.data);
    let conn = Connection::open(&path).unwrap();
    for (key, at) in [("already-expired", NOW - 1), ("still-due", NOW + 1)] {
        conn.execute(
            "INSERT INTO exchanged_requests(kind,digest,expires_at) VALUES('flow_call',?1,?2)",
            (flow(key).digest().as_slice(), at),
        )
        .unwrap();
    }
    drop(conn);
    place(run, NOW).await;
    assert_eq!(
        command_undo(run, UNDONE, &mut disk::unobserved).await.code,
        "undone"
    );
    let conn = Connection::open(path).unwrap();
    assert_eq!(expiry(&conn, flow("already-expired")), NOW - 1);
    assert_eq!(
        expiry(&conn, flow("still-due")),
        carried_expiry(UNDONE).unwrap()
    );
}

fn queue_permission_removal(module: &Module) {
    let flow_id = "undo-test-permission-removal";
    let installed = module.rt.install(&basal_core::InstallRequest {
        script: "return 1;".into(),
        manifest: json!({"id":flow_id,"version":1,"purpose":"Test Undo removal",
            "explanation":"Checks an invented removal alongside carried calls.",
            "trigger":{"schedule":{"interval":"1h"}},
            "secrets":[{"name":"key","target":{"scheme":"https","host":"x.test","path":"/"},"methods":["GET"]}]}).to_string(),
        author: "operator".into(),
        loop_override: false,
    }).unwrap();
    module
        .rt
        .approve(flow_id, 1, &installed.code_hash, "fixture-approval")
        .unwrap();
    module.rt.store().write(|tx| {
        // Direct approval does not assign a local install ID, so the fixture supplies one.
        tx.execute("UPDATE installs SET install_id='test-install-id' WHERE flow_id=?1", [flow_id])?;
        tx.execute("INSERT INTO local_install_ids(install_id,origin) VALUES ('test-install-id','restored')", [])?;
        Ok(())
    }).unwrap();
    assert!(module.rt.uninstall_flow(flow_id).unwrap());
}

#[tokio::test]
async fn undo_request_handoff_carries_two_hundred_thousand_calls_and_permission_removals() {
    let first = backup(true, |_| {});
    let run = &first.run;
    seed_store(&run.data);
    place(run, NOW).await;
    let module = start_placed(run);
    module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<199999)
             INSERT INTO flow_tool_calls(carrier,call_key,agent)
             SELECT ?1, printf('bulk-call-%06d',i), ?2 FROM n",
                (CARRIER, AGENT),
            )?;
            Ok(())
        })
        .unwrap();
    queue_permission_removal(&module);
    drop(module);

    let binding = ready(
        take_back(run, UNDONE, capture, &mut disk::unobserved)
            .await
            .unwrap(),
    );
    let guard = consume(
        run,
        &binding,
        |store, effects, inputs| {
            assert_eq!(effects.replacement_use(), ReplacementUse::Used);
            assert_eq!(effects.removals().len(), 1);
            let before = store.write_transactions_for_test();
            let outcome = undo::apply(store, inputs, effects).unwrap();
            assert_eq!(outcome, ApplyOutcome::Applied);
            assert_eq!(store.write_transactions_for_test(), before + 1);
            store.read(|conn| {
                let count = conn.query_row(
                    "SELECT count(*) FROM exchanged_requests WHERE kind='flow_call' AND expires_at=?1",
                    [UNDONE + 2_592_000_000_i64],
                    |row| row.get::<_, i64>(0),
                )?;
                assert_eq!(count, 200_000);
                let denied = conn.query_row("SELECT install_id FROM undo_denials", [], |r| r.get::<_, String>(0))?;
                assert_eq!(denied, "test-install-id");
                Ok(())
            }).unwrap();
            Ok(outcome)
        },
        &mut disk::unobserved,
    ).unwrap();
    drop(guard);

    let module = start_module(run, UNDONE);
    for key in ["bulk-call-000000", "bulk-call-100000", "bulk-call-199999"] {
        assert_unknown_flow(&module, key);
    }
}
