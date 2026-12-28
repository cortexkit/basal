use std::sync::Arc;

use basal_proto::{CallKind, HostCall, JsonText};
use rusqlite::{Connection, Transaction, types::Value as SqlValue};
use serde_json::{Value, json};

use super::retire;
use crate::restore_at_rest::{
    Inputs,
    binding::{self, Binding, Evidence},
    interrupted::tests::{Fixture, dump_entire_store},
    prepare,
    programs_tests::simulate_release,
    stopped::tests::{add_flow, run},
};
use crate::run_store_sql::{self as sql, Obligation, ObligationState, Receipt};
use crate::{Clock, Config, Durability, NoHooks, Runtime, Store, model::StoredClass};

const INPUTS: Inputs<'static> = Inputs {
    run_id: "retire-copied-requests",
    this_computer: true,
    restored_at_ms: 10_000,
    read_at_ms: 20_000,
};
const WRITE_TIME: i64 = 120_000;
const OWNER_USE: &str = "restore.agent.use:agent-a";

fn detail(position: u64, class: StoredClass, accepted: Option<&str>) -> Value {
    let identity = crate::run_records::CallIdentity::new(
        HostCall {
            position,
            kind: CallKind::Op {
                module: "test".into(),
                op: "synthetic_call".into(),
            },
            args: JsonText::new(r#"{"test":"private input"}"#).unwrap(),
        },
        class,
    );
    let intent = crate::run_records::Intent {
        call: identity.clone(),
        idempotency_key: None,
        frozen_request: JsonText::new(r#"{"test":"private request"}"#).unwrap(),
        attempts: 1,
        dispatch_count_window: None,
        audit_at: 3000,
        reservation: None,
    };
    json!({
        "identity": identity,
        "intent": intent,
        "accepted": accepted,
        "prior_intents": [],
        "prior_deferrals": [],
        "resolutions": [],
    })
}

pub(super) fn seed(tx: &Transaction<'_>) -> crate::Result<()> {
    for (id, live) in [
        ("closed", false),
        ("historical", true),
        ("unrelated", false),
    ] {
        add_flow(tx, id, "own", Some("operator:agent-a"), false);
        run(tx, id, 2000, "{}", "{}", live);
    }
    tx.execute_batch(
        r#"UPDATE run_history SET state='failed',error_kind='synthetic' WHERE run_id='closed';
           INSERT INTO broca_calls(send_id,run_id,position,snapshot)
               VALUES('lost-call','historical',7,'{"acknowledged":false,"handle":"old-model"}');
           INSERT INTO classify_costs(kind,run_id,position,flow_id,created_at,reserved,charged,args) VALUES
               ('flow','closed',0,'closed',2900,0.75,NULL,'{"outstanding":true}'),
               ('flow','closed',1,'closed',2900,0.5,0.25,'{"already_charged":true}'),
               ('flow','closed',5,'closed',2900,1.0,NULL,'{"unrelated":true}'),
               ('program','closed',0,NULL,2900,0.5,NULL,'{}');
           INSERT INTO outbox(at,kind,flow_id,body) VALUES(500,'test.unrelated','closed','{}');"#,
    )?;
    for (position, handle, detail) in [
        (0, None, detail(0, StoredClass::Mutation, None)),
        (
            1,
            Some("accepted-call"),
            detail(1, StoredClass::KeyedMutation, Some("accepted-call")),
        ),
        (2, None, detail(2, StoredClass::Query, None)),
        (3, None, json!({"identity":{"position":3}})),
    ] {
        sql::insert_obligation(
            tx,
            &Obligation {
                run_id: "closed".into(),
                position,
                handle: handle.map(str::to_owned),
                state: ObligationState::Unknown,
                audit_at: 3000,
                detail,
                receipt: None,
                settled_at: None,
            },
        )?;
    }
    sql::insert_obligation(
        tx,
        &Obligation {
            run_id: "closed".into(),
            position: 4,
            handle: Some("observed".into()),
            state: ObligationState::Settled,
            audit_at: 3100,
            detail: Value::Null,
            receipt: Some(Receipt::Value([9; 32])),
            settled_at: Some(3200),
        },
    )?;
    Ok(())
}

fn held(conn: &Connection) -> crate::Result<Box<Binding>> {
    let Evidence::Held(binding) = binding::load_binding(conn)? else {
        panic!("expected a held binding");
    };
    Ok(binding)
}

fn copied(name: &str, this_computer: bool) -> (Fixture, Box<Binding>) {
    let fixture = Fixture::new(name);
    fixture.store().write(seed).unwrap();
    let summary = prepare(
        fixture.store(),
        Inputs {
            this_computer,
            ..INPUTS
        },
    )
    .unwrap();
    assert!(summary.held_flow_ids.is_empty());
    assert_eq!(summary.counts.runs_closed, 1);
    assert_eq!(summary.counts.obligations_unknown, 1);
    let binding = fixture.store().read(held).unwrap();
    (fixture, binding)
}

fn serving(fixture: &mut Fixture) -> Store {
    drop(fixture.take_reopened());
    let store =
        Store::open_serving(fixture.root().join("core.db"), Durability::throwaway()).unwrap();
    store.set_clock(Clock::manual(WRITE_TIME));
    store
        .write(|tx| binding::save_meta(tx, OWNER_USE, "unused"))
        .unwrap();
    store
}

fn history(store: &Store) -> Vec<sql::RunHistory> {
    store
        .read(|conn| {
            ["closed", "historical", "unrelated"]
                .into_iter()
                .map(|id| Ok(sql::history(conn, id)?.unwrap()))
                .collect()
        })
        .unwrap()
}

fn unaffected(store: &Store) -> Vec<(String, Vec<Vec<SqlValue>>)> {
    dump_entire_store(store)
        .into_iter()
        .filter(|(table, _)| {
            !matches!(
                table.as_str(),
                "run_history" | "obligations" | "classify_costs" | "audit" | "sqlite_sequence"
            )
        })
        .collect::<Vec<_>>()
}

fn assert_receipts_and_audit(store: &Store, prior: &Obligation) {
    store.read(|conn| {
        for (id, position, handle, audit_at) in [
            ("closed", 0, None, 3000),
            ("closed", 1, Some("accepted-call"), 3000),
            ("closed", 2, None, 3000),
            ("closed", 3, None, 3000),
            ("historical", 7, Some("old-model"), INPUTS.restored_at_ms),
        ] {
            let receipt = sql::obligation(conn, id, position)?.unwrap();
            assert_eq!(receipt.state, ObligationState::Settled);
            assert_eq!(receipt.receipt, Some(Receipt::Unknown));
            assert_eq!(receipt.handle.as_deref(), handle);
            assert_eq!(receipt.audit_at, audit_at);
            assert_eq!(receipt.settled_at, Some(WRITE_TIME));
        }
        assert_eq!(sql::obligation(conn, "closed", 4)?.as_ref(), Some(prior));
        let rows = conn.prepare(
            "SELECT at,actor,action,run_id,position,detail,elicitation_id FROM audit ORDER BY run_id,position",
        )?.query_map([], |row| {
            let at: i64 = row.get(0)?;
            let actor: String = row.get(1)?;
            let action: String = row.get(2)?;
            let elicitation: Option<String> = row.get(6)?;
            assert_eq!(at, WRITE_TIME);
            assert_eq!(actor, crate::install::RUNTIME_ACTOR);
            assert_eq!(action, "obligation.settled_unobserved");
            assert_eq!(elicitation, None);
            let detail: String = row.get(5)?;
            Ok((row.get::<_, String>(3)?, row.get::<_, i64>(4)?, serde_json::from_str::<Value>(&detail).unwrap()))
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        let reason = json!({"reason":"backup_restored"});
        assert_eq!(rows, [
            ("closed".into(), 0, json!({"reason":"backup_restored", "class":"mutation"})),
            ("closed".into(), 1, json!({"reason":"backup_restored", "class":"keyed_mutation"})),
            ("closed".into(), 2, json!({"reason":"backup_restored", "class":"query"})),
            ("closed".into(), 3, reason.clone()),
            ("historical".into(), 7, reason),
        ]);
        Ok(())
    }).unwrap();
}

fn assert_costs(store: &Store) {
    let costs = store.read(|conn| {
        Ok(conn.prepare("SELECT kind,position,reserved,charged,args FROM classify_costs ORDER BY kind,position")?
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, f64>(2)?, r.get::<_, Option<f64>>(3)?, r.get::<_, String>(4)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?)
    }).unwrap();
    assert_eq!(
        costs,
        [
            ("flow".into(), 0, 0.75, Some(0.75), "{}".into()),
            (
                "flow".into(),
                1,
                0.5,
                Some(0.25),
                r#"{"already_charged":true}"#.into()
            ),
            ("flow".into(), 5, 1.0, None, r#"{"unrelated":true}"#.into()),
            ("program".into(), 0, 0.5, None, "{}".into()),
        ]
    );
}

#[test]
fn settles_closed_obligations_without_reopening_work() {
    for this_computer in [true, false] {
        let (mut fixture, prepared) = copied("closed-obligations", this_computer);
        let store = serving(&mut fixture);
        if !this_computer {
            // Catalog can change or be absent independently of the held binding.
            store
                .write(|tx| {
                    assert_eq!(
                        tx.execute("DELETE FROM meta WHERE key='restore.catalog'", [])?,
                        1
                    );
                    Ok(())
                })
                .unwrap();
        }
        let prior = store
            .read(|conn| sql::obligation(conn, "closed", 4))
            .unwrap()
            .unwrap();
        let run_history = history(&store);
        let untouched = unaffected(&store);
        // Initialization in the serving open does not change the prepared marker's identity.
        store.write(|tx| retire(tx, &prepared)).unwrap();
        assert_receipts_and_audit(&store, &prior);
        assert_costs(&store);
        assert_eq!(history(&store), run_history);
        assert_eq!(unaffected(&store), untouched);
        assert_eq!(
            store
                .read(|conn| binding::meta(conn, OWNER_USE))
                .unwrap()
                .as_deref(),
            Some("unused")
        );

        let after = dump_entire_store(&store);
        store
            .write(|tx| {
                let changes = tx.total_changes();
                let binding = held(tx)?;
                retire(tx, &binding)?;
                assert_eq!(tx.total_changes(), changes);
                Ok(())
            })
            .unwrap();
        assert_eq!(dump_entire_store(&store), after);

        // Reopen as unheld to exercise the real startup path, not the held-mode guard.
        simulate_release(&store);
        drop(store);
        let store = Arc::new(
            Store::open_serving(fixture.root().join("core.db"), Durability::throwaway()).unwrap(),
        );
        let hosts =
            Runtime::recover_hosts(store.clone(), Arc::new(NoHooks), &Config::default()).unwrap();
        let writes = store.write_transactions_for_test();
        assert!(hosts.decisions_due(WRITE_TIME).unwrap().is_empty());
        assert_eq!(store.write_transactions_for_test(), writes);
        assert_receipts_and_audit(&store, &prior);
    }
}

fn reject_before_writing(store: &Store, binding: &Binding, reason: &str) {
    let before = dump_entire_store(store);
    let error = store
        .write(|tx| {
            let changes = tx.total_changes();
            let result = retire(tx, binding);
            assert_eq!(tx.total_changes(), changes, "{reason}");
            result
        })
        .unwrap_err();
    match error {
        crate::CoreError::Invalid(message) | crate::CoreError::Corrupt(message) => {
            assert_eq!(message, reason);
        }
        other => panic!("unexpected error: {other}"),
    }
    assert_eq!(dump_entire_store(store), before);
}

#[test]
fn rejects_wrong_marker_for_same_run_id() {
    let (mut original, _) = copied("original-binding", true);
    let (mut replacement, _) = copied("replacement-binding", false);
    let store = serving(&mut original);
    let wrong = serving(&mut replacement).read(held).unwrap();
    let current = store.read(held).unwrap();
    assert_eq!(current.summary.run_id, wrong.summary.run_id);
    assert_ne!(
        serde_json::to_value(&current.initialization).unwrap()["marker_digest"],
        serde_json::to_value(&wrong.initialization).unwrap()["marker_digest"]
    );
    reject_before_writing(
        &store,
        &wrong,
        "restore request retirement binding does not match",
    );
}

#[test]
fn rejects_missing_or_uninitialized_hold() {
    let (fixture, uninitialized) = copied("uninitialized", true);
    reject_before_writing(
        fixture.store(),
        &uninitialized,
        "restore request retirement requires an initialized hold",
    );
    let pristine = Fixture::new("no-hold");
    pristine.store().write(seed).unwrap();
    reject_before_writing(
        pristine.store(),
        &uninitialized,
        "restore request retirement requires a held store",
    );
}

#[test]
fn rejects_raw_transaction_and_live_run() {
    let (mut fixture, _) = copied("retire-preconditions", true);
    let store = serving(&mut fixture);
    let binding = store.read(held).unwrap();
    let before = dump_entire_store(&store);
    store
        .read(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changes = tx.total_changes();
            let error = retire(&tx, &binding).unwrap_err();
            assert!(
                error
                    .to_string()
                    .ends_with("restore request retirement requires a store write"),
                "{error}"
            );
            assert_eq!(tx.total_changes(), changes);
            Ok(())
        })
        .unwrap();
    assert_eq!(dump_entire_store(&store), before);

    store
        .write(|tx| {
            run(tx, "unexpected-live", 2000, "{}", "{}", true);
            Ok(())
        })
        .unwrap();
    reject_before_writing(
        &store,
        &binding,
        "live flow runs remain in the restored store",
    );
}

#[test]
fn rejects_open_obligation_or_private_invalid_class() {
    for (damage, reason) in [
        (
            "UPDATE obligations SET state='open' WHERE run_id='historical'",
            "open obligations remain in the restored store",
        ),
        (
            "UPDATE obligations SET detail=json_set(detail,'$.identity.class','synthetic private class text') WHERE run_id='closed' AND position=2",
            "invalid restored obligation call class",
        ),
    ] {
        let (mut fixture, binding) = copied("damaged-obligation", true);
        let store = serving(&mut fixture);
        store.write(|tx| Ok(tx.execute_batch(damage)?)).unwrap();
        reject_before_writing(&store, &binding, reason);
    }
}

#[test]
fn duplicate_saved_receipt_rolls_back_earlier_settlement() {
    let (mut fixture, binding) = copied("duplicate-receipt", true);
    let store = serving(&mut fixture);
    store
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO obligations(run_id,position,state,audit_at,detail)
                         VALUES('closed',4,'unknown',3100,'{}')",
            )?;
            Ok(())
        })
        .unwrap();
    let before = dump_entire_store(&store);
    let error = store
        .write(|tx| {
            let result = retire(tx, &binding);
            assert_eq!(
                sql::obligation(tx, "closed", 0)?.unwrap().receipt,
                Some(Receipt::Unknown)
            );
            result
        })
        .unwrap_err();
    assert!(matches!(error, crate::CoreError::Invalid(reason) if reason == "duplicate receipt"));
    assert_eq!(dump_entire_store(&store), before);
}
