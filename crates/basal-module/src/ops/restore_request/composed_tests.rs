use std::{
    collections::VecDeque,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use basal_core::{RestoreHold, Store, ids, run_store::lock_order::assert_lock_free};
use basal_host::transport::WireError;
use rusqlite::{Transaction, params};
use serde_json::{Value, json};

use super::{
    read_tests::{assert_error, finished},
    submit_tests::{KEEP, receipt, saved, scheduled},
    *,
};
use crate::{
    catalog_consumer::tests::RestoreEvidenceFixture,
    restore_service::tests::{RUN, exercise_at, restart, run_report},
};

const OWNER: &str = "agent-owned-restore";
const SCRIPT: &str = "return 1;";
const RECORD: &str = "fixture-grant-record";
// Encodes {"id":"fixture-grant-record","kind":"fleet-grant/v1"}.
const RECORD_B64: &str = "eyJpZCI6ImZpeHR1cmUtZ3JhbnQtcmVjb3JkIiwia2luZCI6ImZsZWV0LWdyYW50L3YxIn0";

fn manifest(flow: &str, keyed: bool) -> String {
    let mut value = json!({
        "id":flow,"version":1,"purpose":"Check for changes",
        "explanation":"Return a summary without making any calls.",
        "trigger":{"schedule":{"interval":"1h"}},
    });
    if keyed {
        value["secrets"] = json!([{"name":"key","credential":"key",
            "target":{"scheme":"https","host":"x.test","path":"/"},"methods":["GET"]}]);
    }
    value.to_string()
}

fn seed(tx: &Transaction<'_>, flow: &str, keyed: bool, record: bool) -> basal_core::Result<()> {
    let text = manifest(flow, keyed);
    let hash = ids::code_hash(SCRIPT, &text);
    tx.execute(
        "INSERT INTO flows(flow_id,owner,state,approved_version,created_at)
         VALUES (?1,?2,'enabled',1,1)",
        params![flow, OWNER],
    )?;
    tx.execute(
        "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,
                              approval_ref,install_id)
         VALUES (?1,1,?2,?3,?4,?5,'approved',1,'approved',?1)",
        params![flow, hash.as_slice(), text, SCRIPT, OWNER],
    )?;
    if record {
        let statements = json!([{"fleet_key":{"kind":"grant","name":"key"},
                                "grant":{"record_b64url":RECORD_B64}}]);
        tx.execute(
            "INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,
                   decided_by,created_at,decided_at,install_id,statements)
             VALUES ('copied-card',?1,1,?2,?3,'{}','approved','operator',1,2,?1,?4)",
            params![flow, hash.as_slice(), OWNER, statements.to_string()],
        )?;
    }
    Ok(())
}

fn home(params: Value) -> Value {
    assert_eq!(params, json!({"agentIds":[OWNER]}));
    json!({"agents":[{"agent_id":OWNER,"known":true,"stale":false,"status":"held_here","epoch":1}]})
}

fn vault_call(params: Value, timeout: Duration, flow: &str) {
    assert!(!timeout.is_zero() && timeout <= Duration::from_secs(1));
    let hash = ids::hex(&ids::code_hash(SCRIPT, &manifest(flow, true)));
    assert_eq!(
        params,
        json!({"flow_install_id":flow,"flow_version":1,"flow_code_hash":hash})
    );
}

async fn request(
    fixture: &RestoreEvidenceFixture,
    service: &ModuleHandle,
    method: &str,
    params: Value,
) -> OpResult {
    let frame = json!({"method":method,"params":params}).to_string();
    let wire = serde_json::from_str(&frame).unwrap();
    handle(
        fixture.module().clone(),
        &Caller::OperatorApp,
        &wire,
        frame.as_bytes(),
        service,
    )
    .await
}

fn counts(store: &Store) -> (i64, i64, i64) {
    store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT (SELECT count(*) FROM flows WHERE state='disabled'),
                    (SELECT count(*) FROM restored_customs),
                    (SELECT count(*) FROM install_cards)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?)
        })
        .unwrap()
}

#[tokio::test]
async fn silent_vault_leaves_time_for_review_and_keep_all_off() {
    let status_calls = Arc::new(AtomicUsize::new(0));
    let calls = status_calls.clone();
    let fixture = RestoreEvidenceFixture::with_own_computer(
        RUN,
        Box::new(move |module, method, params, timeout| {
            assert_lock_free();
            match (module, method) {
                ("entorhinal", "agent.where_many") => Ok(home(params)),
                ("claustrum", "secret.flow_install_status") => {
                    vault_call(params, timeout, "keyed-000");
                    calls.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(timeout);
                    Err(WireError::TimedOut("no vault reply".into()))
                }
                _ => panic!("unexpected call {module}/{method}"),
            }
        }),
        |module| {
            module
                .rt
                .store()
                .write(|tx| {
                    for i in 0..150 {
                        seed(tx, &format!("keyed-{i:03}"), true, false)?;
                        seed(tx, &format!("keyless-{i:03}"), false, false)?;
                    }
                    Ok(())
                })
                .unwrap();
        },
    );
    let store = fixture.module().rt.store();
    assert_eq!(counts(store), (300, 0, 0));
    let mut steps = finished(run_report(RUN, "finished"));
    steps.extend(finished(run_report(RUN, "finished")));
    steps.push(restart(scheduled()));
    exercise_at(
        None,
        true,
        true,
        steps,
        |_| {},
        async |service| {
            let review = tokio::time::timeout(
                Duration::from_secs(5),
                request(&fixture, service, "flow.restore_status", json!({})),
            )
            .await
            .expect("review should return within its budget")
            .unwrap();
            assert_eq!(review["restore"]["count"], 150);
            assert_eq!(status_calls.load(Ordering::Relaxed), 1);
            let id = review["restore"]["review_id"].as_str().unwrap();
            let kept = request(
                &fixture,
                service,
                "flow.restore_resume",
                json!({
                    "run":RUN,"review_id":id,"choice":KEEP,
                }),
            )
            .await
            .unwrap();
            assert_eq!(kept, receipt(id, KEEP));
            assert_eq!(status_calls.load(Ordering::Relaxed), 2);
        },
    )
    .await;
    assert_eq!(counts(store), (300, 150, 0));
    assert!(saved(store).is_some());
}

#[tokio::test]
async fn changed_vault_facts_refuse_the_choice_without_writing_waits_or_cards() {
    const FLOW: &str = "keyed-restore";
    for (before, after, would_resume) in [
        (("granted", RECORD), ("ended", RECORD), 1),
        (("granted", "foreign-a"), ("granted", "foreign-b"), 0),
    ] {
        let replies = Arc::new(Mutex::new(VecDeque::from([before, before, after])));
        let vault = replies.clone();
        let fixture = RestoreEvidenceFixture::with_own_computer(
            RUN,
            Box::new(move |module, method, params, timeout| {
                assert_lock_free();
                match (module, method) {
                    ("entorhinal", "agent.where_many") => Ok(home(params)),
                    ("claustrum", "secret.flow_install_status") => {
                        vault_call(params, timeout, FLOW);
                        let (state, record) = vault.lock().unwrap().pop_front().unwrap();
                        Ok(
                            json!({"items":[{"name":"key","kind":"grant","state":state,"record_id":record}]}),
                        )
                    }
                    _ => panic!("unexpected call {module}/{method}"),
                }
            }),
            |module| {
                module
                    .rt
                    .store()
                    .write(|tx| seed(tx, FLOW, true, true))
                    .unwrap()
            },
        );
        let store = fixture.module().rt.store();
        let steps = (0..3)
            .flat_map(|_| finished(run_report(RUN, "finished")))
            .collect();
        exercise_at(
            None,
            true,
            true,
            steps,
            |_| {},
            async |service| {
                let shown = request(&fixture, service, "flow.restore_status", json!({}))
                    .await
                    .unwrap();
                assert_eq!(shown["restore"]["count"], would_resume);
                let again = request(&fixture, service, "flow.restore_status", json!({}))
                    .await
                    .unwrap();
                assert_eq!(shown, again);
                let refused = request(
                    &fixture,
                    service,
                    "flow.restore_resume",
                    json!({
                        "run":RUN,"review_id":shown["restore"]["review_id"],"choice":KEEP,
                    }),
                )
                .await;
                assert_error(refused, "restore_changed", &[]);
            },
        )
        .await;
        assert!(replies.lock().unwrap().is_empty());
        assert!(matches!(store.restore_hold(), RestoreHold::Held(_)));
        assert!(saved(store).is_none());
        assert_eq!(counts(store), (1, 0, 1));
    }
}
